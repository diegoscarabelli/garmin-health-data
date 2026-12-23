"""
Tests for processor helper functions.

This module tests the helper functions used by the Garmin data processor, including the
critical upsert_model_instances function that handles all database writes across the
processor.
"""

import tempfile
from datetime import date, datetime, timezone
from pathlib import Path

import pytest
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from garmin_health_data.db import get_engine
from garmin_health_data.models import (
    Base,
    HeartRate,
    Sleep,
    User,
)
from garmin_health_data.processor_helpers import upsert_model_instances


@pytest.fixture
def temp_db():
    """
    Create a temporary database for testing.
    """
    temp_file = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
    temp_file.close()
    db_path = temp_file.name

    engine = get_engine(db_path)
    Base.metadata.create_all(engine)

    yield db_path

    # Cleanup - dispose engine first to release file locks on Windows.
    engine.dispose()
    try:
        Path(db_path).unlink(missing_ok=True)
    except PermissionError:
        # On Windows, sometimes files are still locked even after dispose
        import time
        import gc

        gc.collect()  # Force garbage collection
        time.sleep(0.1)  # Small delay to let OS release locks
        Path(db_path).unlink(missing_ok=True)


class TestUpsertModelInstances:
    """
    Test the upsert_model_instances function.
    """

    def test_bulk_insert_single_record(self, temp_db):
        """
        Test inserting a single record.
        """
        engine = get_engine(temp_db)

        with Session(engine) as session:
            users = [User(user_id=1, full_name="User 1", birth_date=date(1990, 1, 1))]
            result = upsert_model_instances(
                session=session,
                model_instances=users,
                conflict_columns=["user_id"],
                on_conflict_update=True,
            )
            session.commit()

            assert len(result) == 1
            count = session.scalar(select(func.count()).select_from(User))
            assert count == 1

    def test_bulk_insert_multiple_records(self, temp_db):
        """
        Test inserting multiple records in a single bulk operation.
        """
        engine = get_engine(temp_db)

        with Session(engine) as session:
            users = [
                User(user_id=i, full_name=f"User {i}", birth_date=date(1990, 1, 1))
                for i in range(1, 101)
            ]
            result = upsert_model_instances(
                session=session,
                model_instances=users,
                conflict_columns=["user_id"],
                on_conflict_update=True,
            )
            session.commit()

            assert len(result) == 100
            count = session.scalar(select(func.count()).select_from(User))
            assert count == 100

    def test_bulk_update_on_conflict(self, temp_db):
        """
        Test updating existing records on conflict.
        """
        engine = get_engine(temp_db)

        # Insert initial records.
        with Session(engine) as session:
            users = [
                User(user_id=1, full_name="User 1", birth_date=date(1990, 1, 1)),
                User(user_id=2, full_name="User 2", birth_date=date(1991, 2, 2)),
            ]
            upsert_model_instances(
                session=session,
                model_instances=users,
                conflict_columns=["user_id"],
                on_conflict_update=True,
            )
            session.commit()

        # Update the same records.
        with Session(engine) as session:
            updated_users = [
                User(
                    user_id=1, full_name="Updated User 1", birth_date=date(1990, 1, 1)
                ),
                User(
                    user_id=2, full_name="Updated User 2", birth_date=date(1991, 2, 2)
                ),
            ]
            upsert_model_instances(
                session=session,
                model_instances=updated_users,
                conflict_columns=["user_id"],
                on_conflict_update=True,
            )
            session.commit()

            # Verify updates.
            user1 = (
                session.execute(select(User).where(User.user_id == 1)).scalars().first()
            )
            user2 = (
                session.execute(select(User).where(User.user_id == 2)).scalars().first()
            )
            assert user1.full_name == "Updated User 1"
            assert user2.full_name == "Updated User 2"
            assert session.scalar(select(func.count()).select_from(User)) == 2

    def test_insert_ignore_on_conflict(self, temp_db):
        """
        Test ignoring conflicts (insert-only mode).
        """
        engine = get_engine(temp_db)

        # Insert initial records.
        with Session(engine) as session:
            users = [
                User(user_id=1, full_name="User 1", birth_date=date(1990, 1, 1)),
                User(user_id=2, full_name="User 2", birth_date=date(1991, 2, 2)),
            ]
            upsert_model_instances(
                session=session,
                model_instances=users,
                conflict_columns=["user_id"],
                on_conflict_update=True,
            )
            session.commit()

        # Try to insert duplicates with different names (should be ignored).
        with Session(engine) as session:
            duplicate_users = [
                User(
                    user_id=1,
                    full_name="Should Not Update",
                    birth_date=date(1990, 1, 1),
                ),
                User(user_id=3, full_name="User 3", birth_date=date(1992, 3, 3)),
            ]
            upsert_model_instances(
                session=session,
                model_instances=duplicate_users,
                conflict_columns=["user_id"],
                on_conflict_update=False,  # Ignore conflicts.
            )
            session.commit()

            # Verify user 1 was NOT updated, user 3 was inserted.
            user1 = (
                session.execute(select(User).where(User.user_id == 1)).scalars().first()
            )
            user3 = (
                session.execute(select(User).where(User.user_id == 3)).scalars().first()
            )
            assert user1.full_name == "User 1"  # Not updated.
            assert user3.full_name == "User 3"  # Inserted.
            assert session.scalar(select(func.count()).select_from(User)) == 3

    def test_partial_column_update(self, temp_db):
        """
        Test updating only specific columns on conflict.
        """
        engine = get_engine(temp_db)

        # Insert initial record.
        with Session(engine) as session:
            users = [User(user_id=1, full_name="User 1", birth_date=date(1990, 1, 1))]
            upsert_model_instances(
                session=session,
                model_instances=users,
                conflict_columns=["user_id"],
                on_conflict_update=True,
            )
            session.commit()

        # Update only the full_name (not birth_date).
        with Session(engine) as session:
            updated_users = [
                User(user_id=1, full_name="Updated User 1", birth_date=date(2000, 1, 1))
            ]
            upsert_model_instances(
                session=session,
                model_instances=updated_users,
                conflict_columns=["user_id"],
                on_conflict_update=True,
                update_columns=["full_name"],  # Only update full_name.
            )
            session.commit()

            # Verify only full_name was updated.
            user1 = (
                session.execute(select(User).where(User.user_id == 1)).scalars().first()
            )
            assert user1.full_name == "Updated User 1"
            assert user1.birth_date == date(1990, 1, 1)  # Not updated.

    def test_composite_primary_key(self, temp_db):
        """
        Test upsert with composite primary key (user_id + timestamp).
        """
        engine = get_engine(temp_db)

        # Create user first (foreign key requirement).
        with Session(engine) as session:
            user = User(user_id=1, full_name="User 1", birth_date=date(1990, 1, 1))
            upsert_model_instances(
                session=session,
                model_instances=[user],
                conflict_columns=["user_id"],
                on_conflict_update=True,
            )
            session.commit()

        # Insert heart rate records with composite key.
        with Session(engine) as session:
            timestamp1 = datetime(2024, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
            timestamp2 = datetime(2024, 1, 1, 12, 1, 0, tzinfo=timezone.utc)

            heart_rates = [
                HeartRate(user_id=1, timestamp=timestamp1, value=70),
                HeartRate(user_id=1, timestamp=timestamp2, value=72),
            ]
            upsert_model_instances(
                session=session,
                model_instances=heart_rates,
                conflict_columns=["user_id", "timestamp"],
                on_conflict_update=False,  # Insert-only.
            )
            session.commit()

            count = session.scalar(select(func.count()).select_from(HeartRate))
            assert count == 2

        # Try to insert duplicate (should be ignored).
        with Session(engine) as session:
            duplicate = [HeartRate(user_id=1, timestamp=timestamp1, value=999)]
            upsert_model_instances(
                session=session,
                model_instances=duplicate,
                conflict_columns=["user_id", "timestamp"],
                on_conflict_update=False,  # Ignore conflicts.
            )
            session.commit()

            # Verify value was NOT updated.
            hr = (
                session.execute(
                    select(HeartRate).where(HeartRate.timestamp == timestamp1)
                )
                .scalars()
                .first()
            )
            assert hr.value == 70  # Original value.
            assert session.scalar(select(func.count()).select_from(HeartRate)) == 2

    def test_empty_list(self, temp_db):
        """
        Test handling empty list of instances.
        """
        engine = get_engine(temp_db)

        with Session(engine) as session:
            result = upsert_model_instances(
                session=session,
                model_instances=[],
                conflict_columns=["user_id"],
                on_conflict_update=True,
            )
            session.commit()

            assert result == []

    def test_mixed_insert_and_update(self, temp_db):
        """
        Test bulk operation with both new and existing records.
        """
        engine = get_engine(temp_db)

        # Insert initial records.
        with Session(engine) as session:
            users = [
                User(user_id=1, full_name="User 1", birth_date=date(1990, 1, 1)),
                User(user_id=2, full_name="User 2", birth_date=date(1991, 2, 2)),
            ]
            upsert_model_instances(
                session=session,
                model_instances=users,
                conflict_columns=["user_id"],
                on_conflict_update=True,
            )
            session.commit()

        # Mix of updates (1, 2) and inserts (3, 4).
        with Session(engine) as session:
            mixed_users = [
                User(
                    user_id=1, full_name="Updated User 1", birth_date=date(1990, 1, 1)
                ),
                User(
                    user_id=2, full_name="Updated User 2", birth_date=date(1991, 2, 2)
                ),
                User(user_id=3, full_name="User 3", birth_date=date(1992, 3, 3)),
                User(user_id=4, full_name="User 4", birth_date=date(1993, 4, 4)),
            ]
            upsert_model_instances(
                session=session,
                model_instances=mixed_users,
                conflict_columns=["user_id"],
                on_conflict_update=True,
            )
            session.commit()

            # Verify all operations.
            assert session.scalar(select(func.count()).select_from(User)) == 4
            user1 = (
                session.execute(select(User).where(User.user_id == 1)).scalars().first()
            )
            user3 = (
                session.execute(select(User).where(User.user_id == 3)).scalars().first()
            )
            assert user1.full_name == "Updated User 1"
            assert user3.full_name == "User 3"

    def test_timestamp_columns_excluded_from_update(self, temp_db):
        """
        Test that create_ts and update_ts are not updated on conflict.
        """
        engine = get_engine(temp_db)

        # Insert initial record.
        with Session(engine) as session:
            users = [User(user_id=1, full_name="User 1", birth_date=date(1990, 1, 1))]
            upsert_model_instances(
                session=session,
                model_instances=users,
                conflict_columns=["user_id"],
                on_conflict_update=True,
            )
            session.commit()

            # Get original create_ts.
            user1 = (
                session.execute(select(User).where(User.user_id == 1)).scalars().first()
            )
            original_create_ts = user1.create_ts

        # Update the record (create_ts should not change).
        with Session(engine) as session:
            updated_users = [
                User(user_id=1, full_name="Updated User 1", birth_date=date(1990, 1, 1))
            ]
            upsert_model_instances(
                session=session,
                model_instances=updated_users,
                conflict_columns=["user_id"],
                on_conflict_update=True,
                # create_ts should be excluded automatically.
            )
            session.commit()

            # Verify create_ts did not change.
            user1 = (
                session.execute(select(User).where(User.user_id == 1)).scalars().first()
            )
            assert user1.create_ts == original_create_ts
            assert user1.full_name == "Updated User 1"

    def test_large_batch_performance(self, temp_db):
        """
        Test bulk operation with large number of records (1000+).
        """
        engine = get_engine(temp_db)

        with Session(engine) as session:
            # Insert 1000 records in single bulk operation.
            users = [
                User(user_id=i, full_name=f"User {i}", birth_date=date(1990, 1, 1))
                for i in range(1, 1001)
            ]
            result = upsert_model_instances(
                session=session,
                model_instances=users,
                conflict_columns=["user_id"],
                on_conflict_update=True,
            )
            session.commit()

            assert len(result) == 1000
            count = session.scalar(select(func.count()).select_from(User))
            assert count == 1000

    def test_null_values_in_optional_columns(self, temp_db):
        """
        Test handling NULL values in optional columns.
        """
        engine = get_engine(temp_db)

        with Session(engine) as session:
            # Create user first.
            user = User(user_id=1, full_name=None, birth_date=None)
            upsert_model_instances(
                session=session,
                model_instances=[user],
                conflict_columns=["user_id"],
                on_conflict_update=True,
            )
            session.commit()

            # Verify NULL values were inserted.
            user1 = (
                session.execute(select(User).where(User.user_id == 1)).scalars().first()
            )
            assert user1.full_name is None
            assert user1.birth_date is None

    def test_chunking_exceeds_parameter_limit(self, temp_db):
        """
        Test that large batches are split into chunks to stay within SQLite's
        SQLITE_MAX_VARIABLE_NUMBER limit.

        HeartRate has 4 columns (user_id, timestamp, value, create_ts). With
        _SQLITE_MAX_PARAMS=999 the chunk size is 249 rows, so 500 records forces at
        least two chunks.
        """
        engine = get_engine(temp_db)

        # Create user first (foreign key requirement).
        with Session(engine) as session:
            user = User(user_id=1, full_name="User 1", birth_date=date(1990, 1, 1))
            upsert_model_instances(
                session=session,
                model_instances=[user],
                conflict_columns=["user_id"],
                on_conflict_update=True,
            )
            session.commit()

        # Insert 500 heart rate records (forces multiple chunks).
        with Session(engine) as session:
            records = [
                HeartRate(
                    user_id=1,
                    timestamp=datetime(
                        2024, 1, 1, i // 60, i % 60, 0, tzinfo=timezone.utc
                    ),
                    value=60 + (i % 40),
                )
                for i in range(500)
            ]
            result = upsert_model_instances(
                session=session,
                model_instances=records,
                conflict_columns=["user_id", "timestamp"],
                on_conflict_update=False,
            )
            session.commit()

            assert len(result) == 500
            count = session.scalar(select(func.count()).select_from(HeartRate))
            assert count == 500

    def test_chunking_with_conflict_update(self, temp_db):
        """
        Test that chunked upserts correctly update rows across chunk boundaries.
        """
        engine = get_engine(temp_db)

        # Create user first (foreign key requirement).
        with Session(engine) as session:
            user = User(user_id=1, full_name="User 1", birth_date=date(1990, 1, 1))
            upsert_model_instances(
                session=session,
                model_instances=[user],
                conflict_columns=["user_id"],
                on_conflict_update=True,
            )
            session.commit()

        # Insert 500 heart rate records.
        with Session(engine) as session:
            records = [
                HeartRate(
                    user_id=1,
                    timestamp=datetime(
                        2024, 1, 1, i // 60, i % 60, 0, tzinfo=timezone.utc
                    ),
                    value=60,
                )
                for i in range(500)
            ]
            upsert_model_instances(
                session=session,
                model_instances=records,
                conflict_columns=["user_id", "timestamp"],
                on_conflict_update=True,
            )
            session.commit()

        # Re-upsert with updated values (should update, not duplicate).
        with Session(engine) as session:
            updated_records = [
                HeartRate(
                    user_id=1,
                    timestamp=datetime(
                        2024, 1, 1, i // 60, i % 60, 0, tzinfo=timezone.utc
                    ),
                    value=99,
                )
                for i in range(500)
            ]
            upsert_model_instances(
                session=session,
                model_instances=updated_records,
                conflict_columns=["user_id", "timestamp"],
                on_conflict_update=True,
            )
            session.commit()

            count = session.scalar(select(func.count()).select_from(HeartRate))
            assert count == 500

            # Verify a record from the second chunk was updated.
            hr = (
                session.execute(
                    select(HeartRate).where(
                        HeartRate.timestamp
                        == datetime(2024, 1, 1, 4, 30, 0, tzinfo=timezone.utc)
                    )
                )
                .scalars()
                .first()
            )
            assert hr.value == 99

    def test_update_ts_refreshes_on_conflict_update(self, temp_db):
        """
        Test that update_ts is refreshed when records are updated.

        This is critical because SQLite's DEFAULT CURRENT_TIMESTAMP only applies on
        INSERT, not UPDATE. The upsert logic must explicitly set update_ts on conflict
        updates.
        """
        import time
        from garmin_health_data.models import Activity

        engine = get_engine(temp_db)

        # Create user first (foreign key requirement).
        with Session(engine) as session:
            user = User(user_id=1, full_name="User 1", birth_date=date(1990, 1, 1))
            upsert_model_instances(
                session=session,
                model_instances=[user],
                conflict_columns=["user_id"],
                on_conflict_update=True,
            )
            session.commit()

        # Insert initial activity record.
        with Session(engine) as session:
            activity = Activity(
                activity_id=1,
                user_id=1,
                start_ts=datetime(2024, 1, 1, 12, 0, 0, tzinfo=timezone.utc),
                end_ts=datetime(2024, 1, 1, 13, 0, 0, tzinfo=timezone.utc),
                timezone_offset_hours=0.0,
                activity_type_id=1,
                activity_type_key="running",
                event_type_id=1,
                event_type_key="uncategorized",
                parent=False,
                purposeful=True,
                favorite=False,
                pr=False,
                auto_calc_calories=True,
                has_polyline=False,
                has_images=False,
                has_video=False,
                has_heat_map=False,
                manual_activity=False,
            )
            upsert_model_instances(
                session=session,
                model_instances=[activity],
                conflict_columns=["activity_id"],
                on_conflict_update=True,
            )
            session.commit()

            # Get original update_ts.
            activity1 = (
                session.execute(select(Activity).where(Activity.activity_id == 1))
                .scalars()
                .first()
            )
            original_update_ts = activity1.update_ts

        # Wait to ensure time difference (SQLite CURRENT_TIMESTAMP has second precision).
        time.sleep(1)

        # Update the same activity (change a field).
        with Session(engine) as session:
            updated_activity = Activity(
                activity_id=1,
                user_id=1,
                start_ts=datetime(2024, 1, 1, 12, 0, 0, tzinfo=timezone.utc),
                end_ts=datetime(2024, 1, 1, 13, 0, 0, tzinfo=timezone.utc),
                timezone_offset_hours=0.0,
                activity_type_id=1,
                activity_type_key="running",
                event_type_id=1,
                event_type_key="uncategorized",
                parent=False,
                purposeful=True,
                favorite=True,  # Changed from False to True.
                pr=False,
                auto_calc_calories=True,
                has_polyline=False,
                has_images=False,
                has_video=False,
                has_heat_map=False,
                manual_activity=False,
            )
            upsert_model_instances(
                session=session,
                model_instances=[updated_activity],
                conflict_columns=["activity_id"],
                on_conflict_update=True,
            )
            session.commit()

            # Verify update_ts was refreshed.
            activity1 = (
                session.execute(select(Activity).where(Activity.activity_id == 1))
                .scalars()
                .first()
            )
            assert activity1.update_ts > original_update_ts
            assert activity1.favorite is True  # Verify the update worked.

    def test_update_ts_refreshes_when_explicitly_in_update_columns(self, temp_db):
        """
        ``update_ts`` must auto-refresh on conflict even when the caller explicitly
        includes it in ``update_columns``.

        This pins the production-caller pattern in
        ``processor.py::_process_main_activity_metrics``, which builds
        ``update_columns`` from ``Activity.__table__.columns`` (so
        ``update_ts`` is in the list). Without the unconditional auto-refresh,
        ``update_dict[update_ts]`` would resolve to ``excluded.update_ts``,
        which is whatever the input row carried (typically ``None`` since
        callers don't set it explicitly), silently regressing the audit
        timestamp.
        """
        import time

        from garmin_health_data.models import Activity

        engine = get_engine(temp_db)

        with Session(engine) as session:
            user = User(user_id=1, full_name="User 1", birth_date=date(1990, 1, 1))
            upsert_model_instances(
                session=session,
                model_instances=[user],
                conflict_columns=["user_id"],
                on_conflict_update=True,
            )
            session.commit()

        def _activity(favorite: bool) -> Activity:
            return Activity(
                activity_id=1,
                user_id=1,
                start_ts=datetime(2024, 1, 1, 12, 0, 0, tzinfo=timezone.utc),
                end_ts=datetime(2024, 1, 1, 13, 0, 0, tzinfo=timezone.utc),
                timezone_offset_hours=0.0,
                activity_type_id=1,
                activity_type_key="running",
                event_type_id=1,
                event_type_key="uncategorized",
                parent=False,
                purposeful=True,
                favorite=favorite,
                pr=False,
                auto_calc_calories=True,
                has_polyline=False,
                has_images=False,
                has_video=False,
                has_heat_map=False,
                manual_activity=False,
            )

        # Mirror the production caller: explicit update_columns built from
        # __table__.columns, including update_ts. Use `col.key` because the
        # helper's `update_columns` contract is the KEYS namespace; for
        # current models name == key so this is equivalent, but using key
        # keeps the test correct if Activity ever introduces
        # `Column(name=..., key=...)` divergence.
        explicit_update_columns = [
            col.key
            for col in Activity.__table__.columns
            if col.key not in ("activity_id", "create_ts")
        ]
        assert "update_ts" in explicit_update_columns

        with Session(engine) as session:
            upsert_model_instances(
                session=session,
                model_instances=[_activity(favorite=False)],
                conflict_columns=["activity_id"],
                update_columns=explicit_update_columns,
                on_conflict_update=True,
            )
            session.commit()
            original_update_ts = (
                session.execute(select(Activity).where(Activity.activity_id == 1))
                .scalars()
                .first()
                .update_ts
            )

        time.sleep(1)  # SQLite CURRENT_TIMESTAMP has second precision.

        with Session(engine) as session:
            upsert_model_instances(
                session=session,
                model_instances=[_activity(favorite=True)],
                conflict_columns=["activity_id"],
                update_columns=explicit_update_columns,
                on_conflict_update=True,
            )
            session.commit()
            updated = (
                session.execute(select(Activity).where(Activity.activity_id == 1))
                .scalars()
                .first()
            )
            assert updated.update_ts > original_update_ts
            assert updated.favorite is True


class TestUpsertModelInstancesReturning:
    """
    Tests for the ``returning_columns`` parameter of ``upsert_model_instances``.
    """

    @staticmethod
    def _seed_user(session: Session, user_id: int = 1) -> None:
        """
        Insert a User row required by the FK on sleep.user_id.
        """
        upsert_model_instances(
            session=session,
            model_instances=[User(user_id=user_id, full_name="Test User")],
            conflict_columns=["user_id"],
            on_conflict_update=True,
        )
        session.commit()

    def _sample_sleep(self) -> Sleep:
        """
        Build one Sleep instance shared by the validation tests.
        """
        return Sleep(
            user_id=1,
            start_ts=datetime(2025, 1, 2, 0, 0, 0, tzinfo=timezone.utc),
            end_ts=datetime(2025, 1, 2, 8, 0, 0, tzinfo=timezone.utc),
            timezone_offset_hours=0.0,
        )

    def test_returning_columns_empty_list_raises(self, temp_db):
        """
        Passing ``returning_columns=[]`` is a programming error: it skips the RETURNING
        path but breaks the contract that "if you ask for results, you get one row per
        input." Surface it instead of silently returning an empty list.
        """
        engine = get_engine(temp_db)
        with Session(engine) as session:
            self._seed_user(session)
            with pytest.raises(ValueError, match="non-empty"):
                upsert_model_instances(
                    session=session,
                    model_instances=[self._sample_sleep()],
                    conflict_columns=["user_id", "start_ts"],
                    on_conflict_update=True,
                    returning_columns=[],
                )

    def test_returning_columns_unknown_column_raises(self, temp_db):
        """
        Passing an unknown column name in ``returning_columns`` should raise a
        ``ValueError`` listing the offending columns, not a bare ``AttributeError`` from
        ``getattr(model_class, col)`` deep in the helper.
        """
        engine = get_engine(temp_db)
        with Session(engine) as session:
            self._seed_user(session)
            with pytest.raises(ValueError, match="not_a_column"):
                upsert_model_instances(
                    session=session,
                    model_instances=[self._sample_sleep()],
                    conflict_columns=["user_id", "start_ts"],
                    on_conflict_update=True,
                    returning_columns=["sleep_id", "not_a_column"],
                )

    def test_conflict_columns_unknown_name_raises(self, temp_db):
        """
        Passing an unknown column name in ``conflict_columns`` should raise a
        ``ValueError`` listing the offending names, not surface as an opaque SQL error
        from the ``ON CONFLICT`` clause.
        """
        engine = get_engine(temp_db)
        with Session(engine) as session:
            self._seed_user(session)
            with pytest.raises(ValueError, match="not_a_column"):
                upsert_model_instances(
                    session=session,
                    model_instances=[self._sample_sleep()],
                    conflict_columns=["user_id", "not_a_column"],
                    on_conflict_update=True,
                )

    def test_update_columns_unknown_key_raises(self, temp_db):
        """
        Passing an unknown column key in ``update_columns`` should raise a
        ``ValueError`` listing the offending keys, not a bare ``KeyError`` from
        ``insert_stmt.excluded[col]`` deep in the helper.
        """
        engine = get_engine(temp_db)
        with Session(engine) as session:
            self._seed_user(session)
            with pytest.raises(ValueError, match="not_a_column"):
                upsert_model_instances(
                    session=session,
                    model_instances=[self._sample_sleep()],
                    conflict_columns=["user_id", "start_ts"],
                    on_conflict_update=True,
                    update_columns=["end_ts", "not_a_column"],
                )

    def test_conflict_columns_duplicates_raises(self, temp_db):
        """
        Duplicate entries in ``conflict_columns`` would emit malformed SQL via
        SQLAlchemy's ``index_elements``.

        Surface as a clear
        ``ValueError`` instead.
        """
        engine = get_engine(temp_db)
        with Session(engine) as session:
            self._seed_user(session)
            with pytest.raises(ValueError, match="duplicate"):
                upsert_model_instances(
                    session=session,
                    model_instances=[self._sample_sleep()],
                    conflict_columns=["user_id", "user_id"],
                    on_conflict_update=True,
                )

    def test_update_columns_duplicates_raises(self, temp_db):
        """
        Duplicate entries in ``update_columns`` would build a SET dict that looks like
        it has more keys than it does (the second duplicate overwrites the first in the
        dict comprehension), silently masking intent.

        Surface as a clear ``ValueError`` instead.
        """
        engine = get_engine(temp_db)
        with Session(engine) as session:
            self._seed_user(session)
            with pytest.raises(ValueError, match="duplicate"):
                upsert_model_instances(
                    session=session,
                    model_instances=[self._sample_sleep()],
                    conflict_columns=["user_id", "start_ts"],
                    on_conflict_update=True,
                    update_columns=["end_ts", "end_ts"],
                )

    def test_returning_columns_duplicates_raises(self, temp_db):
        """
        Duplicate entries in ``returning_columns`` would silently collide in
        ``row._asdict()`` (the second value overwrites the first).

        Surface as a clear ``ValueError`` instead.
        """
        engine = get_engine(temp_db)
        with Session(engine) as session:
            self._seed_user(session)
            with pytest.raises(ValueError, match="duplicate"):
                upsert_model_instances(
                    session=session,
                    model_instances=[self._sample_sleep()],
                    conflict_columns=["user_id", "start_ts"],
                    on_conflict_update=True,
                    returning_columns=["sleep_id", "sleep_id"],
                )

    def test_returning_with_empty_conflict_columns_raises(self, temp_db):
        """
        ``conflict_columns=[]`` combined with ``returning_columns`` would otherwise
        raise an opaque ``IndexError`` from ``conflict_columns[0]`` in the no-op ``DO
        UPDATE`` path.

        Surface it as a clear ``ValueError`` up front.
        """
        engine = get_engine(temp_db)
        with Session(engine) as session:
            self._seed_user(session)
            with pytest.raises(ValueError, match="conflict_columns"):
                upsert_model_instances(
                    session=session,
                    model_instances=[self._sample_sleep()],
                    conflict_columns=[],
                    on_conflict_update=False,
                    returning_columns=["sleep_id"],
                )

    def test_returning_columns_none_returns_input_list(self, temp_db):
        """
        ``returning_columns=None`` preserves backward-compatible behavior: the input
        list is returned unchanged so existing callers that don't need DB-assigned
        columns are unaffected.
        """
        engine = get_engine(temp_db)
        with Session(engine) as session:
            users = [User(user_id=1, full_name="User 1", birth_date=date(1990, 1, 1))]
            result = upsert_model_instances(
                session=session,
                model_instances=users,
                conflict_columns=["user_id"],
                on_conflict_update=True,
            )
            session.commit()
            assert result is users

    def test_returning_assigns_autogenerated_pk_on_insert(self, temp_db):
        """
        ON CONFLICT DO UPDATE with RETURNING populates the auto-generated primary key on
        a fresh insert.

        This is the path that the sleep orchestrator depends on.
        """
        engine = get_engine(temp_db)
        with Session(engine) as session:
            self._seed_user(session)
            sleep = Sleep(
                user_id=1,
                start_ts=datetime(2025, 1, 2, 0, 0, 0, tzinfo=timezone.utc),
                end_ts=datetime(2025, 1, 2, 8, 0, 0, tzinfo=timezone.utc),
                timezone_offset_hours=0.0,
            )
            persisted = upsert_model_instances(
                session=session,
                model_instances=[sleep],
                conflict_columns=["user_id", "start_ts"],
                on_conflict_update=True,
                returning_columns=["sleep_id"],
            )
            session.commit()

            assert len(persisted) == 1
            assert isinstance(persisted[0], Sleep)
            assert persisted[0].sleep_id is not None
            assert isinstance(persisted[0].sleep_id, int)

    def test_returning_idempotent_returns_same_pk_on_update(self, temp_db):
        """
        ON CONFLICT DO UPDATE with RETURNING returns the existing row's primary key on a
        second pass over the same conflict key, so re-extraction is idempotent.
        """
        engine = get_engine(temp_db)
        with Session(engine) as session:
            self._seed_user(session)
            sleep_kwargs = dict(
                user_id=1,
                start_ts=datetime(2025, 1, 2, 0, 0, 0, tzinfo=timezone.utc),
                end_ts=datetime(2025, 1, 2, 8, 0, 0, tzinfo=timezone.utc),
                timezone_offset_hours=0.0,
            )

            first = upsert_model_instances(
                session=session,
                model_instances=[Sleep(**sleep_kwargs)],
                conflict_columns=["user_id", "start_ts"],
                on_conflict_update=True,
                returning_columns=["sleep_id"],
            )
            session.commit()

            second = upsert_model_instances(
                session=session,
                model_instances=[Sleep(**sleep_kwargs)],
                conflict_columns=["user_id", "start_ts"],
                on_conflict_update=True,
                returning_columns=["sleep_id"],
            )
            session.commit()

            assert first[0].sleep_id == second[0].sleep_id
            assert session.scalar(select(func.count()).select_from(Sleep)) == 1

    def test_returning_do_nothing_preserves_input_order_and_existing_values(
        self, temp_db
    ):
        """
        ``on_conflict_update=False`` with ``returning_columns`` returns one row per
        input row, in input order, with existing values preserved for conflicted rows.

        Implemented via the no-op ``DO UPDATE`` trick.
        """
        engine = get_engine(temp_db)
        with Session(engine) as session:
            self._seed_user(session)

            ts1 = datetime(2024, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
            ts2 = datetime(2024, 1, 1, 12, 1, 0, tzinfo=timezone.utc)
            ts3 = datetime(2024, 1, 1, 12, 2, 0, tzinfo=timezone.utc)
            upsert_model_instances(
                session=session,
                model_instances=[
                    HeartRate(user_id=1, timestamp=ts1, value=70),
                    HeartRate(user_id=1, timestamp=ts3, value=72),
                ],
                conflict_columns=["user_id", "timestamp"],
                on_conflict_update=False,
            )
            session.commit()

            # Mix of conflict (ts1), new (ts2), conflict (ts3) in non-trivial
            # order to stress position-alignment.
            persisted = upsert_model_instances(
                session=session,
                model_instances=[
                    HeartRate(user_id=1, timestamp=ts1, value=999),
                    HeartRate(user_id=1, timestamp=ts2, value=80),
                    HeartRate(user_id=1, timestamp=ts3, value=999),
                ],
                conflict_columns=["user_id", "timestamp"],
                on_conflict_update=False,
                returning_columns=["user_id", "timestamp", "value"],
            )
            session.commit()

            # Position-aligned: result[i] corresponds to input[i].
            assert len(persisted) == 3
            naive = [t.replace(tzinfo=None) for t in (ts1, ts2, ts3)]
            assert [p.timestamp for p in persisted] == naive
            # Existing values preserved for conflicts; new value for the insert.
            assert [p.value for p in persisted] == [70, 80, 72]

    def test_returning_do_nothing_does_not_bump_update_ts(self, temp_db):
        """
        ``update_ts`` must be preserved across an ``on_conflict_update=False`` +
        ``returning_columns`` re-upsert.

        Locks in the contract that the no-op ``DO UPDATE`` trick (only assigning a
        conflict column to itself) does not accidentally refresh audit timestamps.
        Forces the original ``update_ts`` to a fixed past value via direct UPDATE so any
        spurious refresh by the helper would be unambiguously detectable without relying
        on SQLite's 1-second ``CURRENT_TIMESTAMP`` resolution.
        """
        from sqlalchemy import update

        from garmin_health_data.models import Activity

        engine = get_engine(temp_db)
        with Session(engine) as session:
            self._seed_user(session)

            kwargs = dict(
                activity_id=1,
                user_id=1,
                start_ts=datetime(2024, 1, 1, 12, 0, 0, tzinfo=timezone.utc),
                end_ts=datetime(2024, 1, 1, 13, 0, 0, tzinfo=timezone.utc),
                timezone_offset_hours=0.0,
                activity_type_id=1,
                activity_type_key="r",
                event_type_id=1,
                event_type_key="u",
                parent=False,
                purposeful=True,
                favorite=False,
                pr=False,
                auto_calc_calories=True,
                has_polyline=False,
                has_images=False,
                has_video=False,
                has_heat_map=False,
                manual_activity=False,
            )
            upsert_model_instances(
                session=session,
                model_instances=[Activity(**kwargs)],
                conflict_columns=["activity_id"],
                on_conflict_update=False,
            )
            # Pin update_ts to a known past value so any helper-side refresh
            # would produce a strictly newer (current_timestamp) value.
            past_ts = datetime(2000, 1, 1, 0, 0, 0)
            session.execute(
                update(Activity)
                .where(Activity.activity_id == 1)
                .values(update_ts=past_ts)
            )
            session.commit()

            original_ts = (
                session.execute(select(Activity).where(Activity.activity_id == 1))
                .scalar_one()
                .update_ts
            )
            assert original_ts == past_ts

        with Session(engine) as session:
            upsert_model_instances(
                session=session,
                model_instances=[Activity(**kwargs)],
                conflict_columns=["activity_id"],
                on_conflict_update=False,
                returning_columns=["activity_id"],
            )
            session.commit()

            after_ts = (
                session.execute(select(Activity).where(Activity.activity_id == 1))
                .scalar_one()
                .update_ts
            )
            assert after_ts == original_ts

    def test_returning_do_nothing_same_batch_duplicate_keys(self, temp_db):
        """
        Same-batch duplicate conflict keys with ``on_conflict_update=False`` +
        ``returning_columns``: SQLite resolves with first-wins semantics. Exactly one
        row is stored, the result list contains one entry per input row (in input
        order), and every entry reflects the first-input value.

        Pins down a SQLite-specific behavior — PostgreSQL would error here.
        """
        engine = get_engine(temp_db)
        with Session(engine) as session:
            self._seed_user(session)

            ts = datetime(2024, 1, 1, 12, 0, 0, tzinfo=timezone.utc)
            persisted = upsert_model_instances(
                session=session,
                model_instances=[
                    HeartRate(user_id=1, timestamp=ts, value=70),
                    HeartRate(user_id=1, timestamp=ts, value=80),
                ],
                conflict_columns=["user_id", "timestamp"],
                on_conflict_update=False,
                returning_columns=["user_id", "timestamp", "value"],
            )
            session.commit()

            assert session.scalar(select(func.count()).select_from(HeartRate)) == 1
            assert len(persisted) == 2
            assert [p.value for p in persisted] == [70, 70]

    def test_returning_across_chunk_boundaries(self, temp_db):
        """
        RETURNING results are accumulated across chunked statements.

        With 500 HeartRate rows and the SQLite parameter floor, this exercises at least
        two chunks.
        """
        engine = get_engine(temp_db)
        with Session(engine) as session:
            self._seed_user(session)

            records = [
                HeartRate(
                    user_id=1,
                    timestamp=datetime(
                        2024, 1, 1, i // 60, i % 60, 0, tzinfo=timezone.utc
                    ),
                    value=60 + (i % 40),
                )
                for i in range(500)
            ]
            persisted = upsert_model_instances(
                session=session,
                model_instances=records,
                conflict_columns=["user_id", "timestamp"],
                on_conflict_update=True,
                returning_columns=["user_id", "timestamp", "value"],
            )
            session.commit()

            assert len(persisted) == 500
            assert session.scalar(select(func.count()).select_from(HeartRate)) == 500


class TestUpsertModelInstancesNamespace:
    """
    Tests for the ``Column.name`` vs ``Column.key`` namespace handling in
    ``upsert_model_instances``.

    The helper accepts ``conflict_columns`` in the NAMES namespace (matching
    SQLAlchemy's ``index_elements``) and ``update_columns`` / ``returning_columns`` in
    the KEYS namespace (matching ``excluded[...]`` and ``getattr(model_class, ...)``).
    These tests pin down the bug class that surfaces when ``Column.name != Column.key``
    (i.e. a model declared as ``Column('db_name', key='attr_name')``).

    The current production models all declare columns as ``Column(Type, ...)`` with no
    explicit ``name=`` argument, so ``name == key`` everywhere and the bug is not
    exploitable today. These tests guard against future regressions if a divergent model
    is ever added.
    """

    def test_default_update_columns_excludes_pk_with_distinct_name_and_key(
        self, temp_db
    ):
        """
        Default-mode upsert (no explicit ``update_columns``) on a model whose PK has
        ``Column.name != Column.key`` must still exclude the PK from the auto-generated
        update list.

        If the helper builds the exclusion
        set from ``col.name`` instead of ``col.key``, the PK column key
        leaks into ``update_columns``: the resulting ``SET pk = excluded.pk``
        substitutes a fresh rowid on each conflict, silently renumbering the
        PK and breaking any FK that points at it.
        """
        from sqlalchemy import Column, Integer, String, text
        from sqlalchemy.orm import declarative_base

        engine = get_engine(temp_db)
        with engine.begin() as conn:
            conn.execute(
                text(
                    "CREATE TABLE namekey_pk ("
                    " db_pk INTEGER PRIMARY KEY AUTOINCREMENT,"
                    " db_uniq TEXT NOT NULL UNIQUE,"
                    " payload TEXT)"
                )
            )

        TempBase = declarative_base()

        class NameKeyPk(TempBase):
            __tablename__ = "namekey_pk"
            pk_attr = Column(
                "db_pk",
                Integer,
                key="pk_attr",
                primary_key=True,
                autoincrement=True,
            )
            uniq_attr = Column(
                "db_uniq", String, key="uniq_attr", nullable=False, unique=True
            )
            payload = Column(String)

        with Session(engine) as session:
            persisted1 = upsert_model_instances(
                session=session,
                model_instances=[NameKeyPk(uniq_attr="A", payload="first")],
                conflict_columns=["db_uniq"],
                on_conflict_update=True,
                returning_columns=["pk_attr"],
            )
            session.commit()
            pk1 = persisted1[0].pk_attr
            assert pk1 is not None

            # Re-upsert same uniq → conflict path. PK must remain stable; if
            # PK exclusion was built from col.name (which would not appear in
            # the col.key-keyed model_columns set), pk_attr would NOT be
            # excluded from update_columns and SQLite would assign a new
            # rowid on the SET.
            persisted2 = upsert_model_instances(
                session=session,
                model_instances=[NameKeyPk(uniq_attr="A", payload="second")],
                conflict_columns=["db_uniq"],
                on_conflict_update=True,
                returning_columns=["pk_attr"],
            )
            session.commit()
            assert persisted2[0].pk_attr == pk1

            count = session.scalar(text("SELECT COUNT(*) FROM namekey_pk"))
            assert count == 1
            payload = session.scalar(text("SELECT payload FROM namekey_pk"))
            assert payload == "second"

    def test_insert_ignore_returning_with_name_key_divergent_conflict_column(
        self, temp_db
    ):
        """
        The ``on_conflict_update=False`` + ``returning_columns`` no-op DO UPDATE trick
        must translate ``conflict_columns[0]`` (a NAME) to its key before indexing
        ``excluded[...]`` and building ``set_``.

        Without the translation this path would ``KeyError`` on any model with
        ``Column.name != Column.key``.
        """
        from sqlalchemy import Column, Integer, String, text
        from sqlalchemy.orm import declarative_base

        engine = get_engine(temp_db)
        with engine.begin() as conn:
            conn.execute(
                text(
                    "CREATE TABLE namekey_ignore ("
                    " db_pk INTEGER PRIMARY KEY AUTOINCREMENT,"
                    " db_uniq TEXT NOT NULL UNIQUE,"
                    " payload TEXT)"
                )
            )

        TempBase = declarative_base()

        class NameKeyIgnore(TempBase):
            __tablename__ = "namekey_ignore"
            pk_attr = Column(
                "db_pk",
                Integer,
                key="pk_attr",
                primary_key=True,
                autoincrement=True,
            )
            uniq_attr = Column(
                "db_uniq", String, key="uniq_attr", nullable=False, unique=True
            )
            payload = Column(String)

        with Session(engine) as session:
            persisted = upsert_model_instances(
                session=session,
                model_instances=[NameKeyIgnore(uniq_attr="A", payload="x")],
                conflict_columns=["db_uniq"],
                on_conflict_update=False,
                returning_columns=["pk_attr", "uniq_attr"],
            )
            session.commit()

            assert len(persisted) == 1
            assert persisted[0].uniq_attr == "A"
            assert persisted[0].pk_attr is not None

    @pytest.mark.parametrize(
        "kwargs, message",
        [
            ({"only_if_greater": []}, "non-empty"),
            ({"only_if_greater": ["nope"]}, "not present"),
            (
                {"only_if_greater": ["value"], "on_conflict_update": False},
                "requires",
            ),
            (
                {"only_if_greater": ["value"], "returning_columns": ["value"]},
                "requires",
            ),
        ],
    )
    def test_only_if_greater_rejects_invalid_arguments(self, temp_db, kwargs, message):
        """
        Invalid ``only_if_greater`` arguments fail before anything is written.
        """
        reading = HeartRate(
            user_id=1, timestamp=datetime(2025, 1, 1, tzinfo=timezone.utc), value=60
        )
        with Session(get_engine(temp_db)) as session:
            with pytest.raises(ValueError, match=message):
                upsert_model_instances(
                    session=session,
                    model_instances=[reading],
                    conflict_columns=["user_id", "timestamp"],
                    **kwargs,
                )
