"""
Tests for the GEAR data type, from API pagination to stored activity links.
"""

import json
from datetime import date
from pathlib import Path
from typing import Any, Dict, List, Optional
from unittest.mock import MagicMock, patch

import pytest
from click.testing import CliRunner
from sqlalchemy import select
from sqlalchemy.orm import Session

from garmin_health_data.cli import extract as extract_command
from garmin_health_data.constants import GARMIN_FILE_TYPES, GearTotals
from garmin_health_data.db import create_tables, get_gear_totals, get_session
from garmin_health_data.extractor import GarminExtractor, extract
from garmin_health_data.garmin_client import api
from garmin_health_data.models import ActivityGear, Gear, User
from garmin_health_data.processor import GarminProcessor
from garmin_health_data.processor_helpers import FileSet

USER_ID = 123456789


def _gear_item(uuid: str, count: int = 2, **overrides: Any) -> Dict[str, Any]:
    """
    Build a gear item as returned by the gear list wrapper.

    :param uuid: Gear ID.
    :param count: Number of linked activities, which the usage totals scale with.
    :param overrides: Fields to add or replace.
    :return: Gear item.
    """
    return {
        "uuid": uuid,
        "gearType": "SHOES",
        "status": "ACTIVE",
        "brand": "Brand",
        "model": "Model",
        "usageType": "DISTANCE",
        "maxUsageDistanceMeters": 650000.0,
        "maxUsageDurationSeconds": 0,
        "firstUseDate": "2026-12-04",
        "numActivitiesLinked": count,
        "distanceUsedMeters": count * 1000.5,
        "durationUsedSeconds": count * 300,
        "processing": False,
        **overrides,
    }


class TestGetGear:
    """
    Tests for :func:`api.get_gear`.
    """

    def test_fetches_active_and_retired_and_normalizes(self) -> None:
        """
        Both statuses are requested, UUID dashes removed and missing counts set to 0.
        """
        client = MagicMock()
        client._connectapi.side_effect = [
            [{"uuid": "aa-bb", "numActivitiesLinked": 3}],
            [{"uuid": "ccdd"}],
        ]

        result = api.get_gear(client)

        assert result == [
            {"uuid": "aabb", "numActivitiesLinked": 3},
            {"uuid": "ccdd", "numActivitiesLinked": 0},
        ]
        statuses = [
            call.kwargs["params"]["gearStatuses"]
            for call in client._connectapi.call_args_list
        ]
        assert statuses == ["ACTIVE", "RETIRED"]

    def test_paginates_until_short_page(self) -> None:
        """
        A full page triggers another request at the next offset.
        """
        items = [{"uuid": f"{i:04d}"} for i in range(api.GEAR_LIST_PAGE_SIZE + 1)]
        client = MagicMock()
        client._connectapi.side_effect = [items[:-1], items[-1:], []]

        assert len(api.get_gear(client)) == len(items)

        starts = [
            call.kwargs["params"]["start"] for call in client._connectapi.call_args_list
        ]
        assert starts == ["0", str(api.GEAR_LIST_PAGE_SIZE), "0"]

    def test_no_content_response_means_no_gear(self) -> None:
        """
        The empty dict returned for HTTP 204 is treated as an empty list.
        """
        client = MagicMock()
        client._connectapi.return_value = {}

        assert api.get_gear(client) == []

    @pytest.mark.parametrize("page", [{"error": "x"}, [{"brand": "no uuid"}]])
    def test_unexpected_response_raises(self, page: Any) -> None:
        """
        A malformed list must fail instead of looking like deleted gear.
        """
        client = MagicMock()
        client._connectapi.return_value = page

        with pytest.raises(ValueError):
            api.get_gear(client)


class TestGetGearActivityIds:
    """
    Tests for :func:`api.get_gear_activity_ids`.
    """

    @staticmethod
    def _paged_client(total: int, page_cap: int, first_offset: int) -> MagicMock:
        """
        Build a client serving activities 0..total-1 with a server-side page cap.

        :param total: Number of linked activities.
        :param page_cap: Largest page the server returns.
        :param first_offset: Value of ``start`` that refers to the first activity.
        :return: Mock client.
        """

        def respond(_url: str, params: Dict[str, str]) -> List[Dict[str, int]]:
            begin = max(int(params["start"]) - first_offset, 0)

            return [{"activityId": i} for i in range(total)[begin : begin + page_cap]]

        client = MagicMock()
        client._connectapi.side_effect = respond

        return client

    @pytest.mark.parametrize("first_offset", [0, 1])
    def test_returns_every_activity_once(self, first_offset: int) -> None:
        """
        Pages are complete and free of repeats for both 0- and 1-based offsets.
        """
        client = self._paged_client(total=11, page_cap=4, first_offset=first_offset)

        assert api.get_gear_activity_ids(client, "aabb", 11) == list(range(11))

    def test_single_request_when_first_page_is_complete(self) -> None:
        """
        No extra request is made once the expected count is reached.
        """
        client = self._paged_client(total=5, page_cap=1000, first_offset=1)

        api.get_gear_activity_ids(client, "aabb", 5)

        client._connectapi.assert_called_once()

    def test_stops_when_fewer_activities_than_expected(self) -> None:
        """
        A too high expected count ends the loop instead of requesting forever.
        """
        client = self._paged_client(total=3, page_cap=1000, first_offset=1)

        assert api.get_gear_activity_ids(client, "aabb", 10) == [0, 1, 2]


class TestExtractGear:
    """
    Tests for GEAR handling in :class:`GarminExtractor`.
    """

    @staticmethod
    def _run(
        tmp_path: Path,
        gear: List[Dict[str, Any]],
        known: Optional[Dict[str, GearTotals]] = None,
        activity_ids: Any = None,
    ) -> tuple:
        """
        Run a GEAR extraction against a mocked client.

        :param tmp_path: Ingest directory.
        :param gear: Gear returned by the client.
        :param known: Stored totals.
        :param activity_ids: Side effect for the linked activities call.
        :return: Tuple of extractor and saved items by UUID, None if nothing was saved.
        """
        day = date(2026, 12, 30)
        extractor = GarminExtractor(day, day, tmp_path, ["GEAR"], known)
        extractor.user_id = USER_ID
        extractor.garmin_client = MagicMock()
        extractor.garmin_client.get_gear.return_value = gear
        extractor.garmin_client.get_gear_activity_ids.side_effect = activity_ids or (
            lambda _uuid, count: list(range(count))
        )

        with patch("garmin_health_data.extractor.time.sleep"):
            files = extractor.extract_garmin_data()

        if not files:
            return extractor, None

        saved = {item["uuid"]: item for item in json.loads(files[0].read_text())}

        return extractor, saved

    def test_only_changed_gear_is_fetched(self, tmp_path: Path) -> None:
        """
        New gear and gear with any changed total is fetched, unchanged gear is not.
        """
        known = {
            "same": GearTotals(2, 2001.0, 600),
            "fewer": GearTotals(3, 3001.5, 900),
            "swapped": GearTotals(2, 1500.0, 600),
        }
        gear = [_gear_item(uuid) for uuid in ("same", "fewer", "swapped", "new")]

        extractor, saved = self._run(tmp_path, gear, known)

        assert {uuid: item["activityIds"] for uuid, item in saved.items()} == {
            "same": None,
            "fewer": [0, 1],
            "swapped": [0, 1],
            "new": [0, 1],
        }
        assert extractor.failures == []

    def test_gear_still_processing_is_deferred(self, tmp_path: Path) -> None:
        """
        Gear whose totals Garmin is still computing is left for a later run.
        """
        extractor, saved = self._run(tmp_path, [_gear_item("a", processing=True)])

        assert saved["a"]["activityIds"] is None
        extractor.garmin_client.get_gear_activity_ids.assert_not_called()

    def test_failure_is_isolated_per_item(self, tmp_path: Path) -> None:
        """
        An error and an incomplete list are recorded without affecting other gear.
        """

        def respond(uuid: str, count: int) -> List[int]:
            if uuid == "error":
                raise KeyError("activityId")

            return list(range(count - 1 if uuid == "short" else count))

        gear = [_gear_item(uuid) for uuid in ("error", "short", "good")]

        extractor, saved = self._run(tmp_path, gear, activity_ids=respond)

        assert saved["error"]["activityIds"] is None
        assert saved["short"]["activityIds"] is None
        assert saved["good"]["activityIds"] == [0, 1]
        assert [failure.data_type for failure in extractor.failures] == ["GEAR"] * 2

    def test_failed_gear_list_saves_nothing(self, tmp_path: Path) -> None:
        """
        A failed list call must not produce a file that deletes stored gear.
        """
        day = date(2026, 12, 30)
        known = {"a": GearTotals(1, 1.0, 1)}
        extractor = GarminExtractor(day, day, tmp_path, ["GEAR"], known)
        extractor.user_id = USER_ID
        extractor.garmin_client = MagicMock()
        extractor.garmin_client.get_gear.side_effect = ValueError("bad response")

        assert extractor.extract_garmin_data() == []
        assert list(tmp_path.iterdir()) == []
        assert len(extractor.failures) == 1

    def test_empty_gear_saved_only_when_gear_is_stored(self, tmp_path: Path) -> None:
        """
        An empty list is only worth saving when there is stored gear to delete.
        """
        assert self._run(tmp_path, [])[1] is None
        assert self._run(tmp_path, [], {"a": GearTotals(1, 1.0, 1)})[1] == {}

    @patch("garmin_health_data.auth.discover_accounts")
    @patch("garmin_health_data.extractor.GarminExtractor")
    def test_extract_passes_totals_per_account(
        self, mock_extractor_class: MagicMock, mock_discover: MagicMock, tmp_path: Path
    ) -> None:
        """
        Each account only gets its own stored totals.
        """
        mock_discover.return_value = [("1", Path("/1")), ("2", Path("/2"))]
        totals = {"a": GearTotals(1, 1.0, 1)}

        extract(
            tmp_path,
            "2026-12-29",
            "2026-12-30",
            data_types=["GEAR"],
            gear_totals_by_user={"1": totals},
        )

        passed = [
            call.kwargs["known_gear_totals"]
            for call in mock_extractor_class.call_args_list
        ]
        assert passed == [totals, None]


class TestProcessGear:
    """
    Tests for GEAR processing against a real database.
    """

    @staticmethod
    def _process(session: Session, tmp_path: Path, items: List[Dict[str, Any]]) -> None:
        """
        Process a GEAR file through the regular file set routing.

        :param session: SQLAlchemy session.
        :param tmp_path: Directory for the GEAR file.
        :param items: Gear items to write to the file.
        """
        path = tmp_path / f"{USER_ID}_GEAR_2026-12-30T12-00-00Z.json"
        path.write_text(json.dumps(items))
        file_set = FileSet(file_paths=[path], files={GARMIN_FILE_TYPES.GEAR: [path]})
        GarminProcessor(file_set, session).process_file_set(file_set, session)
        session.commit()
        session.expire_all()

    @staticmethod
    def _links(session: Session) -> set:
        """
        Read all stored links.

        :param session: SQLAlchemy session.
        :return: Set of ``(gear_id, activity_id)`` tuples.
        """
        rows = session.execute(select(ActivityGear.gear_id, ActivityGear.activity_id))

        return {tuple(row) for row in rows}

    def test_stores_gear_and_links(self, db_session: Session, tmp_path: Path) -> None:
        """
        Gear is stored with links to activities that are not in the database.
        """
        bike = _gear_item(
            "bike", 1, gearType="BIKE", status="RETIRED", retireDate="2026-12-20"
        )
        items = [
            {**_gear_item("shoe"), "activityIds": [1, 2]},
            {**bike, "activityIds": [1]},
        ]

        self._process(db_session, tmp_path, items)

        shoe = db_session.get(Gear, "shoe")
        assert (shoe.user_id, shoe.gear_type, shoe.brand) == (USER_ID, "SHOES", "Brand")
        assert shoe.first_use_date == date(2026, 12, 4)
        assert (shoe.activity_count, shoe.distance, shoe.duration) == (2, 2001.0, 600)
        assert db_session.get(Gear, "bike").retire_date == date(2026, 12, 20)
        assert self._links(db_session) == {("shoe", 1), ("shoe", 2), ("bike", 1)}

    def test_removed_and_swapped_links(
        self, db_session: Session, tmp_path: Path
    ) -> None:
        """
        Links are replaced for refreshed gear, including when none are left.
        """
        self._process(
            db_session,
            tmp_path,
            [
                {**_gear_item("a"), "activityIds": [1, 2]},
                {**_gear_item("b", 1), "activityIds": [3]},
            ],
        )
        self._process(
            db_session,
            tmp_path,
            [
                {**_gear_item("a", 0), "activityIds": []},
                {**_gear_item("b", 2), "activityIds": [2, 3]},
            ],
        )

        assert self._links(db_session) == {("b", 2), ("b", 3)}

    def test_unfetched_links_keep_old_totals(
        self, db_session: Session, tmp_path: Path
    ) -> None:
        """
        Without fetched links only descriptive columns change, so a retry is triggered.
        """
        self._process(
            db_session, tmp_path, [{**_gear_item("a"), "activityIds": [1, 2]}]
        )
        self._process(
            db_session,
            tmp_path,
            [
                {**_gear_item("a", 5, name="Renamed"), "activityIds": None},
                {**_gear_item("new", 5), "activityIds": None},
            ],
        )

        assert db_session.get(Gear, "a").name == "Renamed"
        assert db_session.get(Gear, "a").activity_count == 2
        assert db_session.get(Gear, "new").activity_count is None
        assert self._links(db_session) == {("a", 1), ("a", 2)}

    def test_deleted_gear_cascades_for_own_user_only(
        self, db_session: Session, tmp_path: Path
    ) -> None:
        """
        Gear missing from the file is deleted with its links, other users' gear is not.
        """
        db_session.add(User(user_id=1))
        db_session.flush()
        db_session.add(Gear(gear_id="other", user_id=1))
        db_session.flush()
        db_session.add(ActivityGear(gear_id="other", activity_id=9))
        self._process(
            db_session, tmp_path, [{**_gear_item("a"), "activityIds": [1, 2]}]
        )

        self._process(db_session, tmp_path, [])

        assert db_session.execute(select(Gear.gear_id)).scalars().all() == ["other"]
        assert self._links(db_session) == {("other", 9)}


def test_cli_passes_stored_totals_to_extraction(tmp_path: Path) -> None:
    """
    Totals round-trip from the database to the extraction step.
    """
    db_path = str(tmp_path / "test.db")
    create_tables(db_path)
    with get_session(db_path) as session:
        session.add(User(user_id=USER_ID))
        session.flush()
        session.add(
            Gear(gear_id="a", user_id=USER_ID, activity_count=2, distance=49306.8696)
        )

    expected = {str(USER_ID): {"a": GearTotals(2, 49306.8696, None)}}
    assert get_gear_totals(db_path) == expected

    result = {
        "garmin_files": 0,
        "activity_files": 0,
        "failures": [],
        "failed_accounts": [],
    }
    with (
        patch("garmin_health_data.cli.ensure_authenticated"),
        patch(
            "garmin_health_data.cli.extract_data", return_value=result
        ) as mock_extract,
    ):
        invocation = CliRunner().invoke(
            extract_command, ["--db-path", db_path, "--data-types", "GEAR"]
        )

    assert invocation.exit_code == 0, invocation.output
    assert mock_extract.call_args.kwargs["gear_totals_by_user"] == expected
