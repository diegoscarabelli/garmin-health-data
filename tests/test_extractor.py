"""
Tests for Garmin exercise sets extraction.
"""

import io
import json
import socket
import zipfile
from datetime import date
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from garmin_health_data.constants import GARMIN_DATA_REGISTRY
from garmin_health_data.extractor import (
    GarminExtractor,
    _detect_format_from_magic,
    _utc_midday_stamp,
    extract,
)

# Minimal valid FIT file header (14 bytes).
# Bytes 8–11 are the ANT+ FIT protocol magic: b'.FIT'.
_FIT_MAGIC = b"\x0e\x10\x00\x00\x00\x00\x00\x00.FIT\x00\x00"

_TCX_CONTENT = b'<?xml version="1.0" encoding="UTF-8"?><TrainingCenterDatabase/>'
_GPX_CONTENT = b'<?xml version="1.0"?><gpx version="1.1"/>'
_KML_CONTENT = b'<?xml version="1.0"?><kml/>'


class TestExtractExerciseSets:
    """
    Tests for exercise sets extraction methods.
    """

    @pytest.fixture
    def temp_dir(self, tmp_path):
        """
        Create temporary directory for testing.

        :param tmp_path: Pytest tmp_path fixture.
        :return: Temporary directory path.
        """
        return tmp_path

    @pytest.fixture
    def extractor(self, temp_dir: Path) -> GarminExtractor:
        """
        Create GarminExtractor instance for testing.

        :param temp_dir: Temporary directory fixture.
        :return: GarminExtractor instance.
        """
        return GarminExtractor(
            start_date=date(2025, 1, 1),
            end_date=date(2025, 1, 3),
            ingest_dir=temp_dir,
        )

    @pytest.fixture
    def mock_garmin_client(self) -> MagicMock:
        """
        Create mock Garmin client for testing.

        :return: Mock Garmin client instance.
        """
        mock_client = MagicMock()
        mock_client.full_name = "Test User"
        return mock_client

    def test_extract_exercise_sets_success(
        self, extractor, mock_garmin_client, temp_dir
    ) -> None:
        """
        Test successful exercise sets extraction.

        :param extractor: GarminExtractor fixture.
        :param mock_garmin_client: Mock Garmin client fixture.
        :param temp_dir: Temporary directory fixture.
        """
        # Arrange.
        extractor.garmin_client = mock_garmin_client
        extractor.user_id = "123456789"

        exercise_data = {
            "activityId": 22320029355,
            "exerciseSets": [
                {
                    "messageIndex": 0,
                    "setType": "ACTIVE",
                    "duration": 45.0,
                    "repetitionCount": 10,
                    "weight": 452000.0,
                    "exercises": [
                        {
                            "category": "BENCH_PRESS",
                            "name": "BARBELL_BENCH_PRESS",
                            "probability": 0.98,
                        }
                    ],
                }
            ],
        }
        mock_garmin_client.get_activity_exercise_sets.return_value = exercise_data

        # Act.
        result = extractor._extract_exercise_sets(22320029355, "2025-01-01T12-00-00Z")

        # Assert.
        assert result is not None
        assert result.exists()
        assert "EXERCISE_SETS" in result.name
        assert result.name.endswith(".json")

        # Verify file contents.
        with open(result, "r") as f:
            saved_data = json.load(f)
        assert saved_data["activityId"] == 22320029355
        assert len(saved_data["exerciseSets"]) == 1

    def test_extract_exercise_sets_no_data(self, extractor, mock_garmin_client) -> None:
        """
        Test exercise sets extraction with no data returned.

        :param extractor: GarminExtractor fixture.
        :param mock_garmin_client: Mock Garmin client fixture.
        """
        # Arrange.
        extractor.garmin_client = mock_garmin_client
        extractor.user_id = "123456789"
        mock_garmin_client.get_activity_exercise_sets.return_value = {
            "activityId": 12345,
            "exerciseSets": None,
        }

        # Act.
        result = extractor._extract_exercise_sets(12345, "2025-01-01T12-00-00Z")

        # Assert.
        assert result is None

    def test_extract_exercise_sets_api_error(
        self, extractor, mock_garmin_client
    ) -> None:
        """
        Test exercise sets extraction with API error.

        :param extractor: GarminExtractor fixture.
        :param mock_garmin_client: Mock Garmin client fixture.
        """
        # Arrange.
        extractor.garmin_client = mock_garmin_client
        extractor.user_id = "123456789"
        mock_garmin_client.get_activity_exercise_sets.side_effect = Exception(
            "API error"
        )

        # Act.
        result = extractor._extract_exercise_sets(12345, "2025-01-01T12-00-00Z")

        # Assert.
        assert result is None

    @patch("garmin_health_data.extractor.time.sleep")
    def test_fit_extraction_triggers_exercise_sets(
        self,
        mock_sleep,
        extractor,
        mock_garmin_client,
        temp_dir,
    ) -> None:
        """
        Test that extract_fit_activities fetches exercise sets for strength training
        activities.

        :param mock_sleep: Mock sleep function.
        :param extractor: GarminExtractor fixture.
        :param mock_garmin_client: Mock Garmin client fixture.
        :param temp_dir: Temporary directory fixture.
        """
        # Arrange.
        extractor.garmin_client = mock_garmin_client
        extractor.user_id = "123456789"

        activities = [
            {
                "activityId": "22320029355",
                "startTimeLocal": "2025-01-01T10:00:00.000",
                "activityType": {
                    "typeId": 71,
                    "typeKey": "strength_training",
                },
            },
        ]
        mock_garmin_client.get_activities_by_date.return_value = activities

        # Create mock ZIP file.
        zip_buffer = io.BytesIO()
        with zipfile.ZipFile(zip_buffer, "w") as zip_file:
            zip_file.writestr("activity.fit", _FIT_MAGIC)
        zip_buffer.seek(0)
        mock_garmin_client.download_activity.return_value = zip_buffer.getvalue()

        # Mock exercise sets API.
        mock_garmin_client.get_activity_exercise_sets.return_value = {
            "activityId": 22320029355,
            "exerciseSets": [
                {"messageIndex": 0, "setType": "ACTIVE"},
            ],
        }

        # Act.
        result = extractor.extract_fit_activities()

        # Assert - both FIT and exercise sets files saved.
        assert len(result) == 2
        mock_garmin_client.get_activity_exercise_sets.assert_called_once_with(
            "22320029355"
        )

        fit_files = list(temp_dir.glob("*.fit"))
        json_files = list(temp_dir.glob("*.json"))
        assert len(fit_files) == 1
        assert len(json_files) == 1
        assert "EXERCISE_SETS" in json_files[0].name

    @patch("garmin_health_data.extractor.time.sleep")
    def test_fit_extraction_skips_exercise_sets_for_running(
        self,
        mock_sleep,
        extractor,
        mock_garmin_client,
        temp_dir,
    ) -> None:
        """
        Test that extract_fit_activities does not fetch exercise sets for non-strength
        activities.

        :param mock_sleep: Mock sleep function.
        :param extractor: GarminExtractor fixture.
        :param mock_garmin_client: Mock Garmin client fixture.
        :param temp_dir: Temporary directory fixture.
        """
        # Arrange.
        extractor.garmin_client = mock_garmin_client
        extractor.user_id = "123456789"

        activities = [
            {
                "activityId": "99999",
                "startTimeLocal": "2025-01-01T10:00:00.000",
                "activityType": {
                    "typeId": 1,
                    "typeKey": "running",
                },
            },
        ]
        mock_garmin_client.get_activities_by_date.return_value = activities

        # Create mock ZIP file.
        zip_buffer = io.BytesIO()
        with zipfile.ZipFile(zip_buffer, "w") as zip_file:
            zip_file.writestr("activity.fit", _FIT_MAGIC)
        zip_buffer.seek(0)
        mock_garmin_client.download_activity.return_value = zip_buffer.getvalue()

        # Act.
        result = extractor.extract_fit_activities()

        # Assert - only FIT file, no exercise sets fetch.
        assert len(result) == 1
        mock_garmin_client.get_activity_exercise_sets.assert_not_called()


class TestExtractFunctionExerciseSets:
    """
    Tests for extract() function with EXERCISE_SETS data type.
    """

    @patch("garmin_health_data.auth.discover_accounts")
    @patch("garmin_health_data.extractor.GarminExtractor")
    def test_exercise_sets_triggers_fit_extraction(
        self, mock_extractor_class, mock_discover
    ) -> None:
        """
        Test that data_types=["EXERCISE_SETS"] triggers extract_fit_activities.

        :param mock_extractor_class: Mock GarminExtractor class.
        :param mock_discover: Mock discover_accounts function.
        """
        # Arrange.
        mock_discover.return_value = [
            ("123456789", Path("/fake/token/dir")),
        ]

        mock_extractor = MagicMock()
        mock_extractor.extract_fit_activities.return_value = [
            Path("activity.fit"),
            Path("exercise_sets.json"),
        ]
        mock_extractor.extract_garmin_data.return_value = []
        mock_extractor_class.return_value = mock_extractor

        # Act.
        extract(
            Path("/tmp/test"),
            "2025-01-01",
            "2025-01-03",
            data_types=["EXERCISE_SETS"],
        )

        # Assert - extract_fit_activities should be called.
        mock_extractor.extract_fit_activities.assert_called_once()
        mock_extractor.extract_garmin_data.assert_called_once()

        # Verify authenticate is called with the discovered token dir.
        mock_extractor.authenticate.assert_called_once_with(
            token_store_dir=str(Path("/fake/token/dir"))
        )


class TestExtractMultiAccount:
    """
    Tests for multi-account extraction in extract() function.
    """

    @patch("garmin_health_data.auth.discover_accounts")
    @patch("garmin_health_data.extractor.GarminExtractor")
    def test_multi_account_success(self, mock_extractor_class, mock_discover):
        """
        Two accounts are extracted sequentially, each with own token dir.
        """
        mock_discover.return_value = [
            ("11111111", Path("/tokens/11111111")),
            ("22222222", Path("/tokens/22222222")),
        ]

        mock_extractor = MagicMock()
        mock_extractor.extract_garmin_data.return_value = [Path("file1.json")]
        mock_extractor.extract_fit_activities.return_value = [Path("fit1.fit")]
        mock_extractor_class.return_value = mock_extractor

        result = extract(Path("/tmp/test"), "2025-01-01", "2025-01-03")

        assert mock_extractor_class.call_count == 2
        assert mock_extractor.authenticate.call_count == 2

        # Verify each account gets its own token_store_dir.
        calls = mock_extractor.authenticate.call_args_list
        assert calls[0].kwargs["token_store_dir"] == str(Path("/tokens/11111111"))
        assert calls[1].kwargs["token_store_dir"] == str(Path("/tokens/22222222"))

        assert result["garmin_files"] == 2
        assert result["activity_files"] == 2

    @patch("garmin_health_data.auth.discover_accounts")
    @patch("garmin_health_data.extractor.GarminExtractor")
    def test_account_filter(self, mock_extractor_class, mock_discover):
        """
        Only matching accounts are extracted when filter is provided.
        """
        mock_discover.return_value = [
            ("11111111", Path("/tokens/11111111")),
            ("22222222", Path("/tokens/22222222")),
        ]

        mock_extractor = MagicMock()
        mock_extractor.extract_garmin_data.return_value = [Path("file1.json")]
        mock_extractor.extract_fit_activities.return_value = []
        mock_extractor_class.return_value = mock_extractor

        result = extract(
            Path("/tmp/test"),
            "2025-01-01",
            "2025-01-03",
            accounts=["11111111"],
        )

        # Only one extractor created for matching account.
        assert mock_extractor_class.call_count == 1
        assert result["garmin_files"] == 1

    @patch("garmin_health_data.auth.discover_accounts")
    @patch("garmin_health_data.extractor.GarminExtractor")
    def test_account_filter_no_match(self, mock_extractor_class, mock_discover):
        """
        Returns zero counts when account filter matches no discovered accounts.
        """
        mock_discover.return_value = [
            ("11111111", Path("/tokens/11111111")),
        ]

        result = extract(
            Path("/tmp/test"),
            "2025-01-01",
            "2025-01-03",
            accounts=["99999999"],
        )

        mock_extractor_class.assert_not_called()
        assert result["garmin_files"] == 0
        assert result["activity_files"] == 0
        assert result["failures"] == []
        assert result["failed_accounts"] == []

    def test_accounts_string_raises(self):
        """
        Raises ValueError when accounts is a bare string instead of a list.
        """
        with pytest.raises(ValueError, match="must be a list or tuple"):
            extract(
                Path("/tmp/test"),
                "2025-01-01",
                "2025-01-03",
                accounts="12345678",
            )

    @patch("garmin_health_data.auth.discover_accounts")
    @patch("garmin_health_data.extractor.GarminExtractor")
    def test_error_isolation(self, mock_extractor_class, mock_discover):
        """
        One failing account does not block others.
        """
        mock_discover.return_value = [
            ("11111111", Path("/tokens/11111111")),
            ("22222222", Path("/tokens/22222222")),
        ]

        # First extractor fails on authenticate, second succeeds.
        failing_extractor = MagicMock()
        failing_extractor.authenticate.side_effect = RuntimeError("Auth failed")

        succeeding_extractor = MagicMock()
        succeeding_extractor.extract_garmin_data.return_value = [Path("file1.json")]
        succeeding_extractor.extract_fit_activities.return_value = []

        mock_extractor_class.side_effect = [failing_extractor, succeeding_extractor]

        result = extract(Path("/tmp/test"), "2025-01-01", "2025-01-03")

        # Second account still processed.
        assert result["garmin_files"] == 1
        succeeding_extractor.extract_garmin_data.assert_called_once()

    @patch("garmin_health_data.auth.discover_accounts")
    @patch("garmin_health_data.extractor.GarminExtractor")
    def test_all_accounts_fail(self, mock_extractor_class, mock_discover):
        """
        Returns zero counts when all accounts fail.
        """
        mock_discover.return_value = [
            ("11111111", Path("/tokens/11111111")),
        ]

        mock_extractor = MagicMock()
        mock_extractor.authenticate.side_effect = RuntimeError("Auth failed")
        mock_extractor_class.return_value = mock_extractor

        result = extract(Path("/tmp/test"), "2025-01-01", "2025-01-03")

        assert result["garmin_files"] == 0
        assert result["activity_files"] == 0
        assert result["failures"] == []
        # Both accounts failed; both should be in failed_accounts.
        assert len(result["failed_accounts"]) > 0

    @patch("garmin_health_data.auth.discover_accounts")
    @patch("garmin_health_data.extractor.GarminExtractor")
    def test_partial_failures_preserved_when_account_crashes(
        self, mock_extractor_class, mock_discover
    ):
        """
        Per-date / per-data-type / per-activity failures recorded BEFORE an account-
        level crash must still appear in the merged ``failures`` list.

        Without the ``finally:`` merge, those granular failures would be dropped when
        the account also raises a fatal exception, so the end-of-run summary would only
        show "account failed" without the per-day detail captured before the crash.
        """
        mock_discover.return_value = [("11111111", Path("/tokens/11111111"))]

        from garmin_health_data.extractor import ExtractionFailure

        mock_extractor = MagicMock()
        mock_extractor.failures = [
            ExtractionFailure(
                data_type="SLEEP",
                date="2025-01-01",
                activity_id="",
                error="GarminConnectionError: 503",
            ),
            ExtractionFailure(
                data_type="SLEEP",
                date="2025-01-02",
                activity_id="",
                error="GarminConnectionError: 503",
            ),
        ]
        # extract_garmin_data succeeds (returns nothing) but
        # extract_fit_activities raises after partial failures were recorded.
        mock_extractor.extract_garmin_data.return_value = []
        mock_extractor.extract_fit_activities.side_effect = RuntimeError(
            "FIT download crashed mid-account"
        )
        mock_extractor_class.return_value = mock_extractor

        result = extract(Path("/tmp/test"), "2025-01-01", "2025-01-03")

        # Account-level crash recorded.
        assert "11111111" in result["failed_accounts"]
        # Pre-crash granular failures preserved (the bug fix).
        assert len(result["failures"]) == 2
        assert {f.date for f in result["failures"]} == {"2025-01-01", "2025-01-02"}


def _make_zip(inner_filename: str, content: bytes) -> bytes:
    """
    Build an in-memory ZIP containing one file.

    :param inner_filename: Name to give the file inside the ZIP.
    :param content: Raw bytes for the inner file.
    :return: ZIP archive bytes.
    """
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr(inner_filename, content)
    return buf.getvalue()


class TestDetectFormatFromMagic:
    """
    Unit tests for ``_detect_format_from_magic``.
    """

    def test_fit_bytes_detected(self) -> None:
        """
        FIT magic at offset 8–11 returns 'fit'.

        :return: None.
        """
        assert _detect_format_from_magic(_FIT_MAGIC) == "fit"

    def test_tcx_detected(self) -> None:
        """
        XML containing TrainingCenterDatabase root element returns 'tcx'.

        :return: None.
        """
        assert _detect_format_from_magic(_TCX_CONTENT) == "tcx"

    def test_gpx_detected(self) -> None:
        """
        XML containing gpx root element returns 'gpx'.

        :return: None.
        """
        assert _detect_format_from_magic(_GPX_CONTENT) == "gpx"

    def test_kml_detected(self) -> None:
        """
        XML containing kml root element returns 'kml'.

        :return: None.
        """
        assert _detect_format_from_magic(_KML_CONTENT) == "kml"

    def test_unknown_returns_none(self) -> None:
        """
        Arbitrary bytes with no recognisable signature return None.

        :return: None.
        """
        assert _detect_format_from_magic(b"SOME_RANDOM_BYTES") is None

    def test_empty_bytes_returns_none(self) -> None:
        """
        Empty byte string returns None (no magic to inspect).

        :return: None.
        """
        assert _detect_format_from_magic(b"") is None

    def test_fit_magic_at_wrong_offset_not_detected(self) -> None:
        """
        b'.FIT' at offset 0 (not 8) must not be mistaken for a FIT file.

        :return: None.
        """
        content = b".FIT" + b"\x00" * 20
        assert _detect_format_from_magic(content) is None

    def test_content_shorter_than_12_bytes_not_fit(self) -> None:
        """
        Content shorter than 12 bytes cannot satisfy the FIT offset check.

        :return: None.
        """
        short = b"\x00" * 8 + b".FI"  # 11 bytes — one short
        assert _detect_format_from_magic(short) is None


class TestExtractActivityContent:
    """
    Unit tests for ``GarminExtractor._extract_activity_content``.
    """

    @pytest.fixture()
    def extractor(self, tmp_path: Path) -> GarminExtractor:
        """
        Return a GarminExtractor instance pointed at a temp directory.

        :param tmp_path: Pytest tmp_path fixture.
        :return: GarminExtractor instance.
        """
        return GarminExtractor(
            start_date=date(2025, 1, 1),
            end_date=date(2025, 1, 1),
            ingest_dir=tmp_path,
        )

    def test_fit_zip_returns_fit_extension(self, extractor: GarminExtractor) -> None:
        """
        ZIP containing a FIT file returns ('fit', content).

        :param extractor: GarminExtractor fixture.
        :return: None.
        """
        raw = _make_zip("12345_ACTIVITY.fit", _FIT_MAGIC)
        result = extractor._extract_activity_content(12345, raw)
        assert result is not None
        ext, content = result
        assert ext == "fit"
        assert content == _FIT_MAGIC

    def test_tcx_zip_returns_tcx_extension(self, extractor: GarminExtractor) -> None:
        """
        ZIP containing a TCX file returns ('tcx', content).

        :param extractor: GarminExtractor fixture.
        :return: None.
        """
        raw = _make_zip("12345.tcx", _TCX_CONTENT)
        result = extractor._extract_activity_content(12345, raw)
        assert result is not None
        ext, content = result
        assert ext == "tcx"
        assert content == _TCX_CONTENT

    def test_gpx_zip_returns_gpx_extension(self, extractor: GarminExtractor) -> None:
        """
        ZIP containing a GPX file returns ('gpx', content).

        :param extractor: GarminExtractor fixture.
        :return: None.
        """
        raw = _make_zip("12345.gpx", _GPX_CONTENT)
        result = extractor._extract_activity_content(12345, raw)
        assert result is not None
        ext, content = result
        assert ext == "gpx"

    def test_empty_zip_returns_none(self, extractor: GarminExtractor) -> None:
        """
        Empty ZIP archive returns None (activity is skipped).

        :param extractor: GarminExtractor fixture.
        :return: None.
        """
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w"):
            pass
        result = extractor._extract_activity_content(12345, buf.getvalue())
        assert result is None

    def test_non_zip_raw_fit_bytes(self, extractor: GarminExtractor) -> None:
        """
        Non-ZIP bytes that are a valid FIT file are returned as 'fit'.

        :param extractor: GarminExtractor fixture.
        :return: None.
        """
        result = extractor._extract_activity_content(12345, _FIT_MAGIC)
        assert result is not None
        ext, content = result
        assert ext == "fit"
        assert content == _FIT_MAGIC

    def test_unknown_magic_falls_back_to_inner_filename_extension(
        self, extractor: GarminExtractor
    ) -> None:
        """
        When magic bytes are inconclusive, the inner filename extension is used.

        :param extractor: GarminExtractor fixture.
        :return: None.
        """
        unknown_content = b"UNKNOWN_FORMAT_BYTES"
        raw = _make_zip("activity.tcx", unknown_content)
        result = extractor._extract_activity_content(12345, raw)
        assert result is not None
        ext, content = result
        assert ext == "tcx"
        assert content == unknown_content

    def test_unknown_magic_and_unknown_extension_returns_bin(
        self, extractor: GarminExtractor
    ) -> None:
        """
        Completely unrecognised format is saved as '.bin'.

        :param extractor: GarminExtractor fixture.
        :return: None.
        """
        unknown_content = b"MYSTERY_BYTES"
        raw = _make_zip("activity.xyz", unknown_content)
        result = extractor._extract_activity_content(12345, raw)
        assert result is not None
        ext, _ = result
        assert ext == "bin"


@patch("garmin_health_data.extractor.time.sleep")
class TestExtractFitActivitiesFormat:
    """
    Integration tests verifying that extract_fit_activities saves files with the correct
    extension based on detected content format.
    """

    @pytest.fixture()
    def extractor(self, tmp_path: Path) -> GarminExtractor:
        """
        Return a GarminExtractor pointed at a temp directory.

        :param tmp_path: Pytest tmp_path fixture.
        :return: GarminExtractor instance.
        """
        inst = GarminExtractor(
            start_date=date(2025, 1, 1),
            end_date=date(2025, 1, 1),
            ingest_dir=tmp_path,
        )
        inst.user_id = "123456789"
        return inst

    def _activities(self, activity_id: str = "99999") -> list:
        """
        Return a minimal activity list fixture.

        :param activity_id: Activity ID string.
        :return: List with one activity dict.
        """
        return [
            {
                "activityId": activity_id,
                "startTimeLocal": "2025-01-01T10:00:00.000",
                "activityType": {"typeId": 1, "typeKey": "running"},
            }
        ]

    def test_fit_content_saved_as_fit(
        self, _mock_sleep, extractor: GarminExtractor, tmp_path: Path
    ) -> None:
        """
        FIT content inside ZIP is saved with a .fit extension.

        :param _mock_sleep: Patched sleep.
        :param extractor: GarminExtractor fixture.
        :param tmp_path: Pytest tmp_path fixture.
        :return: None.
        """
        mock_client = MagicMock()
        mock_client.get_activities_by_date.return_value = self._activities()
        mock_client.download_activity.return_value = _make_zip(
            "99999_ACTIVITY.fit", _FIT_MAGIC
        )
        extractor.garmin_client = mock_client

        paths = extractor.extract_fit_activities()

        assert len(paths) == 1
        assert paths[0].suffix == ".fit"
        assert len(list(tmp_path.glob("*.fit"))) == 1

    def test_tcx_content_saved_as_tcx(
        self, _mock_sleep, extractor: GarminExtractor, tmp_path: Path
    ) -> None:
        """
        TCX content inside ZIP is saved with a .tcx extension, not .fit.

        :param _mock_sleep: Patched sleep.
        :param extractor: GarminExtractor fixture.
        :param tmp_path: Pytest tmp_path fixture.
        :return: None.
        """
        mock_client = MagicMock()
        mock_client.get_activities_by_date.return_value = self._activities()
        mock_client.download_activity.return_value = _make_zip(
            "99999.tcx", _TCX_CONTENT
        )
        extractor.garmin_client = mock_client

        paths = extractor.extract_fit_activities()

        assert len(paths) == 1
        assert paths[0].suffix == ".tcx"
        assert len(list(tmp_path.glob("*.fit"))) == 0
        assert len(list(tmp_path.glob("*.tcx"))) == 1


# --------------------------------------------------------------------------------------
# Failure isolation tests
# --------------------------------------------------------------------------------------


def test_extract_day_by_day_isolates_per_date_failures(tmp_path):
    """
    A transient API failure on one date does not abort extraction of subsequent dates.
    """
    from datetime import date
    from unittest.mock import MagicMock

    from garmin_health_data.constants import GARMIN_DATA_REGISTRY
    from garmin_health_data.extractor import GarminExtractor

    extractor = GarminExtractor(
        start_date=date(2025, 1, 1),
        end_date=date(2025, 1, 3),
        ingest_dir=tmp_path,
        data_types=("SLEEP",),
    )
    extractor.user_id = "test-user"

    sleep_type = GARMIN_DATA_REGISTRY.get_by_name("SLEEP")
    mock_api = MagicMock(
        side_effect=[
            {"value": "ok-day-1"},
            RuntimeError("transient API hiccup"),
            {"value": "ok-day-3"},
        ]
    )
    extractor.garmin_client = MagicMock()
    setattr(extractor.garmin_client, sleep_type.api_method, mock_api)

    saved = extractor._extract_day_by_day(
        sleep_type, date(2025, 1, 1), date(2025, 1, 3)
    )

    assert len(saved) == 2  # two successes, one failure skipped
    assert mock_api.call_count == 3
    assert any(
        "2025-01-02" in f.error or f.date == "2025-01-02" for f in extractor.failures
    )


def test_extract_garmin_data_isolates_per_data_type_failures(tmp_path):
    """
    A failure inside _extract_data_by_type for one type does not abort the others.
    """
    from datetime import date
    from unittest.mock import MagicMock, patch

    from garmin_health_data.extractor import GarminExtractor

    extractor = GarminExtractor(
        start_date=date(2025, 1, 1),
        end_date=date(2025, 1, 1),
        ingest_dir=tmp_path,
        data_types=("SLEEP", "HEART_RATE"),
    )
    extractor.user_id = "test-user"
    extractor.garmin_client = MagicMock()

    fake_path = tmp_path / "fake.json"
    fake_path.write_text("{}")

    def fake_extract(data_type, *_):
        if data_type.name == "SLEEP":
            raise RuntimeError("SLEEP endpoint went away")
        return [fake_path]

    with patch.object(extractor, "_extract_data_by_type", side_effect=fake_extract):
        saved = extractor.extract_garmin_data()

    assert len(saved) == 1  # HEART_RATE succeeded
    assert any(f.data_type == "SLEEP" for f in extractor.failures)


def test_extract_fit_activities_handles_list_call_failure(tmp_path):
    """
    If activity-list API call fails, returns empty and records ACTIVITIES_LIST failure.
    """
    from datetime import date
    from unittest.mock import MagicMock

    from garmin_health_data.extractor import GarminExtractor

    extractor = GarminExtractor(
        start_date=date(2025, 1, 1),
        end_date=date(2025, 1, 1),
        ingest_dir=tmp_path,
        data_types=("ACTIVITY",),
    )
    extractor.user_id = "test-user"
    extractor.garmin_client = MagicMock()
    extractor.garmin_client.get_activities_by_date.side_effect = RuntimeError(
        "list endpoint 500"
    )

    result = extractor.extract_fit_activities()

    assert result == []
    assert any(f.data_type == "ACTIVITIES_LIST" for f in extractor.failures)
    extractor.garmin_client.download_activity.assert_not_called()


def test_extract_fit_activities_isolates_per_activity_failures(tmp_path):
    """
    A non-connection exception during one download does not abort the loop.
    """
    from datetime import date
    from unittest.mock import MagicMock

    from garmin_health_data.extractor import GarminExtractor

    extractor = GarminExtractor(
        start_date=date(2025, 1, 1),
        end_date=date(2025, 1, 1),
        ingest_dir=tmp_path,
        data_types=("ACTIVITY",),
    )
    extractor.user_id = "test-user"
    extractor.garmin_client = MagicMock()
    extractor.garmin_client.get_activities_by_date.return_value = [
        {
            "activityId": 1,
            "startTimeLocal": "2025-01-01 10:00:00",
            "activityType": {"typeKey": "running"},
        },
        {
            "activityId": 2,
            "startTimeLocal": "2025-01-01 12:00:00",
            "activityType": {"typeKey": "running"},
        },
    ]
    # First raises non-connection; second returns content that fails magic
    # detection -> _extract_activity_content returns None -> continues.
    extractor.garmin_client.download_activity.side_effect = [
        ValueError("boom"),
        b"not-a-fit-or-anything",
    ]

    extractor.extract_fit_activities()

    # Both attempts processed; first recorded as failure.
    assert any(
        f.activity_id == "1" and f.data_type == "ACTIVITY" for f in extractor.failures
    )
    # Loop did not abort: second download_activity call was attempted.
    assert extractor.garmin_client.download_activity.call_count == 2


def test_extract_fit_activities_reads_activities_list_from_disk(tmp_path):
    """
    When an ACTIVITIES_LIST JSON file exists in ingest_dir, the API is NOT called.
    """
    import json
    from datetime import date
    from unittest.mock import MagicMock

    from garmin_health_data.extractor import GarminExtractor

    extractor = GarminExtractor(
        start_date=date(2025, 1, 1),
        end_date=date(2025, 1, 1),
        ingest_dir=tmp_path,
        data_types=("ACTIVITY",),
    )
    extractor.user_id = "test-user"
    extractor.garmin_client = MagicMock()

    list_file = tmp_path / ("test-user_ACTIVITIES_LIST_2025-01-01T12-00-00+00-00.json")
    list_file.write_text(json.dumps([]))

    extractor.extract_fit_activities()

    extractor.garmin_client.get_activities_by_date.assert_not_called()


def test_extract_fit_activities_falls_back_to_api_when_file_missing(tmp_path):
    """
    When no ACTIVITIES_LIST file is in ingest_dir, the API call is used.
    """
    from datetime import date
    from unittest.mock import MagicMock

    from garmin_health_data.extractor import GarminExtractor

    extractor = GarminExtractor(
        start_date=date(2025, 1, 1),
        end_date=date(2025, 1, 1),
        ingest_dir=tmp_path,
        data_types=("ACTIVITY",),
    )
    extractor.user_id = "test-user"
    extractor.garmin_client = MagicMock()
    extractor.garmin_client.get_activities_by_date.return_value = []

    extractor.extract_fit_activities()

    extractor.garmin_client.get_activities_by_date.assert_called_once()


def test_extract_returns_summary_with_failures(tmp_path):
    """
    Module-level extract() returns failures and failed_accounts in the result dict.
    """
    from unittest.mock import MagicMock, patch

    from garmin_health_data.extractor import (
        ExtractionFailure,
        extract,
    )

    fake_extractor = MagicMock()
    fake_extractor.extract_garmin_data.return_value = []
    fake_extractor.extract_fit_activities.return_value = []
    fake_extractor.failures = [
        ExtractionFailure(
            data_type="SLEEP",
            date="2025-01-02",
            activity_id="",
            error="RuntimeError: hiccup",
        )
    ]

    with (
        patch(
            "garmin_health_data.auth.discover_accounts",
            return_value=[("user-1", tmp_path)],
        ),
        patch(
            "garmin_health_data.extractor.GarminExtractor",
            return_value=fake_extractor,
        ),
    ):
        result = extract(
            ingest_dir=tmp_path,
            data_interval_start="2025-01-01",
            data_interval_end="2025-01-03",
        )

    assert "failures" in result
    assert "failed_accounts" in result
    assert len(result["failures"]) == 1
    assert result["failures"][0].data_type == "SLEEP"
    assert result["failed_accounts"] == []


# --------------------------------------------------------------------------------------
# Retry-with-backoff tests
# --------------------------------------------------------------------------------------


def test_with_retries_succeeds_after_transient_failures(monkeypatch):
    """
    The helper retries on transient errors and returns the eventual success.
    """
    from unittest.mock import MagicMock

    from garmin_health_data import extractor
    from garmin_health_data.garmin_client.exceptions import GarminConnectionError

    # Skip the actual sleep so the test runs instantly.
    monkeypatch.setattr(extractor.time, "sleep", lambda _: None)
    fn = MagicMock(
        side_effect=[
            GarminConnectionError("DNS hiccup 1"),
            GarminConnectionError("DNS hiccup 2"),
            {"ok": True},
        ]
    )

    result = extractor._with_retries(fn, "arg1", kwarg="value")

    assert result == {"ok": True}
    assert fn.call_count == 3
    fn.assert_called_with("arg1", kwarg="value")


def test_with_retries_exhausts_and_reraises(monkeypatch):
    """
    After exhausting all retries the last transient exception is re-raised.
    """
    from unittest.mock import MagicMock

    import pytest

    from garmin_health_data import extractor
    from garmin_health_data.garmin_client.exceptions import GarminConnectionError

    monkeypatch.setattr(extractor.time, "sleep", lambda _: None)

    fn = MagicMock(side_effect=GarminConnectionError("persistent failure"))

    with pytest.raises(GarminConnectionError, match="persistent failure"):
        extractor._with_retries(fn)

    # 1 initial + 3 retries = 4 total attempts.
    assert fn.call_count == 4


def test_with_retries_does_not_retry_non_transient(monkeypatch):
    """
    Non-transient exceptions (e.g. ValueError) propagate immediately.
    """
    from unittest.mock import MagicMock

    import pytest

    from garmin_health_data import extractor

    monkeypatch.setattr(extractor.time, "sleep", lambda _: None)

    fn = MagicMock(side_effect=ValueError("bad input"))

    with pytest.raises(ValueError, match="bad input"):
        extractor._with_retries(fn)

    # Only one attempt - no retries for non-transient exceptions.
    assert fn.call_count == 1


def test_extract_day_by_day_uses_retries_for_per_day_calls(tmp_path, monkeypatch):
    """
    A transient failure on one day is silently retried and absorbed.
    """
    from datetime import date
    from unittest.mock import MagicMock
    from garmin_health_data import extractor
    from garmin_health_data.constants import GARMIN_DATA_REGISTRY
    from garmin_health_data.extractor import GarminExtractor
    from garmin_health_data.garmin_client.exceptions import GarminConnectionError

    monkeypatch.setattr(extractor.time, "sleep", lambda _: None)

    instance = GarminExtractor(
        start_date=date(2025, 1, 1),
        end_date=date(2025, 1, 1),
        ingest_dir=tmp_path,
        data_types=("SLEEP",),
    )
    instance.user_id = "test-user"

    sleep_type = GARMIN_DATA_REGISTRY.get_by_name("SLEEP")
    mock_api = MagicMock(
        side_effect=[
            GarminConnectionError("transient"),
            GarminConnectionError("still flaky"),
            {"value": "ok"},
        ]
    )
    instance.garmin_client = MagicMock()
    setattr(instance.garmin_client, sleep_type.api_method, mock_api)

    saved = instance._extract_day_by_day(sleep_type, date(2025, 1, 1), date(2025, 1, 1))

    assert len(saved) == 1
    assert mock_api.call_count == 3  # two retries then success
    assert instance.failures == []  # no recorded failure since retry won


def test_load_activities_list_merges_multiple_files_dedupes_by_id(tmp_path):
    """
    The helper must merge multiple per-day ACTIVITIES_LIST_<date>.json files and dedupe
    by activityId so activities from earlier days are not silently dropped.

    Post-refactor extracts make one per-range API call but split the response back into
    one file per day with activities (see ``_split_activities_list_by_day`` /
    ``_PER_DAY_SPLITTERS``), so a multi-day extract still produces multiple per-day
    files in ``ingest/`` that this helper must merge for the activity downloader. Dedupe
    also covers users upgrading from earlier versions with leftover files of mixed shape
    in ``ingest/``.
    """
    from datetime import date as date_cls
    from unittest.mock import MagicMock

    from garmin_health_data.extractor import GarminExtractor

    extractor = GarminExtractor(
        start_date=date_cls(2025, 1, 1),
        end_date=date_cls(2025, 1, 3),
        ingest_dir=tmp_path,
        data_types=("ACTIVITY",),
    )
    extractor.user_id = "test-user"
    extractor.garmin_client = MagicMock()

    # Three separate per-day list files. Activity 100 appears in two of them
    # (e.g. an activity that spans midnight) — should be deduped to one.
    (tmp_path / "test-user_ACTIVITIES_LIST_2025-01-01T12-00-00Z.json").write_text(
        json.dumps([{"activityId": 100, "name": "day1"}])
    )
    (tmp_path / "test-user_ACTIVITIES_LIST_2025-01-02T12-00-00Z.json").write_text(
        json.dumps(
            [
                {"activityId": 100, "name": "day1-dup"},
                {"activityId": 200, "name": "day2"},
            ]
        )
    )
    (tmp_path / "test-user_ACTIVITIES_LIST_2025-01-03T12-00-00Z.json").write_text(
        json.dumps([{"activityId": 300, "name": "day3"}])
    )

    result = extractor._load_activities_list_from_disk()

    # Did NOT call API.
    extractor.garmin_client.get_activities_by_date.assert_not_called()
    # All three distinct activities present, dedupe happened.
    ids = sorted(a["activityId"] for a in result)
    assert ids == [100, 200, 300]


def test_load_activities_list_falls_back_on_corrupt_file(tmp_path):
    """
    A single corrupt file (JSON parse error) returns None so the caller hits the API
    rather than partial-loading from the remaining files.

    Conservative by design — we'd rather refetch than silently miss activities.
    """
    from datetime import date as date_cls
    from unittest.mock import MagicMock

    from garmin_health_data.extractor import GarminExtractor

    extractor = GarminExtractor(
        start_date=date_cls(2025, 1, 1),
        end_date=date_cls(2025, 1, 2),
        ingest_dir=tmp_path,
        data_types=("ACTIVITY",),
    )
    extractor.user_id = "test-user"
    extractor.garmin_client = MagicMock()

    (tmp_path / "test-user_ACTIVITIES_LIST_2025-01-01T12-00-00Z.json").write_text(
        "{not valid json"
    )
    (tmp_path / "test-user_ACTIVITIES_LIST_2025-01-02T12-00-00Z.json").write_text(
        json.dumps([{"activityId": 200}])
    )

    assert extractor._load_activities_list_from_disk() is None


def test_no_date_api_calls_use_retries(tmp_path, monkeypatch):
    """
    NO_DATE data types (USER_PROFILE, PERSONAL_RECORDS) must go through _with_retries
    like DAILY/RANGE types do, otherwise a single transient network hiccup would fail
    them on the first attempt.
    """
    from datetime import date as date_cls
    from unittest.mock import MagicMock
    from garmin_health_data import extractor
    from garmin_health_data.constants import GARMIN_DATA_REGISTRY
    from garmin_health_data.extractor import GarminExtractor
    from garmin_health_data.garmin_client.exceptions import GarminConnectionError

    # Skip the actual sleep so the test runs instantly.
    monkeypatch.setattr(extractor.time, "sleep", lambda _: None)

    instance = GarminExtractor(
        start_date=date_cls(2025, 1, 1),
        end_date=date_cls(2025, 1, 1),
        ingest_dir=tmp_path,
        data_types=("USER_PROFILE",),
    )
    instance.user_id = "test-user"

    user_profile_type = GARMIN_DATA_REGISTRY.get_by_name("USER_PROFILE")
    # NO_DATE call: first two attempts raise transient, third succeeds.
    mock_api = MagicMock(
        side_effect=[
            GarminConnectionError("DNS hiccup"),
            GarminConnectionError("still flaky"),
            {"id": 12345, "displayName": "test"},
        ]
    )
    instance.garmin_client = MagicMock()
    instance.garmin_client.full_name = "Test User"
    setattr(instance.garmin_client, user_profile_type.api_method, mock_api)

    result = instance._extract_data_by_type(
        user_profile_type, date_cls(2025, 1, 1), date_cls(2025, 1, 1)
    )

    # Two retries then success: 3 total attempts, no failure recorded.
    assert mock_api.call_count == 3
    assert len(result) == 1  # one saved file
    assert instance.failures == []


# ---------------------------------------------------------------------------
# RANGE per-window extraction (issue #62)
# ---------------------------------------------------------------------------


def test_extract_range_calls_api_once_for_full_window(tmp_path):
    """
    RANGE-typed data types must hit the API exactly once for the full requested window,
    not once per day.

    Previously the extractor called all RANGE methods with ``startdate=enddate`` per
    day, wasting API quota and (for the menstrual cycle summary path) re-firing wipe-
    and-replace per file. ``MENSTRUAL_CYCLE_SUMMARY`` is the unsplittable RANGE type
    (its wipe-and-replace policy needs atomicity), so it lands as one file stamped with
    ``end_date``.
    """
    from datetime import date
    from unittest.mock import MagicMock

    from garmin_health_data.constants import GARMIN_DATA_REGISTRY
    from garmin_health_data.extractor import GarminExtractor

    extractor = GarminExtractor(
        start_date=date(2025, 1, 1),
        end_date=date(2025, 1, 31),
        ingest_dir=tmp_path,
        data_types=("MENSTRUAL_CYCLE_SUMMARY",),
    )
    extractor.user_id = "test-user"

    summary_type = GARMIN_DATA_REGISTRY.get_by_name("MENSTRUAL_CYCLE_SUMMARY")
    mock_api = MagicMock(return_value={"cycleSummaries": [{"startDate": "2025-01-15"}]})
    extractor.garmin_client = MagicMock()
    setattr(extractor.garmin_client, summary_type.api_method, mock_api)

    saved = extractor._extract_range(summary_type, date(2025, 1, 1), date(2025, 1, 31))

    # Exactly one API call for the 31-day window, not 31 calls.
    assert mock_api.call_count == 1
    mock_api.assert_called_once_with("2025-01-01", "2025-01-31")
    # One file saved, stamped with end_date for the unsplittable RANGE type.
    assert len(saved) == 1
    assert "2025-01-31" in saved[0].name


def test_extract_range_splits_race_predictions_into_per_day_files(tmp_path):
    """
    RACE_PREDICTIONS is a RANGE type: one wrapper call covers the full window (the
    wrapper chunks windows longer than 365 days) and the daily rows are split into one
    file per ``calendarDate``.
    """
    import json
    from datetime import date
    from unittest.mock import MagicMock

    from garmin_health_data.constants import GARMIN_DATA_REGISTRY, APIMethodTimeParam
    from garmin_health_data.extractor import GarminExtractor

    race_type = GARMIN_DATA_REGISTRY.get_by_name("RACE_PREDICTIONS")
    assert race_type.api_method_time_param == APIMethodTimeParam.RANGE
    assert race_type.api_method == "get_daily_race_predictions"

    extractor = GarminExtractor(
        start_date=date(2026, 11, 29),
        end_date=date(2026, 12, 1),
        ingest_dir=tmp_path,
        data_types=("RACE_PREDICTIONS",),
    )
    extractor.user_id = "test-user"
    rows = [
        {"calendarDate": "2026-11-29", "time5K": 1150},
        {"calendarDate": "2026-12-01", "time5K": 1142},
    ]
    mock_api = MagicMock(return_value=rows)
    extractor.garmin_client = MagicMock()
    setattr(extractor.garmin_client, race_type.api_method, mock_api)

    saved = extractor._extract_data_by_type(
        race_type, date(2026, 11, 29), date(2026, 12, 1)
    )

    mock_api.assert_called_once_with("2026-11-29", "2026-12-01")
    assert len(saved) == 2
    assert "2026-11-29" in saved[0].name
    assert "2026-12-01" in saved[1].name
    assert json.loads(saved[1].read_text()) == [rows[1]]


def test_extract_range_splits_body_composition_into_per_day_files(tmp_path):
    """
    BODY_COMPOSITION still makes one API call for the full window, but the response is
    split into per-day files.

    Each day with at least one weigh-in lands in its own file stamped with that day's
    date, preserving the per-day FileSet semantics the processor expects. Days without
    weigh-ins write no file.
    """
    from datetime import date, datetime, timezone
    from unittest.mock import MagicMock

    from garmin_health_data.constants import GARMIN_DATA_REGISTRY
    from garmin_health_data.extractor import GarminExtractor

    extractor = GarminExtractor(
        start_date=date(2025, 1, 1),
        end_date=date(2025, 1, 31),
        ingest_dir=tmp_path,
        data_types=("BODY_COMPOSITION",),
    )
    extractor.user_id = "test-user"

    # Three weigh-ins across two local days (two on 2025-01-05, one on 2025-01-20),
    # in the range endpoint's ``dailyWeightSummaries[].allWeightMetrics`` shape.
    def _ms(dt: datetime) -> int:
        return int(dt.replace(tzinfo=timezone.utc).timestamp() * 1000)

    body_comp = GARMIN_DATA_REGISTRY.get_by_name("BODY_COMPOSITION")
    mock_api = MagicMock(
        return_value={
            "dailyWeightSummaries": [
                {
                    "summaryDate": "2025-01-05",
                    "allWeightMetrics": [
                        {
                            "timestampGMT": _ms(datetime(2025, 1, 5, 8, 0)),
                            "weight": 75000.0,
                        },
                        {
                            "timestampGMT": _ms(datetime(2025, 1, 5, 20, 0)),
                            "weight": 74800.0,
                        },
                    ],
                },
                {
                    "summaryDate": "2025-01-20",
                    "allWeightMetrics": [
                        {
                            "timestampGMT": _ms(datetime(2025, 1, 20, 9, 0)),
                            "weight": 74500.0,
                        },
                    ],
                },
            ]
        }
    )
    extractor.garmin_client = MagicMock()
    setattr(extractor.garmin_client, body_comp.api_method, mock_api)

    saved = extractor._extract_range(body_comp, date(2025, 1, 1), date(2025, 1, 31))

    # Exactly one API call (the perf win).
    assert mock_api.call_count == 1
    mock_api.assert_called_once_with("2025-01-01", "2025-01-31")
    # Two files (one per distinct day with weigh-ins, not 31 files and not 3).
    assert len(saved) == 2
    names = sorted(p.name for p in saved)
    assert "BODY_COMPOSITION_2025-01-05" in names[0]
    assert "BODY_COMPOSITION_2025-01-20" in names[1]


def test_extract_range_splits_activities_list_into_per_day_files(tmp_path):
    """
    ACTIVITIES_LIST splits by ``startTimeLocal`` so each per-day file lands in the
    expected day's FileSet, mirroring the pre-#62 file shape with one API call.
    """
    from datetime import date
    from unittest.mock import MagicMock

    from garmin_health_data.constants import GARMIN_DATA_REGISTRY
    from garmin_health_data.extractor import GarminExtractor

    extractor = GarminExtractor(
        start_date=date(2025, 1, 1),
        end_date=date(2025, 1, 31),
        ingest_dir=tmp_path,
        data_types=("ACTIVITIES_LIST",),
    )
    extractor.user_id = "test-user"

    activities_list = GARMIN_DATA_REGISTRY.get_by_name("ACTIVITIES_LIST")
    mock_api = MagicMock(
        return_value=[
            {"activityId": 1, "startTimeLocal": "2025-01-05T10:00:00.0"},
            {"activityId": 2, "startTimeLocal": "2025-01-05T18:30:00.0"},
            {"activityId": 3, "startTimeLocal": "2025-01-20T07:15:00.0"},
        ]
    )
    extractor.garmin_client = MagicMock()
    setattr(extractor.garmin_client, activities_list.api_method, mock_api)

    saved = extractor._extract_range(
        activities_list, date(2025, 1, 1), date(2025, 1, 31)
    )

    assert mock_api.call_count == 1
    assert len(saved) == 2
    names = sorted(p.name for p in saved)
    assert "ACTIVITIES_LIST_2025-01-05" in names[0]
    assert "ACTIVITIES_LIST_2025-01-20" in names[1]


def test_extract_range_records_failure_with_range_label(tmp_path):
    """
    A failure during a per-range API call records the ``"{start}..{end}"`` window in
    :attr:`failures` rather than a single date, so the end-of-run summary accurately
    conveys the blast radius of the failure (it's the whole window, not one day).
    """
    from datetime import date
    from unittest.mock import MagicMock

    from garmin_health_data.constants import GARMIN_DATA_REGISTRY
    from garmin_health_data.extractor import GarminExtractor

    extractor = GarminExtractor(
        start_date=date(2025, 1, 1),
        end_date=date(2025, 1, 31),
        ingest_dir=tmp_path,
        data_types=("BODY_COMPOSITION",),
    )
    extractor.user_id = "test-user"

    body_comp = GARMIN_DATA_REGISTRY.get_by_name("BODY_COMPOSITION")
    mock_api = MagicMock(side_effect=RuntimeError("API outage"))
    extractor.garmin_client = MagicMock()
    setattr(extractor.garmin_client, body_comp.api_method, mock_api)

    saved = extractor._extract_range(body_comp, date(2025, 1, 1), date(2025, 1, 31))

    assert saved == []
    assert len(extractor.failures) == 1
    failure = extractor.failures[0]
    assert failure.data_type == "BODY_COMPOSITION"
    assert failure.date == "2025-01-01..2025-01-31"
    assert "API outage" in failure.error


def test_extract_range_records_failure_when_unsplittable_save_raises(tmp_path):
    """
    A disk I/O error during the unsplittable-RANGE save path
    (``MENSTRUAL_CYCLE_SUMMARY``) must record the per-window ``"<start>..<end>"``
    failure label, not let the exception bubble to the outer per-data-type handler with
    an empty date context.

    Regression guard against losing per-window error observability.
    """
    from datetime import date
    from unittest.mock import MagicMock, patch

    from garmin_health_data.constants import GARMIN_DATA_REGISTRY
    from garmin_health_data.extractor import GarminExtractor

    extractor = GarminExtractor(
        start_date=date(2025, 1, 1),
        end_date=date(2025, 1, 31),
        ingest_dir=tmp_path,
        data_types=("MENSTRUAL_CYCLE_SUMMARY",),
    )
    extractor.user_id = "test-user"

    summary_type = GARMIN_DATA_REGISTRY.get_by_name("MENSTRUAL_CYCLE_SUMMARY")
    mock_api = MagicMock(return_value={"cycleSummaries": [{"startDate": "2025-01-15"}]})
    extractor.garmin_client = MagicMock()
    setattr(extractor.garmin_client, summary_type.api_method, mock_api)

    with patch.object(extractor, "_save_garmin_data", side_effect=OSError("disk full")):
        saved = extractor._extract_range(
            summary_type, date(2025, 1, 1), date(2025, 1, 31)
        )

    assert saved == []
    assert len(extractor.failures) == 1
    assert extractor.failures[0].data_type == "MENSTRUAL_CYCLE_SUMMARY"
    assert extractor.failures[0].date == "2025-01-01..2025-01-31"
    assert "disk full" in extractor.failures[0].error


def test_extract_range_records_failure_when_splitter_raises(tmp_path):
    """
    An unexpected payload shape that crashes the splitter (e.g. a future API change)
    must record the per-window ``"<start>..<end>"`` failure label, aborting the rest of
    the per-day saves rather than partial-writing files until the crash point.

    Regression guard against losing per-window error observability through the splitter
    path.
    """
    from datetime import date
    from unittest.mock import MagicMock, patch

    from garmin_health_data.constants import GARMIN_DATA_REGISTRY
    from garmin_health_data.extractor import GarminExtractor

    extractor = GarminExtractor(
        start_date=date(2025, 1, 1),
        end_date=date(2025, 1, 31),
        ingest_dir=tmp_path,
        data_types=("BODY_COMPOSITION",),
    )
    extractor.user_id = "test-user"

    body_comp = GARMIN_DATA_REGISTRY.get_by_name("BODY_COMPOSITION")
    mock_api = MagicMock(return_value={"dateWeightList": [{"weight": 1.0}]})
    extractor.garmin_client = MagicMock()
    setattr(extractor.garmin_client, body_comp.api_method, mock_api)

    with patch(
        "garmin_health_data.extractor._PER_DAY_SPLITTERS",
        {"BODY_COMPOSITION": MagicMock(side_effect=RuntimeError("bad payload"))},
    ):
        saved = extractor._extract_range(body_comp, date(2025, 1, 1), date(2025, 1, 31))

    assert saved == []
    assert len(extractor.failures) == 1
    assert extractor.failures[0].data_type == "BODY_COMPOSITION"
    assert extractor.failures[0].date == "2025-01-01..2025-01-31"
    assert "bad payload" in extractor.failures[0].error


def test_extract_range_no_data_writes_no_file(tmp_path):
    """
    A falsy API response (None, {}) yields no saved file and no recorded failure —
    matches the existing DAILY behavior for empty days.
    """
    from datetime import date
    from unittest.mock import MagicMock

    from garmin_health_data.constants import GARMIN_DATA_REGISTRY
    from garmin_health_data.extractor import GarminExtractor

    extractor = GarminExtractor(
        start_date=date(2025, 1, 1),
        end_date=date(2025, 1, 31),
        ingest_dir=tmp_path,
        data_types=("BODY_COMPOSITION",),
    )
    extractor.user_id = "test-user"

    body_comp = GARMIN_DATA_REGISTRY.get_by_name("BODY_COMPOSITION")
    mock_api = MagicMock(return_value=None)
    extractor.garmin_client = MagicMock()
    setattr(extractor.garmin_client, body_comp.api_method, mock_api)

    saved = extractor._extract_range(body_comp, date(2025, 1, 1), date(2025, 1, 31))

    assert saved == []
    assert extractor.failures == []


def test_extract_data_by_type_routes_range_to_extract_range(tmp_path):
    """
    The routing in :meth:`_extract_data_by_type` must dispatch RANGE-typed data types to
    ``_extract_range`` and DAILY-typed to ``_extract_day_by_day``.

    A regression here (e.g. accidentally collapsing the two branches) would silently
    revert to the per-day API spam pattern.
    """
    from datetime import date
    from unittest.mock import MagicMock, patch

    from garmin_health_data.constants import GARMIN_DATA_REGISTRY
    from garmin_health_data.extractor import GarminExtractor

    extractor = GarminExtractor(
        start_date=date(2025, 1, 1),
        end_date=date(2025, 1, 3),
        ingest_dir=tmp_path,
        data_types=("BODY_COMPOSITION", "SLEEP"),
    )
    extractor.user_id = "test-user"
    extractor.garmin_client = MagicMock()

    body_comp = GARMIN_DATA_REGISTRY.get_by_name("BODY_COMPOSITION")
    sleep_type = GARMIN_DATA_REGISTRY.get_by_name("SLEEP")

    with (
        patch.object(extractor, "_extract_range") as range_path,
        patch.object(extractor, "_extract_day_by_day") as daily_path,
    ):
        range_path.return_value = []
        daily_path.return_value = []

        extractor._extract_data_by_type(body_comp, date(2025, 1, 1), date(2025, 1, 3))
        extractor._extract_data_by_type(sleep_type, date(2025, 1, 1), date(2025, 1, 3))

    range_path.assert_called_once_with(body_comp, date(2025, 1, 1), date(2025, 1, 3))
    daily_path.assert_called_once_with(sleep_type, date(2025, 1, 1), date(2025, 1, 3))


# ---------------------------------------------------------------------------
# GarminClient delegator coverage (issue #63)
# ---------------------------------------------------------------------------


def test_garmin_client_exposes_a_delegator_for_every_registered_api_method():
    """
    Every ``GarminDataType.api_method`` in the registry must correspond to a callable
    method on :class:`GarminClient`. The extractor calls ``getattr(self.garmin_client,
    data_type.api_method)``; a missing delegator raises ``AttributeError`` only at
    runtime, which the unit tests for the plain ``api.<method>`` functions can't catch
    because they call the module-level function directly. This parametric check closes
    that gap.

    Discovered during PR #64: ``get_menstrual_data_for_date`` and
    ``get_menstrual_calendar_data`` were added to ``api.py`` with passing unit tests but
    the corresponding ``GarminClient`` delegators were missed; the only signal was an
    end-to-end ``AttributeError`` at extract time.
    """
    from garmin_health_data.constants import GARMIN_DATA_REGISTRY
    from garmin_health_data.garmin_client.client import GarminClient

    missing = []
    not_callable = []
    for data_type in GARMIN_DATA_REGISTRY.all_data_types:
        method = getattr(GarminClient, data_type.api_method, None)
        if method is None:
            missing.append((data_type.name, data_type.api_method))
            continue
        if not callable(method):
            not_callable.append((data_type.name, data_type.api_method))

    assert not missing, (
        f"GarminClient is missing delegator methods for registered data "
        f"types: {missing}. Each registered api_method must be exposed as a "
        f"method on GarminClient (matching the existing pattern in "
        f"garmin_client/client.py) so the extractor's "
        f"getattr(self.garmin_client, data_type.api_method) succeeds."
    )
    assert not not_callable, (
        f"GarminClient has non-callable attributes for registered data "
        f"types: {not_callable}."
    )


# ---------------------------------------------------------------------------
# Per-day splitter unit tests + PER_ACTIVITY dispatch
# ---------------------------------------------------------------------------


def test_split_body_composition_keeps_multiple_same_day_weighins():
    """
    Regression for #69: a local day with more than one weigh-in must keep every weigh-
    in.

    The range endpoint groups all of a local day's weigh-ins under one
    ``dailyWeightSummaries`` entry (keyed by ``summaryDate``) in ``allWeightMetrics``.
    Two weigh-ins logged on the same local day must land together in that day's file
    even when their UTC ``timestampGMT`` values straddle midnight (morning local vs.
    late-evening local), so grouping is by the local ``summaryDate`` rather than the UTC
    timestamp.
    """
    from datetime import date, datetime, timezone

    from garmin_health_data.extractor import _split_body_composition_by_day

    def _ms(dt: datetime) -> int:
        return int(dt.replace(tzinfo=timezone.utc).timestamp() * 1000)

    payload = {
        "dailyWeightSummaries": [
            {
                "summaryDate": "2026-06-06",
                "numOfWeightEntries": 2,
                "allWeightMetrics": [
                    # Morning weigh-in: 2026-06-06 in UTC.
                    {
                        "timestampGMT": _ms(datetime(2026, 6, 6, 23, 0)),
                        "weight": 75000.0,
                        "sourceType": "MANUAL",
                    },
                    # Evening weigh-in: rolls to 2026-06-07 in UTC, but same local day.
                    {
                        "timestampGMT": _ms(datetime(2026, 6, 7, 1, 0)),
                        "weight": 74800.0,
                        "sourceType": "MANUAL",
                    },
                ],
            }
        ],
        "totalAverage": {"weight": 74900.0},
    }
    result = _split_body_composition_by_day(payload)

    # Both weigh-ins survive, in a single file for the local day (not split across
    # 06-06 / 06-07 by UTC, and not collapsed to a single representative weigh-in).
    assert list(result) == [date(2026, 6, 6)]
    assert len(result[date(2026, 6, 6)]["dateWeightList"]) == 2
    weights = {e["weight"] for e in result[date(2026, 6, 6)]["dateWeightList"]}
    assert weights == {75000.0, 74800.0}


def test_split_body_composition_by_day_groups_by_summary_date():
    """
    Each ``dailyWeightSummaries`` entry becomes one per-day file keyed by its
    ``summaryDate`` (the user-facing local day), with the day's ``allWeightMetrics`` re-
    wrapped under the ``dateWeightList`` key so the processor parses it identically to
    the legacy per-day API responses.

    Range-level wrapper fields are dropped.
    """
    from datetime import date

    from garmin_health_data.extractor import _split_body_composition_by_day

    payload = {
        "dailyWeightSummaries": [
            {
                "summaryDate": "2025-01-05",
                "allWeightMetrics": [
                    {"timestampGMT": 1736064000000, "weight": 75000.0},
                    {"timestampGMT": 1736107200000, "weight": 74800.0},
                ],
            },
            {
                "summaryDate": "2025-01-07",
                "allWeightMetrics": [
                    {"timestampGMT": 1736233200000, "weight": 74500.0},
                ],
            },
        ],
        # Range-wide wrapper fields the processor never reads.
        "totalAverage": {"weight": 74766.0},
        "previousDateWeight": {"weight": None},
    }
    result = _split_body_composition_by_day(payload)

    assert sorted(d.isoformat() for d in result) == ["2025-01-05", "2025-01-07"]
    assert len(result[date(2025, 1, 5)]["dateWeightList"]) == 2
    assert result[date(2025, 1, 7)]["dateWeightList"][0]["weight"] == 74500.0
    # Wrapper fields not in the processor's contract are intentionally dropped.
    assert "totalAverage" not in result[date(2025, 1, 5)]
    assert "previousDateWeight" not in result[date(2025, 1, 5)]


def test_split_body_composition_by_day_empty_input():
    """
    Empty / missing ``dailyWeightSummaries`` yields an empty mapping; ``_extract_range``
    uses that to write zero files (no-op for ranges the user did not weigh in).
    """
    from garmin_health_data.extractor import _split_body_composition_by_day

    assert _split_body_composition_by_day({}) == {}
    assert _split_body_composition_by_day({"dailyWeightSummaries": []}) == {}
    assert _split_body_composition_by_day({"dailyWeightSummaries": None}) == {}


def test_split_body_composition_by_day_drops_unusable_summaries():
    """
    Malformed summaries are skipped rather than raising, so one bad entry can't abort
    the whole RANGE extraction and lose the well-formed days in the same window.

    Covers empty/missing/non-list ``allWeightMetrics``, unparseable/missing
    ``summaryDate``, non-dict summary entries, and summaries whose weigh-in entries are
    all non-dict.
    """
    from datetime import date

    from garmin_health_data.extractor import _split_body_composition_by_day

    payload = {
        "dailyWeightSummaries": [
            {
                "summaryDate": "2025-01-05",
                "allWeightMetrics": [
                    {"timestampGMT": 1736064000000, "weight": 75000.0}
                ],
            },
            {"summaryDate": "2025-01-06", "allWeightMetrics": []},  # No weigh-ins.
            {"summaryDate": "2025-01-07"},  # Missing allWeightMetrics.
            {"summaryDate": "not-a-date", "allWeightMetrics": [{"weight": 1.0}]},
            {"allWeightMetrics": [{"weight": 2.0}]},  # Missing summaryDate.
            {"summaryDate": "2025-01-08", "allWeightMetrics": {"weight": 3.0}},  # Dict.
            "not-a-dict-summary",  # Non-dict summary entry.
            None,  # Null summary entry.
            {"summaryDate": "2025-01-09", "allWeightMetrics": [None, "x", 5]},  # Junk.
            # Dict entries but no numeric timestamp -> all dropped -> summary skipped.
            {
                "summaryDate": "2025-01-10",
                "allWeightMetrics": [{"weight": 5.0}, {"timestampGMT": "nope"}],
            },
        ]
    }
    result = _split_body_composition_by_day(payload)

    # Only the one well-formed summary survives; the rest are silently dropped.
    assert list(result.keys()) == [date(2025, 1, 5)]
    assert len(result[date(2025, 1, 5)]["dateWeightList"]) == 1


def test_split_body_composition_filters_non_dict_weighin_entries():
    """
    Within an otherwise valid summary, non-dict weigh-in entries are filtered out so the
    processor never receives a non-dict it would crash on, while the valid dict entries
    on that day are preserved.
    """
    from datetime import date

    from garmin_health_data.extractor import _split_body_composition_by_day

    payload = {
        "dailyWeightSummaries": [
            {
                "summaryDate": "2025-01-05",
                "allWeightMetrics": [
                    None,
                    "not-a-dict",
                    {"timestampGMT": 1736064000000, "weight": 75000.0},
                    {"timestampGMT": 1736107200000, "weight": 75200.0},
                ],
            }
        ]
    }
    result = _split_body_composition_by_day(payload)

    entries = result[date(2025, 1, 5)]["dateWeightList"]
    assert len(entries) == 2
    assert all(isinstance(e, dict) for e in entries)
    assert [e["weight"] for e in entries] == [75000.0, 75200.0]


def test_split_body_composition_filters_non_numeric_timestamps():
    """
    Weigh-in dicts whose timestamp is missing or non-numeric are filtered out, since the
    processor divides ``timestampGMT``/``date`` and would crash (and quarantine the
    whole FileSet) on a non-numeric value.

    Valid entries on the same day are preserved; the ``date`` fallback and a bool (int
    subclass but never a real timestamp) are exercised.
    """
    from datetime import date

    from garmin_health_data.extractor import _split_body_composition_by_day

    payload = {
        "dailyWeightSummaries": [
            {
                "summaryDate": "2025-01-05",
                "allWeightMetrics": [
                    {"timestampGMT": "not-a-number", "weight": 1.0},  # Non-numeric.
                    {"weight": 2.0},  # No timestamp at all.
                    {"timestampGMT": True, "weight": 3.0},  # bool, not a timestamp.
                    {"timestampGMT": 1736064000000, "weight": 75000.0},  # Valid.
                    {"date": 1736107200000, "weight": 75200.0},  # Valid via fallback.
                ],
            }
        ]
    }
    result = _split_body_composition_by_day(payload)

    entries = result[date(2025, 1, 5)]["dateWeightList"]
    assert [e["weight"] for e in entries] == [75000.0, 75200.0]


def test_split_activities_list_by_day_groups_by_local_date():
    """
    Activities group by ``startTimeLocal`` so each per-day file matches the user's
    perceived day.

    Malformed / missing ``startTimeLocal`` skips the activity rather than dropping the
    whole batch.
    """
    from datetime import date

    from garmin_health_data.extractor import _split_activities_list_by_day

    payload = [
        {"activityId": 1, "startTimeLocal": "2025-01-05T10:00:00.0"},
        {"activityId": 2, "startTimeLocal": "2025-01-05T18:30:00.0"},
        {"activityId": 3, "startTimeLocal": "2025-01-20T07:15:00.0"},
        {"activityId": 4, "startTimeLocal": "not-a-date"},  # Skipped.
        {"activityId": 5},  # Missing field -> skipped.
    ]
    result = _split_activities_list_by_day(payload)

    assert sorted(d.isoformat() for d in result) == ["2025-01-05", "2025-01-20"]
    assert [a["activityId"] for a in result[date(2025, 1, 5)]] == [1, 2]
    assert [a["activityId"] for a in result[date(2025, 1, 20)]] == [3]


def test_extract_data_by_type_per_activity_returns_empty_list(tmp_path):
    """
    PER_ACTIVITY-classified data types (ACTIVITY, EXERCISE_SETS) take an activity_id at
    the API level, not a date range.

    The dispatcher must short-circuit them and let ``extract_fit_activities`` handle the
    per-activity loop. Regression guard against accidentally routing them through
    ``_extract_range`` (which would call the API with date params it doesn't accept).
    """
    from datetime import date
    from unittest.mock import MagicMock

    from garmin_health_data.constants import GARMIN_DATA_REGISTRY
    from garmin_health_data.extractor import GarminExtractor

    extractor = GarminExtractor(
        start_date=date(2025, 1, 1),
        end_date=date(2025, 1, 31),
        ingest_dir=tmp_path,
        data_types=("ACTIVITY", "EXERCISE_SETS"),
    )
    extractor.user_id = "test-user"
    extractor.garmin_client = MagicMock()

    for type_name in ("ACTIVITY", "EXERCISE_SETS"):
        data_type = GARMIN_DATA_REGISTRY.get_by_name(type_name)
        result = extractor._extract_data_by_type(
            data_type, date(2025, 1, 1), date(2025, 1, 31)
        )
        assert result == []
    # The API methods on the client were never invoked by the dispatcher.
    extractor.garmin_client.download_activity.assert_not_called()
    extractor.garmin_client.get_activity_exercise_sets.assert_not_called()


def test_retroactive_lookback_extends_menstrual_cycle_day_start():
    """
    MENSTRUAL_CYCLE_DAY re-fetches a trailing 90-day window so retroactive period
    edits refresh past days: a recent requested start is pushed back to end - 90 days.
    """
    from garmin_health_data.constants import GARMIN_DATA_REGISTRY
    from garmin_health_data.extractor import _retroactive_lookback_start

    mc_day = GARMIN_DATA_REGISTRY.get_by_name("MENSTRUAL_CYCLE_DAY")
    end = date(2026, 7, 21)
    # Requested start is "yesterday" (typical incremental window).
    result = _retroactive_lookback_start(mc_day, date(2026, 7, 20), end)
    assert result == date(2026, 4, 22)  # end - 90 days.


def test_retroactive_lookback_does_not_shrink_older_start():
    """
    An explicit start earlier than end - 90 (e.g. a full-history backfill) is left
    unchanged: the look-back only ever extends backward, never forward.
    """
    from garmin_health_data.constants import GARMIN_DATA_REGISTRY
    from garmin_health_data.extractor import _retroactive_lookback_start

    mc_day = GARMIN_DATA_REGISTRY.get_by_name("MENSTRUAL_CYCLE_DAY")
    result = _retroactive_lookback_start(mc_day, date(2020, 1, 1), date(2026, 7, 21))
    assert result == date(2020, 1, 1)  # Unchanged.


def test_retroactive_lookback_noop_for_non_registered_type():
    """
    Data types without a retroactive look-back (e.g. SLEEP) keep their requested start
    exactly, so their extraction window is unaffected.
    """
    from garmin_health_data.constants import GARMIN_DATA_REGISTRY
    from garmin_health_data.extractor import _retroactive_lookback_start

    sleep = GARMIN_DATA_REGISTRY.get_by_name("SLEEP")
    result = _retroactive_lookback_start(sleep, date(2026, 7, 20), date(2026, 7, 21))
    assert result == date(2026, 7, 20)  # Unchanged.


def test_extract_data_by_type_applies_lookback_for_menstrual_cycle_day(tmp_path):
    """
    _extract_data_by_type dispatches MENSTRUAL_CYCLE_DAY to the day-by-day extractor
    with the start extended back 90 days, so past days changed by a retroactive edit are
    fetched again and their stale rows overwritten by the upsert.
    """
    from datetime import date
    from unittest.mock import MagicMock, patch

    from garmin_health_data.constants import GARMIN_DATA_REGISTRY
    from garmin_health_data.extractor import GarminExtractor

    extractor = GarminExtractor(
        start_date=date(2026, 7, 20),
        end_date=date(2026, 7, 21),
        ingest_dir=tmp_path,
        data_types=("MENSTRUAL_CYCLE_DAY",),
    )
    extractor.user_id = "test-user"
    extractor.garmin_client = MagicMock()

    mc_day = GARMIN_DATA_REGISTRY.get_by_name("MENSTRUAL_CYCLE_DAY")
    with patch.object(extractor, "_extract_day_by_day", return_value=[]) as mock_day:
        extractor._extract_data_by_type(mc_day, date(2026, 7, 20), date(2026, 7, 21))

    mock_day.assert_called_once_with(mc_day, date(2026, 4, 22), date(2026, 7, 21))


def test_retroactive_lookback_refreshes_even_when_incremental_window_empty():
    """
    When the DB is already current through today, the auto-detected start is "tomorrow"
    (after end), so a normal type would fetch nothing.

    MENSTRUAL_CYCLE_DAY still re-fetches its trailing 90-day window so a retroactive
    edit made since the last run is caught.
    """
    from garmin_health_data.constants import GARMIN_DATA_REGISTRY
    from garmin_health_data.extractor import _retroactive_lookback_start

    mc_day = GARMIN_DATA_REGISTRY.get_by_name("MENSTRUAL_CYCLE_DAY")
    # start (tomorrow) is after end (today): the incremental window is empty.
    result = _retroactive_lookback_start(mc_day, date(2026, 7, 22), date(2026, 7, 21))
    assert result == date(2026, 4, 22)  # still end - 90 days.


def test_split_running_tolerance_groups_by_calendar_date():
    """
    RUNNING_TOLERANCE daily rows are grouped by ``calendarDate`` into per-day payloads;
    rows that are non-dict, missing, or have an unparseable ``calendarDate`` are
    skipped.
    """
    from datetime import date

    from garmin_health_data.extractor import _split_rows_by_calendar_date

    payload = [
        {"calendarDate": "2026-03-15", "totalImpactLoad": 53800, "tolerance": 60914},
        {"calendarDate": "2026-03-15", "totalImpactLoad": 100},  # same day -> grouped.
        {"calendarDate": "2026-03-18", "totalImpactLoad": 14610},
        {"totalImpactLoad": 1},  # No calendarDate -> skipped.
        {"calendarDate": "not-a-date"},  # Unparseable -> skipped.
        "junk",  # Non-dict -> skipped.
    ]
    result = _split_rows_by_calendar_date(payload)

    assert sorted(result.keys()) == [date(2026, 3, 15), date(2026, 3, 18)]
    assert len(result[date(2026, 3, 15)]) == 2
    assert result[date(2026, 3, 18)][0]["totalImpactLoad"] == 14610


def test_split_running_tolerance_empty_payload():
    """
    An empty or None payload yields an empty mapping (no per-day files written).
    """
    from garmin_health_data.extractor import _split_rows_by_calendar_date

    assert _split_rows_by_calendar_date([]) == {}
    assert _split_rows_by_calendar_date(None) == {}


def test_extract_multisport_children_fetches_and_saves_legs(tmp_path):
    """
    _extract_multisport_children reads the parent's childIds, fetches each leg's detail,
    and saves them under `children` with the parentActivityId.
    """
    import json
    from unittest.mock import MagicMock, patch

    from garmin_health_data.extractor import GarminExtractor

    extractor = GarminExtractor(
        start_date=date(2026, 5, 9),
        end_date=date(2026, 5, 10),
        ingest_dir=tmp_path,
        data_types=("ACTIVITY",),
    )
    extractor.user_id = "15007510"
    extractor.garmin_client = MagicMock()

    parent_detail = {"metadataDTO": {"childIds": [625, 627]}}
    child_625 = {
        "activityId": 625,
        "activityTypeDTO": {"typeKey": "open_water_swimming"},
    }
    child_627 = {"activityId": 627, "activityTypeDTO": {"typeKey": "cycling"}}
    extractor.garmin_client.get_activity_details.side_effect = [
        parent_detail,
        child_625,
        child_627,
    ]

    with patch("garmin_health_data.extractor.time.sleep"):
        result = extractor._extract_multisport_children(751, "2026-05-09T12-00-00Z")

    assert result is not None
    payload = json.loads(result.read_text())
    assert payload["parentActivityId"] == 751
    assert [c["activityId"] for c in payload["children"]] == [625, 627]
    assert "MULTISPORT_CHILDREN_751" in result.name


def test_extract_multisport_children_no_childids_returns_none(tmp_path):
    """
    A parent whose detail has no childIds writes no file.
    """
    from unittest.mock import MagicMock

    from garmin_health_data.extractor import GarminExtractor

    extractor = GarminExtractor(
        start_date=date(2026, 5, 9),
        end_date=date(2026, 5, 10),
        ingest_dir=tmp_path,
        data_types=("ACTIVITY",),
    )
    extractor.user_id = "15007510"
    extractor.garmin_client = MagicMock()
    extractor.garmin_client.get_activity_details.return_value = {"metadataDTO": {}}

    assert extractor._extract_multisport_children(751, "2026-05-09T12-00-00Z") is None


def test_extract_multisport_children_non_list_childids_returns_none(tmp_path):
    """
    A childIds that is a truthy non-list (e.g. dict) is treated as no legs.
    """
    from unittest.mock import MagicMock

    from garmin_health_data.extractor import GarminExtractor

    extractor = GarminExtractor(
        start_date=date(2026, 5, 9),
        end_date=date(2026, 5, 10),
        ingest_dir=tmp_path,
        data_types=("ACTIVITY",),
    )
    extractor.user_id = "15007510"
    extractor.garmin_client = MagicMock()
    extractor.garmin_client.get_activity_details.return_value = {
        "metadataDTO": {"childIds": {"unexpected": "dict"}}
    }

    assert extractor._extract_multisport_children(751, "2026-05-09T12-00-00Z") is None


def test_extract_short_circuits_when_start_after_end(tmp_path):
    """
    A start after the end extracts nothing, without discovering accounts.
    """
    from unittest.mock import patch

    from garmin_health_data.extractor import extract

    with (
        patch("garmin_health_data.auth.discover_accounts") as mock_discover,
        patch("garmin_health_data.extractor.GarminExtractor") as mock_extractor_class,
    ):
        result = extract(tmp_path, "2026-08-01", "2026-07-31")

    assert result == {
        "garmin_files": 0,
        "activity_files": 0,
        "failures": [],
        "failed_accounts": [],
    }
    mock_discover.assert_not_called()
    mock_extractor_class.assert_not_called()
    assert list(tmp_path.iterdir()) == []


def test_extract_same_day_window_still_extracts(tmp_path):
    """
    A same-day window is inclusive, not empty, so it must still dispatch.
    """
    from unittest.mock import MagicMock, patch

    from garmin_health_data.extractor import extract

    mock_extractor = MagicMock()
    mock_extractor.extract_garmin_data.return_value = []
    mock_extractor.extract_fit_activities.return_value = []
    mock_extractor.failures = []

    with (
        patch(
            "garmin_health_data.auth.discover_accounts",
            return_value=[("11111111", tmp_path)],
        ),
        patch(
            "garmin_health_data.extractor.GarminExtractor",
            return_value=mock_extractor,
        ) as mock_extractor_class,
    ):
        extract(tmp_path, "2026-07-31", "2026-07-31")

    mock_extractor_class.assert_called_once()


class TestMenstrualCycleDayGate:
    """
    Tests for the MENSTRUAL_CYCLE_DAY summary-probe gate.

    The per-day dayview fan-out is preceded by a single calendar/summary probe; when the
    probe reports no cycles overlapping the window, the ~90 dayview calls are skipped.
    The probe fails open so a transient error never suppresses a real extraction.
    """

    @pytest.fixture
    def extractor(self, tmp_path: Path) -> GarminExtractor:
        """
        Create a GarminExtractor whose window forces the 90-day retroactive look-back.

        :param tmp_path: Pytest tmp_path fixture.
        :return: GarminExtractor instance.
        """
        return GarminExtractor(
            start_date=date(2025, 1, 1),
            end_date=date(2025, 1, 3),
            ingest_dir=tmp_path,
        )

    @pytest.fixture
    def mock_garmin_client(self) -> MagicMock:
        """
        Create a mock Garmin client for testing.

        :return: Mock Garmin client instance.
        """
        mock_client = MagicMock()
        mock_client.full_name = "Test User"
        return mock_client

    def test_skips_day_fanout_when_no_cycles(
        self, extractor, mock_garmin_client
    ) -> None:
        """
        An empty ``cycleSummaries`` skips the per-day extraction entirely.

        :param extractor: GarminExtractor fixture.
        :param mock_garmin_client: Mock Garmin client fixture.
        """
        # Arrange.
        extractor.garmin_client = mock_garmin_client
        mock_garmin_client.get_menstrual_calendar_data.return_value = {
            "cycleSummaries": [],
            "loggedSymptomDays": [],
            "loggedOvulationDays": [],
            "loggedNoteDays": [],
        }
        data_type = GARMIN_DATA_REGISTRY.get_by_name("MENSTRUAL_CYCLE_DAY")

        # Act.
        result = extractor._extract_data_by_type(
            data_type, date(2025, 1, 1), date(2025, 1, 3)
        )

        # Assert: no files, no dayview calls, exactly one probe.
        assert result == []
        mock_garmin_client.get_menstrual_data_for_date.assert_not_called()
        mock_garmin_client.get_menstrual_calendar_data.assert_called_once()

    def test_runs_day_fanout_when_cycles_present(
        self, extractor, mock_garmin_client
    ) -> None:
        """
        A non-empty ``cycleSummaries`` proceeds to the per-day extraction.

        :param extractor: GarminExtractor fixture.
        :param mock_garmin_client: Mock Garmin client fixture.
        """
        # Arrange.
        extractor.garmin_client = mock_garmin_client
        mock_garmin_client.get_menstrual_calendar_data.return_value = {
            "cycleSummaries": [
                {
                    "startDate": "2024-12-01",
                    "periodLength": 4,
                    "predictedCycle": False,
                }
            ],
        }
        # No dayview data -> nothing saved, but the calls must still happen.
        mock_garmin_client.get_menstrual_data_for_date.return_value = None
        data_type = GARMIN_DATA_REGISTRY.get_by_name("MENSTRUAL_CYCLE_DAY")

        # Act.
        with patch("garmin_health_data.extractor.time.sleep"):
            result = extractor._extract_data_by_type(
                data_type, date(2025, 1, 1), date(2025, 1, 3)
            )

        # Assert: probe fired once, dayview fanned out across the look-back window.
        assert result == []
        mock_garmin_client.get_menstrual_calendar_data.assert_called_once()
        assert mock_garmin_client.get_menstrual_data_for_date.called

    def test_probe_covers_the_retroactive_lookback_window(
        self, extractor, mock_garmin_client
    ) -> None:
        """
        The probe queries the 90-day look-back window, not just the requested range.

        :param extractor: GarminExtractor fixture.
        :param mock_garmin_client: Mock Garmin client fixture.
        """
        # Arrange.
        extractor.garmin_client = mock_garmin_client
        mock_garmin_client.get_menstrual_calendar_data.return_value = {
            "cycleSummaries": [],
        }
        data_type = GARMIN_DATA_REGISTRY.get_by_name("MENSTRUAL_CYCLE_DAY")

        # Act.
        extractor._extract_data_by_type(data_type, date(2025, 1, 1), date(2025, 1, 3))

        # Assert: start extended back 90 days from the end (2025-01-03 -> 2024-10-05).
        mock_garmin_client.get_menstrual_calendar_data.assert_called_once_with(
            "2024-10-05", "2025-01-03"
        )

    def test_gate_does_not_touch_other_daily_types(
        self, extractor, mock_garmin_client
    ) -> None:
        """
        A non-menstrual daily type never triggers the summary probe.

        :param extractor: GarminExtractor fixture.
        :param mock_garmin_client: Mock Garmin client fixture.
        """
        # Arrange.
        extractor.garmin_client = mock_garmin_client
        mock_garmin_client.get_sleep_data.return_value = None
        data_type = GARMIN_DATA_REGISTRY.get_by_name("SLEEP")

        # Act.
        with patch("garmin_health_data.extractor.time.sleep"):
            extractor._extract_data_by_type(
                data_type, date(2025, 1, 1), date(2025, 1, 3)
            )

        # Assert.
        mock_garmin_client.get_menstrual_calendar_data.assert_not_called()

    def test_fails_open_when_probe_returns_none(
        self, extractor, mock_garmin_client
    ) -> None:
        """
        A ``None`` probe response (total transport failure) runs the full window.

        :param extractor: GarminExtractor fixture.
        :param mock_garmin_client: Mock Garmin client fixture.
        """
        # Arrange.
        extractor.garmin_client = mock_garmin_client
        mock_garmin_client.get_menstrual_calendar_data.return_value = None

        # Act.
        result = extractor._menstrual_days_have_data(
            date(2024, 10, 5), date(2025, 1, 3)
        )

        # Assert.
        assert result is True

    def test_fails_open_when_probe_raises(self, extractor, mock_garmin_client) -> None:
        """
        An exception from the probe runs the full window rather than suppressing it.

        :param extractor: GarminExtractor fixture.
        :param mock_garmin_client: Mock Garmin client fixture.
        """
        # Arrange.
        extractor.garmin_client = mock_garmin_client
        mock_garmin_client.get_menstrual_calendar_data.side_effect = Exception("boom")

        # Act.
        result = extractor._menstrual_days_have_data(
            date(2024, 10, 5), date(2025, 1, 3)
        )

        # Assert.
        assert result is True

    def test_probe_retries_transient_error(self, extractor, mock_garmin_client) -> None:
        """
        A transient error on the probe is retried (via ``_with_retries``) rather than
        immediately falling back to the expensive full fan-out.

        :param extractor: GarminExtractor fixture.
        :param mock_garmin_client: Mock Garmin client fixture.
        """
        # Arrange: first probe call fails transiently, the retry returns cycles.
        extractor.garmin_client = mock_garmin_client
        mock_garmin_client.get_menstrual_calendar_data.side_effect = [
            socket.gaierror("transient"),
            {"cycleSummaries": [{"startDate": "2024-12-01"}]},
        ]

        # Act (patch sleep so the backoff does not slow the test).
        with patch("garmin_health_data.extractor.time.sleep"):
            result = extractor._menstrual_days_have_data(
                date(2024, 10, 5), date(2025, 1, 3)
            )

        # Assert: the probe retried and ultimately reported cycles.
        assert result is True
        assert mock_garmin_client.get_menstrual_calendar_data.call_count == 2

    def test_gate_true_when_summary_has_cycles(
        self, extractor, mock_garmin_client
    ) -> None:
        """
        A populated ``cycleSummaries`` list returns ``True``.

        :param extractor: GarminExtractor fixture.
        :param mock_garmin_client: Mock Garmin client fixture.
        """
        # Arrange.
        extractor.garmin_client = mock_garmin_client
        mock_garmin_client.get_menstrual_calendar_data.return_value = {
            "cycleSummaries": [{"startDate": "2024-12-01"}],
        }

        # Act.
        result = extractor._menstrual_days_have_data(
            date(2024, 10, 5), date(2025, 1, 3)
        )

        # Assert.
        assert result is True

    def test_gate_false_when_summary_empty(self, extractor, mock_garmin_client) -> None:
        """
        An empty ``cycleSummaries`` list returns ``False``.

        :param extractor: GarminExtractor fixture.
        :param mock_garmin_client: Mock Garmin client fixture.
        """
        # Arrange.
        extractor.garmin_client = mock_garmin_client
        mock_garmin_client.get_menstrual_calendar_data.return_value = {
            "cycleSummaries": [],
        }

        # Act.
        result = extractor._menstrual_days_have_data(
            date(2024, 10, 5), date(2025, 1, 3)
        )

        # Assert.
        assert result is False

    def test_fails_open_when_summary_missing_cycles_key(
        self, extractor, mock_garmin_client
    ) -> None:
        """
        A response missing ``cycleSummaries`` fails open rather than silently skipping.

        The wrapper contract always includes the key on a non-None response; an
        unexpected or partial shape must run the full window, not skip it.

        :param extractor: GarminExtractor fixture.
        :param mock_garmin_client: Mock Garmin client fixture.
        """
        # Arrange: a truthy but malformed response with no cycleSummaries key.
        extractor.garmin_client = mock_garmin_client
        mock_garmin_client.get_menstrual_calendar_data.return_value = {
            "loggedSymptomDays": [],
        }

        # Act.
        result = extractor._menstrual_days_have_data(
            date(2024, 10, 5), date(2025, 1, 3)
        )

        # Assert.
        assert result is True


class TestUtcMiddayStamp:
    """
    Tests for the deterministic filename timestamp builder.
    """

    def test_renders_fixed_midday_utc_format(self):
        """
        A calendar day renders as a colon-free, ``Z``-suffixed midday-UTC stamp.
        """
        assert _utc_midday_stamp(date(2026, 8, 15)) == "2026-08-15T12-00-00Z"

    def test_stamp_is_offset_free_and_filesystem_safe(self):
        """
        The stamp never contains a colon or a ``+`` offset, so it is safe on every
        filesystem and parses regardless of the installed pendulum version.
        """
        stamp = _utc_midday_stamp(date(2026, 1, 2))

        assert ":" not in stamp
        assert "+" not in stamp
        assert stamp.endswith("Z")


def test_save_garmin_data_writes_offset_free_filename(tmp_path):
    """
    Generated JSON filenames use the deterministic ``Z`` stamp with no ``+`` offset, so
    the processor's filename patterns never reject them.
    """
    extractor = GarminExtractor(
        start_date=date(2025, 1, 1),
        end_date=date(2025, 1, 1),
        ingest_dir=tmp_path,
        data_types=("STEPS",),
    )
    extractor.user_id = "1"

    paths = extractor._save_garmin_data(
        {"value": 1}, GARMIN_DATA_REGISTRY.get_by_name("STEPS"), date(2025, 1, 1)
    )

    name = paths[0].name
    assert name == "1_STEPS_2025-01-01T12-00-00Z.json"
    assert "+" not in name
    assert ":" not in name
