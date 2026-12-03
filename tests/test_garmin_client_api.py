"""
Tests for thin API wrappers in :mod:`garmin_health_data.garmin_client.api`.

Covers normalization of endpoint-specific empty-response shapes that the extractor's
generic ``if data:`` truthiness check would otherwise misclassify as non-empty.
"""

from unittest.mock import MagicMock

from garmin_health_data.garmin_client import api


class TestGetBodyComposition:
    """
    Tests for :func:`api.get_body_composition` endpoint and empty-response
    normalization.

    Body composition is fetched from the ``/weight-service/weight/range/{start}/{end}``
    endpoint with ``includeAll=true``, which returns *every* weigh-in per day under
    ``dailyWeightSummaries[].allWeightMetrics``. (The previous ``daterangesnapshot``
    endpoint returned only one representative weigh-in per day, dropping morning/evening
    weigh-ins; see #69.) On no-data ranges the endpoint returns a populated wrapper dict
    with an empty ``dailyWeightSummaries`` and a ``totalAverage`` of nulls; without
    normalization the extractor would write a useless JSON file for users without scale
    data, since a non-empty dict is truthy. ``get_body_composition`` collapses that
    shape to ``None`` so the extractor short-circuits.
    """

    def test_calls_range_includeall_endpoint(self) -> None:
        """
        The wrapper must hit ``/weight-service/weight/range/{start}/{end}`` with
        ``includeAll=true`` so the API returns all weigh-ins per day, not the one-per-
        day snapshot.
        """
        payload = {
            "dailyWeightSummaries": [
                {
                    "summaryDate": "2026-04-15",
                    "numOfWeightEntries": 1,
                    "allWeightMetrics": [
                        {
                            "timestampGMT": 1713182400000,
                            "weight": 75300.0,
                            "bmi": 24.5,
                            "sourceType": "INDEX_SCALE",
                        }
                    ],
                }
            ],
            "totalAverage": {"weight": 75300.0},
        }
        client = MagicMock()
        client._connectapi.return_value = payload

        result = api.get_body_composition(client, "2026-04-15")

        assert result is payload
        client._connectapi.assert_called_once_with(
            f"{api.WEIGHT_RANGE_URL}/2026-04-15/2026-04-15",
            params={"includeAll": "true"},
        )

    def test_returns_none_when_summaries_empty(self) -> None:
        """
        On no-data ranges the API returns the wrapper dict with an empty
        ``dailyWeightSummaries``.

        ``get_body_composition`` must collapse that to ``None`` so the extractor's
        truthiness check skips the file write.
        """
        client = MagicMock()
        client._connectapi.return_value = {
            "dailyWeightSummaries": [],
            "totalAverage": {"weight": None, "bmi": None},
            "previousDateWeight": {"weight": None},
            "nextDateWeight": {"weight": None},
        }

        result = api.get_body_composition(client, "2026-04-15")

        assert result is None

    def test_returns_none_when_summaries_missing(self) -> None:
        """
        Defensive: if the endpoint ever omits ``dailyWeightSummaries`` entirely, treat
        that as no data rather than letting a wrapper-only dict through.
        """
        client = MagicMock()
        client._connectapi.return_value = {"totalAverage": {"weight": None}}

        result = api.get_body_composition(client, "2026-04-15")

        assert result is None

    def test_returns_none_when_response_is_none(self) -> None:
        """
        If ``_connectapi`` returns ``None`` (e.g. transient empty body), pass that
        through as ``None`` rather than raising.
        """
        client = MagicMock()
        client._connectapi.return_value = None

        result = api.get_body_composition(client, "2026-04-15")

        assert result is None

    def test_default_enddate_matches_startdate(self) -> None:
        """
        When ``enddate`` is omitted, ``startdate`` is used for both path bounds (single-
        day query).

        The extractor itself calls this wrapper with the full requested window via
        ``_extract_range``; the default-enddate behavior is for direct callers
        (ad-hoc scripts, the activities downloader's per-day fallback).
        """
        client = MagicMock()
        client._connectapi.return_value = {"dailyWeightSummaries": []}

        api.get_body_composition(client, "2026-04-15")

        client._connectapi.assert_called_once_with(
            f"{api.WEIGHT_RANGE_URL}/2026-04-15/2026-04-15",
            params={"includeAll": "true"},
        )


class TestGetMenstrualDataForDate:
    """
    Tests for :func:`api.get_menstrual_data_for_date` response-shape normalization.

    The dayview endpoint returns a bare ``{}`` for days outside every cycle window. That
    alone would be filtered by the extractor's ``if data:`` truthiness check (``{}`` is
    falsy in Python). The wrapper's additional value is filtering *truthy* response
    shapes that lack the expected ``daySummary`` / ``dayLog`` keys (e.g. an unexpected
    wrapper-only dict) so the extractor never persists meaningless payloads. These tests
    cover both the falsy-empty and truthy-but- unknown paths, plus the happy-path
    passthroughs.
    """

    def test_returns_payload_when_logged(self) -> None:
        """
        A populated dayview response with both ``daySummary`` and ``dayLog`` must be
        returned verbatim so the extractor saves the file and the processor can map
        fields downstream.
        """
        payload = {
            "daySummary": {
                "startDate": "2026-05-23",
                "dayInCycle": 3,
                "periodLength": 3,
                "currentPhase": 1,
                "lengthOfCurrentPhase": 3,
                "daysUntilNextPhase": 1,
                "predictedCycleLength": 28,
                "cycleType": "REGULAR",
                "predictedCycle": False,
            },
            "dayLog": {
                "userProfilePk": 15007510,
                "calendarDate": "2026-05-25",
                "symptoms": ["BACKACHE", "CRAMPS"],
                "moods": ["HAPPY"],
                "discharge": ["CREAMY"],
                "flow": "HEAVY",
                "sexDrive": "AVERAGE",
                "sexualActivity": "PROTECTED",
                "notes": "test",
                "reportTimestamp": "2026-05-25T18:34:49.9",
                "hasBabyMovement": False,
                "ovulationDay": True,
            },
        }
        client = MagicMock()
        client._connectapi.return_value = payload

        result = api.get_menstrual_data_for_date(client, "2026-05-25")

        assert result is payload
        client._connectapi.assert_called_once_with(
            f"{api.MENSTRUAL_DAYVIEW_URL}/2026-05-25"
        )

    def test_returns_payload_with_only_day_summary(self) -> None:
        """
        Garmin can return a daySummary without a dayLog when the day falls in a
        predicted cycle window the user hasn't logged.

        Pass it through; the processor will skip the dayLog scalars.
        """
        payload = {
            "daySummary": {
                "startDate": "2026-05-23",
                "dayInCycle": 5,
                "currentPhase": 2,
                "predictedCycle": True,
            }
        }
        client = MagicMock()
        client._connectapi.return_value = payload

        result = api.get_menstrual_data_for_date(client, "2026-05-27")

        assert result is payload

    def test_returns_none_when_empty_dict(self) -> None:
        """
        Unlogged days outside any cycle window return ``{}``.

        Must collapse to None.
        """
        client = MagicMock()
        client._connectapi.return_value = {}

        result = api.get_menstrual_data_for_date(client, "2026-05-25")

        assert result is None

    def test_returns_none_when_response_is_none(self) -> None:
        """
        Transient empty-body responses pass through as ``None``.
        """
        client = MagicMock()
        client._connectapi.return_value = None

        result = api.get_menstrual_data_for_date(client, "2026-05-25")

        assert result is None

    def test_returns_none_when_only_unknown_keys(self) -> None:
        """
        Defensive: if the endpoint returns a wrapper with neither daySummary nor dayLog,
        treat as no data rather than letting an unknown shape through.
        """
        client = MagicMock()
        client._connectapi.return_value = {"unexpected": "shape"}

        result = api.get_menstrual_data_for_date(client, "2026-05-25")

        assert result is None


class TestGetMenstrualCalendarData:
    """
    Tests for :func:`api.get_menstrual_calendar_data` covering both empty-response
    normalization and the 92-day pagination loop.
    """

    def test_returns_payload_for_single_chunk(self) -> None:
        """
        For a range within the 92-day API limit, the wrapper issues exactly one HTTP
        call and returns the merged payload.
        """
        cycle_payload = {
            "cycleSummaries": [
                {
                    "startDate": "2026-05-23",
                    "periodLength": 3,
                    "predictedCycle": False,
                }
            ],
            "loggedSymptomDays": ["2026-05-25"],
            "loggedOvulationDays": [],
            "loggedNoteDays": ["2026-05-25"],
        }
        client = MagicMock()
        client._connectapi.return_value = cycle_payload

        result = api.get_menstrual_calendar_data(client, "2026-04-01", "2026-05-25")

        assert client._connectapi.call_count == 1
        assert result is not None
        assert result["cycleSummaries"] == cycle_payload["cycleSummaries"]
        assert result["loggedSymptomDays"] == ["2026-05-25"]

    def test_paginates_when_range_exceeds_92_days(self) -> None:
        """
        Ranges longer than 92 days are split into contiguous sub-windows.

        Verify the wrapper issues multiple HTTP calls with non-overlapping date pairs
        that fully cover the requested range.
        """
        client = MagicMock()
        client._connectapi.return_value = {"cycleSummaries": []}

        api.get_menstrual_calendar_data(client, "2026-01-01", "2026-06-30")

        # 2026-01-01 .. 2026-06-30 inclusive is 181 days; at a 92-day max range per
        # request, that's exactly 2 chunks: 2026-01-01..2026-04-02 (92 days) and
        # 2026-04-03..2026-06-30 (89 days).
        assert client._connectapi.call_count == 2
        called_urls = [c.args[0] for c in client._connectapi.call_args_list]
        # First chunk starts at requested start, last chunk ends at requested end,
        # chunks are contiguous (chunk 2's start == chunk 1's end + 1 day).
        assert called_urls[0].endswith("/2026-01-01/2026-04-02")
        assert called_urls[1].endswith("/2026-04-03/2026-06-30")

    def test_merges_cycle_summaries_dedup_by_start_date(self) -> None:
        """
        A cycle that straddles a chunk boundary may appear in adjacent chunks.

        The wrapper must dedupe on startDate so the result contains one entry per cycle.
        """
        chunk_one = {
            "cycleSummaries": [
                {"startDate": "2026-03-01", "periodLength": 5, "predictedCycle": False}
            ],
            "loggedSymptomDays": [],
            "loggedOvulationDays": [],
            "loggedNoteDays": [],
        }
        chunk_two = {
            "cycleSummaries": [
                # Same cycle reappears in second chunk.
                {"startDate": "2026-03-01", "periodLength": 5, "predictedCycle": False},
                {"startDate": "2026-05-23", "periodLength": 3, "predictedCycle": False},
            ],
            "loggedSymptomDays": [],
            "loggedOvulationDays": [],
            "loggedNoteDays": [],
        }
        client = MagicMock()
        client._connectapi.side_effect = [chunk_one, chunk_two]

        result = api.get_menstrual_calendar_data(client, "2026-01-01", "2026-05-25")

        assert result is not None
        starts = [c["startDate"] for c in result["cycleSummaries"]]
        assert starts == ["2026-03-01", "2026-05-23"]

    def test_merges_logged_day_arrays_across_chunks(self) -> None:
        """
        Logged-day arrays merge into sorted unique lists across chunks.
        """
        chunk_one = {
            "cycleSummaries": [
                {"startDate": "2026-03-01", "periodLength": 5, "predictedCycle": False}
            ],
            "loggedSymptomDays": ["2026-03-02"],
            "loggedOvulationDays": [],
            "loggedNoteDays": ["2026-03-04"],
        }
        chunk_two = {
            "cycleSummaries": [
                {"startDate": "2026-05-23", "periodLength": 3, "predictedCycle": False}
            ],
            "loggedSymptomDays": ["2026-05-25", "2026-03-02"],
            "loggedOvulationDays": ["2026-05-25"],
            "loggedNoteDays": [],
        }
        client = MagicMock()
        client._connectapi.side_effect = [chunk_one, chunk_two]

        result = api.get_menstrual_calendar_data(client, "2026-01-01", "2026-05-25")

        assert result is not None
        assert result["loggedSymptomDays"] == ["2026-03-02", "2026-05-25"]
        assert result["loggedOvulationDays"] == ["2026-05-25"]
        assert result["loggedNoteDays"] == ["2026-03-04"]

    def test_empty_cycles_response_returns_merged_shape(self) -> None:
        """
        A successful response with no cycles must still return the merged shape (empty
        arrays) so the file lands and ``_process_menstrual_cycle_summary`` runs its
        wipe-and-replace policy for stale predicted rows.

        Without this, a user who stopped tracking cycles (or who has none in the queried
        window) would leave previously-extracted predicted rows stranded in the database
        forever, since the processor would never run.
        """
        client = MagicMock()
        client._connectapi.return_value = {
            "cycleSummaries": [],
            "loggedSymptomDays": [],
            "loggedOvulationDays": [],
            "loggedNoteDays": [],
        }

        result = api.get_menstrual_calendar_data(client, "2026-04-01", "2026-05-25")

        assert result is not None
        assert result["cycleSummaries"] == []
        assert result["loggedSymptomDays"] == []

    def test_returns_none_when_all_chunks_return_none(self) -> None:
        """
        Distinct from the empty-but-successful case above: when every chunk's HTTP call
        returns ``None`` (e.g. a transport failure swallowed by the retry layer), the
        wrapper returns ``None`` so the extractor skips writing a file.

        We have no signal at all in that case, so there's nothing for the processor to
        act on.
        """
        client = MagicMock()
        client._connectapi.return_value = None

        result = api.get_menstrual_calendar_data(client, "2026-04-01", "2026-05-25")

        assert result is None

    def test_default_enddate_matches_startdate(self) -> None:
        """
        When ``enddate`` is omitted, ``startdate`` is used for both bounds.
        """
        client = MagicMock()
        client._connectapi.return_value = {"cycleSummaries": []}

        api.get_menstrual_calendar_data(client, "2026-05-25")

        client._connectapi.assert_called_once()
        url = client._connectapi.call_args.args[0]
        assert url.endswith("/2026-05-25/2026-05-25")

    def test_raises_on_backwards_range(self) -> None:
        """
        Enddate before startdate must raise rather than silently looping forever.
        """
        import pytest

        client = MagicMock()
        with pytest.raises(ValueError, match="on or after"):
            api.get_menstrual_calendar_data(client, "2026-05-25", "2026-05-01")


class TestGetRunningTolerance:
    """
    Tests for :func:`api.get_running_tolerance` endpoint, params, and empty-response
    normalization.
    """

    def test_calls_endpoint_with_params(self) -> None:
        """
        The wrapper hits ``/metrics-service/metrics/runningtolerance/stats`` with
        ``startDate`` / ``endDate`` / ``aggregation`` query params and returns the list.
        """
        payload = [{"calendarDate": "2026-03-15", "tolerance": 60914}]
        client = MagicMock()
        client._connectapi.return_value = payload

        result = api.get_running_tolerance(
            client, "2026-03-15", "2026-03-18", aggregation="daily"
        )

        assert result is payload
        client._connectapi.assert_called_once_with(
            api.RUNNING_TOLERANCE_URL,
            params={
                "startDate": "2026-03-15",
                "endDate": "2026-03-18",
                "aggregation": "daily",
            },
        )

    def test_empty_list_normalized_to_none(self) -> None:
        """
        Accounts without a compatible watch get an empty array; it is normalized to
        ``None`` so the extractor skips the file write.
        """
        client = MagicMock()
        client._connectapi.return_value = []

        assert api.get_running_tolerance(client, "2026-03-15", "2026-03-18") is None

    def test_none_response_returns_none(self) -> None:
        """
        A ``None`` response passes through as ``None`` rather than raising.
        """
        client = MagicMock()
        client._connectapi.return_value = None

        assert api.get_running_tolerance(client, "2026-03-15", "2026-03-18") is None

    def test_default_enddate_and_aggregation(self) -> None:
        """
        Omitting ``enddate`` uses ``startdate`` for both bounds; ``aggregation``
        defaults to ``"daily"``.
        """
        client = MagicMock()
        client._connectapi.return_value = [{"calendarDate": "2026-03-15"}]

        api.get_running_tolerance(client, "2026-03-15")

        client._connectapi.assert_called_once_with(
            api.RUNNING_TOLERANCE_URL,
            params={
                "startDate": "2026-03-15",
                "endDate": "2026-03-15",
                "aggregation": "daily",
            },
        )


class TestGetActivityDetails:
    """
    Tests for :func:`api.get_activity_details`.
    """

    def test_calls_activity_endpoint(self) -> None:
        """
        Fetches ``/activity-service/activity/{id}`` and returns the detail dict.
        """
        payload = {"activityId": 111, "metadataDTO": {"childIds": [1, 2]}}
        client = MagicMock()
        client._connectapi.return_value = payload

        result = api.get_activity_details(client, 111)

        assert result is payload
        client._connectapi.assert_called_once_with(f"{api.ACTIVITY_URL}/111")

    def test_none_response_returns_none(self) -> None:
        """
        A falsy response passes through as ``None``.
        """
        client = MagicMock()
        client._connectapi.return_value = None
        assert api.get_activity_details(client, 111) is None


class TestGetRacePredictions:
    """
    Tests for the range guard in :func:`api.get_race_predictions`.

    Garmin accepts a 365-day difference between ``fromCalendarDate`` and
    ``toCalendarDate`` and rejects a 366-day difference with HTTP 400, so the wrapper
    must reject the latter before calling the endpoint.
    """

    def test_accepts_365_day_difference(self) -> None:
        """
        A range whose dates are exactly 365 days apart calls the daily endpoint.
        """
        client = MagicMock()
        client.display_name = "user"
        client._connectapi.return_value = []

        api.get_race_predictions(client, "2025-12-03", "2026-12-03", "daily")

        client._connectapi.assert_called_once_with(
            "/metrics-service/metrics/racepredictions/daily/user",
            params={
                "fromCalendarDate": "2025-12-03",
                "toCalendarDate": "2026-12-03",
            },
        )

    def test_rejects_366_day_difference(self) -> None:
        """
        A range whose dates are 366 days apart raises without calling the endpoint.
        """
        import pytest

        client = MagicMock()
        client.display_name = "user"

        with pytest.raises(ValueError, match="365 days"):
            api.get_race_predictions(client, "2025-12-02", "2026-12-03", "daily")
        client._connectapi.assert_not_called()


class TestGetDailyRacePredictions:
    """
    Tests for :func:`api.get_daily_race_predictions` covering the 365-day chunking loop
    and response handling.
    """

    def test_single_chunk_returns_rows(self) -> None:
        """
        A range within the limit issues one call and returns its rows unchanged.
        """
        rows = [
            {"calendarDate": "2026-11-30", "time5K": 1142},
            {"calendarDate": "2026-12-01", "time5K": 1140},
        ]
        client = MagicMock()
        client.display_name = "user"
        client._connectapi.return_value = rows

        result = api.get_daily_race_predictions(client, "2026-11-30", "2026-12-01")

        assert client._connectapi.call_count == 1
        assert result == rows

    def test_chunks_ranges_longer_than_one_year(self) -> None:
        """
        A range spanning more than 365 days is split into contiguous chunks whose dates
        are at most 365 days apart, and the rows are concatenated in order.
        """
        client = MagicMock()
        client.display_name = "user"
        client._connectapi.side_effect = [
            [{"calendarDate": "2024-01-01"}],
            [{"calendarDate": "2025-01-01"}],
            [{"calendarDate": "2026-01-02"}],
        ]

        result = api.get_daily_race_predictions(client, "2024-01-01", "2026-03-01")

        params = [c.kwargs["params"] for c in client._connectapi.call_args_list]
        # 2024 is a leap year: 2024-01-01 + 365 days = 2024-12-31.
        assert params == [
            {"fromCalendarDate": "2024-01-01", "toCalendarDate": "2024-12-31"},
            {"fromCalendarDate": "2025-01-01", "toCalendarDate": "2026-01-01"},
            {"fromCalendarDate": "2026-01-02", "toCalendarDate": "2026-03-01"},
        ]
        assert [r["calendarDate"] for r in result] == [
            "2024-01-01",
            "2025-01-01",
            "2026-01-02",
        ]

    def test_empty_and_none_responses_return_empty_list(self) -> None:
        """
        Ranges without data (``[]``), ``None``, or HTTP 204 (``{}``) yield no rows.
        """
        client = MagicMock()
        client.display_name = "user"
        client._connectapi.side_effect = [[], None, {}]

        assert api.get_daily_race_predictions(client, "2010-01-01", "2012-01-03") == []
        assert client._connectapi.call_count == 3

    def test_no_content_chunk_keeps_rows_from_other_chunks(self) -> None:
        """
        An HTTP 204 chunk (``{}``) does not discard rows fetched from other chunks.
        """
        client = MagicMock()
        client.display_name = "user"
        client._connectapi.side_effect = [[{"calendarDate": "2024-01-01"}], {}]

        result = api.get_daily_race_predictions(client, "2024-01-01", "2025-01-02")
        assert [r["calendarDate"] for r in result] == ["2024-01-01"]

    def test_unexpected_shape_raises(self) -> None:
        """
        A non-list response raises so the extractor records a failure for the window.
        """
        import pytest

        client = MagicMock()
        client.display_name = "user"
        client._connectapi.return_value = {"calendarDate": "2026-12-01"}

        with pytest.raises(ValueError, match="expected a list"):
            api.get_daily_race_predictions(client, "2026-11-01", "2026-12-01")

    def test_raises_on_backwards_range(self) -> None:
        """
        An end date before the start date raises without calling the endpoint.
        """
        import pytest

        client = MagicMock()
        with pytest.raises(ValueError, match="on or after"):
            api.get_daily_race_predictions(client, "2026-12-01", "2026-11-01")
        client._connectapi.assert_not_called()
