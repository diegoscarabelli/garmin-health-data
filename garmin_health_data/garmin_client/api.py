"""
API method implementations for the vendored Garmin Connect client.

Each function here corresponds to one of the Garmin Connect endpoints the
openetl pipeline consumes. The functions are written as plain functions taking
the ``GarminClient`` instance as their first argument so that the client class
can stay slim, and so that the file is testable in isolation.

Method-to-endpoint mapping is inherited from the upstream ``python-garminconnect``
library; URL templates live in :mod:`.constants`.

The supported endpoints:

- Daily wellness:        sleep, stress, respiration, heart_rates, training_readiness,
                         training_status, steps, floors, intensity_minutes,
                         menstrual_cycle_dayview
- Range data:            activities_by_date (paginated), activity_exercise_sets,
                         body_composition, menstrual_cycle_calendar (paginated),
                         daily_race_predictions (paginated)
- No-date metadata:      personal_records, race_predictions (latest), user_profile,
                         gear (paginated), gear_activity_ids (paginated)
- Binary download:       download_activity (FIT/TCX/GPX/KML/CSV)
"""

import re
from datetime import datetime, timedelta
from enum import Enum, auto
from typing import TYPE_CHECKING, Any, Dict, List, Optional

from .constants import (
    ACTIVITIES_URL,
    ACTIVITY_URL,
    CSV_DOWNLOAD_URL,
    DAILY_INTENSITY_MINUTES_URL,
    DAILY_RESPIRATION_URL,
    DAILY_SLEEP_URL,
    DAILY_STRESS_URL,
    FIT_DOWNLOAD_URL,
    FLOORS_CHART_DAILY_URL,
    GEAR_ACTIVITIES_PAGE_SIZE,
    GEAR_ACTIVITIES_URL,
    GEAR_LIST_PAGE_SIZE,
    GEAR_LIST_URL,
    GPX_DOWNLOAD_URL,
    HEART_RATES_DAILY_URL,
    KML_DOWNLOAD_URL,
    MENSTRUAL_CALENDAR_MAX_DAYS,
    MENSTRUAL_CALENDAR_URL,
    MENSTRUAL_DAYVIEW_URL,
    PERSONAL_RECORD_URL,
    RACE_PREDICTIONS_MAX_RANGE_DAYS,
    RACE_PREDICTOR_URL,
    RUNNING_TOLERANCE_URL,
    TCX_DOWNLOAD_URL,
    TRAINING_READINESS_URL,
    TRAINING_STATUS_URL,
    USER_SETTINGS_URL,
    USER_SUMMARY_CHART_URL,
    WEIGHT_RANGE_URL,
)

if TYPE_CHECKING:
    from .client import GarminClient


_DATE_FORMAT_STR = "%Y-%m-%d"
_DATE_FORMAT_REGEX = re.compile(r"^\d{4}-\d{2}-\d{2}$")


class ActivityDownloadFormat(Enum):
    """
    Supported binary download formats for ``download_activity``.

    The openetl pipeline only ever uses ``ORIGINAL`` (zipped FIT). The other members
    exist for signature parity with upstream ``python-garminconnect``.
    """

    ORIGINAL = auto()
    TCX = auto()
    GPX = auto()
    KML = auto()
    CSV = auto()


def _validate_date_format(date_str: str, param_name: str = "date") -> str:
    """
    Validate that a date string is in ``YYYY-MM-DD`` format and represents a real date.

    :param date_str: Date string to validate.
    :param param_name: Name of the calling parameter, for error messages.
    :return: The validated, whitespace-stripped date string.
    :raises ValueError: If the input is not a string, has the wrong shape, or does not
        represent a real calendar date.
    """
    if not isinstance(date_str, str):
        raise ValueError(f"{param_name} must be a string")

    date_str = date_str.strip()

    if not _DATE_FORMAT_REGEX.fullmatch(date_str):
        raise ValueError(
            f"{param_name} must be in format 'YYYY-MM-DD', got: {date_str}"
        )

    try:
        datetime.strptime(date_str, _DATE_FORMAT_STR)
    except ValueError as e:
        raise ValueError(f"invalid {param_name}: {e}") from e

    return date_str


# ----------------------------------------------------------------------------------------
# DAILY WELLNESS METHODS
# ----------------------------------------------------------------------------------------


def get_sleep_data(client: "GarminClient", cdate: str) -> Dict[str, Any]:
    """
    Fetch sleep data for the given date.

    :param client: GarminClient instance.
    :param cdate: Date in ``YYYY-MM-DD`` format.
    :return: Sleep data dictionary including sleep stages, scores, HRV, and breathing
        disruptions.
    """
    cdate = _validate_date_format(cdate, "cdate")
    url = f"{DAILY_SLEEP_URL}/{client.display_name}"
    params = {"date": cdate, "nonSleepBufferMinutes": 60}
    return client._connectapi(url, params=params)


def get_stress_data(client: "GarminClient", cdate: str) -> Dict[str, Any]:
    """
    Fetch stress and body battery data for the given date.

    :param client: GarminClient instance.
    :param cdate: Date in ``YYYY-MM-DD`` format.
    :return: Stress data dictionary with 3-minute interval time series.
    """
    cdate = _validate_date_format(cdate, "cdate")
    url = f"{DAILY_STRESS_URL}/{cdate}"
    return client._connectapi(url)


def get_respiration_data(client: "GarminClient", cdate: str) -> Dict[str, Any]:
    """
    Fetch respiration data for the given date.

    :param client: GarminClient instance.
    :param cdate: Date in ``YYYY-MM-DD`` format.
    :return: Respiration dictionary with 2-minute interval and 1-hour aggregate
        readings.
    """
    cdate = _validate_date_format(cdate, "cdate")
    url = f"{DAILY_RESPIRATION_URL}/{cdate}"
    return client._connectapi(url)


def get_heart_rates(client: "GarminClient", cdate: str) -> Dict[str, Any]:
    """
    Fetch heart rate data for the given date.

    :param client: GarminClient instance.
    :param cdate: Date in ``YYYY-MM-DD`` format.
    :return: Heart rate dictionary with 2-minute interval time series.
    """
    cdate = _validate_date_format(cdate, "cdate")
    url = f"{HEART_RATES_DAILY_URL}/{client.display_name}"
    params = {"date": cdate}
    return client._connectapi(url, params=params)


def get_training_readiness(client: "GarminClient", cdate: str) -> List[Dict[str, Any]]:
    """
    Fetch training readiness scores for the given date.

    :param client: GarminClient instance.
    :param cdate: Date in ``YYYY-MM-DD`` format.
    :return: List of training readiness score dictionaries for the day.
    """
    cdate = _validate_date_format(cdate, "cdate")
    url = f"{TRAINING_READINESS_URL}/{cdate}"
    return client._connectapi(url)


def get_training_status(client: "GarminClient", cdate: str) -> Dict[str, Any]:
    """
    Fetch training status data for the given date.

    :param client: GarminClient instance.
    :param cdate: Date in ``YYYY-MM-DD`` format.
    :return: Training status dictionary including VO2 max, training load, and ACWR.
    """
    cdate = _validate_date_format(cdate, "cdate")
    url = f"{TRAINING_STATUS_URL}/{cdate}"
    return client._connectapi(url)


def get_steps_data(client: "GarminClient", cdate: str) -> List[Dict[str, Any]]:
    """
    Fetch steps data for the given date.

    Returns an empty list when the API returns ``None`` (e.g. for dates with no sync
    history). This matches upstream ``python-garminconnect`` behavior so the openetl
    pipeline's downstream filtering is unchanged.

    :param client: GarminClient instance.
    :param cdate: Date in ``YYYY-MM-DD`` format.
    :return: List of 15-minute steps interval dictionaries, or an empty list.
    """
    cdate = _validate_date_format(cdate, "cdate")
    url = f"{USER_SUMMARY_CHART_URL}/{client.display_name}"
    params = {"date": cdate}
    response = client._connectapi(url, params=params)
    if response is None:
        return []
    return response


def get_floors(client: "GarminClient", cdate: str) -> Dict[str, Any]:
    """
    Fetch floors climbed and descended data for the given date.

    :param client: GarminClient instance.
    :param cdate: Date in ``YYYY-MM-DD`` format.
    :return: Floors dictionary with 15-minute interval time series.
    """
    cdate = _validate_date_format(cdate, "cdate")
    url = f"{FLOORS_CHART_DAILY_URL}/{cdate}"
    return client._connectapi(url)


def get_intensity_minutes_data(client: "GarminClient", cdate: str) -> Dict[str, Any]:
    """
    Fetch intensity minutes data for the given date.

    :param client: GarminClient instance.
    :param cdate: Date in ``YYYY-MM-DD`` format.
    :return: Intensity minutes dictionary with weekly and daily moderate/vigorous
        breakdown.
    """
    cdate = _validate_date_format(cdate, "cdate")
    url = f"{DAILY_INTENSITY_MINUTES_URL}/{cdate}"
    return client._connectapi(url)


def get_menstrual_data_for_date(
    client: "GarminClient", cdate: str
) -> Optional[Dict[str, Any]]:
    """
    Fetch menstrual cycle dayview data for the given date.

    The dayview endpoint returns the per-day cycle state (phase, day-in-cycle, predicted
    cycle length) wrapped in ``daySummary`` plus the user's logged data (symptoms,
    moods, discharge, flow, sex drive, sexual activity, notes, ovulation/baby-movement
    flags) wrapped in ``dayLog``. Days inside a predicted-cycle window return
    ``daySummary`` populated and ``dayLog: null``; days outside every cycle window
    return a bare ``{}``.

    Returns ``None`` when neither ``daySummary`` nor ``dayLog`` is present. The
    extractor's ``if data:`` check already drops a bare ``{}`` (it's falsy), but this
    wrapper additionally drops *truthy* response shapes that lack the expected keys
    (e.g. an unexpected wrapper-only dict) so the extractor never persists meaningless
    payloads to disk.

    :param client: GarminClient instance.
    :param cdate: Date in ``YYYY-MM-DD`` format.
    :return: Menstrual cycle dictionary with ``daySummary`` and ``dayLog`` keys, or
        ``None`` when no cycle data exists for the date.
    """
    cdate = _validate_date_format(cdate, "cdate")
    url = f"{MENSTRUAL_DAYVIEW_URL}/{cdate}"
    result = client._connectapi(url)
    if result and (result.get("daySummary") or result.get("dayLog")):
        return result
    return None


def get_body_composition(
    client: "GarminClient", startdate: str, enddate: Optional[str] = None
) -> Optional[Dict[str, Any]]:
    """
    Fetch scale weigh-ins (weight and body composition) for a date range.

    Uses the ``/weight-service/weight/range/{start}/{end}`` endpoint with
    ``includeAll=true``, which returns *every* weigh-in per day grouped under
    ``dailyWeightSummaries`` (one entry per local calendar day; each carries its day's
    weigh-ins in ``allWeightMetrics`` and the local day in ``summaryDate``). A user may
    weigh more than once per day, in which case ``allWeightMetrics`` holds multiple
    entries. The previously used ``daterangesnapshot`` endpoint returned only one
    representative weigh-in per day, silently dropping the rest (see #69).

    On ranges with no weigh-in the Garmin endpoint returns a populated wrapper dict (an
    empty ``dailyWeightSummaries`` plus ``totalAverage`` / ``previousDateWeight`` /
    ``nextDateWeight`` of nulls) rather than an empty response. This function normalizes
    that shape to ``None`` so the extractor's ``if data:`` truthiness check skips the
    file write, matching the behavior of other RANGE-typed endpoints (e.g.
    ``ACTIVITIES_LIST``).

    :param client: GarminClient instance.
    :param startdate: Start date in ``YYYY-MM-DD`` format.
    :param enddate: Optional end date in ``YYYY-MM-DD`` format. Defaults to
        ``startdate``.
    :return: Dictionary with ``dailyWeightSummaries`` (one entry per day, each with an
        ``allWeightMetrics`` list of weigh-ins), or ``None`` if no weigh-ins were
        recorded.
    """
    startdate = _validate_date_format(startdate, "startdate")
    if enddate is None:
        enddate = startdate
    else:
        enddate = _validate_date_format(enddate, "enddate")
    url = f"{WEIGHT_RANGE_URL}/{startdate}/{enddate}"
    # Send the literal lowercase string so the wire format matches the documented
    # ``includeAll=true`` param; ``requests`` would serialize a Python bool as
    # ``includeAll=True`` (capitalized), relying on Garmin's case-insensitive parsing.
    result = client._connectapi(url, params={"includeAll": "true"})
    if result and result.get("dailyWeightSummaries"):
        return result
    return None


def get_running_tolerance(
    client: "GarminClient",
    startdate: str,
    enddate: Optional[str] = None,
    aggregation: str = "daily",
) -> Optional[List[Dict[str, Any]]]:
    """
    Fetch Garmin's biomechanical running tolerance data for a date range.

    Uses the ``/metrics-service/metrics/runningtolerance/stats`` endpoint with
    ``startDate`` / ``endDate`` / ``aggregation`` query params. Returns a list of
    per-period objects, one per calendar day for ``aggregation="daily"`` (each carrying
    ``calendarDate``, ``totalImpactLoad``, ``totalDistance``, ``tolerance``, and the
    ``startOfWeek`` / ``endOfWeek`` / ``weekIndex`` grouping of the containing week).

    Running tolerance requires a compatible Garmin watch. Accounts without one get an
    empty array from the endpoint, which this function normalizes to ``None`` so the
    extractor's ``if data:`` truthiness check skips the file write (matching the other
    RANGE-typed endpoints).

    :param client: GarminClient instance.
    :param startdate: Start date in ``YYYY-MM-DD`` format.
    :param enddate: Optional end date in ``YYYY-MM-DD`` format. Defaults to
        ``startdate``.
    :param aggregation: ``"daily"`` (one row per day) or ``"weekly"`` (one row per
        week). Defaults to ``"daily"``.
    :return: List of running tolerance rows, or ``None`` if none were recorded.
    """
    startdate = _validate_date_format(startdate, "startdate")
    if enddate is None:
        enddate = startdate
    else:
        enddate = _validate_date_format(enddate, "enddate")
    result = client._connectapi(
        RUNNING_TOLERANCE_URL,
        params={
            "startDate": startdate,
            "endDate": enddate,
            "aggregation": aggregation,
        },
    )
    if result:
        return result
    return None


def get_activity_details(
    client: "GarminClient", activity_id: int
) -> Optional[Dict[str, Any]]:
    """
    Fetch the full detail record for a single activity.

    Uses ``/activity-service/activity/{activity_id}``. The detail response carries
    ``activityTypeDTO`` / ``eventTypeDTO``, a ``summaryDTO`` of aggregate metrics, and a
    ``metadataDTO`` whose ``childIds`` lists the leg activities of a multi-sport parent
    (absent for ordinary activities). Used to expand multi-sport parents into their
    legs.

    :param client: GarminClient instance.
    :param activity_id: Garmin activity ID.
    :return: The activity detail dict, or ``None`` when the API returns nothing.
    """
    result = client._connectapi(f"{ACTIVITY_URL}/{activity_id}")
    if result:
        return result
    return None


def get_menstrual_calendar_data(
    client: "GarminClient", startdate: str, enddate: Optional[str] = None
) -> Optional[Dict[str, Any]]:
    """
    Fetch menstrual cycle summaries (observed and predicted) for a date range.

    The Garmin calendar endpoint enforces a hard ``MENSTRUAL_CALENDAR_MAX_DAYS``
    (92-day) max range per request. This wrapper chunks longer ranges into contiguous
    sub-windows, calls the endpoint once per chunk, and merges results. Duplicate
    ``cycleSummaries`` entries (a single cycle may appear in adjacent chunks) are
    deduped by ``startDate``; ``loggedSymptomDays`` / ``loggedOvulationDays`` /
    ``loggedNoteDays`` are merged into sorted unique lists.

    Returns ``None`` only when no chunk produced a response (e.g. transport failure on
    every chunk). A successful response with zero cycles still returns the merged shape
    with empty arrays so the file lands and ``_process_menstrual_cycle_summary`` can
    fire its wipe-and-replace policy for stale predicted rows. Without this, a user who
    stopped tracking cycles (or never had any in the queried window) would leave
    previously-extracted predicted rows stranded in the database.

    :param client: GarminClient instance.
    :param startdate: Range start (``YYYY-MM-DD``, inclusive).
    :param enddate: Range end (``YYYY-MM-DD``, inclusive). Defaults to ``startdate``.
    :return: Merged calendar dictionary (possibly with empty arrays), or ``None`` when
        no chunk in the range produced a response.
    """
    startdate = _validate_date_format(startdate, "startdate")
    if enddate is None:
        enddate = startdate
    else:
        enddate = _validate_date_format(enddate, "enddate")

    start = datetime.strptime(startdate, _DATE_FORMAT_STR).date()
    end = datetime.strptime(enddate, _DATE_FORMAT_STR).date()
    if end < start:
        raise ValueError(
            f"enddate ({enddate}) must be on or after startdate ({startdate})"
        )

    chunk_step = timedelta(days=MENSTRUAL_CALENDAR_MAX_DAYS - 1)
    cycles_by_start: Dict[str, Dict[str, Any]] = {}
    logged_symptom: set = set()
    logged_ovulation: set = set()
    logged_note: set = set()
    got_response = False

    chunk_start = start
    while chunk_start <= end:
        chunk_end = min(chunk_start + chunk_step, end)
        url = f"{MENSTRUAL_CALENDAR_URL}/{chunk_start.isoformat()}/{chunk_end.isoformat()}"
        result = client._connectapi(url)
        if result is not None:
            got_response = True
            for cycle in result.get("cycleSummaries") or []:
                cycle_start = cycle.get("startDate")
                if cycle_start:
                    cycles_by_start[cycle_start] = cycle
            logged_symptom.update(result.get("loggedSymptomDays") or [])
            logged_ovulation.update(result.get("loggedOvulationDays") or [])
            logged_note.update(result.get("loggedNoteDays") or [])
        chunk_start = chunk_end + timedelta(days=1)

    if not got_response:
        return None

    return {
        "cycleSummaries": [cycles_by_start[k] for k in sorted(cycles_by_start)],
        "loggedSymptomDays": sorted(logged_symptom),
        "loggedOvulationDays": sorted(logged_ovulation),
        "loggedNoteDays": sorted(logged_note),
    }


# ----------------------------------------------------------------------------------------
# RANGE ACTIVITY METHODS
# ----------------------------------------------------------------------------------------


def get_activities_by_date(
    client: "GarminClient",
    startdate: str,
    enddate: Optional[str] = None,
    activitytype: Optional[str] = None,
    sortorder: Optional[str] = None,
) -> List[Dict[str, Any]]:
    """
    Fetch activities recorded between two dates, paginated 20 at a time.

    Mimics the Garmin Connect web app's infinite-scroll behavior: keep fetching
    20-activity pages until the API returns an empty list.

    :param client: GarminClient instance.
    :param startdate: Start date in ``YYYY-MM-DD`` format.
    :param enddate: Optional end date in ``YYYY-MM-DD`` format.
    :param activitytype: Optional activity type filter (``cycling``, ``running``,
        ``swimming``, ``multi_sport``, ``fitness_equipment``, ``hiking``, ``walking``,
        ``other``).
    :param sortorder: Optional sort direction (``asc`` to override the default
        descending order).
    :return: List of activity dictionaries.
    """
    activities: List[Dict[str, Any]] = []
    start = 0
    limit = 20

    startdate = _validate_date_format(startdate, "startdate")
    if enddate is not None:
        enddate = _validate_date_format(enddate, "enddate")

    params: Dict[str, str] = {
        "startDate": startdate,
        "start": str(start),
        "limit": str(limit),
    }
    if enddate:
        params["endDate"] = enddate
    if activitytype:
        params["activityType"] = str(activitytype)
    if sortorder:
        params["sortOrder"] = str(sortorder)

    while True:
        params["start"] = str(start)
        page = client._connectapi(ACTIVITIES_URL, params=params)
        if page:
            activities.extend(page)
            start += limit
        else:
            break

    return activities


def get_activity_exercise_sets(
    client: "GarminClient", activity_id: Any
) -> Dict[str, Any]:
    """
    Fetch per-set strength training data for a given activity.

    :param client: GarminClient instance.
    :param activity_id: Garmin activity ID (numeric or string-encoded numeric).
    :return: Exercise sets dictionary with ML-classified exercises, reps, weights, and
        set types.
    :raises ValueError: If ``activity_id`` is not a positive integer.
    """
    aid = int(activity_id)
    if aid <= 0:
        raise ValueError(f"activity_id must be a positive integer, got {activity_id}")
    url = f"{ACTIVITY_URL}/{aid}/exerciseSets"
    return client._connectapi(url)


# ----------------------------------------------------------------------------------------
# NO-DATE METADATA METHODS
# ----------------------------------------------------------------------------------------


def get_personal_record(client: "GarminClient") -> Dict[str, Any]:
    """
    Fetch all-time personal records for the authenticated user.

    :param client: GarminClient instance.
    :return: Personal records dictionary covering steps, running, cycling, swimming, and
        strength.
    """
    url = f"{PERSONAL_RECORD_URL}/{client.display_name}"
    return client._connectapi(url)


def get_race_predictions(
    client: "GarminClient",
    startdate: Optional[str] = None,
    enddate: Optional[str] = None,
    _type: Optional[str] = None,
) -> Dict[str, Any]:
    """
    Fetch race time predictions for the authenticated user.

    Two call modes:

    - All three parameters omitted (the openetl hot path): returns the latest
      predictions for the current date.
    - All three parameters provided: returns predictions for each day or month
      in the range, depending on ``_type``.

    :param client: GarminClient instance.
    :param startdate: Optional range start (``YYYY-MM-DD``).
    :param enddate: Optional range end (``YYYY-MM-DD``).
    :param _type: Optional aggregation: ``daily`` or ``monthly``.
    :return: Race predictions dictionary.
    :raises ValueError: For invalid ``_type``, partial parameter sets, or ranges whose
        from and to dates are more than ``RACE_PREDICTIONS_MAX_RANGE_DAYS`` (365) days
        apart, which Garmin rejects with HTTP 400.
    """
    valid = {"daily", "monthly", None}
    if _type not in valid:
        raise ValueError(f"_type must be one of {valid!r}")

    if _type is None and startdate is None and enddate is None:
        url = f"{RACE_PREDICTOR_URL}/latest/{client.display_name}"
        return client._connectapi(url)

    if _type is not None and startdate is not None and enddate is not None:
        startdate = _validate_date_format(startdate, "startdate")
        enddate = _validate_date_format(enddate, "enddate")
        if (
            datetime.strptime(enddate, _DATE_FORMAT_STR).date()
            - datetime.strptime(startdate, _DATE_FORMAT_STR).date()
        ).days > RACE_PREDICTIONS_MAX_RANGE_DAYS:
            raise ValueError(
                f"Startdate cannot be more than {RACE_PREDICTIONS_MAX_RANGE_DAYS} days "
                f"before enddate"
            )
        url = f"{RACE_PREDICTOR_URL}/{_type}/{client.display_name}"
        params = {"fromCalendarDate": startdate, "toCalendarDate": enddate}
        return client._connectapi(url, params=params)

    raise ValueError("you must either provide all parameters or no parameters")


def get_daily_race_predictions(
    client: "GarminClient", startdate: str, enddate: Optional[str] = None
) -> List[Dict[str, Any]]:
    """
    Fetch one race time prediction per calendar day for a date range.

    The daily endpoint accepts at most ``RACE_PREDICTIONS_MAX_RANGE_DAYS`` (365) days
    between its from and to dates. This wrapper chunks longer ranges into contiguous
    sub-windows, calls :func:`get_race_predictions` with ``_type="daily"`` once per
    chunk, and concatenates the results in date order. Each entry carries
    ``calendarDate`` plus ``time5K``, ``time10K``, ``timeHalfMarathon`` and
    ``timeMarathon`` in seconds. Days without a prediction (before the account had
    one, or in the future) are absent, so a range with no data returns ``[]``.

    :param client: GarminClient instance.
    :param startdate: Range start (``YYYY-MM-DD``, inclusive).
    :param enddate: Range end (``YYYY-MM-DD``, inclusive). Defaults to ``startdate``.
    :return: List of daily prediction dictionaries, possibly empty.
    :raises ValueError: If ``enddate`` is before ``startdate``, or a chunk's response
        is not a list, ``None``, or an empty dict (HTTP 204).
    """
    startdate = _validate_date_format(startdate, "startdate")
    if enddate is None:
        enddate = startdate
    else:
        enddate = _validate_date_format(enddate, "enddate")

    start = datetime.strptime(startdate, _DATE_FORMAT_STR).date()
    end = datetime.strptime(enddate, _DATE_FORMAT_STR).date()
    if end < start:
        raise ValueError(
            f"enddate ({enddate}) must be on or after startdate ({startdate})"
        )

    chunk_step = timedelta(days=RACE_PREDICTIONS_MAX_RANGE_DAYS)
    rows: List[Dict[str, Any]] = []
    chunk_start = start
    while chunk_start <= end:
        chunk_end = min(chunk_start + chunk_step, end)
        result = get_race_predictions(
            client, chunk_start.isoformat(), chunk_end.isoformat(), "daily"
        )
        if isinstance(result, list):
            rows.extend(result)
        elif result is not None and result != {}:
            # ``None`` and ``{}`` (the client's HTTP 204 response) mean no data.
            raise ValueError(
                f"Unexpected daily race predictions response for "
                f"{chunk_start}..{chunk_end}: expected a list, got "
                f"{type(result).__name__}"
            )
        chunk_start = chunk_end + timedelta(days=1)
    return rows


def get_user_profile(client: "GarminClient") -> Dict[str, Any]:
    """
    Fetch the authenticated user's profile settings.

    Note: this hits ``/user-settings``, not the ``/profile`` endpoint used by
    :meth:`GarminClient._load_profile` to populate ``display_name``. The two
    return distinct payloads.

    :param client: GarminClient instance.
    :return: User settings dictionary including ``id``, gender, weight, height,
        birthday, and threshold metrics.
    """
    return client._connectapi(USER_SETTINGS_URL)


def get_gear(client: "GarminClient") -> List[Dict[str, Any]]:
    """
    Fetch all active and retired gear with accumulated usage totals.

    Normalizes ``uuid`` to its undashed form, because Garmin's gear endpoints disagree
    on the format, and ``numActivitiesLinked`` to an integer.

    :param client: GarminClient instance.
    :return: List of gear dictionaries, empty when the account has no gear.
    :raises ValueError: If a page is not a list or a gear item has no ``uuid``.
    """
    gear: Dict[str, Dict[str, Any]] = {}

    for status in ("ACTIVE", "RETIRED"):
        start = 0

        while True:
            page = (
                client._connectapi(
                    GEAR_LIST_URL,
                    params={
                        "start": str(start),
                        "limit": str(GEAR_LIST_PAGE_SIZE),
                        "gearStatuses": status,
                        "sortOrder": "firstUseDate_desc",
                    },
                )
                or []
            )
            if not isinstance(page, list):
                raise ValueError(f"Expected a gear list, got {type(page).__name__}.")

            for item in page:
                if not item.get("uuid"):
                    raise ValueError("Gear item without a uuid in Garmin's response.")

                uuid = item["uuid"].replace("-", "")
                gear[uuid] = {
                    **item,
                    "uuid": uuid,
                    "numActivitiesLinked": item.get("numActivitiesLinked") or 0,
                }

            if len(page) < GEAR_LIST_PAGE_SIZE:
                break

            start += len(page)

    return list(gear.values())


def get_gear_activity_ids(
    client: "GarminClient", gear_id: str, expected_count: int
) -> List[int]:
    """
    Fetch the IDs of every activity linked to one piece of gear.

    The endpoint ignores date filters, so this always covers the full history.

    :param client: GarminClient instance.
    :param gear_id: Undashed gear UUID.
    :param expected_count: Number of linked activities reported by the gear list.
    :return: Activity IDs, newest first. Shorter than ``expected_count`` if Garmin
        returned fewer activities than it reported.
    :raises ValueError: If a page is not a list.
    """
    url = GEAR_ACTIVITIES_URL.format(gear_id=gear_id)
    # The offset is effectively 1-based, so consecutive pages can overlap. A dict drops
    # the repeats while keeping the order.
    activity_ids: Dict[int, None] = {}

    while len(activity_ids) < expected_count:
        page = (
            client._connectapi(
                url,
                params={
                    "start": str(len(activity_ids)),
                    "limit": str(GEAR_ACTIVITIES_PAGE_SIZE),
                },
            )
            or []
        )
        if not isinstance(page, list):
            raise ValueError(
                f"Expected a gear activity list, got {type(page).__name__}."
            )

        count_before = len(activity_ids)
        activity_ids.update(dict.fromkeys(item["activityId"] for item in page))

        if len(activity_ids) == count_before:
            break

    return list(activity_ids)


# ----------------------------------------------------------------------------------------
# BINARY DOWNLOAD METHODS
# ----------------------------------------------------------------------------------------


def download_activity(
    client: "GarminClient",
    activity_id: Any,
    dl_fmt: ActivityDownloadFormat = ActivityDownloadFormat.ORIGINAL,
) -> bytes:
    """
    Download an activity file in the requested binary format.

    The ``ORIGINAL`` format returns a zipped FIT file (the openetl pipeline extracts the
    FIT inside). The other formats return their respective serialized representations.

    :param client: GarminClient instance.
    :param activity_id: Garmin activity ID.
    :param dl_fmt: Download format (defaults to ``ORIGINAL`` for FIT).
    :return: Raw bytes of the downloaded file.
    :raises ValueError: If ``dl_fmt`` is not a supported format.
    """
    aid = str(activity_id)
    urls = {
        ActivityDownloadFormat.ORIGINAL: f"{FIT_DOWNLOAD_URL}/{aid}",
        ActivityDownloadFormat.TCX: f"{TCX_DOWNLOAD_URL}/{aid}",
        ActivityDownloadFormat.GPX: f"{GPX_DOWNLOAD_URL}/{aid}",
        ActivityDownloadFormat.KML: f"{KML_DOWNLOAD_URL}/{aid}",
        ActivityDownloadFormat.CSV: f"{CSV_DOWNLOAD_URL}/{aid}",
    }
    if dl_fmt not in urls:
        raise ValueError(f"unexpected value {dl_fmt} for dl_fmt")
    return client._download(urls[dl_fmt])
