"""
Garmin Connect data processor for ETL pipeline.

This module implements the GarminProcessor class that inherits from the base Processor
class to handle processing of Garmin Connect data files. It provides specialized
processing logic for different Garmin data types including user profiles, activities,
and health metrics.
"""

import json
import re
from collections import OrderedDict
from datetime import datetime, timezone, timedelta, date
from pathlib import Path
from typing import Any, Callable, Dict, Hashable, List, Optional, TypeVar
from xml.etree.ElementTree import ParseError as XMLParseError

import defusedxml.ElementTree as ET
import fitdecode
from sqlalchemy import and_, delete, func, insert, select, text, update
from sqlalchemy.orm import Session

from garmin_health_data.processor_helpers import Processor
from garmin_health_data.processor_helpers import FileSet
import click
from garmin_health_data.processor_helpers import upsert_model_instances
from garmin_health_data.constants import (
    GARMIN_DATA_REGISTRY,
    PR_TYPE_LABELS,
    SEMICIRCLES_TO_DEGREES,
    MenstrualCyclePhase,
    SleepStage,
)
from garmin_health_data.models import (
    Acclimation,
    Activity,
    ActivityEvent,
    ActivityGear,
    ActivityHrv,
    ActivityLapMetric,
    ActivityPath,
    ActivitySplitMetric,
    ActivityTsMetric,
    BodyBattery,
    BodyComposition,
    BreathingDisruption,
    CyclingAggMetrics,
    Floors,
    Gear,
    HeartRate,
    HRV,
    IntensityMinutes,
    MenstrualCycleDay,
    MenstrualCycleSummary,
    MenstrualCycleTag,
    PersonalRecord,
    RacePredictions,
    Respiration,
    RunningAggMetrics,
    RunningTolerance,
    Sleep,
    SleepLevel,
    SleepMovement,
    SleepRestlessMoment,
    SpO2,
    Steps,
    StrengthExercise,
    StrengthSet,
    Stress,
    SupplementalActivityMetric,
    SwimLength,
    SwimmingAggMetrics,
    TrainingLoad,
    TrainingReadiness,
    User,
    UserProfile,
    VO2Max,
)


# TCX XML namespaces. ``tcx`` is the TrainingCenterDatabase v2 schema; ``ax`` is
# the Garmin ActivityExtension v2 schema used for sensor fields like Speed and
# RunCadence.
_TCX_NAMESPACES = {
    "tcx": "http://www.garmin.com/xmlschemas/TrainingCenterDatabase/v2",
    "ax": "http://www.garmin.com/xmlschemas/ActivityExtension/v2",
}

# TCX <Cadence> is unit-ambiguous: rpm for cycling, spm (often doubled) for running.
# The TCX schema carries no per-activity-type unit metadata to disambiguate, so all
# cadence fields below leave units NULL rather than guess. Downstream consumers can
# infer from `activity.sport_type` when needed.

# Per-lap scalar summary fields: (metric_name, xpath, units).
_TCX_LAP_SCALAR_FIELDS = [
    ("total_elapsed_time", "tcx:TotalTimeSeconds", "s"),
    ("total_distance", "tcx:DistanceMeters", "m"),
    ("max_speed", "tcx:MaximumSpeed", "m/s"),
    ("total_calories", "tcx:Calories", "kcal"),
    ("avg_cadence", "tcx:Cadence", None),
]

# Per-lap heart rate fields. TCX wraps these in an extra <Value> child element.
_TCX_LAP_HR_FIELDS = [
    ("avg_heart_rate", "tcx:AverageHeartRateBpm/tcx:Value", "bpm"),
    ("max_heart_rate", "tcx:MaximumHeartRateBpm/tcx:Value", "bpm"),
]

# Per-trackpoint scalar fields: (metric_name, xpath, units).
_TCX_TP_SCALAR_FIELDS = [
    ("altitude", "tcx:AltitudeMeters", "m"),
    ("distance", "tcx:DistanceMeters", "m"),
    ("cadence", "tcx:Cadence", None),
]

# Per-trackpoint Garmin ActivityExtension v2 fields.
_TCX_TP_EXT_FIELDS = [
    ("speed", "tcx:Extensions/ax:TPX/ax:Speed", "m/s"),
    ("run_cadence", "tcx:Extensions/ax:TPX/ax:RunCadence", None),
    ("watts", "tcx:Extensions/ax:TPX/ax:Watts", "watts"),
]

# Multi-sport leg aggregate mappings: {agg_column: activity-detail summaryDTO field}.
# The detail endpoint (used for hidden multi-sport legs) names fields differently from
# the flat activities-list the standalone-activity processors read, so legs are mapped
# directly here. Fields absent from summaryDTO (e.g. the cycling power-curve buckets
# max_avg_power_*, pool-length swim metrics for open-water legs) are simply left unset
# and stay NULL. See #72.
_MULTISPORT_RUNNING_AGG_MAP = {
    "avg_running_cadence": "averageRunCadence",
    "max_running_cadence": "maxRunCadence",
    "avg_vertical_oscillation": "verticalOscillation",
    "avg_ground_contact_time": "groundContactTime",
    "avg_stride_length": "strideLength",
    "avg_vertical_ratio": "verticalRatio",
    "avg_ground_contact_balance": "groundContactBalanceLeft",
    "avg_power": "averagePower",
    "max_power": "maxPower",
    "normalized_power": "normalizedPower",
    "steps": "steps",
    "min_respiration_rate": "minRespirationRate",
    "max_respiration_rate": "maxRespirationRate",
    "avg_respiration_rate": "avgRespirationRate",
    "elevation_gain": "elevationGain",
    "elevation_loss": "elevationLoss",
    "min_elevation": "minElevation",
    "max_elevation": "maxElevation",
    "min_temperature": "minTemperature",
    "max_temperature": "maxTemperature",
}
_MULTISPORT_CYCLING_AGG_MAP = {
    "avg_power": "averagePower",
    "max_power": "maxPower",
    "normalized_power": "normalizedPower",
    "max_20min_power": "maxPowerTwentyMinutes",
    "avg_left_balance": "leftBalance",
    "avg_biking_cadence": "averageBikeCadence",
    "max_biking_cadence": "maxBikeCadence",
    "training_stress_score": "trainingStressScore",
    "intensity_factor": "intensityFactor",
    "min_respiration_rate": "minRespirationRate",
    "max_respiration_rate": "maxRespirationRate",
    "avg_respiration_rate": "avgRespirationRate",
    "elevation_gain": "elevationGain",
    "elevation_loss": "elevationLoss",
    "min_elevation": "minElevation",
    "max_elevation": "maxElevation",
    "min_temperature": "minTemperature",
    "max_temperature": "maxTemperature",
}
_MULTISPORT_SWIMMING_AGG_MAP = {
    "avg_swim_cadence": "averageSwimCadence",
    "avg_swolf": "averageSWOLF",
    "avg_stroke_distance": "averageStrokeDistance",
    "strokes": "totalNumberOfStrokes",
}

# FIT `session`-message scalar fields that are FIT-only (not captured by the Connect
# API path into activity / cycling_agg_metrics / running_agg_metrics /
# swimming_agg_metrics): advanced cycling pedal dynamics, mechanical work, and
# subjective effort (see #91). Written 1:1 into supplemental_activity_metric, with the
# field name reused as the metric name.
_FIT_SESSION_SCALAR_METRICS = [
    "avg_left_torque_effectiveness",
    "avg_right_torque_effectiveness",
    "avg_left_pedal_smoothness",
    "avg_right_pedal_smoothness",
    "avg_left_pco",
    "avg_right_pco",
    "time_standing",
    "stand_count",
    "threshold_power",
    "avg_vam",
    "total_work",
    "workout_feel",
    "workout_rpe",
]

# FIT `session`-message seated/standing pair fields (see #91). Each value is a
# 2-element ``(seated, standing)`` tuple; unpacked into two
# supplemental_activity_metric rows named ``<field>_seated`` / ``<field>_standing``,
# skipping either slot that is None.
_FIT_SESSION_POSITION_PAIR_METRICS = [
    "avg_power_position",
    "max_power_position",
    "avg_cadence_position",
    "max_cadence_position",
]

_RowT = TypeVar("_RowT")


def _coalesce_by_key(
    rows: List[_RowT],
    key: Callable[[_RowT], Hashable],
    label: str,
    key_desc: str,
    activity_id: int,
    file_path: Path,
) -> List[_RowT]:
    """
    Drop rows that share a primary key, keeping the last one seen.

    A bulk INSERT fails on the whole batch when two rows share a primary key. Some
    devices emit such duplicates (repeated record frames, or one lap message that lists
    the same field twice), so they are coalesced before insert. Each kept row stays at
    the position of the first row with its key. A yellow warning names the activity and
    file when any row is dropped.

    :param rows: Rows to insert, in parse order.
    :param key: Function that returns a row's primary key within the activity.
    :param label: Row kind for the warning (e.g. ``"lap"``).
    :param key_desc: Plain description of the key for the warning.
    :param activity_id: Activity primary key, used in the warning only.
    :param file_path: Source file path, used in the warning only.
    :return: Rows with unique keys, last value wins.
    """
    rows_by_key: Dict[Hashable, _RowT] = {}
    for row in rows:
        rows_by_key[key(row)] = row
    deduped_count = len(rows) - len(rows_by_key)
    if deduped_count > 0:
        click.secho(
            f"⚠️  Coalesced {deduped_count} duplicate {label} row(s) for "
            f"activity_id={activity_id} from {file_path.name} ({key_desc}).",
            fg="yellow",
        )
    return list(rows_by_key.values())


class GarminProcessor(Processor):
    """
    Custom processor for Garmin Connect data files.

    Processes various types of Garmin data files including user profiles, activities,
    and health metrics. Handles data extraction, transformation, and loading into the
    appropriate database tables.
    """

    def __init__(self, *args, **kwargs):
        """
        Initialize GarminProcessor with additional instance attributes.
        """
        super().__init__(*args, **kwargs)
        self.user_id = None
        self.must_update_user = False
        # Activity IDs the per-activity processors should skip because the
        # ACTIVITIES_LIST processor already determined they're duplicates of
        # another activity sharing the same (user_id, start_ts). Their parent
        # row was never inserted, so trying to write child rows (FIT / TCX
        # time-series, splits, laps, GPS path, EXERCISE_SETS) would FK-fail
        # and quarantine the whole FileSet. See issue #66.
        self._skipped_activity_ids: set = set()

    def process_file_set(self, file_set: FileSet, session: Session):
        """
        Process all files in the given file set.

        Assumes all files in the file set belong to the same `user_id` and ensures that
        a user record exists before processing any files.

        :param file_set: FileSet containing Garmin data files to process.
        :param session: SQLAlchemy Session object.
        """
        # Extract `user_id` from the first file and set instance attribute.
        # All files in a file set have same `user_id` and `timestamp`.
        first_file = file_set.file_paths[0]
        filename_parts = self._parse_filename(first_file.name)
        self.user_id = filename_parts["user_id"]
        timestamp = filename_parts["timestamp"]

        click.echo(
            f"📁 Processing file set:\n"
            f"  • Number of files: {len(file_set.file_paths)}\n"
            f"  • Timestamp: {timestamp}\n"
            f"  • User ID: {self.user_id}"
        )

        # Ensure user exists in user table.
        self._ensure_user_exists(self.user_id, session)

        # Process JSON files using enum-based routing.
        # USER_PROFILE is processed first to update user demographics if needed.
        # ACTIVITIES_LIST is processed before PERSONAL_RECORDS and ACTIVITY FIT files
        #  to ensure the `activity.activity_id` is available for foreign key reference.
        file_processors = OrderedDict(
            [
                ("USER_PROFILE", self._process_user_profile),
                ("ACTIVITIES_LIST", self._process_activities),
                # After ACTIVITIES_LIST so the parent multi_sport row exists before
                # its legs (which FK-reference it via parent_activity_id) are inserted.
                ("MULTISPORT_CHILDREN", self._process_multisport_children),
                ("EXERCISE_SETS", self._process_exercise_sets),
                ("BODY_COMPOSITION", self._process_body_composition),
                ("RUNNING_TOLERANCE", self._process_running_tolerance),
                ("FLOORS", self._process_floors),
                ("GEAR", self._process_gear),
                ("HEART_RATE", self._process_heart_rate),
                ("INTENSITY_MINUTES", self._process_intensity_minutes),
                ("MENSTRUAL_CYCLE_DAY", self._process_menstrual_cycle_day),
                ("MENSTRUAL_CYCLE_SUMMARY", self._process_menstrual_cycle_summary),
                ("PERSONAL_RECORDS", self._process_personal_records),
                ("RACE_PREDICTIONS", self._process_race_predictions),
                ("RESPIRATION", self._process_respiration),
                ("SLEEP", self._process_sleep),
                ("STEPS", self._process_steps),
                ("STRESS", self._process_stress_body_battery),
                ("TRAINING_STATUS", self._process_training_status),
                ("TRAINING_READINESS", self._process_training_readiness),
                ("ACTIVITY", self._process_activity_file),
            ]
        )

        # Process all files in the order defined by `file_processors`.
        processed_enum_keys = set()

        for data_type_name, processor_func in file_processors.items():
            # Find the corresponding enum key in file_set for this data type.
            enum_key = next(
                (key for key in file_set.files.keys() if key.name == data_type_name),
                None,
            )

            # Process files if they exist for this data type.
            if enum_key:
                processed_enum_keys.add(enum_key)
                file_paths = file_set.files[enum_key]
                # Get emoji for this data type from registry.
                data_type = GARMIN_DATA_REGISTRY.get_by_name(enum_key.name)
                emoji = data_type.emoji
                for file_path in file_paths:
                    click.echo(
                        f"{emoji} Processing {enum_key.name} file: {file_path.name}."
                    )
                    # Call processor function.
                    processor_func(file_path, session)
                    click.echo(
                        f"✅ Successfully processed {enum_key.name} "
                        f"file {file_path.name}."
                    )

        # Check for any unprocessed files in the file set.
        unprocessed_keys = set(file_set.files.keys()) - processed_enum_keys
        for enum_key in unprocessed_keys:
            msg = f"⚠️ Processing Garmin data type {enum_key.name} not supported."
            click.secho(msg)

        click.echo("✅ Completed processing Garmin file set.")

    def _load_json_file(self, file_path: Path) -> dict:
        """
        Safely load and parse a JSON file.

        :param file_path: Path to the JSON file to load.
        :return: Parsed JSON data as a dictionary.
        """
        with open(file_path, "r", encoding="utf-8") as f:
            return json.load(f)

    @staticmethod
    def _parse_garmin_iso(ts_str: str) -> datetime:
        """
        Parse a Garmin ISO 8601 timestamp string into a naive datetime.

        Garmin Connect returns ISO 8601 timestamps with a single-digit fractional second
        (e.g. ``"2026-04-06T05:47:59.0"``). Python 3.10's ``datetime.fromisoformat`` is
        strict and only accepts 0, 3, or 6 fractional digits, raising ``ValueError`` on
        the Garmin format. Python 3.11+ relaxed the parser, but garmin-health-data still
        supports Python 3.10. This helper normalizes any fractional component to 6
        digits and tolerates an optional trailing timezone designator (``Z`` or
        ``±HH:MM``), always returning a naive datetime so callers can either tag it as
        UTC or use it for naive arithmetic (e.g. local-vs-UTC offset calculations).
        ``Z`` is treated as UTC and dropped for Python 3.10 compatibility
        (``fromisoformat`` did not accept ``Z`` until 3.11); numeric offsets, including
        ``+00:00``, are parsed as offsets and converted to UTC before the tzinfo is
        dropped, so the returned wall clock always reflects UTC.

        :param ts_str: ISO 8601-like timestamp string from Garmin Connect.
        :return: Naive datetime parsed from the input string.
        """
        # Separate any trailing timezone designator from the wall-clock portion
        # before touching fractional seconds, so the rsplit below cannot swallow
        # an offset into the fractional component.
        offset = ""
        offset_match = re.search(r"(Z|[+-]\d{2}:\d{2})$", ts_str)
        if offset_match:
            offset = offset_match.group(1)
            ts_str = ts_str[: -len(offset)]
        if "." in ts_str:
            date_part, frac = ts_str.rsplit(".", 1)
            # Pad/truncate fractional seconds to 6 digits so Python 3.10's strict
            # fromisoformat parser can handle Garmin's single-digit format.
            ts_str = f"{date_part}.{frac.ljust(6, '0')[:6]}"
        # ``Z`` is equivalent to ``+00:00`` but isn't recognized by
        # ``fromisoformat`` until Python 3.11, so parse as naive and treat the
        # wall clock as UTC. Other offsets get re-attached so the parser can
        # produce an aware datetime we can convert to UTC below.
        if offset and offset != "Z":
            parsed = datetime.fromisoformat(f"{ts_str}{offset}")
        else:
            parsed = datetime.fromisoformat(ts_str)
        if parsed.tzinfo is not None:
            parsed = parsed.astimezone(timezone.utc).replace(tzinfo=None)
        return parsed

    @classmethod
    def _parse_garmin_gmt(cls, ts_str: str) -> datetime:
        """
        Parse a Garmin GMT timestamp string into a UTC-aware datetime.

        Thin wrapper around :meth:`_parse_garmin_iso` that tags the result as UTC. Use
        this for any Garmin field documented as GMT/UTC (e.g. ``startGMT``, ``endGMT``,
        ``epochTimestamp``). Do **not** use for local-time fields like
        ``timestampLocal``: those need :meth:`_parse_garmin_iso` directly so they can
        participate in naive offset arithmetic against the UTC counterpart.

        :param ts_str: ISO 8601-like GMT timestamp string from Garmin Connect.
        :return: Timezone-aware datetime in UTC.
        """
        return cls._parse_garmin_iso(ts_str).replace(tzinfo=timezone.utc)

    def _parse_filename(self, filename: str) -> Dict[str, str]:
        """
        Parse a Garmin filename to extract `user_id`, `data_type`, and `timestamp`.

        Expected formats:
        - JSON files (based on extract._save_garmin_data()):
            {user_id}_{DATA_TYPE}_{timestamp}.json
        - FIT/TCX files (based on extract.extract_fit_activity()):
            {user_id}_ACTIVITY_{activity_id}_{timestamp}.fit
            {user_id}_ACTIVITY_{activity_id}_{timestamp}.tcx

        :param filename: Name of the file to parse.
        :return: Dictionary with `user_id`, `data_type`, and `timestamp`.
        :raises ValueError: If filename doesn't match expected pattern.
        """
        # ``+`` in the timestamp class lets legacy filenames written by a pre-2.14.1
        # extractor on pendulum 2.x (which stamped a ``+00-00`` UTC offset) still
        # parse, so files quarantined by an affected install can be recovered.
        pattern = r"^(\d+)_([A-Z_]+)(?:_\d+)?_([0-9T:+\-Z\.]+)\.(json|fit|tcx)$"
        match = re.match(pattern, filename)

        if not match:
            raise ValueError(f"Filename does not match expected pattern: {filename}.")

        user_id, data_type, timestamp, file_extension = match.groups()

        return {
            "user_id": user_id,
            "data_type": data_type,
            "timestamp": timestamp,
            "file_extension": file_extension,
        }

    @staticmethod
    def _convert_field_name(field_name: str) -> str:
        """
        Convert camelCase field name to snake_case for database storage.

        :param field_name: Field name in camelCase.
        :return: Field name in snake_case.
        """
        # Insert underscore before capital letters and convert to lowercase.
        snake_case = re.sub(r"(?<!^)(?=[A-Z])", "_", field_name).lower()
        return snake_case

    @staticmethod
    def _parse_date_string(date_string: str) -> date:
        """
        Convert date string in YYYY-MM-DD format to Python date object.

        :param date_string: Date string in YYYY-MM-DD format.
        :return: Python date object.
        """
        return datetime.strptime(date_string, "%Y-%m-%d").date()

    def _ensure_user_exists(self, user_id: str, session: Session) -> None:
        """
        Ensure that a user record exists in the `user` table for the given `user_id`.

        If no user record exists, creates a minimal user record with only `user_id`.
        Sets `self.must_update_user` to True if the user record has null `full_name`.

        :param user_id: User ID to check and create if necessary.
        :param session: SQLAlchemy Session object.
        """
        # Check if user exists in user table.
        existing_user = (
            session.execute(select(User).where(User.user_id == int(user_id)))
            .scalars()
            .first()
        )

        if not existing_user:
            # Create minimal user record with conflict handling.
            session.execute(
                text(
                    "INSERT INTO user (user_id, full_name, birth_date) "
                    "VALUES (:user_id, NULL, NULL) "
                    "ON CONFLICT (user_id) DO NOTHING"
                ),
                {"user_id": int(user_id)},
            )
            session.flush()
            self.must_update_user = True
            click.echo(
                f"No existing user record found. "
                f"Created minimal user record for user {user_id}."
            )
        elif existing_user.full_name is None:
            # User exists but needs profile data update.
            self.must_update_user = True
            click.echo(f"User {user_id} exists but needs profile data update.")

    def _process_user_profile(self, file_path: Path, session: Session) -> None:
        """
        Process a user profile file and update `user` and `user_profile` tables.

        If `self.must_update_user` is True, updates the `user` table with `full_name`
        and `birth_date`. Creates/updates `user_profile` record with fitness metrics.

        :param file_path: Path to the user profile JSON file.
        :param session: SQLAlchemy Session object.
        """
        # Load and parse the JSON data.
        data = self._load_json_file(file_path)
        profile_data = data["userData"]

        # Extract user demographics.
        full_name = data.get("full_name")
        birth_date = (
            datetime.strptime(profile_data["birthDate"], "%Y-%m-%d").date()
            if profile_data.get("birthDate")
            else None
        )

        # Update user table with demographics if needed.
        if self.must_update_user:
            user_record = (
                session.execute(select(User).where(User.user_id == int(self.user_id)))
                .scalars()
                .first()
            )
            if user_record:
                user_record.full_name = full_name
                user_record.birth_date = birth_date
                click.echo(f"Updated user demographics for user {self.user_id}.")

        # Get latest user profile.
        latest_profile = (
            session.execute(
                select(UserProfile).where(
                    and_(
                        UserProfile.user_id == int(self.user_id),
                        UserProfile.latest,
                    )
                )
            )
            .scalars()
            .first()
        )

        # Prepare user profile data (fitness metrics only).
        profile_data_dict = {
            "user_id": int(self.user_id),
            "gender": (
                profile_data.get("gender").lower()
                if profile_data.get("gender")
                else None
            ),
            "weight": profile_data.get("weight"),
            "height": profile_data.get("height"),
            "vo2_max_running": profile_data.get("vo2MaxRunning"),
            "vo2_max_cycling": profile_data.get("vo2MaxCycling"),
            "lactate_threshold_speed": profile_data.get("lactateThresholdSpeed"),
            "lactate_threshold_heart_rate": profile_data.get(
                "lactateThresholdHeartRate"
            ),
            "moderate_intensity_minutes_hr_zone": profile_data.get(
                "moderateIntensityMinutesHrZone"
            ),
            "vigorous_intensity_minutes_hr_zone": profile_data.get(
                "vigorousIntensityMinutesHrZone"
            ),
            "latest": True,
        }

        # Set `latest`=False for the existing latest profile.
        if latest_profile:
            latest_profile.latest = False
            click.echo(
                f"Setting latest=False for previous latest user profile for user ID "
                f"{self.user_id}."
            )
            # Flush session to ensure the latest=False update is committed
            # before inserting the new record with latest=True.
            session.flush()

        # Create and insert the new user profile record.
        new_profile = UserProfile(**profile_data_dict)
        session.add(new_profile)
        session.flush()

    def _process_activities(self, file_path: Path, session: Session):
        """
        Process an activities list file and insert activity data into database tables.

        Processes each activity in the list, extracting data for the main activity
        table, sport-specific tables (running/cycling/swimming), and supplemental
        metrics table.

        :param file_path: Path to the activities list JSON file.
        :param session: SQLAlchemy Session object.
        """
        # Load and parse the JSON data.
        activities_list = self._load_json_file(file_path)

        if not isinstance(activities_list, list):
            raise ValueError(f"Expected activities list to be an array: {file_path}.")

        if not activities_list:
            click.secho(f"⚠️ No activities found in {file_path}.", fg="yellow")
            return
        for activity in activities_list:
            self._process_single_activity(activity, session)

    def _process_single_activity(self, activity_data: Dict[str, Any], session: Session):
        """
        Process a single activity and upsert into appropriate database tables.

        :param activity_data: Activity data from JSON.
        :param session: SQLAlchemy Session object.
        """
        # Determine activity type for sport-specific processing.
        activity_type_key = (
            activity_data.get("activityType", {}).get("typeKey", "").lower()
        )
        click.echo(f"Processing {activity_type_key} activity data.")

        # Process main activity fields to database.
        activity_id = self._process_activity_base(activity_data, session)

        # Skip processing additional metrics if `activity_id` is None
        # (no valid activity data).
        if activity_id is None:
            return

        # Process sport-specific metrics.
        if activity_type_key == "running":
            self._process_running_metrics(activity_data, activity_id, session)
        elif "cycling" in activity_type_key or "biking" in activity_type_key:
            self._process_cycling_metrics(activity_data, activity_id, session)
        elif "swimming" in activity_type_key:
            self._process_swimming_metrics(activity_data, activity_id, session)
        elif activity_type_key in (
            "strength_training",
            "fitness_equipment",
        ):
            self._process_strength_metrics(activity_data, activity_id, session)

        # Process supplemental metrics from remaining fields.
        self._process_supplemental_metrics(activity_data, activity_id, session)

        click.echo(f"Processed {activity_type_key} activity with ID {activity_id}.")

    def _process_activity_base(
        self, activity_data: Dict[str, Any], session: Session
    ) -> Optional[int]:
        """
        Extract activity fields and process to database using upsert with composite
        primary key.

        Uses pop() to remove processed fields from activity_data, enabling automatic
        supplemental metrics extraction without hardcoded exclusion lists.

        Returns ``None`` when the activity is skipped (empty record, or a duplicate
        ``(user_id, start_ts)`` collision with an existing activity in the database).
        The caller treats ``None`` as "skip the rest of the per-activity pipeline" so
        sport-specific aggregates and supplemental metrics are not attached to a non-
        existent parent row.

        :param activity_data: Activity data from JSON (will be modified by pop()).
        :param session: SQLAlchemy Session object.
        :return: Activity ID from the processed record, or ``None`` if skipped.
        """
        # Extract activity ID.
        activity_id = activity_data.pop("activityId")

        # Extract nested structures, all non-nullable, must be present.
        activity_type = activity_data.pop("activityType")
        event_type = activity_data.pop("eventType")

        # Extract timezone-naive timestamp strings.
        start_time_gmt_str = activity_data.pop("startTimeGMT")
        start_time_local_str = activity_data.pop("startTimeLocal")
        end_time_gmt_str = activity_data.pop("endTimeGMT", None)

        # Handle missing endTimeGMT in historical data by calculating from duration.
        if end_time_gmt_str is None:
            duration_seconds = activity_data.get("duration")
            if duration_seconds is not None:
                start_dt = self._parse_garmin_iso(start_time_gmt_str)
                end_dt = start_dt + timedelta(seconds=duration_seconds)
                end_time_gmt_str = end_dt.isoformat()

        # Create timezone-aware datetimes and calculate offset.
        start_ts = self._parse_garmin_gmt(start_time_gmt_str)
        end_ts = self._parse_garmin_gmt(end_time_gmt_str)

        # Activity-level deduplication. The `activity` table has a
        # UNIQUE (user_id, start_ts) constraint expressing the real-world
        # invariant "one user, one activity at any given instant" (a sensible
        # guard against accidental upserts). Garmin Connect, however, does not
        # itself enforce this: users can create multiple activities with the
        # same start_ts (e.g. manually entering the same workout twice, or
        # uploading from two devices that recorded the same session). When that
        # happens the API returns both as distinct activity_ids and a naive
        # upsert keyed on the PK would raise IntegrityError on the secondary
        # UNIQUE constraint, quarantining the entire (user, day) FileSet -
        # losing sleep, HR, stress, and everything else for that day. Detect
        # the conflict and skip the duplicate with a warning so the rest of the
        # day's data still loads. The first-seen activity for that start_ts
        # wins; subsequent duplicates are dropped. The user can resolve the
        # underlying duplication by deleting one entry in Garmin Connect.
        # Only dedup against other non-child (standalone / multi_sport parent)
        # activities. A multi-sport leg may legitimately share a start instant with an
        # independently-recorded standalone activity of the same event, so leg rows
        # (parent_activity_id IS NOT NULL) are excluded here, matching the partial
        # unique index on the activity table (#72).
        existing_dup = session.execute(
            select(Activity.activity_id).where(
                Activity.user_id == int(self.user_id),
                Activity.start_ts == start_ts,
                Activity.activity_id != activity_id,
                Activity.parent_activity_id.is_(None),
            )
        ).scalar_one_or_none()
        if existing_dup is not None:
            click.secho(
                f"⚠️ Skipping duplicate activity {activity_id} for user "
                f"{self.user_id}: another activity (activity_id={existing_dup}) "
                f"already exists with start_ts={start_ts}. This usually means "
                f"the same workout was entered twice (e.g. a manual entry "
                f"created twice by accident). Delete one in Garmin Connect to "
                f"clean it up.",
                fg="yellow",
            )
            # Remember this id so the per-activity-file processors (FIT, TCX,
            # EXERCISE_SETS) downstream in the same FileSet also skip cleanly
            # rather than FK-failing on the missing parent row.
            self._skipped_activity_ids.add(activity_id)
            return None

        # Calculate timezone offset in hours (decimal precision for half-hour zones).
        utc_naive = self._parse_garmin_iso(start_time_gmt_str)
        local_naive = self._parse_garmin_iso(start_time_local_str)
        offset_seconds = (local_naive - utc_naive).total_seconds()
        timezone_offset_hours = offset_seconds / 3600

        # Create activity record - main fields.
        activity_record = {
            "activity_id": activity_id,
            "user_id": int(self.user_id),
            # Computed timestamp fields.
            "start_ts": start_ts,
            "end_ts": end_ts,
            "timezone_offset_hours": timezone_offset_hours,
        }

        # Non-nullable fields requiring custom mapping.
        activity_record.update(
            {
                "activity_type_id": activity_type.pop("typeId"),
                "activity_type_key": activity_type.pop("typeKey"),
                "event_type_id": event_type.pop("typeId"),
                "event_type_key": event_type.pop("typeKey"),
            }
        )

        # Auto-convert other non-nullable activity fields to snake_case.
        activity_fields_non_nullable = [
            "parent",
            "purposeful",
            "favorite",
            "pr",
            # Boolean flags (always present in historical data).
            "hasPolyline",
            "hasImages",
            "hasVideo",
            "hasHeatMap",
            "manualActivity",
            "autoCalcCalories",
        ]
        for field_name in activity_fields_non_nullable:
            snake_case_name = self._convert_field_name(field_name)
            activity_record[snake_case_name] = activity_data.pop(field_name)

        # Nullable fields requiring custom mapping.
        activity_record.update(
            {
                "average_hr": activity_data.pop("averageHR", None),
                "max_hr": activity_data.pop("maxHR", None),
            }
        )

        # Auto-convert other nullable activity fields to snake_case.
        activity_fields_nullable = [
            "duration",
            "distance",
            "calories",
            # Device and technical info (nullable for historical data).
            "activityName",
            "deviceId",
            "timeZoneId",
            "manufacturer",
            # Boolean flags (missing in historical data).
            "hasSplits",
            "elevationCorrected",
            "atpActivity",
            # Duration and timing.
            "elapsedDuration",
            "movingDuration",
            # Distance and speed.
            "lapCount",
            "averageSpeed",
            "maxSpeed",
            # Location.
            "startLatitude",
            "startLongitude",
            "endLatitude",
            "endLongitude",
            "locationName",
            # Training effects.
            "aerobicTrainingEffect",
            "aerobicTrainingEffectMessage",
            "anaerobicTrainingEffect",
            "anaerobicTrainingEffectMessage",
            "trainingEffectLabel",
            "activityTrainingLoad",
            # Body metrics.
            "differenceBodyBattery",
            "moderateIntensityMinutes",
            "vigorousIntensityMinutes",
            # Calories and hydration.
            "bmrCalories",
            "waterEstimated",
            # HR zones.
            "hrTimeInZone_1",
            "hrTimeInZone_2",
            "hrTimeInZone_3",
            "hrTimeInZone_4",
            "hrTimeInZone_5",
        ]
        for field_name in activity_fields_nullable:
            snake_case_name = self._convert_field_name(field_name)
            activity_record[snake_case_name] = activity_data.pop(field_name, None)

        # Process to database.
        if activity_record:
            activity = Activity(**activity_record)

            # Exclude columns that should not be overwritten on re-runs:
            # - ts_data_available: set by FIT file processing, not activity list upserts.
            # - create_ts: audit column, should only reflect initial insert time.
            update_columns = [
                col.name
                for col in Activity.__table__.columns
                if col.name not in ["activity_id", "ts_data_available", "create_ts"]
            ]

            persisted_activity = upsert_model_instances(
                session=session,
                model_instances=[activity],
                conflict_columns=["activity_id"],
                update_columns=update_columns,
                on_conflict_update=True,
            )
            click.echo("Processed main activity metrics.")
            return persisted_activity[0].activity_id
        else:
            click.secho("⚠️ No main activity metrics found.", fg="yellow")
            return None

    def _process_swimming_metrics(
        self, activity_data: Dict[str, Any], activity_id: int, session: Session
    ):
        """
        Process swimming-specific metrics from activity data and insert into database.

        Uses pop() to remove processed fields from activity_data.

        :param activity_data: Activity data from JSON (will be modified by pop()).
        :param activity_id: Activity ID for foreign key reference.
        :param session: SQLAlchemy Session object.
        """
        # Extract fields requiring custom mapping first (all nullable).
        swimming_metrics = {
            "avg_swim_cadence": activity_data.pop(
                "averageSwimCadenceInStrokesPerMinute", None
            ),
            "avg_swolf": activity_data.pop("averageSwolf", None),
        }

        # Auto-convert other swimming-specific fields to snake_case.
        swimming_fields = [
            "poolLength",
            "activeLengths",
            "strokes",
            "avgStrokeDistance",
            "avgStrokes",
        ]
        for field_name in swimming_fields:
            snake_case_name = self._convert_field_name(field_name)
            swimming_metrics[snake_case_name] = activity_data.pop(field_name, None)

        # Insert swimming metrics into database if any metrics were found.
        if swimming_metrics:
            swimming_record = SwimmingAggMetrics(
                activity_id=activity_id, **swimming_metrics
            )
            # Adds the record to the session using .merge() semantics: SELECT to check
            # existence, then INSERT if new or UPDATE if existing (based on primary key
            # or unique constraints). If autoflush is True (default), the session
            # changes are persisted automatically to the database, unlike .add(). This
            # is because the merge() operation performs a query to the primary key and
            # determines its existence before deciding to insert or update.
            # https://docs.sqlalchemy.org/en/20/orm/session_basics.html#flushing
            session.merge(swimming_record)
            click.echo("Processed swimming metrics.")
        else:
            click.secho("⚠️ No swimming metrics found.", fg="yellow")

    def _process_cycling_metrics(
        self, activity_data: Dict[str, Any], activity_id: int, session: Session
    ):
        """
        Process cycling-specific metrics from activity data and insert into database.

        Uses pop() to remove processed fields from activity_data.

        :param activity_data: Activity data from JSON (will be modified by pop()).
        :param activity_id: Activity ID for foreign key reference.
        :param session: SQLAlchemy Session object.
        """
        # Extract fields requiring custom mapping first (all nullable).
        cycling_metrics = {
            "vo2_max_value": activity_data.pop("vO2MaxValue", None),
            "normalized_power": activity_data.pop("normPower", None),
            "avg_biking_cadence": activity_data.pop(
                "averageBikingCadenceInRevPerMinute", None
            ),
            "max_biking_cadence": activity_data.pop(
                "maxBikingCadenceInRevPerMinute", None
            ),
            "max_20min_power": activity_data.pop("max20MinPower", None),
        }

        # Auto-convert other cycling-specific fields to snake_case.
        cycling_fields = [
            "trainingStressScore",
            "intensityFactor",
            "avgPower",
            "maxPower",
            "avgLeftBalance",
            # Power curve fields.
            "maxAvgPower_1",
            "maxAvgPower_2",
            "maxAvgPower_5",
            "maxAvgPower_10",
            "maxAvgPower_20",
            "maxAvgPower_30",
            "maxAvgPower_60",
            "maxAvgPower_120",
            "maxAvgPower_300",
            "maxAvgPower_600",
            "maxAvgPower_1200",
            "maxAvgPower_1800",
            "maxAvgPower_3600",
            "maxAvgPower_7200",
            "maxAvgPower_18000",
            # Power zones.
            "powerTimeInZone_1",
            "powerTimeInZone_2",
            "powerTimeInZone_3",
            "powerTimeInZone_4",
            "powerTimeInZone_5",
            "powerTimeInZone_6",
            "powerTimeInZone_7",
            # Environmental conditions.
            "minTemperature",
            "maxTemperature",
            # Elevation metrics.
            "elevationGain",
            "elevationLoss",
            "minElevation",
            "maxElevation",
            # Respiration metrics.
            "minRespirationRate",
            "maxRespirationRate",
            "avgRespirationRate",
        ]
        for field_name in cycling_fields:
            snake_case_name = self._convert_field_name(field_name)
            cycling_metrics[snake_case_name] = activity_data.pop(field_name, None)

        # Insert cycling metrics into database if any metrics were found.
        if cycling_metrics:
            cycling_record = CyclingAggMetrics(
                activity_id=activity_id, **cycling_metrics
            )
            session.merge(cycling_record)
            click.echo("Processed cycling metrics.")
        else:
            click.secho("⚠️ No cycling metrics found.", fg="yellow")

    def _process_running_metrics(
        self, activity_data: Dict[str, Any], activity_id: int, session: Session
    ):
        """
        Process running-specific metrics from activity data and insert into database.

        Uses pop() to remove processed fields from activity_data.

        :param activity_data: Activity data from JSON (will be modified by pop()).
        :param activity_id: Activity ID for foreign key reference.
        :param session: SQLAlchemy Session object.
        """
        # Extract fields requiring custom mapping first (all nullable).
        running_metrics = {
            "vo2_max_value": activity_data.pop("vO2MaxValue", None),
            "normalized_power": activity_data.pop("normPower", None),
            "avg_running_cadence": activity_data.pop(
                "averageRunningCadenceInStepsPerMinute", None
            ),
            "max_running_cadence": activity_data.pop(
                "maxRunningCadenceInStepsPerMinute", None
            ),
        }

        # Auto-convert other running-specific fields to snake_case.
        running_fields = [
            "steps",
            "maxDoubleCadence",
            # Running dynamics.
            "avgVerticalOscillation",
            "avgGroundContactTime",
            "avgStrideLength",
            "avgVerticalRatio",
            "avgGroundContactBalance",
            # Power metrics.
            "avgPower",
            "maxPower",
            # Power zones.
            "powerTimeInZone_1",
            "powerTimeInZone_2",
            "powerTimeInZone_3",
            "powerTimeInZone_4",
            "powerTimeInZone_5",
            # Environmental conditions.
            "minTemperature",
            "maxTemperature",
            # Elevation metrics.
            "elevationGain",
            "elevationLoss",
            "minElevation",
            "maxElevation",
            # Physiological metrics.
            "minRespirationRate",
            "maxRespirationRate",
            "avgRespirationRate",
        ]
        for field_name in running_fields:
            snake_case_name = self._convert_field_name(field_name)
            running_metrics[snake_case_name] = activity_data.pop(field_name, None)

        # Insert running metrics into database if any metrics were found.
        if running_metrics:
            running_record = RunningAggMetrics(
                activity_id=activity_id, **running_metrics
            )
            session.merge(running_record)
            click.echo("Processed running metrics.")
        else:
            click.secho("⚠️ No running metrics found.", fg="yellow")

    def _process_strength_metrics(
        self,
        activity_data: Dict[str, Any],
        activity_id: int,
        session: Session,
    ):
        """
        Process strength training per-exercise aggregates.

        Pops summarizedExerciseSets and related scalars from activity_data to prevent
        supplemental leakage. Uses delete+insert for reprocessing since exercise names
        can change.

        :param activity_data: Activity data from JSON (modified by pop()).
        :param activity_id: Activity ID for foreign key reference.
        :param session: SQLAlchemy Session object.
        """
        # Pop strength-specific fields to prevent supplemental
        # leakage.
        summarized_sets = activity_data.pop("summarizedExerciseSets", None)
        activity_data.pop("totalSets", None)
        activity_data.pop("activeSets", None)
        activity_data.pop("totalReps", None)

        # Always delete existing rows for reprocessing (cleans
        # stale data even when the activity no longer has exercise
        # sets).
        session.execute(
            delete(StrengthExercise).where(StrengthExercise.activity_id == activity_id)
        )

        if not summarized_sets:
            click.echo("No summarized exercise sets found for strength activity.")
            return

        # Map each exercise entry to a StrengthExercise record.
        exercise_records = []
        for exercise in summarized_sets:
            category = exercise.get("category")
            name = exercise.get("subCategory")

            # Skip entries missing PK fields (avoids NOT NULL
            # violation and PK collision from multiple unknowns).
            if not category or not name:
                click.secho(
                    f"⚠️ Skipping exercise with missing "
                    f"category/name for activity "
                    f"{activity_id}.",
                    fg="yellow",
                )
                continue

            record = StrengthExercise(
                activity_id=activity_id,
                exercise_category=category,
                exercise_name=name,
                sets=exercise.get("sets"),
                reps=exercise.get("reps"),
                volume=exercise.get("volume"),
                duration_ms=exercise.get("duration"),
                max_weight=exercise.get("maxWeight"),
            )
            exercise_records.append(record)

        if exercise_records:
            session.add_all(exercise_records)
            click.echo(
                f"Processed {len(exercise_records)} strength exercise aggregates."
            )

    def _process_exercise_sets(self, file_path: Path, session: Session):
        """
        Process per-set granular exercise data from exercise sets API.

        Uses delete+insert for reprocessing since sets can be added or removed.

        :param file_path: Path to the EXERCISE_SETS JSON file.
        :param session: SQLAlchemy Session object.
        """
        with open(file_path, "r", encoding="utf-8") as f:
            data = json.load(f)

        activity_id = data.get("activityId")
        exercise_sets = data.get("exerciseSets")

        if not activity_id:
            click.secho(
                f"⚠️ No activityId in {file_path.name}.",
                fg="yellow",
            )
            return

        # Skip if the parent activity was deduped (issue #66): the activity
        # row was never inserted, so inserting StrengthSet rows referencing it
        # would FK-fail and quarantine the FileSet.
        if int(activity_id) in self._skipped_activity_ids:
            click.secho(
                f"⚠️ Skipping EXERCISE_SETS for activity {activity_id} in "
                f"{file_path.name}: parent activity was deduped (duplicate "
                f"(user_id, start_ts)).",
                fg="yellow",
            )
            return

        # Always delete existing rows for reprocessing (cleans
        # stale data even when the activity no longer has exercise
        # sets).
        session.execute(
            delete(StrengthSet).where(StrengthSet.activity_id == activity_id)
        )

        if not exercise_sets:
            click.echo(
                f"No exercise sets for activity {activity_id} in {file_path.name}."
            )
            return

        # Map each set to a StrengthSet record.
        set_records = []
        for exercise_set in exercise_sets:
            # Skip sets with no messageIndex (required for PK).
            if exercise_set.get("messageIndex") is None:
                click.secho(
                    f"⚠️ Skipping exercise set with no "
                    f"messageIndex for activity "
                    f"{activity_id}.",
                    fg="yellow",
                )
                continue

            # Parse start time to timezone-aware datetime.
            start_time_str = exercise_set.get("startTime")
            start_time = None
            if start_time_str:
                start_time = self._parse_garmin_gmt(start_time_str)

            # Pick highest-probability exercise from exercises
            # array.
            exercises = exercise_set.get("exercises", [])
            exercise_category = None
            exercise_name = None
            exercise_probability = None
            if exercises:
                best = max(
                    exercises,
                    key=lambda e: e.get("probability", 0),
                )
                exercise_category = best.get("category")
                exercise_name = best.get("name")
                exercise_probability = best.get("probability")

            record = StrengthSet(
                activity_id=activity_id,
                set_idx=exercise_set.get("messageIndex"),
                set_type=(exercise_set.get("setType") or "UNKNOWN"),
                start_time=start_time,
                duration=exercise_set.get("duration"),
                wkt_step_index=exercise_set.get("wktStepIndex"),
                repetition_count=exercise_set.get("repetitionCount"),
                weight=exercise_set.get("weight"),
                exercise_category=exercise_category,
                exercise_name=exercise_name,
                exercise_probability=exercise_probability,
            )
            set_records.append(record)

        if set_records:
            session.add_all(set_records)
            click.echo(
                f"Processed {len(set_records)} exercise sets "
                f"for activity {activity_id}."
            )

    def _process_supplemental_metrics(
        self, activity_data: Dict[str, Any], activity_id: int, session: Session
    ):
        """
        Process supplemental metrics from remaining fields and insert into database.

        This method processes fields that remain in activity_data after all other
        extraction methods have used pop() to remove their processed fields. This
        eliminates the need for hardcoded exclusion lists and ensures no fields are
        accidentally duplicated.

        :param activity_data: Activity data from JSON (remaining fields after pop()
            operations).
        :param activity_id: Activity ID for foreign key reference.
        :param session: SQLAlchemy Session object.
        """
        supplemental_metrics = {}
        for field_name, value in activity_data.items():
            # Skip dictionaries and lists (complex nested structures).
            if isinstance(value, (dict, list)):
                continue

            # Skip ownerProfileImageUrl fields (user-specific image URLs).
            if "ownerProfileImageUrl" in field_name:
                continue

            # Convert field name to snake_case and store numeric values as floats.
            # Include int, float, and bool (True=1.0, False=0.0) types only.
            if value is not None and isinstance(value, (int, float, bool)):
                snake_case_name = self._convert_field_name(field_name)
                supplemental_metrics[snake_case_name] = float(value)

        # Insert supplemental metrics into database if any metrics were found.
        if supplemental_metrics:
            supplemental_records = [
                SupplementalActivityMetric(
                    activity_id=activity_id,
                    metric=metric_name,
                    value=value,  # Already converted to float in extraction method.
                )
                for metric_name, value in supplemental_metrics.items()
            ]

            # Upsert supplemental metrics records in bulk.
            upsert_model_instances(
                session=session,
                model_instances=supplemental_records,
                conflict_columns=["activity_id", "metric"],
                on_conflict_update=True,
            )
            click.echo("Processed supplemental activity metrics.")
        else:
            click.secho("⚠️ No supplemental activity metrics found.", fg="yellow")

    def _process_sleep(self, file_path: Path, session: Session):
        """
        Process a SLEEP file and extract sleep session data.

        Extracts main sleep record and all timeseries data (movement, restless moments,
        SpO2, HRV, breathing disruption) according to prompt.md specifications.

        :param file_path: Path to the SLEEP JSON file.
        :param session: SQLAlchemy Session object.
        """
        # Load and parse the JSON data.
        sleep_data = self._load_json_file(file_path)

        # Process main sleep record to database.
        sleep_id = self._process_sleep_base(sleep_data, session)

        # Skip timeseries processing if `sleep_id` is None
        # (no valid sleep data).
        if sleep_id is None:
            return

        # Extract and upsert timeseries data.
        self._process_sleep_level(sleep_data, sleep_id, session)
        self._process_sleep_movement(sleep_data, sleep_id, session)
        self._process_sleep_restless_moments(sleep_data, sleep_id, session)
        self._process_sleep_spo2_data(sleep_data, sleep_id, session)
        self._process_sleep_hrv_data(sleep_data, sleep_id, session)
        self._process_sleep_breathing_disruption(sleep_data, sleep_id, session)

    def _process_sleep_base(
        self, sleep_data: Dict[str, Any], session: Session
    ) -> Optional[int]:
        """
        Extract sleep fields and process to database using upsert with composite primary
        key.

        Uses pop() to remove processed fields from sleep_data, enabling time-series
        extraction without hardcoded exclusion lists.

        :param sleep_data: Sleep data from JSON (will be modified by pop()).
        :param session: SQLAlchemy Session object.
        :return: Sleep ID from the processed record, if the record was created.
        """
        # Extract dailySleepDTO section.
        daily_sleep_dto = sleep_data.pop("dailySleepDTO", {})
        # Skip processing if dailySleepDTO is empty.
        if not daily_sleep_dto:
            return None

        # Extract and convert timestamps: non-nullable fields, no defaults.
        sleep_start_gmt_ms = daily_sleep_dto.pop("sleepStartTimestampGMT")
        sleep_end_gmt_ms = daily_sleep_dto.pop("sleepEndTimestampGMT")
        sleep_start_local_ms = daily_sleep_dto.pop("sleepStartTimestampLocal")

        # Only skip if critical GMT timestamps are missing.
        if sleep_start_gmt_ms is None or sleep_end_gmt_ms is None:
            return None

        # Remove sleepEndTimestampLocal if present (not used, prevents auto-conversion).
        daily_sleep_dto.pop("sleepEndTimestampLocal", None)

        # Convert epoch milliseconds to datetime objects.
        start_ts = datetime.fromtimestamp(sleep_start_gmt_ms / 1000, tz=timezone.utc)
        end_ts = datetime.fromtimestamp(sleep_end_gmt_ms / 1000, tz=timezone.utc)
        sleep_start_local = datetime.fromtimestamp(
            sleep_start_local_ms / 1000, tz=timezone.utc
        )

        # Calculate timezone offset in hours (decimal precision for half-hour zones).
        offset_seconds = (sleep_start_local - start_ts).total_seconds()
        timezone_offset_hours = offset_seconds / 3600

        # Start building sleep record.
        sleep_record = {
            # Foreign key field.
            "user_id": int(self.user_id),
            # Non-nullable timestamps.
            "start_ts": start_ts,
            "end_ts": end_ts,
            "timezone_offset_hours": timezone_offset_hours,
        }

        # Remove the id field from JSON (not used: sleep_id is auto-generated).
        daily_sleep_dto.pop("id", None)

        # Nullable fields requiring custom mapping.
        sleep_record.update(
            {
                "sleep_quality_type_pk": daily_sleep_dto.pop(
                    "sleepQualityTypePK", None
                ),
                "sleep_result_type_pk": daily_sleep_dto.pop("sleepResultTypePK", None),
                "average_spo2": daily_sleep_dto.pop("averageSpO2Value", None),
                "lowest_spo2": daily_sleep_dto.pop("lowestSpO2Value", None),
                "highest_spo2": daily_sleep_dto.pop("highestSpO2Value", None),
                "average_spo2_hr_sleep": daily_sleep_dto.pop(
                    "averageSpO2HRSleep", None
                ),
                "average_respiration": daily_sleep_dto.pop(
                    "averageRespirationValue", None
                ),
                "lowest_respiration": daily_sleep_dto.pop(
                    "lowestRespirationValue", None
                ),
                "highest_respiration": daily_sleep_dto.pop(
                    "highestRespirationValue", None
                ),
            }
        )

        # Auto-convert other nullable sleep fields to snake_case.
        sleep_fields_nullable = [
            # Basic sleep data.
            "calendarDate",
            "sleepVersion",
            "ageGroup",
            "respirationVersion",
            # Sleep durations.
            "sleepTimeSeconds",
            "napTimeSeconds",
            "unmeasurableSleepSeconds",
            "deepSleepSeconds",
            "lightSleepSeconds",
            "remSleepSeconds",
            "awakeSleepSeconds",
            "awakeCount",
            # Sleep detection.
            "sleepWindowConfirmed",
            "sleepWindowConfirmationType",
            "retro",
            "sleepFromDevice",
            "deviceRemCapable",
            # Stress and breathing disruption.
            "avgSleepStress",
            "breathingDisruptionSeverity",
            # Sleep insights.
            "sleepScoreFeedback",
            "sleepScoreInsight",
            "sleepScorePersonalizedInsight",
        ]
        for field_name in sleep_fields_nullable:
            snake_case_name = self._convert_field_name(field_name)
            sleep_record[snake_case_name] = daily_sleep_dto.pop(field_name, None)

        # Extract sleep scores fields (only specified ones).
        sleep_scores = daily_sleep_dto.pop("sleepScores", {})

        # Extract nested score objects.
        total_duration = sleep_scores.pop("totalDuration", {})
        stress = sleep_scores.pop("stress", {})
        awake_count = sleep_scores.pop("awakeCount", {})
        restlessness = sleep_scores.pop("restlessness", {})
        overall = sleep_scores.pop("overall", {})
        light_percentage = sleep_scores.pop("lightPercentage", {})
        deep_percentage = sleep_scores.pop("deepPercentage", {})
        rem_percentage = sleep_scores.pop("remPercentage", {})

        sleep_record.update(
            {
                "total_duration_key": total_duration.pop("qualifierKey", None),
                "stress_key": stress.pop("qualifierKey", None),
                "awake_count_key": awake_count.pop("qualifierKey", None),
                "restlessness_key": restlessness.pop("qualifierKey", None),
                "score_overall_key": overall.pop("qualifierKey", None),
                "score_overall_value": overall.pop("value", None),
                "light_pct_key": light_percentage.pop("qualifierKey", None),
                "light_pct_value": light_percentage.pop("value", None),
                "deep_pct_key": deep_percentage.pop("qualifierKey", None),
                "deep_pct_value": deep_percentage.pop("value", None),
                "rem_pct_key": rem_percentage.pop("qualifierKey", None),
                "rem_pct_value": rem_percentage.pop("value", None),
            }
        )

        # Extract sleep need fields.
        sleep_need = daily_sleep_dto.pop("sleepNeed", {})
        sleep_record.update(
            {
                "sleep_need_baseline": sleep_need.pop("baseline", None),
                "sleep_need_actual": sleep_need.pop("actual", None),
                "sleep_need_feedback": sleep_need.pop("feedback", None),
                "sleep_need_training_feedback": sleep_need.pop(
                    "trainingFeedback", None
                ),
                "sleep_need_history_adj": sleep_need.pop(
                    "sleepHistoryAdjustment", None
                ),
                "sleep_need_hrv_adj": sleep_need.pop("hrvAdjustment", None),
                "sleep_need_nap_adj": sleep_need.pop("napAdjustment", None),
            }
        )

        # Extract next sleep need fields.
        next_sleep_need = daily_sleep_dto.pop("nextSleepNeed", {})
        sleep_record.update(
            {
                "next_sleep_need_baseline": next_sleep_need.pop("baseline", None),
                "next_sleep_need_actual": next_sleep_need.pop("actual", None),
                "next_sleep_need_feedback": next_sleep_need.pop("feedback", None),
                "next_sleep_need_training_feedback": next_sleep_need.pop(
                    "trainingFeedback", None
                ),
                "next_sleep_need_history_adj": next_sleep_need.pop(
                    "sleepHistoryAdjustment", None
                ),
                "next_sleep_need_hrv_adj": next_sleep_need.pop("hrvAdjustment", None),
                "next_sleep_need_nap_adj": next_sleep_need.pop("napAdjustment", None),
            }
        )

        # Extract wellnessSpO2SleepSummaryDTO fields.
        wellness_spo2 = sleep_data.pop("wellnessSpO2SleepSummaryDTO", {})
        sleep_record.update(
            {
                "number_of_events_below_threshold": wellness_spo2.pop(
                    "numberOfEventsBelowThreshold", None
                ),
                "duration_of_events_below_threshold": wellness_spo2.pop(
                    "durationOfEventsBelowThreshold", None
                ),
            }
        )

        # Auto-convert remaining root-level fields (all nullable).
        root_level_fields_nullable = [
            "restlessMomentsCount",
            "avgOvernightHrv",
            "hrvStatus",
            "bodyBatteryChange",
            "restingHeartRate",
            "skinTempDataExists",
            "remSleepData",
        ]
        for field_name in root_level_fields_nullable:
            snake_case_name = self._convert_field_name(field_name)
            sleep_record[snake_case_name] = sleep_data.pop(field_name, None)

        # Process to database.
        if sleep_record:
            sleep = Sleep(**sleep_record)
            persisted = upsert_model_instances(
                session=session,
                model_instances=[sleep],
                conflict_columns=["user_id", "start_ts"],
                on_conflict_update=True,
                returning_columns=["sleep_id"],
            )
            click.echo("Processed main sleep data.")
            return persisted[0].sleep_id
        else:
            click.secho("⚠️ No main sleep data found.", fg="yellow")
            return None

    def _process_sleep_level(self, sleep_data: dict, sleep_id: int, session: Session):
        """
        Process sleep stage classification intervals from sleepLevels array.

        Each interval is a contiguous segment with a single discrete sleep stage (Deep,
        Light, REM, Awake). Uses INSERT ... ON CONFLICT DO NOTHING on (sleep_id,
        start_ts), matching the idempotency pattern of the sibling sleep time-series
        tables.

        :param sleep_data: Complete JSON sleep data (modified by pop()).
        :param sleep_id: Sleep session ID.
        :param session: SQLAlchemy Session object.
        """
        sleep_levels = sleep_data.pop("sleepLevels", [])
        if not sleep_levels:
            click.secho("⚠️ No sleep level data found.", fg="yellow")
            return

        level_records = []
        for level in sleep_levels:
            start_gmt_str = level.pop("startGMT", None)
            end_gmt_str = level.pop("endGMT", None)
            activity_level = level.pop("activityLevel", None)
            if start_gmt_str is None or end_gmt_str is None or activity_level is None:
                continue
            try:
                stage = SleepStage(int(activity_level))
            except ValueError:
                click.secho(
                    f"⚠️ Unknown sleep stage code {activity_level} for sleep_id="
                    f"{sleep_id}; skipping interval.",
                    fg="yellow",
                )
                continue
            level_records.append(
                SleepLevel(
                    sleep_id=sleep_id,
                    start_ts=self._parse_garmin_gmt(start_gmt_str),
                    end_ts=self._parse_garmin_gmt(end_gmt_str),
                    stage=stage.value,
                    stage_label=stage.name,
                )
            )

        if level_records:
            upsert_model_instances(
                session=session,
                model_instances=level_records,
                conflict_columns=["sleep_id", "start_ts"],
                on_conflict_update=False,
            )
            click.echo(f"Processed {len(level_records)} sleep level records.")
        else:
            click.secho("⚠️ No valid sleep level records to insert.", fg="yellow")

    def _process_sleep_movement(
        self, sleep_data: dict, sleep_id: int, session: Session
    ):
        """
        Process sleep movement data from sleepMovement array.

        Uses pop() to remove processed fields from sleep_data dictionary.

        :param sleep_data: Complete JSON sleep data.
        :param sleep_id: Sleep session ID.
        :param session: SQLAlchemy Session object.
        """
        sleep_movement = sleep_data.pop("sleepMovement", [])
        if not sleep_movement:
            return

        movement_records = []
        for movement in sleep_movement:
            timestamp_str = movement.pop("startGMT")
            if timestamp_str:
                timestamp = self._parse_garmin_gmt(timestamp_str)
                movement_records.append(
                    SleepMovement(
                        sleep_id=sleep_id,
                        timestamp=timestamp,
                        activity_level=movement.pop("activityLevel", None),
                    )
                )

        if movement_records:
            upsert_model_instances(
                session=session,
                model_instances=movement_records,
                conflict_columns=["sleep_id", "timestamp"],
                on_conflict_update=False,
            )
            click.echo(f"Processed {len(movement_records)} sleep movement records.")
        else:
            click.secho("⚠️ No sleep movement data found.", fg="yellow")

    def _process_sleep_restless_moments(
        self, sleep_data: dict, sleep_id: int, session: Session
    ):
        """
        Process sleep restless moments from sleepRestlessMoments array.

        Uses pop() to remove processed fields from sleep_data dictionary.

        :param sleep_data: Complete JSON sleep data.
        :param sleep_id: Sleep session ID.
        :param session: SQLAlchemy Session object.
        """
        restless_moments = sleep_data.pop("sleepRestlessMoments", [])
        if not restless_moments:
            return
        restless_records = []
        for moment in restless_moments:
            start_gmt_ms = moment.pop("startGMT")
            if start_gmt_ms:
                timestamp = datetime.fromtimestamp(start_gmt_ms / 1000, tz=timezone.utc)
                restless_records.append(
                    SleepRestlessMoment(
                        sleep_id=sleep_id,
                        timestamp=timestamp,
                        value=moment.pop("value", None),
                    )
                )

        if restless_records:
            upsert_model_instances(
                session=session,
                model_instances=restless_records,
                conflict_columns=["sleep_id", "timestamp"],
                on_conflict_update=False,
            )
            click.echo(
                f"Processed {len(restless_records)} sleep restless moment records."
            )
        else:
            click.secho("⚠️ No sleep restless moment data found.", fg="yellow")

    def _process_sleep_spo2_data(
        self, sleep_data: dict, sleep_id: int, session: Session
    ):
        """
        Process SpO2 data from wellnessEpochSPO2DataDTOList array.

        Uses pop() to remove processed fields from sleep_data dictionary.

        :param sleep_data: Complete JSON sleep data.
        :param sleep_id: Sleep session ID.
        :param session: SQLAlchemy Session object.
        """
        spo2_data = sleep_data.pop("wellnessEpochSPO2DataDTOList", [])
        if not spo2_data:
            click.secho("⚠️ No SpO2 data found.", fg="yellow")
            return

        spo2_records = []
        for spo2_reading in spo2_data:
            timestamp_str = spo2_reading.pop("epochTimestamp")
            if timestamp_str:
                timestamp = self._parse_garmin_gmt(timestamp_str)
                spo2_records.append(
                    SpO2(
                        sleep_id=sleep_id,
                        timestamp=timestamp,
                        value=spo2_reading.pop("spo2Reading", None),
                    )
                )

        if spo2_records:
            upsert_model_instances(
                session=session,
                model_instances=spo2_records,
                conflict_columns=["sleep_id", "timestamp"],
                on_conflict_update=False,
            )
            click.echo(f"Processed {len(spo2_records)} SpO2 records.")
        else:
            click.secho("⚠️ No SpO2 data found.", fg="yellow")

    def _process_sleep_hrv_data(
        self, sleep_data: dict, sleep_id: int, session: Session
    ):
        """
        Process HRV data from hrvData array.

        Uses pop() to remove processed fields from sleep_data dictionary.

        :param sleep_data: Complete JSON sleep data.
        :param sleep_id: Sleep session ID.
        :param session: SQLAlchemy Session object.
        """
        hrv_data = sleep_data.pop("hrvData", [])
        if not hrv_data:
            click.secho("⚠️ No HRV data found.", fg="yellow")
            return

        hrv_records = []
        for hrv_reading in hrv_data:
            start_gmt_ms = hrv_reading.pop("startGMT")
            if start_gmt_ms:
                timestamp = datetime.fromtimestamp(start_gmt_ms / 1000, tz=timezone.utc)
                hrv_records.append(
                    HRV(
                        sleep_id=sleep_id,
                        timestamp=timestamp,
                        value=hrv_reading.pop("value", None),
                    )
                )

        if hrv_records:
            upsert_model_instances(
                session=session,
                model_instances=hrv_records,
                conflict_columns=["sleep_id", "timestamp"],
                on_conflict_update=False,
            )
            click.echo(f"Processed {len(hrv_records)} HRV records.")
        else:
            click.secho("⚠️ No HRV data found.", fg="yellow")

    def _process_sleep_breathing_disruption(
        self, sleep_data: dict, sleep_id: int, session: Session
    ):
        """
        Process breathing disruption data from breathingDisruptionData array.

        Uses pop() to remove processed fields from sleep_data dictionary.

        :param sleep_data: Complete JSON sleep data.
        :param sleep_id: Sleep session ID.
        :param session: SQLAlchemy Session object.
        """
        breathing_data = sleep_data.pop("breathingDisruptionData", [])
        if not breathing_data:
            click.secho("⚠️ No breathing disruption data found.", fg="yellow")
            return

        breathing_records = []
        for breathing_event in breathing_data:
            start_gmt_ms = breathing_event.pop("startGMT")
            if start_gmt_ms:
                timestamp = datetime.fromtimestamp(start_gmt_ms / 1000, tz=timezone.utc)
                breathing_records.append(
                    BreathingDisruption(
                        sleep_id=sleep_id,
                        timestamp=timestamp,
                        value=breathing_event.pop("value", None),
                    )
                )

        if breathing_records:
            upsert_model_instances(
                session=session,
                model_instances=breathing_records,
                conflict_columns=["sleep_id", "timestamp"],
                on_conflict_update=False,
            )
            click.echo(
                f"Processed {len(breathing_records)} breathing disruption records."
            )
        else:
            click.secho("⚠️ No breathing disruption data found.", fg="yellow")

    def _process_training_status(self, file_path: Path, session: Session):
        """
        Process a TRAINING_STATUS file.

        Extracts VO2 max data, acclimation metrics, and training load information.

        :param file_path: Path to the TRAINING_STATUS JSON file.
        :param session: SQLAlchemy Session object.
        """
        # Load and parse the JSON data.
        training_status_data = self._load_json_file(file_path)
        # Extract and process each data type.
        self._process_vo2_max_and_acclimation(training_status_data, session)
        self._process_training_load(training_status_data, session)

    def _process_vo2_max_and_acclimation(
        self, training_status_data: dict, session: Session
    ):
        """
        Extract and process VO2 max and acclimation data from mostRecentVO2Max section.
        Handles separate dates for generic and cycling VO2 max values, and processes
        heat/altitude acclimation data from the same section.

        :param training_status_data: Complete JSON training status data.
        :param session: SQLAlchemy Session object.
        """
        vo2_max_section = training_status_data.pop("mostRecentVO2Max", {})
        if not vo2_max_section:
            click.secho("⚠️ No VO2 max data found.", fg="yellow")
            return

        generic_record = None

        # Process generic VO2 max data if available.
        generic_data = vo2_max_section.pop("generic", {})
        if generic_data and generic_data.get("calendarDate"):
            generic_date = self._parse_date_string(generic_data.pop("calendarDate"))
            vo2_max_generic = generic_data.pop("vo2MaxPreciseValue", None)

            # Create VO2Max record with generic data.
            generic_record = VO2Max(
                user_id=int(self.user_id),
                date=generic_date,
                vo2_max_generic=vo2_max_generic,
            )

            # UPSERT generic record with only generic columns.
            upsert_model_instances(
                session=session,
                model_instances=[generic_record],
                conflict_columns=["user_id", "date"],
                update_columns=["vo2_max_generic"],
                on_conflict_update=True,
            )
            click.echo("Processed generic VO2 max data.")
        else:
            click.secho("⚠️ No generic VO2 max data found.", fg="yellow")

        # Process cycling VO2 max data if available.
        cycling_data = vo2_max_section.pop("cycling", {})
        if cycling_data and cycling_data.get("calendarDate"):
            cycling_date = self._parse_date_string(cycling_data.pop("calendarDate"))
            vo2_max_cycling = cycling_data.pop("vo2MaxPreciseValue", None)

            target_record = None

            # Check if we can reuse the generic record.
            if generic_record and generic_record.date == cycling_date:
                # Same date: add cycling field to existing generic record.
                target_record = generic_record
            else:
                # Different date: create new record for cycling data.
                target_record = VO2Max(
                    user_id=int(self.user_id),
                    date=cycling_date,
                )

            # Set cycling field on target record.
            target_record.vo2_max_cycling = vo2_max_cycling

            # UPSERT cycling record with only cycling columns.
            upsert_model_instances(
                session=session,
                model_instances=[target_record],
                conflict_columns=["user_id", "date"],
                update_columns=["vo2_max_cycling"],
                on_conflict_update=True,
            )
            click.echo("Processed cycling VO2 max data.")
        else:
            click.secho("⚠️ No cycling VO2 max data found.", fg="yellow")

        # Process acclimation data from the same section.
        acclimation_data = vo2_max_section.pop("heatAltitudeAcclimation", {})
        if acclimation_data and acclimation_data.get("calendarDate"):
            # Extract fields requiring custom mapping first.
            record_data = {
                "user_id": int(self.user_id),
                "date": self._parse_date_string(acclimation_data.pop("calendarDate")),
            }

            # Auto-convert all acclimation fields to snake_case.
            acclimation_fields = [
                "heatAcclimationPercentage",
                "altitudeAcclimation",
                "currentAltitude",
                "acclimationPercentage",
                "altitudeTrend",
                "heatTrend",
            ]
            for field_name in acclimation_fields:
                snake_case_name = self._convert_field_name(field_name)
                record_data[snake_case_name] = acclimation_data.pop(field_name, None)

            acclimation_record = Acclimation(**record_data)
            upsert_model_instances(
                session=session,
                model_instances=[acclimation_record],
                conflict_columns=["user_id", "date"],
                on_conflict_update=True,
            )
            click.echo("Processed acclimation data.")
        else:
            click.secho("⚠️ No acclimation data found.", fg="yellow")

    def _process_training_load(self, training_status_data: dict, session: Session):
        """
        Extract and process training load data from mostRecentTrainingLoadBalance and
        mostRecentTrainingStatus sections.

        :param training_status_data: Complete JSON training status data.
        :param session: SQLAlchemy Session object.
        """
        balance_record = None

        # Extract training load balance data.
        training_load_balance = training_status_data.pop(
            "mostRecentTrainingLoadBalance", {}
        )
        training_status = training_status_data.pop("mostRecentTrainingStatus", {})

        # Skip processing if both sections are empty.
        if not training_load_balance and not training_status:
            click.secho("⚠️ No training load data found.", fg="yellow")
            return

        # Process balance data if available.
        if training_load_balance:
            device_map = training_load_balance.pop(
                "metricsTrainingLoadBalanceDTOMap", {}
            )
            if device_map:
                # Get data from the first device.
                first_device_id = next(iter(device_map.keys()))
                balance_device_data = device_map[first_device_id]
                balance_date = balance_device_data.pop("calendarDate", None)
                if balance_date:
                    # Create TrainingLoad record with balance data.
                    balance_record = TrainingLoad(
                        user_id=int(self.user_id),
                        date=self._parse_date_string(balance_date),
                    )

                    # Auto-convert balance fields to snake_case and set on model.
                    balance_fields = [
                        "trainingBalanceFeedbackPhrase",
                        "monthlyLoadAerobicLow",
                        "monthlyLoadAerobicHigh",
                        "monthlyLoadAnaerobic",
                        "monthlyLoadAerobicLowTargetMin",
                        "monthlyLoadAerobicLowTargetMax",
                        "monthlyLoadAerobicHighTargetMin",
                        "monthlyLoadAerobicHighTargetMax",
                        "monthlyLoadAnaerobicTargetMin",
                        "monthlyLoadAnaerobicTargetMax",
                    ]
                    balance_update_columns = []
                    for field_name in balance_fields:
                        snake_case_name = self._convert_field_name(field_name)
                        field_value = balance_device_data.pop(field_name, None)
                        setattr(balance_record, snake_case_name, field_value)
                        balance_update_columns.append(snake_case_name)

                    # UPSERT balance record with only balance columns.
                    upsert_model_instances(
                        session=session,
                        model_instances=[balance_record],
                        conflict_columns=["user_id", "date"],
                        update_columns=balance_update_columns,
                        on_conflict_update=True,
                    )
                    click.echo("Processed training load balance data.")
                else:
                    click.secho("⚠️ No training load balance data found.", fg="yellow")

        # Process status data if available.
        if training_status:
            device_map = training_status.pop("latestTrainingStatusData", {})
            if device_map:
                # Get data from the first device.
                first_device_id = next(iter(device_map.keys()))
                status_device_data = device_map[first_device_id]
                status_date = status_device_data.pop("calendarDate", None)
                if status_date:
                    target_record = None

                    # Check if we can reuse the balance record.
                    if (
                        balance_record
                        and balance_record.date == self._parse_date_string(status_date)
                    ):
                        # Same date: add status fields to existing balance record.
                        target_record = balance_record
                    else:
                        # Different date: create new record for status data.
                        target_record = TrainingLoad(
                            user_id=int(self.user_id),
                            date=self._parse_date_string(status_date),
                        )

                    # Extract ACWR data.
                    acwr_data = status_device_data.pop("acuteTrainingLoadDTO", {})
                    if acwr_data is None:
                        acwr_data = {}

                    # Auto-convert ACWR fields to snake_case and set on model.
                    acwr_fields = [
                        "acwrPercent",
                        "acwrStatus",
                        "acwrStatusFeedback",
                        "dailyTrainingLoadAcute",
                        "maxTrainingLoadChronic",
                        "minTrainingLoadChronic",
                        "dailyTrainingLoadChronic",
                        "dailyAcuteChronicWorkloadRatio",
                    ]
                    status_update_columns = []
                    for field_name in acwr_fields:
                        snake_case_name = self._convert_field_name(field_name)
                        field_value = acwr_data.pop(field_name, None)
                        setattr(target_record, snake_case_name, field_value)
                        status_update_columns.append(snake_case_name)

                    # Auto-convert other status fields to snake_case and set on model.
                    status_fields = ["trainingStatus", "trainingStatusFeedbackPhrase"]
                    for field_name in status_fields:
                        snake_case_name = self._convert_field_name(field_name)
                        field_value = status_device_data.pop(field_name, None)
                        setattr(target_record, snake_case_name, field_value)
                        status_update_columns.append(snake_case_name)

                    # UPSERT status record with only status columns.
                    upsert_model_instances(
                        session=session,
                        model_instances=[target_record],
                        conflict_columns=["user_id", "date"],
                        update_columns=status_update_columns,
                        on_conflict_update=True,
                    )
                    click.echo("Processed acute/chronic training load data.")
                else:
                    click.secho(
                        "⚠️ No acute/chronic training load data found.", fg="yellow"
                    )

    def _process_training_readiness(self, file_path: Path, session: Session):
        """
        Process a TRAINING_READINESS file containing daily readiness scores and factors.

        Extracts training readiness records and loads them into the `training_readiness`
        table with upsert functionality based on `user_id` and `timestamp`.

        :param file_path: Path to the TRAINING_READINESS JSON file.
        :param session: SQLAlchemy Session object.
        """
        # Load and parse the JSON data.
        training_readiness_list = self._load_json_file(file_path)

        readiness_records = []
        for readiness_data in training_readiness_list:
            # Skip processing excluded fields per plan requirements.
            # Extract and exclude: userProfilePK, calendarDate, timestampLocal,
            # deviceId.
            readiness_data.pop("userProfilePK", None)
            readiness_data.pop("calendarDate", None)
            timestamp_local_str = readiness_data.pop("timestampLocal", None)
            readiness_data.pop("deviceId", None)

            # Extract timestamp and calculate timezone offset.
            timestamp_str = readiness_data.pop("timestamp", None)
            if not timestamp_str:
                continue

            # Parse the UTC timestamp as naive first so we can do naive arithmetic
            # against the local string for the offset calculation, then tag UTC
            # when assembling the record.
            timestamp_utc_naive = self._parse_garmin_iso(timestamp_str)
            timezone_offset_hours = 0.0

            if timestamp_local_str:
                timestamp_local = self._parse_garmin_iso(timestamp_local_str)
                offset_seconds = (timestamp_local - timestamp_utc_naive).total_seconds()
                timezone_offset_hours = offset_seconds / 3600

            # Start building the training readiness record.
            readiness_record = {
                "user_id": int(self.user_id),
                "timestamp": timestamp_utc_naive.replace(tzinfo=timezone.utc),
                "timezone_offset_hours": timezone_offset_hours,
            }

            # Process remaining fields with snake_case conversion.
            for field_name, field_value in readiness_data.items():
                snake_case_name = self._convert_field_name(field_name)
                readiness_record[snake_case_name] = field_value

            readiness_records.append(TrainingReadiness(**readiness_record))

        if readiness_records:
            upsert_model_instances(
                session=session,
                model_instances=readiness_records,
                conflict_columns=["user_id", "timestamp"],
                on_conflict_update=True,
            )
            click.echo(
                f"Processed {len(readiness_records)} training readiness records."
            )
        else:
            click.secho("⚠️ No training readiness data found.", fg="yellow")

    def _process_stress_body_battery(self, file_path: Path, session: Session):
        """
        Process a STRESS file containing stress and body battery data.

        Extracts stress level and body battery level measurements from timeseries arrays
        and inserts them into the stress and body_battery tables with insert-only logic.

        :param file_path: Path to the STRESS JSON file.
        :param session: SQLAlchemy Session object.
        """
        # Load and parse the JSON data.
        stress_data = self._load_json_file(file_path)

        # Process stress values from stressValuesArray.
        stress_records = []
        stress_values_array = stress_data.pop("stressValuesArray", [])
        for stress_value in stress_values_array:
            if len(stress_value) >= 2:
                timestamp_ms, stress_level = stress_value[0], stress_value[1]
                # Skip negative values as they indicate unmeasurable periods.
                if stress_level >= 0:
                    timestamp = datetime.fromtimestamp(
                        timestamp_ms / 1000, tz=timezone.utc
                    )
                    stress_records.append(
                        Stress(
                            user_id=int(self.user_id),
                            timestamp=timestamp,
                            value=stress_level,
                        )
                    )

        # Bulk insert stress records with insert-only logic.
        if stress_records:
            upsert_model_instances(
                session=session,
                model_instances=stress_records,
                conflict_columns=["user_id", "timestamp"],
                on_conflict_update=False,
            )
            click.echo("Processed stress data.")
        else:
            click.secho("⚠️ No stress data found.", fg="yellow")

        # Process body battery values from bodyBatteryValuesArray.
        body_battery_records = []
        body_battery_values_array = stress_data.pop("bodyBatteryValuesArray", [])
        for battery_value in body_battery_values_array:
            if len(battery_value) >= 3:
                timestamp_ms, _, body_battery_level = (
                    battery_value[0],
                    battery_value[1],
                    battery_value[2],
                )
                timestamp = datetime.fromtimestamp(timestamp_ms / 1000, tz=timezone.utc)
                body_battery_records.append(
                    BodyBattery(
                        user_id=int(self.user_id),
                        timestamp=timestamp,
                        value=body_battery_level,
                    )
                )

        # Bulk insert body battery records with insert-only logic.
        if body_battery_records:
            upsert_model_instances(
                session=session,
                model_instances=body_battery_records,
                conflict_columns=["user_id", "timestamp"],
                on_conflict_update=False,
            )
            click.echo(f"Processed {len(body_battery_records)} body battery records.")
        else:
            click.secho("⚠️ No body battery data found.", fg="yellow")

    def _process_heart_rate(self, file_path: Path, session: Session):
        """
        Process a HEART_RATE file containing heart rate measurements.

        Extracts heart rate values from timeseries arrays and inserts them into the
        heart_rate table with insert-only logic to prevent data corruption from
        duplicate processing.

        :param file_path: Path to the HEART_RATE JSON file.
        :param session: SQLAlchemy Session object.
        """
        # Load and parse the JSON data.
        heart_rate_data = self._load_json_file(file_path)

        # Extract heart rate timeseries data.
        heart_rate_values = heart_rate_data.pop("heartRateValues", [])
        # Process heart rate measurements.
        heart_rate_records = []
        for timestamp_ms, heart_rate_value in (
            heart_rate_values if heart_rate_values else []
        ):
            if timestamp_ms and heart_rate_value is not None:
                timestamp = datetime.fromtimestamp(timestamp_ms / 1000, tz=timezone.utc)
                heart_rate_records.append(
                    HeartRate(
                        user_id=int(self.user_id),
                        timestamp=timestamp,
                        value=heart_rate_value,
                    )
                )

        # Bulk insert heart rate records.
        if heart_rate_records:
            upsert_model_instances(
                session=session,
                model_instances=heart_rate_records,
                conflict_columns=["user_id", "timestamp"],
                on_conflict_update=False,
            )
            click.echo(f"Processed {len(heart_rate_records)} heart rate records.")
        else:
            click.secho("⚠️ No heart rate data found.", fg="yellow")

    def _process_steps(self, file_path: Path, session: Session):
        """
        Process a STEPS file containing step count measurements.

        Extracts step counts from 15-minute intervals and upserts them into the
        `steps` table. A stored interval is replaced only by a larger total: an
        interval read before it ended or before the watch fully synced is refreshed,
        and zeros never overwrite stored steps.

        :param file_path: Path to the STEPS JSON file.
        :param session: SQLAlchemy Session object.
        """
        # Load and parse the JSON data.
        steps_data = self._load_json_file(file_path)

        # Process steps measurements.
        steps_records = []
        for record in steps_data if steps_data else []:
            end_gmt = record.pop("endGMT", None)
            steps = record.pop("steps", None)
            activity_level = record.pop("primaryActivityLevel", None)
            activity_level_constant = record.pop("activityLevelConstant", None)

            if end_gmt and steps is not None:
                timestamp = self._parse_garmin_gmt(end_gmt)
                steps_records.append(
                    Steps(
                        user_id=int(self.user_id),
                        timestamp=timestamp,
                        value=steps,
                        activity_level=activity_level,
                        activity_level_constant=activity_level_constant,
                    )
                )

        # Bulk insert steps records.
        if steps_records:
            upsert_model_instances(
                session=session,
                model_instances=steps_records,
                conflict_columns=["user_id", "timestamp"],
                on_conflict_update=True,
                only_if_greater=["value"],
            )
            click.echo(f"Processed {len(steps_records)} steps records.")
        else:
            click.secho("⚠️ No steps data found.", fg="yellow")

    def _process_respiration(self, file_path: Path, session: Session):
        """
        Process a RESPIRATION file containing respiration rate measurements.

        Extracts respiration rates from timeseries arrays and inserts them into the
        `respiration` table with insert-only logic to prevent data corruption from
        duplicate processing.

        :param file_path: Path to the RESPIRATION JSON file.
        :param session: SQLAlchemy Session object.
        """
        # Load and parse the JSON data.
        respiration_data = self._load_json_file(file_path)

        # Extract respiration timeseries data.
        respiration_values = respiration_data.pop("respirationValuesArray", [])

        # Process respiration measurements.
        respiration_records = []
        for respiration_value in respiration_values if respiration_values else []:
            if len(respiration_value) >= 2:
                timestamp_ms, respiration_rate = (
                    respiration_value[0],
                    respiration_value[1],
                )
                # Skip negative values as they indicate unmeasurable periods.
                if respiration_rate >= 0:
                    timestamp = datetime.fromtimestamp(
                        timestamp_ms / 1000, tz=timezone.utc
                    )
                    respiration_records.append(
                        Respiration(
                            user_id=int(self.user_id),
                            timestamp=timestamp,
                            value=respiration_rate,
                        )
                    )

        # Bulk insert respiration records.
        if respiration_records:
            upsert_model_instances(
                session=session,
                model_instances=respiration_records,
                conflict_columns=["user_id", "timestamp"],
                on_conflict_update=False,
            )
            click.echo(f"Processed {len(respiration_records)} respiration records.")
        else:
            click.secho("⚠️ No respiration data found.", fg="yellow")

    def _process_intensity_minutes(self, file_path: Path, session: Session):
        """
        Process an INTENSITY_MINUTES file containing intensity minute measurements.

        Extracts intensity minutes from timeseries arrays and upserts them into the
        `intensity_minutes` table, replacing a stored interval only with a larger total.
        Also extracts aggregate intensity data for the `training_load` table.

        :param file_path: Path to the INTENSITY_MINUTES JSON file.
        :param session: SQLAlchemy Session object.
        """
        # Load and parse the JSON data.
        intensity_data = self._load_json_file(file_path)

        # Extract intensity minutes timeseries data.
        intensity_values = intensity_data.pop("imValuesArray", [])

        # Process intensity minute measurements.
        intensity_records = []
        for intensity_value in intensity_values if intensity_values else []:
            if len(intensity_value) >= 2:
                timestamp_ms, intensity_minutes = (
                    intensity_value[0],
                    intensity_value[1],
                )
                # Skip negative values as they indicate unmeasurable periods.
                if intensity_minutes >= 0:
                    timestamp = datetime.fromtimestamp(
                        timestamp_ms / 1000, tz=timezone.utc
                    )
                    intensity_records.append(
                        IntensityMinutes(
                            user_id=int(self.user_id),
                            timestamp=timestamp,
                            value=intensity_minutes,
                        )
                    )

        # Bulk insert intensity minutes records.
        if intensity_records:
            upsert_model_instances(
                session=session,
                model_instances=intensity_records,
                conflict_columns=["user_id", "timestamp"],
                on_conflict_update=True,
                only_if_greater=["value"],
            )
            click.echo(f"Processed {len(intensity_records)} intensity minutes records.")
        else:
            click.secho("⚠️ No intensity minutes data found.", fg="yellow")

        # Process aggregate intensity data for the `training_load` table.
        training_load_records = []
        calendar_date = intensity_data.pop("calendarDate", None)
        if calendar_date:
            calendar_date = self._parse_date_string(calendar_date)
            moderate_minutes = intensity_data.pop("moderateMinutes", None)
            vigorous_minutes = intensity_data.pop("vigorousMinutes", None)
            start_day_minutes = intensity_data.pop("startDayMinutes", None)
            end_day_minutes = intensity_data.pop("endDayMinutes", None)

            # Calculate total intensity minutes.
            total_intensity_minutes = None
            if start_day_minutes is not None and end_day_minutes is not None:
                total_intensity_minutes = end_day_minutes - start_day_minutes

            # Collect training_load record if we have data.
            if (
                moderate_minutes is not None
                or vigorous_minutes is not None
                or total_intensity_minutes is not None
            ):
                training_load = TrainingLoad(
                    user_id=int(self.user_id),
                    date=calendar_date,
                    moderate_minutes=moderate_minutes,
                    vigorous_minutes=vigorous_minutes,
                    total_intensity_minutes=total_intensity_minutes,
                )
                training_load_records.append(training_load)
        if training_load_records:
            upsert_model_instances(
                session=session,
                model_instances=training_load_records,
                conflict_columns=["user_id", "date"],
                update_columns=[
                    "moderate_minutes",
                    "vigorous_minutes",
                    "total_intensity_minutes",
                ],
                on_conflict_update=True,
            )
            click.echo(
                f"Updated training load with intensity minutes for "
                f"date {calendar_date}."
            )
        else:
            click.secho("⚠️ No aggregated intensity minutes data found.", fg="yellow")

    def _process_body_composition(self, file_path: Path, session: Session):
        """
        Process a BODY_COMPOSITION file containing scale weigh-ins.

        Extracts each entry from ``dateWeightList`` and inserts it into the
        ``body_composition`` table keyed by ``(user_id, timestamp)`` with insert-only
        semantics. Days with no weigh-in (empty list) are a no-op.

        :param file_path: Path to the BODY_COMPOSITION JSON file.
        :param session: SQLAlchemy Session object.
        """
        payload = self._load_json_file(file_path)

        entries = payload.get("dateWeightList") or []
        records = []
        for entry in entries:
            ts_ms = entry.get("timestampGMT") or entry.get("date")
            if ts_ms is None:
                click.secho(
                    f"⚠️ Skipping body composition entry with no timestamp: "
                    f"{entry}.",
                    fg="yellow",
                )
                continue
            records.append(
                BodyComposition(
                    user_id=int(self.user_id),
                    timestamp=datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc),
                    weight=entry.get("weight"),
                    bmi=entry.get("bmi"),
                    body_fat=entry.get("bodyFat"),
                    body_water=entry.get("bodyWater"),
                    bone_mass=entry.get("boneMass"),
                    muscle_mass=entry.get("muscleMass"),
                    physique_rating=entry.get("physiqueRating"),
                    visceral_fat=entry.get("visceralFat"),
                    metabolic_age=entry.get("metabolicAge"),
                    source_type=entry.get("sourceType"),
                    sample_pk=entry.get("samplePk"),
                )
            )

        if records:
            upsert_model_instances(
                session=session,
                model_instances=records,
                conflict_columns=["user_id", "timestamp"],
                on_conflict_update=False,
            )
            click.echo(f"Processed {len(records)} body composition records.")
        else:
            click.secho("⚠️ No body composition data found.", fg="yellow")

    def _process_running_tolerance(self, file_path: Path, session: Session):
        """
        Process a RUNNING_TOLERANCE file containing one day's running-tolerance rows.

        The per-day file holds a list of daily running-tolerance objects (usually one).
        Each is upserted into the ``running_tolerance`` table keyed by ``(user_id,
        date)``. Rows without a ``calendarDate`` are skipped with a warning.

        :param file_path: Path to the RUNNING_TOLERANCE JSON file.
        :param session: SQLAlchemy Session object.
        """
        payload = self._load_json_file(file_path)
        rows = payload if isinstance(payload, list) else []

        records = []
        for row in rows:
            if not isinstance(row, dict):
                continue
            calendar_date = row.get("calendarDate")
            if not calendar_date:
                click.secho(
                    f"⚠️ Skipping running tolerance row with no calendarDate: "
                    f"{row}.",
                    fg="yellow",
                )
                continue
            start_of_week = row.get("startOfWeek")
            end_of_week = row.get("endOfWeek")
            # Guard the date parses so a malformed date in one row (or a replayed
            # corrupted file) skips that row rather than aborting the whole FileSet.
            try:
                record = RunningTolerance(
                    user_id=int(self.user_id),
                    date=self._parse_date_string(calendar_date),
                    total_impact_load=row.get("totalImpactLoad"),
                    total_distance=row.get("totalDistance"),
                    tolerance=row.get("tolerance"),
                    start_of_week=(
                        self._parse_date_string(start_of_week)
                        if start_of_week
                        else None
                    ),
                    end_of_week=(
                        self._parse_date_string(end_of_week) if end_of_week else None
                    ),
                    week_index=row.get("weekIndex"),
                )
            except (ValueError, TypeError) as e:
                click.secho(
                    f"⚠️ Skipping running tolerance row with unparseable date "
                    f"({e}): {row}.",
                    fg="yellow",
                )
                continue
            records.append(record)

        if records:
            upsert_model_instances(
                session=session,
                model_instances=records,
                conflict_columns=["user_id", "date"],
                on_conflict_update=True,
            )
            click.echo(f"Processed {len(records)} running tolerance record(s).")
        else:
            click.secho("⚠️ No running tolerance data found.", fg="yellow")

    def _process_multisport_children(self, file_path: Path, session: Session):
        """
        Process a MULTISPORT_CHILDREN file: the leg activities of a multi-sport parent.

        The file wraps a list of leg activity details under ``children`` with the
        ``parentActivityId``. Each leg is written as its own ``activity`` row linked to
        the parent via ``parent_activity_id``, and its sport-specific aggregates are
        populated directly from the leg's ``summaryDTO``. The parent row itself is
        created by ACTIVITIES_LIST processing, which runs first.

        :param file_path: Path to the MULTISPORT_CHILDREN JSON file.
        :param session: SQLAlchemy Session object.
        """
        payload = self._load_json_file(file_path)
        # Guard against an empty/corrupted file that isn't the expected wrapper dict.
        if not isinstance(payload, dict):
            click.secho(
                f"⚠️ Skipping malformed MULTISPORT_CHILDREN file {file_path.name}: "
                f"expected a JSON object, got {type(payload).__name__}.",
                fg="yellow",
            )
            return
        parent_id = payload.get("parentActivityId")
        children = payload.get("children")
        if not isinstance(children, list):
            click.secho(
                f"⚠️ Skipping MULTISPORT_CHILDREN file {file_path.name}: "
                f"'children' is not a list.",
                fg="yellow",
            )
            return

        # Legs FK-reference the parent activity row via parent_activity_id. If the
        # parent is absent — it was skipped by the duplicate (user_id, start_ts) guard,
        # or its ACTIVITIES_LIST file is missing — inserting legs would raise an
        # IntegrityError and quarantine the whole FileSet. Skip the legs instead.
        parent_exists = (
            parent_id is not None
            and session.execute(
                select(Activity.activity_id).where(Activity.activity_id == parent_id)
            ).scalar_one_or_none()
            is not None
        )
        if not parent_exists:
            click.secho(
                f"⚠️ Skipping multi-sport legs in {file_path.name}: parent activity "
                f"{parent_id} is not present (skipped duplicate or missing).",
                fg="yellow",
            )
            return

        processed = 0
        for child in children:
            if isinstance(child, dict) and self._process_multisport_child(
                child, parent_id, session
            ):
                processed += 1
        click.echo(f"Processed {processed} multi-sport leg(s) for parent {parent_id}.")

    def _process_multisport_child(
        self, child: dict, parent_id: Optional[int], session: Session
    ) -> bool:
        """
        Write one multi-sport leg as an ``activity`` row plus its sport-specific agg.

        Reads the leg's ``activity-service`` detail shape (``activityTypeDTO`` /
        ``eventTypeDTO`` / ``summaryDTO``) directly rather than the flat activities-list
        shape, since hidden legs are only available from the detail endpoint. Links the
        row to its parent via ``parent_activity_id``. Legs with a missing id, sport
        type, event type, or start time are skipped with a warning.

        :param child: A single leg's activity detail dict.
        :param parent_id: The parent multi_sport activity_id (stored on the leg row).
        :param session: SQLAlchemy Session object.
        :return: True when the leg was written, False when skipped.
        """
        summary = child.get("summaryDTO") or {}
        type_dto = child.get("activityTypeDTO") or {}
        event_dto = child.get("eventTypeDTO") or {}
        activity_id = child.get("activityId")

        type_key = type_dto.get("typeKey")
        type_id = type_dto.get("typeId")
        event_id = event_dto.get("typeId")
        event_key = event_dto.get("typeKey")
        start_gmt = summary.get("startTimeGMT")
        start_local = summary.get("startTimeLocal")
        if not all(
            (
                activity_id is not None,
                type_key,
                type_id is not None,
                event_id is not None,
                event_key,
                start_gmt,
                start_local,
            )
        ):
            click.secho(
                f"⚠️ Skipping multi-sport leg {activity_id!r} under parent "
                f"{parent_id}: missing required id/type/event/start fields.",
                fg="yellow",
            )
            return False

        # Store start/end as UTC-aware datetimes (like _process_single_activity), so
        # multi-sport legs match the timezone-aware start_ts of standalone activities.
        start_ts = self._parse_garmin_gmt(start_gmt)
        duration = summary.get("duration")
        end_gmt = summary.get("endTimeGMT")
        if end_gmt:
            end_ts = self._parse_garmin_gmt(end_gmt)
        elif duration is not None:
            end_ts = start_ts + timedelta(seconds=duration)
        else:
            end_ts = start_ts
        # The timezone offset is the naive GMT-vs-local difference; parse both naive so
        # the subtraction does not mix aware and naive datetimes.
        utc_naive = self._parse_garmin_iso(start_gmt)
        local_naive = self._parse_garmin_iso(start_local)
        timezone_offset_hours = (local_naive - utc_naive).total_seconds() / 3600

        activity_row = Activity(
            activity_id=activity_id,
            user_id=int(self.user_id),
            parent_activity_id=parent_id,
            activity_type_id=type_id,
            activity_type_key=type_key,
            event_type_id=event_id,
            event_type_key=event_key,
            start_ts=start_ts,
            end_ts=end_ts,
            timezone_offset_hours=timezone_offset_hours,
            activity_name=child.get("activityName"),
            duration=duration,
            elapsed_duration=summary.get("elapsedDuration"),
            moving_duration=summary.get("movingDuration"),
            distance=summary.get("distance"),
            average_speed=summary.get("averageSpeed"),
            max_speed=summary.get("maxSpeed"),
            calories=summary.get("calories"),
            average_hr=summary.get("averageHR"),
            max_hr=summary.get("maxHR"),
        )
        # Scope the on-conflict update to the columns a leg actually manages, so a
        # re-extract does not overwrite any other activity columns with NULL/defaults.
        upsert_model_instances(
            session=session,
            model_instances=[activity_row],
            conflict_columns=["activity_id"],
            on_conflict_update=True,
            update_columns=[
                "parent_activity_id",
                "user_id",
                "activity_type_id",
                "activity_type_key",
                "event_type_id",
                "event_type_key",
                "start_ts",
                "end_ts",
                "timezone_offset_hours",
                "activity_name",
                "duration",
                "elapsed_duration",
                "moving_duration",
                "distance",
                "average_speed",
                "max_speed",
                "calories",
                "average_hr",
                "max_hr",
            ],
        )

        self._write_multisport_leg_agg(activity_id, type_key, summary, session)
        return True

    def _write_multisport_leg_agg(
        self, activity_id: int, type_key: str, summary: dict, session: Session
    ):
        """
        Populate the sport-specific aggregate table for a multi-sport leg.

        Dispatches on the leg's real sport type and maps the leg's ``summaryDTO`` fields
        into the matching aggregate model. Legs without a sport-specific table (e.g.
        ``transition_v2``) are a no-op.

        :param activity_id: The leg's activity_id.
        :param type_key: The leg's ``activityType.typeKey``.
        :param summary: The leg's ``summaryDTO`` dict.
        :param session: SQLAlchemy Session object.
        """
        tk = (type_key or "").lower()
        if tk == "running":
            model, mapping = RunningAggMetrics, _MULTISPORT_RUNNING_AGG_MAP
        elif "cycling" in tk or "biking" in tk:
            model, mapping = CyclingAggMetrics, _MULTISPORT_CYCLING_AGG_MAP
        elif "swimming" in tk:
            model, mapping = SwimmingAggMetrics, _MULTISPORT_SWIMMING_AGG_MAP
        else:
            # Transitions and any other leg type have no sport-specific table.
            return

        # Only set fields present in the summary; scope the on-conflict update to those
        # same columns so a missing field on a later run never clears a stored value.
        values = {
            col: summary.get(field)
            for col, field in mapping.items()
            if summary.get(field) is not None
        }
        if not values:
            return
        record = model(activity_id=activity_id, **values)
        upsert_model_instances(
            session=session,
            model_instances=[record],
            conflict_columns=["activity_id"],
            on_conflict_update=True,
            update_columns=list(values.keys()),
        )

    def _process_floors(self, file_path: Path, session: Session):
        """
        Process a FLOORS file containing floors ascended and descended measurements.

        Extracts floors data from timeseries arrays and upserts them into the `floors`
        table, replacing a stored interval only with a larger total.

        :param file_path: Path to the FLOORS JSON file.
        :param session: SQLAlchemy Session object.
        """
        # Load and parse the JSON data.
        floors_data = self._load_json_file(file_path)

        # Extract floors timeseries data.
        floor_values = floors_data.pop("floorValuesArray", [])

        # Process floors measurements.
        floors_records = []
        for floor_value in floor_values if floor_values else []:
            if len(floor_value) >= 4:
                end_time_str, ascended, descended = (
                    floor_value[1],
                    floor_value[2],
                    floor_value[3],
                )
                # Use endTimeGMT as timestamp.
                timestamp = self._parse_garmin_gmt(end_time_str)
                floors_records.append(
                    Floors(
                        user_id=int(self.user_id),
                        timestamp=timestamp,
                        ascended=ascended,
                        descended=descended,
                    )
                )

        # Bulk insert floors records.
        if floors_records:
            upsert_model_instances(
                session=session,
                model_instances=floors_records,
                conflict_columns=["user_id", "timestamp"],
                on_conflict_update=True,
                only_if_greater=["ascended", "descended"],
            )
            click.echo(f"Processed {len(floors_records)} floors records.")
        else:
            click.secho("⚠️ No floors data found.", fg="yellow")

    def _process_menstrual_cycle_day(self, file_path: Path, session: Session):
        """
        Process a MENSTRUAL_CYCLE_DAY file containing one day's cycle log.

        Upserts the day row keyed by ``(user_id, date)``. Then runs delete-then-insert
        for that day's tags (symptoms, moods, discharge) so user removals propagate on
        reprocess. The integer ``daySummary.currentPhase`` is translated to a textual
        label via ``MenstrualCyclePhase`` and stored denormalized in ``current_phase``;
        the integer index is not persisted.

        :param file_path: Path to the MENSTRUAL_CYCLE_DAY JSON file.
        :param session: SQLAlchemy Session object.
        """
        payload = self._load_json_file(file_path)
        day_summary = payload.get("daySummary") or {}
        day_log = payload.get("dayLog") or {}

        # Recover the data date. Prefer dayLog.calendarDate; fall back to the
        # filename timestamp (a midday UTC stamp built from the queried date).
        date_str = day_log.get("calendarDate")
        if not date_str:
            ts_str = self._parse_filename(file_path.name)["timestamp"]
            date_str = ts_str.split("T", 1)[0]
        day_date = self._parse_date_string(date_str)

        # Translate the numeric phase to a denormalized text label.
        phase_int = day_summary.get("currentPhase")
        current_phase_label: Optional[str] = None
        if phase_int is not None:
            try:
                current_phase_label = MenstrualCyclePhase(phase_int).name
            except ValueError:
                click.secho(
                    f"⚠️ Unknown menstrual cycle phase code {phase_int!r} in "
                    f"{file_path.name}; storing as 'UNKNOWN_{phase_int}'.",
                    fg="yellow",
                )
                current_phase_label = f"UNKNOWN_{phase_int}"

        # Parse cycle start date (may be missing for fully-unlogged days).
        cycle_start_str = day_summary.get("startDate")
        cycle_start_date = (
            self._parse_date_string(cycle_start_str) if cycle_start_str else None
        )

        # Parse the user's last-edit timestamp.
        report_ts_str = day_log.get("reportTimestamp")
        report_ts = self._parse_garmin_iso(report_ts_str) if report_ts_str else None

        day_record = MenstrualCycleDay(
            user_id=int(self.user_id),
            date=day_date,
            cycle_start_date=cycle_start_date,
            day_in_cycle=day_summary.get("dayInCycle"),
            period_length=day_summary.get("periodLength"),
            current_phase=current_phase_label,
            length_of_current_phase=day_summary.get("lengthOfCurrentPhase"),
            days_until_next_phase=day_summary.get("daysUntilNextPhase"),
            predicted_cycle_length=day_summary.get("predictedCycleLength"),
            cycle_type=day_summary.get("cycleType"),
            predicted_cycle=day_summary.get("predictedCycle"),
            flow=day_log.get("flow"),
            sex_drive=day_log.get("sexDrive"),
            sexual_activity=day_log.get("sexualActivity"),
            notes=day_log.get("notes"),
            report_ts=report_ts,
            has_baby_movement=day_log.get("hasBabyMovement"),
            ovulation_day=day_log.get("ovulationDay"),
        )
        upsert_model_instances(
            session=session,
            model_instances=[day_record],
            conflict_columns=["user_id", "date"],
            on_conflict_update=True,
        )

        # Delete-then-insert per (user_id, date) for all three tag kinds. This is the
        # only safe pattern because users can REMOVE tags between extracts; a pure
        # upsert-by-PK would leave orphan rows for removed tags. One DELETE clears
        # symptoms, moods, and discharge together; one INSERT batch repopulates them.
        session.execute(
            delete(MenstrualCycleTag).where(
                and_(
                    MenstrualCycleTag.user_id == int(self.user_id),
                    MenstrualCycleTag.date == day_date,
                )
            )
        )

        # Garmin currently returns each tag list as a flat list of string enums
        # (e.g. ['BACKACHE', 'CRAMPS']). If a future Garmin change enriches the
        # shape (e.g. {'name': 'CRAMPS', 'severity': 'MILD'}), skip non-string
        # entries with a warning rather than silently stringifying the dict into
        # the `name` column.
        tag_records: List[MenstrualCycleTag] = []
        for kind, names in (
            ("SYMPTOM", day_log.get("symptoms") or []),
            ("MOOD", day_log.get("moods") or []),
            ("DISCHARGE", day_log.get("discharge") or []),
        ):
            for name in names:
                if not name:
                    continue
                if not isinstance(name, str):
                    click.secho(
                        f"⚠️ Skipping non-string {kind} tag in "
                        f"{file_path.name}: {name!r}.",
                        fg="yellow",
                    )
                    continue
                tag_records.append(
                    MenstrualCycleTag(
                        user_id=int(self.user_id),
                        date=day_date,
                        kind=kind,
                        name=name,
                    )
                )

        if tag_records:
            session.add_all(tag_records)

        click.echo(
            f"Processed menstrual cycle day for {day_date} "
            f"({len(tag_records)} tags)."
        )

    def _process_menstrual_cycle_summary(self, file_path: Path, session: Session):
        """
        Process a MENSTRUAL_CYCLE_SUMMARY file from the calendar endpoint.

        Wipes all ``predicted_cycle=True`` rows for the current user before inserting
        the new payload. Real (user-logged) cycles use upsert by ``(user_id,
        start_date)`` because their start date is anchored to an observed event and does
        not drift between extracts. Predictions, by contrast, shift dates as Garmin
        recomputes projections, so wipe-and-replace is the only way to keep the table
        mirroring the current Garmin state without accumulating stale predicted rows.

        :param file_path: Path to the MENSTRUAL_CYCLE_SUMMARY JSON file.
        :param session: SQLAlchemy Session object.
        """
        payload = self._load_json_file(file_path)
        cycle_summaries = payload.get("cycleSummaries") or []

        # Wipe stale predictions before insert so the table reflects Garmin's
        # current projection set rather than the union of every past projection.
        wipe_result = session.execute(
            delete(MenstrualCycleSummary).where(
                and_(
                    MenstrualCycleSummary.user_id == int(self.user_id),
                    MenstrualCycleSummary.predicted_cycle.is_(True),
                )
            )
        )
        wiped_predicted = wipe_result.rowcount or 0

        if not cycle_summaries:
            click.echo(
                f"No cycle summaries in {file_path.name}; "
                f"wiped {wiped_predicted} stale predicted row(s)."
            )
            return

        records = []
        for cycle in cycle_summaries:
            start_date_str = cycle.get("startDate")
            if not start_date_str:
                click.secho(
                    f"⚠️ Skipping cycle summary entry with no startDate in "
                    f"{file_path.name}: {cycle}",
                    fg="yellow",
                )
                continue
            records.append(
                MenstrualCycleSummary(
                    user_id=int(self.user_id),
                    start_date=self._parse_date_string(start_date_str),
                    period_length=cycle.get("periodLength"),
                    predicted_cycle=bool(cycle.get("predictedCycle", False)),
                )
            )

        if records:
            upsert_model_instances(
                session=session,
                model_instances=records,
                conflict_columns=["user_id", "start_date"],
                on_conflict_update=True,
            )
            click.echo(
                f"Processed {len(records)} menstrual cycle summary record(s); "
                f"wiped {wiped_predicted} stale predicted row(s) first."
            )

    def _process_personal_records(self, file_path: Path, session: Session):
        """
        Process a PERSONAL_RECORDS file containing personal record achievements.

        Extracts personal record data and upserts them into the `personal_record` table
        with update logic. Manages the `latest` flag by setting previous records to
        `latest`=false when new records with the same `user_id` and `type_id` are
        processed.

        :param file_path: Path to the PERSONAL_RECORDS JSON file.
        :param session: SQLAlchemy Session object.
        """
        # Load and parse the JSON data.
        personal_records_data = self._load_json_file(file_path)

        # Collect all existing latest PR records that need to be set to False.
        all_latest_prs = []
        personal_records = []

        for record in personal_records_data if personal_records_data else []:
            type_id = record.pop("typeId")
            activity_id = record.pop("activityId")
            pr_start_time_gmt = record.pop("prStartTimeGmt")
            value = record.pop("value", None)

            # Convert timestamp from milliseconds to datetime.
            timestamp = datetime.fromtimestamp(
                pr_start_time_gmt / 1000, tz=timezone.utc
            )

            # Get label from mapping or set to None if not found.
            label = PR_TYPE_LABELS.get(type_id)

            # Determine if this is a steps-based PR (typeId 12-16).
            # Steps PRs don't belong to activities and should have NULL `activity_id`.
            is_steps_record = type_id in [12, 13, 14, 15, 16]

            if is_steps_record:
                final_activity_id = None
            else:
                # Check if activity exists (warning only, not blocking).
                activity_exists = (
                    session.execute(
                        select(Activity).where(Activity.activity_id == activity_id)
                    )
                    .scalars()
                    .first()
                    is not None
                )

                if not activity_exists:
                    click.secho(
                        f"⚠️ Activity {activity_id} not found for personal record "
                        f"(type_id: {type_id}, label: {label}). "
                        f"Processing anyway. This is expected when the database "
                        f"contains data for partial time ranges. "
                        f"Activity may be added later.",
                        fg="yellow",
                    )

                final_activity_id = activity_id

            # Find all PersonalRecord rows with `latest`=True and same `type_id` for
            # this user.
            latest_prs = (
                session.execute(
                    select(PersonalRecord).where(
                        and_(
                            PersonalRecord.user_id == int(self.user_id),
                            PersonalRecord.type_id == type_id,
                            PersonalRecord.latest,
                        )
                    )
                )
                .scalars()
                .all()
            )

            # Collect existing records to update later.
            all_latest_prs.extend(latest_prs)

            personal_records.append(
                PersonalRecord(
                    user_id=int(self.user_id),
                    activity_id=final_activity_id,
                    timestamp=timestamp,
                    type_id=type_id,
                    label=label,
                    value=value,
                    latest=True,
                )
            )

        # Set `latest`=False for all previous latest personal records.
        if all_latest_prs:
            for record in all_latest_prs:
                record.latest = False
            click.echo(
                f"Setting `latest`=False for {len(all_latest_prs)} "
                f"previous latest personal record(s) for user ID {self.user_id}."
            )
            # Flush session to ensure the latest=False updates are committed
            # before inserting new records with latest=True.
            session.flush()

        # Then bulk insert personal records with update logic.
        if personal_records:
            upsert_model_instances(
                session=session,
                model_instances=personal_records,
                conflict_columns=[
                    "user_id",
                    "type_id",
                    "timestamp",
                ],
                on_conflict_update=True,
            )
            click.echo(f"Processed {len(personal_records)} personal records.")
        else:
            click.secho("⚠️ No personal records data found.", fg="yellow")

    def _process_gear(self, file_path: Path, session: Session) -> None:
        """
        Process a GEAR file containing the user's complete current set of gear.

        Gear missing from the file is deleted together with its links. For gear with an
        ``activityIds`` list, all links are replaced and the usage totals are stored.
        For other gear only the descriptive columns are refreshed: keeping the old
        totals makes the next extract fetch the links again if they are out of date.

        :param file_path: Path to the GEAR JSON file.
        :param session: SQLAlchemy Session object.
        """
        items = self._load_json_file(file_path)
        user_id = int(self.user_id)
        current_ids = {item["uuid"] for item in items}
        stored_ids = set(
            session.execute(
                select(Gear.gear_id).where(Gear.user_id == user_id)
            ).scalars()
        )

        for gear_id in stored_ids - current_ids:
            session.execute(delete(Gear).where(Gear.gear_id == gear_id))

        refreshed = [item for item in items if item["activityIds"] is not None]
        unrefreshed = [item for item in items if item["activityIds"] is None]

        upsert_model_instances(
            session=session,
            model_instances=[self._build_gear(item) for item in refreshed],
            conflict_columns=["gear_id"],
            on_conflict_update=True,
        )
        upsert_model_instances(
            session=session,
            model_instances=[self._build_gear(item) for item in unrefreshed],
            conflict_columns=["gear_id"],
            on_conflict_update=True,
            update_columns=[
                "gear_type",
                "status",
                "brand",
                "model",
                "name",
                "first_use_date",
                "retire_date",
                "usage_type",
                "max_distance",
                "max_duration",
            ],
        )

        for item in refreshed:
            session.execute(
                delete(ActivityGear).where(ActivityGear.gear_id == item["uuid"])
            )
            if item["activityIds"]:
                session.execute(
                    insert(ActivityGear),
                    [
                        {"gear_id": item["uuid"], "activity_id": activity_id}
                        for activity_id in item["activityIds"]
                    ],
                )

        click.echo(
            f"Processed {len(items)} gear item(s); refreshed activity links for "
            f"{len(refreshed)}, deleted {len(stored_ids - current_ids)}."
        )

    def _build_gear(self, item: Dict[str, Any]) -> Gear:
        """
        Build a Gear record, with usage totals only if its activity links were fetched.

        :param item: Gear item from a GEAR file.
        :return: Gear model instance.
        """
        has_links = item["activityIds"] is not None
        first_use_date = item.get("firstUseDate")
        retire_date = item.get("retireDate")

        return Gear(
            gear_id=item["uuid"],
            user_id=int(self.user_id),
            gear_type=item.get("gearType"),
            status=item.get("status"),
            brand=item.get("brand"),
            model=item.get("model"),
            name=item.get("name"),
            first_use_date=(
                self._parse_date_string(first_use_date) if first_use_date else None
            ),
            retire_date=self._parse_date_string(retire_date) if retire_date else None,
            usage_type=item.get("usageType"),
            max_distance=item.get("maxUsageDistanceMeters"),
            max_duration=item.get("maxUsageDurationSeconds"),
            activity_count=item["numActivitiesLinked"] if has_links else None,
            distance=item.get("distanceUsedMeters") if has_links else None,
            duration=item.get("durationUsedSeconds") if has_links else None,
        )

    def _process_race_predictions(self, file_path: Path, session: Session):
        """
        Process a RACE_PREDICTIONS file containing daily race time predictions.

        The file holds a list of daily prediction objects (one per ``calendarDate``); a
        single dict, the shape of the ``latest`` endpoint, is also accepted. Each day is
        upserted into the ``race_predictions`` table keyed by ``(user_id, date)``, so
        re-runs overwrite the four predicted times without duplicating rows. Rows
        without a parseable ``calendarDate`` are skipped with a warning.

        After the upsert, the ``latest`` flag is moved to the user's row with the
        maximum ``date`` (see :meth:`_refresh_race_predictions_latest`), so a backfill
        of an older range never takes the flag from a newer existing row.

        :param file_path: Path to the RACE_PREDICTIONS JSON file.
        :param session: SQLAlchemy Session object.
        """
        payload = self._load_json_file(file_path)
        if isinstance(payload, dict):
            rows = [payload]
        elif isinstance(payload, list):
            rows = payload
        else:
            rows = []

        records = []
        for row in rows:
            if not isinstance(row, dict):
                continue
            calendar_date = row.get("calendarDate")
            if not calendar_date:
                click.secho(
                    f"⚠️ Skipping race prediction row with no calendarDate: {row}.",
                    fg="yellow",
                )
                continue
            # Guard the date parse so one malformed row skips that row rather than
            # aborting the whole FileSet.
            try:
                prediction_date = self._parse_date_string(calendar_date)
            except (ValueError, TypeError) as e:
                click.secho(
                    f"⚠️ Skipping race prediction row with unparseable date "
                    f"({e}): {row}.",
                    fg="yellow",
                )
                continue
            records.append(
                RacePredictions(
                    user_id=int(self.user_id),
                    date=prediction_date,
                    time_5k=row.get("time5K"),
                    time_10k=row.get("time10K"),
                    time_half_marathon=row.get("timeHalfMarathon"),
                    time_marathon=row.get("timeMarathon"),
                    latest=False,
                )
            )

        if not records:
            click.secho("⚠️ No race predictions data found.", fg="yellow")
            return

        # Upsert the predicted times only: ``latest`` is left untouched on existing
        # rows here and recomputed below, so an older backfill cannot clear the flag
        # on a newer row.
        upsert_model_instances(
            session=session,
            model_instances=records,
            conflict_columns=["user_id", "date"],
            on_conflict_update=True,
            update_columns=[
                "time_5k",
                "time_10k",
                "time_half_marathon",
                "time_marathon",
            ],
        )
        click.echo(f"Processed {len(records)} race prediction record(s).")

        self._refresh_race_predictions_latest(session)

    def _refresh_race_predictions_latest(self, session: Session) -> None:
        """
        Set ``latest`` on the user's ``race_predictions`` row with the maximum date.

        Clears the flag on every other row of the user first and flushes, so the
        partial unique index on ``(user_id) WHERE latest = 1`` never sees two flagged
        rows. A no-op when the flag already sits on the newest row.

        :param session: SQLAlchemy Session object.
        """
        user_id = int(self.user_id)
        max_date = session.execute(
            select(func.max(RacePredictions.date)).where(
                RacePredictions.user_id == user_id
            )
        ).scalar()
        if max_date is None:
            return

        cleared = session.execute(
            update(RacePredictions)
            .where(
                and_(
                    RacePredictions.user_id == user_id,
                    RacePredictions.latest,
                    RacePredictions.date != max_date,
                )
            )
            .values(latest=False)
        ).rowcount
        if cleared:
            click.echo(
                f"Setting `latest`=False for {cleared} previous latest race "
                f"prediction record(s) for user ID {self.user_id}."
            )
        # Flush the cleared flags before setting the new one so the partial unique
        # index on `latest` is respected.
        session.flush()
        session.execute(
            update(RacePredictions)
            .where(
                and_(
                    RacePredictions.user_id == user_id,
                    RacePredictions.date == max_date,
                )
            )
            .values(latest=True)
        )

    def _persist_activity_metrics(
        self,
        activity_id: int,
        file_path: Path,
        existing_activity: Activity,
        ts_metrics: List[ActivityTsMetric],
        lap_metrics: List[ActivityLapMetric],
        gps_records_deg: List[tuple],
        session: Session,
        split_metrics: Optional[List[ActivitySplitMetric]] = None,
        event_rows: Optional[List[ActivityEvent]] = None,
        length_metrics: Optional[List[SwimLength]] = None,
        rr_values: Optional[List[float]] = None,
    ) -> None:
        """
        Persist parsed activity metrics with idempotent delete+insert semantics.

        Replaces all existing ts/split/lap/length/path/event/hrv rows for
        ``activity_id`` and bulk-inserts the new ones. Coalesces duplicate ts, split and
        lap metrics by their primary key (last value wins) to avoid UNIQUE-constraint
        collisions. Materializes
        ``activity_path`` from ``gps_records_deg`` (sorted by timestamp before insert)
        and ``activity_hrv`` from ``rr_values``. Updates
        ``existing_activity.ts_data_available``.

        Pass ``split_metrics=None`` for source formats with no split concept (e.g. TCX);
        pass an empty list for formats that have splits but found none in this file.
        Likewise, pass ``event_rows=None`` for source formats with no event concept.
        Same convention for ``length_metrics`` (swim pool-length data, FIT-only) and for
        ``rr_values``: ``None`` for source formats with no HRV message stream (e.g.
        TCX); an empty list for HRV-capable formats (FIT) that found no ``hrv`` frames.

        :param activity_id: Activity primary key.
        :param file_path: Source file path, used in log messages only.
        :param existing_activity: ORM-tracked Activity row whose ``ts_data_available``
            flag is updated.
        :param ts_metrics: Time-series metric instances to insert.
        :param lap_metrics: Lap metric instances to insert.
        :param gps_records_deg: GPS samples as ``(timestamp, lon_degrees, lat_degrees)``
            tuples in decimal degrees.
        :param session: SQLAlchemy session.
        :param split_metrics: Split metric instances, or ``None`` if the source format
            has no splits.
        :param event_rows: Event instances, or ``None`` if the source format has no
            event concept (e.g. TCX).
        :param length_metrics: Swim length instances, or ``None`` if the source format
            has no length concept.
        :param rr_values: Beat-to-beat R-R intervals in seconds, in recorded order, or
            ``None`` if the source format has no HRV message stream.
        """
        # Flush so any pending session state settles before bulk delete.
        session.flush()

        # Idempotent delete: drop all existing rows for this activity. Splits
        # and events are deleted unconditionally so reprocessing as a
        # and lengths are deleted unconditionally so reprocessing as a
        # different format (e.g. FIT → TCX) cleanly removes rows that no
        # longer apply.
        for model in (
            ActivityTsMetric,
            ActivitySplitMetric,
            ActivityLapMetric,
            SwimLength,
            ActivityPath,
            ActivityEvent,
            ActivityHrv,
        ):
            session.execute(
                delete(model)
                .where(model.activity_id == activity_id)
                .execution_options(synchronize_session=False)
            )

        # Core-level bulk insert keys, computed once. Excludes server-default
        # columns (e.g. create_ts) so the database applies the default rather
        # than receiving a Python None.
        ts_keys = [
            c.key
            for c in ActivityTsMetric.__table__.columns
            if c.server_default is None
        ]
        lap_keys = [
            c.key
            for c in ActivityLapMetric.__table__.columns
            if c.server_default is None
        ]

        if ts_metrics:
            # Coalesce duplicate (timestamp, name) entries: some FIT devices
            # emit multiple record frames per second without
            # fractional_timestamp; some TCX trackpoints repeat.
            ts_metrics = _coalesce_by_key(
                ts_metrics,
                key=lambda m: (m.timestamp, m.name),
                label="time-series",
                key_desc="same timestamp + metric name",
                activity_id=activity_id,
                file_path=file_path,
            )

            session.execute(
                insert(ActivityTsMetric),
                [{k: getattr(m, k) for k in ts_keys} for m in ts_metrics],
            )
            click.echo(f"Processed {len(ts_metrics)} time-series records.")
        else:
            click.secho("⚠️ No time-series data found.", fg="yellow")

        existing_activity.ts_data_available = bool(ts_metrics)

        if split_metrics is not None:
            if split_metrics:
                split_keys = [
                    c.key
                    for c in ActivitySplitMetric.__table__.columns
                    if c.server_default is None
                ]
                # Coalesce duplicate (split_idx, name) entries: a split message
                # can list the same field twice.
                split_metrics = _coalesce_by_key(
                    split_metrics,
                    key=lambda m: (m.split_idx, m.name),
                    label="split",
                    key_desc="same split index + metric name",
                    activity_id=activity_id,
                    file_path=file_path,
                )
                session.execute(
                    insert(ActivitySplitMetric),
                    [{k: getattr(m, k) for k in split_keys} for m in split_metrics],
                )
                click.echo(f"Processed {len(split_metrics)} split records.")
            else:
                click.secho("⚠️ No split data found.", fg="yellow")

        if lap_metrics:
            # Coalesce duplicate (lap_idx, name) entries: some devices (e.g. the
            # Garmin Cirqa band) write one lap message that lists the same field
            # twice (issue #111).
            lap_metrics = _coalesce_by_key(
                lap_metrics,
                key=lambda m: (m.lap_idx, m.name),
                label="lap",
                key_desc="same lap index + metric name",
                activity_id=activity_id,
                file_path=file_path,
            )
            session.execute(
                insert(ActivityLapMetric),
                [{k: getattr(m, k) for k in lap_keys} for m in lap_metrics],
            )
            click.echo(f"Processed {len(lap_metrics)} lap records.")
        else:
            click.secho("⚠️ No lap data found.", fg="yellow")

        if length_metrics is not None:
            if length_metrics:
                length_keys = [
                    c.key
                    for c in SwimLength.__table__.columns
                    if c.server_default is None
                ]
                session.execute(
                    insert(SwimLength),
                    [{k: getattr(m, k) for k in length_keys} for m in length_metrics],
                )
                click.echo(f"Processed {len(length_metrics)} swim length records.")
            else:
                # Non-swim activities legitimately have no length data, so
                # this is info rather than a warning.
                click.secho("ℹ️ No swim length data found.", fg="blue")

        if gps_records_deg:
            # Sort ascending by timestamp so path order matches activity
            # progress (frame iteration is not guaranteed monotonic).
            gps_records_deg.sort(key=lambda r: r[0])
            path_coords = [[lon, lat] for _, lon, lat in gps_records_deg]

            session.execute(
                insert(ActivityPath),
                [
                    {
                        "activity_id": activity_id,
                        "path_json": path_coords,
                        "point_count": len(path_coords),
                    }
                ],
            )
            click.echo(f"Processed {len(path_coords)} GPS path points.")
        else:
            # Indoor activities legitimately have no GPS data, so this is info
            # rather than a warning.
            click.secho(
                "ℹ️ No GPS data found, skipping activity_path materialization.",
                fg="blue",
            )

        if event_rows is not None:
            if event_rows:
                event_keys = [
                    c.key
                    for c in ActivityEvent.__table__.columns
                    if c.server_default is None
                ]
                session.execute(
                    insert(ActivityEvent),
                    [{k: getattr(m, k) for k in event_keys} for m in event_rows],
                )
                click.echo(f"Processed {len(event_rows)} event records.")
            else:
                click.secho("⚠️ No event data found.", fg="yellow")
        if rr_values is not None:
            if rr_values:
                session.execute(
                    insert(ActivityHrv),
                    [
                        {
                            "activity_id": activity_id,
                            "rr_json": rr_values,
                            "interval_count": len(rr_values),
                        }
                    ],
                )
                click.echo(f"Processed {len(rr_values)} HRV R-R intervals.")
            else:
                # HRV is only present in activities recorded with a
                # compatible heart rate source, so this is info rather than
                # a warning.
                click.secho(
                    "ℹ️ No HRV data found, skipping activity_hrv materialization.",
                    fg="blue",
                )

    def _process_fit_file(self, file_path: Path, session: Session):
        """
        Process a FIT file and extract time-series, split, lap, length, event, hrv,
        session, and GPS path data.

        Uses the fitdecode library to extract record, split, lap, length, and event
        frames, storing those metrics via delete+insert for idempotent reprocessing.
        Event frames (gear changes, rider position changes, timer, recovery heart rate,
        off-course alerts, ...) are captured generically: the common
        `event`/`event_type`/`timestamp` fields become columns and every other field
        lands in `ActivityEvent.data_json`. Activities with GPS samples also get an
        eagerly materialized `ActivityPath` row holding an ordered [lon, lat] array
        sorted by timestamp for downstream path-layer visualization. Activities with a
        compatible heart rate source get an eagerly materialized `ActivityHrv` row
        holding the ordered beat-to-beat R-R interval series in seconds. Updates
        `ts_data_available` based on whether time-series records were found. Also
        extracts an allowlist of FIT-only `session`-message fields (advanced cycling
        pedal dynamics, mechanical work, subjective effort; see
        `_FIT_SESSION_SCALAR_METRICS` and `_FIT_SESSION_POSITION_PAIR_METRICS`) and
        upserts them into `supplemental_activity_metric` via
        `_persist_fit_session_metrics`.

        :param file_path: Path to the FIT file.
        :param session: SQLAlchemy Session object.
        """
        # Extract `activity_id` from filename.
        # FIT files have format: {user_id}_ACTIVITY_{activity_id}_{timestamp}.fit
        # Use regex to extract activity_id directly from filename.
        # ``+`` retained so legacy pre-2.14.1 ``+00-00`` filenames still parse.
        pattern = r"^(\d+)_ACTIVITY_(\d+)_([0-9T:+\-Z\.]+)\.fit$"
        match = re.match(pattern, file_path.name)

        if not match:
            raise ValueError(
                f"Cannot extract activity_id from filename: {file_path.name}"
            )

        activity_id = int(match.groups()[1])

        # Skip if the parent activity was deduped (issue #66): the activity
        # row was never inserted, so the existence check below would raise and
        # the FileSet would quarantine. Warn-and-skip instead so the rest of
        # the day's data still loads.
        if activity_id in self._skipped_activity_ids:
            click.secho(
                f"⚠️ Skipping FIT file for activity {activity_id} "
                f"({file_path.name}): parent activity was deduped (duplicate "
                f"(user_id, start_ts)).",
                fg="yellow",
            )
            return

        # Verify activity exists (FIT file requires a parent activity record).
        existing_activity = (
            session.execute(select(Activity).where(Activity.activity_id == activity_id))
            .scalars()
            .first()
        )

        if not existing_activity:
            raise ValueError(
                f"Activity {activity_id} not found in database. "
                f"FIT file processing requires existing activity record."
            )

        # Initialize metric lists and counters.
        ts_metrics = []
        split_metrics = []
        lap_metrics = []
        event_rows = []
        length_metrics = []
        rr_values: List[float] = []
        split_idx = 0
        lap_idx = 0
        event_idx = 0

        # Collect per-frame GPS samples for activity_path materialization.
        # Each element is (timestamp, lon_semicircles, lat_semicircles).
        gps_records = []

        # Collect FIT `session`-message allowlisted metrics, keyed by metric
        # name (see _FIT_SESSION_SCALAR_METRICS and
        # _FIT_SESSION_POSITION_PAIR_METRICS above). Named `session_fields`, not
        # `session`, so it
        # cannot shadow the SQLAlchemy `Session` parameter of this method. A
        # multi-sport FIT file carries one session frame per leg; keying by
        # metric name means a later leg's value for the same metric
        # overwrites an earlier leg's, matching how the Connect API's own
        # `activityTrainingLoad` for the parent activity reflects the final
        # leg's cumulative session value rather than any single leg's.
        session_fields: Dict[str, float] = {}

        with fitdecode.FitReader(file_path) as fit:
            for frame in fit:
                if frame.frame_type == fitdecode.FIT_FRAME_DATA:
                    # Process record frames for time-series data.
                    if frame.name == "record":
                        # Two-pass approach: first find timestamp, then process
                        # all fields.
                        timestamp = None
                        fractional = 0.0

                        # First pass: find timestamp + optional sub-second
                        # offset. FIT's `record.timestamp` is a uint32 second-
                        # resolution field; high-frequency devices (e.g. Fenix
                        # at 2Hz smart-recording) emit a paired
                        # `fractional_timestamp` (uint16 scaled to seconds,
                        # range [0, 1)) so we can recover sub-second precision
                        # and avoid UNIQUE-constraint collisions on
                        # (activity_id, timestamp, name).
                        for field in frame.fields:
                            if field.name == "timestamp" and field.value:
                                timestamp = field.value.replace(tzinfo=timezone.utc)
                            elif (
                                field.name == "fractional_timestamp"
                                and field.value is not None
                            ):
                                fractional = float(field.value)

                        if timestamp is not None and fractional:
                            timestamp = timestamp + timedelta(seconds=fractional)

                        # Second pass: process all fields if timestamp was found.
                        if timestamp is not None:
                            frame_lat = None
                            frame_lon = None
                            for field in frame.fields:
                                if (
                                    field.name is not None
                                    and field.name != "timestamp"
                                    and "unknown" not in field.name.lower()
                                    and field.value is not None
                                    and isinstance(field.value, (int, float, bool))
                                ):
                                    ts_metrics.append(
                                        ActivityTsMetric(
                                            activity_id=activity_id,
                                            timestamp=timestamp,
                                            name=field.name,
                                            value=float(field.value),
                                            units=field.units if field.units else None,
                                        )
                                    )
                                # Capture raw semicircle coordinates for the
                                # activity_path materialization below.
                                if field.name == "position_lat":
                                    frame_lat = field.value
                                elif field.name == "position_long":
                                    frame_lon = field.value
                            if frame_lat is not None and frame_lon is not None:
                                gps_records.append((timestamp, frame_lon, frame_lat))

                    # Process split frames.
                    elif frame.name == "split":
                        split_idx += 1
                        split_type_value = None

                        # Extract split_type first.
                        for field in frame.fields:
                            if field.name == "split_type" and field.value is not None:
                                split_type_value = field.value
                                break

                        # Process all fields.
                        for field in frame.fields:
                            if (
                                field.name is not None
                                and "unknown" not in field.name.lower()
                                and field.value is not None
                            ):
                                try:
                                    # Handle split_type as string, others as float.
                                    if field.name == "split_type":
                                        continue  # Already captured above.

                                    # Handle array values with suffix.
                                    if isinstance(field.value, list):
                                        for i, array_val in enumerate(field.value, 1):
                                            if array_val is not None:
                                                split_metrics.append(
                                                    ActivitySplitMetric(
                                                        activity_id=activity_id,
                                                        split_idx=split_idx,
                                                        split_type=split_type_value,
                                                        name=f"{field.name}_{i}",
                                                        value=float(array_val),
                                                        units=(
                                                            field.units
                                                            if field.units
                                                            else None
                                                        ),
                                                    )
                                                )
                                    else:
                                        split_metrics.append(
                                            ActivitySplitMetric(
                                                activity_id=activity_id,
                                                split_idx=split_idx,
                                                split_type=split_type_value,
                                                name=field.name,
                                                value=float(field.value),
                                                units=(
                                                    field.units if field.units else None
                                                ),
                                            )
                                        )
                                except (ValueError, TypeError):
                                    # Skip fields that can't be converted to float.
                                    continue

                    # Process lap frames.
                    elif frame.name == "lap":
                        lap_idx += 1

                        # Process all fields.
                        for field in frame.fields:
                            if (
                                field.name is not None
                                and "unknown" not in field.name.lower()
                                and field.value is not None
                            ):
                                try:
                                    # Handle array values with suffix.
                                    if isinstance(field.value, list):
                                        for i, array_val in enumerate(field.value, 1):
                                            if array_val is not None:
                                                lap_metrics.append(
                                                    ActivityLapMetric(
                                                        activity_id=activity_id,
                                                        lap_idx=lap_idx,
                                                        name=f"{field.name}_{i}",
                                                        value=float(array_val),
                                                        units=(
                                                            field.units
                                                            if field.units
                                                            else None
                                                        ),
                                                    )
                                                )
                                    else:
                                        lap_metrics.append(
                                            ActivityLapMetric(
                                                activity_id=activity_id,
                                                lap_idx=lap_idx,
                                                name=field.name,
                                                value=float(field.value),
                                                units=(
                                                    field.units if field.units else None
                                                ),
                                            )
                                        )
                                except (ValueError, TypeError):
                                    # Skip fields that can't be converted to float.
                                    continue

                    # Process session frames: pull the allowlisted FIT-only
                    # fields (see module-level constants above) into
                    # `session_fields`. Everything else in `session` restates
                    # columns already populated from the Connect API
                    # (distance/speed/HR/power/etc. in `activity` and the
                    # sport-specific agg tables) and is intentionally not
                    # collected here.
                    elif frame.name == "session":
                        field_map = {field.name: field.value for field in frame.fields}

                        for metric_name in _FIT_SESSION_SCALAR_METRICS:
                            value = field_map.get(metric_name)
                            # Accept only numeric int/float/bool values; skip
                            # anything else so a stray non-numeric field cannot
                            # raise and abort the whole file.
                            if isinstance(value, (int, float, bool)):
                                session_fields[metric_name] = float(value)

                        for metric_name in _FIT_SESSION_POSITION_PAIR_METRICS:
                            pair = field_map.get(metric_name)
                            if not isinstance(pair, (tuple, list)) or len(pair) != 2:
                                continue
                            seated, standing = pair
                            if isinstance(seated, (int, float, bool)):
                                session_fields[f"{metric_name}_seated"] = float(seated)
                            if isinstance(standing, (int, float, bool)):
                                session_fields[f"{metric_name}_standing"] = float(
                                    standing
                                )
                    # Process event frames (issue #88): capture every FIT
                    # `event` message generically rather than only gear and
                    # rider-position changes. The common, most-filtered
                    # fields (event, event_type, timestamp) stay first-class
                    # columns; every other named field goes into data_json,
                    # so current and future event subtypes (timer,
                    # recovery_hr, off_course, radar alerts, ...) are
                    # captured without recurring schema changes.
                    elif frame.name == "event":
                        event_timestamp = None
                        event_value = None
                        event_type_value = None
                        event_data: Dict[str, Any] = {}

                        for field in frame.fields:
                            if field.name == "timestamp" and field.value:
                                event_timestamp = field.value.replace(
                                    tzinfo=timezone.utc
                                )
                            elif field.name == "event":
                                event_value = field.value
                            elif field.name == "event_type":
                                event_type_value = field.value
                            elif (
                                field.name is not None
                                and "unknown" not in field.name.lower()
                                and field.value is not None
                            ):
                                field_value = field.value
                                # JSON has no datetime type; store any
                                # datetime-typed field (should one appear on
                                # a future event subtype) as ISO 8601 text.
                                if isinstance(field_value, datetime):
                                    field_value = field_value.isoformat()
                                event_data[field.name] = field_value

                        # Skip frames missing the two NOT NULL columns
                        # (timestamp, event); this should not happen for
                        # well-formed FIT files, but avoids a bulk-insert
                        # failure on a malformed one.
                        if event_timestamp is not None and event_value is not None:
                            event_rows.append(
                                ActivityEvent(
                                    activity_id=activity_id,
                                    event_idx=event_idx,
                                    timestamp=event_timestamp,
                                    event=str(event_value),
                                    event_type=(
                                        str(event_type_value)
                                        if event_type_value is not None
                                        else None
                                    ),
                                    data_json=event_data if event_data else None,
                                )
                            )
                            event_idx += 1
                    # Process length frames: one per pool length (each
                    # wall-to-wall segment), active (swum) or idle (rest).
                    # Unlike lap/split, length carries categorical fields
                    # (length_type, swim_stroke) and a datetime (start_time)
                    # that the generic name/value EAV pattern above can't
                    # hold, so fields are extracted by name into a typed
                    # SwimLength row instead.
                    elif frame.name == "length":
                        length_idx = None
                        length_type_value = None
                        swim_stroke_value = None
                        start_time_value = None
                        total_timer_time_value = None
                        total_elapsed_time_value = None
                        total_strokes_value = None
                        avg_speed_value = None
                        avg_swimming_cadence_value = None
                        total_calories_value = None

                        for field in frame.fields:
                            if field.name is None or field.value is None:
                                continue
                            try:
                                if field.name == "message_index":
                                    length_idx = int(field.value)
                                elif field.name == "length_type":
                                    length_type_value = str(field.value)
                                elif field.name == "swim_stroke":
                                    swim_stroke_value = str(field.value)
                                elif field.name == "start_time":
                                    start_time_value = field.value.replace(
                                        tzinfo=timezone.utc
                                    )
                                elif field.name == "total_timer_time":
                                    total_timer_time_value = float(field.value)
                                elif field.name == "total_elapsed_time":
                                    total_elapsed_time_value = float(field.value)
                                elif field.name == "total_strokes":
                                    total_strokes_value = int(field.value)
                                elif field.name == "avg_speed":
                                    avg_speed_value = float(field.value)
                                elif field.name == "avg_swimming_cadence":
                                    avg_swimming_cadence_value = float(field.value)
                                elif field.name == "total_calories":
                                    total_calories_value = float(field.value)
                            except (ValueError, TypeError, AttributeError):
                                # Skip fields that can't be converted to the
                                # expected type.
                                continue

                        # message_index is required (primary key component
                        # alongside activity_id); skip malformed length
                        # frames that lack it.
                        if length_idx is not None:
                            length_metrics.append(
                                SwimLength(
                                    activity_id=activity_id,
                                    length_idx=length_idx,
                                    length_type=length_type_value,
                                    swim_stroke=swim_stroke_value,
                                    start_time=start_time_value,
                                    total_timer_time=total_timer_time_value,
                                    total_elapsed_time=total_elapsed_time_value,
                                    total_strokes=total_strokes_value,
                                    avg_speed=avg_speed_value,
                                    avg_swimming_cadence=avg_swimming_cadence_value,
                                    total_calories=total_calories_value,
                                )
                            )
                    # Process hrv frames: beat-to-beat R-R intervals in seconds.
                    # The `time` field is a tuple of up to 5 R-R intervals,
                    # right-padded with None; null padding is dropped and the
                    # remaining values are appended in recorded order.
                    elif frame.name == "hrv":
                        for field in frame.fields:
                            if field.name == "time" and isinstance(
                                field.value, (tuple, list)
                            ):
                                # Keep only numeric R-R intervals: drop the None
                                # padding and any non-numeric entries, and coerce
                                # to float for JSON serialization. bool is
                                # excluded since it is a subclass of int.
                                for interval in field.value:
                                    if isinstance(
                                        interval, (int, float)
                                    ) and not isinstance(interval, bool):
                                        rr_values.append(float(interval))

        # Convert FIT semicircles to decimal degrees for path materialization.
        gps_records_deg = [
            (
                ts,
                lon_semi * SEMICIRCLES_TO_DEGREES,
                lat_semi * SEMICIRCLES_TO_DEGREES,
            )
            for ts, lon_semi, lat_semi in gps_records
        ]

        self._persist_activity_metrics(
            activity_id=activity_id,
            file_path=file_path,
            existing_activity=existing_activity,
            ts_metrics=ts_metrics,
            lap_metrics=lap_metrics,
            gps_records_deg=gps_records_deg,
            session=session,
            split_metrics=split_metrics,
            event_rows=event_rows,
            length_metrics=length_metrics,
            rr_values=rr_values,
        )

        self._persist_fit_session_metrics(
            activity_id=activity_id,
            session_fields=session_fields,
            session=session,
        )

    def _persist_fit_session_metrics(
        self,
        activity_id: int,
        session_fields: Dict[str, float],
        session: Session,
    ) -> None:
        """
        Upsert FIT `session`-message metrics into supplemental_activity_metric.

        Writes the FIT-only fields collected from the `session` frame(s) by
        `_process_fit_file` (advanced cycling pedal dynamics, mechanical work,
        subjective effort) using the same upsert-by-`(activity_id, metric)` pattern as
        the Connect API path (`_process_supplemental_metrics`). Because these metric
        names are never written by that API path, this upsert can never collide with
        or overwrite its rows.

        Upsert (rather than delete+insert) keeps reprocessing idempotent here: the set
        of session fields present in a given FIT file is deterministic across
        reprocesses of that same file, so re-upserting always writes the same values
        for the same `(activity_id, metric)` keys, with no duplicate or stale rows.
        This mirrors `_process_supplemental_metrics`, which has the same property and
        the same limitation: a metric row from a prior run is not deleted if a later
        run's source data no longer includes that field.

        :param activity_id: Activity primary key.
        :param session_fields: Metric name -> value collected from the FIT `session`
            frame(s). Empty for activities with no session frame, or none of the
            allowlisted fields (e.g. most non-cycling activities), in which case this
            is a no-op.
        :param session: SQLAlchemy Session object.
        """
        if not session_fields:
            return

        records = [
            SupplementalActivityMetric(
                activity_id=activity_id,
                metric=metric_name,
                value=value,
            )
            for metric_name, value in session_fields.items()
        ]

        upsert_model_instances(
            session=session,
            model_instances=records,
            conflict_columns=["activity_id", "metric"],
            on_conflict_update=True,
        )
        click.echo(f"Processed {len(records)} FIT session supplemental metrics.")

    def _process_activity_file(self, file_path: Path, session: Session):
        """
        Dispatch activity file processing based on file extension.

        Routes to the appropriate format-specific processor for FIT or TCX files. Logs a
        warning and skips formats that have no processor yet (e.g. GPX).

        :param file_path: Path to the activity file.
        :param session: SQLAlchemy Session object.
        """
        ext = file_path.suffix.lower().lstrip(".")
        if ext == "fit":
            self._process_fit_file(file_path, session)
        elif ext == "tcx":
            self._process_tcx_file(file_path, session)
        else:
            click.secho(
                f"⚠️  No processor for activity file format '.{ext}': "
                f"{file_path.name} — skipping.",
                fg="yellow",
            )

    def _process_tcx_file(self, file_path: Path, session: Session):
        """
        Process a TCX file and extract time-series, lap, and GPS path data.

        Parses the Garmin TrainingCenterDatabase XML format, extracting per-trackpoint
        sensor data into activity_ts_metric and per-lap summaries into
        activity_lap_metric. Activities with GPS trackpoints also get a materialized
        activity_path row. Uses delete+insert for idempotent reprocessing.

        TCX has no split, length, or event data, so activity_split_metric, swim_length,
        and activity_event are not populated. TCX also has no HRV message stream, so
        activity_hrv is not populated.

        :param file_path: Path to the TCX file.
        :param session: SQLAlchemy Session object.
        """
        # TCX files share the same naming convention as FIT files.
        # ``+`` retained so legacy pre-2.14.1 ``+00-00`` filenames still parse.
        pattern = r"^(\d+)_ACTIVITY_(\d+)_([0-9T:+\-Z\.]+)\.tcx$"
        match = re.match(pattern, file_path.name)

        if not match:
            raise ValueError(
                f"Cannot extract activity_id from filename: {file_path.name}"
            )

        activity_id = int(match.groups()[1])

        # Skip if the parent activity was deduped (issue #66): same rationale
        # as the FIT path above; the parent row was never inserted, so the
        # existence check below would raise and quarantine the FileSet.
        if activity_id in self._skipped_activity_ids:
            click.secho(
                f"⚠️ Skipping TCX file for activity {activity_id} "
                f"({file_path.name}): parent activity was deduped (duplicate "
                f"(user_id, start_ts)).",
                fg="yellow",
            )
            return

        existing_activity = (
            session.execute(select(Activity).where(Activity.activity_id == activity_id))
            .scalars()
            .first()
        )

        if not existing_activity:
            raise ValueError(
                f"Activity {activity_id} not found in database. "
                f"TCX file processing requires existing activity record."
            )

        ns = _TCX_NAMESPACES

        try:
            tree = ET.parse(file_path)
        except XMLParseError as exc:
            raise ValueError(f"Malformed TCX file {file_path.name}: {exc}") from exc
        root = tree.getroot()

        ts_metrics: List[ActivityTsMetric] = []
        lap_metrics: List[ActivityLapMetric] = []
        gps_records: List[tuple] = []
        lap_idx = 0

        for lap in root.findall(".//tcx:Lap", ns):
            lap_idx += 1

            for metric_name, xpath, units in _TCX_LAP_SCALAR_FIELDS:
                elem = lap.find(xpath, ns)
                if elem is not None and elem.text:
                    try:
                        lap_metrics.append(
                            ActivityLapMetric(
                                activity_id=activity_id,
                                lap_idx=lap_idx,
                                name=metric_name,
                                value=float(elem.text),
                                units=units,
                            )
                        )
                    except (ValueError, TypeError):
                        pass

            for metric_name, xpath, units in _TCX_LAP_HR_FIELDS:
                elem = lap.find(xpath, ns)
                if elem is not None and elem.text:
                    try:
                        lap_metrics.append(
                            ActivityLapMetric(
                                activity_id=activity_id,
                                lap_idx=lap_idx,
                                name=metric_name,
                                value=float(elem.text),
                                units=units,
                            )
                        )
                    except (ValueError, TypeError):
                        pass

            for tp in lap.findall("tcx:Track/tcx:Trackpoint", ns):
                time_elem = tp.find("tcx:Time", ns)
                if time_elem is None or not time_elem.text:
                    continue

                # Use _parse_garmin_gmt rather than raw fromisoformat: Python
                # 3.10's strict parser rejects single-digit fractional seconds
                # (e.g. ``.5Z``), which the helper normalizes to 6 digits.
                try:
                    timestamp = self._parse_garmin_gmt(time_elem.text)
                except ValueError:
                    continue

                # TCX Position values are decimal degrees. Keep degrees for the
                # activity_path materialization, but convert to semicircles for
                # activity_ts_metric so the position_lat/position_long contract
                # matches FIT (which stores raw semicircles under those names).
                lat_elem = tp.find("tcx:Position/tcx:LatitudeDegrees", ns)
                lon_elem = tp.find("tcx:Position/tcx:LongitudeDegrees", ns)
                if (
                    lat_elem is not None
                    and lon_elem is not None
                    and lat_elem.text
                    and lon_elem.text
                ):
                    try:
                        lat = float(lat_elem.text)
                        lon = float(lon_elem.text)
                        gps_records.append((timestamp, lon, lat))
                        ts_metrics.append(
                            ActivityTsMetric(
                                activity_id=activity_id,
                                timestamp=timestamp,
                                name="position_lat",
                                value=lat / SEMICIRCLES_TO_DEGREES,
                                units="semicircles",
                            )
                        )
                        ts_metrics.append(
                            ActivityTsMetric(
                                activity_id=activity_id,
                                timestamp=timestamp,
                                name="position_long",
                                value=lon / SEMICIRCLES_TO_DEGREES,
                                units="semicircles",
                            )
                        )
                    except (ValueError, TypeError):
                        pass

                for metric_name, xpath, units in _TCX_TP_SCALAR_FIELDS:
                    elem = tp.find(xpath, ns)
                    if elem is not None and elem.text:
                        try:
                            ts_metrics.append(
                                ActivityTsMetric(
                                    activity_id=activity_id,
                                    timestamp=timestamp,
                                    name=metric_name,
                                    value=float(elem.text),
                                    units=units,
                                )
                            )
                        except (ValueError, TypeError):
                            pass

                # Heart rate has an extra <Value> child element.
                hr_elem = tp.find("tcx:HeartRateBpm/tcx:Value", ns)
                if hr_elem is not None and hr_elem.text:
                    try:
                        ts_metrics.append(
                            ActivityTsMetric(
                                activity_id=activity_id,
                                timestamp=timestamp,
                                name="heart_rate",
                                value=float(hr_elem.text),
                                units="bpm",
                            )
                        )
                    except (ValueError, TypeError):
                        pass

                for metric_name, xpath, units in _TCX_TP_EXT_FIELDS:
                    elem = tp.find(xpath, ns)
                    if elem is not None and elem.text:
                        try:
                            ts_metrics.append(
                                ActivityTsMetric(
                                    activity_id=activity_id,
                                    timestamp=timestamp,
                                    name=metric_name,
                                    value=float(elem.text),
                                    units=units,
                                )
                            )
                        except (ValueError, TypeError):
                            pass

        # TCX coordinates are already in decimal degrees. TCX has no split,
        # length, event, or HRV data, so the corresponding arguments are left
        # None/empty below, suppressing both the inserts and the "no data
        # found" messages for those metric types.
        self._persist_activity_metrics(
            activity_id=activity_id,
            file_path=file_path,
            existing_activity=existing_activity,
            ts_metrics=ts_metrics,
            lap_metrics=lap_metrics,
            gps_records_deg=gps_records,
            session=session,
            split_metrics=None,
            event_rows=None,
            rr_values=None,
        )
