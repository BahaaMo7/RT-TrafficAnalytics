from datetime import datetime
import pandas as pd

from src.config import (
    Simulation_Config,
    ROADS,
    VEHICLE_TYPES
)


class DataValidator:

    def __init__(self, config=None):
        self.config = config or Simulation_Config()

        self.required_fields = [
            "event_id",
            "timestamp",
            "road",
            "vehicle_id",
            "vehicle_type",
            "speed"
        ]

        self.seen_event_ids = set()

    def validate_event(self, event):
        errors = []

        # 1. Check required fields
        for field in self.required_fields:
            if field not in event:
                errors.append(f"Missing field: {field}")

        if errors:
            return False, errors

        # 2. Check IDs
        if not isinstance(event["event_id"], str) or not event["event_id"]:
            errors.append("Invalid event_id")

        if not isinstance(event["vehicle_id"], str) or not event["vehicle_id"]:
            errors.append("Invalid vehicle_id")

        # 3. Check timestamp
        try:
            timestamp = event["timestamp"].replace("Z", "+00:00")
            parsed_time = datetime.fromisoformat(timestamp)

            if parsed_time.utcoffset().total_seconds() != 0:
                errors.append("Timestamp must be UTC")

        except (ValueError, AttributeError, TypeError):
            errors.append("Invalid timestamp")

        # 4. Check road
        if event["road"] not in ROADS:
            errors.append("Invalid road")

        # 5. Check vehicle type
        if event["vehicle_type"] not in VEHICLE_TYPES:
            errors.append("Invalid vehicle type")

        # 6. Check speed
        speed = event["speed"]

        if (
            isinstance(speed, bool)
            or not isinstance(speed, (int, float))
            or not self.config.min_speed_limit <= speed <= self.config.max_speed_limit
        ):
            errors.append("Invalid speed")

        # 7. Check duplicate event_id
        event_id = event["event_id"]

        if event_id in self.seen_event_ids:
            errors.append("Duplicate event_id")
        else:
            self.seen_event_ids.add(event_id)

        return len(errors) == 0, errors

    def validate_events(self, events):
        if not isinstance(events, list) or not events:
            return False, ["Events must be a non-empty list"]

        all_errors = []

        for index, event in enumerate(events):
            is_valid, errors = self.validate_event(event)

            for error in errors:
                all_errors.append(f"Event {index}: {error}")

        return len(all_errors) == 0, all_errors

    def validate_dataframe(self, df):

        if not isinstance(df, pd.DataFrame):
            return False, ["Input must be a DataFrame"]

        if df.empty:
            return False, ["DataFrame is empty"]

        events = df.to_dict(orient="records")

        return self.validate_events(events)
          


        


        
