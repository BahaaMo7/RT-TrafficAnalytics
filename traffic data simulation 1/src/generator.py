from datetime import datetime, timedelta
import random
import time
from typing import Any, Dict, Iterator, Optional
import uuid

from src.config import (
    DEFAULT_SCENARIOS,
    Scenarios,
    Simulation_Config,
    VEHICLE_TYPES,
)


class Traffic_data_generator:

    def __init__(
        self,
        config: Optional[Simulation_Config] = None,
        scenarios: Optional[Dict[str, Scenarios]] = None
    ):

        self.config = config or Simulation_Config()
        self.scenarios = scenarios or DEFAULT_SCENARIOS

        self.rng = random.Random(self.config.random_seed)

        self.vehicles = self.generate_vehicles()

        self.event_counter = 0
        self.current_time = self.config.get_start_time_utc()

        self.next_interval = 0.0

    # Generate vehicles
    def generate_vehicles(self) -> Dict[str, str]:

        vehicles: Dict[str, str] = {}

        types = list(VEHICLE_TYPES)

        weights = [0.60, 0.10, 0.10, 0.15, 0.05]

        for i in range(self.config.vehicle_num):

            vehicle_id = f"VEH_{i:04d}"

            vehicle_type = self.rng.choices(
                types,
                weights=weights,
                k=1
            )[0]

            vehicles[vehicle_id] = vehicle_type

        return vehicles

    # Select scenario according to progress
    def get_scenario_for_progress(self, progress: float) -> str:

        if progress <= 0.25:
            return "normal"

        elif progress <= 0.50:
            return "increasing_traffic"

        elif progress <= 0.75:
            return "heavy_traffic"

        else:
            return "clearing"

    # Choose scenario
    def choose_scenario(self, progress: float) -> str:

        return self.get_scenario_for_progress(progress)

    # Generate one event
    def generate_one_event(self) -> Dict[str, Any]:

        scenario_index = (
            self.event_counter // self.config.events_per_scenario
        ) % len(self.scenarios)

        scenario_name = list(self.scenarios.keys())[scenario_index]

        scenario = self.scenarios[scenario_name]

        road_id = self.rng.choice(self.config.roads)

        if self.rng.random() < self.config.fleet_vehicle_probability:

            vehicle_id = self.rng.choice(list(self.vehicles.keys()))

            vehicle_type = self.vehicles[vehicle_id]

        else:

            vehicle_id = f"NEW_{self.event_counter:06d}"

            vehicle_type = self.rng.choice(list(VEHICLE_TYPES))

        speed = round(
            self.rng.uniform(
                scenario.speed_min,
                scenario.speed_max
            ),
            1
        )

        event_uuid = str(
            uuid.UUID(
                int=self.rng.getrandbits(128),
                version=4
            )
        )

        timestamp_str = self.current_time.strftime(
            "%Y-%m-%dT%H:%M:%SZ"
        )

        record: Dict[str, Any] = {
            "event_id": event_uuid,
            "timestamp": timestamp_str,
            "road": road_id,
            "vehicle_id": vehicle_id,
            "vehicle_type": vehicle_type,
            "speed": speed,
        }

        """if self.config.include_scenario:
            record["scenario"] = scenario_name"""

        self.next_interval = (
            scenario.interval_sec
            + self.rng.uniform(
                self.config.min_interval_jitter,
                self.config.max_interval_jitter
            )
        )

        self.current_time += timedelta(seconds=self.next_interval)

        self.event_counter += 1

        return record

    # Generate events continuously
    def generate_events(self) -> Iterator[Dict[str, Any]]:

        while True:

            event = self.generate_one_event()

            yield event

            time.sleep(self.next_interval)


        

