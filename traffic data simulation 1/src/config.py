from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Dict, List, Optional


VEHICLE_TYPES = (
    "Car",
    "Truck",
    "Bus",
    "Motorcycle",
    "Bicycle"
)

ROADS = (
    "Road_A",
    "Road_B",
    "Road_C",
    "Road_D",
    "Road_E",
    "Road_F",
    "Road_G"
)

SCENARIOS = (
    "normal",
    "increasing_traffic",
    "heavy_traffic",
    "clearing"
)


@dataclass
class Scenarios:
    scenario: str
    speed_mean: float
    speed_min: float
    speed_max: float
    interval_sec: float
    vehicle_weights: Dict[str, float]


DEFAULT_SCENARIOS: Dict[str, Scenarios] = {

    "normal": Scenarios(
        scenario="normal",
        speed_mean=77.5,
        speed_min=65.0,
        speed_max=110.0,
        interval_sec=3.5,
        vehicle_weights={
            "Car": 0.6,
            "Truck": 0.2,
            "Bus": 0.1,
            "Motorcycle": 0.05,
            "Bicycle": 0.05
        }
    ),

    "increasing_traffic": Scenarios(
        scenario="increasing_traffic",
        speed_mean=45.0,
        speed_min=35.0,
        speed_max=55.0,
        interval_sec=2.0,
        vehicle_weights={
            "Car": 0.5,
            "Truck": 0.25,
            "Bus": 0.15,
            "Motorcycle": 0.05,
            "Bicycle": 0.05
        }
    ),

    "heavy_traffic": Scenarios(
        scenario="heavy_traffic",
        speed_mean=15.0,
        speed_min=8.0,
        speed_max=22.0,
        interval_sec=0.8,
        vehicle_weights={
            "Car": 0.4,
            "Truck": 0.3,
            "Bus": 0.2,
            "Motorcycle": 0.05,
            "Bicycle": 0.05
        }
    ),

    "clearing": Scenarios(
        scenario="clearing",
        speed_mean=60.0,
        speed_min=45.0,
        speed_max=75.0,
        interval_sec=2.5,
        vehicle_weights={
            "Car": 0.7,
            "Truck": 0.1,
            "Bus": 0.1,
            "Motorcycle": 0.05,
            "Bicycle": 0.05
        }
    )
}


@dataclass
class Simulation_Config:

    records: int = 5000

    roads: Optional[List[str]] = None

    start_time: Optional[datetime] = None

    random_seed: Optional[int] = 42

    include_scenario: bool = True

    # Number of events before changing the scenario
    events_per_scenario: int = 100

    min_speed_limit: float = 0.0

    max_speed_limit: float = 200.0

    vehicle_num: int = 150

    # Random variation added to event interval
    min_interval_jitter: float = 0.1

    max_interval_jitter: float = 0.5

    # Probability of selecting a vehicle from the existing fleet
    fleet_vehicle_probability: float = 0.97

    def __post_init__(self):

        if self.roads is None:
            self.roads = list(ROADS)

        if self.events_per_scenario <= 0:
            raise ValueError("events_per_scenario must be positive")

    def get_start_time_utc(self) -> datetime:

        if self.start_time is None:
            return datetime.now(timezone.utc)

        if self.start_time.tzinfo is None:
            return self.start_time.replace(tzinfo=timezone.utc)

        return self.start_time.astimezone(timezone.utc)