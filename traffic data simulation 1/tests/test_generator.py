import pandas as pd
import pytest

from src.generator import Traffic_data_generator
from src.config import(
    Simulation_Config,
    ROADS,
    VEHICLE_TYPES
)

#create a generator for testing
@pytest.fixture
def generator():
    config=Simulation_Config( random_seed=42)
    return Traffic_data_generator(config=config)

#generate one event
def test_generate_one_event(generator):
    event=generator.generate_one_event()
    assert isinstance(event, dict)
    assert len(event)>0

#check required fields
def test_generate_event_fields(generator):
    event=generator.generate_one_event()
    required_fields={
        "event_id",
        "timestamp",
        "road",
        "vehicle_id",
        "vehicle_type",
        "speed"
    }
    assert required_fields.issubset(event.keys())

#check unique event_id
def test_unique_event_id(generator):
    events=[generator.generate_one_event() for _ in range(100)]
    event_ids=[event["event_id"] for event in events]
    assert len(event_ids)==len(set(event_ids))

#check generated data
def test_generate_data(generator):
    events=[generator.generate_one_event() for _ in range(100)]
    df=pd.DataFrame(events)

    expected_columns=[
        "event_id",
        "timestamp",
        "road",
        "vehicle_id",
        "vehicle_type",
        "speed"
    ]
    assert all(col in df.columns for col in expected_columns)

    assert df["speed"].between(generator.config.min_speed_limit, generator.config.max_speed_limit).all()

    assert df["road"].isin(ROADS).all()

    assert df["vehicle_type"].isin(VEHICLE_TYPES).all()

    timestamps=pd.to_datetime(df["timestamp"], errors="coerce")
    assert timestamps.notnull().all()

#check streaming
def test_streaming(generator,monkeypatch):

    monkeypatch.setattr("src.generator.time.sleep", lambda seconds: None)
    stream=generator.generate_events()
    events=[next(stream) for _ in range(3)]
    assert len(events)==3
    assert all(isinstance(event, dict) for event in events)
    event_ids=[event["event_id"] for event in events]
    assert len(event_ids)==len(set(event_ids))






                      

    