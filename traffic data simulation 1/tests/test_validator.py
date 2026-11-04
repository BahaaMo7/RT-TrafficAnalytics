import pytest
import pandas as pd

from src.validator import DataValidator
from src.generator import Traffic_data_generator
from src.config import Simulation_Config

#create validator for testing
@pytest.fixture
def validator():
    config=Simulation_Config(random_seed=42)
    return DataValidator(config=config)

@pytest.fixture
def valid_event():
    generator=Traffic_data_generator(config=Simulation_Config(random_seed=42))
    return generator.generate_one_event()
    

#test valid event
def test_valid_event(validator,valid_event):
    is_valid,errors=validator.validate_event(valid_event)

    assert is_valid is True
    assert errors==[]

#test missing field
def test_missing_field(validator, valid_event):
    event = valid_event.copy()
    del event["speed"]

    is_valid, errors = validator.validate_event(event)

    assert is_valid is False
    assert "Missing field: speed" in errors


#test invalid road
def test_invalid_road(validator, valid_event):
    event = valid_event.copy()
    event["road"] = "Road_X"

    is_valid, errors = validator.validate_event(event)

    assert is_valid is False
    assert "Invalid road" in errors


#test invalid vehicle type
def test_invalid_vehicle_type(validator, valid_event):
    event = valid_event.copy()
    event["vehicle_type"] = "Plane"

    is_valid, errors = validator.validate_event(event)

    assert is_valid is False
    assert "Invalid vehicle type" in errors


#test invalid speed
def test_invalid_speed(validator, valid_event):
    event = valid_event.copy()
    event["speed"] = 250

    is_valid, errors = validator.validate_event(event)

    assert is_valid is False
    assert "Invalid speed" in errors
    
#test invalid timestamp
def test_invalid_timestamp(validator,valid_event):
    event = valid_event.copy()
    event["timestamp"] = "wrong-date"

    is_valid, errors = validator.validate_event(event)

    assert is_valid is False
    assert "Invalid timestamp" in errors


#test duplicate event ID
def test_duplicate_event_id(validator, valid_event):
    first_result = validator.validate_event(valid_event)
    second_result = validator.validate_event(valid_event)

    assert first_result[0] is True
    assert second_result[0] is False
    assert "Duplicate event_id" in second_result[1]


#test valid DataFrame
def test_valid_dataframe(validator, valid_event):
    df = pd.DataFrame([valid_event])

    is_valid, errors = validator.validate_dataframe(df)

    assert is_valid is True
    assert errors == []


#test empty DataFrame
def test_empty_dataframe(validator):
    df = pd.DataFrame()

    is_valid, errors = validator.validate_dataframe(df)

    assert is_valid is False
    assert "DataFrame is empty" in errors


# test invalid DataFrame input
def test_invalid_dataframe_input(validator):
    data = [1, 2, 3]

    is_valid, errors = validator.validate_dataframe(data)

    assert is_valid is False
    assert "Input must be a DataFrame" in errors


# test DataFrame with invalid data
def test_dataframe_with_invalid_data(validator, valid_event):
    event = valid_event.copy()
    event["speed"] = 250

    df = pd.DataFrame([event])

    is_valid, errors = validator.validate_dataframe(df)

    assert is_valid is False
    assert "Event 0: Invalid speed" in errors


    
    
            