import pandas as pd
import pytest

from src.exporter import Traffic_Data_Exporter
from src.generator import Traffic_data_generator
from src.config import Simulation_Config


# Fixtures

@pytest.fixture
def exporter(tmp_path):
    return Traffic_Data_Exporter(output_dir=tmp_path)


@pytest.fixture
def events():
    generator = Traffic_data_generator(
        config=Simulation_Config(random_seed=42)
    )

    return [
        generator.generate_one_event()
        for _ in range(5)
    ]


#Check if CSV file is created

def test_export_creates_file(exporter, events):
    file_path = exporter.export_to_csv(events)

    assert file_path.exists()
    assert file_path.suffix == ".csv"


#Check exported data

def test_export_data_correctly(exporter, events):
    file_path = exporter.export_to_csv(events)

    df = pd.read_csv(file_path)

    assert len(df) == 5

    expected_columns = [
        "event_id",
        "timestamp",
        "road",
        "vehicle_id",
        "vehicle_type",
        "speed"
    ]

    assert list(df.columns) == expected_columns


#Check appending data to existing file

def test_append_data(exporter, events):
    exporter.export_to_csv(events[:2])
    file_path = exporter.export_to_csv(events[2:])

    df = pd.read_csv(file_path)

    assert len(df) == 5
    assert df["event_id"].is_unique


#Check empty events

def test_export_empty_events(exporter):
    with pytest.raises(ValueError, match="No events to export"):
        exporter.export_to_csv([])
        
    
       
