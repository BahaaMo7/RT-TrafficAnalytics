# Traffic Data Simulation

## Project Overview

This project simulates realistic traffic data by continuously generating vehicle events under different traffic scenarios.

The generated data is validated and prepared for downstream processing as part of a Data Engineering pipeline.

## My Contribution

**Traffic Data Generation \& Simulation**

My responsibilities include:

- Designing the traffic simulation configuration.
- Generating a fleet of vehicles with unique vehicle IDs and different vehicle types.
- Simulating different traffic scenarios.
- Continuously generating traffic events.
- Validating generated data to ensure data quality.
- Exporting generated events to CSV files.
- Preparing the data for integration with a streaming platform.

## Traffic Scenarios

The simulation supports four traffic scenarios:

| Scenario | Description |
| --- | --- |
| Normal | Represents normal traffic flow. |
| Increasing Traffic | Represents gradually increasing traffic. |
| Heavy Traffic | Represents high traffic density. |
| Clearing | Represents decreasing traffic congestion. |

## Data Schema

Each generated event contains the following fields:

| Field | Description |
| --- | --- |
| event\_id | Unique identifier for each event. |
| timestamp | UTC timestamp of the event. |
| vehicle\_id | Unique identifier for the vehicle. |
| road | Road where the vehicle is detected. |
| vehicle\_type | Type of vehicle. |
| speed | Vehicle speed. |

### Example Event

``` json
{
  "event_id": "event-001",
  "timestamp": "2026-11-01T10:00:00Z",
  "vehicle_id": "VEH_0005",
  "road": "Road_A",
  "vehicle_type": "Car",
  "speed": 75.5
}
```

## Technologies Used

- Python
- Pandas
- Random
- UUID
- Pytest

## Project Structure

``` text
traffic-data-simulation/
│
├── data/
│
├── src/
│   ├── config.py
│   ├── generator.py
│   ├── validator.py
│   └── exporter.py
│
├── tests/
│   ├── test_generator.py
│   ├── test_validator.py
│   └── test_exporter.py
│
└── main.py
```

## How to Run

### 1\. Clone the repository

``` bash
git clone REPOSITORY_URL
```

### 2\. Install dependencies

``` bash
pip install pandas pytest
```

### 3\. Run the simulation

``` bash
python main.py
```

The simulation continuously generates traffic events until the user stops it using `Ctrl + C`.

Generated events are validated and exported to:

``` text
data/traffic_events.csv
```

New events are appended to the existing CSV file.

## Testing

Run all tests using:

``` bash
python -m pytest -v
```

## Future Integration

The generated traffic events are designed to be integrated with Apache Kafka for real-time streaming and downstream processing.

Kafka integration is a planned next step.