from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
)

TRAFFIC_EVENT_SCHEMA = StructType([
    StructField("event_id", StringType(), False),
    StructField("timestamp", StringType(), False),
    StructField("road", StringType(), False),
    StructField("vehicle_id", StringType(), False),
    StructField("vehicle_type", StringType(), False),
    StructField("speed", DoubleType(), False),
])

VALID_ROADS = (
    "Road_A",
    "Road_B",
    "Road_C",
    "Road_D",
    "Road_E",
    "Road_F",
    "Road_G",
)

VALID_VEHICLE_TYPES = (
    "Car",
    "Truck",
    "Bus",
    "Motorcycle",
    "Bicycle",
)
