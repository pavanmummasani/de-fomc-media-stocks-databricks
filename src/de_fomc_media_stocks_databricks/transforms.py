"""DataFrame transformations shared by jobs and pipelines.

Keep functions pure (DataFrame in, DataFrame out, no table reads or writes)
so tests can run them on small in-memory DataFrames.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

# Sample source, read by both the job (main.py) and the pipeline.
SAMPLE_TRIPS_TABLE = "samples.nyctaxi.trips"


def valid_trips(trips: DataFrame) -> DataFrame:
    """Keep taxi trips with a positive distance and fare."""
    return trips.where((F.col("trip_distance") > 0) & (F.col("fare_amount") > 0))
