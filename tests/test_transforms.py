from pyspark.sql import SparkSession

from de_fomc_media_stocks_databricks.transforms import valid_trips


def test_valid_trips_drops_zero_distance_and_fare(spark: SparkSession) -> None:
    trips = spark.createDataFrame(
        [(1, 2.5, 10.0), (2, 0.0, 5.0), (3, 1.0, 0.0)],
        "trip_id INT, trip_distance DOUBLE, fare_amount DOUBLE",
    )

    result = valid_trips(trips)

    assert [row.trip_id for row in result.collect()] == [1]
