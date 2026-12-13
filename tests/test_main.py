import pytest
from pyspark.sql import SparkSession

from de_fomc_media_stocks_databricks.main import main

pytestmark = pytest.mark.usefixtures("isolated_settings", "restore_root_logger")


def test_main_counts_valid_trips(
    spark: SparkSession, capsys: pytest.CaptureFixture[str]
) -> None:
    spark.createDataFrame(
        [(2.5, 10.0), (0.0, 5.0)], "trip_distance DOUBLE, fare_amount DOUBLE"
    ).createOrReplaceTempView("test_trips")

    main(
        [
            "--catalog",
            spark.catalog.currentCatalog(),
            "--schema",
            spark.catalog.currentDatabase(),
            "--source-table",
            "test_trips",
        ]
    )

    assert "Valid trips in test_trips: 1" in capsys.readouterr().err


def test_main_requires_catalog_and_schema() -> None:
    with pytest.raises(SystemExit):
        main([])
