"""Sample pipeline table. Add one file per table (or a few related tables).

Keep the logic in the ``de_fomc_media_stocks_databricks`` package, where tests can reach it;
this file only names the table and its source.
"""

import pyspark.pipelines as dp
from pyspark.sql import DataFrame, SparkSession

from de_fomc_media_stocks_databricks.transforms import SAMPLE_TRIPS_TABLE, valid_trips


@dp.table(comment="NYC taxi trips with a positive distance and fare.")
def sample_valid_trips() -> DataFrame:
    return valid_trips(SparkSession.active().read.table(SAMPLE_TRIPS_TABLE))
