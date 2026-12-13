"""Job entry point (``main`` in ``[project.scripts]``), run by the wheel task."""

import argparse
import logging
from collections.abc import Sequence

from pyspark.sql import SparkSession

from .config import get_settings
from .logging_setup import configure_logging
from .transforms import SAMPLE_TRIPS_TABLE, valid_trips

logger = logging.getLogger(__name__)


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    """Read job parameters (set in resources/*.job.yml)."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--catalog", required=True)
    parser.add_argument("--schema", required=True)
    parser.add_argument("--source-table", default=SAMPLE_TRIPS_TABLE)
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> None:
    """Count valid trips in the source table."""
    args = parse_args(argv)
    configure_logging(get_settings().log_level)

    spark = SparkSession.builder.getOrCreate()
    spark.catalog.setCurrentCatalog(args.catalog)
    spark.catalog.setCurrentDatabase(args.schema)

    trips = valid_trips(spark.read.table(args.source_table))
    logger.info("Valid trips in %s: %d", args.source_table, trips.count())


if __name__ == "__main__":
    main()
