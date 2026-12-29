"""Entry point: platform smoke test.

Proves the deployment chain works before real logic depends on it: the wheel
installs, job parameters arrive, the right session is chosen, and a Delta table
and a volume can both be written and read back. Keep it as a permanent check to
run after any runtime upgrade.

Local run (dev target, through Databricks Connect):
    uv run clickstream-smoke --catalog=workspace --schema_prefix=dev_
"""

from __future__ import annotations

import argparse
import logging
import os
import platform
from collections.abc import Sequence

from clickstream.config import LAYERS, PipelineConfig
from clickstream.spark_session import get_spark, running_on_databricks

logger = logging.getLogger(__name__)

_ROWS = [(1, "view"), (2, "cart"), (3, "purchase")]
_SCHEMA = "id INT, label STRING"


class SmokeTestError(RuntimeError):
    """A smoke check failed."""


def _check(condition: bool, message: str) -> None:
    if not condition:
        raise SmokeTestError(message)
    logger.info("PASS %s", message)


def _parse_bool(value: str) -> bool:
    if value not in ("true", "false"):
        raise argparse.ArgumentTypeError(f"expected true or false, got {value!r}")
    return value == "true"


def main(argv: Sequence[str] | None = None) -> None:
    """Run every smoke check; raise SmokeTestError on the first failure."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")

    # The smoke test's own flag is parsed first; everything else is pipeline config.
    own = argparse.ArgumentParser(prog="clickstream-smoke", allow_abbrev=False)
    own.add_argument("--expect_databricks", type=_parse_bool, default=False)
    args, rest = own.parse_known_args(argv)
    config = PipelineConfig.from_args(rest)

    # Check 2: parameters arrived. Shows dev_ prefixes in a dev run.
    logger.info("Resolved schemas: %s", [config.schema(layer) for layer in LAYERS])

    # Check 3: environment detection matches where we actually are.
    _check(
        running_on_databricks() == args.expect_databricks,
        f"running_on_databricks() is {args.expect_databricks} "
        f"(DATABRICKS_RUNTIME_VERSION={os.environ.get('DATABRICKS_RUNTIME_VERSION')!r})",
    )

    spark = get_spark()

    # Check 4: versions, compared by eye with the laptop (Python 3.12, Spark 4.2).
    logger.info("Python %s, Spark %s", platform.python_version(), spark.version)

    df = spark.createDataFrame(_ROWS, _SCHEMA)

    # Check 5: Delta table round trip.
    table = config.table("ops", "_smoke_test")
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(table)
    table_count = spark.read.table(table).count()
    _check(table_count == len(_ROWS), f"table {table} round trip ({table_count} rows)")

    # Check 6: volume round trip, the path Auto Loader will read in phase 3.
    path = f"{config.volume_path('landing')}/_smoke"
    df.write.mode("overwrite").json(path)
    file_count = spark.read.schema(_SCHEMA).json(path).count()
    _check(file_count == len(_ROWS), f"volume path {path} round trip ({file_count} rows)")

    logger.info("Smoke test passed")


if __name__ == "__main__":
    main()
