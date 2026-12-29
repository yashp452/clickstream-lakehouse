"""Entry point: ensure the Unity Catalog schemas and volumes exist for a target.

Local run (dev target):
    uv run clickstream-setup --catalog=workspace --schema_prefix=dev_
"""

from __future__ import annotations

import logging
from collections.abc import Sequence

from clickstream.config import PipelineConfig
from clickstream.ops.setup import setup_statements
from clickstream.spark_session import get_spark

logger = logging.getLogger(__name__)


def main(argv: Sequence[str] | None = None) -> None:
    """Parse job parameters, then run every setup statement in order."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")

    config = PipelineConfig.from_args(argv)
    statements = setup_statements(config)
    logger.info("Ensuring %d objects in catalog %s", len(statements), config.catalog)

    spark = get_spark()
    for statement in statements:
        logger.info("Running: %s", statement)
        spark.sql(statement)

    logger.info(
        "Setup complete. Landing volume: %s, checkpoints volume: %s",
        config.volume_path("landing"),
        config.volume_path("checkpoints"),
    )


if __name__ == "__main__":
    main()
