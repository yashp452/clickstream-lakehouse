"""The one place that builds a Spark session.

Call get_spark() only from jobs/ entry points (and local scripts). Transformation
functions receive DataFrames and never create a session, so they can be tested
with any session, including open-source pyspark in CI.
"""

from __future__ import annotations

import logging
import os
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

logger = logging.getLogger(__name__)


def running_on_databricks() -> bool:
    """True inside Databricks compute (jobs, notebooks), false on a laptop or in CI."""
    return "DATABRICKS_RUNTIME_VERSION" in os.environ


def get_spark() -> SparkSession:
    """Return a Spark session for the current environment.

    On Databricks: the runtime's existing session.
    Elsewhere: Databricks Connect to serverless compute, using the default
    profile in ~/.databrickscfg or DATABRICKS_CONFIG_PROFILE.
    """
    if running_on_databricks():
        from pyspark.sql import SparkSession

        logger.info("Using the Databricks runtime session")
        return SparkSession.builder.getOrCreate()

    # Imported here, not at module level: CI has no databricks-connect, and
    # importing this module must not fail there.
    from databricks.connect import DatabricksSession

    logger.info("Connecting to serverless compute through Databricks Connect")
    return DatabricksSession.builder.serverless().getOrCreate()
