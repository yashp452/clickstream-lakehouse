"""Unity Catalog objects every target needs: one schema per layer and the raw volumes.

Names come from PipelineConfig, the same code the jobs use to read and write,
so the objects created here always match what the jobs expect. Every statement
is idempotent (IF NOT EXISTS) and nothing is ever dropped. Tables are not
created here; each layer owns its own tables.
"""

from __future__ import annotations

from clickstream.config import LAYERS, PipelineConfig

# Volumes in the raw schema (design doc section 8.1).
RAW_VOLUMES = ("landing", "checkpoints")


def setup_statements(config: PipelineConfig) -> list[str]:
    """SQL statements that ensure all schemas and volumes exist for this target.

    Schemas come first because the volumes live inside the raw schema.
    """
    statements = [
        f"CREATE SCHEMA IF NOT EXISTS `{config.catalog}`.`{config.schema(layer)}` "
        f"COMMENT 'Clickstream lakehouse {layer} layer. Managed by the setup job.'"
        for layer in LAYERS
    ]
    statements += [
        f"CREATE VOLUME IF NOT EXISTS `{config.catalog}`.`{config.schema('raw')}`.`{volume}` "
        f"COMMENT 'Clickstream lakehouse {volume} volume. Managed by the setup job.'"
        for volume in RAW_VOLUMES
    ]
    return statements
