"""Tests for the setup statements. Pure Python, no Spark needed."""

from __future__ import annotations

from clickstream.config import PipelineConfig
from clickstream.ops.setup import setup_statements


def test_dev_target_uses_prefixed_names() -> None:
    statements = setup_statements(PipelineConfig(catalog="workspace", schema_prefix="dev_"))
    joined = "\n".join(statements)
    for layer in ("raw", "bronze", "silver", "gold", "ops"):
        assert f"`workspace`.`dev_clickstream_{layer}`" in joined
    assert "`workspace`.`dev_clickstream_raw`.`landing`" in joined
    assert "`workspace`.`dev_clickstream_raw`.`checkpoints`" in joined


def test_prod_target_never_touches_dev_names() -> None:
    statements = setup_statements(PipelineConfig(catalog="workspace"))
    assert not any("dev_" in statement for statement in statements)
    assert any("`workspace`.`clickstream_silver`" in statement for statement in statements)


def test_every_statement_is_idempotent() -> None:
    for statement in setup_statements(PipelineConfig(catalog="workspace")):
        assert "IF NOT EXISTS" in statement
        assert "DROP" not in statement.upper()


def test_schemas_are_created_before_volumes() -> None:
    statements = setup_statements(PipelineConfig(catalog="workspace"))
    kinds = [statement.split()[1] for statement in statements]
    assert kinds == ["SCHEMA"] * 5 + ["VOLUME"] * 2
