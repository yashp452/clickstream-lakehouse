"""Tests for PipelineConfig. Pure Python, no Spark needed."""

from __future__ import annotations

import dataclasses
from datetime import date

import pytest

from clickstream.config import PipelineConfig


def test_defaults_match_design_doc() -> None:
    config = PipelineConfig(catalog="workspace")
    assert config.schema_prefix == ""
    assert config.lookback_days == 3
    assert config.session_gap_minutes == 30
    assert config.srm_p_threshold == 0.001


def test_from_args_parses_types() -> None:
    config = PipelineConfig.from_args(
        ["--catalog=workspace", "--run_date=2019-10-05", "--lookback_days=5", "--alpha=0.01"]
    )
    assert config.run_date == date(2019, 10, 5)
    assert config.lookback_days == 5
    assert config.alpha == 0.01


def test_from_args_keeps_defaults_for_missing_params() -> None:
    config = PipelineConfig.from_args(["--catalog=workspace"])
    assert config.session_gap_minutes == 30


def test_from_args_accepts_empty_prefix() -> None:
    # Prod passes --schema_prefix= (empty); it must not be treated as missing.
    config = PipelineConfig.from_args(["--catalog=workspace", "--schema_prefix="])
    assert config.schema_prefix == ""
    assert config.schema("silver") == "clickstream_silver"


def test_from_args_requires_catalog() -> None:
    with pytest.raises(SystemExit):
        PipelineConfig.from_args([])


def test_from_args_rejects_unknown_param() -> None:
    # A typo in a job parameter must fail, not silently fall back to a default.
    with pytest.raises(SystemExit):
        PipelineConfig.from_args(["--catalog=workspace", "--lookbak_days=5"])


def test_from_args_rejects_wrong_type() -> None:
    with pytest.raises(SystemExit):
        PipelineConfig.from_args(["--catalog=workspace", "--lookback_days=three"])


@pytest.mark.parametrize(
    "overrides",
    [
        {"lookback_days": -1},
        {"session_gap_minutes": 0},
        {"quarantine_warn_rate": 0.3, "quarantine_fail_rate": 0.2},
        {"alpha": 1.0},
        {"srm_p_threshold": 0.0},
        {"catalog": "Workspace"},
        {"catalog": "workspace; drop table x"},
        {"schema_prefix": "dev-"},
    ],
)
def test_invalid_values_raise(overrides: dict[str, object]) -> None:
    params = {"catalog": "workspace", **overrides}
    with pytest.raises(ValueError):
        PipelineConfig(**params)


def test_config_is_immutable() -> None:
    config = PipelineConfig(catalog="workspace")
    with pytest.raises(dataclasses.FrozenInstanceError):
        config.lookback_days = 10  # type: ignore[misc]


def test_names_without_prefix() -> None:
    config = PipelineConfig(catalog="workspace")
    assert config.table("silver", "events") == "workspace.clickstream_silver.events"
    assert config.volume_path("landing") == "/Volumes/workspace/clickstream_raw/landing"


def test_names_with_dev_prefix() -> None:
    config = PipelineConfig(catalog="workspace", schema_prefix="dev_")
    assert config.table("ops", "run_log") == "workspace.dev_clickstream_ops.run_log"
    assert config.volume_path("checkpoints") == "/Volumes/workspace/dev_clickstream_raw/checkpoints"


def test_unknown_layer_raises() -> None:
    with pytest.raises(ValueError):
        PipelineConfig(catalog="workspace").table("platinum", "events")


def test_invalid_table_name_raises() -> None:
    with pytest.raises(ValueError):
        PipelineConfig(catalog="workspace").table("silver", "events; drop")
