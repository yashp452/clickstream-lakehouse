"""Typed pipeline configuration, loaded once per job run from job parameters.

Per-environment values (catalog, schema prefix) come from bundle variables and
are passed in as job parameters. Logic parameters have defaults that match
docs/design.md and can be overridden per run. Transformation functions should
receive only the individual values they need, not the whole config.
"""

from __future__ import annotations

import argparse
import dataclasses
import re
import typing
from collections.abc import Sequence
from datetime import UTC, date, datetime

LAYERS = ("raw", "bronze", "silver", "gold", "ops")

_IDENTIFIER = re.compile(r"^[a-z0-9_]+$")
_PREFIX = re.compile(r"^[a-z0-9_]*$")

# How each field type is parsed from a command-line string.
_PARSERS: dict[type, typing.Callable[[str], object]] = {
    str: str,
    int: int,
    float: float,
    date: date.fromisoformat,
}


def _today_utc() -> date:
    return datetime.now(UTC).date()


@dataclasses.dataclass(frozen=True)
class PipelineConfig:
    """All settings for one job run. Immutable once built."""

    # Environment (from bundle variables).
    catalog: str
    schema_prefix: str = ""

    # Run scope. Jobs pass run_date explicitly so a rerun is reproducible;
    # the default is only a convenience for local runs.
    run_date: date = dataclasses.field(default_factory=_today_utc)

    # Time semantics and sessions (design doc sections 4.1, 5, 6.4).
    lookback_days: int = 3
    session_gap_minutes: int = 30
    clock_skew_tolerance_minutes: int = 5
    long_session_hours: int = 12

    # Retention (section 4.3).
    retention_warmup_days: int = 7

    # Data quality thresholds (section 6.5). Starting points, to be tuned.
    quarantine_warn_rate: float = 0.02
    quarantine_fail_rate: float = 0.20

    # Experiments (section 4.5).
    alpha: float = 0.05
    srm_p_threshold: float = 0.001

    def __post_init__(self) -> None:
        errors: list[str] = []

        if not _IDENTIFIER.match(self.catalog):
            errors.append(f"catalog must match {_IDENTIFIER.pattern}, got {self.catalog!r}")
        if not _PREFIX.match(self.schema_prefix):
            errors.append(
                f"schema_prefix must match {_PREFIX.pattern}, got {self.schema_prefix!r}"
            )

        if self.lookback_days < 0:
            errors.append(f"lookback_days must be >= 0, got {self.lookback_days}")
        if self.session_gap_minutes <= 0:
            errors.append(f"session_gap_minutes must be > 0, got {self.session_gap_minutes}")
        if self.clock_skew_tolerance_minutes < 0:
            errors.append(
                "clock_skew_tolerance_minutes must be >= 0, "
                f"got {self.clock_skew_tolerance_minutes}"
            )
        if self.long_session_hours <= 0:
            errors.append(f"long_session_hours must be > 0, got {self.long_session_hours}")
        if self.retention_warmup_days < 0:
            errors.append(
                f"retention_warmup_days must be >= 0, got {self.retention_warmup_days}"
            )

        if not 0 < self.quarantine_warn_rate < self.quarantine_fail_rate <= 1:
            errors.append(
                "expected 0 < quarantine_warn_rate < quarantine_fail_rate <= 1, got "
                f"{self.quarantine_warn_rate} and {self.quarantine_fail_rate}"
            )
        if not 0 < self.alpha < 1:
            errors.append(f"alpha must be in (0, 1), got {self.alpha}")
        if not 0 < self.srm_p_threshold < 1:
            errors.append(f"srm_p_threshold must be in (0, 1), got {self.srm_p_threshold}")

        if errors:
            raise ValueError("Invalid pipeline config: " + "; ".join(errors))

    def schema(self, layer: str) -> str:
        """Schema name for a layer, with the target's prefix applied."""
        if layer not in LAYERS:
            raise ValueError(f"Unknown layer {layer!r}, expected one of {LAYERS}")
        return f"{self.schema_prefix}clickstream_{layer}"

    def table(self, layer: str, name: str) -> str:
        """Fully qualified table name, for example workspace.dev_clickstream_silver.events."""
        if not _IDENTIFIER.match(name):
            raise ValueError(f"table name must match {_IDENTIFIER.pattern}, got {name!r}")
        return f"{self.catalog}.{self.schema(layer)}.{name}"

    def volume_path(self, volume: str) -> str:
        """Path of a volume in the raw schema, for example /Volumes/workspace/dev_clickstream_raw/landing."""
        if not _IDENTIFIER.match(volume):
            raise ValueError(f"volume name must match {_IDENTIFIER.pattern}, got {volume!r}")
        return f"/Volumes/{self.catalog}/{self.schema('raw')}/{volume}"

    @classmethod
    def from_args(cls, argv: Sequence[str] | None = None) -> PipelineConfig:
        """Build a config from command-line style job parameters (--name=value).

        The parser is generated from the dataclass fields, so a new field is
        accepted as a parameter automatically. Unknown parameters are an error.
        """
        hints = typing.get_type_hints(cls)
        parser = argparse.ArgumentParser(prog="clickstream", allow_abbrev=False)
        for field in dataclasses.fields(cls):
            required = (
                field.default is dataclasses.MISSING
                and field.default_factory is dataclasses.MISSING
            )
            parser.add_argument(
                f"--{field.name}",
                type=_PARSERS[hints[field.name]],
                required=required,
                default=None,
            )
        parsed = vars(parser.parse_args(argv))
        # Leave out parameters that were not given so dataclass defaults apply.
        return cls(**{name: value for name, value in parsed.items() if value is not None})
