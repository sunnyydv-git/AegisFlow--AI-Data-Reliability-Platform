"""Configuration loading, validation and CLI overrides.

Config is parsed into frozen dataclasses rather than passed around as a raw
dict. The cost is a little boilerplate; the benefit is that a typo like
``dupplicate_rate`` fails immediately with a clear message instead of silently
disabling duplicate injection and leaving you to wonder why the pipeline has no
duplicates to find.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass, field, replace
from datetime import date, datetime
from pathlib import Path
from typing import Any

import yaml

from generator.utils.random_utils import to_epoch_seconds

VALID_FORMATS = ("parquet", "csv", "both")


class ConfigError(ValueError):
    """Raised when a configuration file is structurally or semantically wrong."""


@dataclass(frozen=True)
class DatasetConfig:
    customers: int = 1_000
    merchants: int = 200
    devices: int = 1_500
    transactions: int = 10_000
    login_events: int = 20_000


@dataclass(frozen=True)
class FraudConfig:
    #: Share of transactions belonging to an injected fraud scenario.
    fraud_rate: float = 0.01
    #: Relative frequency of each scenario. Normalised at use.
    scenario_weights: dict[str, float] = field(
        default_factory=lambda: {
            "CARD_TESTING": 0.30,
            "ACCOUNT_TAKEOVER": 0.20,
            "IMPOSSIBLE_TRAVEL": 0.15,
            "SPENDING_SPIKE": 0.20,
            "MERCHANT_ANOMALY": 0.15,
        }
    )


@dataclass(frozen=True)
class DataQualityConfig:
    enabled: bool = True
    duplicate_rate: float = 0.002
    null_rate: float = 0.003
    invalid_rate: float = 0.001
    orphan_rate: float = 0.001
    late_event_rate: float = 0.002


@dataclass(frozen=True)
class TimeConfig:
    start: date = date(2026, 1, 1)
    end: date = date(2026, 9, 1)

    @property
    def start_epoch(self) -> int:
        return to_epoch_seconds(self.start)

    @property
    def end_epoch(self) -> int:
        return to_epoch_seconds(self.end)

    @property
    def span_days(self) -> int:
        return (self.end - self.start).days


@dataclass(frozen=True)
class OutputConfig:
    format: str = "parquet"
    directory: Path = Path("./data")
    #: Hive-partition transactions and login_events by year/month.
    partitioned: bool = True

    @property
    def writes_parquet(self) -> bool:
        return self.format in ("parquet", "both")

    @property
    def writes_csv(self) -> bool:
        return self.format in ("csv", "both")


@dataclass(frozen=True)
class RuntimeConfig:
    #: Rows generated and written per batch. Bounds peak memory independently of
    #: total scale, which is what lets one generator serve 20 and 10M rows.
    chunk_size: int = 500_000
    validate: bool = True
    #: Cap on rows sampled per dataset during validation. Full referential and
    #: uniqueness checks always run; only the expensive row-level scans sample.
    validation_sample: int = 1_000_000
    progress: bool = True


@dataclass(frozen=True)
class Config:
    dataset: DatasetConfig = field(default_factory=DatasetConfig)
    fraud: FraudConfig = field(default_factory=FraudConfig)
    data_quality: DataQualityConfig = field(default_factory=DataQualityConfig)
    time: TimeConfig = field(default_factory=TimeConfig)
    output: OutputConfig = field(default_factory=OutputConfig)
    runtime: RuntimeConfig = field(default_factory=RuntimeConfig)
    seed: int = 42


# --------------------------------------------------------------------------
# Parsing
# --------------------------------------------------------------------------

def _require_mapping(value: Any, name: str) -> dict[str, Any]:
    if value is None:
        return {}
    if not isinstance(value, dict):
        raise ConfigError(f"'{name}' must be a mapping, got {type(value).__name__}")
    return value


def _build(section_cls, raw: dict[str, Any], name: str):
    """Instantiate a config dataclass, rejecting unknown keys."""
    known = {f.name for f in section_cls.__dataclass_fields__.values()}
    unknown = set(raw) - known
    if unknown:
        raise ConfigError(
            f"unknown key(s) in '{name}': {sorted(unknown)}. Valid keys: {sorted(known)}"
        )
    return section_cls(**raw)


def _as_date(value: Any, name: str) -> date:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        try:
            return date.fromisoformat(value)
        except ValueError as exc:
            raise ConfigError(f"'{name}' must be an ISO date (YYYY-MM-DD): {value!r}") from exc
    raise ConfigError(f"'{name}' must be an ISO date (YYYY-MM-DD), got {type(value).__name__}")


def load_config(path: str | Path | None) -> Config:
    """Load configuration from YAML, falling back to defaults for absent sections."""
    if path is None:
        return validate_config(Config())

    config_path = Path(path)
    if not config_path.is_file():
        raise ConfigError(f"config file not found: {config_path}")

    raw = yaml.safe_load(config_path.read_text(encoding="utf-8")) or {}
    if not isinstance(raw, dict):
        raise ConfigError(f"config root must be a mapping, got {type(raw).__name__}")

    known_sections = {"dataset", "fraud", "data_quality", "time", "output", "runtime", "seed"}
    unknown = set(raw) - known_sections
    if unknown:
        raise ConfigError(
            f"unknown top-level section(s): {sorted(unknown)}. Valid: {sorted(known_sections)}"
        )

    time_raw = dict(_require_mapping(raw.get("time"), "time"))
    for key in ("start", "end"):
        if key in time_raw:
            time_raw[key] = _as_date(time_raw[key], f"time.{key}")

    output_raw = dict(_require_mapping(raw.get("output"), "output"))
    if "directory" in output_raw:
        output_raw["directory"] = Path(str(output_raw["directory"]))
    if "format" in output_raw:
        output_raw["format"] = str(output_raw["format"]).lower()

    config = Config(
        dataset=_build(DatasetConfig, _require_mapping(raw.get("dataset"), "dataset"), "dataset"),
        fraud=_build(FraudConfig, _require_mapping(raw.get("fraud"), "fraud"), "fraud"),
        data_quality=_build(
            DataQualityConfig,
            _require_mapping(raw.get("data_quality"), "data_quality"),
            "data_quality",
        ),
        time=_build(TimeConfig, time_raw, "time"),
        output=_build(OutputConfig, output_raw, "output"),
        runtime=_build(RuntimeConfig, _require_mapping(raw.get("runtime"), "runtime"), "runtime"),
        seed=int(raw.get("seed", 42)),
    )
    return validate_config(config)


# --------------------------------------------------------------------------
# Validation
# --------------------------------------------------------------------------

def validate_config(config: Config) -> Config:
    """Check cross-field consistency and return the (possibly repaired) config."""
    problems: list[str] = []
    ds = config.dataset

    for name in ("customers", "merchants", "devices", "transactions", "login_events"):
        value = getattr(ds, name)
        if not isinstance(value, int) or isinstance(value, bool):
            problems.append(f"dataset.{name} must be an integer, got {value!r}")
        elif value < 0:
            problems.append(f"dataset.{name} must be >= 0, got {value}")

    if not problems:
        if ds.customers < 1:
            problems.append("dataset.customers must be at least 1")
        if ds.merchants < 1:
            problems.append("dataset.merchants must be at least 1")
        # Every customer needs at least one device for transactions to reference,
        # so the device target cannot fall below the customer count.
        if ds.devices < ds.customers:
            problems.append(
                f"dataset.devices ({ds.devices}) must be >= dataset.customers "
                f"({ds.customers}): every customer needs at least one device"
            )

    if not 0.0 <= config.fraud.fraud_rate <= 1.0:
        problems.append(f"fraud.fraud_rate must be in [0, 1], got {config.fraud.fraud_rate}")

    weights = config.fraud.scenario_weights
    if not weights:
        problems.append("fraud.scenario_weights must not be empty")
    else:
        from generator.fraud.scenarios import SCENARIO_NAMES

        unknown = set(weights) - set(SCENARIO_NAMES)
        if unknown:
            problems.append(
                f"fraud.scenario_weights has unknown scenario(s): {sorted(unknown)}. "
                f"Valid: {sorted(SCENARIO_NAMES)}"
            )
        if any(w < 0 for w in weights.values()):
            problems.append("fraud.scenario_weights must be non-negative")
        elif sum(weights.values()) <= 0:
            problems.append("fraud.scenario_weights must sum to a positive value")

    dq = config.data_quality
    for name in ("duplicate_rate", "null_rate", "invalid_rate", "orphan_rate", "late_event_rate"):
        value = getattr(dq, name)
        if not isinstance(value, (int, float)) or isinstance(value, bool):
            problems.append(f"data_quality.{name} must be a number, got {value!r}")
        elif not 0.0 <= float(value) <= 1.0:
            problems.append(f"data_quality.{name} must be in [0, 1], got {value}")

    if config.time.end <= config.time.start:
        problems.append(
            f"time.end ({config.time.end}) must be after time.start ({config.time.start})"
        )

    if config.output.format not in VALID_FORMATS:
        problems.append(
            f"output.format must be one of {list(VALID_FORMATS)}, got {config.output.format!r}"
        )

    if config.runtime.chunk_size < 1:
        problems.append(f"runtime.chunk_size must be >= 1, got {config.runtime.chunk_size}")

    if problems:
        raise ConfigError("invalid configuration:\n  - " + "\n  - ".join(problems))

    return config


# --------------------------------------------------------------------------
# CLI
# --------------------------------------------------------------------------

def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m generator.main",
        description="Generate the AegisPay synthetic dataset for the AegisFlow platform.",
    )
    parser.add_argument(
        "--config", default="generator/config/config.yaml",
        help="path to the YAML config file (default: %(default)s)",
    )
    parser.add_argument("--seed", type=int, help="override the master random seed")
    parser.add_argument("--customers", type=int, help="override dataset.customers")
    parser.add_argument("--merchants", type=int, help="override dataset.merchants")
    parser.add_argument("--devices", type=int, help="override dataset.devices")
    parser.add_argument("--transactions", type=int, help="override dataset.transactions")
    parser.add_argument("--login-events", type=int, help="override dataset.login_events")
    parser.add_argument("--scale", type=int, metavar="N",
                        help="set transactions to N and scale every other dataset "
                             "proportionally, preserving the configured ratios")
    parser.add_argument("--fraud-rate", type=float, help="override fraud.fraud_rate")
    parser.add_argument("--format", choices=VALID_FORMATS, help="override output.format")
    parser.add_argument("--output-dir", help="override output.directory")
    parser.add_argument("--chunk-size", type=int, help="override runtime.chunk_size")
    parser.add_argument("--start", help="override time.start (YYYY-MM-DD)")
    parser.add_argument("--end", help="override time.end (YYYY-MM-DD)")
    parser.add_argument("--no-data-quality", action="store_true",
                        help="generate clean data with no injected defects")
    parser.add_argument("--no-validate", action="store_true",
                        help="skip post-generation validation")
    parser.add_argument("--no-partition", action="store_true",
                        help="write flat files instead of year=/month= partitions")
    parser.add_argument("--quiet", action="store_true", help="suppress progress output")
    return parser


def apply_overrides(config: Config, args: argparse.Namespace) -> Config:
    """Layer CLI overrides on top of a loaded config."""
    if args.scale is not None:
        config = replace(config, dataset=_scaled_dataset(config.dataset, args.scale))

    dataset_changes = {
        name: getattr(args, attr)
        for name, attr in (
            ("customers", "customers"), ("merchants", "merchants"),
            ("devices", "devices"), ("transactions", "transactions"),
            ("login_events", "login_events"),
        )
        if getattr(args, attr) is not None
    }
    if dataset_changes:
        config = replace(config, dataset=replace(config.dataset, **dataset_changes))

    if args.fraud_rate is not None:
        config = replace(config, fraud=replace(config.fraud, fraud_rate=args.fraud_rate))

    if args.no_data_quality:
        config = replace(config, data_quality=replace(config.data_quality, enabled=False))

    output_changes: dict[str, Any] = {}
    if args.format is not None:
        output_changes["format"] = args.format
    if args.output_dir is not None:
        output_changes["directory"] = Path(args.output_dir)
    if args.no_partition:
        output_changes["partitioned"] = False
    if output_changes:
        config = replace(config, output=replace(config.output, **output_changes))

    runtime_changes: dict[str, Any] = {}
    if args.chunk_size is not None:
        runtime_changes["chunk_size"] = args.chunk_size
    if args.no_validate:
        runtime_changes["validate"] = False
    if args.quiet:
        runtime_changes["progress"] = False
    if runtime_changes:
        config = replace(config, runtime=replace(config.runtime, **runtime_changes))

    time_changes: dict[str, Any] = {}
    if args.start is not None:
        time_changes["start"] = _as_date(args.start, "--start")
    if args.end is not None:
        time_changes["end"] = _as_date(args.end, "--end")
    if time_changes:
        config = replace(config, time=replace(config.time, **time_changes))

    if args.seed is not None:
        config = replace(config, seed=args.seed)

    return validate_config(config)


def _scaled_dataset(dataset: DatasetConfig, transactions: int) -> DatasetConfig:
    """Scale every dataset to a new transaction count, preserving ratios.

    Keeps ``--scale 1000000`` from producing a million transactions spread over
    only the default 1,000 customers, which would give every customer a
    thousand transactions and destroy the shape of the behavioural profiles.
    """
    if transactions < 1:
        raise ConfigError(f"--scale must be >= 1, got {transactions}")
    factor = transactions / max(dataset.transactions, 1)
    customers = max(1, round(dataset.customers * factor))
    return DatasetConfig(
        customers=customers,
        merchants=max(1, round(dataset.merchants * factor)),
        devices=max(customers, round(dataset.devices * factor)),
        transactions=transactions,
        login_events=max(0, round(dataset.login_events * factor)),
    )
