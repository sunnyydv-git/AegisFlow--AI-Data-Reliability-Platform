"""Configuration loading, validation and CLI override behaviour."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pytest

from generator.config import (
    ConfigError,
    apply_overrides,
    build_parser,
    load_config,
)

VALID_YAML = """
dataset:
  customers: 50
  merchants: 10
  devices: 70
  transactions: 500
  login_events: 900
fraud:
  fraud_rate: 0.02
data_quality:
  duplicate_rate: 0.01
time:
  start: "2026-03-01"
  end: "2026-04-01"
output:
  format: "csv"
  directory: "./out"
seed: 7
"""


def write(tmp_path: Path, text: str) -> Path:
    path = tmp_path / "config.yaml"
    path.write_text(text, encoding="utf-8")
    return path


def test_loads_all_sections(tmp_path):
    config = load_config(write(tmp_path, VALID_YAML))
    assert config.dataset.customers == 50
    assert config.dataset.transactions == 500
    assert config.fraud.fraud_rate == 0.02
    assert config.data_quality.duplicate_rate == 0.01
    assert config.time.start == date(2026, 3, 1)
    assert config.output.format == "csv"
    assert config.output.directory == Path("./out")
    assert config.seed == 7


def test_defaults_fill_absent_sections(tmp_path):
    config = load_config(write(tmp_path, "dataset:\n  transactions: 42\n"))
    assert config.dataset.transactions == 42
    # Untouched sections keep their defaults rather than becoming empty.
    assert config.dataset.customers == 1_000
    assert config.seed == 42


def test_missing_file_is_an_error():
    with pytest.raises(ConfigError, match="not found"):
        load_config("does/not/exist.yaml")


def test_unknown_top_level_section_rejected(tmp_path):
    with pytest.raises(ConfigError, match="unknown top-level section"):
        load_config(write(tmp_path, "datset:\n  customers: 5\n"))


def test_unknown_key_rejected(tmp_path):
    """A typo must fail loudly rather than silently disabling a feature."""
    with pytest.raises(ConfigError, match="dupplicate_rate"):
        load_config(write(tmp_path, "data_quality:\n  dupplicate_rate: 0.5\n"))


def test_devices_below_customers_rejected(tmp_path):
    """Every customer needs a device for their transactions to reference."""
    text = "dataset:\n  customers: 100\n  devices: 40\n"
    with pytest.raises(ConfigError, match="must be >= dataset.customers"):
        load_config(write(tmp_path, text))


def test_end_before_start_rejected(tmp_path):
    text = 'time:\n  start: "2026-05-01"\n  end: "2026-01-01"\n'
    with pytest.raises(ConfigError, match="must be after"):
        load_config(write(tmp_path, text))


@pytest.mark.parametrize(
    "text, message",
    [
        ("fraud:\n  fraud_rate: 1.4\n", "fraud_rate must be in"),
        ("data_quality:\n  null_rate: -0.1\n", "null_rate must be in"),
        ('output:\n  format: "avro"\n', "output.format must be one of"),
        ("runtime:\n  chunk_size: 0\n", "chunk_size must be >= 1"),
        ("dataset:\n  transactions: -5\n", "must be >= 0"),
    ],
)
def test_out_of_range_values_rejected(tmp_path, text, message):
    with pytest.raises(ConfigError, match=message):
        load_config(write(tmp_path, text))


def test_unknown_scenario_name_rejected(tmp_path):
    text = "fraud:\n  scenario_weights:\n    TIME_TRAVEL: 1.0\n"
    with pytest.raises(ConfigError, match="unknown scenario"):
        load_config(write(tmp_path, text))


def test_malformed_date_rejected(tmp_path):
    with pytest.raises(ConfigError, match="ISO date"):
        load_config(write(tmp_path, 'time:\n  start: "01-01-2026"\n'))


# --------------------------------------------------------------------------
# CLI
# --------------------------------------------------------------------------

def parse(argv: list[str]):
    return build_parser().parse_args(argv)


def test_cli_overrides_individual_values(tmp_path):
    config = load_config(write(tmp_path, VALID_YAML))
    updated = apply_overrides(
        config, parse(["--seed", "99", "--transactions", "1234", "--format", "parquet"])
    )
    assert updated.seed == 99
    assert updated.dataset.transactions == 1234
    assert updated.output.format == "parquet"
    # Unmentioned values survive.
    assert updated.dataset.customers == 50


def test_scale_preserves_dataset_ratios(tmp_path):
    """--scale must grow customers too, or profiles collapse.

    A million transactions spread over the default thousand customers would
    give each of them a thousand payments, destroying the shape every
    behavioural profile depends on.
    """
    config = load_config(write(tmp_path, VALID_YAML))
    scaled = apply_overrides(config, parse(["--scale", "5000"]))

    factor = 5000 / 500
    assert scaled.dataset.transactions == 5000
    assert scaled.dataset.customers == 50 * factor
    assert scaled.dataset.merchants == 10 * factor
    assert scaled.dataset.devices >= scaled.dataset.customers


def test_explicit_override_wins_over_scale(tmp_path):
    config = load_config(write(tmp_path, VALID_YAML))
    scaled = apply_overrides(
        config, parse(["--scale", "5000", "--customers", "77"])
    )
    assert scaled.dataset.transactions == 5000
    assert scaled.dataset.customers == 77


def test_boolean_flags(tmp_path):
    config = load_config(write(tmp_path, VALID_YAML))
    updated = apply_overrides(
        config, parse(["--no-data-quality", "--no-validate", "--no-partition", "--quiet"])
    )
    assert updated.data_quality.enabled is False
    assert updated.runtime.validate is False
    assert updated.output.partitioned is False
    assert updated.runtime.progress is False


def test_cli_override_is_revalidated(tmp_path):
    """Overrides go through the same validation as file values."""
    config = load_config(write(tmp_path, VALID_YAML))
    with pytest.raises(ConfigError, match="fraud_rate"):
        apply_overrides(config, parse(["--fraud-rate", "2.0"]))


def test_shipped_configs_are_valid():
    """The configs in the repo must actually load."""
    for name in ("config.yaml", "dev.yaml"):
        config_path = Path(__file__).resolve().parents[1] / "generator" / "config" / name
        config = load_config(config_path)
        assert config.dataset.transactions > 0
