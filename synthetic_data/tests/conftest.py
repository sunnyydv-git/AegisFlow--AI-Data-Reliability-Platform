"""Shared fixtures.

Full generation runs are session-scoped: they are the expensive part of the
suite, and every end-to-end assertion can share one run rather than
regenerating. Tests that need a *different* configuration build their own.
"""

from __future__ import annotations

from dataclasses import replace
from pathlib import Path

import pandas as pd
import pytest

from generator.config import (
    Config,
    DataQualityConfig,
    DatasetConfig,
    FraudConfig,
    OutputConfig,
    RuntimeConfig,
    TimeConfig,
)
from generator.main import run


def make_config(directory: Path, **overrides) -> Config:
    """A small but behaviourally complete configuration.

    Sized so that customers accumulate enough transaction history for the
    behavioural detector to have a baseline (roughly 25 transactions each),
    which a naive small config would not provide.
    """
    settings = dict(
        dataset=DatasetConfig(
            customers=120, merchants=40, devices=190,
            transactions=3_000, login_events=4_000,
        ),
        fraud=FraudConfig(fraud_rate=0.04),
        data_quality=DataQualityConfig(
            enabled=True, duplicate_rate=0.01, null_rate=0.01,
            invalid_rate=0.01, orphan_rate=0.01, late_event_rate=0.01,
        ),
        time=TimeConfig(),
        output=OutputConfig(format="both", directory=directory, partitioned=True),
        runtime=RuntimeConfig(chunk_size=1_000, validate=True, progress=False),
        seed=42,
    )
    settings.update(overrides)
    return Config(**settings)


@pytest.fixture(scope="session")
def generated(tmp_path_factory):
    """One complete generation run, shared by the end-to-end tests."""
    directory = tmp_path_factory.mktemp("aegisflow")
    config = make_config(directory)
    summary = run(config)
    return summary, config


@pytest.fixture(scope="session")
def datasets(generated):
    """Every dataset read back from the written Parquet files."""
    _, config = generated
    return {name: read_dataset(config.output.directory, name) for name in (
        "customers", "merchants", "devices", "transactions",
        "login_events", "fraud_signals",
    )}


def read_dataset(directory: Path, name: str, extension: str = "parquet") -> pd.DataFrame:
    """Read one dataset back from disk, across all its partitions."""
    files = sorted((directory / name).rglob(f"*.{extension}"))
    if not files:
        return pd.DataFrame()
    if extension == "parquet":
        frames = [pd.read_parquet(path) for path in files]
    else:
        frames = [pd.read_csv(path, dtype=str, encoding="utf-8") for path in files]
    return pd.concat(frames, ignore_index=True)
