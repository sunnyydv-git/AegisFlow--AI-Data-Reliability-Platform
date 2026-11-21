"""AegisFlow synthetic data generator -- entry point and orchestration.

Run order matters, and not arbitrarily:

1. **Customers, merchants** -- the dimensions everything references.
2. **Plan fraud scenarios** -- before devices, because an account takeover needs
   an attacker device that has to exist as a real row in the device table.
3. **Devices** -- organic devices plus the ones the scenarios requested.
4. **Materialise fraud scenarios** -- through the same factory as ordinary
   traffic, so a fraudulent row is structurally indistinguishable from a
   legitimate one and only its *behaviour* gives it away.
5. **Stream background transactions** in time order, merging the fraud rows into
   whichever chunk covers their timestamp, so the combined stream is globally
   time-ordered. Login events are generated per chunk, most of them anchored to
   that chunk's transactions. Each chunk is fed to the behavioural detector,
   then has quality defects injected, then is written and released.
6. **Detect fraud signals** from the accumulated clean behavioural view.
7. **Validate** by reading the written files back.

Steps 5-7 are why memory stays flat: nothing but the dimensions and a compact
numeric projection is ever held for the whole run.
"""

from __future__ import annotations

import sys
import time
from dataclasses import dataclass, field

import numpy as np
import pandas as pd

from generator.config import Config, ConfigError, apply_overrides, build_parser, load_config
from generator.fraud import scenarios as fraud_scenarios
from generator.generators import devices as devices_module
from generator.generators import fraud_signals as signals_module
from generator.generators import login_events as logins_module
from generator.generators import transactions as transactions_module
from generator.generators.customers import generate_customers
from generator.generators.merchants import generate_merchants
from generator.output import writers
from generator.quality.injectors import QualityInjector
from generator.utils import random_utils as ru
from generator.validation.validators import ValidationReport, validate_output

DATASETS = (
    "customers", "merchants", "devices", "transactions", "login_events", "fraud_signals",
)


@dataclass
class RunSummary:
    """Everything a caller or a test needs to know about a completed run."""

    config: Config
    rows: dict[str, int] = field(default_factory=dict)
    defects: dict[str, int] = field(default_factory=dict)
    detector: dict = field(default_factory=dict)
    scenario_counts: dict[str, int] = field(default_factory=dict)
    elapsed_seconds: float = 0.0
    report: ValidationReport | None = None

    @property
    def validation_passed(self) -> bool:
        return self.report is None or self.report.passed


def run(config: Config) -> RunSummary:
    """Generate the full dataset for a configuration."""
    started = time.perf_counter()
    progress = _progress_printer(config.runtime.progress)

    writers.prepare_output_directory(config.output.directory, list(DATASETS))

    # -- dimensions ----------------------------------------------------
    progress("customers", f"generating {config.dataset.customers:,}")
    customers, behaviour = generate_customers(config)

    progress("merchants", f"generating {config.dataset.merchants:,}")
    merchants, merchant_index = generate_merchants(config)

    # -- fraud planning, before devices exist --------------------------
    plan = fraud_scenarios.plan_scenarios(config, behaviour)
    progress(
        "fraud plan",
        f"{len(plan):,} scenarios, {len(plan.device_owner):,} attacker devices requested",
    )

    progress("devices", f"generating ~{config.dataset.devices:,}")
    devices, device_index = devices_module.generate_devices(
        config, customers, behaviour, extra_devices=plan.extra_devices
    )

    entities = transactions_module.build_entity_index(
        customers, behaviour, merchants, merchant_index, devices, device_index
    )
    factory = transactions_module.TransactionFactory(config, entities)
    login_factory = logins_module.LoginEventFactory(config, entities)

    # -- identifier widths ---------------------------------------------
    fraud_estimate = int(round(config.dataset.transactions * config.fraud.fraud_rate * 2)) + 16
    transaction_width = ru.id_width_for(config.dataset.transactions + fraud_estimate)
    login_width = ru.id_width_for(config.dataset.login_events + fraud_estimate * 4 + 64)

    # -- fraud scenarios -----------------------------------------------
    engine = fraud_scenarios.ScenarioEngine(config, factory, login_factory, plan)
    scenario_output = engine.materialize(0, transaction_width, login_width)
    fraud_count = len(scenario_output.transactions)
    progress(
        "fraud scenarios",
        f"{fraud_count:,} transactions, {len(scenario_output.logins):,} login events",
    )

    # -- background stream ---------------------------------------------
    background_target = max(0, config.dataset.transactions - fraud_count)
    progress("transactions", f"drawing {background_target:,} background assignments")
    background_customer, background_timestamp = factory.draw_background_assignments(
        background_target
    )

    injector = QualityInjector(
        config, len(customers), len(merchants), len(devices)
    )
    signal_input = signals_module.SignalInput()

    transaction_writer = writers.DatasetWriter(
        "transactions", config.output, config.output.partitioned
    )
    login_writer = writers.DatasetWriter(
        "login_events", config.output, config.output.partitioned
    )

    fraud_timestamps = (
        scenario_output.context["timestamp"] if scenario_output.context
        else np.empty(0, dtype=np.int64)
    )
    login_budget = _LoginBudget(config.dataset.login_events - len(scenario_output.logins))

    # Fraud logins are emitted with the first chunk; they are already ordered
    # and their volume is small relative to the stream.
    if len(scenario_output.logins):
        _emit_logins(
            scenario_output.logins, login_writer, injector, signal_input, entities, customers
        )

    chunk_size = config.runtime.chunk_size
    total_chunks = max(1, -(-max(background_target, 1) // chunk_size))
    written = 0

    for chunk_number, (frame, context) in enumerate(
        transactions_module.iter_background_chunks(
            factory, background_customer, background_timestamp,
            id_start=fraud_count, id_width=transaction_width, chunk_size=chunk_size,
        )
    ):
        id_ordinals = np.arange(
            fraud_count + written, fraud_count + written + len(frame), dtype=np.int64
        )
        written += len(frame)

        # Merge the fraud rows whose timestamps fall inside this chunk's span,
        # so the combined stream stays globally time-ordered.
        frame, context, id_ordinals = _merge_fraud_rows(
            frame, context, id_ordinals, scenario_output, fraud_timestamps,
            is_last=written >= background_target,
        )

        signal_input.add_transactions(
            context, id_ordinals,
            transactions_module._merchant_risk_index(
                entities.merchant_category[context["merchant_index"]]
            ),
        )

        logins = _build_chunk_logins(
            login_factory, factory, context, login_budget, chunk_number, total_chunks,
            login_width,
        )
        if len(logins):
            _emit_logins(logins, login_writer, injector, signal_input, entities, customers)

        output_frame = writers.stringify_timestamps(frame, "transaction_timestamp")
        output_frame = injector.inject_transactions(output_frame, id_ordinals)
        transaction_writer.write(output_frame)

        if total_chunks > 1:
            progress(
                "transactions",
                f"chunk {chunk_number + 1}/{total_chunks} -- "
                f"{transaction_writer.rows_written:,} rows written",
            )

    transaction_writer.close()
    login_writer.close()

    # -- fraud signals -------------------------------------------------
    progress("fraud signals", f"scanning {signal_input.transaction_count:,} transactions")
    signals = signals_module.detect_signals(
        config, signal_input,
        id_width=ru.id_width_for(max(signal_input.transaction_count, 1) * 2),
        transaction_id_width=transaction_width,
    )
    signal_writer = writers.write_dataset("fraud_signals", signals, config.output)
    metrics = signals_module.evaluate_against_ground_truth(
        signals, scenario_output.ground_truth, signal_input.transaction_count
    )
    progress(
        "fraud signals",
        f"{len(signals):,} signals, precision {metrics['precision']:.1%}, "
        f"recall {metrics['recall']:.1%}",
    )

    # -- dimensions to disk --------------------------------------------
    for name, frame in (
        ("customers", customers), ("merchants", merchants), ("devices", devices)
    ):
        writers.write_dataset(name, frame, config.output)

    rows = {
        "customers": len(customers),
        "merchants": len(merchants),
        "devices": len(devices),
        "transactions": transaction_writer.rows_written,
        "login_events": login_writer.rows_written,
        "fraud_signals": signal_writer.rows_written,
    }
    scenario_counts = (
        scenario_output.ground_truth["scenario"].value_counts().to_dict()
        if len(scenario_output.ground_truth) else {}
    )

    summary = RunSummary(
        config=config,
        rows=rows,
        defects=injector.summary(),
        detector=metrics,
        scenario_counts=scenario_counts,
        elapsed_seconds=time.perf_counter() - started,
    )

    if config.runtime.validate:
        progress("validation", "reading output back from disk")
        summary.report = validate_output(
            config, summary.defects, scenario_output.ground_truth, metrics
        )
        summary.elapsed_seconds = time.perf_counter() - started

    return summary


# --------------------------------------------------------------------------
# Helpers
# --------------------------------------------------------------------------

class _LoginBudget:
    """Spreads the login target across transaction chunks.

    Session logins have to be generated alongside the chunk holding the
    transactions they attach to, so the total budget is apportioned per chunk
    rather than produced in one pass.
    """

    def __init__(self, total: int) -> None:
        self.total = max(0, total)
        self.spent = 0

    def take(self, chunk_number: int, total_chunks: int) -> int:
        remaining_chunks = max(1, total_chunks - chunk_number)
        remaining = max(0, self.total - self.spent)
        share = remaining if remaining_chunks == 1 else remaining // remaining_chunks
        self.spent += share
        return share


def _build_chunk_logins(
    login_factory, factory, context, budget, chunk_number, total_chunks, login_width
) -> pd.DataFrame:
    """Generate this chunk's share of login events."""
    allowance = budget.take(chunk_number, total_chunks)
    if allowance <= 0:
        return login_factory.empty()

    session, free, burst = logins_module.split_login_budget(
        allowance, len(context["customer_index"])
    )
    pieces = [
        login_factory.session_logins(context, session, login_width),
        login_factory.free_logins(free, login_width, factory._device_sampler),
        login_factory.failed_bursts(burst, login_width, factory._device_sampler),
    ]
    pieces = [piece for piece in pieces if len(piece)]
    if not pieces:
        return login_factory.empty()
    combined = pd.concat(pieces, ignore_index=True)
    return combined.sort_values("event_timestamp", kind="stable").reset_index(drop=True)


def _emit_logins(logins, writer, injector, signal_input, entities, customers) -> None:
    """Feed logins to the detector, then inject defects and write them.

    Order matters: the detector must see the clean stream, because a login whose
    customer_id was nulled cannot contribute to a failed-attempt burst for
    anybody. Corrupting first would silently weaken detection.
    """
    customer_lookup = pd.Index(entities.customer_ids)
    positions = customer_lookup.get_indexer(logins["customer_id"])
    valid = positions >= 0
    # Convert via an explicit second-resolution cast. Going through
    # `.astype("int64")` alone is resolution-dependent: these columns are
    # datetime64[s], so that yields seconds, and a further division by 1e9
    # silently collapses every timestamp to zero.
    timestamps = (
        pd.to_datetime(logins["event_timestamp"])
        .to_numpy("datetime64[s]")
        .astype("int64")
    )
    signal_input.add_logins(
        positions[valid],
        timestamps[valid],
        (logins["login_status"].to_numpy() == "FAILED")[valid],
    )

    output = writers.stringify_timestamps(logins, "event_timestamp")
    writer.write(injector.inject_logins(output))


def _merge_fraud_rows(
    frame, context, id_ordinals, scenario_output, fraud_timestamps, is_last
):
    """Splice the fraud rows belonging to this chunk into the background chunk."""
    if not scenario_output.context or fraud_timestamps.size == 0 or len(frame) == 0:
        return frame, context, id_ordinals

    lower = int(context["timestamp"][0])
    upper = int(context["timestamp"][-1])
    selected = (fraud_timestamps >= lower) & (
        (fraud_timestamps <= upper) if not is_last else np.True_
    )
    # The final chunk absorbs any fraud row past the last background timestamp
    # so nothing is silently dropped.
    if is_last:
        selected = fraud_timestamps >= lower
    if not selected.any():
        return frame, context, id_ordinals

    fraud_frame = scenario_output.transactions.loc[selected].reset_index(drop=True)
    fraud_ordinals = np.flatnonzero(selected).astype(np.int64)

    combined_frame = pd.concat([frame, fraud_frame], ignore_index=True)
    combined_context = {
        key: np.concatenate([context[key], scenario_output.context[key][selected]])
        for key in context
        if key in scenario_output.context
    }
    combined_ordinals = np.concatenate([id_ordinals, fraud_ordinals])

    order = np.argsort(combined_context["timestamp"], kind="stable")
    combined_frame = combined_frame.iloc[order].reset_index(drop=True)
    combined_context = {key: value[order] for key, value in combined_context.items()}
    return combined_frame, combined_context, combined_ordinals[order]


def _progress_printer(enabled: bool):
    def emit(stage: str, message: str) -> None:
        if enabled:
            print(f"  [{stage}] {message}", flush=True)
    return emit


def render_summary(summary: RunSummary) -> str:
    """Human-readable run report."""
    lines: list[str] = []
    config = summary.config
    lines.append("")
    lines.append("=" * 72)
    lines.append("AegisFlow synthetic data generation complete")
    lines.append("=" * 72)
    lines.append(
        f"seed {config.seed} | window {config.time.start} to {config.time.end} "
        f"| format {config.output.format} | output {config.output.directory}"
    )
    lines.append("")
    lines.append("Rows written")
    for name in DATASETS:
        lines.append(f"  {name:<16} {summary.rows.get(name, 0):>14,}")

    if summary.scenario_counts:
        lines.append("")
        lines.append("Fraud scenarios (business fraud -- valid rows, bad behaviour)")
        for scenario, count in sorted(summary.scenario_counts.items()):
            recall = summary.detector.get("recall_by_scenario", {}).get(scenario, 0.0)
            lines.append(f"  {scenario:<20} {count:>10,} transactions   detector recall {recall:>6.1%}")
        lines.append(
            f"  {'TOTAL':<20} {sum(summary.scenario_counts.values()):>10,} transactions"
        )

    detector = summary.detector
    if detector:
        lines.append("")
        lines.append("Behavioural detector (independent of scenario ground truth)")
        lines.append(f"  signals emitted        {detector.get('signals', 0):>10,}")
        lines.append(f"  transactions flagged   {detector.get('flagged_transactions', 0):>10,}"
                     f"   ({detector.get('flag_rate', 0.0):.2%} of all)")
        lines.append(f"  precision              {detector.get('precision', 0.0):>10.1%}")
        lines.append(f"  recall                 {detector.get('recall', 0.0):>10.1%}")

    if summary.defects:
        lines.append("")
        lines.append("Data-quality defects injected (broken rows -- not fraud)")
        for name, count in summary.defects.items():
            lines.append(f"  {name:<42} {count:>12,}")

    if summary.report is not None:
        failures = summary.report.failures
        lines.append("")
        lines.append(
            f"Validation: {len(summary.report.results) - len(failures)}"
            f"/{len(summary.report.results)} checks passed"
        )
        if failures:
            lines.append("")
            for failure in failures:
                lines.append(f"  [FAIL] {failure.name}: {failure.detail}")
        else:
            lines.append("  all referential, uniqueness, temporal, value and fraud "
                         "checks reconciled")

    lines.append("")
    lines.append(f"Completed in {summary.elapsed_seconds:.1f}s")
    lines.append("")
    lines.append("NOTE: no AWS resources were created. This generator is the upstream")
    lines.append("data source for the future AegisFlow AWS data platform.")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    try:
        config = apply_overrides(load_config(args.config), args)
    except ConfigError as error:
        print(f"configuration error: {error}", file=sys.stderr)
        return 2

    summary = run(config)
    print(render_summary(summary))

    if summary.report is not None and not summary.report.passed:
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
