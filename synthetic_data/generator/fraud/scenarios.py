"""Fraud scenario engine.

Fraud is *authored*, not labelled
---------------------------------
Nothing here stamps a "fraud" flag on a random row. Each scenario writes a
sequence of transactions and logins that genuinely exhibits the pattern it is
named after -- small probing amounts minutes apart, a device enrolment followed
by a country change and a large purchase, two cities too far apart for the time
elapsed. The rows are otherwise ordinary, valid records: correct foreign keys,
plausible currency, well-formed timestamps.

That separation matters. ``generator/generators/fraud_signals.py`` contains an
independent detector that scans *every* transaction and has no knowledge of
which rows this module produced. Signals are therefore earned from observable
behaviour, and comparing detector output against this module's ground truth
gives a real precision/recall measurement rather than a tautology.

Two-phase construction
----------------------
An account takeover requires a device the victim has never used, and that device
must be a real row in the device table -- a transaction pointing at a
non-existent device is a *data-quality defect*, not a takeover. But the device
table is built before transactions exist. Hence:

1. ``plan_scenarios`` picks victims, anchor times and scenario kinds, and
   reports which new devices it needs.
2. Those devices are appended to the device dimension.
3. ``materialize_scenarios`` builds the actual rows through the same
   ``TransactionFactory`` that produces ordinary traffic, overriding only the
   fields the scenario is about.
"""

from __future__ import annotations

from dataclasses import dataclass, field

import numpy as np
import pandas as pd

from generator import profiles as prof
from generator.config import Config
from generator.utils import random_utils as ru
from generator.utils import reference_data as ref

SCENARIO_NAMES: tuple[str, ...] = (
    "CARD_TESTING",
    "ACCOUNT_TAKEOVER",
    "IMPOSSIBLE_TRAVEL",
    "SPENDING_SPIKE",
    "MERCHANT_ANOMALY",
)
SCENARIO_INDEX: dict[str, int] = {name: i for i, name in enumerate(SCENARIO_NAMES)}

#: Transactions each scenario emits, as (min, max). Used both to size the
#: scenario count against the fraud budget and to shape each instance.
SCENARIO_TRANSACTION_RANGE: dict[str, tuple[int, int]] = {
    "CARD_TESTING": (5, 9),
    "ACCOUNT_TAKEOVER": (1, 3),
    "IMPOSSIBLE_TRAVEL": (2, 3),
    "SPENDING_SPIKE": (3, 4),
    "MERCHANT_ANOMALY": (1, 2),
}

#: A victim needs this much prior history, so the scenario is anomalous relative
#: to an established baseline rather than being the customer's entire record.
MIN_BASELINE_DAYS = 21
#: Scenarios must finish before the window closes.
SCENARIO_TAIL_DAYS = 2

# -- Card testing ---------------------------------------------------------
#: Probing amounts are a small fraction of a normal basket, but still above the
#: minimum a real acquirer would accept -- a sub-cent authorisation would be
#: rejected as malformed rather than processed and refused.
CARD_TESTING_AMOUNT_MULTIPLIER = 0.16
CARD_TESTING_GAP_SECONDS = (25, 190)
#: Most probes are refused -- that is the point of the exercise for the attacker.
CARD_TESTING_DECLINE_RATE = 0.78

# -- Account takeover -----------------------------------------------------
ATO_FAILED_ATTEMPTS = (2, 5)
ATO_LOGIN_GAP_SECONDS = (15, 120)
#: Delay between the attacker's successful login and the first cash-out.
ATO_CASHOUT_DELAY_SECONDS = (90, 1500)
ATO_AMOUNT_MULTIPLIER = (14.0, 45.0)

# -- Impossible travel ----------------------------------------------------
#: Minimum separation for a hop to be physically implausible.
IMPOSSIBLE_TRAVEL_MIN_KM = 4000.0
#: Gap between hops -- far too short to cover the distance.
IMPOSSIBLE_TRAVEL_GAP_SECONDS = (600, 4200)
IMPOSSIBLE_TRAVEL_AMOUNT_MULTIPLIER = (8.0, 30.0)

# -- Spending spike -------------------------------------------------------
SPIKE_AMOUNT_MULTIPLIER = (22.0, 60.0)
SPIKE_GAP_SECONDS = (900, 12_000)

# -- Merchant anomaly -----------------------------------------------------
MERCHANT_ANOMALY_AMOUNT_MULTIPLIER = (3.0, 11.0)
MERCHANT_ANOMALY_GAP_SECONDS = (1800, 20_000)


@dataclass
class ScenarioPlan:
    """Victims, timings and device requirements for every scenario instance."""

    kind: np.ndarray            # (s,) int8  -> index into SCENARIO_NAMES
    victim: np.ndarray          # (s,) int64 -> customer index
    anchor: np.ndarray          # (s,) int64 -> epoch second the scenario starts
    transaction_count: np.ndarray  # (s,) int64
    #: Owner index for each requested new device, aligned with ``device_slot``.
    device_owner: np.ndarray = field(default_factory=lambda: np.empty(0, np.int64))
    device_first_seen: np.ndarray = field(default_factory=lambda: np.empty(0, np.int64))
    #: For scenarios needing a new device, its position in the requested list;
    #: -1 for scenarios that use the victim's existing devices.
    device_slot: np.ndarray = field(default_factory=lambda: np.empty(0, np.int64))

    def __len__(self) -> int:
        return len(self.kind)

    @property
    def extra_devices(self) -> tuple[np.ndarray, np.ndarray]:
        return self.device_owner, self.device_first_seen


@dataclass
class ScenarioOutput:
    """Materialised scenario rows plus the ground truth about them."""

    transactions: pd.DataFrame
    logins: pd.DataFrame
    #: One row per fraudulent transaction: transaction_id and its scenario.
    ground_truth: pd.DataFrame
    #: Per-transaction context arrays, for the behavioural detector.
    context: dict[str, np.ndarray]


def plan_scenarios(config: Config, behaviour: prof.CustomerBehaviour) -> ScenarioPlan:
    """Choose which customers are attacked, when, and how.

    Victim selection is weighted by profile susceptibility, so HIGH_RISK
    customers are over-represented without being the only victims. If fraud only
    ever happened to HIGH_RISK accounts, the downstream model could ignore
    behaviour entirely and key off the profile.
    """
    rng = ru.derive_rng(config.seed, "fraud_scenarios")
    target_transactions = int(round(config.dataset.transactions * config.fraud.fraud_rate))
    if target_transactions <= 0 or len(behaviour) == 0:
        return _empty_plan()

    names = list(config.fraud.scenario_weights)
    weights = ru.normalize([config.fraud.scenario_weights[n] for n in names])
    mean_transactions = sum(
        w * float(np.mean(SCENARIO_TRANSACTION_RANGE[n]))
        for n, w in zip(names, weights)
    )
    scenario_count = max(1, int(round(target_transactions / max(mean_transactions, 1e-9))))

    kind_local = rng.choice(len(names), size=scenario_count, p=weights)
    kind = np.array([SCENARIO_INDEX[names[k]] for k in kind_local], dtype=np.int8)

    # Only customers with enough history to have a baseline can be victims.
    baseline_cutoff = config.time.start_epoch + MIN_BASELINE_DAYS * ru.SECONDS_PER_DAY
    latest_anchor = config.time.end_epoch - SCENARIO_TAIL_DAYS * ru.SECONDS_PER_DAY
    eligible = np.flatnonzero(behaviour.signup_epoch <= latest_anchor - ru.SECONDS_PER_DAY)
    if eligible.size == 0:
        return _empty_plan()

    susceptibility = prof.profile_field("scenario_susceptibility")[
        behaviour.profile_index[eligible]
    ] * behaviour.activity_weight[eligible]
    victim = eligible[
        rng.choice(
            eligible.size, size=scenario_count, p=susceptibility / susceptibility.sum()
        )
    ]

    # Anchor after the victim's own baseline period, and before the window ends.
    earliest = np.maximum(
        behaviour.signup_epoch[victim] + MIN_BASELINE_DAYS * ru.SECONDS_PER_DAY,
        baseline_cutoff,
    )
    earliest = np.minimum(earliest, latest_anchor - 1)
    span = np.maximum(latest_anchor - earliest, 1)
    anchor = earliest + (rng.random(scenario_count) * span).astype(np.int64)

    low = np.array([SCENARIO_TRANSACTION_RANGE[n][0] for n in SCENARIO_NAMES])
    high = np.array([SCENARIO_TRANSACTION_RANGE[n][1] for n in SCENARIO_NAMES])
    transaction_count = low[kind] + (
        rng.random(scenario_count) * (high[kind] - low[kind] + 1)
    ).astype(np.int64)
    transaction_count = np.minimum(transaction_count, high[kind])

    # Account takeover is the scenario defined by a device enrolment, so it is
    # the one that needs a new device row.
    needs_device = kind == SCENARIO_INDEX["ACCOUNT_TAKEOVER"]
    device_slot = np.full(scenario_count, -1, dtype=np.int64)
    device_slot[needs_device] = np.arange(int(needs_device.sum()), dtype=np.int64)

    return ScenarioPlan(
        kind=kind,
        victim=victim,
        anchor=anchor,
        transaction_count=transaction_count,
        device_owner=victim[needs_device],
        # The attacker's device appears moments before the first failed login.
        device_first_seen=anchor[needs_device] - 60,
        device_slot=device_slot,
    )


def _empty_plan() -> ScenarioPlan:
    empty_int = np.empty(0, dtype=np.int64)
    return ScenarioPlan(
        kind=np.empty(0, dtype=np.int8),
        victim=empty_int,
        anchor=empty_int,
        transaction_count=empty_int,
    )


class ScenarioEngine:
    """Materialises a ``ScenarioPlan`` into transaction and login rows."""

    def __init__(self, config: Config, factory, login_factory, plan: ScenarioPlan) -> None:
        self.config = config
        self.factory = factory
        self.login_factory = login_factory
        self.plan = plan
        self.rng = ru.derive_rng(config.seed, "fraud_materialize")
        self.entities = factory.entities
        #: Index of the first appended attacker device in the device dimension.
        self.attacker_device_base = (
            self.entities.device_owner.size - len(plan.device_owner)
        )
        self.country_coords = factory.country_coords

    # ------------------------------------------------------------------

    def materialize(self, transaction_id_start: int, id_width: int,
                    login_id_width: int) -> ScenarioOutput:
        """Build every scenario instance and return rows plus ground truth."""
        if len(self.plan) == 0:
            return self._empty_output()

        pieces: list[dict[str, np.ndarray]] = []
        login_pieces: list[pd.DataFrame] = []

        builders = {
            SCENARIO_INDEX["CARD_TESTING"]: self._build_card_testing,
            SCENARIO_INDEX["ACCOUNT_TAKEOVER"]: self._build_account_takeover,
            SCENARIO_INDEX["IMPOSSIBLE_TRAVEL"]: self._build_impossible_travel,
            SCENARIO_INDEX["SPENDING_SPIKE"]: self._build_spending_spike,
            SCENARIO_INDEX["MERCHANT_ANOMALY"]: self._build_merchant_anomaly,
        }

        for kind_id, builder in sorted(builders.items()):
            selected = np.flatnonzero(self.plan.kind == kind_id)
            if selected.size == 0:
                continue
            spec, logins = builder(selected, login_id_width)
            if spec is not None:
                spec["scenario"] = np.full(spec["customer_index"].size, kind_id, dtype=np.int8)
                pieces.append(spec)
            if logins is not None and len(logins):
                login_pieces.append(logins)

        if not pieces:
            return self._empty_output()

        combined = _concatenate_specs(pieces)
        order = np.argsort(combined["timestamp"], kind="stable")
        combined = {key: value[order] for key, value in combined.items()}

        ids = ru.make_ids(
            "T", combined["timestamp"].size, id_width, start=transaction_id_start
        )
        frame, context = self.factory.build_rows(
            transaction_ids=ids,
            customer_index=combined["customer_index"],
            timestamp=combined["timestamp"],
            device_index=combined["device_index"],
            country=combined["country_index"],
            amount_multiplier=combined["amount_multiplier"],
            category=combined["category_index"],
            status=combined["status"],
        )
        context["scenario"] = combined["scenario"]

        ground_truth = pd.DataFrame(
            {
                "transaction_id": frame["transaction_id"].to_numpy(),
                "scenario": np.asarray(SCENARIO_NAMES, dtype=object)[combined["scenario"]],
            }
        )

        logins = (
            pd.concat(login_pieces, ignore_index=True)
            if login_pieces
            else self.login_factory.empty()
        )
        if len(logins):
            logins = logins.sort_values("event_timestamp", kind="stable").reset_index(drop=True)

        return ScenarioOutput(
            transactions=frame, logins=logins, ground_truth=ground_truth, context=context
        )

    def _empty_output(self) -> ScenarioOutput:
        from generator.generators import transactions as tx

        return ScenarioOutput(
            transactions=pd.DataFrame({c: pd.Series(dtype=object) for c in tx.SCHEMA}),
            logins=self.login_factory.empty(),
            ground_truth=pd.DataFrame(
                {"transaction_id": pd.Series(dtype=object), "scenario": pd.Series(dtype=object)}
            ),
            context={},
        )

    # ------------------------------------------------------------------
    # Shared helpers
    # ------------------------------------------------------------------

    def _expand(self, selected: np.ndarray) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
        """Expand scenario instances to one entry per transaction."""
        counts = self.plan.transaction_count[selected]
        instance = np.repeat(selected, counts)
        slot = np.arange(instance.size) - np.repeat(
            np.concatenate(([0], np.cumsum(counts)[:-1])), counts
        )
        return instance, slot, counts

    def _sequential_timestamps(
        self, instance: np.ndarray, slot: np.ndarray, counts: np.ndarray,
        selected: np.ndarray, gap_range: tuple[int, int],
    ) -> np.ndarray:
        """Lay transactions out as a burst starting at each scenario's anchor."""
        gaps = self.rng.integers(gap_range[0], gap_range[1] + 1, size=instance.size)
        gaps = np.where(slot == 0, 0, gaps)
        offsets = np.concatenate(
            [np.cumsum(part) for part in np.split(gaps, np.cumsum(counts)[:-1])]
        ) if counts.size else np.empty(0, dtype=np.int64)
        timestamp = self.plan.anchor[instance] + offsets
        return np.clip(
            timestamp,
            self.entities.behaviour.signup_epoch[self.plan.victim[instance]],
            self.config.time.end_epoch - 1,
        )

    def _victim_devices(self, customer_index: np.ndarray, timestamp: np.ndarray) -> np.ndarray:
        return self.factory.pick_devices(customer_index, timestamp)

    def _home_countries(self, customer_index: np.ndarray) -> np.ndarray:
        return self.entities.behaviour.home_country[customer_index].astype(np.int64)

    def _distant_country(self, from_country: np.ndarray) -> np.ndarray:
        """Pick a country too far from ``from_country`` to reach quickly."""
        coords = self.country_coords
        distances = ru.haversine_km(
            coords[from_country, 0][:, None], coords[from_country, 1][:, None],
            coords[None, :, 0], coords[None, :, 1],
        )
        far_enough = distances >= IMPOSSIBLE_TRAVEL_MIN_KM
        # Fall back to the single most distant country if nothing clears the bar.
        chosen = np.empty(from_country.size, dtype=np.int64)
        for row in range(from_country.size):
            candidates = np.flatnonzero(far_enough[row])
            if candidates.size:
                chosen[row] = candidates[self.rng.integers(candidates.size)]
            else:
                chosen[row] = int(np.argmax(distances[row]))
        return chosen

    def _unusual_category(self, customer_index: np.ndarray) -> np.ndarray:
        """Pick a risky category the customer does not habitually use."""
        behaviour = self.entities.behaviour
        risky = np.array(
            [ref.MERCHANT_CATEGORIES.index(c) for c in ref.HIGH_RISK_CATEGORIES]
        )
        chosen = np.empty(customer_index.size, dtype=np.int64)
        for row, customer in enumerate(customer_index):
            used = set(
                behaviour.preferred_category[
                    customer, : behaviour.preferred_count[customer]
                ].tolist()
            )
            options = np.array([c for c in risky if c not in used])
            if options.size == 0:
                options = risky
            chosen[row] = options[self.rng.integers(options.size)]
        return chosen

    def _amount_multiplier(self, size: int, span: tuple[float, float]) -> np.ndarray:
        return span[0] + self.rng.random(size) * (span[1] - span[0])

    # ------------------------------------------------------------------
    # Scenario A -- card testing
    # ------------------------------------------------------------------

    def _build_card_testing(self, selected: np.ndarray, login_id_width: int):
        """Many tiny probes minutes apart, mostly refused.

        An attacker validating stolen credentials wants to know whether a card
        is live, not to buy anything, so the amounts are trivially small and the
        refusal rate is high. The signature is velocity plus micro-amounts, not
        any single row.
        """
        instance, slot, counts = self._expand(selected)
        customer_index = self.plan.victim[instance]
        timestamp = self._sequential_timestamps(
            instance, slot, counts, selected, CARD_TESTING_GAP_SECONDS
        )
        device_index = self._victim_devices(customer_index, timestamp)
        country = self._home_countries(customer_index)

        status = np.where(
            self.rng.random(instance.size) < CARD_TESTING_DECLINE_RATE,
            "DECLINED", "SUCCESS",
        ).astype(object)

        # Probes go through card-not-present categories where a tiny charge is
        # unremarkable on its own.
        category = np.asarray(
            [ref.MERCHANT_CATEGORIES.index(c) for c in ("DIGITAL_SERVICES", "GAMING", "SUBSCRIPTION")]
        )[self.rng.integers(0, 3, size=instance.size)]

        spec = {
            "customer_index": customer_index,
            "timestamp": timestamp,
            "device_index": device_index,
            "country_index": country,
            "category_index": category,
            "amount_multiplier": np.full(instance.size, CARD_TESTING_AMOUNT_MULTIPLIER),
            "status": status,
        }
        return spec, None

    # ------------------------------------------------------------------
    # Scenario B -- account takeover
    # ------------------------------------------------------------------

    def _build_account_takeover(self, selected: np.ndarray, login_id_width: int):
        """Normal login -> new device -> new country -> failures -> success -> cash-out.

        The whole sequence is the evidence. Any one element is innocuous: people
        buy new phones, travel, and mistype passwords. It is the *ordering* --
        an unrecognised device in an unfamiliar country brute-forcing its way in
        moments before the largest purchase on the account -- that identifies a
        takeover, and that ordering is constructed here explicitly.
        """
        counts = self.plan.transaction_count[selected]
        anchor = self.plan.anchor[selected]
        victim = self.plan.victim[selected]
        attacker_device = self.attacker_device_base + self.plan.device_slot[selected]

        home = self._home_countries(victim)
        foreign = self._distant_country(home)

        # --- login sequence -------------------------------------------------
        login_frames: list[pd.DataFrame] = []

        # A genuine session before the takeover, from the victim's own device.
        legit_time = anchor - self.rng.integers(3 * 3600, 36 * 3600, size=selected.size)
        legit_time = np.maximum(legit_time, self.entities.behaviour.signup_epoch[victim])
        legit_device = self._victim_devices(victim, legit_time)
        login_frames.append(
            self.login_factory.build(
                customer_index=victim, device_index=legit_device, timestamp=legit_time,
                country_index=home, id_width=login_id_width,
                status=np.full(selected.size, "SUCCESS", dtype=object),
            )
        )

        # Failed attempts from the attacker's new device in a foreign country.
        attempts = self.rng.integers(
            ATO_FAILED_ATTEMPTS[0], ATO_FAILED_ATTEMPTS[1] + 1, size=selected.size
        )
        fail_instance = np.repeat(np.arange(selected.size), attempts)
        fail_slot = np.arange(fail_instance.size) - np.repeat(
            np.concatenate(([0], np.cumsum(attempts)[:-1])), attempts
        )
        fail_gaps = self.rng.integers(
            ATO_LOGIN_GAP_SECONDS[0], ATO_LOGIN_GAP_SECONDS[1] + 1, size=fail_instance.size
        )
        fail_gaps = np.where(fail_slot == 0, 0, fail_gaps)
        fail_offsets = np.concatenate(
            [np.cumsum(part) for part in np.split(fail_gaps, np.cumsum(attempts)[:-1])]
        ) if attempts.size else np.empty(0, dtype=np.int64)
        fail_time = anchor[fail_instance] + fail_offsets
        login_frames.append(
            self.login_factory.build(
                customer_index=victim[fail_instance],
                device_index=attacker_device[fail_instance],
                timestamp=fail_time,
                country_index=foreign[fail_instance],
                id_width=login_id_width,
                status=np.full(fail_instance.size, "FAILED", dtype=object),
            )
        )

        # The breach: a success from the same new device and country.
        # Last failed attempt per scenario. reduceat rather than a per-scenario
        # boolean mask, which would be quadratic once there are thousands of
        # takeovers in a large run.
        starts = np.concatenate(([0], np.cumsum(attempts)[:-1]))
        breach_time = np.maximum.reduceat(fail_time, starts) + self.rng.integers(
            10, 90, size=selected.size
        )
        login_frames.append(
            self.login_factory.build(
                customer_index=victim, device_index=attacker_device, timestamp=breach_time,
                country_index=foreign, id_width=login_id_width,
                status=np.full(selected.size, "SUCCESS", dtype=object),
            )
        )

        # --- cash-out transactions -----------------------------------------
        instance = np.repeat(np.arange(selected.size), counts)
        slot = np.arange(instance.size) - np.repeat(
            np.concatenate(([0], np.cumsum(counts)[:-1])), counts
        )
        delay = self.rng.integers(
            ATO_CASHOUT_DELAY_SECONDS[0], ATO_CASHOUT_DELAY_SECONDS[1] + 1, size=instance.size
        )
        timestamp = np.minimum(
            breach_time[instance] + delay * (slot + 1), self.config.time.end_epoch - 1
        )

        spec = {
            "customer_index": victim[instance],
            "timestamp": timestamp,
            "device_index": attacker_device[instance],
            "country_index": foreign[instance],
            "category_index": self._unusual_category(victim[instance]),
            "amount_multiplier": self._amount_multiplier(instance.size, ATO_AMOUNT_MULTIPLIER),
            # Left to the normal status model: a large charge on a compromised
            # account genuinely does sometimes get declined by the issuer.
            "status": None,
        }
        return spec, pd.concat(login_frames, ignore_index=True)

    # ------------------------------------------------------------------
    # Scenario C -- impossible travel
    # ------------------------------------------------------------------

    def _build_impossible_travel(self, selected: np.ndarray, login_id_width: int):
        """Consecutive transactions from cities too far apart for the elapsed time.

        The first hop is the customer's real location; each subsequent hop is at
        least 4,000 km away, minutes later. Crucially this is generated for
        *any* profile, including TRAVELER -- because the point downstream is that
        travel is only impossible relative to time and distance, so a detector
        must compute implied velocity rather than count distinct countries.
        """
        instance, slot, counts = self._expand(selected)
        customer_index = self.plan.victim[instance]
        timestamp = self._sequential_timestamps(
            instance, slot, counts, selected, IMPOSSIBLE_TRAVEL_GAP_SECONDS
        )
        device_index = self._victim_devices(customer_index, timestamp)

        home = self._home_countries(customer_index)
        far = self._distant_country(home)
        # Slot 0 stays home; later slots jump far away.
        country = np.where(slot == 0, home, far)

        spec = {
            "customer_index": customer_index,
            "timestamp": timestamp,
            "device_index": device_index,
            "country_index": country,
            "category_index": self.factory.pick_categories(customer_index),
            "amount_multiplier": np.where(
                slot == 0,
                1.0,
                self._amount_multiplier(instance.size, IMPOSSIBLE_TRAVEL_AMOUNT_MULTIPLIER),
            ),
            "status": None,
        }
        return spec, None

    # ------------------------------------------------------------------
    # Scenario D -- spending spike
    # ------------------------------------------------------------------

    def _build_spending_spike(self, selected: np.ndarray, login_id_width: int):
        """Several purchases far above the customer's own established baseline.

        The multiplier is applied to *this customer's* typical amount, so the
        same scenario produces a $2,900 charge for a NORMAL customer and a much
        larger one for a HIGH_VALUE customer. Anomaly stays relative to the
        person, which is why a flat "amount > $2,000" rule cannot solve this.
        """
        instance, slot, counts = self._expand(selected)
        customer_index = self.plan.victim[instance]
        timestamp = self._sequential_timestamps(
            instance, slot, counts, selected, SPIKE_GAP_SECONDS
        )
        device_index = self._victim_devices(customer_index, timestamp)

        spec = {
            "customer_index": customer_index,
            "timestamp": timestamp,
            "device_index": device_index,
            "country_index": self._home_countries(customer_index),
            "category_index": self.factory.pick_categories(customer_index),
            "amount_multiplier": self._amount_multiplier(instance.size, SPIKE_AMOUNT_MULTIPLIER),
            "status": None,
        }
        return spec, None

    # ------------------------------------------------------------------
    # Scenario E -- merchant anomaly
    # ------------------------------------------------------------------

    def _build_merchant_anomaly(self, selected: np.ndarray, login_id_width: int):
        """A purchase in a risky category the customer has never used.

        Amounts are only moderately elevated: this scenario is about *category*
        departure, not size, so it is the one that a purely amount-based rule
        will miss entirely.
        """
        instance, slot, counts = self._expand(selected)
        customer_index = self.plan.victim[instance]
        timestamp = self._sequential_timestamps(
            instance, slot, counts, selected, MERCHANT_ANOMALY_GAP_SECONDS
        )
        device_index = self._victim_devices(customer_index, timestamp)

        spec = {
            "customer_index": customer_index,
            "timestamp": timestamp,
            "device_index": device_index,
            "country_index": self._home_countries(customer_index),
            "category_index": self._unusual_category(customer_index),
            "amount_multiplier": self._amount_multiplier(
                instance.size, MERCHANT_ANOMALY_AMOUNT_MULTIPLIER
            ),
            "status": None,
        }
        return spec, None


def _concatenate_specs(pieces: list[dict[str, np.ndarray]]) -> dict[str, np.ndarray]:
    """Concatenate scenario specs, filling absent status with None."""
    total = sum(piece["customer_index"].size for piece in pieces)
    keys = (
        "customer_index", "timestamp", "device_index", "country_index",
        "category_index", "amount_multiplier", "scenario",
    )
    combined = {key: np.concatenate([piece[key] for piece in pieces]) for key in keys}

    status = np.empty(total, dtype=object)
    cursor = 0
    for piece in pieces:
        size = piece["customer_index"].size
        value = piece.get("status")
        status[cursor : cursor + size] = (
            np.full(size, None, dtype=object) if value is None else value
        )
        cursor += size
    combined["status"] = status
    return combined
