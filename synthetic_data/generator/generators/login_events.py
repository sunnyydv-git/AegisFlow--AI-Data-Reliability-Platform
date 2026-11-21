"""Login event fact table.

Logins are not an independent stream of noise. Three kinds are produced, because
each one carries different information for the downstream pipeline:

* **Session logins** anchored a few minutes before a transaction, sharing its
  customer, device and country. These are the majority, and they are what make
  the transaction stream look like it came from authenticated sessions rather
  than from nowhere.
* **Free-floating logins** -- someone checking a balance, a failed attempt, an
  app reopening. No transaction follows.
* **Failed bursts** -- three to eight rejected attempts within a few minutes,
  the signature of a forgotten password or a credential-stuffing attempt. Most
  resolve in a success; some do not. This is what gives the
  MULTIPLE_FAILED_LOGINS detector something real to find.

Anchoring means logins are generated alongside each transaction chunk rather
than in a separate pass, which keeps memory bounded and keeps both streams in
the same time order the behavioural detector needs.
"""

from __future__ import annotations

import numpy as np
import pandas as pd

from generator import profiles as prof
from generator.config import Config
from generator.utils import random_utils as ru
from generator.utils import reference_data as ref

SCHEMA: tuple[str, ...] = (
    "event_id", "customer_id", "device_id", "event_timestamp",
    "country", "ip_address", "login_status", "authentication_method",
)

#: Share of logins that open a session immediately before a transaction.
SESSION_LOGIN_SHARE = 0.55
#: Share of logins that belong to a failed-attempt burst.
FAILED_BURST_SHARE = 0.06
#: How long before its transaction a session login lands.
SESSION_LEAD_MIN_SECONDS = 20
SESSION_LEAD_MAX_SECONDS = 25 * 60
#: Attempts in a failed burst.
BURST_MIN_ATTEMPTS = 3
BURST_MAX_ATTEMPTS = 8
#: Gap between consecutive attempts in a burst.
BURST_GAP_MIN_SECONDS = 8
BURST_GAP_MAX_SECONDS = 95
#: P(a failed burst ends in a successful login).
BURST_RECOVERY_RATE = 0.72


class LoginEventFactory:
    """Builds login rows, either anchored to transactions or standalone."""

    def __init__(self, config: Config, entities) -> None:
        self.config = config
        self.entities = entities
        self.rng = ru.derive_rng(config.seed, "login_events")
        self.country_offsets = np.array([c.utc_offset for c in ref.COUNTRIES])
        self.day_cdf = ru.day_weight_cdf(
            config.time.start_epoch, config.time.end_epoch
        )
        self._next_id = 0

    # ------------------------------------------------------------------

    def _take_ids(self, count: int, width: int) -> np.ndarray:
        ids = ru.make_ids("L", count, width, start=self._next_id)
        self._next_id += count
        return ids

    @property
    def issued(self) -> int:
        return self._next_id

    def build(
        self,
        customer_index: np.ndarray,
        device_index: np.ndarray,
        timestamp: np.ndarray,
        country_index: np.ndarray,
        id_width: int,
        status: np.ndarray | None = None,
    ) -> pd.DataFrame:
        """Assemble login rows from fully-resolved components."""
        entities = self.entities
        size = customer_index.size

        if status is None:
            status = self._draw_status(customer_index)

        device_type = entities.device_type[device_index]
        auth = ru.conditional_draw(self.rng, device_type, ref.AUTH_BY_DEVICE_TYPE)
        # A rejected attempt never completes a biometric or passkey challenge --
        # those fail closed, so failures concentrate in password and MFA flows.
        failed = status == "FAILED"
        if failed.any():
            auth[failed] = ru.weighted_choices(
                self.rng, int(failed.sum()), ("PASSWORD", "MFA"), (0.78, 0.22)
            )

        return pd.DataFrame(
            {
                "event_id": self._take_ids(size, id_width),
                "customer_id": entities.customer_ids[customer_index],
                "device_id": entities.device_ids[device_index],
                "event_timestamp": ru.epoch_to_datetime64(timestamp),
                "country": np.asarray(ref.COUNTRY_CODES, dtype=object)[country_index],
                "ip_address": ru.synthetic_ips(self.rng, country_index),
                "login_status": status,
                "authentication_method": auth,
            }
        )

    def _draw_status(self, customer_index: np.ndarray) -> np.ndarray:
        """Draw SUCCESS/FAILED using each customer's own profile failure rate."""
        rate = prof.profile_field("failed_login_rate")[
            self.entities.behaviour.profile_index
        ][customer_index]
        failed = self.rng.random(customer_index.size) < rate
        return np.where(failed, "FAILED", "SUCCESS").astype(object)

    # ------------------------------------------------------------------

    def session_logins(
        self, context: dict[str, np.ndarray], count: int, id_width: int
    ) -> pd.DataFrame:
        """Logins that open the session for a sampled subset of transactions.

        Reuses the transaction's own customer, device and country, so the login
        and the payment agree about who and where -- and a scenario that breaks
        that agreement becomes visible.
        """
        total = context["customer_index"].size
        if count <= 0 or total == 0:
            return self.empty()

        pick = self.rng.choice(total, size=min(count, total), replace=False)
        lead = self.rng.integers(
            SESSION_LEAD_MIN_SECONDS, SESSION_LEAD_MAX_SECONDS, size=pick.size
        )
        timestamp = np.maximum(
            context["timestamp"][pick] - lead,
            self.entities.behaviour.signup_epoch[context["customer_index"][pick]],
        )
        return self.build(
            customer_index=context["customer_index"][pick],
            device_index=context["device_index"][pick],
            timestamp=timestamp,
            country_index=context["country_index"][pick],
            id_width=id_width,
            # A session that produced a transaction was, by definition, a
            # successful login.
            status=np.full(pick.size, "SUCCESS", dtype=object),
        )

    def free_logins(self, count: int, id_width: int, device_sampler) -> pd.DataFrame:
        """Standalone logins not tied to any transaction."""
        if count <= 0:
            return self.empty()

        behaviour = self.entities.behaviour
        cumulative = np.cumsum(behaviour.activity_weight)
        draw = self.rng.random(count) * cumulative[-1]
        customer_index = np.minimum(
            np.searchsorted(cumulative, draw, side="right"), len(behaviour) - 1
        )

        timestamp = ru.sample_event_seconds_after(
            self.rng,
            self.config.time.start_epoch,
            self.config.time.end_epoch,
            behaviour.signup_epoch[customer_index],
            self.country_offsets[behaviour.home_country[customer_index]],
            day_cdf=self.day_cdf,
        )
        device_index = device_sampler.sample(self.rng, customer_index, timestamp)
        country_index = self._pick_countries(customer_index)
        return self.build(customer_index, device_index, timestamp, country_index, id_width)

    def failed_bursts(self, count: int, id_width: int, device_sampler) -> pd.DataFrame:
        """Clusters of rejected attempts, weighted toward risky customers.

        ``count`` is a budget of login *rows*, not bursts, so the caller can hit
        a total event target without knowing burst sizes in advance.
        """
        if count < BURST_MIN_ATTEMPTS:
            return self.empty()

        behaviour = self.entities.behaviour
        # HIGH_RISK customers hit this far more often, but not exclusively --
        # ordinary people forget passwords too, so the signal stays imperfect.
        weight = (
            prof.profile_field("failed_login_rate")[behaviour.profile_index]
            * behaviour.activity_weight
        )
        cumulative = np.cumsum(weight)

        rows_per_burst = (BURST_MIN_ATTEMPTS + BURST_MAX_ATTEMPTS) / 2 + BURST_RECOVERY_RATE
        burst_count = max(1, int(count / rows_per_burst))

        draw = self.rng.random(burst_count) * cumulative[-1]
        owner = np.minimum(
            np.searchsorted(cumulative, draw, side="right"), len(behaviour) - 1
        )
        attempts = self.rng.integers(
            BURST_MIN_ATTEMPTS, BURST_MAX_ATTEMPTS + 1, size=burst_count
        )
        recovers = self.rng.random(burst_count) < BURST_RECOVERY_RATE
        rows_each = attempts + recovers.astype(np.int64)

        customer_index = np.repeat(owner, rows_each)
        burst_start = ru.sample_event_seconds_after(
            self.rng,
            self.config.time.start_epoch,
            self.config.time.end_epoch,
            behaviour.signup_epoch[owner],
            self.country_offsets[behaviour.home_country[owner]],
            day_cdf=self.day_cdf,
        )

        # Cumulative offsets within each burst.
        slot = np.arange(customer_index.size) - np.repeat(
            np.concatenate(([0], np.cumsum(rows_each)[:-1])), rows_each
        )
        gaps = self.rng.integers(
            BURST_GAP_MIN_SECONDS, BURST_GAP_MAX_SECONDS, size=customer_index.size
        )
        gaps = np.where(slot == 0, 0, gaps)
        offsets = np.concatenate([np.cumsum(g) for g in np.split(gaps, np.cumsum(rows_each)[:-1])])
        timestamp = np.minimum(
            np.repeat(burst_start, rows_each) + offsets, self.config.time.end_epoch - 1
        )

        # Every attempt fails except a final recovery where one occurred.
        status = np.full(customer_index.size, "FAILED", dtype=object)
        last_slot = np.repeat(rows_each - 1, rows_each)
        status[(slot == last_slot) & np.repeat(recovers, rows_each)] = "SUCCESS"

        device_index = device_sampler.sample(self.rng, customer_index, timestamp)
        country_index = self._pick_countries(customer_index)
        return self.build(
            customer_index, device_index, timestamp, country_index, id_width, status=status
        )

    def _pick_countries(self, customer_index: np.ndarray) -> np.ndarray:
        """Logins happen where the customer is: home, or one of their roam countries."""
        behaviour = self.entities.behaviour
        size = customer_index.size
        bias = prof.profile_field("home_country_bias")[behaviour.profile_index][customer_index]

        roam_count = behaviour.roam_count[customer_index].astype(np.int64)
        slot = np.minimum((self.rng.random(size) * roam_count).astype(np.int64), roam_count - 1)
        roam = behaviour.roam_country[customer_index, slot].astype(np.int64)
        home = behaviour.home_country[customer_index].astype(np.int64)
        return np.where(self.rng.random(size) < bias, home, roam)

    @staticmethod
    def empty() -> pd.DataFrame:
        return pd.DataFrame({column: pd.Series(dtype=object) for column in SCHEMA})


def split_login_budget(total: int, transaction_count: int) -> tuple[int, int, int]:
    """Split a login target into session, free-floating and burst rows.

    Session logins are sampled without replacement from the chunk's
    transactions, so they cannot exceed ``transaction_count`` -- one session
    cannot open two different payments. When the login target is a large
    multiple of the transaction count (the default config asks for two logins
    per transaction) the session share is therefore capped and the remainder is
    reallocated to free-floating logins, so the configured total is still met.
    """
    if total <= 0:
        return 0, 0, 0
    burst = int(round(total * FAILED_BURST_SHARE))
    session = min(int(round(total * SESSION_LOGIN_SHARE)), max(transaction_count, 0))
    free = max(0, total - burst - session)
    return session, free, burst
