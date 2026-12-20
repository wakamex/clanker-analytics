"""API dollars of each model's usage that move a quota window by one percentage point: the
API value one point holds when spent on that model.

A provider's accounts on one plan get the same value per point, so a window's readings across all
of them are fitted together against all of the tool's local usage: no request needs to be
attributed to an account. Readings are whole points that trail usage by a minute or more, so
a short interval's rise is a noisy measure of its usage. The sample unit is therefore a run
of consecutive intervals between readings that holds enough usage for a few points of rise
and lasts long enough that little of its rise shows in the next unit.
Units are cut by usage and reading times alone, never by the rise they are fitted to, which
would bias every value. A unit ends where any account's reading falls, its reset time moves,
or it reads 100%; those intervals are left out. Rises that local usage does not explain, such
as use on the provider's website, are measured from idle time, the intervals with no local
usage in them or in the hours of readout lag before them, and that rate times each unit's hours is
taken off its rise. Fitted jointly with the models, such a term trades off against a model
that runs at all hours. Each unit's remaining rise is fitted by non-negative least squares
on each model's API dollars in it. Intervals are percentile ranges of a stationary block bootstrap whose expected
block length is chosen from the data (Politis and White 2004, with the 2009 correction).
Each model's fit is checked against the units it had to itself, and against fits of each
half of the window, which show a value that changed within it.

A break, such as a provider cutting its limits or the account changing plan, scales every
model's value per point by one factor. It is searched for at every unit boundary that leaves
BREAK_MIN_UNITS on each side, with each model's own value kept free: one term, the rise the
fit expects from the boundary on, improves the fit by an F statistic, and the boundary with
the largest is the candidate. Units are weighted by one over the square root of their
expected rise, since their noise grows with it, and decorrelated by the correlation of
neighboring units' residuals, measured with the candidate break taken out, since a break
left in passes for correlation.
The p-value is the share of windows simulated without a break whose own largest F reaches
the recorded one, each put through the same steps, correlation included. A simulated window
is the residuals of the one fit without a break, divided by the square root of one less
their unit's leverage, with random signs, and correlated again. The residuals of the fits on
each side of the candidate would be too small: the best of many boundaries absorbs noise.
Breaks are added one at a time (Bai and Perron 1998): each step searches every stretch the
breaks so far leave, and the strongest break counts if its p-value is below BREAK_ALPHA over
the number of stretches. Each break then moves to its best boundary between its neighbors,
and its date has a 95% range of the boundaries whose fits leave little more residual than
its own there, by a likelihood ratio scaled by the long-run variance of the residuals times
the change in fit (Bai 1997; Hansen 2000).
"""

from __future__ import annotations

import math
import sqlite3
from datetime import datetime, timedelta
from typing import Any

import numpy as np

from clanker_analytics.quota import (
    PROVIDER_TO_TOOL, SUBSCRIPTION_USAGE, _parse_time, _time_text, ensure_billing_column,
    recorded_plan,
)
from clanker_analytics.rows import insert_rows

# Models with less than this share of the fitted usage are fitted together as "other".
MIN_MODEL_SHARE = 0.02
UNLOGGED = "unlogged usage, points per hour"
# Effort variants of a model, such as gemini-4-argon-high, are fitted as the model.
EFFORT_SUFFIX = "-(minimal|low|medium|high|xhigh|max)$"
RESET_TOLERANCE = timedelta(hours=1)
# Readings trail usage by up to an hour or more (Antigravity's most), so idle time starts
# this long after the last usage: on this host's Claude, Codex and Antigravity weekly
# readings, rises between 1 and 3 hours after usage still occur and none after 3 hours.
READOUT_LAG = timedelta(hours=3)
BOOTSTRAP_DRAWS = 1000
# A unit is a model's own, for the single-model check, when the model spent this share of it.
SINGLE_MODEL_SHARE = 0.97
# A model's own units needed to value its token kinds.
MIN_KIND_UNITS = 20
# The share of a unit's rise that may show in the next unit, which sets how long units last.
LAG_SHARE = 0.1
# A break is searched for at boundaries leaving at least BREAK_MIN_UNITS on each side and
# tested against BREAK_DRAWS windows simulated without one; the simulated windows search the
# same boundaries, so the p-value holds however near the ends the search goes. Breaks count
# at a p-value below BREAK_ALPHA over the number of stretches searched.
BREAK_MIN_UNITS = 10
BREAK_DRAWS = 999
BREAK_ALPHA = 0.05
# The least expected rise a unit is weighted by, as a share of the stretch's mean.
BREAK_LEVEL_FLOOR = 0.05
# The correlations of neighboring units' residuals the break test tells apart.
BREAK_CORRELATIONS = np.round(np.arange(-0.5, 0.91, 0.05), 2)
# The 95% critical value of the likelihood ratio for a break's location (Hansen 2000).
BREAK_RANGE_LR = 7.35
# Stretches between breaks whose overall values per point differ more than this many times
# have units of very different sizes, and the report says to fit them apart.
BREAK_UNIT_SPREAD = 3
# A model counts as moved at a break only with usage in this many units on each side.
BREAK_MOVED_UNITS = 3


def account_readings(connection: sqlite3.Connection, provider: str, bucket_id: str,
                     start: datetime | None, end: datetime | None) -> dict[str, list[tuple]]:
    """Each account's (time, used percentage, reset time, plan) readings of one window."""
    series: dict[str, list[tuple]] = {}
    for account, at, used, resets, plan in connection.execute("""
            SELECT account_key, effective_at, used_pct, resets_at, plan FROM quota_samples
            WHERE provider = ? AND bucket_id = ? AND account_key != 'default'
            ORDER BY effective_at""", (provider, bucket_id)):
        at = _parse_time(at)
        if (start and at < start) or (end and at > end):
            continue
        series.setdefault(account, []).append(
            (at, used, _parse_time(resets), recorded_plan(provider, plan)))
    return series


def reading_intervals(series: dict[str, list[tuple]]) -> list[tuple[datetime, datetime, float, bool]]:
    """(start, end, points risen across accounts, usable) between consecutive reading times.
    An interval is unusable when any account's reading fell, its reset time moved, or it
    read 100% at either end, where further use may not register."""
    moments = sorted({reading[0] for readings in series.values() for reading in readings})
    # The last reading of each account at or before each moment.
    latest: dict[str, list[tuple | None]] = {}
    for account, readings in series.items():
        position, current, values = 0, None, []
        for moment in moments:
            while position < len(readings) and readings[position][0] <= moment:
                current = readings[position]
                position += 1
            values.append(current)
        latest[account] = values
    intervals = []
    for index in range(len(moments) - 1):
        rise, usable = 0.0, True
        for values in latest.values():
            before, after = values[index], values[index + 1]
            if before is None or after is None:
                continue
            resets_moved = (before[2] and after[2]
                            and abs(after[2] - before[2]) > RESET_TOLERANCE)
            if after[1] < before[1] or resets_moved or max(before[1], after[1]) >= 100:
                usable = False
            rise += after[1] - before[1]
        intervals.append((moments[index], moments[index + 1], rise, usable))
    return intervals


def units(intervals: list[tuple], spend: np.ndarray, threshold: float,
          duration: timedelta = timedelta(0),
          total_columns: int | None = None) -> tuple[list[tuple[datetime, datetime, float]], np.ndarray]:
    """Consecutive usable intervals merged until each unit holds at least threshold API
    dollars of usage and lasts at least duration, with each unit's rise and each column's
    dollars. The usage is the sum of the first total_columns columns, all by default, so
    other breakdowns of the same dollars can ride along. A unit ends at an unusable
    interval, and one left short there is kept."""
    merged, rows = [], []
    current, dollars = None, None
    for (start, end, rise, usable), row in zip(intervals, spend):
        if not usable:
            if current:
                merged.append(current)
                rows.append(dollars)
            current = None
            continue
        if current:
            current, dollars = (current[0], end, current[2] + rise), dollars + row
        else:
            current, dollars = (start, end, rise), row.copy()
        if dollars[:total_columns].sum() >= threshold and current[1] - current[0] >= duration:
            merged.append(current)
            rows.append(dollars)
            current = None
    if current:
        merged.append(current)
        rows.append(dollars)
    return merged, np.array(rows).reshape(len(rows), spend.shape[1])


# The kinds of token a row's cost splits into, as the cache's api_<kind>_usd columns.
TOKEN_KINDS = ("input", "output", "cache_read", "cache_write")


def interval_spend(token_db: Any, tool: str,
                   intervals: list[tuple]) -> tuple[list[str], np.ndarray, np.ndarray, np.ndarray,
                                                     np.ndarray]:
    """Each model's API dollars of the tool's usage within each interval; the same dollars by
    token kind (TOKEN_KINDS, then any cost not split by kind); each model's cache-read
    dollars; and each model's dollars by kind over all intervals."""
    ensure_billing_column(token_db)
    token_db.execute("CREATE OR REPLACE TEMP TABLE rate_intervals (i INTEGER, s TIMESTAMPTZ, e TIMESTAMPTZ)")
    insert_rows(token_db, "rate_intervals", [(i, s, e) for i, (s, e, *_) in enumerate(intervals)])
    rows = token_db.execute(f"""
        SELECT r.i, coalesce(nullif(regexp_replace(t.model, '{EFFORT_SUFFIX}', ''), ''), 'unknown'),
               sum(coalesce(t.api_cost_usd, 0)),
               sum(coalesce(t.api_input_usd, 0)), sum(coalesce(t.api_output_usd, 0)),
               sum(coalesce(t.api_cache_read_usd, 0)),
               sum(coalesce(t.api_cache_write_usd, 0) + coalesce(t.api_cache_write_1h_usd, 0))
        FROM tokens t JOIN rate_intervals r
          ON try_cast(t.timestamp AS TIMESTAMPTZ) > r.s
         AND try_cast(t.timestamp AS TIMESTAMPTZ) <= r.e
        WHERE t.tool = ? AND {SUBSCRIPTION_USAGE.replace("billing", "t.billing")}
        GROUP BY ALL
    """, [tool]).fetchall()
    totals: dict[str, float] = {}
    for _, model, usd, *_ in rows:
        totals[model] = totals.get(model, 0.0) + usd
    overall = sum(totals.values()) or 1.0
    kept = sorted((m for m, usd in totals.items() if usd / overall >= MIN_MODEL_SHARE),
                  key=lambda m: -totals[m])
    names = kept + (["other"] if len(kept) < len(totals) else [])
    spend = np.zeros((len(intervals), len(names)))
    kinds = np.zeros((len(intervals), len(TOKEN_KINDS) + 1))
    reads = np.zeros((len(intervals), len(names)))
    mix = np.zeros((len(names), len(TOKEN_KINDS) + 1))
    for index, model, usd, *parts in rows:
        column = names.index(model if model in kept else "other")
        spend[index, column] += usd
        # AOP's recorded cost without a split, or rounding, stays apart from the kinds.
        split = [*parts, usd - sum(parts)]
        kinds[index] += split
        mix[column] += split
        reads[index, column] += parts[TOKEN_KINDS.index("cache_read")]
    return names, spend, kinds, reads, mix


def readout_lag(intervals: list[tuple], dollars: np.ndarray) -> timedelta:
    """How long readings trail usage on average: the mean time after the last usage at which
    the rise seen in the following idle READOUT_LAG showed, weighted by that rise."""
    trailing: list[tuple[timedelta, float]] = []
    last_use = None
    for (start, end, rise, usable), spent in zip(intervals, dollars):
        if spent > 0:
            last_use = end
        elif usable and last_use is not None and start - last_use < READOUT_LAG and rise > 0:
            trailing.append((end - last_use, rise))
    total = sum(rise for _, rise in trailing)
    if not total:
        return timedelta(0)
    return sum((age * rise for age, rise in trailing), timedelta(0)) / total


def idle_rate(intervals: list[tuple], dollars: np.ndarray) -> tuple[float, float]:
    """Points per hour risen while no local usage could still show, and the idle hours."""
    rise = hours = 0.0
    last_use = None
    for (start, end, interval_rise, usable), spent in zip(intervals, dollars):
        if spent > 0:
            last_use = end
        elif usable and (last_use is None or start - last_use >= READOUT_LAG):
            rise += interval_rise
            hours += (end - start).total_seconds() / 3600
    return (rise / hours if hours else 0.0), hours


def nnls(a: np.ndarray, b: np.ndarray, iterations: int = 200) -> np.ndarray:
    """Non-negative least squares by Lawson and Hanson's active-set method."""
    x = np.zeros(a.shape[1])
    passive = np.zeros(a.shape[1], dtype=bool)
    for _ in range(iterations):
        gradient = a.T @ (b - a @ x)
        candidates = ~passive & (gradient > 1e-12)
        if not candidates.any():
            break
        passive[np.argmax(np.where(candidates, gradient, -np.inf))] = True
        while True:
            z = np.zeros_like(x)
            z[passive] = np.linalg.lstsq(a[:, passive], b, rcond=None)[0]
            if (z[passive] > 0).all():
                x = z
                break
            negative = passive & (z <= 0)
            step = np.min(x[negative] / (x[negative] - z[negative]))
            x = x + step * (z - x)
            passive &= x > 1e-12
    return x


def block_length(series: np.ndarray) -> float:
    """Politis and White's expected block length for the stationary bootstrap."""
    n = len(series)
    centered = series - series.mean()
    variance = centered @ centered / n
    if n < 8 or variance == 0:
        return 1.0
    lags = min(n - 1, int(2 * math.sqrt(n)) + 10)
    acov = np.array([centered[:n - k] @ centered[k:] / n for k in range(lags + 1)])
    rho = acov / variance
    window = max(5, int(math.sqrt(math.log10(n))))
    bound = 2 * math.sqrt(math.log10(n) / n)
    m = next((k for k in range(1, lags - window + 1)
              if (np.abs(rho[k + 1:k + 1 + window]) < bound).all()), lags // 2)
    big_m = min(2 * m, lags)

    def flat_top(t: float) -> float:
        t = abs(t)
        return 1.0 if t <= 0.5 else 2 * (1 - t) if t <= 1 else 0.0

    g = sum(flat_top(k / big_m) * k * acov[k] for k in range(1, big_m + 1)) * 2
    spectrum = acov[0] + 2 * sum(flat_top(k / big_m) * acov[k] for k in range(1, big_m + 1))
    if spectrum <= 0:
        return 1.0
    return min(max((2 * g * g / (2 * spectrum * spectrum)) ** (1 / 3) * n ** (1 / 3), 1.0), n / 2)


def stationary_bootstrap(n: int, mean_block: float, rng: np.random.Generator) -> np.ndarray:
    """Indices of one stationary bootstrap resample: blocks of geometric length, wrapping."""
    starts_block = rng.random(n) < 1 / mean_block
    starts_block[0] = True
    block = np.cumsum(starts_block) - 1
    first = np.flatnonzero(starts_block)
    offset = np.arange(n) - first[block]
    return (rng.integers(n, size=len(first))[block] + offset) % n


def _ratio_range(dollars: np.ndarray, points: np.ndarray,
                 rng: np.random.Generator) -> tuple[float, float, float] | None:
    """Dollars per point over units in time order, with a stationary block bootstrap range,
    or None for fewer than five units or no rise."""
    if len(dollars) < 5 or points.sum() <= 0:
        return None
    block = block_length(points)
    draws = []
    for _ in range(BOOTSTRAP_DRAWS):
        pick = stationary_bootstrap(len(points), block, rng)
        if points[pick].sum() > 0:
            draws.append(dollars[pick].sum() / points[pick].sum())
    return (float(dollars.sum() / points.sum()), float(np.percentile(draws, 2.5)),
            float(np.percentile(draws, 97.5)))


def single_model_values(elementary: list[tuple], elementary_dollars: np.ndarray,
                        unit_spans: list[tuple], spend: np.ndarray, rise: np.ndarray,
                        lag: timedelta, seed: int) -> list[dict[str, Any]]:
    """Each model's value per point from the units it had to itself, as a check on the joint fit.

    A unit counts for a model when the model spent at least SINGLE_MODEL_SHARE of the unit's
    usage and of the usage in the readout lag before it, whose rise can still show in the
    unit. The value is the units' dollars over their rise, with a stationary block bootstrap
    range over them in time order."""
    ends = np.array([end.timestamp() for _, end, *_ in elementary])
    cumulative = np.vstack([np.zeros(spend.shape[1]), np.cumsum(elementary_dollars, axis=0)])
    rng = np.random.default_rng(seed)
    checks = []
    for index in range(spend.shape[1]):
        own = []
        for unit, (start, _, _) in enumerate(unit_spans):
            before = (cumulative[np.searchsorted(ends, start.timestamp(), side="right")]
                      - cumulative[np.searchsorted(ends, (start - lag).timestamp(), side="right")])
            window = spend[unit] + before
            if spend[unit].sum() > 0 and window[index] >= SINGLE_MODEL_SHARE * window.sum():
                own.append(unit)
        check: dict[str, Any] = {"alone_units": len(own)}
        priced = _ratio_range(spend[own, index], rise[own], rng)
        if priced:
            check.update(zip(("alone_usd_per_point", "alone_usd_per_point_low",
                              "alone_usd_per_point_high"), priced))
        checks.append(check)
    return checks


def _joint_fit(a: np.ndarray, b: np.ndarray,
               rng: np.random.Generator) -> tuple[np.ndarray, np.ndarray, np.ndarray, float]:
    """Coefficients by non-negative least squares, their 95% bootstrap bounds, and the
    bootstrap's expected block length."""
    estimate = nnls(a, b)
    mean_block = block_length(b)
    draws = np.array([nnls(a[i], b[i]) for i in (
        stationary_bootstrap(len(b), mean_block, rng) for _ in range(BOOTSTRAP_DRAWS))])
    low, high = np.percentile(draws, [2.5, 97.5], axis=0)
    return estimate, low, high, mean_block


def _decorrelated(rises: np.ndarray, correlation: float) -> np.ndarray:
    """Series along the last axis less correlation times their previous value."""
    out = rises.copy()
    out[..., 1:] -= correlation * rises[..., :-1]
    out[..., 0] *= math.sqrt(1 - correlation ** 2)
    return out


def _correlated(noise: np.ndarray, correlation: float) -> np.ndarray:
    """The series _decorrelated turns into these rows."""
    out = noise.copy()
    out[:, 0] /= math.sqrt(1 - correlation ** 2)
    for unit in range(1, out.shape[1]):
        out[:, unit] += correlation * out[:, unit - 1]
    return out


class _Stretch:
    """A stretch of units as the break test sees them: weighted, with one term per boundary
    for every model's rise changing by one factor from there on."""

    def __init__(self, a: np.ndarray, b: np.ndarray, rng: np.random.Generator) -> None:
        a = a[:, a.any(axis=0)]
        self.n, self.p = a.shape
        self.splits = np.arange(BREAK_MIN_UNITS, self.n - BREAK_MIN_UNITS + 1)
        self.searchable = self.p > 0 and len(self.splits) > 0 and self.n > self.p + 2
        if not self.searchable:
            return
        self.rng = rng
        expected = a @ nnls(a, b)
        # A unit's noise grows with its rise.
        weight = 1 / np.sqrt(np.maximum(expected,
                                        max(BREAK_LEVEL_FLOOR * expected.mean(), 1e-12)))
        self.a, self.b, self.expected = a * weight[:, None], b * weight, expected * weight
        self.terms = self.expected[:, None] * (np.arange(self.n)[:, None] >= self.splits)
        self.designs: dict[float, tuple[np.ndarray, np.ndarray, np.ndarray]] = {}
        self.correlation = self._calibrate()

    def _design(self, correlation: float) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
        """At a correlation, the projection on the models' own rises, and each boundary's
        term with them taken out and its sum of squares."""
        if correlation not in self.designs:
            a = _decorrelated(self.a.T, correlation).T
            projection = a @ np.linalg.pinv(a)
            terms = _decorrelated(self.terms.T, correlation).T
            terms = terms - projection @ terms
            self.designs[correlation] = (projection, terms,
                                         np.maximum((terms * terms).sum(axis=0), 1e-12))
        return self.designs[correlation]

    def _fit(self, rises: np.ndarray,
             correlation: float) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
        """For each row of rises, the residuals of the fit without a break, each boundary's
        term's product with them, and the residual sum of squares with that term added."""
        projection, terms, squares = self._design(correlation)
        rises = _decorrelated(rises, correlation)
        residuals = rises - rises @ projection
        products = residuals @ terms
        with_break = (residuals * residuals).sum(axis=1)[:, None] - products ** 2 / squares
        return residuals, products, np.maximum(with_break, 1e-12)

    def f(self, rises: np.ndarray, correlation: float) -> np.ndarray:
        _, products, with_break = self._fit(rises, correlation)
        return (products ** 2 / self._design(correlation)[2] / with_break
                * (self.n - self.p - 1))

    def residuals(self, rises: np.ndarray, correlation: float) -> tuple[np.ndarray, np.ndarray,
                                                                       np.ndarray]:
        """For each row of rises, the residuals with its best boundary's term added, that
        boundary's place among splits, and the term's coefficient."""
        residuals, products, with_break = self._fit(rises, correlation)
        best = with_break.argmin(axis=1)
        _, terms, squares = self._design(correlation)
        coefficient = products[np.arange(len(rises)), best] / squares[best]
        return residuals - coefficient[:, None] * terms[:, best].T, best, coefficient

    def measured(self, rises: np.ndarray) -> np.ndarray:
        """The lag-1 correlation of each row's residuals with its best break taken out."""
        residuals, _, _ = self.residuals(rises, 0.0)
        return ((residuals[:, 1:] * residuals[:, :-1]).sum(axis=1)
                / np.maximum((residuals * residuals).sum(axis=1), 1e-12))

    def simulated(self, signs: np.ndarray, correlation: float) -> np.ndarray:
        """Rises without a break: the residuals of the fit without one, with their units'
        signs replaced, and correlated again."""
        residuals = self._fit(self.b[None], correlation)[0][0]
        leverage = np.minimum(np.diag(self._design(correlation)[0]), 0.99)
        return _correlated(residuals / np.sqrt(1 - leverage) * signs, correlation)

    def _calibrate(self) -> float:
        """The correlation behind the one measured, which fitting the models and the best
        break biases. The same map serves the recorded and the simulated windows."""
        true = np.linspace(BREAK_CORRELATIONS[0], BREAK_CORRELATIONS[-1], 5)
        signs = self.rng.choice([-1.0, 1.0], size=(100, self.n))
        means = [self.measured(self.simulated(signs, value)).mean() for value in true]
        self.known = (np.maximum.accumulate(means) + 1e-9 * np.arange(len(true)), true)
        return float(self.corrected(self.b[None])[0])

    def corrected(self, rises: np.ndarray) -> np.ndarray:
        value = np.interp(self.measured(rises), *self.known)
        return BREAK_CORRELATIONS[np.abs(value[:, None] - BREAK_CORRELATIONS).argmin(axis=1)]


def find_break(a: np.ndarray, b: np.ndarray, rng: np.random.Generator) -> dict[str, Any] | None:
    """The most likely break in a stretch of units and its p-value; None for a stretch too
    short to search."""
    stretch = _Stretch(a, b, rng)
    if not stretch.searchable:
        return None
    recorded = stretch.f(stretch.b[None], stretch.correlation)[0]
    rises = stretch.simulated(rng.choice([-1.0, 1.0], size=(BREAK_DRAWS, stretch.n)),
                              stretch.correlation)
    correlations = stretch.corrected(rises)
    reached = sum(int((stretch.f(rises[correlations == value], value).max(axis=1)
                       >= recorded.max()).sum()) for value in np.unique(correlations))
    return {"split": int(stretch.splits[recorded.argmax()]), "f": float(recorded.max()),
            "p_value": (1 + reached) / (BREAK_DRAWS + 1), "boundaries": len(stretch.splits)}


def _long_run_variance(series: np.ndarray) -> float:
    """Newey and West's long-run variance, with their rule-of-thumb lag window."""
    n = len(series)
    centered = series - series.mean()
    lags = min(n - 1, int(4 * (n / 100) ** (2 / 9)))
    return max(0.0, float(centered @ centered / n + 2 * sum(
        (1 - lag / (lags + 1)) * (centered[lag:] @ centered[:-lag]) / n
        for lag in range(1, lags + 1))))


def place_break(a: np.ndarray, b: np.ndarray, rng: np.random.Generator) -> int:
    """A stretch's best boundary for one break."""
    stretch = _Stretch(a, b, rng)
    return int(stretch.splits[stretch.f(stretch.b[None], stretch.correlation)[0].argmax()])


def break_range(a: np.ndarray, b: np.ndarray, split: int,
                rng: np.random.Generator) -> tuple[int, int]:
    """The 95% range of a break's boundary: those whose fits leave at most BREAK_RANGE_LR
    times eta squared more residual than the break's own. Eta squared is the long-run
    variance of the residuals times the change in fit over that change's mean square (Bai
    1997; Hansen 2000), from the side of the break where it is larger: noise can differ many
    times over across a plan change, and the units between the break and a boundary can come
    from either side while the break's own place is uncertain."""
    stretch = _Stretch(a, b, rng)
    place = int(np.flatnonzero(stretch.splits == split)[0])
    residuals, products, with_break = stretch._fit(stretch.b[None], stretch.correlation)
    _, terms, squares = stretch._design(stretch.correlation)
    coefficient = products[0, place] / squares[place]
    residuals = residuals[0] - coefficient * terms[:, place]
    # The change is what the factor does to every unit, on both sides of the break.
    change = coefficient * _decorrelated(stretch.expected, stretch.correlation)
    eta = max(_long_run_variance(change[side] * residuals[side])
              / max(float(np.mean(change[side] ** 2)), 1e-12)
              for side in (slice(0, split), slice(split, None)))
    near = stretch.splits[with_break[0] <= with_break[0, place] + BREAK_RANGE_LR * eta]
    return int(near.min()), int(near.max())


def value_change(a: np.ndarray, b: np.ndarray, split: int,
                 rng: np.random.Generator) -> tuple[float, float, float]:
    """How many times the value per point before a boundary it is after it, and the 95% range
    of that factor for this boundary. Every model's rise after the boundary is scaled by one
    ratio, the one of a fine grid whose fit leaves the least residual. The range refits rises
    simulated from that fit and its residuals, corrected for leverage, with random signs and
    as correlated as the stretch's."""
    stretch = _Stretch(a, b, rng)
    a, b = stretch.a, stretch.b
    ratios = np.geomspace(0.01, 100, 921)
    inverse = np.linalg.pinv(a[:split].T @ a[:split]
                             + ratios[:, None, None] ** 2 * (a[split:].T @ a[split:]),
                             hermitian=True)

    def fitted(rises: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
        products = rises[:, :split] @ a[:split] + ratios[:, None, None] * (rises[:, split:]
                                                                           @ a[split:])
        values = products @ inverse
        best = (products * values).sum(axis=2).argmax(axis=0)
        return best, values[best, np.arange(len(rises))]

    (best,), (values,) = fitted(b[None])
    after = np.arange(stretch.n) >= split
    scale = np.where(after, ratios[best], 1.0)
    expected = a @ values * scale
    terms = _decorrelated(np.vstack([a.T * scale, expected * after]), stretch.correlation).T
    leverage = np.minimum((terms * np.linalg.pinv(terms).T).sum(axis=1), 0.99)
    residuals = _decorrelated(b - expected, stretch.correlation) / np.sqrt(1 - leverage)
    signs = rng.choice([-1.0, 1.0], size=(BREAK_DRAWS, stretch.n))
    simulated, _ = fitted(expected + _correlated(residuals * signs, stretch.correlation))
    low, high = np.percentile(1 / ratios[simulated], [2.5, 97.5])
    return float(1 / ratios[best]), float(low), float(high)


def find_breaks(a: np.ndarray, b: np.ndarray,
                rng: np.random.Generator) -> tuple[list[dict[str, Any]], dict[str, Any] | None]:
    """The breaks in time order, each at its best boundary between its neighbors with its
    95% range and the change in value per point, and the whole window's own most likely
    break, which stands for a window without one."""
    n = len(b)
    edges = [0, n]
    searched: dict[tuple[int, int], dict[str, Any] | None] = {}
    accepted: dict[int, dict[str, Any]] = {}
    while True:
        candidates = []
        for start, stop in zip(edges, edges[1:]):
            if (start, stop) not in searched:
                searched[start, stop] = find_break(a[start:stop], b[start:stop], rng)
            tested = searched[start, stop]
            if tested:
                # The smallest p-value counts first; at the simulations' floor, the largest F.
                candidates.append((tested["p_value"], -tested["f"], start, stop))
        if not candidates:
            break
        p_value, _, start, stop = min(candidates)
        if p_value >= BREAK_ALPHA / (len(edges) - 1):
            break
        split = start + searched[start, stop]["split"]
        accepted[split] = searched[start, stop]
        edges = sorted([*edges, split])
    whole = searched[0, n]
    if whole is None:
        return [], None
    # Each break moves to its best boundary between its neighbors, in time order, so breaks
    # stay ordered and at least BREAK_MIN_UNITS apart. Ranges follow the final places and
    # move none of them.
    tests = [accepted[split] for split in edges[1:-1]]
    for place in range(1, len(edges) - 1):
        start, stop = edges[place - 1], edges[place + 1]
        edges[place] = start + place_break(a[start:stop], b[start:stop], rng)

    def described(start: int, split: int, stop: int, tested: dict[str, Any]) -> dict[str, Any]:
        part = a[start:stop], b[start:stop], split - start, rng
        earliest, latest = break_range(*part)
        change, low, high = value_change(*part)
        return {"split": split, "earliest": earliest + start, "latest": latest + start,
                "p_value": tested["p_value"], "boundaries": tested["boundaries"],
                "at_edge": not BREAK_MIN_UNITS < split < n - BREAK_MIN_UNITS,
                "value_change": change, "value_change_low": low, "value_change_high": high}

    found = [described(*edges[place - 1:place + 2], tests[place - 1])
             for place in range(1, len(edges) - 1)]
    return found, described(0, whole["split"], n, whole)


def _per_point(coefficient: float) -> float | None:
    return 1 / coefficient if coefficient > 0 else None


def fit_window(token_db: Any, connection: sqlite3.Connection, provider: str, bucket_id: str,
               start: datetime | None, end: datetime | None, points: float = 5,
               seed: int = 0, kinds: bool = False, breaks: bool = False) -> dict[str, Any]:
    series = account_readings(connection, provider, bucket_id, start, end)
    tool = PROVIDER_TO_TOOL[provider]
    intervals = reading_intervals(series)
    result: dict[str, Any] = {
        "provider": provider, "tool": tool, "bucket_id": bucket_id,
        "from": _time_text(start) if start else None, "to": _time_text(end) if end else None,
        "accounts": {account: sorted({r[3] or "unrecorded" for r in readings})
                     for account, readings in series.items()},
        "points_per_unit": points,
        "units": 0,
        "models": [],
    }
    if not intervals:
        return result
    names, interval_dollars, interval_kinds, interval_reads, model_mix = interval_spend(
        token_db, tool, intervals)
    usable = np.array([interval[3] for interval in intervals])
    rises = np.array([interval[2] for interval in intervals])
    if not usable.any() or rises[usable].sum() <= 0:
        return result
    drift, idle_hours = idle_rate(intervals, interval_dollars.sum(axis=1))
    lag = readout_lag(intervals, interval_dollars.sum(axis=1))
    # Enough usage for about points of rise at the window's overall value per point. A unit's rise
    # from usage in its last lag shows in the next unit, about lag over its length, so a
    # unit lasts long enough to keep that near LAG_SHARE.
    threshold = points * interval_dollars[usable].sum() / rises[usable].sum()
    elementary = intervals
    intervals, columns = units(
        intervals, np.hstack([interval_dollars, interval_kinds, interval_reads]), threshold,
        lag / LAG_SHARE, total_columns=len(names))
    spend = columns[:, :len(names)]
    kind_spend = columns[:, len(names):len(names) + interval_kinds.shape[1]]
    read_spend = columns[:, len(names) + interval_kinds.shape[1]:]
    result["units"] = len(intervals)
    if len(intervals) < 20:
        return result
    hours = np.array([(e - s).total_seconds() / 3600 for s, e, *_ in intervals])
    a = spend
    b = np.array([rise for _, _, rise in intervals]) - drift * hours
    rng = np.random.default_rng(seed)
    estimate, low, high, mean_block = _joint_fit(a, b, rng)
    per_point = _per_point
    # Each half of the window, split where half its usage is reached, fitted on its own:
    # a model whose halves' ranges do not overlap changed value within the window.
    split = int(np.searchsorted(np.cumsum(spend.sum(axis=1)), spend.sum() / 2))
    halves: list[tuple | None] = []
    for part in (slice(0, split), slice(split, None)):
        halves.append(_joint_fit(a[part], b[part], rng) if len(b[part]) >= 10 else None)

    alone = single_model_values(elementary, interval_dollars, intervals, spend, b, lag, seed)
    result.update({
        "readout_lag_minutes": lag.total_seconds() / 60,
        "points": float(sum(rise for _, _, rise in intervals)),
        "api_usd": float(spend.sum()),
        "mean_block_units": mean_block,
        "models": [{
            "model": name,
            "api_usd": float(spend[:, index].sum()),
            "usd_per_point": per_point(estimate[index]),
            # A smaller coefficient is a higher value, so the bounds swap.
            "usd_per_point_low": per_point(high[index]),
            "usd_per_point_high": per_point(low[index]),
            **alone[index],
            **({"halves": [{
                "from": _time_text(intervals[0 if part == 0 else split][0]),
                "api_usd": float(spend[slice(0, split) if part == 0 else slice(split, None), index].sum()),
                "usd_per_point": per_point(half[0][index]),
                "usd_per_point_low": per_point(half[2][index]),
                "usd_per_point_high": per_point(half[1][index]),
            } for part, half in enumerate(halves)]} if all(halves) else {}),
        } for index, name in enumerate(names)],
        "unlogged_points_per_hour": drift,
        "idle_hours": idle_hours,
    })
    if kinds:
        result["kinds"] = kind_check(names, spend, kind_spend, read_spend, model_mix, b, rng)
    if breaks:
        found, first = find_breaks(a, b, rng)
        result["breaks"] = {"breaks": [], "largest": None, "segments": []}
        if first:
            edges = [0, *(result["split"] for result in found), len(b)]

            def segment(start: int, stop: int) -> dict[str, Any]:
                estimate, low, high, _ = _joint_fit(a[start:stop], b[start:stop], rng)
                return {"from": _time_text(intervals[start][0]),
                        "api_usd": float(spend[start:stop].sum()),
                        "points": float(b[start:stop].sum()),
                        "token_kind_shares": {
                            kind: float(share) for kind, share in zip(
                                TOKEN_KINDS, kind_spend[start:stop].sum(axis=0)
                                / max(kind_spend[start:stop].sum(), 1e-12))},
                        "models": [{"model": name,
                                    "api_usd": float(spend[start:stop, index].sum()),
                                    "units": int((spend[start:stop, index] > 0).sum()),
                                    "usd_per_point": per_point(estimate[index]),
                                    "usd_per_point_low": per_point(high[index]),
                                    "usd_per_point_high": per_point(low[index])}
                                   for index, name in enumerate(names)]}

            def described(result: dict[str, Any]) -> dict[str, Any]:
                return {"from": _time_text(intervals[result["split"]][0]),
                        # A change at a boundary may have happened in either unit beside it.
                        "earliest": _time_text(intervals[result["earliest"] - 1][0]),
                        "latest": _time_text(intervals[result["latest"]][1]),
                        **{key: result[key] for key in (
                            "p_value", "boundaries", "at_edge", "value_change",
                            "value_change_low", "value_change_high")}}

            result["breaks"] = {
                "breaks": [described(result) for result in found],
                "largest": described(first),
                "segments": [segment(start, stop) for start, stop in zip(edges, edges[1:])]
                            if found else [],
            }
    return result


def kind_check(names: list[str], spend: np.ndarray, kind_spend: np.ndarray,
               read_spend: np.ndarray, model_mix: np.ndarray, rise: np.ndarray,
               rng: np.random.Generator) -> dict[str, Any]:
    """Whether a window counts each kind of token at its list price, and whether the models'
    values per point still differ once cache reads are valued on their own.

    The first fit values each kind's list-price dollars within each model, on the units in
    which that model spent at least SINGLE_MODEL_SHARE, so that a difference between models
    cannot pass for one between kinds: kinds the window counts at list price share one
    value per point. The second fits each model's dollars other than cache reads, with all
    models' cache reads as one more term: model values that move together here differed by
    their share of cache reads. Each model's value is also predicted from its own mix of
    kinds at the kind values of the model with the most usage valued by kind: a model whose
    fitted value matches its prediction differs from that model only by its mix."""
    def priced(labels: list[str], a: np.ndarray) -> list[dict[str, Any]]:
        estimate, low, high, _ = _joint_fit(a, rise, rng)
        return [{"name": label, "api_usd": float(a[:, index].sum()),
                 "usd_per_point": _per_point(estimate[index]),
                 "usd_per_point_low": _per_point(high[index]),
                 "usd_per_point_high": _per_point(low[index])}
                for index, label in enumerate(labels)]

    labels = [*TOKEN_KINDS, "not split"]
    by_kind = {}
    for column, name in enumerate(names):
        own = spend[:, column] >= SINGLE_MODEL_SHARE * spend.sum(axis=1)
        own &= spend[:, column] > 0
        if own.sum() < MIN_KIND_UNITS:
            continue
        a = kind_spend[own]
        present = [index for index in range(len(labels))
                   if a[:, index].sum() > MIN_MODEL_SHARE * a.sum()]
        estimate, low, high, _ = _joint_fit(a[:, present], rise[own], rng)
        by_kind[name] = {"units": int(own.sum()), "kinds": [
            {"name": labels[index], "api_usd": float(a[:, index].sum()),
             "usd_per_point": _per_point(estimate[place]),
             "usd_per_point_low": _per_point(high[place]),
             "usd_per_point_high": _per_point(low[place])}
            for place, index in enumerate(present)]}
    predicted = {}
    if by_kind:
        reference, fit = next(iter(by_kind.items()))
        # A kind the fit found no rise from moves the window by nothing: weight zero.
        weights = {row["name"]: 1 / row["usd_per_point"] if row["usd_per_point"] else 0.0
                   for row in fit["kinds"]}
        for column, name in enumerate(names):
            shares = {label: model_mix[column, index] for index, label in enumerate(labels)
                      if label in weights}
            total = sum(shares.values())
            if total > 0:
                per_dollar = sum(share / total * weights[label] for label, share in shares.items())
                predicted[name] = 1 / per_dollar if per_dollar else None
    reads = read_spend.sum(axis=1, keepdims=True)
    return {
        "by_kind": by_kind,
        "mix_reference": next(iter(by_kind), None),
        "mix_predicted_usd_per_point": predicted,
        "models_without_cache_reads": priced(
            [*names, "cache_read (all models)"], np.hstack([spend - read_spend, reads])),
    }


def print_kinds(check: dict[str, Any]) -> None:
    def money(value: float | None, missing: str) -> str:
        return f"${value:,.2f}" if value is not None else missing

    sections = [(f"{model}, by token kind, in the {fit['units']} units it ran alone", fit["kinds"])
                for model, fit in check["by_kind"].items()]
    if not sections:
        print(f"  by token kind: no model ran alone in {MIN_KIND_UNITS} units or more")
    sections.append(("by model, with cache reads valued apart", check["models_without_cache_reads"]))
    for title, rows in sections[:-1]:
        print(f"  {title}:")
        for row in rows:
            print(f"    {row['name']:<26} ${row['api_usd']:>9,.0f}"
                  f"  {money(row['usd_per_point'], 'no rise'):>10} of API usage per point"
                  f"  (95% {money(row['usd_per_point_low'], 'no rise')} to"
                  f" {money(row['usd_per_point_high'], 'unbounded')})")
    if check["mix_predicted_usd_per_point"]:
        print(f"  each model's mix of token kinds at {check['mix_reference']}'s kind values "
              f"(its own value if it differs from {check['mix_reference']} only by mix):")
        for name, value in check["mix_predicted_usd_per_point"].items():
            print(f"    {name:<26} {money(value, 'none'):>10} of API usage per point")
    for title, rows in sections[-1:]:
        print(f"  {title}:")
        for row in rows:
            print(f"    {row['name']:<26} ${row['api_usd']:>9,.0f}"
                  f"  {money(row['usd_per_point'], 'no rise'):>10} of API usage per point"
                  f"  (95% {money(row['usd_per_point_low'], 'no rise')} to"
                  f" {money(row['usd_per_point_high'], 'unbounded')})")


def _bounds(values: dict[str, Any]) -> tuple[float, float]:
    """A value range's bounds, where a missing bound is unbounded: no rise in any draw, or
    in some, is no limit on the value per point."""
    low, high = values["usd_per_point_low"], values["usd_per_point_high"]
    return (math.inf if low is None else low, math.inf if high is None else high)


def apart(first: dict[str, Any], second: dict[str, Any]) -> bool:
    """Whether two value ranges do not overlap."""
    (low, high), (other_low, other_high) = _bounds(first), _bounds(second)
    return high < other_low or other_high < low


def disagrees(model: dict[str, Any]) -> bool:
    """Whether a model's joint-fit range and its single-model range do not overlap."""
    return apart(model, {"usd_per_point_low": model["alone_usd_per_point_low"],
                         "usd_per_point_high": model["alone_usd_per_point_high"]})


def changed(model: dict[str, Any]) -> bool:
    """Whether a model's value ranges in the window's two halves do not overlap, among
    models with at least 5% of their usage in each half."""
    halves = model.get("halves")
    if not halves or min(h["api_usd"] for h in halves) < 0.05 * model["api_usd"]:
        return False
    return apart(*halves)


def print_breaks(report: dict[str, Any]) -> None:
    def money(value: float | None, missing: str) -> str:
        return f"${value:,.2f}" if value is not None else missing

    def when(text: str) -> str:
        return text[:16].replace("T", " ")

    def located(found: dict[str, Any]) -> str:
        edge = ", at the edge of the search" if found["at_edge"] else ""
        return (f"{when(found['from'])} (95% between {when(found['earliest'])} and "
                f"{when(found['latest'])}), value per point x{found['value_change']:.2f} "
                f"(95% x{found['value_change_low']:.2f} to x{found['value_change_high']:.2f} at "
                f"that date), p = {found['p_value']:.3f} over {found['boundaries']} "
                f"boundaries{edge}")

    if not report["largest"]:
        print("  too few units to search for a break")
        return
    if not report["breaks"]:
        print(f"  no break: the largest change is at {located(report['largest'])}")
        return

    def moved(before: dict[str, Any], after: dict[str, Any]) -> bool:
        # A model moved when it ran in a few units on each side and its ranges do not overlap.
        return (min(before["units"], after["units"]) >= BREAK_MOVED_UNITS
                and apart(before, after))

    segments = report["segments"]
    for number, found in enumerate(report["breaks"]):
        print(f"  BREAK: {located(found)}")
        before, after = (segments[side]["token_kind_shares"] for side in (number, number + 1))
        print("    share of usage, before and after: " + ", ".join(
            f"{kind.replace('_', ' ')} {before[kind]:.0%} and {after[kind]:.0%}"
            for kind in ("cache_read", "output")))
    rates = [part["api_usd"] / part["points"] for part in segments
             if part["points"] > 0 and part["api_usd"] > 0]
    if rates and max(rates) > BREAK_UNIT_SPREAD * min(rates):
        # Units hold about the same dollars throughout, sized at the window's overall value,
        # so a stretch worth far less per point has far larger units and fewer of them.
        print(f"  the stretches' values per point differ more than {BREAK_UNIT_SPREAD:g} times, "
              "so their units differ in size as much; fit each stretch with --from and --to")
    for number, part in enumerate(segments):
        until = segments[number + 1]["from"] if number + 1 < len(segments) else None
        print(f"    from {when(part['from'])}{f' to {when(until)}' if until else ''}:")
        for model in part["models"]:
            if not model["api_usd"]:
                continue
            previous = next((m for m in segments[number - 1]["models"]
                             if m["model"] == model["model"]), None) if number else None
            mark = " MOVED" if previous and moved(previous, model) else ""
            print(f"      {model['model']:<26} {money(model['usd_per_point'], 'no rise'):>10}"
                  f" ({money(model['usd_per_point_low'], 'no rise')} to"
                  f" {money(model['usd_per_point_high'], 'unbounded')}){mark}")


def print_fit(result: dict[str, Any]) -> None:
    span = f"{result['from'] or 'start'} to {result['to'] or 'now'}"
    plans = ", ".join(f"{a[:8]} {'/'.join(p)}" for a, p in result["accounts"].items())
    print(f"{result['tool']} {result['bucket_id']}, {span}: {result['units']} units of usage "
          f"worth about {result['points_per_unit']:g} points; "
          f"accounts {plans}")
    if not result["models"]:
        print("  too few units to fit")
        return
    print(f"  {result['points']:.0f} points, ${result['api_usd']:,.0f} of local usage, "
          f"bootstrap blocks of {result['mean_block_units']:.1f} units")

    def money(value: float | None, missing: str) -> str:
        return f"${value:,.2f}" if value is not None else missing

    print(f"  readings trail usage by {result['readout_lag_minutes']:.0f} minutes on average, "
          f"so each unit lasts at least {result['readout_lag_minutes'] / LAG_SHARE / 60:.1f} hours")
    # No value means the fit found no rise from that model's usage.
    for model in result["models"]:
        line = (f"  {model['model']:<28} ${model['api_usd']:>9,.0f}"
                f"  {money(model['usd_per_point'], 'no rise'):>10} of API usage per point"
                f"  (95% {money(model['usd_per_point_low'], 'no rise')} to"
                f" {money(model['usd_per_point_high'], 'unbounded')})")
        if "alone_usd_per_point" in model:
            line += (f"; alone in {model['alone_units']} units {money(model['alone_usd_per_point'], '')}"
                     f" ({money(model['alone_usd_per_point_low'], '')} to"
                     f" {money(model['alone_usd_per_point_high'], '')})")
            if disagrees(model):
                line += " DISAGREES"
        print(line)
        if changed(model):
            print("    CHANGED within the window: "
                  + ", then ".join(f"from {h['from'][:10]} {money(h['usd_per_point'], 'no rise')}"
                                   f" ({money(h['usd_per_point_low'], 'no rise')} to"
                                   f" {money(h['usd_per_point_high'], 'unbounded')})"
                                   for h in model["halves"])
                  + "; fit each stretch with --from and --to")
    print(f"  {UNLOGGED}, over {result['idle_hours']:.0f} idle hours: "
          f"{result['unlogged_points_per_hour']:.3f}")
