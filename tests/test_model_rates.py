import io
import math
from contextlib import redirect_stdout
from datetime import datetime, timedelta, timezone

import duckdb
import numpy as np

from clanker_analytics import model_rates
from clanker_analytics.quota import connect
from clanker_analytics.rows import insert_rows

from support import Case

START = datetime(2026, 10, 1, tzinfo=timezone.utc)
PRICES = {"claude-opus-5-5": 40.0, "claude-sonnet-5-5": 15.0}


def _text(moment: datetime) -> str:
    return moment.strftime("%Y-%m-%dT%H:%M:%SZ")


class TestModelRates(Case):
    def _pool(self, read_weight=1.0, mix_minutes=60, opus_alone=0.3, limit_cuts=(),
              output_shares=((START, (0.05, 0.6)),)):
        """Two accounts on one plan, each in use half of every day for three weeks, read
        every five minutes in whole points a minute behind their usage. Each mix_minutes
        runs a random mix of the two models, or Opus alone with probability opus_alone.
        Their weeks reset on different days. Each request's cost is output, in a share drawn
        for the stretch, and cache reads; the limit counts a dollar of cache reads as
        read_weight dollars of output. limit_cuts lists (time, factor): from each time, the
        same usage takes factor times the points. output_shares lists (time, range): from
        each time, stretches draw their share of output from that range."""
        rng = np.random.default_rng(1)
        quota = connect(self.tmp_path / "quota.sqlite3")
        tokens = duckdb.connect()
        tokens.execute("CREATE TABLE tokens (tool VARCHAR, model VARCHAR, timestamp VARCHAR, "
                       "api_cost_usd DOUBLE, api_input_usd DOUBLE, api_output_usd DOUBLE, "
                       "api_cache_read_usd DOUBLE, api_cache_write_usd DOUBLE, "
                       "api_cache_write_1h_usd DOUBLE)")
        used = {"a": 0.0, "b": 0.0}
        resets = {"a": START + timedelta(days=7), "b": START + timedelta(days=10)}
        requests, samples = [], []
        for minute in range(0, 21 * 24 * 60, 5):
            now = START + timedelta(minutes=minute)
            account = "a" if now.hour < 12 else "b"
            for name in used:
                if now >= resets[name]:
                    used[name], resets[name] = 0.0, resets[name] + timedelta(days=7)
            # Readings show the points of usage up to a minute before.
            for name in used:
                samples.append((name, _text(now), math.floor(used[name]), _text(resets[name])))
            if minute % mix_minutes == 0:
                # Each stretch runs its own mix of the two models.
                mix = {model: rng.uniform(0, 1) for model in PRICES}
                # The stretch's share of output, so that a unit's kinds vary between units.
                output_share = rng.uniform(*next(
                    shares for at, shares in reversed(output_shares) if now >= at))
                if rng.random() < opus_alone:
                    mix["claude-sonnet-5-5"] = 0.0
            for model, price in PRICES.items():
                if mix[model] and rng.random() < 0.6:
                    usd = 3 * rng.exponential(mix[model])
                    output = usd * output_share
                    requests.append(("Claude Code", model, _text(now + timedelta(minutes=1)), usd,
                                     0.0, output, usd - output, 0.0, 0.0))
                    cut = next((factor for at, factor in reversed(limit_cuts) if now >= at), 1)
                    used[account] += cut * (output + read_weight * (usd - output)) / price
        quota.executemany("""
            INSERT INTO quota_samples (provider, account_key, bucket_id, bucket_label, scope_type,
                scope_id, window_kind, window_seconds, effective_at, collected_at, used_pct,
                resets_at, source, source_sample_id, status, plan)
            VALUES ('anthropic', ?, '1w', 'Week', 'account', '', 'fixed', 604800, ?, ?, ?, ?,
                    'test', ?, 'ok', 'max_20x')""",
            [(name, at, at, pct, reset, f"{name}{at}") for name, at, pct, reset in samples])
        insert_rows(tokens, "tokens", requests)
        return quota, tokens

    def test_recovers_each_models_price_across_accounts_and_a_reset(self):
        quota, tokens = self._pool()

        result = model_rates.fit_window(tokens, quota, "anthropic", "1w", None, None)

        prices = {model["model"]: model for model in result["models"]}
        assert set(prices) == set(PRICES)
        for model, price in PRICES.items():
            assert abs(prices[model]["usd_per_point"] / price - 1) < 0.1, prices[model]
            assert prices[model]["usd_per_point_low"] <= price <= prices[model]["usd_per_point_high"]
        assert result["accounts"] == {"a": ["max_20x"], "b": ["max_20x"]}

    def test_prices_token_kinds_within_a_model_and_tells_mix_from_model(self):
        # Cache reads count half as much per dollar as output.
        quota, tokens = self._pool(read_weight=0.5, mix_minutes=360, opus_alone=0.6)

        check = model_rates.fit_window(tokens, quota, "anthropic", "1w", None, None, points=2,
                                       kinds=True)["kinds"]

        opus = {row["name"]: row for row in check["by_kind"]["claude-opus-5-5"]["kinds"]}
        for kind, price in (("output", 40), ("cache_read", 80)):
            assert opus[kind]["usd_per_point_low"] <= price <= opus[kind]["usd_per_point_high"]
        assert opus["cache_read"]["usd_per_point"] > opus["output"]["usd_per_point"]
        # Sonnet's mix at Opus's kind prices predicts an Opus-like price, far from its own.
        assert check["mix_predicted_usd_per_point"]["claude-sonnet-5-5"] > 40

    def test_finds_a_limit_cut_and_its_date(self):
        cut = START + timedelta(days=12)
        quota, tokens = self._pool(limit_cuts=[(cut, 2)])

        report = model_rates.fit_window(tokens, quota, "anthropic", "1w", None, None,
                                        breaks=True)["breaks"]

        [found] = report["breaks"]
        assert found["p_value"] < 0.05
        assert abs(model_rates._parse_time(found["from"]) - cut) < timedelta(hours=12)
        earliest, latest = (model_rates._parse_time(found[key]) for key in ("earliest", "latest"))
        assert earliest <= cut <= latest
        assert latest - earliest < timedelta(days=3)
        for part, scale in zip(report["segments"], (1, 2)):
            for model in part["models"]:
                price = PRICES[model["model"]] / scale
                assert model["usd_per_point_low"] <= price <= model["usd_per_point_high"]

    def test_finds_each_of_two_limit_cuts(self):
        # The same usage takes 1.5 times the points from day 7 and 2.5 times from day 14.
        quota, tokens = self._pool(limit_cuts=[(START + timedelta(days=7), 1.5),
                                               (START + timedelta(days=14), 2.5)])

        report = model_rates.fit_window(tokens, quota, "anthropic", "1w", None, None,
                                        breaks=True)["breaks"]

        found = [model_rates._parse_time(result["from"]) for result in report["breaks"]]
        assert len(found) == 2
        for at, day in zip(found, (7, 14)):
            assert abs(at - (START + timedelta(days=day))) < timedelta(hours=12)

    def test_close_breaks_stay_ordered_and_apart(self):
        rng = np.random.default_rng(4)
        a = rng.exponential(1, (150, 2))
        level = a @ np.array([1.0, 0.5])
        level[60:] *= 3
        level[85:] *= 3
        b = level + rng.normal(0, 0.1, 150) * np.sqrt(level)

        found, _ = model_rates.find_breaks(a, b, rng)

        splits = [result["split"] for result in found]
        assert splits == sorted(splits) and len(splits) == 2
        assert all(later - earlier >= model_rates.BREAK_MIN_UNITS
                   for earlier, later in zip([0, *splits], [*splits, 150]))
        for result, truth in zip(found, (60, 85)):
            assert result["earliest"] <= truth <= result["latest"]

    def test_a_plan_change_keeps_its_place_when_the_models_change_with_it(self):
        # From unit 90 every value per point falls twelvefold and most usage moves to another
        # model, after a small change at unit 60.
        rng = np.random.default_rng(8)
        a = rng.exponential(1, (130, 3)) * [1.0, 0.1, 0.2] + 0.02
        a[90:] = a[90:][:, [1, 0, 2]]
        level = a @ np.array([1.0, 0.8, 0.5])
        level[60:] *= 1.6
        level[90:] *= 12
        b = level * (1 + 0.15 * rng.normal(size=130))

        found, _ = model_rates.find_breaks(a, b, rng)

        splits = [result["split"] for result in found]
        assert splits == sorted(splits) and 90 in splits
        assert all(later - earlier >= model_rates.BREAK_MIN_UNITS
                   for earlier, later in zip([0, *splits], [*splits, 130]))

    def test_a_break_is_found_through_a_change_of_models(self):
        # Usage moves to other models at the same time as every value per point halves.
        rng = np.random.default_rng(3)
        a = rng.exponential(1, (80, 4)) + 0.2
        a[45:, 0] = 0
        a[:30, 3] = 0
        level = a @ np.array([1.0, 0.5, 0.3, 0.8])
        level[40:] *= 2
        b = level * (1 + 0.2 * rng.normal(size=80))

        [found], _ = model_rates.find_breaks(a, b, rng)

        assert found["earliest"] <= 40 <= found["latest"]
        assert found["value_change_low"] < 0.5 < found["value_change_high"]
        assert found["value_change_high"] < 0.75

    def test_a_shift_in_cache_reads_is_a_break_only_with_any_cause(self):
        # The limit counts a dollar of cache reads as a fifth of a dollar of output, and their
        # share of usage falls from most of it to little on day 10.
        quota, tokens = self._pool(read_weight=0.2, output_shares=(
            (START, (0.05, 0.3)), (START + timedelta(days=10), (0.6, 0.9))))

        def breaks(**options):
            return model_rates.fit_window(tokens, quota, "anthropic", "1w", None, None,
                                          breaks=True, **options)["breaks"]["breaks"]

        assert breaks() == []
        [found] = breaks(any_cause=True)
        assert found["value_change_high"] < 0.8

    def test_a_break_does_not_pass_for_correlation(self):
        rng = np.random.default_rng(5)
        a = rng.exponential(1, (160, 2)) + 0.2
        level = a @ np.array([1.0, 0.5])
        level[80:] *= 3

        independent = model_rates._Stretch(a, level * (1 + 0.2 * rng.normal(size=160)), rng)
        noise = rng.normal(size=160)
        for unit in range(1, 160):
            noise[unit] += 0.6 * noise[unit - 1]
        correlated = model_rates._Stretch(a, level * (1 + 0.2 * noise), rng)

        assert abs(independent.correlation) < 0.2
        assert 0.4 < correlated.correlation < 0.8

    def test_finds_no_break_in_unchanged_limits(self):
        quota, tokens = self._pool()

        report = model_rates.fit_window(tokens, quota, "anthropic", "1w", None, None,
                                        breaks=True)["breaks"]

        assert report["breaks"] == [] and report["largest"]["p_value"] >= 0.05

    def test_a_break_prints_its_size_and_the_mix_of_usage_on_each_side(self):
        def model(low, high):
            return {"model": "m", "api_usd": 50.0, "units": 10, "usd_per_point": (low + high) / 2,
                    "usd_per_point_low": low, "usd_per_point_high": high}

        def printed(before, after):
            found = {"from": "2026-10-09T08:00:00Z", "earliest": "2026-10-05T19:39:00Z",
                     "latest": "2026-10-12T02:26:00Z", "p_value": 0.01, "boundaries": 100,
                     "at_edge": False, "value_change": 0.5, "value_change_low": 0.4,
                     "value_change_high": 0.6}
            out = io.StringIO()
            with redirect_stdout(out):
                model_rates.print_breaks({"breaks": [found], "largest": found, "segments": [
                    {"from": "2026-08-20T18:41:00Z", "api_usd": 50.0, "points": 5.0,
                     "models": [before], "token_kind_shares": {"cache_read": 0.6, "output": 0.1}},
                    {"from": found["from"], "api_usd": 50.0, "points": 5.0, "models": [after],
                     "token_kind_shares": {"cache_read": 0.3, "output": 0.2}}]})
            return out.getvalue()

        apart = printed(model(10, 12), model(4, 6))
        overlapping = printed(model(10, 40), model(9, 11))

        assert "value per point x0.50 (95% x0.40 to x0.60 at that date)" in apart
        assert "cache read 60% and 30%, output 10% and 20%" in apart
        assert "MOVED" in apart and "MOVED" not in overlapping

    def test_units_are_cut_by_usage_and_stop_at_an_unusable_interval(self):
        at = [START + timedelta(hours=hour) for hour in range(6)]
        intervals = [(at[0], at[1], 1.0, True), (at[1], at[2], 0.0, True),
                     (at[2], at[3], 0.0, False), (at[3], at[4], 2.0, True),
                     (at[4], at[5], 1.0, True)]
        spend = np.array([[3.0, 1.0], [2.0, 0.0], [9.0, 9.0], [1.0, 1.0], [6.0, 0.0]])

        merged, dollars = model_rates.units(intervals, spend, 5)

        assert merged == [(at[0], at[2], 1.0), (at[3], at[5], 3.0)]
        assert dollars.tolist() == [[5.0, 1.0], [7.0, 1.0]]

    def test_intervals_across_a_reset_or_at_a_full_window_are_unusable(self):
        week = START + timedelta(days=7)
        later = week + timedelta(days=7)
        readings = {"a": [(START + timedelta(hours=hour), used, resets, None)
                          for hour, used, resets in ((0, 98, week), (1, 99, week), (2, 100, week),
                                                     (3, 3, later), (4, 4, later))]}

        assert [(rise, usable) for _, _, rise, usable in model_rates.reading_intervals(readings)] == [
            (1.0, True), (1.0, False), (-97.0, False), (1.0, True)]

    def test_intervals_across_a_manual_reset_with_the_same_reset_time_are_unusable(self):
        week = START + timedelta(days=7)
        readings = {"a": [(START + timedelta(hours=hour), used, week, None)
                          for hour, used in ((0, 80), (1, 95), (2, 0), (3, 2))]}

        assert [(rise, usable) for _, _, rise, usable in model_rates.reading_intervals(readings)] == [
            (15.0, True), (-95.0, False), (2.0, True)]

    def test_idle_rate_counts_only_time_long_after_usage(self):
        at = [START + timedelta(hours=hour) for hour in range(9)]
        # Usage in the first hour, a lagging rise an hour later, then an idle rise.
        intervals = [(at[i], at[i + 1], rise, True)
                     for i, rise in enumerate([1.0, 0.0, 1.0, 0.0, 0.0, 0.5, 0.5, 0.0])]
        spent = np.array([5.0, 0, 0, 0, 0, 0, 0, 0])

        rate, hours = model_rates.idle_rate(intervals, spent)

        assert (rate, hours) == (0.25, 4.0)

    def test_readout_lag_is_the_rise_weighted_time_after_usage(self):
        at = [START + timedelta(minutes=10 * step) for step in range(6)]
        intervals = [(at[i], at[i + 1], rise, True) for i, rise in enumerate([0.0, 3.0, 1.0, 0.0, 0.0])]
        spent = np.array([5.0, 0, 0, 0, 0])

        # 3 points by 10 minutes after the usage ended and 1 by 20 minutes.
        assert model_rates.readout_lag(intervals, spent) == timedelta(minutes=12.5)

    def test_a_price_counts_as_changed_only_when_both_halves_disagree_and_hold_usage(self):
        def model(first, second, usd=(50.0, 50.0)):
            return {"api_usd": sum(usd), "halves": [
                {"api_usd": usd[0], "usd_per_point_low": first[0], "usd_per_point_high": first[1]},
                {"api_usd": usd[1], "usd_per_point_low": second[0], "usd_per_point_high": second[1]}]}

        assert model_rates.changed(model((1.0, 2.0), (3.0, None)))
        assert not model_rates.changed(model((1.0, 2.0), (1.5, 4.0)))
        assert not model_rates.changed(model((1.0, 2.0), (3.0, 4.0), usd=(99.0, 1.0)))

    def test_nnls_keeps_coefficients_non_negative(self):
        a = np.array([[1.0, 0.0], [0.0, 1.0], [1.0, 1.0]])
        b = np.array([2.0, -1.0, 1.0])

        x = model_rates.nnls(a, b)

        assert x[1] == 0 and abs(x[0] - 1.5) < 1e-9
