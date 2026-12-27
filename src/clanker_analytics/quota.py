"""Record provider quota snapshots and compare them with local token usage."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
from urllib.parse import quote
import subprocess
import sys
from typing import Any, Iterable

from clanker_analytics.pricing import normalize_plan, plan_price
from clanker_analytics.rows import insert_rows


DEFAULT_LOOKBACKS = (3600, 6 * 3600, 24 * 3600)
STATE_DIR = Path(os.environ.get("XDG_STATE_HOME", Path.home() / ".local" / "state"))
DEFAULT_DB_PATH = STATE_DIR / "clanker-analytics" / "quota.sqlite3"

# A reading at least this many points below the one before it, with the period's reset time
# unchanged, is a manual reset such as a banked reset.
MANUAL_RESET_DROP = 25

# Usage the subscription paid for: requests made after a plan's quota ran out are billed to
# credits, so they show what the plan holds beyond its limit, not within it.
SUBSCRIPTION_USAGE = "coalesce(billing, '') != 'credits'"


def ensure_billing_column(db: Any) -> None:
    columns = {row[0] for row in db.execute("DESCRIBE tokens").fetchall()}
    if "billing" not in columns:
        db.execute("ALTER TABLE tokens ADD COLUMN billing VARCHAR")


# Tools on Google plans, whose tier ids name different plans.
GOOGLE_TOOLS = {"Agy", "Gemini"}

PROVIDER_TO_TOOL = {
    "anthropic": "Claude Code",
    "openai": "Codex",
    "antigravity": "Agy",
    "zai": "Zcode",
    "muse": "Muse",
    "opencode": "OpenCode",
    "cursor": "Cursor",
    "devin": "Devin",
}

PROVIDER_SHORT_NAMES = {
    "anthropic": "claude",
    "openai": "codex",
    "antigravity": "agy",
    "zai": "zcode",
    "muse": "muse",
    "opencode": "opencode",
    "cursor": "cursor",
    "devin": "devin",
}

# Snapshots are recorded every five minutes; a rise across a longer gap than this between
# two snapshots is not counted as use, since nothing recorded when it happened.
LOGGED_IN_GAP_SECONDS = 900
# Rises this close together belong to one stretch of use, which covers the flat readings
# between them while usage stays within one reported percentage point.
ACTIVE_GAP_SECONDS = 1800
CACHE_DIR = Path(os.environ.get("XDG_CACHE_HOME", Path.home() / ".cache"))


@dataclass(frozen=True)
class QuotaSample:
    provider: str
    account_key: str
    bucket_id: str
    bucket_label: str
    scope_type: str
    scope_id: str
    window_kind: str
    window_seconds: int | None
    effective_at: str
    collected_at: str
    used_pct: float
    resets_at: str | None
    source: str
    source_sample_id: str
    status: str = "ok"
    plan: str | None = None


def parse_duration(value: str) -> int:
    """Parse a compact positive duration such as 3h or 7d."""
    match = re.fullmatch(r"([1-9][0-9]*)([mhdw])", value)
    if not match:
        raise ValueError("duration must be a positive integer followed by m, h, d, or w")
    amount = int(match.group(1))
    multiplier = {"m": 60, "h": 3600, "d": 86400, "w": 604800}[match.group(2)]
    return amount * multiplier


def format_duration(seconds: int) -> str:
    for suffix, unit in (("w", 604800), ("d", 86400), ("h", 3600), ("m", 60)):
        if seconds % unit == 0:
            return f"{seconds // unit}{suffix}"
    return f"{seconds}s"


def _parse_time(value: str | int | float | None) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return datetime.fromtimestamp(value, timezone.utc)
    text = str(value).strip()
    if not text:
        return None
    if text.isdigit():
        return datetime.fromtimestamp(int(text), timezone.utc)
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _time_text(value: str | int | float | datetime | None, fallback: datetime | None = None) -> str:
    parsed = value if isinstance(value, datetime) else _parse_time(value)
    parsed = parsed or fallback or datetime.now(timezone.utc)
    return parsed.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _rounded_time(value: str | int | float | None, seconds: int) -> str | None:
    parsed = _parse_time(value)
    if parsed is None:
        return None
    timestamp = round(parsed.timestamp() / seconds) * seconds
    return _time_text(datetime.fromtimestamp(timestamp, timezone.utc))


def _sample_id(provider: str, account_key: str, bucket_id: str, scope_id: str,
               effective_at: str, used_pct: float, resets_at: str | None) -> str:
    raw = json.dumps(
        [provider, account_key, bucket_id, scope_id, effective_at, used_pct, resets_at],
        separators=(",", ":"),
    )
    return hashlib.sha256(raw.encode()).hexdigest()[:24]


def _make_sample(
    *,
    provider: str,
    account_key: str,
    bucket_id: str,
    bucket_label: str,
    scope_type: str,
    scope_id: str,
    window_kind: str,
    window_seconds: int | None,
    effective_at: str,
    collected_at: str,
    used_pct: float,
    resets_at: str | int | float | None,
    source: str,
    plan: str | None = None,
) -> QuotaSample:
    reset_text = _time_text(resets_at) if _parse_time(resets_at) else None
    return QuotaSample(
        provider=provider,
        account_key=account_key,
        bucket_id=bucket_id,
        bucket_label=bucket_label,
        scope_type=scope_type,
        scope_id=scope_id,
        window_kind=window_kind,
        window_seconds=window_seconds,
        effective_at=effective_at,
        collected_at=collected_at,
        used_pct=max(0.0, min(100.0, float(used_pct))),
        resets_at=reset_text,
        source=source,
        source_sample_id=_sample_id(
            provider, account_key, bucket_id, scope_id, effective_at, float(used_pct), reset_text
        ),
        plan=plan,
    )


def _claude_window(bucket_id: str) -> tuple[str, int | None, str]:
    """The length and model scope of a window ccusage before 0.4.0 named session, 7d or
    7d_<model>."""
    if bucket_id == "session":
        return bucket_id, 5 * 3600, ""
    if bucket_id == "7d":
        return bucket_id, 7 * 86400, ""
    if bucket_id.startswith("7d_"):
        return bucket_id, 7 * 86400, bucket_id[3:].replace("_", " ").title()
    return bucket_id, None, ""


USAGE_SCHEMA = "usage-v1"
WINDOW_NAMES = {5 * 3600: "5-hour", 7 * 86400: "weekly"}


def window_bucket(scope: str | None, seconds: int | None, name: str) -> tuple[str, str]:
    """The bucket id and label of a quota window: its length, such as 5h or 1w, or its
    name when it has no fixed length, prefixed by the models it covers when it covers
    only some."""
    length = format_duration(seconds) if seconds else name
    name = WINDOW_NAMES.get(seconds, name) if seconds else name
    return (f"{scope}:{length}", f"{scope} {name}") if scope else (length, name)


def normalize_usage_v1(provider: str, data: dict[str, Any],
                       collected_at: datetime) -> list[QuotaSample]:
    """Samples from a usage-v1 document, the format every clanker-usage provider prints.

    A window is named by its length, such as 5h or 1w, prefixed by the models it covers
    when it covers only some, and by its name when it has no fixed length.
    """
    effective_at = _time_text(data.get("retrieved_at"), collected_at)
    plan = data.get("plan")
    samples = []
    for window in data.get("windows") or []:
        seconds = window.get("seconds")
        scope = window.get("scope")
        bucket_id, bucket_label = window_bucket(scope, seconds, str(window["name"]))
        samples.append(_make_sample(
            provider=provider,
            account_key=str(data.get("account") or "default"),
            bucket_id=bucket_id,
            bucket_label=bucket_label,
            scope_type="model" if scope else "account",
            scope_id=scope or "",
            window_kind="fixed" if seconds else "unknown",
            window_seconds=seconds,
            effective_at=effective_at,
            collected_at=_time_text(collected_at),
            used_pct=window["used_pct"],
            # Claude reports one reset a few milliseconds apart from reading to reading.
            resets_at=_rounded_time(window.get("resets_at"), 1),
            source=str(data.get("status") or "unknown"),
            plan=normalize_plan(plan) if plan else None,
        ))
    return samples


# The clanker-usage provider that reports each recorded provider's quota.
QUOTA_PROVIDERS = {
    "anthropic": "claude",
    "openai": "codex",
    "antigravity": "agy",
    "zai": "zcode",
    "muse": "muse-code",
    # Recorded under clanker-usage's own provider names.
    "opencode": "opencode",
    "cursor": "cursor",
    "devin": "devin",
}


def claude_login() -> tuple[str | None, str | None]:
    """The organization and email of the Claude login in use, from Claude Code's
    .claude.json.

    The organization keys Claude snapshots recorded before clanker-usage named the
    account, and the email labels the account. Claude Code keeps .claude.json in CLAUDE_CONFIG_DIR when that is set, else in home.
    """
    override = os.environ.get("CLAUDE_CONFIG_DIR")
    path = Path(override) / ".claude.json" if override else Path.home() / ".claude.json"
    try:
        account = json.loads(path.read_text()).get("oauthAccount") or {}
    except (OSError, ValueError):
        return None, None
    return account.get("organizationUuid") or None, account.get("emailAddress") or None


def usage_document(name: str, timeout: int = 30) -> dict[str, Any]:
    """The usage-v1 document clanker-usage prints for a provider, such as claude. It is
    printed even when the provider's usage is unavailable, which exits with status 1."""
    result = subprocess.run([sys.executable, "-m", "clanker_usage", name, "json"],
                            capture_output=True, text=True, timeout=timeout)
    try:
        data = json.loads(result.stdout)
    except json.JSONDecodeError:
        data = None
    if not isinstance(data, dict) or data.get("schema") != USAGE_SCHEMA:
        detail = result.stderr.strip().splitlines()[-1] if result.stderr.strip() else "no usage-v1 document"
        raise RuntimeError(f"{name}: {detail}")
    return data


def collect_provider(provider: str, timeout: int = 30) -> list[QuotaSample]:
    collected_at = datetime.now(timezone.utc)
    data = usage_document(QUOTA_PROVIDERS[provider], timeout)
    # A stale document still carries the last windows the provider returned.
    if data.get("status") == "unavailable":
        raise RuntimeError(f"{provider}: {data.get('error') or 'usage unavailable'}")
    return normalize_usage_v1(provider, data, collected_at)


ANTIGRAVITY_RENAMES = (
    ("gemini-5h", "Gemini", "5h", "5-hour"),
    ("gemini-weekly", "Gemini", "1w", "weekly"),
    ("3p-5h", "Claude and GPT", "5h", "5-hour"),
    ("3p-weekly", "Claude and GPT", "1w", "weekly"),
)


def connect(path: Path = DEFAULT_DB_PATH, read_only: bool = False) -> sqlite3.Connection:
    path = Path(path).expanduser()
    if read_only:
        uri = "file:" + quote(str(path.absolute())) + "?mode=ro"
        connection = sqlite3.connect(uri, uri=True)
        connection.row_factory = sqlite3.Row
        return connection
    path.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(path)
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA journal_mode=WAL")
    connection.execute("""
        CREATE TABLE IF NOT EXISTS quota_samples (
            id INTEGER PRIMARY KEY,
            provider TEXT NOT NULL,
            account_key TEXT NOT NULL,
            bucket_id TEXT NOT NULL,
            bucket_label TEXT NOT NULL,
            scope_type TEXT NOT NULL,
            scope_id TEXT NOT NULL,
            window_kind TEXT NOT NULL,
            window_seconds INTEGER,
            effective_at TEXT NOT NULL,
            collected_at TEXT NOT NULL,
            used_pct REAL NOT NULL,
            resets_at TEXT,
            source TEXT NOT NULL,
            source_sample_id TEXT NOT NULL UNIQUE,
            status TEXT NOT NULL,
            plan TEXT
        )
    """)
    if "plan" not in {row[1] for row in connection.execute("PRAGMA table_info(quota_samples)")}:
        connection.execute("ALTER TABLE quota_samples ADD COLUMN plan TEXT")
    connection.execute("""
        CREATE INDEX IF NOT EXISTS quota_samples_lookup
        ON quota_samples(provider, account_key, bucket_id, scope_type, scope_id, effective_at)
    """)
    connection.execute("""
        CREATE TABLE IF NOT EXISTS quota_accounts (
            provider TEXT NOT NULL,
            account_key TEXT NOT NULL,
            label TEXT NOT NULL,
            PRIMARY KEY (provider, account_key)
        )
    """)
    if connection.execute("PRAGMA user_version").fetchone()[0] < 2:
        # Antigravity's usage-v1 windows are named by scope and length; earlier
        # snapshots take the same names so each window's history stays one series.
        for old, scope, length, name in ANTIGRAVITY_RENAMES:
            connection.execute("""
                UPDATE quota_samples
                SET bucket_id = ?, bucket_label = ?, scope_type = 'model', scope_id = ?
                WHERE provider = 'antigravity' AND bucket_id = ?
            """, (f"{scope}:{length}", f"{scope} {name}", scope, old))
    if connection.execute("PRAGMA user_version").fetchone()[0] < 3:
        # Codex's usage-v1 windows are named by length and scope, where the stored ids
        # named their slot, such as primary, whose length depends on the plan.
        for old, scope, seconds in connection.execute("""
            SELECT DISTINCT bucket_id, scope_id, window_seconds FROM quota_samples
            WHERE provider = 'openai' AND window_seconds IS NOT NULL
        """).fetchall():
            bucket_id, label = window_bucket(scope or None, seconds, old)
            connection.execute("""
                UPDATE quota_samples SET bucket_id = ?, bucket_label = ?
                WHERE provider = 'openai' AND bucket_id = ? AND scope_id = ?
                  AND window_seconds = ?
            """, (bucket_id, label, old, scope, seconds))
    if connection.execute("PRAGMA user_version").fetchone()[0] < 4:
        # Claude's usage-v1 windows are 5h, 1w and <model>:1w, where earlier snapshots
        # were session, 7d and 7d_<model>.
        for (old,) in connection.execute("""
            SELECT DISTINCT bucket_id FROM quota_samples WHERE provider = 'anthropic'
        """).fetchall():
            _, seconds, scope = _claude_window(old)
            if seconds:
                bucket_id, label = window_bucket(scope or None, seconds, old)
                connection.execute("""
                    UPDATE quota_samples
                    SET bucket_id = ?, bucket_label = ?, scope_type = ?, scope_id = ?
                    WHERE provider = 'anthropic' AND bucket_id = ?
                """, (bucket_id, label, "model" if scope else "account", scope, old))
    connection.execute("PRAGMA user_version = 4")
    return connection


def insert_samples(connection: sqlite3.Connection, samples: Iterable[QuotaSample]) -> int:
    before = connection.total_changes
    connection.executemany("""
        INSERT OR IGNORE INTO quota_samples (
            provider, account_key, bucket_id, bucket_label, scope_type, scope_id,
            window_kind, window_seconds, effective_at, collected_at, used_pct,
            resets_at, source, source_sample_id, status, plan
        ) VALUES (
            :provider, :account_key, :bucket_id, :bucket_label, :scope_type, :scope_id,
            :window_kind, :window_seconds, :effective_at, :collected_at, :used_pct,
            :resets_at, :source, :source_sample_id, :status, :plan
        )
    """, [asdict(sample) for sample in samples])
    connection.commit()
    return connection.total_changes - before


def cached_claude_samples(skip: Iterable[str] = ()) -> list[QuotaSample]:
    """Samples from the document clanker-usage keeps for each Claude account it has seen,
    such as one used through another CLAUDE_CONFIG_DIR, other than the accounts in skip.

    A document keeps the time the provider returned it, so an unchanged file gives the
    same samples as before and adds none.
    """
    samples = []
    collected_at = datetime.now(timezone.utc)
    for path in sorted((CACHE_DIR / "clanker-usage" / "claude").glob("*.json")):
        try:
            data = json.loads(path.read_text())
        except (OSError, ValueError):
            continue
        if (isinstance(data, dict) and data.get("schema") == USAGE_SCHEMA and data.get("account")
                and data.get("account") not in skip and data.get("status") != "unavailable"):
            samples.extend(normalize_usage_v1("anthropic", data, collected_at))
    return samples


def record_quota(path: Path = DEFAULT_DB_PATH, providers: Iterable[str] | None = None) -> tuple[int, list[str]]:
    selected = list(providers or QUOTA_PROVIDERS)
    samples = []
    errors = []
    accounts: set[str] = set()
    for provider in selected:
        try:
            collected = collect_provider(provider)
        except (RuntimeError, subprocess.TimeoutExpired, OSError) as error:
            errors.append(str(error))
            continue
        samples.extend(collected)
        if provider == "anthropic":
            accounts = {sample.account_key for sample in collected}
    if "anthropic" in selected:
        samples.extend(cached_claude_samples(skip=accounts))
    with connect(path) as connection:
        inserted = insert_samples(connection, samples)
        adopt_unnamed_history(connection, samples)
        organization, email = claude_login()
        if len(accounts) == 1:
            account = accounts.pop()
            # Snapshots before ccusage 0.4.0 were stored under the login's organization;
            # it now names the account itself, so the same login's history moves to it.
            if organization and organization != account:
                connection.execute("""
                    UPDATE quota_samples SET account_key = ?
                    WHERE provider = 'anthropic' AND account_key = ?
                """, (account, organization))
                connection.execute("""
                    DELETE FROM quota_accounts WHERE provider = 'anthropic' AND account_key = ?
                """, (organization,))
            if email:
                connection.execute("INSERT OR REPLACE INTO quota_accounts VALUES ('anthropic', ?, ?)",
                                   (account, email))
    return inserted, errors


def adopt_unnamed_history(connection: sqlite3.Connection, samples: Iterable[QuotaSample]) -> int:
    """Give a provider's snapshots recorded without an account to the account it now names.

    Usage packages that did not report an account were stored as "default". When a
    provider names one account and has never recorded another, its earlier snapshots are
    that account's, so its windows continue as one series. Returns the snapshots relabeled.
    """
    named: dict[str, set[str]] = {}
    for sample in samples:
        named.setdefault(sample.provider, set()).add(sample.account_key)
    changed = 0
    for provider, accounts in named.items():
        if len(accounts) != 1 or "default" in accounts:
            continue
        stored = {row[0] for row in connection.execute(
            "SELECT DISTINCT account_key FROM quota_samples WHERE provider = ?", (provider,))}
        if stored == {"default", *accounts}:
            changed += connection.execute("""
                UPDATE quota_samples SET account_key = ?
                WHERE provider = ? AND account_key = 'default'
            """, (next(iter(accounts)), provider)).rowcount
    connection.commit()
    return changed


def recorded_plan(provider: str, plan: str | None) -> str | None:
    """A stored reading's plan. Versions up to 0.5.11 recorded Google's g1-ultra-tier, the
    $200 Ultra tier, as "ultra"."""
    return "ultra_200" if provider == "antigravity" and plan == "ultra" else plan


def _sample_dict(row: sqlite3.Row) -> dict[str, Any]:
    sample = dict(row)
    sample["plan"] = recorded_plan(sample["provider"], sample["plan"])
    return sample


_MAX_TEXT = "\U0010ffff"


def _distinct_series(
    connection: sqlite3.Connection,
    providers: Iterable[str] | None = None,
    windows: Iterable[tuple[str, str]] | None = None,
) -> list[tuple[str, str, str, str, str]]:
    """List distinct (provider, account_key, bucket_id, scope_type, scope_id) keys via loose index scan."""
    window_set = set(windows) if windows is not None else None
    provider_list = (
        sorted({provider for provider, _ in window_set})
        if window_set is not None
        else (sorted(set(providers)) if providers is not None else None)
    )
    series: list[tuple[str, str, str, str, str]] = []
    if provider_list is not None:
        for provider in provider_list:
            row = connection.execute("""
                SELECT provider, account_key, bucket_id, scope_type, scope_id
                FROM quota_samples
                WHERE provider = ?
                ORDER BY provider, account_key, bucket_id, scope_type, scope_id, effective_at
                LIMIT 1
            """, (provider,)).fetchone()
            while row is not None:
                key = (row[0], row[1], row[2], row[3], row[4])
                if window_set is None or (key[0], key[2]) in window_set:
                    series.append(key)
                row = connection.execute("""
                    SELECT provider, account_key, bucket_id, scope_type, scope_id
                    FROM quota_samples
                    WHERE provider = ?
                      AND (account_key, bucket_id, scope_type, scope_id, effective_at)
                        > (?, ?, ?, ?, ?)
                    ORDER BY provider, account_key, bucket_id, scope_type, scope_id, effective_at
                    LIMIT 1
                """, (provider, key[1], key[2], key[3], key[4], _MAX_TEXT)).fetchone()
        return series
    row = connection.execute("""
        SELECT provider, account_key, bucket_id, scope_type, scope_id
        FROM quota_samples
        ORDER BY provider, account_key, bucket_id, scope_type, scope_id, effective_at
        LIMIT 1
    """).fetchone()
    while row is not None:
        key = (row[0], row[1], row[2], row[3], row[4])
        series.append(key)
        row = connection.execute("""
            SELECT provider, account_key, bucket_id, scope_type, scope_id
            FROM quota_samples
            WHERE (provider, account_key, bucket_id, scope_type, scope_id, effective_at)
                > (?, ?, ?, ?, ?, ?)
            ORDER BY provider, account_key, bucket_id, scope_type, scope_id, effective_at
            LIMIT 1
        """, (*key, _MAX_TEXT)).fetchone()
    return series


def _account_series(
    connection: sqlite3.Connection,
    provider: str,
    account_key: str,
) -> list[tuple[str, str, str]]:
    """List distinct (bucket_id, scope_type, scope_id) keys for one account via loose index scan."""
    series: list[tuple[str, str, str]] = []
    row = connection.execute("""
        SELECT bucket_id, scope_type, scope_id
        FROM quota_samples
        WHERE provider = ? AND account_key = ?
        ORDER BY provider, account_key, bucket_id, scope_type, scope_id, effective_at
        LIMIT 1
    """, (provider, account_key)).fetchone()
    while row is not None:
        key = (row[0], row[1], row[2])
        series.append(key)
        row = connection.execute("""
            SELECT bucket_id, scope_type, scope_id
            FROM quota_samples
            WHERE provider = ? AND account_key = ?
              AND (bucket_id, scope_type, scope_id, effective_at) > (?, ?, ?, ?)
            ORDER BY provider, account_key, bucket_id, scope_type, scope_id, effective_at
            LIMIT 1
        """, (provider, account_key, key[0], key[1], key[2], _MAX_TEXT)).fetchone()
    return series


def latest_samples(connection: sqlite3.Connection,
                   windows: Iterable[tuple[str, str]] | None = None) -> list[dict[str, Any]]:
    series = _distinct_series(connection, windows=windows)
    samples = []
    for key in series:
        row = connection.execute("""
            SELECT * FROM quota_samples
            WHERE provider = ? AND account_key = ? AND bucket_id = ?
              AND scope_type = ? AND scope_id = ?
            ORDER BY effective_at DESC, id DESC
            LIMIT 1
        """, key).fetchone()
        if row is not None:
            samples.append(_sample_dict(row))
    return sorted(samples, key=lambda sample: (
        sample["provider"], sample["bucket_id"], sample["scope_id"]))


def _fixed_window_floor(current: dict[str, Any]) -> str | None:
    """Lower bound on effective_at for samples belonging to current's fixed window."""
    if not current.get("resets_at") or not current.get("window_seconds"):
        return None
    reset = _parse_time(current["resets_at"])
    if reset is None:
        return None
    # One-day safety margin covers any small reset-time jitter.
    return _time_text(reset - timedelta(seconds=current["window_seconds"] + 86400))


def manual_reset_start(connection: sqlite3.Connection, current: dict[str, Any]) -> datetime | None:
    """When the current fixed window was last emptied without moving its reset time.

    The boundary is the last reading before the drop, so usage after it belongs to the
    fresh allowance. Recorder snapshots are ordered by their provider time; a drop at the
    latest reading is a reset even before another low reading confirms it.
    """
    if not current["resets_at"]:
        return None
    floor = _fixed_window_floor(current)
    clauses = [
        "provider = ?", "account_key = ?", "bucket_id = ?",
        "scope_type = ?", "scope_id = ?",
    ]
    params: list[Any] = [
        current["provider"], current["account_key"], current["bucket_id"],
        current["scope_type"], current["scope_id"],
    ]
    if floor is not None:
        clauses.append("effective_at >= ?")
        params.append(floor)
    clauses.append("effective_at <= ?")
    params.append(current["effective_at"])
    clauses.append("abs((julianday(resets_at) - julianday(?)) * 86400.0) <= 60.0")
    params.append(current["resets_at"])
    rows = connection.execute(
        f"SELECT effective_at, used_pct FROM quota_samples WHERE {' AND '.join(clauses)} ORDER BY effective_at, id",
        params,
    ).fetchall()
    start = None
    for index in range(1, len(rows)):
        before, after = rows[index - 1][1], rows[index][1]
        if after > before - MANUAL_RESET_DROP:
            continue
        following = rows[index + 1][1] if index + 1 < len(rows) else None
        if following is None or following <= before - MANUAL_RESET_DROP:
            start = rows[index - 1][0]
    return _parse_time(start) if start else None


def historical_sample(connection: sqlite3.Connection, current: dict[str, Any],
                      target: datetime, segment_start: datetime | None) -> dict[str, Any] | None:
    segment_reset = (
        current["resets_at"]
        if current["window_kind"] == "fixed" or current["provider"] == "openai"
        else None
    )
    segment_start_text = _time_text(segment_start) if segment_start else None
    floor = _fixed_window_floor(current) if segment_reset else None
    clauses = [
        "provider = ?", "account_key = ?", "bucket_id = ?",
        "scope_type = ?", "scope_id = ?", "effective_at <= ?",
    ]
    params: list[Any] = [
        current["provider"], current["account_key"], current["bucket_id"],
        current["scope_type"], current["scope_id"], _time_text(target),
    ]
    if segment_start_text is not None and (floor is None or segment_start_text >= floor):
        clauses.append("effective_at > ?")
        params.append(segment_start_text)
    elif floor is not None:
        clauses.append("effective_at >= ?")
        params.append(floor)
    if segment_reset is not None:
        clauses.append("abs((julianday(resets_at) - julianday(?)) * 86400.0) <= 60.0")
        params.append(segment_reset)
    clauses.append("id != ?")
    params.append(current["id"])
    row = connection.execute(
        f"SELECT * FROM quota_samples WHERE {' AND '.join(clauses)} ORDER BY effective_at DESC, id DESC LIMIT 1",
        params,
    ).fetchone()
    return _sample_dict(row) if row else None


def oldest_segment_sample(connection: sqlite3.Connection,
                          current: dict[str, Any],
                          segment_start: datetime | None) -> dict[str, Any] | None:
    segment_reset = (
        current["resets_at"]
        if current["window_kind"] == "fixed" or current["provider"] == "openai"
        else None
    )
    segment_start_text = _time_text(segment_start) if segment_start else None
    floor = _fixed_window_floor(current) if segment_reset else None
    clauses = [
        "provider = ?", "account_key = ?", "bucket_id = ?",
        "scope_type = ?", "scope_id = ?",
    ]
    params: list[Any] = [
        current["provider"], current["account_key"], current["bucket_id"],
        current["scope_type"], current["scope_id"],
    ]
    if segment_start_text is not None and (floor is None or segment_start_text >= floor):
        clauses.append("effective_at > ?")
        params.append(segment_start_text)
    elif floor is not None:
        clauses.append("effective_at >= ?")
        params.append(floor)
    if segment_reset is not None:
        clauses.append("abs((julianday(resets_at) - julianday(?)) * 86400.0) <= 60.0")
        params.append(segment_reset)
    clauses.append("id != ?")
    params.append(current["id"])
    row = connection.execute(
        f"SELECT * FROM quota_samples WHERE {' AND '.join(clauses)} ORDER BY effective_at ASC, id ASC LIMIT 1",
        params,
    ).fetchone()
    return _sample_dict(row) if row else None


def account_labels(connection: sqlite3.Connection) -> dict[tuple[str, str], str]:
    """A short name for each account whose login was recorded: its email's local part."""
    return {(provider, account): label.split("@")[0] for provider, account, label
            in connection.execute("SELECT provider, account_key, label FROM quota_accounts")}


def window_pace(connection: sqlite3.Connection, current: dict[str, Any],
                segment_start: datetime | None) -> dict[str, Any] | None:
    """How fast an account used its current fixed quota window while it was in use.

    Every account is recorded whether or not it is in use, so use is read from the
    snapshots themselves: an account is in use over the stretches where any of its
    windows rose, joined when rises come within ACTIVE_GAP_SECONDS of each other. The rate
    is this window's rise over those hours, compared with using the whole window evenly.
    """
    if current["window_kind"] != "fixed" or not current["window_seconds"] or not current["resets_at"]:
        return None
    reset = _parse_time(current["resets_at"])
    start = _time_text(reset - timedelta(seconds=current["window_seconds"]))
    end = _time_text(reset + timedelta(seconds=60))
    segment_start_text = _time_text(segment_start) if segment_start else None
    if segment_start_text is not None and segment_start_text >= start:
        lower_clause, lower_value = "effective_at > ?", segment_start_text
    else:
        lower_clause, lower_value = "effective_at >= ?", start
    key = (current["bucket_id"], current["scope_type"], current["scope_id"])
    rises = []
    gained = 0.0
    for bucket_id, scope_type, scope_id in _account_series(
        connection, current["provider"], current["account_key"],
    ):
        is_target = (bucket_id, scope_type, scope_id) == key
        rows = connection.execute(
            f"SELECT effective_at, used_pct, resets_at FROM quota_samples "
            f"WHERE provider = ? AND account_key = ? AND bucket_id = ? "
            f"AND scope_type = ? AND scope_id = ? AND {lower_clause} "
            f"AND effective_at <= ? "
            f"ORDER BY effective_at, id",
            (current["provider"], current["account_key"],
             bucket_id, scope_type, scope_id, lower_value, end),
        ).fetchall()
        for earlier, later in zip(rows, rows[1:]):
            if later[1] <= earlier[1]:
                continue
            began, ended = _parse_time(earlier[0]), _parse_time(later[0])
            if (ended - began).total_seconds() > LOGGED_IN_GAP_SECONDS:
                continue
            rises.append((began, ended))
            if is_target:
                earlier_reset = _parse_time(earlier[2])
                later_reset = _parse_time(later[2])
                if (earlier_reset is not None and later_reset is not None
                        and abs((earlier_reset - reset).total_seconds()) <= 60
                        and abs((later_reset - reset).total_seconds()) <= 60):
                    gained += later[1] - earlier[1]
    active_seconds = 0.0
    stretch: list[datetime] | None = None
    for began, ended in sorted(rises):
        if stretch and (began - stretch[1]).total_seconds() <= ACTIVE_GAP_SECONDS:
            stretch[1] = max(stretch[1], ended)
            continue
        if stretch:
            active_seconds += (stretch[1] - stretch[0]).total_seconds()
        stretch = [began, ended]
    if stretch:
        active_seconds += (stretch[1] - stretch[0]).total_seconds()
    if not active_seconds:
        return None
    rate = gained / (active_seconds / 3600)
    even_rate = 100.0 / (current["window_seconds"] / 3600)
    return {
        "active_hours": active_seconds / 3600,
        "quota_gained_pct": gained,
        "quota_pp_per_hour": rate,
        "even_pp_per_hour": even_rate,
        "pace_ratio": rate / even_rate,
    }


def last_used(connection: sqlite3.Connection,
              providers: Iterable[str] | None = None) -> dict[tuple[str, str], str]:
    """When each account's quota last rose, in any of its windows."""
    series = _distinct_series(connection, providers=providers)

    # Scan each series backwards using quota_samples_lookup and stop at its latest rise.
    latest: dict[tuple[str, str], str] = {}
    for provider, account, bucket_id, scope_type, scope_id in series:
        cur = connection.execute("""
            SELECT effective_at, used_pct FROM quota_samples
            WHERE provider = ? AND account_key = ? AND bucket_id = ?
              AND scope_type = ? AND scope_id = ?
            ORDER BY effective_at DESC, id DESC
        """, (provider, account, bucket_id, scope_type, scope_id))
        later_at = None
        later_used = None
        key = (provider, account)
        best = latest.get(key, "")
        while True:
            batch = cur.fetchmany(256)
            if not batch:
                break
            found = False
            for eff_at, used_pct in batch:
                if later_at is not None and later_used > used_pct:
                    if later_at > best:
                        latest[key] = later_at
                    found = True
                    break
                if best and eff_at <= best:
                    found = True
                    break
                later_at, later_used = eff_at, used_pct
            if found:
                break
        cur.close()
    return latest


def _model_patterns(bucket: dict[str, Any]) -> list[str]:
    if bucket["scope_type"] == "account" or not bucket["scope_id"]:
        return []
    scope = bucket["scope_id"].lower().removesuffix(" models")
    if scope == "gemini":
        return ["%gemini%"]
    if scope == "claude and gpt":
        return ["%claude%", "%gpt%"]
    normalized = re.sub(r"[^a-z0-9]+", "-", scope).strip("-")
    return [f"%{normalized}%"]


def _date_bounds_clause(columns: set[str], start: datetime, end: datetime) -> tuple[str, list[Any]]:
    """Date range predicate for Parquet zonemap pruning alongside the exact TIMESTAMPTZ check."""
    if "date" not in columns:
        return "", []
    start_day = (start.astimezone(timezone.utc) - timedelta(days=1)).strftime("%Y-%m-%d")
    end_day = (end.astimezone(timezone.utc) + timedelta(days=1)).strftime("%Y-%m-%d")
    return " AND date >= ? AND date <= ?", [start_day, end_day]


def _session_mix(db: Any, tool: str, start: datetime, end: datetime,
                 cost_expression: str, model_patterns: list[str]) -> list[dict[str, Any]]:
    """Group usage in the window by project, session, and model when the token schema has them."""
    columns = {row[0] for row in db.execute("DESCRIBE tokens").fetchall()}
    if not {"project", "session"} <= columns:
        return []
    date_clause, date_params = _date_bounds_clause(columns, start, end)
    model_clause = ""
    parameters: list[Any] = [tool, *date_params, start, end]
    if model_patterns:
        model_clause = " AND (" + " OR ".join("lower(model) LIKE ?" for _ in model_patterns) + ")"
        parameters.extend(model_patterns)
    rows = db.execute(f"""
        SELECT
            coalesce(nullif(project, ''), 'unknown') as project,
            coalesce(nullif(session, ''), 'unknown') as session,
            coalesce(nullif(model, ''), 'unknown') as model,
            coalesce(nullif(rate_mode, ''), 'default') as rate_mode,
            sum(total_tokens)::BIGINT as tokens,
            sum({cost_expression})::DOUBLE as api_cost_usd
        FROM tokens
        WHERE tool = ? AND {SUBSCRIPTION_USAGE}{date_clause}
          AND try_cast(timestamp AS TIMESTAMPTZ) > ?
          AND try_cast(timestamp AS TIMESTAMPTZ) <= ?
          {model_clause}
        GROUP BY project, session, model, rate_mode
        ORDER BY api_cost_usd DESC NULLS LAST, tokens DESC
    """, parameters).fetchall()
    columns = [item[0] for item in db.description]
    return [dict(zip(columns, row)) for row in rows]


def _token_window(db: Any, tool: str, start: datetime, end: datetime,
                  cost_expression: str, model_patterns: list[str] | None = None,
                  include_session_mix: bool = False) -> dict[str, Any]:
    patterns = model_patterns or []
    ensure_billing_column(db)
    token_columns = {row[0] for row in db.execute("DESCRIBE tokens").fetchall()}
    date_clause, date_params = _date_bounds_clause(token_columns, start, end)
    model_clause = ""
    parameters: list[Any] = [tool, *date_params, start, end]
    if patterns:
        model_clause = " AND (" + " OR ".join("lower(model) LIKE ?" for _ in patterns) + ")"
        parameters.extend(patterns)
    rows = db.execute(f"""
        SELECT
            coalesce(nullif(model, ''), 'unknown') as model,
            coalesce(nullif(rate_mode, ''), 'default') as rate_mode,
            sum(total_tokens)::BIGINT as tokens,
            sum({cost_expression})::DOUBLE as api_cost_usd
        FROM tokens
        WHERE tool = ? AND {SUBSCRIPTION_USAGE}{date_clause}
          AND try_cast(timestamp AS TIMESTAMPTZ) > ?
          AND try_cast(timestamp AS TIMESTAMPTZ) <= ?
          {model_clause}
        GROUP BY model, rate_mode
        ORDER BY api_cost_usd DESC NULLS LAST, tokens DESC
    """, parameters).fetchall()
    columns = [item[0] for item in db.description]
    mixes = [dict(zip(columns, row)) for row in rows]
    return {
        "total_tokens": sum(item["tokens"] or 0 for item in mixes),
        "api_cost_usd": sum(item["api_cost_usd"] or 0.0 for item in mixes),
        "model_mix": mixes,
        "session_mix": (_session_mix(db, tool, start, end, cost_expression, patterns)
                        if include_session_mix else []),
        "pricing_status": (
            "standard" if all(item["rate_mode"] == "default" for item in mixes)
            else "unsupported_rate_mode"
        ),
    }


# A completed period counts toward a window's price once this many points were used, below
# which quantized percentages and small samples make the ratio noise.
HISTORY_MIN_USED_PCT = 5.0


def history_calibration(periods: list[dict[str, Any]], bucket: dict[str, Any],
                        now: datetime) -> dict[str, Any]:
    """A window's API-equivalent price per quota point from its completed periods.

    The price is the local cost of every measured period over the points they used, which
    weights each period by its use. A period that used points with no local cost at all
    was used where the local logs cannot see, such as another machine, and is counted
    apart instead of pulling the price to zero. A period on a different plan is left out,
    since a plan sets how much use a point is.
    """
    tool = PROVIDER_TO_TOOL.get(bucket["provider"])
    account = bucket["account_key"]
    minutes = (bucket["window_seconds"] or 0) // 60

    def window_of(period: dict[str, Any]) -> str:
        limit = period["limit_id"]
        return limit[len(account) + 1:] if limit.startswith(f"{account}:") else limit

    # Codex's own logs carry its weekly history, as one account-wide limit named codex.
    names = {bucket["bucket_id"], *(["codex"] if tool == "Codex" and not bucket["scope_id"] else [])}
    matching = [period for period in periods
                if period["tool"] == tool and period["window_minutes"] == minutes
                and window_of(period) in names]
    own = [period for period in matching if period.get("account") == account]
    candidates = own or [period for period in matching if period.get("account") in (None, "default")]
    def plan_name(value: str | None) -> str | None:
        """The plan's family, such as pro for pro_200, so a reading that names its tier and
        one that does not compare as the same plan. Google's Ultra tiers are different plans
        (ultra_100 and ultra_200), and a Google plan named without its tier, such as Google AI
        Ultra, could be either, so it compares as unknown."""
        if not value:
            return None
        if value.lower().startswith("google ai ") and normalize_plan(value) == value:
            return None
        name = normalize_plan(value).lower()
        return name if tool in GOOGLE_TOOLS else re.sub(r"_\d+$", "", name)

    plan = plan_name(bucket.get("plan"))
    if plan:
        candidates = [period for period in candidates
                      if plan_name(period.get("plan")) in (None, plan)]

    # A manual reset completes its segment when the next one starts, even though both
    # still carry the window's original reset time.
    last_segments = {}
    for period in periods:
        resets = _parse_time(period["resets_at"])
        if resets is None:
            continue
        key = (period["tool"], period["limit_id"], period["window_minutes"],
               period.get("account"), round(resets.timestamp() / 300))
        last_segments[key] = max(
            last_segments.get(key, 0), period.get("manual_resets_before", 0))

    def completed_period(period: dict[str, Any]) -> bool:
        resets = _parse_time(period["resets_at"])
        if resets and resets <= now:
            return True
        if resets is None:
            return False
        key = (period["tool"], period["limit_id"], period["window_minutes"],
               period.get("account"), round(resets.timestamp() / 300))
        return period.get("manual_resets_before", 0) < last_segments.get(key, 0)

    completed = [period for period in candidates
                 if completed_period(period)
                 and period["used_pct"] >= HISTORY_MIN_USED_PCT]
    measured = [period for period in completed if period["api_equivalent_cost_usd"] > 0]
    unaccounted = [period for period in completed if period["api_equivalent_cost_usd"] <= 0]
    cost = sum(period["api_equivalent_cost_usd"] for period in measured)
    points = sum(period["used_pct"] for period in measured)
    unaccounted_points = sum(period["used_pct"] for period in unaccounted)
    # When most of the window's use shows in no local log, the measured part is too
    # small and too uncertain a sample of what a point costs to price it.
    priced = points > 0 and points >= unaccounted_points
    return {
        "method": "completed_periods_local_cost_divided_by_used_pct",
        "api_usd_per_quota_percentage_point": cost / points if priced else None,
        "measured_api_usd_per_quota_percentage_point": cost / points if points else None,
        "mostly_unaccounted": points > 0 and not priced,
        "periods": len(measured),
        "api_usd": cost,
        "quota_pp": points,
        "first_resets_at": min((p["resets_at"] for p in measured), default=None),
        "last_resets_at": max((p["resets_at"] for p in measured), default=None),
        "unaccounted_periods": len(unaccounted),
        "unaccounted_pp": unaccounted_points,
        "min_used_pct": HISTORY_MIN_USED_PCT,
        "plan": plan,
        # Set when the price comes from a sibling window instead of this one's periods.
        "derived": None,
    }


# Consecutive snapshots further apart than this are not paired: a window could have reset
# and refilled between them unseen.
SIBLING_GAP_SECONDS = 900


def sibling_calibration(connection: sqlite3.Connection, bucket: dict[str, Any],
                        sibling: dict[str, Any], sibling_price: float) -> dict[str, Any] | None:
    """A window's price derived from a sibling window of the same account and models.

    Both windows count the same use, so over the snapshot intervals in which neither reset,
    the points each rose by give how many sibling points one of this window's points is
    worth. Intervals on another plan are left out. Returns None without enough joint rise.
    """
    def readings(window: dict[str, Any]) -> list[tuple]:
        rows = connection.execute("""
            SELECT effective_at, used_pct, resets_at, plan FROM quota_samples
            WHERE provider = ? AND account_key = ? AND bucket_id = ? AND scope_id = ?
        """, (bucket["provider"], bucket["account_key"], window["bucket_id"],
              window["scope_id"]))
        return [(at, used, resets, recorded_plan(bucket["provider"], plan))
                for at, used, resets, plan in rows]

    # Readings of both windows taken from the same snapshot share its time.
    theirs = {at: (used, resets) for at, used, resets, _ in readings(sibling)}
    rows = sorted((at, used, resets, *theirs[at], plan)
                  for at, used, resets, plan in readings(bucket) if at in theirs)
    plan = bucket.get("plan")
    own = other = 0.0
    intervals = 0
    for earlier, later in zip(rows, rows[1:]):
        if plan and later[5] not in (None, plan):
            continue
        gap = (_parse_time(later[0]) - _parse_time(earlier[0])).total_seconds()
        same_windows = all(
            abs((_parse_time(later[index]) - _parse_time(earlier[index])).total_seconds()) <= 60
            for index in (2, 4) if earlier[index] and later[index])
        rise, sibling_rise = later[1] - earlier[1], later[3] - earlier[3]
        if (gap <= SIBLING_GAP_SECONDS and same_windows and rise >= 0 and sibling_rise >= 0
                and rise + sibling_rise > 0):
            own += rise
            other += sibling_rise
            intervals += 1
    if own < HISTORY_MIN_USED_PCT or other <= 0:
        return None
    return {
        "method": "derived_from_sibling_window",
        "api_usd_per_quota_percentage_point": sibling_price * other / own,
        "sibling_bucket_id": sibling["bucket_id"],
        "sibling_api_usd_per_quota_percentage_point": sibling_price,
        "sibling_pp_per_pp": other / own,
        "intervals": intervals,
        "quota_pp": own,
        "sibling_quota_pp": other,
    }


def _derive_missing_prices(connection: sqlite3.Connection,
                           buckets: list[dict[str, Any]]) -> None:
    """Give each window without a price from its own history one derived from a priced
    sibling window of the same account and models, the one they rose together most with."""
    for bucket in buckets:
        history = bucket["token_calibration"]["history"]
        # A window whose own periods show its use mostly missing from the local logs is
        # left unpriced: a sibling's price rests on the same logs.
        if history["api_usd_per_quota_percentage_point"] is not None or history["mostly_unaccounted"]:
            continue
        derived = [found for sibling in buckets
                   if sibling is not bucket and sibling["provider"] == bucket["provider"]
                   and sibling["account_key"] == bucket["account_key"]
                   and sibling["scope_id"] == bucket["scope_id"]
                   and (price := sibling["token_calibration"]["history"]
                        ["api_usd_per_quota_percentage_point"]) is not None
                   and (found := sibling_calibration(connection, bucket, sibling, price))]
        if derived:
            best = max(derived, key=lambda item: item["quota_pp"])
            history.update(api_usd_per_quota_percentage_point=best["api_usd_per_quota_percentage_point"],
                           derived=best)


def build_report(connection: sqlite3.Connection, token_db: Any, lookbacks: Iterable[int],
                 cost_expression: str, include_inactive: bool = False,
                 pricing_basis: str = "", since: datetime | None = None,
                 quota_only: bool = False,
                 windows: Iterable[str] | None = None,
                 read_only: bool = False,
                 include_session_mix: bool = False,
                 include_history: bool = True) -> dict[str, Any]:
    window_keys = tuple(
        (parts[0], parts[1]) for value in windows or ()
        if len(parts := value.split(":", 1)) == 2
    )
    providers = {provider for provider, _ in window_keys}
    if not read_only and (not window_keys or "anthropic" in providers):
        assign_claude_accounts(connection)
    # Quota history needs the cache's quota columns; a table without them has no history.
    if quota_only or not include_history:
        history = []
    else:
        columns = {row[0] for row in token_db.execute("DESCRIBE tokens").fetchall()}
        history = (
            build_quota_history(
                token_db, cost_expression, pricing_basis, connection,
                providers=providers or None,
            )["periods"]
            if {"source_kind", "quota_used_pct", "pricing"} <= columns else []
        )
    report_time = datetime.now(timezone.utc)
    priced: list[dict[str, Any]] = []
    requested = sorted(set(lookbacks))
    buckets = []
    inactive_buckets = []
    hidden_bucket_count = 0
    collecting_bucket_count = 0
    current_samples = latest_samples(connection, window_keys or None)
    labels = account_labels(connection)
    provider_accounts: dict[str, set[str]] = {}
    for sample in current_samples:
        provider_accounts.setdefault(sample["provider"], set()).add(sample["account_key"])
    multiaccount = {provider for provider, accounts in provider_accounts.items() if len(accounts) > 1}
    # Only the account in use is paced against local usage, which is the one whose quota
    # rose most recently; the others' local usage is not their own. A provider with one
    # account in view has no choice to make, so its whole history need not be scanned.
    used = last_used(connection, multiaccount) if multiaccount else {}
    newest: dict[str, str] = {}
    in_use: dict[str, tuple[str, str, str]] = {}
    for sample in current_samples:
        provider, account = sample["provider"], sample["account_key"]
        newest[provider] = max(newest.get(provider, ""), sample["effective_at"])
        candidate = (used.get((provider, account), ""), sample["effective_at"], account)
        in_use[provider] = max(in_use.get(provider, candidate), candidate)
    for current in current_samples:
        now = _parse_time(current["effective_at"])
        if now is None:
            continue
        segment_start = manual_reset_start(connection, current)
        if current["account_key"] != in_use[current["provider"]][2]:
            hidden_bucket_count += 1
            reset = _parse_time(current["resets_at"])
            # Its window is still running, so the quota it has left is still usable.
            if reset and reset > _parse_time(newest[current["provider"]]):
                pace = window_pace(connection, current, segment_start)
                if pace and (include_inactive or pace["quota_gained_pct"] > 0):
                    inactive_buckets.append({
                        **{key: current[key] for key in (
                            "provider", "account_key", "bucket_id", "bucket_label", "scope_type",
                            "scope_id", "window_kind", "window_seconds", "used_pct", "resets_at",
                            "plan")},
                        "account_label": labels.get((current["provider"], current["account_key"])),
                        "last_used_at": used.get((current["provider"], current["account_key"])),
                        "window_pace": pace,
                        "token_calibration": {
                            "history": history_calibration(history, current, report_time)},
                    })
                    priced.append(inactive_buckets[-1])
            continue
        tool = PROVIDER_TO_TOOL.get(current["provider"])
        model_patterns = _model_patterns(current)
        reset = _parse_time(current["resets_at"])
        remaining_hours = (
            (reset - now).total_seconds() / 3600
            if reset and reset > now else None
        )
        forecast_basis = None
        if remaining_hours is not None:
            if current["window_kind"] == "fixed":
                forecast_basis = "fixed_window"
            elif current["provider"] == "openai":
                forecast_basis = "reported_openai_reset"
        target_rate = (
            (100.0 - current["used_pct"]) / remaining_hours
            if forecast_basis and remaining_hours and current["used_pct"] < 100
            else None
        )
        window_start = (
            reset - timedelta(seconds=current["window_seconds"])
            if reset and current["window_seconds"]
            else None
        )
        if window_start and segment_start:
            window_start = max(window_start, segment_start)
        period_tokens = (
            _token_window(token_db, tool, window_start, now, cost_expression, model_patterns)
            if not quota_only and tool and window_start and window_start < now
            else None
        )
        api_usd_per_pp = None
        if (period_tokens and period_tokens["pricing_status"] == "standard"
                and current["used_pct"] > 0 and period_tokens["api_cost_usd"] > 0):
            api_usd_per_pp = period_tokens["api_cost_usd"] / current["used_pct"]

        intervals = []
        oldest = oldest_segment_sample(connection, current, segment_start)
        oldest_time = _parse_time(oldest["effective_at"]) if oldest else None
        current_lookbacks = requested
        if since is not None:
            since_seconds = int((now - since).total_seconds())
            if since_seconds > 0:
                current_lookbacks = sorted({*requested, since_seconds})
        for seconds in current_lookbacks:
            past = historical_sample(connection, current, now - timedelta(seconds=seconds),
                                     segment_start)
            if not past:
                available_seconds = max(
                    0, int((now - oldest_time).total_seconds())
                ) if oldest_time else 0
                intervals.append({
                    "requested_seconds": seconds,
                    "available_seconds": available_seconds,
                    "lookback_fullness_pct": min(
                        100.0, available_seconds / seconds * 100
                    ),
                    "quality": "collecting_history",
                })
                continue
            past_time = _parse_time(past["effective_at"])
            if past_time is None or past_time >= now:
                continue
            elapsed_hours = (now - past_time).total_seconds() / 3600
            delta = current["used_pct"] - past["used_pct"]
            local = (
                _token_window(token_db, tool, past_time, now, cost_expression, model_patterns,
                              include_session_mix)
                if not quota_only and tool else None
            )
            actual_seconds = int((now - past_time).total_seconds())
            coverage = actual_seconds / seconds
            quality = "full" if 1.0 <= coverage <= 1.25 else "partial"
            token_pp_rate = None
            if (local and local["pricing_status"] == "standard"
                    and api_usd_per_pp and api_usd_per_pp > 0):
                token_pp_rate = local["api_cost_usd"] / elapsed_hours / api_usd_per_pp
            if delta > 0:
                quota_signal = "rising"
            elif delta < 0:
                quota_signal = "recovering_or_reset"
            elif local and local["total_tokens"] > 0:
                quota_signal = "flat_or_quantized"
            else:
                quota_signal = "flat"
            quota_rate = delta / elapsed_hours
            if abs(delta) > 1e-9:
                observed_rate = quota_rate
                observed_source = "quota_delta"
            elif token_pp_rate is not None:
                observed_rate = token_pp_rate
                observed_source = "token_derived"
            else:
                observed_rate = quota_rate
                observed_source = "quota_delta"
            pace_ratio = None
            projected_used_pct = None
            estimated_exhaustion_at = None
            hours_before_reset = None
            required_reduction = None
            headroom = None
            guidance = None
            if target_rate is not None and observed_rate >= 0:
                pace_ratio = observed_rate / target_rate if target_rate > 0 else None
                projected_used_pct = current["used_pct"] + observed_rate * remaining_hours
                if observed_rate > 0:
                    hours_to_exhaustion = (100.0 - current["used_pct"]) / observed_rate
                    if hours_to_exhaustion <= remaining_hours:
                        exhaustion = now + timedelta(hours=hours_to_exhaustion)
                        estimated_exhaustion_at = _time_text(exhaustion)
                        hours_before_reset = remaining_hours - hours_to_exhaustion
                    if observed_rate > target_rate:
                        required_reduction = (1.0 - target_rate / observed_rate) * 100
                    elif observed_rate < target_rate:
                        headroom = (target_rate / observed_rate - 1.0) * 100
                if observed_rate == 0:
                    guidance = "idle"
                elif pace_ratio is not None and pace_ratio > 1.10:
                    guidance = f"slow {required_reduction:.0f}%"
                elif pace_ratio is not None and pace_ratio < 0.90:
                    guidance = f"headroom {headroom:.0f}%"
                else:
                    guidance = "on pace"
            intervals.append({
                "requested_seconds": seconds,
                "since_start": since is not None and seconds == since_seconds,
                "elapsed_seconds": actual_seconds,
                "lookback_fullness_pct": min(100.0, seconds / actual_seconds * 100),
                "from": past["effective_at"],
                "to": current["effective_at"],
                "from_used_pct": past["used_pct"],
                "to_used_pct": current["used_pct"],
                "quota_delta_pct": delta,
                "quota_delta_pp_per_hour": quota_rate,
                "token_derived_pp_per_hour": token_pp_rate,
                "pace_gap_pp_per_hour": (
                    token_pp_rate - delta / elapsed_hours if token_pp_rate is not None else None
                ),
                "quota_signal": quota_signal,
                "observed_pp_per_hour": observed_rate,
                "observed_pace_source": observed_source,
                "target_pp_per_hour": target_rate,
                "pace_ratio": pace_ratio,
                "uncapped_projected_used_pct": projected_used_pct,
                "estimated_exhaustion_at": estimated_exhaustion_at,
                "hours_before_reset": hours_before_reset,
                "exhausts_before_reset": hours_before_reset is not None,
                "required_net_reduction_pct": required_reduction,
                "headroom_pct": headroom,
                "guidance": guidance,
                "local_api_usd_per_hour": (
                    local["api_cost_usd"] / elapsed_hours if local else None
                ),
                "local_total_tokens_per_hour": (
                    local["total_tokens"] / elapsed_hours if local else None
                ),
                "model_mix": local["model_mix"] if local else [],
                "session_mix": local["session_mix"] if local else [],
                "quality": quality,
            })

        bucket = {
            "provider": current["provider"],
            "account_key": current["account_key"],
            "account_label": labels.get((current["provider"], current["account_key"])),
            "bucket_id": current["bucket_id"],
            "bucket_label": current["bucket_label"],
            "scope_type": current["scope_type"],
            "scope_id": current["scope_id"],
            "window_kind": current["window_kind"],
            "window_seconds": current["window_seconds"],
            "plan": current["plan"],
            "window_pace": window_pace(connection, current, segment_start),
            "effective_at": current["effective_at"],
            "used_pct": current["used_pct"],
            "resets_at": current["resets_at"],
            "remaining_hours": remaining_hours,
            "target_percentage_points_per_hour": target_rate,
            "forecast_basis": forecast_basis,
            "token_calibration": {
                "status": "experimental",
                "basis": "local_api_equivalent_usd",
                "pricing_basis": pricing_basis,
                "method": "local_window_cost_divided_by_current_provider_used_pct",
                "api_usd_per_quota_percentage_point": api_usd_per_pp,
                "window_start": _time_text(window_start) if window_start else None,
                "local_period_usage": period_tokens,
                "coverage": "local_only",
                # The window's use so far shows in its quota but in no local log.
                "current_unaccounted": bool(
                    current["used_pct"] > 0 and period_tokens is not None
                    and period_tokens["api_cost_usd"] <= 0),
                "history": history_calibration(history, current, report_time),
            },
            "lookbacks": intervals,
        }
        completed = [
            interval for interval in intervals
            if interval["quality"] == "full"
        ]
        active = (
            any(
                abs(interval["quota_delta_pct"]) > 1e-9
                or (interval["local_total_tokens_per_hour"] or 0) > 0
                for interval in completed
            )
            if completed else False
        )
        priced.append(bucket)
        if include_inactive or active:
            buckets.append(bucket)
        else:
            hidden_bucket_count += 1
            if not completed:
                collecting_bucket_count += 1
    if include_history:
        _derive_missing_prices(connection, priced)
    return {
        "schema_version": 1,
        "generated_at": _time_text(datetime.now(timezone.utc)),
        "since": _time_text(since) if since else None,
        "bucket_filter": "all" if include_inactive else "active",
        "quota_only": quota_only,
        "windows": list(windows or []),
        "sample_bucket_count": len(current_samples),
        "hidden_bucket_count": hidden_bucket_count,
        "collecting_bucket_count": collecting_bucket_count,
        "buckets": buckets,
        "inactive_buckets": inactive_buckets,
    }


# Codex logs carry their own quota history, so recorder samples are needed only here.
HISTORY_RECORDER_PROVIDERS = ("anthropic", "antigravity", "zai", "muse", "opencode", "cursor", "devin")

QUOTA_OBSERVATION_COLUMNS = """
    trust_drops BOOLEAN,
    tool VARCHAR,
    limit_id VARCHAR,
    window_minutes INTEGER,
    resets_at BIGINT,
    observed_at TIMESTAMPTZ,
    used_pct DOUBLE,
    model_patterns VARCHAR[],
    account VARCHAR,
    plan VARCHAR
"""


def _sqlite_file_path(connection: sqlite3.Connection) -> str | None:
    try:
        for _, name, file_path in connection.execute("PRAGMA database_list").fetchall():
            if name == "main" and file_path and os.path.exists(file_path):
                return str(file_path)
    except sqlite3.Error:
        pass
    return None


def _recorder_observations(connection: sqlite3.Connection,
                           providers: Iterable[str] | None = None) -> list[tuple]:
    selected = (
        tuple(p for p in HISTORY_RECORDER_PROVIDERS if p in set(providers))
        if providers is not None else HISTORY_RECORDER_PROVIDERS
    )
    if not selected:
        return []
    placeholders = ", ".join("?" for _ in selected)
    rows = connection.execute(f"""
        SELECT provider, account_key, bucket_id, scope_type, scope_id,
               window_seconds, resets_at, effective_at, used_pct, plan
        FROM quota_samples
        WHERE provider IN ({placeholders})
          AND window_kind = 'fixed'
          AND resets_at IS NOT NULL
          AND window_seconds IS NOT NULL
        ORDER BY provider, account_key, bucket_id, scope_type, scope_id, effective_at, id
    """, selected).fetchall()
    observations = []
    previous: dict[tuple, tuple[float, datetime]] = {}
    patterns_cache: dict[tuple[str, str], list[str]] = {}
    for (provider, account_key, bucket_id, scope_type, scope_id,
         window_seconds, resets_at, effective_at, used_pct, plan) in rows:
        reset = _parse_time(resets_at)
        observed = _parse_time(effective_at)
        if reset is None or observed is None:
            continue
        key = (provider, account_key, bucket_id, scope_type, scope_id)
        include = used_pct > 0
        prior = previous.get(key)
        if (not include and prior is not None
                and abs((reset - prior[1]).total_seconds()) <= 60
                and used_pct <= prior[0] - MANUAL_RESET_DROP):
            # A zero is the reading that proves a manual reset; other zero readings are
            # only an unused window or its unchanged initial state.
            include = True
        previous[key] = (used_pct, reset)
        if not include:
            continue
        limit_id = bucket_id if account_key == "default" else f"{account_key}:{bucket_id}"
        pkey = (scope_type, scope_id or "")
        patterns = patterns_cache.get(pkey)
        if patterns is None:
            patterns = _model_patterns({"scope_type": scope_type, "scope_id": scope_id})
            patterns_cache[pkey] = patterns
        observations.append((
            True,
            PROVIDER_TO_TOOL[provider],
            limit_id,
            window_seconds // 60,
            int(reset.timestamp()),
            observed,
            used_pct,
            patterns,
            account_key,
            recorded_plan(provider, plan),
        ))
    return observations


def _load_recorder_observations_duckdb(
    token_db: Any,
    connection: sqlite3.Connection,
    providers: Iterable[str] | None = None,
) -> bool:
    """Populate `quota_observations` directly from a file-backed SQLite quota DB using
    DuckDB's sqlite scanner, avoiding a 400k-row Python loop. Returns True on success."""
    db_file = _sqlite_file_path(connection)
    if not db_file:
        return False
    selected = (
        tuple(p for p in HISTORY_RECORDER_PROVIDERS if p in set(providers))
        if providers is not None else HISTORY_RECORDER_PROVIDERS
    )
    if not selected:
        return True
    escaped = db_file.replace("'", "''")
    try:
        token_db.execute(f"ATTACH '{escaped}' AS _clanker_qdb (TYPE SQLITE, READ_ONLY)")
    except Exception:
        return False
    try:
        prov_lits = ", ".join(f"'{p}'" for p in selected)
        tool_cases = " ".join(
            f"WHEN '{p}' THEN '{PROVIDER_TO_TOOL[p]}'" for p in selected
        )
        token_db.execute(f"""
            INSERT INTO quota_observations
            WITH ordered AS (
                SELECT
                    provider, account_key, bucket_id, scope_type, scope_id,
                    window_seconds, used_pct, plan,
                    try_cast(resets_at AS TIMESTAMPTZ) AS reset_ts,
                    try_cast(effective_at AS TIMESTAMPTZ) AS obs_ts,
                    lag(used_pct) OVER w AS prev_used,
                    lag(try_cast(resets_at AS TIMESTAMPTZ)) OVER w AS prev_reset
                FROM _clanker_qdb.quota_samples
                WHERE provider IN ({prov_lits})
                  AND window_kind = 'fixed'
                  AND resets_at IS NOT NULL
                  AND window_seconds IS NOT NULL
                WINDOW w AS (
                    PARTITION BY provider, account_key, bucket_id, scope_type, scope_id
                    ORDER BY effective_at, id
                )
            )
            SELECT
                true,
                CASE provider {tool_cases} END,
                CASE WHEN account_key = 'default' THEN bucket_id
                     ELSE account_key || ':' || bucket_id END,
                (window_seconds // 60)::INTEGER,
                cast(floor(epoch(reset_ts)) AS BIGINT),
                obs_ts,
                used_pct,
                CASE
                    WHEN scope_type = 'account' OR coalesce(scope_id, '') = '' THEN []::VARCHAR[]
                    WHEN regexp_replace(lower(scope_id), ' models$', '') = 'gemini'
                        THEN ['%gemini%']
                    WHEN regexp_replace(lower(scope_id), ' models$', '') = 'claude and gpt'
                        THEN ['%claude%', '%gpt%']
                    ELSE ['%' || trim(regexp_replace(
                        regexp_replace(lower(scope_id), ' models$', ''),
                        '[^a-z0-9]+', '-', 'g'), '-') || '%']
                END,
                account_key,
                CASE WHEN provider = 'antigravity' AND plan = 'ultra'
                     THEN 'ultra_200' ELSE plan END
            FROM ordered
            WHERE reset_ts IS NOT NULL AND obs_ts IS NOT NULL
              AND (
                  used_pct > 0
                  OR (prev_reset IS NOT NULL
                      AND abs(epoch(reset_ts) - epoch(prev_reset)) <= 60
                      AND used_pct <= prev_used - {MANUAL_RESET_DROP})
              )
        """)
        return True
    except Exception:
        return False
    finally:
        try:
            token_db.execute("DETACH _clanker_qdb")
        except Exception:
            pass


def _weekly_anchor(resets_at: str | None) -> int | None:
    """A weekly reset's position within the week, in five-minute steps, which stays the
    same for one account from week to week."""
    reset = _parse_time(resets_at)
    return None if reset is None else round(reset.timestamp() % 604800 / 300) % 2016


def assign_claude_accounts(connection: sqlite3.Connection) -> int:
    """Label older Claude snapshots recorded before snapshots named their login.

    A snapshot without an account gets the account of labeled snapshots whose weekly quota
    resets at the same time of week, since each account keeps its own reset time. Snapshots
    matching no labeled account stay "default". Returns the number of snapshots relabeled.
    """
    if not connection.execute(
        "SELECT 1 FROM quota_samples WHERE provider = 'anthropic' AND account_key = 'default' LIMIT 1"
    ).fetchone():
        return 0
    labeled: dict[int, str] = {}
    for account, resets_at in connection.execute("""
        SELECT account_key, resets_at FROM quota_samples
        WHERE provider = 'anthropic' AND bucket_id = '1w' AND account_key != 'default'
    """).fetchall():
        anchor = _weekly_anchor(resets_at)
        if anchor is not None:
            labeled[anchor] = account
    if not labeled:
        return 0
    changed = 0
    for effective_at, resets_at in connection.execute("""
        SELECT DISTINCT effective_at, resets_at FROM quota_samples
        WHERE provider = 'anthropic' AND bucket_id = '1w' AND account_key = 'default'
    """).fetchall():
        account = labeled.get(_weekly_anchor(resets_at))
        if account:
            changed += connection.execute("""
                UPDATE quota_samples SET account_key = ?
                WHERE provider = 'anthropic' AND account_key = 'default' AND effective_at = ?
            """, (account, effective_at)).rowcount
    connection.commit()
    return changed


def _period_order(period: dict[str, Any]) -> tuple:
    """A period's place in time: its reset time to five minutes, since sessions report it
    a few seconds apart, then its segment after manual resets, then its tool."""
    resets = _parse_time(period["resets_at"])
    return (round(resets.timestamp() / 300) if resets else 0,
            period.get("manual_resets_before", 0), period["tool"])


def build_quota_history(token_db: Any, cost_expression: str, pricing_basis: str,
                        quota_connection: sqlite3.Connection | None = None,
                        providers: Iterable[str] | None = None) -> dict[str, Any]:
    """Audit every fixed quota period observed in local logs or recorded snapshots.

    Codex session logs and Zcode usage-limit errors embed quota observations in the token
    cache. Claude, Antigravity, and Zcode snapshots come from the quota recorder database.
    """
    token_db.execute(
        f"CREATE OR REPLACE TEMP TABLE quota_observations ({QUOTA_OBSERVATION_COLUMNS})"
    )
    token_columns = {row[0] for row in token_db.execute("DESCRIBE tokens").fetchall()}
    if "quota_plan" not in token_columns:
        token_db.execute("ALTER TABLE tokens ADD COLUMN quota_plan VARCHAR")
    ensure_billing_column(token_db)

    selected_providers = set(providers) if providers is not None else None
    selected_tools = (
        {PROVIDER_TO_TOOL[p] for p in selected_providers if p in PROVIDER_TO_TOOL}
        if selected_providers is not None else None
    )
    tool_filter = ""
    if selected_tools is not None:
        if selected_tools:
            lits = ", ".join("'" + t.replace("'", "''") + "'" for t in sorted(selected_tools))
            tool_filter = f" AND tool IN ({lits})"
        else:
            tool_filter = " AND false"

    token_db.execute(f"""
        INSERT INTO quota_observations
        SELECT
            false,
            tool,
            coalesce(nullif(quota_limit_id, ''), lower(tool)),
            quota_window_minutes,
            quota_resets_at,
            try_cast(timestamp AS TIMESTAMPTZ),
            quota_used_pct,
            []::VARCHAR[],
            'default',
            nullif(quota_plan, '')
        FROM tokens
        WHERE source_kind = 'native'
          AND quota_used_pct IS NOT NULL
          AND quota_used_pct > 0
          AND quota_resets_at IS NOT NULL
          AND quota_window_minutes IS NOT NULL{tool_filter}
    """)
    if quota_connection is not None:
        if selected_providers is None or "anthropic" in selected_providers:
            assign_claude_accounts(quota_connection)
        if not _load_recorder_observations_duckdb(token_db, quota_connection, selected_providers):
            recorded = _recorder_observations(quota_connection, selected_providers)
            if recorded:
                insert_rows(token_db, "quota_observations", recorded)
    # Materialize the ~hundreds of quota windows first, then use a pure two-sided range
    # INNER JOIN (DuckDB IEJoin) before LEFT JOINing back to windows so periods with zero
    # matching tokens still appear, avoiding a quadratic nested-loop join.
    token_db.execute(f"""
        CREATE OR REPLACE TEMP TABLE _quota_windows AS
        WITH canonical AS (
            SELECT *, round(resets_at / 300.0)::BIGINT * 300 as canonical_resets_at
            FROM quota_observations
            WHERE observed_at IS NOT NULL
        ), flagged AS (
            -- A manual reset, such as a banked reset, empties a window without moving its
            -- reset time: a reading far below the one before it in the same period, with
            -- the next reading low too. A stale reading logged by a parallel session is
            -- followed by one back at the earlier level, so it starts no segment. Recorded
            -- snapshots are sequential, so a drop at their latest reading needs no confirmation.
            SELECT *, CASE WHEN used_pct <= lag(used_pct) OVER period - {MANUAL_RESET_DROP}
                            AND (lead(used_pct) OVER period
                                 <= lag(used_pct) OVER period - {MANUAL_RESET_DROP}
                                 OR (trust_drops AND lead(used_pct) OVER period IS NULL))
                THEN 1 ELSE 0 END as reset_here
            FROM canonical
            WINDOW period AS (
                PARTITION BY tool, canonical_resets_at, window_minutes, limit_id, account
                ORDER BY observed_at)
        ), segmented AS (
            SELECT *, sum(reset_here) OVER (
                PARTITION BY tool, canonical_resets_at, window_minutes, limit_id, account
                ORDER BY observed_at ROWS UNBOUNDED PRECEDING) as segment
            FROM flagged
        ), observations AS (
            SELECT
                tool as quota_tool,
                canonical_resets_at,
                segment,
                -- A segment after a manual reset holds the use since the last reading before it.
                lag(max(observed_at)) OVER (
                    PARTITION BY tool, canonical_resets_at, window_minutes, limit_id, account
                    ORDER BY segment) as segment_start,
                arg_max(resets_at, observed_at) as quota_resets_at,
                window_minutes as quota_window_minutes,
                limit_id as quota_limit_id,
                arg_max(used_pct, observed_at) as last_used_pct,
                max(used_pct) as max_used_pct,
                min(observed_at) as first_observed_at,
                max(observed_at) as observed_at,
                count(*)::BIGINT as observation_count,
                any_value(model_patterns) as model_patterns,
                account,
                -- The plan at the reading the period's used percentage comes from.
                arg_max(plan, observed_at) FILTER (WHERE plan IS NOT NULL) as plan,
                -- Once the period read 100%, further use was paid with credits.
                min(observed_at) FILTER (WHERE used_pct >= 100) as full_at
            FROM segmented
            GROUP BY quota_tool, canonical_resets_at, segment, window_minutes, limit_id, account
        ), active AS (
            -- A period's usage starts no earlier than the last snapshot of another account
            -- of the same tool before it, which marks a switch between logins.
            SELECT o.*, (
                SELECT max(q.observed_at) FROM quota_observations q
                WHERE q.tool = o.quota_tool AND q.account != o.account
                  AND q.observed_at < o.first_observed_at
            ) as other_account_seen
            FROM observations o
        )
        SELECT
            row_number() OVER () AS period_id,
            *,
            greatest(
                to_timestamp(quota_resets_at) - quota_window_minutes * INTERVAL '1 minute',
                coalesce(segment_start, '-infinity'::TIMESTAMPTZ),
                coalesce(other_account_seen, '-infinity'::TIMESTAMPTZ)
            ) AS win_start,
            coalesce(full_at, observed_at) AS win_end
        FROM active
    """)
    rows = token_db.execute(f"""
        WITH period_bounds AS (
            SELECT quota_tool, min(win_start) AS min_start, max(win_end) AS max_end
            FROM _quota_windows
            GROUP BY quota_tool
        ), scoped_tokens AS (
            SELECT
                t.tool,
                try_cast(t.timestamp AS TIMESTAMPTZ) AS ts,
                t.model,
                t.rate_mode,
                t.source_kind,
                t.pricing,
                t.input_tokens,
                t.output_tokens,
                t.cache_write_tokens,
                t.cache_read_tokens,
                t.total_tokens,
                {cost_expression} AS row_cost
            FROM tokens t
            JOIN period_bounds b ON t.tool = b.quota_tool
            WHERE coalesce(t.billing, '') != 'credits'
              AND try_cast(t.timestamp AS TIMESTAMPTZ) >= b.min_start
              AND try_cast(t.timestamp AS TIMESTAMPTZ) <= b.max_end
        ), matched AS (
            SELECT
                o.period_id,
                coalesce(nullif(t.model, ''), 'unknown') as model,
                coalesce(nullif(t.rate_mode, ''), 'default') as rate_mode,
                coalesce(t.source_kind, 'native') as source_kind,
                count(*) FILTER (WHERE t.pricing = 'unpriced' AND t.total_tokens > 0)
                    as unpriced_rows,
                count(*) FILTER (WHERE t.pricing = 'aop') as aop_priced_rows,
                count(*) FILTER (WHERE t.pricing = 'estimated') as estimated_rows,
                coalesce(sum(t.input_tokens), 0)::BIGINT as input_tokens,
                coalesce(sum(t.output_tokens), 0)::BIGINT as output_tokens,
                coalesce(sum(t.cache_write_tokens), 0)::BIGINT as cache_write_tokens,
                coalesce(sum(t.cache_read_tokens), 0)::BIGINT as cache_read_tokens,
                coalesce(sum(t.total_tokens), 0)::BIGINT as total_tokens,
                coalesce(sum(t.row_cost), 0)::DOUBLE as api_cost_usd
            FROM _quota_windows o
            JOIN scoped_tokens t
              ON t.tool = o.quota_tool
             AND t.ts >= o.win_start
             AND t.ts <= o.win_end
            WHERE t.ts > coalesce(o.segment_start, '-infinity'::TIMESTAMPTZ)
              AND t.ts > coalesce(o.other_account_seen, '-infinity'::TIMESTAMPTZ)
              AND (len(o.model_patterns) = 0
                   OR len(list_filter(o.model_patterns, lambda pattern: lower(t.model) LIKE pattern)) > 0)
            GROUP BY
                o.period_id,
                coalesce(nullif(t.model, ''), 'unknown'),
                coalesce(nullif(t.rate_mode, ''), 'default'),
                coalesce(t.source_kind, 'native')
        )
        SELECT
            o.quota_tool,
            o.quota_resets_at,
            o.segment,
            cast(o.segment_start AS VARCHAR) as segment_start,
            o.quota_window_minutes,
            o.quota_limit_id,
            o.last_used_pct,
            o.max_used_pct,
            cast(o.first_observed_at AS VARCHAR) as first_observed_at,
            cast(o.observed_at AS VARCHAR) as observed_at,
            o.observation_count,
            o.account,
            o.plan,
            coalesce(m.model, 'unknown') as model,
            coalesce(m.rate_mode, 'default') as rate_mode,
            coalesce(m.source_kind, 'native') as source_kind,
            coalesce(m.unpriced_rows, 0)::BIGINT as unpriced_rows,
            coalesce(m.aop_priced_rows, 0)::BIGINT as aop_priced_rows,
            coalesce(m.estimated_rows, 0)::BIGINT as estimated_rows,
            coalesce(m.input_tokens, 0)::BIGINT as input_tokens,
            coalesce(m.output_tokens, 0)::BIGINT as output_tokens,
            coalesce(m.cache_write_tokens, 0)::BIGINT as cache_write_tokens,
            coalesce(m.cache_read_tokens, 0)::BIGINT as cache_read_tokens,
            coalesce(m.total_tokens, 0)::BIGINT as total_tokens,
            coalesce(m.api_cost_usd, 0)::DOUBLE as api_cost_usd
        FROM _quota_windows o
        LEFT JOIN matched m ON m.period_id = o.period_id
        ORDER BY o.quota_resets_at, o.segment, o.quota_tool, api_cost_usd DESC, total_tokens DESC
    """).fetchall()
    columns = [item[0] for item in token_db.description]
    token_db.execute("DROP TABLE _quota_windows")

    grouped: dict[tuple[str, int, int, int, str], dict[str, Any]] = {}
    for raw_row in rows:
        row = dict(zip(columns, raw_row))
        key = (
            row["quota_tool"],
            row["quota_resets_at"],
            row["segment"],
            row["quota_window_minutes"],
            row["quota_limit_id"],
        )
        period = grouped.setdefault(key, {
            "tool": row["quota_tool"],
            "window_start": _time_text(row["segment_start"]) if row["segment_start"] else _time_text(
                datetime.fromtimestamp(row["quota_resets_at"], timezone.utc)
                - timedelta(minutes=row["quota_window_minutes"])
            ),
            # Each manual reset inside the window starts a new segment of fresh allowance.
            "manual_resets_before": int(row["segment"]),
            "resets_at": _time_text(row["quota_resets_at"]),
            "observed_at": _time_text(row["observed_at"]),
            "first_observed_at": _time_text(row["first_observed_at"]),
            "window_minutes": row["quota_window_minutes"],
            "limit_id": row["quota_limit_id"],
            "account": row["account"],
            "plan": row["plan"],
            # Readings only rise until a reset, which starts a new segment, so a lower later
            # reading is a stale one from another session.
            "used_pct": float(row["max_used_pct"]),
            "max_used_pct": float(row["max_used_pct"]),
            "observation_count": row["observation_count"],
            "input_tokens": 0,
            "output_tokens": 0,
            "cache_write_tokens": 0,
            "cache_read_tokens": 0,
            "total_tokens": 0,
            "api_equivalent_cost_usd": 0.0,
            "model_mix": [],
        })
        for field in (
            "input_tokens", "output_tokens", "cache_write_tokens",
            "cache_read_tokens", "total_tokens",
        ):
            period[field] += row[field]
        period["api_equivalent_cost_usd"] += row["api_cost_usd"]
        if row["total_tokens"] or row["model"] != "unknown":
            if row["unpriced_rows"]:
                pricing = "unpriced"
            elif row["aop_priced_rows"]:
                pricing = "aop_recorded"
            elif row["estimated_rows"]:
                pricing = "estimated"
            else:
                pricing = "model-prices"
            period["model_mix"].append({
                "model": row["model"],
                "rate_mode": row["rate_mode"],
                "source_kind": row["source_kind"],
                "total_tokens": row["total_tokens"],
                "api_equivalent_cost_usd": row["api_cost_usd"],
                "pricing": pricing,
            })

    periods = sorted(grouped.values(), key=_period_order)
    previous_by_limit: dict[tuple[str, str, int], float] = {}
    for period in periods:
        used_pct = period["used_pct"]
        cost = period["api_equivalent_cost_usd"]
        period["api_equivalent_usd_per_quota_percentage_point"] = (
            cost / used_pct if used_pct > 0 else None
        )
        estimate = cost * 100 / used_pct if used_pct > 0 else None
        period["full_quota_api_equivalent_cost_estimate_usd"] = estimate
        denominator = (
            period["input_tokens"] + period["cache_write_tokens"]
            + period["cache_read_tokens"]
        )
        period["cached_input_pct"] = (
            period["cache_read_tokens"] / denominator * 100 if denominator else None
        )

        pricing_flags = []
        if any(item["pricing"] == "unpriced" for item in period["model_mix"]):
            pricing_flags.append("unpriced_models")
        if any(item["pricing"] == "aop_recorded" for item in period["model_mix"]):
            pricing_flags.append("aop_recorded_pricing")
        if any(item["pricing"] == "estimated" for item in period["model_mix"]):
            pricing_flags.append("estimated_pricing")
        if any(item["rate_mode"] != "default" for item in period["model_mix"]):
            pricing_flags.append("unsupported_rate_mode")
        period["pricing_flags"] = pricing_flags

        limit_key = (period["tool"], period["limit_id"], period["window_minutes"])
        previous = previous_by_limit.get(limit_key)
        period["change_from_previous_estimate_pct"] = (
            (estimate / previous - 1) * 100
            if estimate is not None and previous not in (None, 0) else None
        )
        if estimate is not None:
            previous_by_limit[limit_key] = estimate

    return {
        "schema_version": 4,
        "report_type": "quota_history",
        "generated_at": _time_text(datetime.now(timezone.utc)),
        "pricing_basis": pricing_basis,
        "usage_source": "local_native_sessions_and_aop_runs",
        "periods": periods,
    }


def _compact_model_mix(mix: list[dict[str, Any]]) -> str:
    costs: dict[str, float] = {}
    for item in mix:
        costs[item["model"]] = costs.get(item["model"], 0.0) + item["api_equivalent_cost_usd"]
    total = sum(costs.values())
    parts = []
    for model, cost in sorted(costs.items(), key=lambda entry: -entry[1])[:2]:
        share = cost / total * 100 if total else 0
        parts.append(f"{model} {share:.0f}%")
    return ", ".join(parts) or "-"


def print_quota_history(report: dict[str, Any]) -> None:
    print(f"pricing: {report['pricing_basis']}")
    rows = []
    for period in report["periods"]:
        estimate = period["full_quota_api_equivalent_cost_estimate_usd"]
        change = period["change_from_previous_estimate_pct"]
        cache = period["cached_input_pct"]
        resets = period.get("manual_resets_before", 0)
        rows.append([
            period["resets_at"][:16].replace("T", " ")
            + (f" after reset {resets}" if resets else ""),
            period["tool"],
            period["limit_id"],
            format_duration(period["window_minutes"] * 60),
            f"{period['used_pct']:.1f}%",
            f"${period['api_equivalent_cost_usd']:.2f}",
            f"${estimate:.2f}" if estimate is not None else "-",
            f"{change:+.1f}%" if change is not None else "-",
            f"{cache:.1f}%" if cache is not None else "-",
            _compact_model_mix(period["model_mix"]),
            ",".join(period["pricing_flags"]) or "-",
        ])
    headers = [
        "reset (UTC)", "tool", "limit", "window", "used", "api cost", "implied full",
        "change", "cache", "model mix", "pricing flags",
    ]
    for line in _format_table(headers, rows, {4, 5, 6, 7, 8}):
        print(line)


WEEKS_PER_MONTH = 365.25 / 12 / 7
# Below this much usage, extrapolating one week to a full quota is too noisy to use.
VALUE_MIN_USED_PCT = 15

# Antigravity quota comes with the Google AI plan that gemini-cli-usage reports.
PLAN_TOOLS = {"Agy": "Gemini"}

# Tools whose weekly limits by model group are separate allowances of one subscription.
# Claude's Fable week is a further cap within its main week, so Claude is not one.
SEPARATE_ALLOWANCE_TOOLS = {"Agy"}


def _allowance(period: dict[str, Any]) -> str | None:
    """The model group a period's limit covers, such as Gemini in "account:Gemini:1w", for
    a tool whose groups are separate allowances."""
    if period["tool"] not in SEPARATE_ALLOWANCE_TOOLS:
        return None
    parts = period["limit_id"].split(":")
    return parts[-2] if len(parts) > 1 else None


def _period_plan(tool: str, period: dict[str, Any],
                 current: tuple[str | None, float | None]) -> tuple[str | None, float | None]:
    """The plan a quota period ran on: the one its snapshots reported, priced as of the
    period, or the tool's current plan when they reported none. A current plan that is a
    tier of the reported one, such as pro_200 for Codex's "pro", is the more exact name."""
    observed = period.get("plan")
    name = current[0]
    if not observed or (name and (name == observed or name.startswith(f"{observed}_"))):
        return current
    return observed, plan_price(tool, observed, at=period["resets_at"])


def build_value_report(history: dict[str, Any], plans: dict[str, tuple[str, float]],
                       forced: Iterable[str] = (),
                       labels: dict[tuple[str, str], str] | None = None) -> dict[str, Any]:
    """Compare each tool's latest weekly full-quota API value with the price of the plan
    that week ran on, for each account the tool was used with and each separate allowance
    its subscription has. Tools in `forced` use the
    plan in `plans` whatever the week's snapshots reported. `labels` names accounts as
    account_labels does."""
    providers = {tool: provider for provider, tool in PROVIDER_TO_TOOL.items()}
    latest: dict[tuple[str, str, str], dict[str, Any]] = {}
    for period in history["periods"]:
        if (period["window_minutes"] != 7 * 24 * 60 or period["total_tokens"] <= 0
                or period["used_pct"] <= VALUE_MIN_USED_PCT):
            continue
        key = (period["tool"], period.get("account") or "default", _allowance(period) or "")
        current = latest.get(key)
        rank = (*_period_order(period)[:2], period["used_pct"])
        if current is None or rank > current["rank"]:
            latest[key] = {"rank": rank, "period": period}

    tools = []
    for (tool, account, allowance), entry in sorted(latest.items()):
        period = entry["period"]
        weekly = period["full_quota_api_equivalent_cost_estimate_usd"]
        monthly = weekly * WEEKS_PER_MONTH
        plan_tool = PLAN_TOOLS.get(tool, tool)
        plan, price = plans.get(plan_tool, (None, None))
        if plan_tool not in forced:
            plan, price = _period_plan(plan_tool, period, (plan, price))
        price = price or None
        multiple = monthly / price if price and monthly else None
        api_usd_per_million = (
            period["api_equivalent_cost_usd"] / period["total_tokens"] * 1e6
        )
        tools.append({
            "tool": tool,
            "account": account,
            "account_label": (labels or {}).get((providers.get(tool, ""), account)),
            "allowance": allowance or None,
            "plan": plan,
            "plan_usd_per_month": price,
            "limit_id": period["limit_id"],
            "resets_at": period["resets_at"],
            "used_pct": period["used_pct"],
            "full_week_api_equivalent_usd": weekly,
            "monthly_api_equivalent_usd": monthly,
            "api_equivalent_multiple": multiple,
            "api_usd_per_million_tokens": api_usd_per_million,
            "effective_usd_per_million_tokens": (
                api_usd_per_million / multiple if multiple else None
            ),
            "pricing_flags": period["pricing_flags"],
        })
    return {
        "schema_version": 1,
        "report_type": "subscription_value",
        "generated_at": _time_text(datetime.now(timezone.utc)),
        "pricing_basis": history["pricing_basis"],
        "weeks_per_month": WEEKS_PER_MONTH,
        "tools": tools,
    }


def print_value_report(report: dict[str, Any]) -> None:
    def money(value: float | None, digits: int = 0) -> str:
        return f"${value:,.{digits}f}" if value is not None else "-"

    rows = []
    for item in report["tools"]:
        multiple = item["api_equivalent_multiple"]
        account = item.get("account") or "default"
        rows.append([
            f"{item['tool']} ({item['allowance']})" if item["allowance"] else item["tool"],
            item.get("account_label") or (account if account == "default" else account[:8]),
            item["plan"] or "-",
            money(item["plan_usd_per_month"]),
            item["resets_at"][:10],
            f"{item['used_pct']:.0f}%",
            money(item["full_week_api_equivalent_usd"]),
            money(item["monthly_api_equivalent_usd"]),
            f"{multiple:.0f}x" if multiple else "-",
            money(item["api_usd_per_million_tokens"], 3),
            money(item["effective_usd_per_million_tokens"], 4),
            ",".join(item["pricing_flags"]) or "-",
        ])
    headers = [
        "tool", "account", "plan", "price/mo", "week ending", "used", "full week", "month",
        "multiple", "api $/1M", "effective $/1M", "pricing flags",
    ]
    for line in _format_table(headers, rows, {3, 5, 6, 7, 8, 9, 10}):
        print(line)
    print(
        "\nFull week: API-equivalent value of 100% of the latest weekly quota period "
        f"more than {VALUE_MIN_USED_PCT}% used. "
        f"Month: full week x {report['weeks_per_month']:.3f}. $/1M uses that week's own "
        "token mix, counting input, cache, and output tokens. Each account of a tool is a "
        "separate subscription, and a model group in parentheses is a separate allowance of "
        "one, compared with the whole plan's price. The plan is the one that week's quota snapshots reported, or "
        "else the one detected or configured for the tool."
    )


def _format_mix(mix: list[dict[str, Any]]) -> str:
    total = sum(item["api_cost_usd"] or 0 for item in mix)
    if not mix:
        return "-"
    parts = []
    for item in mix[:3]:
        share = (item["api_cost_usd"] or 0) / total * 100 if total else 0
        mode = f"/{item['rate_mode']}" if item["rate_mode"] != "default" else ""
        parts.append(f"{item['model']}{mode} {share:.0f}%")
    return ", ".join(parts)


def _format_session_mix(mix: list[dict[str, Any]]) -> str:
    total = sum(item["api_cost_usd"] or 0 for item in mix)
    if not mix:
        return "-"
    parts = []
    for item in mix[:3]:
        share = (item["api_cost_usd"] or 0) / total * 100 if total else 0
        session = item["session"]
        if session != "unknown" and len(session) > 8:
            session = session[:8]
        mode = f"/{item['rate_mode']}" if item["rate_mode"] != "default" else ""
        parts.append(f"{item['project']}/{session}/{item['model']}{mode} {share:.0f}%")
    return ", ".join(parts)


def _format_table(headers: list[str], rows: list[list[str]],
                  right_aligned: set[int] | None = None) -> list[str]:
    align_right = right_aligned or set()
    widths = [
        max([len(headers[index]), *(len(row[index]) for row in rows)])
        for index in range(len(headers))
    ]

    def render(row: list[str]) -> str:
        cells = []
        for index, value in enumerate(row):
            cells.append(value.rjust(widths[index]) if index in align_right
                         else value.ljust(widths[index]))
        return "  ".join(cells).rstrip()

    return [render(headers), *(render(row) for row in rows)]


def _pace_bucket_label(bucket: dict[str, Any]) -> str:
    provider = bucket["provider"]
    seconds = bucket["window_seconds"]
    scope = bucket["scope_id"]
    if provider == "openai":
        window_label = {
            5 * 3600: "Session (5h)",
            24 * 3600: "Daily",
            7 * 86400: "Week (7d)",
            30 * 86400: "Month (30d)",
        }.get(seconds, bucket["bucket_label"].title())
        if scope:
            frequency = {
                5 * 3600: "5h",
                24 * 3600: "daily",
                7 * 86400: "weekly",
                30 * 86400: "monthly",
            }.get(seconds, window_label)
            return f"{scope} ({frequency})"
        return window_label
    if provider == "anthropic":
        if bucket["bucket_id"] == "5h":
            return "Session"
        if bucket["bucket_id"] == "1w":
            return "Week (all models)"
        if seconds == 7 * 86400 and scope:
            return f"Week ({scope})"
    if provider == "zai":
        return {"5h": "Session (5h)", "1w": "Week"}.get(
            bucket["bucket_id"], bucket["bucket_label"]
        )
    if provider == "antigravity" and scope:
        scope = re.sub(r"\s+models$", "", scope, flags=re.IGNORECASE)
        window_label = {5 * 3600: "5h", 7 * 86400: "weekly"}.get(seconds)
        if window_label:
            return f"{scope} ({window_label})"
    label = bucket["bucket_label"]
    if scope and scope.lower() not in label.lower():
        return f"{label} ({scope})"
    return label


def print_report(report: dict[str, Any], show_model_mix: bool = False,
                 show_session_mix: bool = False) -> None:
    rows = []
    targets = []
    calibrations = []
    projection_unavailable: dict[str, list[str]] = {}
    for bucket in report["buckets"]:
        provider = PROVIDER_SHORT_NAMES.get(bucket["provider"], bucket["provider"])
        bucket_label = _pace_bucket_label(bucket)
        identity = f"{provider} {bucket_label}"
        calibration = bucket["token_calibration"]["api_usd_per_quota_percentage_point"]
        if calibration is not None:
            calibrations.append(f"{identity} ${calibration:.3f}")
        target = bucket["target_percentage_points_per_hour"]
        if target is not None:
            targets.append(f"{identity} {target:.3f} quota pp/h")
        has_full_lookback = False
        for interval in bucket["lookbacks"]:
            if interval["quality"] != "full":
                continue
            has_full_lookback = True
            period_label = (
                "since" if interval.get("since_start")
                else format_duration(interval["requested_seconds"])
            )
            quota_rate = interval["quota_delta_pp_per_hour"]
            token_rate = interval["token_derived_pp_per_hour"]
            cost_rate = interval["local_api_usd_per_hour"]
            projected = interval["uncapped_projected_used_pct"]
            row = [
                provider,
                bucket_label,
                f"{bucket['used_pct']:.1f}%",
                period_label,
                f"{quota_rate:.3f}",
                f"{token_rate:.3f}" if token_rate is not None else "-",
                f"{projected:.1f}%" if projected is not None else "-",
                interval["guidance"] or "-",
                f"${cost_rate:.3f}" if cost_rate is not None else "-",
            ]
            if show_model_mix:
                row.append(_format_mix(interval["model_mix"]))
            if show_session_mix:
                row.append(_format_session_mix(interval["session_mix"]))
            rows.append(row)
        if has_full_lookback and bucket["forecast_basis"] is None:
            if bucket["remaining_hours"] is None:
                reason = "no future reset is available"
            elif bucket["window_kind"] == "rolling":
                reason = "rolling-window expiration is not separately observable"
            elif bucket["window_kind"] == "unknown":
                reason = "window semantics are unknown"
            else:
                reason = "forecasting is unavailable"
            projection_unavailable.setdefault(reason, []).append(identity)
    if report.get("since"):
        print(f"pace since: {report['since']}")
    if targets:
        print("target pace: " + "; ".join(targets))
    if calibrations:
        print("experimental calibration ($/quota pp): " + "; ".join(calibrations))
    headers = [
        "provider", "bucket", "used", "period", "quota pp/h", "token pp/h",
        "projected", "guidance", "local $/h",
    ]
    if show_model_mix:
        headers.append("model mix")
    if show_session_mix:
        headers.append("session mix")
    if rows:
        for line in _format_table(headers, rows, {2, 4, 5, 6, 8}):
            print(line)
    else:
        print("No complete lookbacks yet.")
    window_rows = []
    for bucket in [*report["buckets"], *report.get("inactive_buckets", [])]:
        pace = bucket.get("window_pace")
        # Shorter windows are already covered by the lookback periods above.
        if not pace or bucket["window_seconds"] < 86400:
            continue
        last = _parse_time(bucket.get("last_used_at"))
        window_rows.append([
            PROVIDER_SHORT_NAMES.get(bucket["provider"], bucket["provider"]),
            bucket.get("account_label") or bucket["account_key"][:8],
            _pace_bucket_label(bucket),
            f"{bucket['used_pct']:.1f}%",
            f"{pace['active_hours']:.1f}",
            f"{pace['quota_pp_per_hour']:.3f}",
            f"{pace['pace_ratio']:.2f}x",
            "in use" if "last_used_at" not in bucket
            else f"last used {last:%Y-%m-%d %H:%MZ}" if last else "not used",
        ])
    if window_rows:
        print("\nThis window by account, over the time its quota was rising (1.00x uses the "
              "whole window evenly):")
        for line in _format_table(
                ["provider", "account", "bucket", "used", "active h", "quota pp/h",
                 "vs even", "status"], window_rows, {3, 4, 5, 6}):
            print(line)
    for reason, identities in projection_unavailable.items():
        print(
            f"\nProjection unavailable for {', '.join(identities)}: {reason}; "
            "quota pp/h is a net trend only."
        )
    if report.get("hidden_bucket_count"):
        collecting = report.get("collecting_bucket_count", 0)
        inactive = report["hidden_bucket_count"] - collecting
        reasons = []
        if inactive:
            reasons.append(
                f"{inactive} inactive quota bucket{'s' if inactive != 1 else ''}"
            )
        if collecting:
            reasons.append(
                f"{collecting} without complete lookbacks"
            )
        print(f"\nSkipped {' and '.join(reasons)}. Use --all-buckets to show them.")


# Primary quota window per featured provider:
# (quota_provider, public_key, token_tool, scope_id, min_window_seconds, max_window_seconds)
HOURLY_PROVIDER_SPECS = (
    ("anthropic", "claude", "Claude Code", "", 604800, 604800),
    ("openai", "codex", "Codex", "", 604800, 604800),
    ("antigravity", "agy", "Agy", "Gemini", 604800, 604800),
    ("zai", "zcode", "Zcode", "", 604800, 604800),
    ("cursor", "cursor", "Cursor", "", 28 * 86400, 32 * 86400),
    ("devin", "devin", "Devin", "", 604800, 604800),
    ("opencode", "opencode", "OpenCode", "", 604800, 604800),
    ("muse", "muse-code", "Muse", "", 604800, 604800),
)

MONTH_DAYS = 365.25 / 12.0


def _resolve_snapshot_monthly_usd(
    provider: str,
    tool: str,
    observed_plan: str | None,
    at: datetime,
    plans: dict[str, tuple[str, float]],
    forced: set[str],
) -> float:
    """Resolve the monthly subscription price in USD for one quota snapshot."""
    plan_tool = PLAN_TOOLS.get(tool, tool)
    if tool in forced and tool in plans:
        return plans[tool][1]
    if plan_tool in forced and plan_tool in plans:
        return plans[plan_tool][1]
    normalized = recorded_plan(provider, observed_plan)
    if normalized:
        price = plan_price(plan_tool, normalized, at=at)
        if price:
            return price
    for key in (tool, plan_tool):
        if key in plans and plans[key][1]:
            return plans[key][1]
    return 0.0


def build_hourly_report(
    connection: sqlite3.Connection,
    token_db: Any,
    hours: int = 168,
    cost_expression: str = "coalesce(api_cost_usd, 0)",
    pricing_basis: str = "",
    plans: dict[str, tuple[str, float]] | None = None,
    forced: Iterable[str] = (),
    now: datetime | None = None,
) -> dict[str, Any]:
    """Hourly quota pp, API-equivalent USD, and subscription-equivalent USD per featured plan.

    Returns only aggregated public series per provider with no account keys, emails,
    project names, models, or sessions.
    """
    hours = max(1, int(hours))
    plans_map = dict(plans or {})
    forced_set = set(forced)
    report_time = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    hour_floor = report_time.replace(minute=0, second=0, microsecond=0)
    end = hour_floor + timedelta(hours=1)
    start = end - timedelta(hours=hours)
    current_hour_fraction = max(
        0.0, min(1.0, (report_time - hour_floor).total_seconds() / 3600.0)
    )
    anchor_start = start - timedelta(hours=24)
    start_text = _time_text(anchor_start)
    end_text = _time_text(end)

    # Index all matching series once via loose index scan.
    all_series = _distinct_series(connection)
    series_by_provider: dict[str, list[tuple[str, str, str, str, str]]] = {}
    for key in all_series:
        series_by_provider.setdefault(key[0], []).append(key)

    # Fetch hourly API-equivalent USD for all tools in one DuckDB scan.
    api_by_tool: dict[tuple[str, bool], list[float]] = {}
    if token_db is not None:
        ensure_billing_column(token_db)
        token_columns = {row[0] for row in token_db.execute("DESCRIBE tokens").fetchall()}
        date_clause, date_params = _date_bounds_clause(token_columns, start, end)
        start_epoch = start.timestamp()
        rows = token_db.execute(f"""
            SELECT
                tool,
                lower(coalesce(model, '')) LIKE '%gemini%' AS is_gemini,
                CAST(floor((epoch(try_cast(timestamp AS TIMESTAMPTZ)) - ?) / 3600.0) AS BIGINT) AS idx,
                sum({cost_expression})::DOUBLE AS api_usd
            FROM tokens
            WHERE ({SUBSCRIPTION_USAGE} OR tool IN ('Cursor', 'Devin')){date_clause}
              AND try_cast(timestamp AS TIMESTAMPTZ) >= ?
              AND try_cast(timestamp AS TIMESTAMPTZ) < ?
            GROUP BY 1, 2, 3
        """, [start_epoch, *date_params, start, end]).fetchall()
        for tool_name, is_gemini, idx, usd in rows:
            if idx is None or not (0 <= idx < hours) or not usd:
                continue
            bucket = api_by_tool.setdefault((tool_name, bool(is_gemini)), [0.0] * hours)
            bucket[int(idx)] += float(usd)

    hour_labels = [_time_text(start + timedelta(hours=i)) for i in range(hours)]
    plan_entries = []

    for quota_provider, public_key, tool, scope_id, min_win, max_win in HOURLY_PROVIDER_SPECS:
        pp_buckets = [0.0] * hours
        sub_buckets = [0.0] * hours
        api_buckets = [0.0] * hours
        if quota_provider == "antigravity":
            src_api = api_by_tool.get((tool, True))
            if src_api:
                api_buckets = list(src_api)
        else:
            for flag in (False, True):
                src_api = api_by_tool.get((tool, flag))
                if src_api:
                    for i, val in enumerate(src_api):
                        api_buckets[i] += val

        # Group matching primary-window rows by account_key so e.g. cursor 30d->31d rollovers
        # stay one continuous series per account.
        by_account: dict[str, list[tuple]] = {}
        for key in series_by_provider.get(quota_provider, ()):
            _, account_key, _, s_type, s_id = key
            if scope_id:
                if s_id != scope_id:
                    continue
            else:
                if s_type != "account" or s_id != "":
                    continue
            rows = connection.execute("""
                SELECT effective_at, used_pct, resets_at, window_seconds, plan, id
                FROM quota_samples
                WHERE provider = ? AND account_key = ? AND bucket_id = ?
                  AND scope_type = ? AND scope_id = ?
                  AND effective_at >= ? AND effective_at <= ?
                  AND window_seconds BETWEEN ? AND ?
                ORDER BY effective_at, id
            """, (*key, start_text, end_text, min_win, max_win)).fetchall()
            if rows:
                by_account.setdefault(account_key, []).extend(rows)

        active_accounts = 0
        latest_plan: str | None = None
        latest_window_seconds: int | None = None
        current_monthly_usd = 0.0
        latest_seen: datetime | None = None

        for account_key, acct_rows in sorted(by_account.items()):
            acct_rows.sort(key=lambda r: (r[0], r[5]))
            # Track active status and latest metadata for this account.
            last_eff, _, last_reset, last_win, last_plan, _ = acct_rows[-1]
            last_eff_dt = _parse_time(last_eff)
            last_reset_dt = _parse_time(last_reset)
            if last_eff_dt and (latest_seen is None or last_eff_dt > latest_seen):
                latest_seen = last_eff_dt
                latest_plan = recorded_plan(quota_provider, last_plan) or last_plan
                latest_window_seconds = int(last_win) if last_win else latest_window_seconds
            if last_reset_dt and last_reset_dt > report_time:
                active_accounts += 1
                acct_monthly = _resolve_snapshot_monthly_usd(
                    quota_provider, tool, last_plan, last_eff_dt or report_time,
                    plans_map, forced_set,
                )
                current_monthly_usd += acct_monthly

            prev = None
            for eff, pct, resets_at, win_secs, snap_plan, _ in acct_rows:
                at = _parse_time(eff)
                if at is None or pct is None:
                    continue
                reset_dt = _parse_time(resets_at)
                if prev is not None:
                    p_at, p_pct, p_reset = prev
                    same_window = (
                        p_reset is not None and reset_dt is not None
                        and abs((reset_dt - p_reset).total_seconds()) <= 3600
                    ) or (p_reset is None and reset_dt is None)
                    if same_window:
                        if pct <= p_pct - MANUAL_RESET_DROP:
                            step = max(0.0, float(pct))
                        else:
                            step = max(0.0, float(pct) - float(p_pct))
                        began = p_at
                    else:
                        step = max(0.0, float(pct))
                        began = max(p_at, p_reset) if (p_reset and p_reset < at) else p_at
                    span = (at - began).total_seconds()
                    if step > 0 and 0 < span <= 86400:
                        clipped_start = max(began, start)
                        clipped_end = min(at, end)
                        if clipped_end > clipped_start:
                            monthly = _resolve_snapshot_monthly_usd(
                                quota_provider, tool, snap_plan, at, plans_map, forced_set,
                            )
                            win_s = int(win_secs) if win_secs else min_win
                            window_price = monthly * (win_s / 86400.0) / MONTH_DAYS
                            sub_step = (step / 100.0) * window_price if monthly else 0.0
                            first_idx = int((clipped_start - start).total_seconds() // 3600)
                            last_idx = min(
                                hours - 1,
                                int(((clipped_end - start).total_seconds() - 1e-9) // 3600),
                            )
                            for idx in range(first_idx, last_idx + 1):
                                b_start = start + timedelta(hours=idx)
                                b_end = b_start + timedelta(hours=1)
                                overlap = (min(clipped_end, b_end) - max(clipped_start, b_start)).total_seconds()
                                if overlap > 0:
                                    share = overlap / span
                                    pp_buckets[idx] += step * share
                                    sub_buckets[idx] += sub_step * share
                prev = (at, float(pct), reset_dt)

        has_activity = (
            active_accounts > 0
            or any(v > 0 for v in pp_buckets)
            or any(v > 0 for v in api_buckets)
        )
        if not has_activity:
            continue
        plan_entries.append({
            "provider": public_key,
            "plan": latest_plan,
            "accounts": active_accounts or len(by_account) or 1,
            "window_seconds": latest_window_seconds or min_win,
            "monthly_usd": round(current_monthly_usd, 2) if current_monthly_usd else None,
            "pp": [round(v, 3) for v in pp_buckets],
            "api_usd": [round(v, 3) for v in api_buckets],
            "sub_usd": [round(v, 3) for v in sub_buckets],
        })

    return {
        "schema_version": 1,
        "report_type": "hourly_usage",
        "generated_at": _time_text(report_time),
        "pricing_basis": pricing_basis,
        "hours": hour_labels,
        "current_hour_fraction": round(current_hour_fraction, 4),
        "plans": plan_entries,
    }


def print_hourly_report(report: dict[str, Any]) -> None:
    total_hours = len(report["hours"]) - 1 + float(report.get("current_hour_fraction", 1.0))
    total_hours = max(total_hours, 1e-6)
    rows = []
    for entry in report["plans"]:
        pp_total = sum(entry["pp"])
        api_total = sum(entry["api_usd"])
        sub_total = sum(entry["sub_usd"])
        mult = f"{api_total / sub_total:.1f}x" if sub_total > 0 else "-"
        rows.append([
            entry["provider"],
            entry["plan"] or "-",
            str(entry["accounts"]),
            f"${entry['monthly_usd']:.2f}" if entry["monthly_usd"] else "-",
            f"{pp_total:.1f}",
            f"{pp_total / total_hours:.3f}",
            f"${api_total:,.2f}",
            f"${sub_total:,.2f}",
            mult,
        ])
    headers = ["provider", "plan", "accts", "plan/mo", "pp", "pp/h", "$api", "$sub", "api/sub"]
    for line in _format_table(headers, rows, {2, 3, 4, 5, 6, 7, 8}):
        print(line)
