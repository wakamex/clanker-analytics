#!/usr/bin/env python3
"""AI coding tool token analytics powered by DuckDB."""

import argparse
import cProfile
import fnmatch
import hashlib
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import io
import json
import os
import pstats
import re
import sqlite3
import stat
import sys
import tempfile
import time
from pathlib import Path
from typing import Iterable

import duckdb

from clanker_analytics import cache as token_cache
from clanker_analytics.rows import insert_rows
from clanker_analytics.pricing import (
    COST_PARTS, PROMPT_BOUNDS, cache_pricing_key, configured_plans, normalize_plan, plan_choice, plan_price, price_tokens,
    pricing_basis,
    refresh_prices,
)

HOME = os.path.expanduser("~").replace("\\", "/")

def detect_plans() -> dict[str, tuple[str, float]]:
    """Detect subscription plans from clanker-usage. Returns {tool: (plan_name, monthly_cost)}."""
    import subprocess
    from clanker_analytics.quota import usage_document
    plans = {}

    cmds = {"Claude Code": "claude", "Codex": "codex", "Gemini": "gemini", ZCODE_TOOL: "zcode"}

    def fetch_plan(tool: str, provider: str) -> tuple[str, tuple[str, float] | None]:
        try:
            data = usage_document(provider, timeout=10)
        except (RuntimeError, subprocess.TimeoutExpired, OSError):
            return tool, None
        # Only a fresh reading confirms the plan; null means no plan.
        if data.get("status") not in ("live", "cached") or not data.get("plan"):
            return tool, None
        plan = normalize_plan(data["plan"])
        return tool, (plan, plan_price(tool, plan))

    with ThreadPoolExecutor(max_workers=len(cmds) + 1) as executor:
        futures = [executor.submit(fetch_plan, tool, cmd) for tool, cmd in cmds.items()]
        # Antigravity reports the same Google AI plan, which covers a Gemini CLI that signs
        # in with an API key and so reports none.
        futures.append(executor.submit(fetch_plan, "Gemini", "agy"))
        for future in as_completed(futures):
            tool, result = future.result()
            if result is not None and (tool not in plans or not plans[tool][1]):
                plans[tool] = result

    return plans
def plans_for(args: argparse.Namespace) -> dict[str, tuple[str, float]]:
    """Detected plans, overridden by the config file and then by --plan."""
    plans = detect_plans()
    try:
        plans.update(configured_plans())
    except (ValueError, OSError) as error:
        raise SystemExit(f"error: {error}") from None
    plans.update(dict(args.plan))
    return plans


CACHE_DIR = Path.home() / ".cache" / "clanker-analytics"
CACHE_FILE = CACHE_DIR / "tokens.parquet"
CACHE_META_FILE = CACHE_DIR / "tokens-meta.json"
CACHE_SCHEMA_VERSION = 35

AGY_METADATA_TOOL = "Agy metadata"
# AOP 0.3.0 and later copies every result it writes here as <run_id>.json, so a run's
# usage outlives the project directory that holds its .aop.
AOP_RESULTS = (Path(os.environ.get("XDG_STATE_HOME", Path(HOME) / ".local" / "state"))
               / "aop" / "results")
AOP_RESULT_TOOL = "AOP result"
# A native row read from a harness home inside an AOP run's state root.
AOP_STATE_ROOT_FILE = "replace(source_file, '\\', '/') LIKE '%/.aop/provider-state/%'"
ZCODE_TOOL = "Zcode"
ZCODE_USAGE_TABLE = "zcode_model_usage"

MUSE_TOOL = "Muse"
OPENCODE_TOOL = "OpenCode"


def _opencode_database(home: Path) -> tuple[Path, str]:
    """The directory and glob of OpenCode's databases."""
    chosen = os.environ.get("OPENCODE_DB")
    if chosen:
        path = home / Path(chosen).expanduser()
        return path.parent, path.name
    return home, "opencode*.db"


def _gemini_home() -> Path:
    return Path(os.environ.get("GEMINI_CLI_HOME") or HOME).expanduser()


def _claude_config_dirs() -> list[Path]:
    """Claude Code homes other than ~/.claude: CLAUDE_CONFIG_DIR, and the config
    directories added to clanker-usage with `clanker-usage claude configure --config-dir`,
    each of which holds its own account's transcripts."""
    config = Path(os.environ.get("XDG_CONFIG_HOME", Path(HOME) / ".config"))
    try:
        listed = json.loads((config / "clanker-usage" / "config.json").read_text())["claude"]["config_dirs"]
    except (OSError, ValueError, KeyError, TypeError):
        listed = []
    selected = [os.environ.get("CLAUDE_CONFIG_DIR"), *(listed if isinstance(listed, list) else [])]
    homes: dict[Path, Path] = {(Path(HOME) / ".claude").resolve(): Path(HOME) / ".claude"}
    for directory in selected:
        if isinstance(directory, str) and directory:
            homes.setdefault(Path(directory).expanduser().resolve(), Path(directory).expanduser())
    return list(homes.values())[1:]


def _aop_provider_state_homes() -> tuple[list[Path], list[Path]]:
    """Find Claude and Antigravity homes under every AOP state root's provider-state/ in
    one pass using os.scandir instead of repeated globbing."""
    try:
        roots = (AOP_RESULTS.parent / "state-roots").read_text().splitlines()
    except OSError:
        return [], []
    claude_homes: list[Path] = []
    agy_homes: list[Path] = []
    for root in dict.fromkeys(roots):
        if not root:
            continue
        ps_dir = os.path.join(root, "provider-state")
        try:
            with os.scandir(ps_dir) as entries:
                names = sorted(e.name for e in entries if e.is_dir(follow_symlinks=True))
        except OSError:
            continue
        for name in names:
            base = os.path.join(ps_dir, name)
            claude_home = os.path.join(base, "claude", "home", ".claude")
            if os.path.isdir(claude_home):
                claude_homes.append(Path(claude_home))
            agy_dir = os.path.join(base, "agy")
            try:
                with os.scandir(agy_dir) as subs:
                    sub_names = sorted(s.name for s in subs if s.is_dir(follow_symlinks=True))
            except OSError:
                continue
            for sub in sub_names:
                agy_home = os.path.join(agy_dir, sub, "antigravity-cli")
                if os.path.isdir(agy_home):
                    agy_homes.append(Path(agy_home))
    return claude_homes, agy_homes


def _aop_run_homes(pattern: str) -> list[Path]:
    """The harness homes AOP gives runs inside their state roots, matching pattern under
    <root>/provider-state/<name>/. AOP lists every state root it has used in state-roots,
    beside its results archive."""
    if pattern == "claude/home/.claude":
        return _aop_provider_state_homes()[0]
    if pattern == "agy/*/antigravity-cli":
        return _aop_provider_state_homes()[1]
    try:
        roots = (AOP_RESULTS.parent / "state-roots").read_text().splitlines()
    except OSError:
        return []
    return [home for root in dict.fromkeys(roots) if root
            and os.path.isdir(os.path.join(root, "provider-state"))
            for home in sorted(Path(root).glob(f"provider-state/*/{pattern}"))]


def _home_trees() -> list[tuple[str, Path, str]]:
    """Each source's (tool, directory, glob) under this machine's home, following the
    variables each harness resolves its home with."""
    codex = Path(os.environ.get("CODEX_HOME") or Path(HOME) / ".codex").expanduser()
    data = Path(os.environ.get("XDG_DATA_HOME") or Path(HOME) / ".local" / "share").expanduser()
    aop_claude_homes, aop_agy_homes = _aop_provider_state_homes()
    return [
        ("Claude Code", Path(HOME) / ".claude" / "projects", "*.jsonl"),
        *(("Claude Code", home / "projects", "*.jsonl") for home in _claude_config_dirs()),
        # Each AOP run's own Claude Code home, whose transcript times each response, where
        # the run's result records its usage once, when the run ends.
        *(("Claude Code", home / "projects", "*.jsonl")
          for home in aop_claude_homes),
        ("Codex", codex / "sessions", "*.jsonl"),
        # Codex compresses cold rollouts in the background to Zstandard, keeping the name.
        ("Codex", codex / "sessions", "*.jsonl.zst"),
        # Codex moves a conversation's log here when it is archived.
        ("Codex", codex / "archived_sessions", "*.jsonl"),
        ("Codex", codex / "archived_sessions", "*.jsonl.zst"),
        # Gemini CLI keeps its home in GEMINI_CLI_HOME when set, and writes chats as JSON
        # Lines since April 2026, after a single JSON document each before.
        ("Gemini", _gemini_home() / ".gemini" / "tmp", "chats/*.json"),
        ("Gemini", _gemini_home() / ".gemini" / "tmp", "chats/*.jsonl"),
        ("Agy", Path(HOME) / ".gemini" / "antigravity-cli" / "brain",
         "*/.system_generated/logs/transcript_full.jsonl"),
        (AGY_METADATA_TOOL, Path(HOME) / ".gemini" / "antigravity-cli" / "cache",
         "conversation_metadata.json"),
        # Likewise each AOP run's own Antigravity home.
        *(("Agy", home / "brain", "*/.system_generated/logs/transcript_full.jsonl")
          for home in aop_agy_homes),
        (AOP_RESULT_TOOL, AOP_RESULTS, ""),
        (ZCODE_TOOL, Path(HOME) / ".zcode" / "cli" / "db", "db.sqlite"),
        # A session's log and each subagent's, under sessions/YYYY/MM/DD/<session>/.
        (MUSE_TOOL, data / "muse" / "sessions", "session.jsonl"),
        # OpenCode names its database per release channel, opencode.db on the default
        # ones, and OPENCODE_DB names another, relative to its data directory.
        (OPENCODE_TOOL, *_opencode_database(data / "opencode")),
    ]


SOURCE_TREES: list[tuple[str, Path, str]] | None = None


def source_trees() -> list[tuple[str, Path, str]]:
    """The harness source trees, found on first use rather than at module import."""
    global SOURCE_TREES
    if SOURCE_TREES is None:
        SOURCE_TREES = _home_trees()
    return SOURCE_TREES

TOKEN_SCHEMA = """
    tool VARCHAR,
    project VARCHAR,
    session VARCHAR,
    date VARCHAR,
    model VARCHAR,
    input_tokens INT,
    output_tokens INT,
    cache_write_tokens INT,
    cache_read_tokens INT,
    cache_write_1h_tokens INT,
    total_tokens BIGINT,
    execution_type VARCHAR,
    project_path VARCHAR,
    token_count_type VARCHAR,
    turn_count INTEGER,
    retained_tokens BIGINT,
    source_kind VARCHAR,
    cost_usd DOUBLE,
    source_file VARCHAR,
    timestamp VARCHAR,
    rate_mode VARCHAR,
    quota_used_pct DOUBLE,
    quota_resets_at BIGINT,
    quota_window_minutes INTEGER,
    quota_limit_id VARCHAR,
    quota_plan VARCHAR,
    message_id VARCHAR,
    billing VARCHAR,
    quota_limit_reached BOOLEAN,
    quota_has_credits BOOLEAN
"""

# On Windows, discover WSL home paths for additional data sources
_WSL_HOMES: list[str] = []
if sys.platform == "win32":
    import subprocess as _sp
    try:
        _r = _sp.run(["wsl", "-l", "-q"], capture_output=True, timeout=5)
        if _r.returncode == 0:
            for distro in _r.stdout.decode("utf-16-le", errors="ignore").strip().splitlines():
                distro = distro.strip()
                if not distro:
                    continue
                try:
                    _u = _sp.run(["wsl", "-d", distro, "ls", "/home"],
                                 capture_output=True, text=True, timeout=5)
                    for user in (_u.stdout.strip().splitlines() if _u.returncode == 0 else []):
                        user = user.strip()
                        if user:
                            _WSL_HOMES.append(f"//wsl$/{distro}/home/{user}")
                except (OSError, _sp.TimeoutExpired):
                    pass
    except (FileNotFoundError, OSError, _sp.TimeoutExpired):
        pass

def _sql_literal(s: str) -> str:
    return "'" + s.replace("'", "''") + "'"


def _sql_file_list(paths: list[str]) -> str:
    if len(paths) == 1:
        return _sql_literal(paths[0])
    return "[" + ", ".join(_sql_literal(p) for p in paths) + "]"


def _utc_timestamp(expr: str) -> str:
    """SQL for a timestamp as UTC text ending in Z, whatever the session time zone.

    Logs record UTC, but DuckDB detects some batches as zone-less TIMESTAMP values, and
    a zone-less value would otherwise be read in the local time zone.
    """
    text = f"cast({expr} as VARCHAR)"
    return (f"strftime(timezone('UTC', try_cast(CASE WHEN regexp_matches({text}, "
            f"'(Z|[+-][0-9]{{2}}:?[0-9]{{2}})$') THEN {text} ELSE {text} || 'Z' END "
            f"AS TIMESTAMPTZ)), '%Y-%m-%dT%H:%M:%S.%gZ')")


# The transcript fields the Claude query reads. Declaring them stops DuckDB from inferring
# a schema from sampled files, which fails for some mixes of transcripts and other records.
CLAUDE_COLUMNS = """{
    'type': 'VARCHAR', 'timestamp': 'VARCHAR', 'sessionId': 'VARCHAR',
    'isSidechain': 'BOOLEAN', 'cwd': 'VARCHAR', 'requestId': 'VARCHAR',
    'message': 'STRUCT(id VARCHAR, model VARCHAR, usage STRUCT(input_tokens BIGINT, output_tokens BIGINT,
        cache_creation_input_tokens BIGINT, cache_read_input_tokens BIGINT,
        cache_creation STRUCT(ephemeral_1h_input_tokens BIGINT)))'
}"""


def _claude_sql(source_expr: str) -> str:
    return f"""
SELECT
    'Claude Code' as tool,
    lower(coalesce(nullif(split_part(replace(cwd, '\\', '/'), '/', -1), ''),
             regexp_extract(replace(filename, '\\', '/'), 'projects/([^/]+)/', 1))) as project,
    cast(sessionId as VARCHAR) as session,
    left(cast(timestamp as VARCHAR), 10) as date,
    cast(message.model as VARCHAR) as model,
    coalesce(cast(message.usage.input_tokens as INTEGER), 0) as input_tokens,
    coalesce(cast(message.usage.output_tokens as INTEGER), 0) as output_tokens,
    coalesce(cast(message.usage.cache_creation_input_tokens as INTEGER), 0) as cache_write_tokens,
    coalesce(cast(message.usage.cache_read_input_tokens as INTEGER), 0) as cache_read_tokens,
    -- The part of cache_write_tokens written to the one-hour cache, which main threads use;
    -- absent from transcripts older than the split.
    coalesce(cast(message.usage.cache_creation.ephemeral_1h_input_tokens as INTEGER), 0)
        as cache_write_1h_tokens,
    coalesce(cast(message.usage.input_tokens as INTEGER), 0)
      + coalesce(cast(message.usage.output_tokens as INTEGER), 0)
      + coalesce(cast(message.usage.cache_creation_input_tokens as INTEGER), 0)
      + coalesce(cast(message.usage.cache_read_input_tokens as INTEGER), 0) as total_tokens,
    CASE
        WHEN coalesce(isSidechain, false)
          OR contains(replace(filename, '\\', '/'), '/subagents/')
          OR contains(replace(cwd, '\\', '/'), '/.aop/worktrees/')
        THEN 'subagent'
        ELSE 'interactive'
    END as execution_type,
    replace(cwd, '\\', '/') as project_path,
    'exact' as token_count_type,
    1 as turn_count,
    NULL::BIGINT as retained_tokens,
    'native' as source_kind,
    NULL::DOUBLE as cost_usd,
    replace(filename, '\\', '/') as source_file,
    {_utc_timestamp("timestamp")} as timestamp,
    '' as rate_mode,
    NULL::DOUBLE as quota_used_pct,
    NULL::BIGINT as quota_resets_at,
    NULL::INTEGER as quota_window_minutes,
    NULL::VARCHAR as quota_limit_id,
    -- One API response; Claude Code writes a line for each of its content blocks.
    coalesce(cast(message.id as VARCHAR), cast(requestId as VARCHAR)) as message_id
FROM read_json({source_expr},
    format='newline_delimited', filename=true, columns={CLAUDE_COLUMNS},
    ignore_errors=true, maximum_object_size=67108864)
WHERE type = 'assistant'
  AND message.model != '<synthetic>'
  AND message.usage IS NOT NULL
  AND timestamp IS NOT NULL
  AND NOT contains(replace(filename, '\\', '/'), '/subagents/agent-acompact-')
"""


def _codex_sql(source_expr: str) -> str:
    return f"""
WITH raw AS (
    SELECT
        replace(filename, '\\', '/') as filename,
        json_extract_string(json, '$.type') as type,
        json_extract_string(json, '$.timestamp') as timestamp,
        json_extract(json, '$.payload') as payload_json
    FROM read_json_objects({source_expr},
        format='newline_delimited', filename=true, ignore_errors=true,
        maximum_object_size=67108864)
    WHERE json_extract_string(json, '$.type')
          IN ('session_meta', 'event_msg', 'turn_context')
),
projects AS (
    SELECT
        filename,
        try_cast(timestamp AS TIMESTAMPTZ) as session_started_at,
        json_extract_string(payload_json, '$.forked_from_id') IS NOT NULL
          OR json_extract_string(payload_json, '$.parent_thread_id') IS NOT NULL as is_fork,
        json_extract_string(payload_json, '$.cwd') as project_path,
        split_part(json_extract_string(payload_json, '$.cwd'), '/', -1) as project,
        CASE
            WHEN contains(json_extract_string(payload_json, '$.cwd'), '/.aop/worktrees/')
              OR json_extract(payload_json, '$.source.subagent') IS NOT NULL
              OR json_extract_string(payload_json, '$.thread_source') = 'subagent'
              OR json_extract_string(payload_json, '$.parent_thread_id') IS NOT NULL
              OR json_extract_string(payload_json, '$.agent_path') IS NOT NULL
            THEN 'subagent'
            WHEN json_extract_string(payload_json, '$.originator') = 'codex_exec'
              OR json_extract_string(payload_json, '$.source') = 'exec'
            THEN 'exec'
            WHEN json_extract_string(payload_json, '$.thread_source') = 'user'
              OR json_extract_string(payload_json, '$.originator') IN ('codex-tui', 'codex_cli_rs')
              OR json_extract_string(payload_json, '$.source') = 'cli'
            THEN 'interactive'
            ELSE 'unknown'
        END as execution_type
    FROM raw WHERE type = 'session_meta'
    QUALIFY row_number() OVER (
        PARTITION BY filename
        ORDER BY contains(filename, coalesce(
                     json_extract_string(payload_json, '$.id'), '')) DESC,
                 timestamp ASC
    ) = 1
),
timeline AS (
    SELECT
        *,
        CASE
            WHEN type = 'turn_context'
            THEN json_extract_string(payload_json, '$.model')
            WHEN type = 'event_msg'
              AND json_extract_string(payload_json, '$.type') = 'thread_settings_applied'
            THEN json_extract_string(payload_json, '$.thread_settings.model')
        END as model_event,
        CASE
            WHEN type = 'event_msg'
              AND json_extract_string(payload_json, '$.type') = 'thread_settings_applied'
            THEN json_extract_string(payload_json, '$.thread_settings.service_tier')
        END as rate_mode_event
    FROM raw
),
enriched AS (
    SELECT
        *,
        -- Before a session's first model event, such as a fork replaying its parent's
        -- history, take the first model the session names.
        coalesce(
            last_value(model_event IGNORE NULLS) OVER (
                PARTITION BY filename ORDER BY timestamp
                ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
            ),
            first_value(model_event IGNORE NULLS) OVER (
                PARTITION BY filename ORDER BY timestamp
                ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING
            )
        ) as model,
        last_value(rate_mode_event IGNORE NULLS) OVER (
            PARTITION BY filename ORDER BY timestamp
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
        ) as rate_mode
    FROM timeline
),
replay_seconds AS (
    SELECT
        r.filename,
        date_trunc('second', try_cast(r.timestamp AS TIMESTAMPTZ)) as replay_second,
        count(*) as event_count,
        max(try_cast(r.timestamp AS TIMESTAMPTZ)) as cutoff
    FROM enriched r
    JOIN projects p ON r.filename = p.filename
    WHERE p.is_fork
      AND r.type = 'event_msg'
      AND json_extract_string(r.payload_json, '$.type') = 'token_count'
      AND try_cast(r.timestamp AS TIMESTAMPTZ)
          BETWEEN p.session_started_at AND p.session_started_at + INTERVAL '5 seconds'
    GROUP BY r.filename, replay_second
    HAVING count(*) >= 10
),
replay_cutoffs AS (
    SELECT filename, max(cutoff) as cutoff
    FROM replay_seconds
    GROUP BY filename
),
token_entries AS (
    SELECT
        r.filename, r.timestamp, r.model, r.rate_mode,
        try_cast(json_extract_string(
            r.payload_json, '$.info.total_token_usage.total_tokens') as BIGINT) as cum_total,
        try_cast(json_extract_string(
            r.payload_json, '$.info.last_token_usage.total_tokens') as BIGINT) as last_total,
        greatest(
            coalesce(try_cast(json_extract_string(
                r.payload_json, '$.info.last_token_usage.input_tokens') as INTEGER), 0)
            - coalesce(try_cast(json_extract_string(
                r.payload_json, '$.info.last_token_usage.cached_input_tokens') as INTEGER), 0)
            - coalesce(try_cast(json_extract_string(
                r.payload_json, '$.info.last_token_usage.cache_write_input_tokens') as INTEGER), 0),
            0
        ) as input_tokens,
        coalesce(try_cast(json_extract_string(
            r.payload_json, '$.info.last_token_usage.output_tokens') as INTEGER), 0)
            as output_tokens,
        coalesce(try_cast(json_extract_string(
            r.payload_json, '$.info.last_token_usage.cache_write_input_tokens') as INTEGER), 0)
            as cache_write_tokens,
        coalesce(try_cast(json_extract_string(
            r.payload_json, '$.info.last_token_usage.cached_input_tokens') as INTEGER), 0)
            as cache_read_tokens,
        CASE
            WHEN try_cast(json_extract_string(
                r.payload_json, '$.rate_limits.primary.window_minutes') as INTEGER) = 10080
            THEN try_cast(json_extract_string(
                r.payload_json, '$.rate_limits.primary.used_percent') as DOUBLE)
            WHEN try_cast(json_extract_string(
                r.payload_json, '$.rate_limits.secondary.window_minutes') as INTEGER) = 10080
            THEN try_cast(json_extract_string(
                r.payload_json, '$.rate_limits.secondary.used_percent') as DOUBLE)
        END as quota_used_pct,
        CASE
            WHEN try_cast(json_extract_string(
                r.payload_json, '$.rate_limits.primary.window_minutes') as INTEGER) = 10080
            THEN try_cast(json_extract_string(
                r.payload_json, '$.rate_limits.primary.resets_at') as BIGINT)
            WHEN try_cast(json_extract_string(
                r.payload_json, '$.rate_limits.secondary.window_minutes') as INTEGER) = 10080
            THEN try_cast(json_extract_string(
                r.payload_json, '$.rate_limits.secondary.resets_at') as BIGINT)
        END as quota_resets_at,
        CASE
            WHEN try_cast(json_extract_string(
                r.payload_json, '$.rate_limits.primary.window_minutes') as INTEGER) = 10080
              OR try_cast(json_extract_string(
                r.payload_json, '$.rate_limits.secondary.window_minutes') as INTEGER) = 10080
            THEN 10080
        END as quota_window_minutes,
        CASE
            WHEN try_cast(json_extract_string(
                r.payload_json, '$.rate_limits.primary.window_minutes') as INTEGER) = 10080
              OR try_cast(json_extract_string(
                r.payload_json, '$.rate_limits.secondary.window_minutes') as INTEGER) = 10080
            THEN json_extract_string(r.payload_json, '$.rate_limits.limit_id')
        END as quota_limit_id,
        CASE
            WHEN try_cast(json_extract_string(
                r.payload_json, '$.rate_limits.primary.window_minutes') as INTEGER) = 10080
              OR try_cast(json_extract_string(
                r.payload_json, '$.rate_limits.secondary.window_minutes') as INTEGER) = 10080
            THEN json_extract_string(r.payload_json, '$.rate_limits.plan_type')
        END as quota_plan,
        -- Whether this request's own limit reading, which follows it, shows a window of the
        -- plan full or a limit reached, and whether the account had credits then.
        greatest(
            coalesce(try_cast(json_extract_string(
                r.payload_json, '$.rate_limits.primary.used_percent') as DOUBLE), 0),
            coalesce(try_cast(json_extract_string(
                r.payload_json, '$.rate_limits.secondary.used_percent') as DOUBLE), 0)) >= 100
          OR json_extract_string(r.payload_json, '$.rate_limits.rate_limit_reached_type')
             IS NOT NULL as limit_reached,
        coalesce(try_cast(json_extract_string(
            r.payload_json, '$.rate_limits.credits.has_credits') as BOOLEAN), false)
          OR coalesce(try_cast(json_extract_string(
            r.payload_json, '$.rate_limits.credits.unlimited') as BOOLEAN), false) as has_credits,
        json_extract(r.payload_json, '$.rate_limits') IS NOT NULL
          AND json_type(json_extract(r.payload_json, '$.rate_limits')) = 'OBJECT' as has_rate_limits,
        LAG(try_cast(json_extract_string(
            r.payload_json, '$.info.total_token_usage.total_tokens') as BIGINT))
            OVER (PARTITION BY r.filename ORDER BY r.timestamp) as prev_cum
    FROM enriched r
    LEFT JOIN replay_cutoffs replay ON r.filename = replay.filename
    WHERE r.type = 'event_msg'
      AND json_extract_string(r.payload_json, '$.type') = 'token_count'
      AND json_extract(r.payload_json, '$.info') IS NOT NULL
      AND r.timestamp IS NOT NULL
      AND (replay.cutoff IS NULL
           OR try_cast(r.timestamp AS TIMESTAMPTZ) > replay.cutoff)
)
SELECT
    'Codex' as tool,
    lower(coalesce(p.project, regexp_extract(t.filename, '([^/]+)[.]jsonl(?:[.]zst)?$', 1))) as project,
    -- The thread id ending the rollout file name, which AOP also records for the run.
    coalesce(nullif(regexp_extract(t.filename, '([0-9a-f]{{8}}(-[0-9a-f]{{4}}){{3}}-[0-9a-f]{{12}})[.]jsonl(?:[.]zst)?$', 1), ''),
             regexp_extract(t.filename, '([^/]+)[.]jsonl(?:[.]zst)?$', 1)) as session,
    left(cast(t.timestamp as VARCHAR), 10) as date,
    coalesce(t.model, '') as model,
    t.input_tokens, t.output_tokens, t.cache_write_tokens, t.cache_read_tokens,
    CASE
        WHEN t.last_total > 0 THEN t.last_total
        WHEN t.cum_total IS NOT NULL AND t.prev_cum IS NOT NULL THEN t.cum_total - t.prev_cum
        ELSE 0
    END as total_tokens,
    coalesce(p.execution_type, 'unknown') as execution_type,
    coalesce(p.project_path, p.project,
             regexp_extract(t.filename, '([^/]+)[.]jsonl(?:[.]zst)?$', 1)) as project_path,
    'exact' as token_count_type,
    1 as turn_count,
    NULL::BIGINT as retained_tokens,
    'native' as source_kind,
    NULL::DOUBLE as cost_usd,
    t.filename as source_file,
    {_utc_timestamp("t.timestamp")} as timestamp,
    coalesce(t.rate_mode, 'default') as rate_mode,
    t.quota_used_pct,
    t.quota_resets_at,
    t.quota_window_minutes,
    t.quota_limit_id,
    t.quota_plan,
    -- Whether each request was paid with credits is decided across sessions after loading,
    -- by _mark_codex_credits.
    CASE WHEN t.has_rate_limits THEN t.limit_reached END as quota_limit_reached,
    CASE WHEN t.has_rate_limits THEN t.has_credits END as quota_has_credits
FROM token_entries t
LEFT JOIN projects p ON t.filename = p.filename
WHERE (t.cum_total IS NULL OR t.cum_total != coalesce(t.prev_cum, -1))
  AND CASE
        WHEN t.last_total > 0 THEN t.last_total
        WHEN t.cum_total IS NOT NULL AND t.prev_cum IS NOT NULL THEN t.cum_total - t.prev_cum
        ELSE 0
      END > 0
"""


# Gemini CLI names a project's directory under tmp/ by the name projects.json gives the
# project path, or in older homes by the path's SHA-256, shortened here to 8 characters.
GEMINI_PROJECT = """CASE WHEN length(project_raw) = 64 AND regexp_matches(project_raw, '^[0-9a-f]+$')
         THEN left(cast(project_raw as VARCHAR), 8) ELSE lower(cast(project_raw as VARCHAR)) END"""


def _gemini_jsonl_sql(source_expr: str) -> str:
    """Gemini CLI chats as JSON Lines: a session line, then one line per message. A message
    Gemini CLI rewrites is appended again with the same id, so its last line counts;
    lines that only $set session fields carry no usage."""
    return f"""
WITH lines AS (
    SELECT replace(filename, '\\', '/') as filename, json, row_number() OVER () as line
    FROM read_json_objects({source_expr}, format='newline_delimited', filename=true,
                           ignore_errors=true, maximum_object_size=67108864)
),
sessions AS (
    SELECT filename, arg_min(json_extract_string(json, '$.sessionId'), line) as session
    FROM lines WHERE json_extract_string(json, '$.sessionId') IS NOT NULL
    GROUP BY filename
),
messages AS (
    SELECT filename, json as m FROM lines
    WHERE json_extract_string(json, '$.type') = 'gemini'
      AND json_extract(json, '$.tokens') IS NOT NULL
    QUALIFY row_number() OVER (
        PARTITION BY filename, json_extract_string(json, '$.id') ORDER BY line DESC) = 1
),
raw AS (
    SELECT messages.filename,
           regexp_extract(messages.filename, '.*/tmp/([^/]+)/chats/', 1) as project_raw,
           session, m,
           json_extract_string(m, '$.timestamp') as ts,
           coalesce(try_cast(json_extract_string(m, '$.tokens.input') as INT), 0) as input,
           coalesce(try_cast(json_extract_string(m, '$.tokens.output') as INT), 0) as output,
           coalesce(try_cast(json_extract_string(m, '$.tokens.cached') as INT), 0) as cached,
           coalesce(try_cast(json_extract_string(m, '$.tokens.total') as INT), 0) as total
    FROM messages LEFT JOIN sessions USING (filename)
)
SELECT
    'Gemini' as tool,
    {GEMINI_PROJECT} as project,
    session,
    left(ts, 10) as date,
    json_extract_string(m, '$.model') as model,
    input as input_tokens,
    output as output_tokens,
    0 as cache_write_tokens,
    cached as cache_read_tokens,
    total as total_tokens,
    'interactive' as execution_type,
    {GEMINI_PROJECT} as project_path,
    'exact' as token_count_type,
    1 as turn_count,
    NULL::BIGINT as retained_tokens,
    'native' as source_kind,
    NULL::DOUBLE as cost_usd,
    filename as source_file,
    {_utc_timestamp("ts")} as timestamp,
    '' as rate_mode,
    NULL::DOUBLE as quota_used_pct,
    NULL::BIGINT as quota_resets_at,
    NULL::INTEGER as quota_window_minutes,
    NULL::VARCHAR as quota_limit_id
FROM raw
WHERE total > 0
"""


def _gemini_sql(source_expr: str) -> str:
    return f"""
WITH raw AS (
    SELECT replace(filename, '\\', '/') as filename,
           regexp_extract(replace(filename, '\\', '/'), '.*/tmp/([^/]+)/chats/', 1) as project_raw,
           cast(sessionId as VARCHAR) as session,
           unnest(messages) as m
    FROM read_json({source_expr},
        format='auto', filename=true, union_by_name=true,
        ignore_errors=true, maximum_depth=5, maximum_object_size=67108864)
)
SELECT
    'Gemini' as tool,
    {GEMINI_PROJECT} as project,
    session,
    left(cast(m.timestamp as VARCHAR), 10) as date,
    cast(m.model as VARCHAR) as model,
    coalesce(m.tokens.input::INT, 0) as input_tokens,
    coalesce(m.tokens.output::INT, 0) as output_tokens,
    0 as cache_write_tokens,
    coalesce(m.tokens.cached::INT, 0) as cache_read_tokens,
    coalesce(m.tokens.total::INT, 0) as total_tokens,
    'interactive' as execution_type,
    {GEMINI_PROJECT} as project_path,
    'exact' as token_count_type,
    1 as turn_count,
    NULL::BIGINT as retained_tokens,
    'native' as source_kind,
    NULL::DOUBLE as cost_usd,
    filename as source_file,
    {_utc_timestamp("m.timestamp")} as timestamp,
    '' as rate_mode,
    NULL::DOUBLE as quota_used_pct,
    NULL::BIGINT as quota_resets_at,
    NULL::INTEGER as quota_window_minutes,
    NULL::VARCHAR as quota_limit_id
FROM raw
WHERE m.tokens IS NOT NULL
  AND m.tokens.total > 0
"""


# Antigravity's conversation index, and the map from each workspace to its latest
# conversation, which names a running conversation before the index is rewritten.
AGY_METADATA_FILES = ("conversation_metadata.json", "last_conversations.json")


def _agy_metadata_paths() -> list[str]:
    homes = [Path(home) / ".gemini" / "antigravity-cli" for home in [HOME, *_WSL_HOMES]]
    homes += [root.parent for tool, root, _ in source_trees() if tool == "Agy"]
    paths = [home / "cache" / name for home in dict.fromkeys(homes) for name in AGY_METADATA_FILES]
    return [path.as_posix() for path in paths if path.exists()]


AGY_MODELS_TABLE = "agy_conversation_models"
# In each generation's metadata protobuf, field 19 (tag 0x9a 0x01) is the serving model
# name, a length-prefixed string directly after the request's 16-character hex hash;
# matching the hash too keeps the same tag inside message content from matching. Most
# records end with field 21 (tag 0xaa 0x01), the display name of the model the user
# selected, such as "Gemini 3.5 Flash (High)". Serving names can be aliases:
# gemini-default and gemini-3-flash-a both ran Gemini 3.5 Flash (High).
AGY_SERVED_FIELD = re.compile(rb"[0-9a-f]{16}\x9a\x01([\x01-\x7f])")
AGY_SELECTED_FIELD = re.compile(rb"\xaa\x01([\x01-\x7f])([\x20-\x7e]+)\Z")
# Antigravity also notes each model choice in the conversation, which covers sessions
# whose records lack the display name field.
AGY_SELECTION_SETTING = re.compile(
    rb"changed setting `Model Selection` from [^`\n]*? to "
    rb"((?:Gemini|Claude|GPT)[\w .-]*?(?: \(\w+\))?)\. "
)


AGY_USAGE_TABLE = "agy_generation_usage"


def _protobuf_fields(data: bytes) -> list[tuple[int, int | bytes]]:
    """The top-level (field, value) pairs of a protobuf message: varints as ints and
    length-delimited fields as bytes. Fixed-width fields are skipped. A malformed
    message gives the fields read before the error."""
    fields: list[tuple[int, int | bytes]] = []
    position = 0

    def varint() -> int:
        nonlocal position
        value = shift = 0
        while True:
            byte = data[position]
            position += 1
            value |= (byte & 0x7F) << shift
            shift += 7
            if byte < 0x80:
                return value

    try:
        while position < len(data):
            key = varint()
            field, wire = key >> 3, key & 7
            if wire == 0:
                fields.append((field, varint()))
            elif wire == 2:
                length = varint()
                fields.append((field, data[position:position + length]))
                position += length
            elif wire in (1, 5):
                position += 8 if wire == 1 else 4
            else:
                break
    except IndexError:
        pass
    return fields


def _agy_generation_usage(data: bytes) -> tuple[int, int, int, int] | None:
    """A model call's step index, uncached input, cache reads and output from its
    generation metadata, or None when it recorded no usage.

    Field 1 holds the call: its field 4 is the usage Antigravity also prints for the step,
    with uncached input in field 2, cache reads in field 5 and output including thinking
    in field 3, and its field 20 entries are key and value pairs naming last_step_index.
    """
    call = next((value for field, value in _protobuf_fields(data)
                 if field == 1 and isinstance(value, bytes)), None)
    if call is None:
        return None
    usage = step = None
    for field, value in _protobuf_fields(call):
        if field == 4 and isinstance(value, bytes):
            usage = {f: v for f, v in _protobuf_fields(value) if isinstance(v, int)}
        elif field == 20 and isinstance(value, bytes):
            entry = dict(_protobuf_fields(value))
            if entry.get(1) == b"last_step_index" and isinstance(entry.get(2), bytes):
                try:
                    step = int(entry[2])
                except ValueError:
                    pass
    if not usage or 2 not in usage:
        return None
    return step if step is not None else -1, usage.get(2, 0), usage.get(5, 0), usage.get(3, 0)


def _agy_slug(display_name: str) -> str:
    """Antigravity's slug for a display name: "Gemini 3.5 Flash (High)" is gemini-3.5-flash-high."""
    return "-".join(display_name.lower().replace("(", "").replace(")", "").split())


def _load_agy_models(db: duckdb.DuckDBPyConnection, transcript_paths: list[str]) -> None:
    """Record each session's model, and each model call's usage, from Antigravity's
    conversation database.

    Transcripts do not name the model; each model call's generation metadata in
    conversations/<session>.db does. A session's model is the selected model most of its
    calls recorded, else the last model selection noted in the conversation, else the
    serving name most of its calls used.
    """
    rows = []
    usage_rows = []
    for transcript in transcript_paths:
        path = Path(transcript)
        session = path.parents[2].name
        database = path.parents[4] / "conversations" / f"{session}.db"
        if not database.exists():
            continue
        selected: dict[str, int] = {}
        served: dict[str, int] = {}
        selection = None
        try:
            source = sqlite3.connect(f"{database.as_uri()}?mode=ro", uri=True)
            try:
                for (data,) in source.execute("SELECT data FROM gen_metadata ORDER BY idx"):
                    data = data or b""
                    usage = _agy_generation_usage(data)
                    if usage:
                        usage_rows.append((session, *usage))
                    display = AGY_SELECTED_FIELD.search(data)
                    if display and display.group(1)[0] == len(display.group(2)):
                        name = _agy_slug(display.group(2).decode())
                        selected[name] = selected.get(name, 0) + 1
                    serving = AGY_SERVED_FIELD.search(data)
                    if serving:
                        end = serving.end() + serving.group(1)[0]
                        name = data[serving.end():end].decode(errors="replace")
                        served[name] = served.get(name, 0) + 1
                    for choice in AGY_SELECTION_SETTING.findall(data):
                        selection = _agy_slug(choice.decode())
            finally:
                source.close()
        except sqlite3.Error as error:
            print(f"  warning: could not read Antigravity models from {database}: {error}",
                  file=sys.stderr)
        model = (max(selected, key=selected.get) if selected
                 else selection or (max(served, key=served.get) if served else None))
        if model:
            rows.append((session, model))
    db.execute(f"CREATE OR REPLACE TEMP TABLE {AGY_MODELS_TABLE} (session VARCHAR, model VARCHAR)")
    if rows:
        insert_rows(db, AGY_MODELS_TABLE, rows)
    db.execute(f"""CREATE OR REPLACE TEMP TABLE {AGY_USAGE_TABLE} (session VARCHAR,
                   step_index BIGINT, input BIGINT, cache_read BIGINT, output BIGINT)""")
    if usage_rows:
        insert_rows(db, AGY_USAGE_TABLE, usage_rows)


def _agy_metadata_cte(metadata_expr: str | None) -> str:
    """The CTEs ending in `metadata`: each session in Antigravity's conversation index and
    workspace map, with its workspace path."""
    if metadata_expr:
        return f"""
metadata_raw AS (
    SELECT entry.value as conversation
    FROM read_json_objects({metadata_expr}, format='auto', ignore_errors=true) source,
         json_each(source.json, '$.conversations') entry
),
latest_raw AS (
    SELECT entry.key as workspace_path, json_extract_string(entry.value, '$') as session
    FROM read_json_objects({metadata_expr}, format='auto', ignore_errors=true) source,
         json_each(source.json) entry
    WHERE json_type(entry.value) = 'VARCHAR'
),
metadata AS (
    SELECT session, workspace_path FROM (
        SELECT
            json_extract_string(conversation, '$.summary.ID') as session,
            regexp_replace(
                json_extract_string(conversation, '$.summary.WorkspaceURIs[0]'),
                '^file://', ''
            ) as workspace_path,
            0 as source_rank
        FROM metadata_raw
        UNION ALL
        SELECT session, workspace_path, 1 FROM latest_raw
    )
    WHERE session IS NOT NULL
    QUALIFY row_number() OVER (
        PARTITION BY session ORDER BY workspace_path IS NOT NULL DESC, source_rank
    ) = 1
),
"""
    return """
metadata AS (
    SELECT NULL::VARCHAR as session, NULL::VARCHAR as workspace_path WHERE false
),
"""


def _agy_session_workspaces(
    db: duckdb.DuckDBPyConnection | None = None,
    cache_conn: sqlite3.Connection | None = None,
    *,
    write: bool = True,
) -> dict[str, str | None]:
    """Each session Antigravity's metadata lists, with the workspace the reader takes from it."""
    paths = _agy_metadata_paths()
    return token_cache.refresh_agy_workspaces(cache_conn, paths, write=write)


# Where Antigravity logs have recorded each count of a model call's usage, in order of
# preference.
AGY_EXACT_USAGE_PATHS = {
    "exact_input_raw": ["$.usageMetadata.promptTokenCount", "$.usage_metadata.prompt_token_count",
                        "$.usage.prompt_tokens", "$.usage.input_tokens", "$.usage.inputTokens"],
    "exact_cache": ["$.usageMetadata.cachedContentTokenCount",
                    "$.usage_metadata.cached_content_token_count",
                    "$.usage.cache_read_tokens", "$.usage.cached_input_tokens"],
    "exact_output_raw": ["$.usageMetadata.candidatesTokenCount",
                         "$.usage_metadata.candidates_token_count", "$.usage.completion_tokens",
                         "$.usage.output_tokens", "$.usage.outputTokens"],
    "exact_thinking": ["$.usageMetadata.thoughtsTokenCount",
                       "$.usage_metadata.thoughts_token_count"],
    "exact_total": ["$.usageMetadata.totalTokenCount", "$.usage_metadata.total_token_count",
                    "$.usage.total_tokens", "$.usage.totalTokens"],
}


def _agy_exact_usage_sql() -> tuple[str, str]:
    """SQL that extracts every usage path from a line at once, and the columns that pick
    each count's first recorded path. Each json_extract_string call parses the line again,
    and DuckDB's memory while scanning logs grows with the number of calls: one call per
    path put a 120 MB batch of transcripts over a 4 GB limit."""
    paths = [path for column in AGY_EXACT_USAGE_PATHS.values() for path in column]
    values = ("json_extract_string(event_json, ["
              + ", ".join(map(_sql_literal, paths)) + "]) as usage_values")
    columns, index = [], 1
    for name, column in AGY_EXACT_USAGE_PATHS.items():
        picks = ", ".join(f"usage_values[{index + k}]" for k in range(len(column)))
        columns.append(f"        try_cast(coalesce({picks}) as BIGINT) as {name},")
        index += len(column)
    return values, "\n".join(columns)


AGY_METADATA_TABLE = "agy_session_metadata"


def _agy_sql(source_expr: str, metadata_expr: str | None = None,
             models_table: str | None = None, usage_table: str | None = None,
             metadata_table: str | None = None) -> str:
    """Load top-level Antigravity sessions with each model call's usage.

    models_table maps sessions to models when transcripts do not name them. usage_table
    holds the exact usage of each call that the session's conversation database recorded;
    a call is timed by the transcript step it ended on. A session without recorded usage
    is estimated from its transcript, charging each response the whole transcript so far
    as uncached input.
    """
    if metadata_table is not None:
        session_filter = "m.session IS NOT NULL"
        metadata_cte = f"metadata AS (SELECT session, workspace_path FROM {metadata_table}),\n"
    else:
        if metadata_expr is None:
            metadata_paths = _agy_metadata_paths()
            metadata_expr = _sql_file_list(metadata_paths) if metadata_paths else None
        session_filter = "m.session IS NOT NULL" if metadata_expr else "true"
        metadata_cte = _agy_metadata_cte(metadata_expr)
    models_cte = (
        f"conversation_models AS (SELECT session, model FROM {models_table}),"
        if models_table else
        "conversation_models AS (SELECT NULL::VARCHAR as session, NULL::VARCHAR as model WHERE false),"
    )
    exact_values, exact_columns = _agy_exact_usage_sql()
    usage_cte = (
        f"generation_usage AS (SELECT * FROM {usage_table}),"
        if usage_table else
        """generation_usage AS (SELECT NULL::VARCHAR as session, NULL::BIGINT as step_index,
               NULL::BIGINT as input, NULL::BIGINT as cache_read, NULL::BIGINT as output
           WHERE false),"""
    )

    return f"""
WITH raw AS (
    SELECT replace(filename, '\\', '/') as filename, json as event_json
    FROM read_json_objects({source_expr},
        format='newline_delimited', filename=true, ignore_errors=true)
),
events AS (
    SELECT DISTINCT
        filename,
        event_json,
        try_cast(json_extract_string(event_json, '$.step_index') as BIGINT) as step_index,
        json_extract_string(event_json, '$.type') as type,
        json_extract_string(event_json, '$.status') as status,
        json_extract_string(event_json, '$.created_at') as created_at,
        coalesce(
            json_extract_string(event_json, '$.tool_calls[0].args.Cwd'),
            json_extract_string(event_json, '$.tool_calls[0].args.cwd'),
            json_extract_string(event_json, '$.tool_calls[0].args.WorkspaceRoot'),
            json_extract_string(event_json, '$.cwd')
        ) as observed_path,
        coalesce(
            json_extract_string(event_json, '$.model'),
            json_extract_string(event_json, '$.modelVersion'),
            json_extract_string(event_json, '$.usageMetadata.model')
        ) as model,
{exact_columns}
        length(coalesce(json_extract_string(event_json, '$.content'), ''))
        + length(coalesce(json_extract_string(event_json, '$.thinking'), ''))
        + length(coalesce(cast(json_extract(event_json, '$.tool_calls') as VARCHAR), ''))
            as retained_chars
    FROM (SELECT *, {exact_values} FROM raw)
),
{metadata_cte}
{models_cte}
{usage_cte}
session_meta AS (
    SELECT
        filename,
        regexp_extract(filename, '/brain/([^/]+)/', 1) as session,
        arg_min(observed_path, coalesce(step_index, 9223372036854775807))
            FILTER (WHERE observed_path IS NOT NULL) as observed_path,
        arg_min(model, coalesce(step_index, 9223372036854775807))
            FILTER (WHERE model IS NOT NULL) as model
    FROM events
    GROUP BY filename
),
sessions AS (
    SELECT
        s.filename,
        s.session,
        coalesce(nullif(m.workspace_path, ''), s.observed_path) as project_path,
        coalesce(s.model, c.model) as model
    FROM session_meta s
    LEFT JOIN metadata m USING (session)
    LEFT JOIN conversation_models c USING (session)
    WHERE {session_filter}
),
ordered AS (
    SELECT
        e.*,
        coalesce(sum(e.retained_chars) OVER (
            PARTITION BY e.filename
            ORDER BY e.step_index NULLS LAST, e.created_at, e.event_json
            ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
        ), 0)::BIGINT as context_chars
    FROM events e
    JOIN sessions s USING (filename)
    WHERE e.status = 'DONE'
      AND e.created_at IS NOT NULL
      AND e.type != 'CONVERSATION_HISTORY'
),
turns AS (
    SELECT
        filename,
        left(cast(created_at as VARCHAR), 10) as date,
        {_utc_timestamp("created_at")} as timestamp,
        exact_input_raw IS NOT NULL AND exact_output_raw IS NOT NULL as is_exact,
        CASE WHEN is_exact THEN
            greatest(exact_input_raw - coalesce(exact_cache, 0), 0)
        ELSE ceil(context_chars / 4.0) END::BIGINT as input_tokens,
        CASE WHEN is_exact THEN
            exact_output_raw + coalesce(exact_thinking, 0)
        ELSE ceil(retained_chars / 4.0) END::BIGINT as output_tokens,
        CASE WHEN is_exact THEN coalesce(exact_cache, 0) ELSE 0 END::BIGINT
            as cache_read_tokens,
        CASE WHEN is_exact THEN
            coalesce(exact_total, exact_input_raw + exact_output_raw
                     + coalesce(exact_thinking, 0))
        ELSE ceil(context_chars / 4.0) + ceil(retained_chars / 4.0)
        END::BIGINT as total_tokens
    FROM ordered
    WHERE type = 'PLANNER_RESPONSE'
      AND filename NOT IN (SELECT filename FROM sessions
                           WHERE session IN (SELECT session FROM generation_usage))
    UNION ALL
    SELECT
        s.filename,
        left(cast(step.created_at as VARCHAR), 10) as date,
        {_utc_timestamp("step.created_at")} as timestamp,
        true as is_exact,
        u.input as input_tokens,
        u.output as output_tokens,
        u.cache_read as cache_read_tokens,
        u.input + u.cache_read + u.output as total_tokens
    FROM generation_usage u
    JOIN sessions s USING (session)
    ASOF LEFT JOIN (
        SELECT filename, step_index, min(created_at) as created_at FROM events
        WHERE step_index IS NOT NULL AND created_at IS NOT NULL GROUP BY ALL
    ) step ON step.filename = s.filename AND u.step_index >= step.step_index
    WHERE u.input + u.cache_read + u.output > 0
),
retained_daily AS (
    SELECT
        e.filename,
        left(cast(e.created_at as VARCHAR), 10) as date,
        ceil(sum(e.retained_chars) / 4.0)::BIGINT as retained_tokens
    FROM events e
    JOIN sessions s USING (filename)
    WHERE e.status = 'DONE'
      AND e.created_at IS NOT NULL
      AND e.type != 'CONVERSATION_HISTORY'
    GROUP BY e.filename, left(cast(e.created_at as VARCHAR), 10)
),
turn_rows AS (
    SELECT
        t.*,
        CASE WHEN row_number() OVER (
            PARTITION BY t.filename, t.date ORDER BY t.timestamp
        ) = 1 THEN r.retained_tokens END as retained_tokens
    FROM turns t
    LEFT JOIN retained_daily r USING (filename, date)
)
SELECT
    'Agy' as tool,
    lower(coalesce(
        nullif(CASE WHEN contains(replace(m.project_path, '\\', '/'), '/.aop/worktrees/')
                    THEN split_part(split_part(replace(m.project_path, '\\', '/'), '/.aop/', 1), '/', -1)
                    ELSE split_part(replace(m.project_path, '\\', '/'), '/', -1)
               END, ''),
                   'antigravity')) as project,
    m.session,
    t.date,
    coalesce(m.model, '') as model,
    t.input_tokens::INT as input_tokens,
    t.output_tokens::INT as output_tokens,
    0 as cache_write_tokens,
    t.cache_read_tokens::INT as cache_read_tokens,
    t.total_tokens as total_tokens,
    CASE WHEN contains(replace(m.project_path, '\\', '/'), '/.aop/worktrees/')
         THEN 'subagent' ELSE 'interactive' END as execution_type,
    coalesce(replace(m.project_path, '\\', '/'), 'antigravity') as project_path,
    CASE WHEN t.is_exact THEN 'exact' ELSE 'estimated_processed' END as token_count_type,
    1 as turn_count,
    t.retained_tokens,
    'native' as source_kind,
    NULL::DOUBLE as cost_usd,
    t.filename as source_file,
    t.timestamp,
    '' as rate_mode,
    NULL::DOUBLE as quota_used_pct,
    NULL::BIGINT as quota_resets_at,
    NULL::INTEGER as quota_window_minutes,
    NULL::VARCHAR as quota_limit_id
FROM turn_rows t
JOIN sessions m USING (filename)
WHERE t.total_tokens > 0
"""


AOP_USAGE_SCHEMA = "aop-token-usage-v3"


def _limit_reached(report: str) -> str:
    """SQL for whether a Codex limit report in AOP's facts shows a window full or a limit
    reached, or NULL without a report."""
    return f"""CASE WHEN {report} IS NOT NULL AND json_type({report}) = 'OBJECT' THEN
            greatest(coalesce(try_cast(json_extract_string({report}, '$.primary.used_percent') as DOUBLE), 0),
                     coalesce(try_cast(json_extract_string({report}, '$.secondary.used_percent') as DOUBLE), 0))
                >= 100
            OR json_extract_string({report}, '$.rate_limit_reached_type') IS NOT NULL END"""


def _limit_credits(report: str) -> str:
    """SQL for whether a Codex limit report in AOP's facts shows credits available."""
    return f"""CASE WHEN {report} IS NOT NULL AND json_type({report}) = 'OBJECT' THEN
            coalesce(try_cast(json_extract_string({report}, '$.has_credits') as BOOLEAN), false)
            OR coalesce(try_cast(json_extract_string({report}, '$.unlimited_credits') as BOOLEAN), false)
            END"""


def _epoch_ms_timestamp(ms: str) -> str:
    return f"strftime(timezone('UTC', to_timestamp({ms} / 1000.0)), '%Y-%m-%dT%H:%M:%S.%gZ')"


def _aop_part(column: str, past: str) -> str:
    """SQL for one part of an AOP run's tokens: credits says which part."""
    return f"""CASE
        WHEN billing_route = 'provider-credits' THEN CASE WHEN credits THEN {column} ELSE 0 END
        WHEN credits THEN least({past}, {column})
        ELSE {column} - least({past}, {column}) END"""


def _aop_sql(source_expr: str) -> str:
    """Load the per-run usage Agent Orchestration Process records in v3 results."""
    return f"""
WITH raw AS (
    SELECT replace(filename, '\\', '/') as filename, json as result_json
    FROM read_json_objects({source_expr}, format='auto', filename=true,
                           ignore_errors=true)
),
stored AS (
    SELECT
        filename,
        json_extract_string(result_json, '$.usage_schema') as usage_schema,
        json_extract_string(result_json, '$.accounting_status') as accounting_status,
        json_extract(result_json, '$.usage') IS NOT NULL as has_usage,
        lower(json_extract_string(result_json, '$.provider')) as provider,
        json_extract_string(result_json, '$.inference_provider') as inference_provider,
        json_extract_string(result_json, '$.run_id') as run_id,
        json_extract_string(result_json, '$.session_id') as session_id,
        json_extract_string(result_json, '$.task') as task,
        json_extract_string(result_json, '$.model') as model,
        {_utc_timestamp("""coalesce(
            json_extract_string(result_json, '$.started_at'),
            json_extract_string(result_json, '$.finished_at'))""")} as timestamp,
        greatest(coalesce(try_cast(json_extract_string(
            result_json, '$.usage.input_tokens') as BIGINT), 0), 0) as raw_input,
        greatest(coalesce(try_cast(json_extract_string(
            result_json, '$.usage.cached_input_tokens') as BIGINT), 0), 0) as cached_input,
        greatest(coalesce(try_cast(json_extract_string(
            result_json, '$.usage.cache_write_input_tokens') as BIGINT), 0), 0)
            as cache_write_input,
        greatest(coalesce(try_cast(json_extract_string(
            result_json, '$.usage.cache_write_1h_input_tokens') as BIGINT), 0), 0)
            as cache_write_1h_input,
        greatest(coalesce(try_cast(json_extract_string(
            result_json, '$.usage.output_tokens') as BIGINT), 0), 0) as raw_output,
        greatest(coalesce(try_cast(json_extract_string(
            result_json, '$.usage.reasoning_output_tokens') as BIGINT), 0), 0)
            as reasoning_output,
        try_cast(json_extract_string(
            result_json, '$.calculated_cost.amount_usd') as DOUBLE) as cost_usd,
        json_extract_string(result_json, '$.billing.route') as billing_route,
        -- The tokens of the run's requests paid with credits, recorded since AOP's per-request
        -- rule; input includes cached input.
        greatest(coalesce(try_cast(json_extract_string(
            result_json, '$.billing.quota.usage_past_limit.input_tokens') as BIGINT), 0), 0)
            as past_input,
        greatest(coalesce(try_cast(json_extract_string(
            result_json, '$.billing.quota.usage_past_limit.cached_input_tokens') as BIGINT), 0), 0)
            as past_cached,
        greatest(coalesce(try_cast(json_extract_string(
            result_json, '$.billing.quota.usage_past_limit.cache_write_input_tokens') as BIGINT), 0), 0)
            as past_cache_write,
        greatest(coalesce(try_cast(json_extract_string(
            result_json, '$.billing.quota.usage_past_limit.output_tokens') as BIGINT), 0), 0)
            as past_output,
        -- One entry per model request of a Codex run: its time, its own tokens and the limit
        -- report that followed it, recorded since AOP 0.7.4.
        coalesce(json_extract(result_json, '$.billing.quota.request_facts[*]'), []) as facts,
        json_extract(result_json, '$.billing.quota.limits_before_first') as limits_before_first,
        -- The directory that owns the run's .aop, the project when the result names no
        -- project_dir.
        regexp_extract(json_extract_string(result_json, '$.state_root'),
                       '^(.*)/[.]aop/?$', 1) as owner_path,
        -- The directory the run worked in, recorded since AOP 0.6.1; a sealed run, which
        -- works in its own empty workspace, and older results have none.
        nullif(rtrim(json_extract_string(result_json, '$.project_dir'), '/'), '') as project_dir
    FROM raw
),
normalized AS (
    -- Input and output are totals; cached input, cache writes, and reasoning output are subsets.
    SELECT *, raw_input as normalized_input, raw_output as processed_output
    FROM stored
    WHERE CASE
        WHEN usage_schema != '{AOP_USAGE_SCHEMA}' OR usage_schema IS NULL
             THEN error('unsupported AOP token usage schema; run aop migrate-results')
        WHEN owner_path IS NULL OR owner_path = ''
             THEN error('AOP result without state_root; run aop migrate-results')
        WHEN accounting_status IN ('complete', 'partial') AND has_usage THEN true
        WHEN accounting_status IN ('complete', 'partial', 'unavailable') THEN false
        ELSE error('unsupported AOP accounting status')
    END
),
whole AS (
    SELECT
        *,
        greatest(normalized_input - cached_input - cache_write_input, 0) as uncached_input,
        least(cache_write_1h_input, cache_write_input) as cache_write_1h,
        greatest(past_input - past_cached - past_cache_write, 0) as past_uncached
    FROM normalized
),
tokens AS (
    -- Each run as the part its plan covered and the part paid with credits: all of it when
    -- AOP routed the whole run to credits, else the requests AOP counted past the limit.
    SELECT
        * REPLACE (
            {_aop_part("uncached_input", "past_uncached")} as uncached_input,
            {_aop_part("cached_input", "past_cached")} as cached_input,
            {_aop_part("cache_write_input", "past_cache_write")} as cache_write_input,
            {_aop_part("processed_output", "past_output")} as processed_output,
            {_aop_part("cache_write_1h", "past_cache_write")} as cache_write_1h),
        uncached_input + cached_input + cache_write_input + processed_output as run_total,
        NULL::BOOLEAN as limit_reached,
        NULL::BOOLEAN as limit_has_credits,
        false as reading_only,
        -- A run split in two counts as one invocation, on its plan part when it has one.
        CASE WHEN credits THEN billing_route = 'provider-credits'
                               OR normalized_input + processed_output <= past_input + past_output
             ELSE billing_route IS DISTINCT FROM 'provider-credits' END as counts_turn
    FROM whole, (VALUES (false), (true)) part(credits)
    WHERE len(facts) = 0
),
fact_rows AS (
    SELECT *, try_cast(json_extract_string(fact, '$.tokens.input_tokens') as BIGINT) as f_input,
           try_cast(json_extract_string(fact, '$.tokens.cached_input_tokens') as BIGINT) as f_cached,
           try_cast(json_extract_string(fact, '$.tokens.cache_write_input_tokens') as BIGINT)
               as f_write,
           try_cast(json_extract_string(fact, '$.tokens.output_tokens') as BIGINT) as f_output,
           try_cast(json_extract_string(fact, '$.at_ms') as BIGINT) as f_at,
           {_limit_reached("json_extract(fact, '$.limits_after')")} as own_reached,
           {_limit_credits("json_extract(fact, '$.limits_after')")} as own_credits
    FROM (SELECT *, unnest(facts) as fact FROM whole WHERE len(facts) > 0)
),
requests AS (
    -- A run with per-request facts as one row per request, at the request's own time, with
    -- the limit state that followed it; _mark_codex_credits applies the billing rule to
    -- these rows with every session's. A request with no report after it takes the run's
    -- latest earlier one. The run's recorded cost is split by price in price_tokens.
    SELECT
        * REPLACE (
            greatest(coalesce(f_input, 0) - coalesce(f_cached, 0) - coalesce(f_write, 0), 0)
                as uncached_input,
            coalesce(f_cached, 0) as cached_input,
            coalesce(f_write, 0) as cache_write_input,
            coalesce(f_output, 0) as processed_output,
            0 as cache_write_1h,
            {_epoch_ms_timestamp("f_at")} as timestamp),
        false as credits,
        false as reading_only,
        true as counts_turn,
        sum(coalesce(f_input, 0) + coalesce(f_output, 0)) OVER (PARTITION BY filename) as run_total,
        coalesce(own_reached, last_value(own_reached IGNORE NULLS) OVER earlier,
                 {_limit_reached("limits_before_first")}) as limit_reached,
        coalesce(own_credits, last_value(own_credits IGNORE NULLS) OVER earlier,
                 {_limit_credits("limits_before_first")}) as limit_has_credits
    FROM fact_rows
    WINDOW earlier AS (PARTITION BY filename ORDER BY f_at
                       ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING)
),
first_readings AS (
    -- The limit report Codex sent before a run's first request, as a reading without usage,
    -- so the first request is judged against it.
    SELECT
        * REPLACE (0 as uncached_input, 0 as cached_input, 0 as cache_write_input,
                   0 as processed_output, 0 as cache_write_1h,
                   {_epoch_ms_timestamp("try_cast(json_extract_string(limits_before_first, '$.at_ms') as BIGINT)")}
                       as timestamp),
        false as credits,
        true as reading_only,
        false as counts_turn,
        1 as run_total,
        {_limit_reached("limits_before_first")} as limit_reached,
        {_limit_credits("limits_before_first")} as limit_has_credits
    FROM whole
    WHERE len(facts) > 0 AND {_limit_reached("limits_before_first")} IS NOT NULL
),
pieces AS (
    SELECT * EXCLUDE (fact, f_input, f_cached, f_write, f_output, f_at, own_reached, own_credits)
    FROM requests
    UNION ALL BY NAME
    SELECT * FROM first_readings
    UNION ALL BY NAME
    SELECT * FROM tokens
)
SELECT
    CASE provider
        WHEN 'agy' THEN 'Agy'
        WHEN 'claude' THEN 'Claude Code'
        WHEN 'codex' THEN 'Codex'
        WHEN 'cursor' THEN 'Cursor'
        WHEN 'devin' THEN 'Devin'
        WHEN 'dsh' THEN 'DeepSeek Harness'
        WHEN 'grok' THEN 'Grok'
        WHEN 'hermes' THEN 'Hermes'
        WHEN 'opencode' THEN 'OpenCode'
        WHEN 'zcode' THEN 'Zcode'
        WHEN 'muse' THEN 'Muse'
        ELSE coalesce(nullif(provider, ''), 'AOP')
    END as tool,
    lower(regexp_extract(coalesce(project_dir, owner_path), '([^/]+)$', 1)) as project,
    coalesce(nullif(session_id, ''), run_id) as session,
    left(timestamp, 10) as date,
    coalesce(model, '') as model,
    uncached_input::INT as input_tokens,
    processed_output::INT as output_tokens,
    cache_write_input::INT as cache_write_tokens,
    cached_input::INT as cache_read_tokens,
    (uncached_input + cached_input + cache_write_input + processed_output)::BIGINT
        as total_tokens,
    'subagent' as execution_type,
    coalesce(project_dir, owner_path) || '/.aop/worktrees/' || coalesce(nullif(task, ''), run_id)
        as project_path,
    'exact' as token_count_type,
    CASE WHEN counts_turn THEN 1 ELSE 0 END as turn_count,
    NULL::BIGINT as retained_tokens,
    'aop' as source_kind,
    cost_usd * (uncached_input + cached_input + cache_write_input + processed_output)
        / nullif(run_total, 0) as cost_usd,
    filename as source_file,
    timestamp,
    '' as rate_mode,
    NULL::DOUBLE as quota_used_pct,
    NULL::BIGINT as quota_resets_at,
    NULL::INTEGER as quota_window_minutes,
    NULL::VARCHAR as quota_limit_id,
    cache_write_1h::INT as cache_write_1h_tokens,
    CASE WHEN credits THEN 'credits' END as billing,
    limit_reached as quota_limit_reached,
    limit_has_credits as quota_has_credits
FROM pieces
WHERE timestamp IS NOT NULL
  AND run_id IS NOT NULL
  AND (uncached_input + cached_input + cache_write_input + processed_output > 0 OR reading_only)
"""


ZCODE_USAGE_COLUMNS = """
    source_file VARCHAR,
    session_id VARCHAR,
    parent_session_id VARCHAR,
    directory VARCHAR,
    model_id VARCHAR,
    charged_at BIGINT,
    input_tokens BIGINT,
    output_tokens BIGINT,
    cache_write_tokens BIGINT,
    cache_read_tokens BIGINT,
    error_message VARCHAR
"""

ZCODE_USAGE_QUERY = """
    SELECT m.session_id, s.parent_id, s.directory, m.model_id,
           coalesce(m.completed_at, m.started_at),
           m.input_tokens, m.output_tokens, m.cache_creation_input_tokens,
           m.cache_read_input_tokens,
           CASE WHEN m.error_type = 'rate_limited' THEN m.error_message END
    FROM model_usage m LEFT JOIN session s ON s.id = m.session_id
    WHERE m.input_tokens + m.output_tokens > 0 OR m.error_type = 'rate_limited'
"""

OPENCODE_USAGE_TABLE = "opencode_messages"
OPENCODE_USAGE_COLUMNS = """
    source_file VARCHAR,
    message_id VARCHAR,
    session_id VARCHAR,
    parent_session_id VARCHAR,
    directory VARCHAR,
    model VARCHAR,
    created_at BIGINT,
    input_tokens BIGINT,
    output_tokens BIGINT,
    reasoning_tokens BIGINT,
    cache_read_tokens BIGINT,
    cache_write_tokens BIGINT,
    total_tokens BIGINT
"""

# Each assistant message records the usage of the model call that wrote it, with uncached
# input. Reasoning is counted apart from output for most providers but inside it for
# OpenAI's, so output is taken as the total less input and cache, which holds either way.
OPENCODE_USAGE_QUERY = """
    SELECT m.id, m.session_id, s.parent_id,
           -- The repository root, which is / outside a repository; else the session's directory.
           coalesce(nullif(json_extract(m.data, '$.path.root'), '/'), s.directory),
           json_extract(m.data, '$.providerID') || '/' || json_extract(m.data, '$.modelID'),
           coalesce(json_extract(m.data, '$.time.completed'), json_extract(m.data, '$.time.created'),
                    m.time_created),
           coalesce(json_extract(m.data, '$.tokens.input'), 0),
           coalesce(json_extract(m.data, '$.tokens.output'), 0),
           coalesce(json_extract(m.data, '$.tokens.reasoning'), 0),
           coalesce(json_extract(m.data, '$.tokens.cache.read'), 0),
           coalesce(json_extract(m.data, '$.tokens.cache.write'), 0),
           json_extract(m.data, '$.tokens.total')
    FROM message m LEFT JOIN session s ON s.id = m.session_id
    WHERE json_extract(m.data, '$.role') = 'assistant'
      AND json_extract(m.data, '$.tokens') IS NOT NULL
"""


def _load_opencode_usage(db: duckdb.DuckDBPyConnection, paths: list[str]) -> None:
    """Copy each OpenCode model call's usage from its SQLite database into DuckDB."""
    rows = []
    for path in paths:
        try:
            source = sqlite3.connect(f"{Path(path).as_uri()}?mode=ro", uri=True)
            try:
                rows.extend((path, *row) for row in source.execute(OPENCODE_USAGE_QUERY))
            finally:
                source.close()
        except sqlite3.Error as error:
            print(f"  warning: could not read OpenCode usage from {path}: {error}", file=sys.stderr)
    db.execute(f"CREATE OR REPLACE TEMP TABLE {OPENCODE_USAGE_TABLE} ({OPENCODE_USAGE_COLUMNS})")
    if rows:
        insert_rows(db, OPENCODE_USAGE_TABLE, rows)


def _opencode_sql(source_expr: str) -> str:
    """Normalize the model calls _load_opencode_usage copied. Models are named
    provider/model, as AOP names OpenCode's."""
    return f"""
SELECT
    '{OPENCODE_TOOL}' as tool,
    lower(regexp_extract(replace(directory, '\\', '/'), '([^/]+)/?$', 1)) as project,
    session_id as session,
    strftime(epoch_ms(created_at), '%Y-%m-%d') as date,
    model,
    input_tokens::INT as input_tokens,
    output::INT as output_tokens,
    cache_write_tokens::INT as cache_write_tokens,
    cache_read_tokens::INT as cache_read_tokens,
    (input_tokens + output + cache_read_tokens + cache_write_tokens)::BIGINT as total_tokens,
    CASE WHEN parent_session_id IS NOT NULL THEN 'subagent' ELSE 'interactive' END
        as execution_type,
    replace(directory, '\\', '/') as project_path,
    'exact' as token_count_type,
    1 as turn_count,
    NULL::BIGINT as retained_tokens,
    'native' as source_kind,
    NULL::DOUBLE as cost_usd,
    source_file,
    strftime(epoch_ms(created_at), '%Y-%m-%dT%H:%M:%S.%gZ') as timestamp,
    '' as rate_mode,
    NULL::DOUBLE as quota_used_pct,
    NULL::BIGINT as quota_resets_at,
    NULL::INTEGER as quota_window_minutes,
    NULL::VARCHAR as quota_limit_id,
    message_id
FROM (
    SELECT *, CASE
        WHEN total_tokens >= input_tokens + cache_read_tokens + cache_write_tokens
        THEN total_tokens - input_tokens - cache_read_tokens - cache_write_tokens
        ELSE output_tokens + reasoning_tokens END as output
    FROM {OPENCODE_USAGE_TABLE}
)
WHERE input_tokens + output + cache_read_tokens + cache_write_tokens > 0
"""


# Z.ai reports quota resets in China Standard Time: the reset in each observed limit
# message is exactly one window after the first request that opened that window.
ZAI_LIMIT_MESSAGE_UTC_OFFSET_HOURS = 8


def _load_zcode_usage(db: duckdb.DuckDBPyConnection, paths: list[str]) -> None:
    """Copy per-request usage from Zcode's SQLite databases into DuckDB."""
    rows = []
    for path in paths:
        try:
            source = sqlite3.connect(f"{Path(path).as_uri()}?mode=ro", uri=True)
            try:
                rows.extend((path, *row) for row in source.execute(ZCODE_USAGE_QUERY))
            finally:
                source.close()
        except sqlite3.Error as error:
            print(f"  warning: could not read Zcode usage from {path}: {error}", file=sys.stderr)
    db.execute(f"CREATE OR REPLACE TEMP TABLE {ZCODE_USAGE_TABLE} ({ZCODE_USAGE_COLUMNS})")
    if rows:
        insert_rows(db, ZCODE_USAGE_TABLE, rows)


def _muse_parent_logs(paths: list[str]) -> list[str]:
    """The session logs of the subagent logs in paths, which name the session's workspace."""
    parents = {path.split("/subagent/")[0] + "/session.jsonl" for path in paths if "/subagent/" in path}
    return sorted(parent for parent in parents if parent not in paths and os.path.exists(parent))


# Muse runs its skill reminder in the main process, so the reminder's calls have no log
# or model_completed event of their own; the proxied requests ask for this model.
MUSE_REMINDER_MODEL = "muse-spark-1.3"


def _muse_subagents(paths: list[str]) -> list[str]:
    """The ids of the subagents whose logs sit beside the session logs in paths."""
    return sorted({child.name for path in paths if "/subagent/" not in path
                   for child in (Path(path).parent / "subagent").glob("*")
                   if (child / "session.jsonl").exists()})


def _muse_sql(source_expr: str) -> str:
    """Muse Code usage: one row per model call. A call records a model_completed event in
    its session's or subagent's log; an automated approval review records its usage once,
    as automated_review_completed in the session's log. The session's log also attributes
    every call to its owner; reminder calls of owners without a log of their own, the
    in-process skill reminder, are counted from those records. Input counts include
    cached input."""
    return f"""
WITH lines AS (
    SELECT replace(filename, '\\', '/') as filename, json,
           regexp_extract(replace(filename, '\\', '/'),
                          '/sessions/[0-9]{{4}}/[0-9]{{2}}/[0-9]{{2}}/([^/]+)/', 1) as session
    FROM read_json_objects({source_expr}, format='newline_delimited', filename=true,
                           ignore_errors=true, maximum_object_size=67108864)
),
workspaces AS (
    SELECT session, max(json_extract_string(json, '$.payload.record.workspace_root')) as workspace
    FROM lines GROUP BY session
),
calls AS (
    SELECT filename, session,
        json_extract_string(json, '$.payload.event.kind') as kind,
        -- A model call names its model; a review records it as an object with model_id.
        coalesce(json_extract_string(json, '$.payload.event.model.model_id'),
                 json_extract_string(json, '$.payload.event.model')) as model,
        try_cast(json_extract_string(json, '$.recorded_at') as BIGINT) as recorded_us,
        coalesce(try_cast(json_extract_string(json, '$.payload.event.usage.input_tokens') as BIGINT), 0) as input,
        coalesce(try_cast(json_extract_string(json, '$.payload.event.usage.cached_tokens') as BIGINT),
                 try_cast(json_extract_string(json, '$.payload.event.usage.cached_input_tokens') as BIGINT),
                 0) as cached,
        coalesce(try_cast(json_extract_string(json, '$.payload.event.usage.cache_write_tokens') as BIGINT), 0)
            as cache_write,
        coalesce(try_cast(json_extract_string(json, '$.payload.event.usage.output_tokens') as BIGINT), 0) as output
    FROM lines
    WHERE json_extract_string(json, '$.payload_type') = 'runtime.session'
      AND (json_extract_string(json, '$.payload.event.kind') = 'model_completed'
           OR (json_extract_string(json, '$.payload.event.kind') = 'automated_review_completed'
               AND filename NOT LIKE '%/subagent/%'))
      AND json_extract(json, '$.payload.event.usage') IS NOT NULL
    UNION ALL
    SELECT filename, session, 'reminder' as kind, '{MUSE_REMINDER_MODEL}' as model,
        try_cast(json_extract_string(json, '$.recorded_at') as BIGINT) as recorded_us,
        coalesce(try_cast(json_extract_string(json, '$.payload.event.record.quantity.input_tokens') as BIGINT), 0),
        coalesce(try_cast(json_extract_string(json, '$.payload.event.record.quantity.cached_tokens') as BIGINT), 0),
        0,
        coalesce(try_cast(json_extract_string(json, '$.payload.event.record.quantity.output_tokens') as BIGINT), 0)
    FROM lines
    WHERE json_extract_string(json, '$.payload.event.kind') = 'goal_usage_attribution'
      AND json_extract_string(json, '$.payload.event.record.usage_family') = 'provider'
      AND json_extract_string(json, '$.payload.event.record.owner.owner_type') = 'reminder_child'
      AND coalesce(json_extract_string(json, '$.payload.event.record.quantity.reported'), 'true') = 'true'
      AND filename NOT LIKE '%/subagent/%'
      AND json_extract_string(json, '$.payload.event.record.owner.owner_id')
          NOT IN (SELECT path FROM muse_subagents)
),
timed AS (
    SELECT calls.*, strftime(make_timestamp(recorded_us), '%Y-%m-%dT%H:%M:%S.%gZ') as ts,
           workspace
    FROM calls LEFT JOIN workspaces USING (session)
)
SELECT
    'Muse' as tool,
    lower(coalesce(regexp_extract(workspace, '([^/]+)/?$', 1), 'muse')) as project,
    session,
    left(ts, 10) as date,
    coalesce(model, '') as model,
    greatest(input - cached - cache_write, 0)::INT as input_tokens,
    output::INT as output_tokens,
    cache_write::INT as cache_write_tokens,
    cached::INT as cache_read_tokens,
    (input + output)::BIGINT as total_tokens,
    CASE WHEN filename LIKE '%/subagent/%' OR kind IN ('automated_review_completed', 'reminder')
         THEN 'subagent' ELSE 'interactive' END as execution_type,
    workspace as project_path,
    'exact' as token_count_type,
    1 as turn_count,
    NULL::BIGINT as retained_tokens,
    'native' as source_kind,
    NULL::DOUBLE as cost_usd,
    filename as source_file,
    ts as timestamp,
    '' as rate_mode,
    NULL::DOUBLE as quota_used_pct,
    NULL::BIGINT as quota_resets_at,
    NULL::INTEGER as quota_window_minutes,
    NULL::VARCHAR as quota_limit_id
FROM timed
WHERE input + output > 0
  AND filename IN (SELECT path FROM muse_logs)
"""


def _zcode_sql(source_expr: str) -> str:
    """Normalize requests that _load_zcode_usage copied from the source databases.

    A rejected request whose message says a usage limit was reached becomes a zero-token
    row carrying an exact 100% quota observation for that window.
    """
    # Z.ai starts a quota window within a second of the first request's completion,
    # so requests are timed when they finish.
    # Zcode input and total counts include cache reads and writes, like OpenAI usage.
    return f"""
WITH usage AS (
    SELECT
        *,
        regexp_extract(error_message,
            'Usage limit reached for ([0-9]+) (hour|day|week)', ['count', 'unit']) as limit_window,
        try_strptime(regexp_extract(error_message,
            'reset at ([0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}} [0-9]{{2}}:[0-9]{{2}}:[0-9]{{2}})', 1),
            '%Y-%m-%d %H:%M:%S') as limit_reset_local
    FROM {ZCODE_USAGE_TABLE}
),
limits AS (
    SELECT
        *,
        try_cast(limit_window.count AS INTEGER)
          * CASE limit_window.unit WHEN 'hour' THEN 60 WHEN 'day' THEN 1440
                                   WHEN 'week' THEN 10080 END as limit_minutes,
        epoch(limit_reset_local)::BIGINT
          - {ZAI_LIMIT_MESSAGE_UTC_OFFSET_HOURS} * 3600 as limit_resets_at
    FROM usage
)
SELECT
    '{ZCODE_TOOL}' as tool,
    lower(regexp_extract(replace(directory, '\\', '/'), '([^/]+)/?$', 1)) as project,
    session_id as session,
    strftime(epoch_ms(charged_at), '%Y-%m-%d') as date,
    'zai/' || lower(model_id) as model,
    greatest(input_tokens - cache_read_tokens - cache_write_tokens, 0)::INT as input_tokens,
    output_tokens::INT as output_tokens,
    cache_write_tokens::INT as cache_write_tokens,
    cache_read_tokens::INT as cache_read_tokens,
    (greatest(input_tokens, cache_read_tokens + cache_write_tokens)
      + output_tokens)::BIGINT as total_tokens,
    CASE WHEN parent_session_id IS NOT NULL THEN 'subagent' ELSE 'interactive' END
        as execution_type,
    replace(directory, '\\', '/') as project_path,
    'exact' as token_count_type,
    CASE WHEN error_message IS NULL THEN 1 ELSE 0 END as turn_count,
    NULL::BIGINT as retained_tokens,
    'native' as source_kind,
    NULL::DOUBLE as cost_usd,
    source_file,
    strftime(epoch_ms(charged_at), '%Y-%m-%dT%H:%M:%S.%gZ') as timestamp,
    '' as rate_mode,
    CASE WHEN limit_resets_at IS NOT NULL THEN 100.0 END as quota_used_pct,
    CASE WHEN limit_minutes IS NOT NULL THEN limit_resets_at END as quota_resets_at,
    CASE WHEN limit_resets_at IS NOT NULL THEN limit_minutes END as quota_window_minutes,
    CASE WHEN limit_resets_at IS NOT NULL AND limit_minutes IS NOT NULL
         THEN limit_window.count || left(limit_window.unit, 1) END as quota_limit_id
FROM limits
WHERE error_message IS NULL
   OR (limit_resets_at IS NOT NULL AND limit_minutes IS NOT NULL)
"""


SOURCES = {
    "claude": ("Claude Code", _claude_sql),
    "codex": ("Codex", _codex_sql),
    "gemini": ("Gemini", _gemini_sql),
    "agy": ("Agy", _agy_sql),
    "aop": (AOP_RESULT_TOOL, _aop_sql),
    "zcode": (ZCODE_TOOL, _zcode_sql),
    "muse": (MUSE_TOOL, _muse_sql),
    "opencode": (OPENCODE_TOOL, _opencode_sql),
}

# API-equivalent cost of each row, priced by model-prices when the cache is built. Rows
# of models without a price count as zero; their pricing column says "unpriced".
COST_PER_ROW = "coalesce(api_cost_usd, 0)"

PRICE_BASES = {
    "historical": "rates in effect when each request ran",
    "current": "current rates applied to every request",
}

COST_EXPR = f"fmtcost(sum({COST_PER_ROW}))"

SUMMARY_COLS = f"""
    sum(turn_count)::INT as turns,
    fmt(sum(total_tokens)) as total,
    fmt(sum(total_tokens) - 0.9 * sum(cache_read_tokens)) as billable,
    fmt(sum(output_tokens)) as output,
    lpad(printf('%.0f%%', 100.0 * sum(cache_read_tokens) / greatest(sum(total_tokens) - sum(output_tokens), 1)), 4, ' ') as "cache",
    {COST_EXPR} as "api_cost",
    CASE WHEN count(*) FILTER (WHERE token_count_type != 'exact') > 0
         THEN 'processed estimate' ELSE 'exact' END as count_basis,
    CASE WHEN count(retained_tokens) > 0 THEN fmt(sum(retained_tokens)) ELSE '' END as retained_text,
    sum(total_tokens)::BIGINT as _sort
"""

def table_view(db: duckdb.DuckDBPyConnection, query: str) -> duckdb.DuckDBPyRelation:
    """A table query's rows, without columns that say nothing about them: count basis and
    retained text when no row is an estimate, and first and last seen when every row falls
    within two consecutive dates, as the last 24 hours do."""
    db.execute(f"CREATE OR REPLACE TEMP TABLE shown AS {query}")
    columns = db.sql("SELECT * FROM shown").columns
    hidden = []
    if "count_basis" in columns and not db.sql(
            "SELECT count(*) FROM shown WHERE count_basis != 'exact'").fetchall()[0][0]:
        hidden += ["count_basis", "retained_text"]
    if "first_seen" in columns and db.sql(
            "SELECT max(last_seen::DATE) - min(first_seen::DATE) <= 1 FROM shown").fetchall()[0][0]:
        hidden += ["first_seen", "last_seen"]
    exclude = f" EXCLUDE ({', '.join(hidden)})" if hidden else ""
    return db.sql(f"SELECT *{exclude} FROM shown")


QUERIES = {
    "project": f"""
        SELECT * EXCLUDE (_sort) FROM (
            SELECT '*' as project, '*' as tool, {SUMMARY_COLS},
                   min(date) as first_seen, max(date) as last_seen
            FROM tokens
            UNION ALL
            SELECT '*' as project, tool, {SUMMARY_COLS},
                   min(date) as first_seen, max(date) as last_seen
            FROM tokens GROUP BY tool
            UNION ALL
            SELECT project, tool, {SUMMARY_COLS},
                   min(date) as first_seen, max(date) as last_seen
            FROM tokens GROUP BY project, tool
        ) ORDER BY (project = '*' AND tool = '*') DESC, (project = '*') DESC, _sort DESC
        LIMIT {{limit}}
    """,
    "date": f"""
        SELECT * EXCLUDE (_sort) FROM (
            SELECT '*' as date, '*' as tool, {SUMMARY_COLS}
            FROM tokens
            UNION ALL
            SELECT '*' as date, tool, {SUMMARY_COLS}
            FROM tokens GROUP BY tool
            UNION ALL
            SELECT date, tool, {SUMMARY_COLS}
            FROM tokens GROUP BY date, tool
        ) ORDER BY (date = '*' AND tool = '*') DESC, (date = '*') DESC, date DESC, _sort DESC
        LIMIT {{limit}}
    """,
    "model": f"""
        SELECT * EXCLUDE (_sort) FROM (
            SELECT '*' as model, '*' as tool, {SUMMARY_COLS}
            FROM tokens
            UNION ALL
            SELECT '*' as model, tool, {SUMMARY_COLS}
            FROM tokens GROUP BY tool
            UNION ALL
            SELECT model, tool, {SUMMARY_COLS}
            FROM tokens WHERE model != '' GROUP BY model, tool
        ) ORDER BY (model = '*' AND tool = '*') DESC, (model = '*') DESC, _sort DESC
    """,
    "session": f"""
        SELECT * EXCLUDE (_sort) FROM (
            SELECT '*' as tool, '*' as project, '*' as session, {SUMMARY_COLS},
                   min(date) as date
            FROM tokens
            UNION ALL
            SELECT tool, '*' as project, '*' as session, {SUMMARY_COLS},
                   min(date) as date
            FROM tokens GROUP BY tool
            UNION ALL
            SELECT tool, project, session, {SUMMARY_COLS},
                   min(date) as date
            FROM tokens GROUP BY tool, project, session
        ) ORDER BY (tool = '*' AND project = '*') DESC, (project = '*') DESC, _sort DESC
        LIMIT {{limit}}
    """,
    "execution": f"""
        SELECT * EXCLUDE (_sort) FROM (
            SELECT '*' as execution_type, '*' as tool, {SUMMARY_COLS}
            FROM tokens
            UNION ALL
            SELECT '*' as execution_type, tool, {SUMMARY_COLS}
            FROM tokens GROUP BY tool
            UNION ALL
            SELECT execution_type, tool, {SUMMARY_COLS}
            FROM tokens GROUP BY execution_type, tool
        ) ORDER BY (execution_type = '*' AND tool = '*') DESC,
                   (execution_type = '*') DESC, _sort DESC
        LIMIT {{limit}}
    """,
}


@dataclass
class TimingSample:
    label: str
    seconds: float
    detail: str = ""


class DebugTimer:
    def __init__(self, enabled: bool = False):
        self.enabled = enabled
        self.started = time.perf_counter()
        self.samples: list[TimingSample] = []
        self.notes: list[str] = []

    @contextmanager
    def span(self, label: str, detail: str | None = None):
        started = time.perf_counter()
        try:
            yield
        finally:
            self.record(label, time.perf_counter() - started, detail)

    def record(self, label: str, seconds: float, detail: str | None = None) -> None:
        if not self.enabled:
            return
        self.samples.append(TimingSample(label, seconds, detail or ""))

    def note(self, message: str) -> None:
        if self.enabled:
            self.notes.append(message)

    def report(self) -> None:
        if not self.enabled:
            return
        total = time.perf_counter() - self.started
        print("\n[debug] timing summary", file=sys.stderr)
        for note in self.notes:
            print(f"[debug] note: {note}", file=sys.stderr)
        for sample in self.samples:
            detail = f" ({sample.detail})" if sample.detail else ""
            print(f"[debug] {sample.label:<26} {sample.seconds:7.3f}s{detail}", file=sys.stderr)
        print(f"[debug] {'total':<26} {total:7.3f}s", file=sys.stderr)


def _fmt_debug_ts(ts: float) -> str:
    if ts <= 0:
        return "n/a"
    return datetime.fromtimestamp(ts).isoformat(sep=" ", timespec="seconds")


def _print_profile(profile: cProfile.Profile, limit: int = 30) -> None:
    stream = io.StringIO()
    stats = pstats.Stats(profile, stream=stream).strip_dirs().sort_stats("cumulative")
    stats.print_stats(limit)
    print("\n[profile] top functions by cumulative time", file=sys.stderr)
    print(stream.getvalue().rstrip(), file=sys.stderr)


def fmt(n: int) -> str:
    if n >= 1_000_000_000:
        return f"{n / 1_000_000_000:.1f}B"
    if n >= 1_000_000:
        return f"{n / 1_000_000:.1f}M"
    if n >= 1_000:
        return f"{n / 1_000:.1f}k"
    return str(n)


@dataclass(frozen=True)
class SourceSnapshot:
    tool: str
    mtime_ns: int
    size: int

    def to_json(self) -> dict[str, int | str]:
        return {
            "tool": self.tool,
            "mtime_ns": self.mtime_ns,
            "size": self.size,
        }


# Logs that only ever grow, so a changed one is read from where the last read stopped.
APPEND_ONLY_TOOLS = ("Claude Code", "Codex")
# Bytes before a read position whose hash shows the log was not rewritten since.
CHECKPOINT_BYTES = 4096
# Codex replays a fork's history within this many seconds of the session start.
CODEX_REPLAY_SECONDS = 5
CODEX_LINE_TYPES = re.compile(rb'"type":\s*"([a-z_]+)"')
CODEX_TIMESTAMP = re.compile(rb'"timestamp":\s*"([^"]+)"')
CODEX_INFO = re.compile(rb'"info":\s*\{')
CODEX_SERVICE_TIER = re.compile(rb'"service_tier":\s*"')


@dataclass(frozen=True)
class ReadPosition:
    """Where the last read of an append-only log stopped.

    `offset` ends the last complete line read, `checkpoint` hashes the bytes before it,
    and `context` holds the byte ranges of the earlier Codex lines its parser needs to
    read the lines after `offset` the way it reads the whole log: the session headers,
    the latest model and service tier events, and the latest running token total.
    """
    offset: int
    checkpoint: str
    context: tuple[tuple[int, int], ...] = ()

    def to_json(self) -> dict:
        return {"offset": self.offset, "checkpoint": self.checkpoint,
                "context": [list(span) for span in self.context]}


def _checkpoint(source, offset: int) -> str:
    start = max(0, offset - CHECKPOINT_BYTES)
    source.seek(start)
    return hashlib.sha256(source.read(offset - start)).hexdigest()


def _complete_end(source, start: int, size: int) -> int:
    """The end of the last complete line between start and size."""
    end = size
    while end > start:
        chunk_start = max(start, end - 65536)
        source.seek(chunk_start)
        newline = source.read(end - chunk_start).rfind(b"\n")
        if newline >= 0:
            return chunk_start + newline + 1
        end = chunk_start
    return start


def _codex_line_kind(line: bytes) -> str | None:
    """Which kind of context line this Codex line is, if any."""
    types = CODEX_LINE_TYPES.findall(line[:400])
    if not types:
        return None
    if types[0] in (b"session_meta", b"turn_context"):
        return types[0].decode()
    if types[0] != b"event_msg" or len(types) < 2:
        return None
    if types[1] == b"token_count" and CODEX_INFO.search(line):
        return "token_count"
    if types[1] == b"thread_settings_applied":
        return "tier" if CODEX_SERVICE_TIER.search(line) else "settings"
    return None


def _codex_timestamp(line: bytes) -> datetime | None:
    match = CODEX_TIMESTAMP.search(line[:200])
    try:
        return datetime.fromisoformat(match.group(1).decode()) if match else None
    except ValueError:
        return None


def _codex_context_line(line: bytes) -> bytes:
    """A context token count keeps only its running total, so it adds no row itself."""
    record = json.loads(line)
    record["payload"]["info"].pop("last_token_usage", None)
    record["payload"].pop("rate_limits", None)
    return json.dumps(record, separators=(",", ":")).encode() + b"\n"


def _read_line(source, span: tuple[int, int]) -> bytes:
    source.seek(span[0])
    return source.read(span[1] - span[0])


def _stage_log(path: str, tool: str, position: ReadPosition | None,
               mirror: Path) -> tuple[ReadPosition, bool]:
    """Copy a log's unread complete lines to `mirror`, with any context its parser needs.

    Returns the new read position and whether the log was copied from its start, whose
    cached rows the copy then replaces.
    """
    mirror.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "rb") as source, open(mirror, "wb") as out:
        size = os.fstat(source.fileno()).st_size
        start = 0
        if (position and position.offset <= size
                and _checkpoint(source, position.offset) == position.checkpoint):
            start = position.offset
        end = _complete_end(source, start, size)
        context: dict = {}
        if tool == "Codex" and start:
            for span in position.context:
                line = _read_line(source, span)
                kind = _codex_line_kind(line)
                context[(kind, span[0]) if kind == "session_meta" else kind] = (span, line)
            if not _codex_can_resume(context, _read_line(source, (start, end))[:400]):
                start, context = 0, {}
        if tool == "Codex":
            for span, line in sorted(context.values()):
                out.write(_codex_context_line(line) if _codex_line_kind(line) == "token_count"
                          else line)
            source.seek(start)
            offset = start
            while offset < end:
                line = source.readline()
                if not line or offset + len(line) > end:
                    break
                out.write(line)
                kind = _codex_line_kind(line)
                if kind:
                    span = (offset, offset + len(line))
                    context[(kind, offset) if kind == "session_meta" else kind] = (span, line)
                offset += len(line)
        else:
            source.seek(start)
            remaining = end - start
            while remaining:
                chunk = source.read(min(remaining, 1 << 20))
                if not chunk:
                    break
                out.write(chunk)
                remaining -= len(chunk)
        spans = tuple(sorted(span for span, _ in context.values()))
        return ReadPosition(end, _checkpoint(source, end), spans), start == 0


def _codex_can_resume(context: dict, first_new_line: bytes) -> bool:
    """Whether the lines after a read position parse as they would within the whole log.

    The parser gives lines before a session's first model event the first model that
    follows, and drops a fork's replayed history from the session's first seconds; both
    need the whole log when the earlier lines hold no model or end inside that window.
    """
    if "turn_context" not in context and "settings" not in context and "tier" not in context:
        return False
    starts = [_codex_timestamp(line) for key, (_, line) in context.items()
              if isinstance(key, tuple)]
    starts = [start for start in starts if start]
    if not starts:
        return True
    window_end = max(starts) + timedelta(seconds=CODEX_REPLAY_SECONDS)
    for line in (context.get("token_count", (None, b""))[1], first_new_line):
        stamp = _codex_timestamp(line) if line else None
        if stamp and stamp <= window_end:
            return False
    return True


def _positions_after_full_read(files: dict[str, "SourceSnapshot"]) -> dict[str, ReadPosition]:
    """Read positions for the Claude logs a rebuild read whole and unchanged.

    Codex logs get theirs on their next update, which records their context lines.
    """
    positions = {}
    for path, snapshot in files.items():
        if snapshot.tool != "Claude Code":
            continue
        try:
            with open(path, "rb") as source:
                status = os.fstat(source.fileno())
                if (status.st_mtime_ns, status.st_size) != (snapshot.mtime_ns, snapshot.size):
                    continue
                end = _complete_end(source, 0, status.st_size)
                positions[path] = ReadPosition(end, _checkpoint(source, end))
        except OSError:
            continue
    return positions


def _iter_source_trees() -> list[tuple[str, Path, str]]:
    trees = list(source_trees())
    for wsl_home in _WSL_HOMES:
        trees.extend([
            ("Claude Code", Path(wsl_home) / ".claude" / "projects", "*.jsonl"),
            ("Codex", Path(wsl_home) / ".codex" / "sessions", "*.jsonl"),
            ("Codex", Path(wsl_home) / ".codex" / "sessions", "*.jsonl.zst"),
            ("Codex", Path(wsl_home) / ".codex" / "archived_sessions", "*.jsonl"),
            ("Codex", Path(wsl_home) / ".codex" / "archived_sessions", "*.jsonl.zst"),
            ("Gemini", Path(wsl_home) / ".gemini" / "tmp", "chats/*.json"),
            ("Gemini", Path(wsl_home) / ".gemini" / "tmp", "chats/*.jsonl"),
            ("Agy", Path(wsl_home) / ".gemini" / "antigravity-cli" / "brain",
             "*/.system_generated/logs/transcript_full.jsonl"),
            (AGY_METADATA_TOOL,
             Path(wsl_home) / ".gemini" / "antigravity-cli" / "cache",
             "conversation_metadata.json"),
            (ZCODE_TOOL, Path(wsl_home) / ".zcode" / "cli" / "db", "db.sqlite"),
        ])
    return trees


def _aop_results(archive: Path) -> dict[str, os.stat_result]:
    """The current result of every run in AOP's archive, with its file status. The
    archive's top level holds one record per run; replaced originals sit in a
    subdirectory and are not read."""
    results: dict[str, os.stat_result] = {}
    root_posix = archive.as_posix().rstrip("/")
    try:
        entries = os.scandir(archive)
    except OSError:
        return results
    with entries:
        for entry in entries:
            name = entry.name
            if not name.endswith(".json"):
                continue
            try:
                status = entry.stat()
            except OSError:
                continue
            if stat.S_ISREG(status.st_mode):
                results[f"{root_posix}/{name}"] = status
    return results


def _stat_with_wal(path: str, base_stat: os.stat_result) -> tuple[int, int]:
    mtime_ns = base_stat.st_mtime_ns
    size = base_stat.st_size
    try:
        wal_st = os.stat(path + "-wal")
        if wal_st.st_mtime_ns > mtime_ns:
            mtime_ns = wal_st.st_mtime_ns
        size += wal_st.st_size
    except OSError:
        pass
    return mtime_ns, size


def _scan_agy_brain(root: Path, files: dict[str, SourceSnapshot]) -> None:
    """Scan an Antigravity brain/ tree directly without recursing into step directories."""
    root_posix = root.as_posix().rstrip("/")
    conv_dir = (root.parent / "conversations").as_posix().rstrip("/")
    try:
        entries = os.scandir(root)
    except OSError:
        return
    with entries:
        for entry in entries:
            if not entry.is_dir(follow_symlinks=True):
                continue
            session = entry.name
            if session == ".aop":
                continue
            transcript_fs = os.path.join(entry.path, ".system_generated", "logs", "transcript_full.jsonl")
            try:
                st = os.stat(transcript_fs)
            except OSError:
                continue
            mtime_ns = st.st_mtime_ns
            size = st.st_size
            db_path = f"{conv_dir}/{session}.db"
            for extra in (db_path, db_path + "-wal"):
                try:
                    est = os.stat(extra)
                except OSError:
                    continue
                if est.st_mtime_ns > mtime_ns:
                    mtime_ns = est.st_mtime_ns
                size += est.st_size
            posix = f"{root_posix}/{session}/.system_generated/logs/transcript_full.jsonl"
            files[posix] = SourceSnapshot(tool="Agy", mtime_ns=mtime_ns, size=size)


def _scan_gemini_tree(root: Path, suffixes: tuple[str, ...], files: dict[str, SourceSnapshot]) -> None:
    """Scan a Gemini CLI tmp/ tree for chats/*.json and chats/*.jsonl in one pass."""
    root_posix = root.as_posix().rstrip("/")

    def scan_chats_dir(chats_fs: str, chats_posix: str) -> None:
        try:
            with os.scandir(chats_fs) as entries:
                for entry in entries:
                    name = entry.name
                    if not name.endswith(suffixes):
                        continue
                    try:
                        st = entry.stat()
                    except OSError:
                        continue
                    if stat.S_ISREG(st.st_mode):
                        files[f"{chats_posix}/{name}"] = SourceSnapshot(
                            tool="Gemini", mtime_ns=st.st_mtime_ns, size=st.st_size
                        )
        except OSError:
            pass

    try:
        with os.scandir(root) as entries:
            for entry in entries:
                name = entry.name
                if name == ".aop" or not entry.is_dir(follow_symlinks=True):
                    continue
                if name == "chats":
                    scan_chats_dir(entry.path, f"{root_posix}/chats")
                else:
                    chats_fs = os.path.join(entry.path, "chats")
                    if os.path.isdir(chats_fs):
                        scan_chats_dir(chats_fs, f"{root_posix}/{name}/chats")
    except OSError:
        pass


def _scan_claude_tree(root: Path, files: dict[str, SourceSnapshot]) -> None:
    """Scan a Claude Code projects/ tree using os.scandir, skipping .aop and tool-results."""
    root_posix = root.as_posix().rstrip("/")

    def walk(dir_fs: str, dir_posix: str, in_subagents: bool) -> None:
        try:
            with os.scandir(dir_fs) as entries:
                for entry in entries:
                    name = entry.name
                    if entry.is_dir(follow_symlinks=False):
                        if name == ".aop" or name == "tool-results":
                            continue
                        walk(entry.path, f"{dir_posix}/{name}", in_subagents or name == "subagents")
                    elif name.endswith(".jsonl"):
                        if in_subagents and not name.startswith("agent-"):
                            continue
                        try:
                            st = entry.stat()
                        except OSError:
                            continue
                        if stat.S_ISREG(st.st_mode):
                            files[f"{dir_posix}/{name}"] = SourceSnapshot(
                                tool="Claude Code", mtime_ns=st.st_mtime_ns, size=st.st_size
                            )
        except OSError:
            pass

    walk(os.fspath(root), root_posix, False)


def _scan_codex_tree(root: Path, suffixes: tuple[str, ...], files: dict[str, SourceSnapshot]) -> None:
    """Scan a Codex sessions/ or archived_sessions/ tree in a single os.scandir pass."""
    root_posix = root.as_posix().rstrip("/")

    def walk(dir_fs: str, dir_posix: str) -> None:
        try:
            with os.scandir(dir_fs) as entries:
                for entry in entries:
                    name = entry.name
                    if entry.is_dir(follow_symlinks=False):
                        if name == ".aop":
                            continue
                        walk(entry.path, f"{dir_posix}/{name}")
                    elif name.endswith(suffixes):
                        try:
                            st = entry.stat()
                        except OSError:
                            continue
                        if stat.S_ISREG(st.st_mode):
                            files[f"{dir_posix}/{name}"] = SourceSnapshot(
                                tool="Codex", mtime_ns=st.st_mtime_ns, size=st.st_size
                            )
        except OSError:
            pass

    walk(os.fspath(root), root_posix)


def _scan_generic_tree(tool: str, root: Path, pattern: str, files: dict[str, SourceSnapshot]) -> None:
    """Scan any other source tree with os.scandir (or Path.rglob for multi-segment patterns)."""
    root_posix = root.as_posix().rstrip("/")
    if "/" in pattern:
        for path in root.rglob(pattern):
            rel_parts = path.relative_to(root).parts
            if ".aop" in rel_parts:
                continue
            try:
                st = path.stat()
            except OSError:
                continue
            mtime_ns, size = (
                _stat_with_wal(os.fspath(path), st)
                if tool in (ZCODE_TOOL, OPENCODE_TOOL)
                else (st.st_mtime_ns, st.st_size)
            )
            files[path.as_posix()] = SourceSnapshot(tool=tool, mtime_ns=mtime_ns, size=size)
        return

    is_exact = not any(ch in pattern for ch in "*?[")
    suffix = pattern[1:] if pattern.startswith("*") and not any(ch in pattern[1:] for ch in "*?[") else None
    has_wal = tool in (ZCODE_TOOL, OPENCODE_TOOL)

    def walk(dir_fs: str, dir_posix: str) -> None:
        try:
            with os.scandir(dir_fs) as entries:
                for entry in entries:
                    name = entry.name
                    if entry.is_dir(follow_symlinks=False):
                        if name == ".aop":
                            continue
                        walk(entry.path, f"{dir_posix}/{name}")
                        continue
                    if is_exact:
                        if name != pattern:
                            continue
                    elif suffix is not None:
                        if not name.endswith(suffix):
                            continue
                    elif not fnmatch.fnmatchcase(name, pattern):
                        continue
                    try:
                        st = entry.stat()
                    except OSError:
                        continue
                    if not stat.S_ISREG(st.st_mode):
                        continue
                    mtime_ns, size = _stat_with_wal(entry.path, st) if has_wal else (st.st_mtime_ns, st.st_size)
                    files[f"{dir_posix}/{name}"] = SourceSnapshot(tool=tool, mtime_ns=mtime_ns, size=size)
        except OSError:
            pass

    walk(os.fspath(root), root_posix)


def _scan_non_aop_trees(
    trees: list[tuple[str, Path, str]],
) -> tuple[dict[str, SourceSnapshot], int]:
    """Scan every non-AOP source tree, merging duplicate root walks (Codex, Gemini)."""
    files: dict[str, SourceSnapshot] = {}
    dir_count = 0
    codex_roots: dict[Path, list[str]] = {}
    gemini_roots: dict[Path, list[str]] = {}
    other_trees: list[tuple[str, Path, str]] = []

    for tool, root, pattern in trees:
        if tool == AOP_RESULT_TOOL:
            continue
        if tool == "Codex" and pattern in ("*.jsonl", "*.jsonl.zst"):
            codex_roots.setdefault(root, []).append(pattern[1:])
        elif tool == "Gemini" and pattern in ("chats/*.json", "chats/*.jsonl"):
            gemini_roots.setdefault(root, []).append(pattern.split("*", 1)[1])
        else:
            other_trees.append((tool, root, pattern))

    for root, suffixes in codex_roots.items():
        if not root.exists():
            continue
        dir_count += len(suffixes)
        _scan_codex_tree(root, tuple(dict.fromkeys(suffixes)), files)

    for root, suffixes in gemini_roots.items():
        if not root.exists():
            continue
        dir_count += len(suffixes)
        _scan_gemini_tree(root, tuple(dict.fromkeys(suffixes)), files)

    for tool, root, pattern in other_trees:
        try:
            if not root.exists():
                continue
            dir_count += 1
            if tool == "Agy" and pattern == "*/.system_generated/logs/transcript_full.jsonl":
                _scan_agy_brain(root, files)
            elif tool == "Claude Code" and pattern == "*.jsonl":
                _scan_claude_tree(root, files)
            else:
                _scan_generic_tree(tool, root, pattern, files)
        except OSError:
            continue

    # Codex writes a plain log again when a compressed session resumes; the plain one is
    # read and the compressed one left, so the session counts once.
    for path in [path for path in files if path.endswith(".jsonl.zst") and path[:-4] in files]:
        del files[path]
    return files, dir_count


def scan_source_files() -> tuple[dict[str, SourceSnapshot], int, float]:
    started = time.perf_counter()
    trees = _iter_source_trees()
    files, dir_count = _scan_non_aop_trees(trees)
    for tool, root, _ in trees:
        if tool != AOP_RESULT_TOOL:
            continue
        try:
            results = _aop_results(root)
            dir_count += 1
            for path, status in results.items():
                files[path] = SourceSnapshot(
                    tool=tool, mtime_ns=status.st_mtime_ns, size=status.st_size
                )
        except OSError:
            continue
    return files, dir_count, time.perf_counter() - started


_DEFAULT_SCAN_SOURCE_FILES = scan_source_files


def sources_mtime() -> tuple[float, int, int, float]:
    """Newest mtime across all source files plus basic scan stats."""
    files, dir_count, elapsed = scan_source_files()
    newest = max((meta.mtime_ns / 1e9 for meta in files.values()), default=0.0)
    return newest, len(files), dir_count, elapsed


def _load_legacy_cache_meta() -> tuple[int, dict[str, SourceSnapshot], str, dict[str, ReadPosition],
                                       set[str] | None, dict[str, str | None] | None] | None:
    """Read legacy tokens-meta.json when migrating from a parquet-only cache."""
    if not CACHE_META_FILE.exists():
        return None
    try:
        data = json.loads(CACHE_META_FILE.read_text())
    except (OSError, json.JSONDecodeError):
        return None
    # A manifest describes the parquet written just before it. When a run stopped between
    # the two writes, the parquet holds rows read past the manifest's positions, and reading
    # on from those positions would count them twice, so the cache is rebuilt instead.
    if "parquet" in data and data["parquet"] != _cache_file_stamp():
        return None

    try:
        version = int(data.get("version", 0))
        raw_files = data.get("files", {})
        files = {
            path: SourceSnapshot(
                tool=str(meta["tool"]),
                mtime_ns=int(meta["mtime_ns"]),
                size=int(meta["size"]),
            )
            for path, meta in raw_files.items()
        }
        positions = {
            path: ReadPosition(int(position["offset"]), str(position["checkpoint"]),
                               tuple(tuple(map(int, span)) for span in position["context"]))
            for path, position in data.get("positions", {}).items()
        }
        missing = set(map(str, data["missing"])) if "missing" in data else None
        workspaces = ({str(session): None if workspace is None else str(workspace)
                       for session, workspace in data["agy_workspaces"].items()}
                      if "agy_workspaces" in data else None)
    except (KeyError, TypeError, ValueError, AttributeError):
        return None
    return (version, files, str(data.get("pricing_basis", "")), positions, missing,
            workspaces)


def _load_cache_meta() -> tuple[int, dict[str, SourceSnapshot], str, dict[str, ReadPosition],
                                set[str] | None, dict[str, str | None] | None] | None:
    """The cache's version, known files, pricing basis, read positions, the known files the
    scan before it did not find, and the Antigravity session workspaces its rows used, or
    None when the cache did not record them."""
    db_path = token_cache.cache_db_path(CACHE_DIR)
    if db_path.exists():
        try:
            conn = token_cache.open_cache_db(CACHE_DIR, read_only=True)
            try:
                meta = token_cache.get_meta(conn)
                if "schema_version" not in meta:
                    return None
                version = int(meta["schema_version"])
                files: dict[str, SourceSnapshot] = {}
                missing: set[str] = set()
                for path, tool, mtime_ns, size, is_missing in conn.execute(
                    "SELECT path, tool, mtime_ns, size, missing FROM source_files"
                ):
                    p = str(path)
                    files[p] = SourceSnapshot(str(tool), int(mtime_ns), int(size))
                    if is_missing:
                        missing.add(p)
                for directory, name, mtime_ns, size, is_missing in conn.execute(
                    "SELECT dir, name, mtime_ns, size, missing FROM aop_files"
                ):
                    p = f"{str(directory).rstrip('/')}/{name}"
                    files[p] = SourceSnapshot(AOP_RESULT_TOOL, int(mtime_ns), int(size))
                    if is_missing:
                        missing.add(p)
                positions = {
                    str(path): ReadPosition(
                        int(offset),
                        str(checkpoint),
                        tuple(tuple(map(int, span)) for span in json.loads(context_json)),
                    )
                    for path, offset, checkpoint, context_json in conn.execute(
                        "SELECT path, offset, checkpoint, context_json FROM read_positions"
                    )
                }
                workspaces = {
                    str(session): None if workspace is None else str(workspace)
                    for session, workspace in conn.execute(
                        "SELECT session, workspace_path FROM agy_workspaces"
                    )
                }
                return (version, files, str(meta.get("pricing_basis", "")), positions, missing,
                        workspaces)
            finally:
                conn.close()
        except (sqlite3.Error, ValueError, KeyError):
            return None
    return _load_legacy_cache_meta()


def _cache_file_stamp() -> dict[str, int] | None:
    try:
        status = CACHE_FILE.stat()
    except OSError:
        return None
    return {"size": status.st_size, "mtime_ns": status.st_mtime_ns}


def _write_cache_meta(files: dict[str, SourceSnapshot], positions: dict[str, ReadPosition],
                      missing: Iterable[str] = (),
                      agy_workspaces: dict[str, str | None] | None = None) -> None:
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    payload = {
        "version": CACHE_SCHEMA_VERSION,
        "pricing_basis": cache_pricing_key(),
        "parquet": _cache_file_stamp(),
        "files": {path: meta.to_json() for path, meta in sorted(files.items())},
        "positions": {path: position.to_json() for path, position in sorted(positions.items())},
        "missing": sorted(missing),
        "agy_workspaces": dict(sorted((agy_workspaces or {}).items())),
    }
    # Written whole and renamed into place, so a stopped run leaves the old manifest.
    staged = CACHE_META_FILE.with_name(CACHE_META_FILE.name + ".tmp")
    staged.write_text(json.dumps(payload, separators=(",", ":")))
    os.replace(staged, CACHE_META_FILE)


def _empty_tokens_table(db: duckdb.DuckDBPyConnection) -> None:
    db.execute(f"CREATE TABLE tokens ({TOKEN_SCHEMA})")


def _table_has_source_file(db: duckdb.DuckDBPyConnection) -> bool:
    cols = {row[0] for row in db.sql("DESCRIBE tokens").fetchall()}
    return "source_file" in cols


def _group_files_by_tool(files: dict[str, SourceSnapshot]) -> dict[str, list[str]]:
    grouped = {tool_name: [] for tool_name, _ in SOURCES.values()}
    for path, meta in files.items():
        grouped.setdefault(meta.tool, []).append(path)
    for paths in grouped.values():
        paths.sort()
    return grouped


AOP_BATCH = 5000
# The logs parsed one session at a time, so they can go in batches, and the most bytes of
# each tool per batch. Codex logs parse at about 1.25 times their size; a few hundred MB of
# Gemini CLI chats or Antigravity transcripts took more than 4 GB to parse at once.
LOG_BATCH_BYTES = {"Claude Code": 2 << 30, "Codex": 2 << 30, "Gemini": 128 << 20, "Agy": 128 << 20}


def _source_batches(files: dict[str, SourceSnapshot]) -> list[dict[str, list[str]]]:
    """Files grouped by tool, with the large sources split into batches to bound memory.
    Parsing AOP results in one query takes about 110 KB per result, so they go AOP_BATCH
    at a time; the logs of LOG_BATCH_BYTES go in batches of up to that many bytes.
    """
    grouped = _group_files_by_tool(files)
    aop = grouped.pop(AOP_RESULT_TOOL, [])
    logs_by_tool = {tool: grouped.pop(tool, []) for tool in LOG_BATCH_BYTES}
    batches = [grouped, *({AOP_RESULT_TOOL: aop[start:start + AOP_BATCH]}
                          for start in range(0, len(aop), AOP_BATCH))]
    for tool, paths in logs_by_tool.items():
        logs: list[str] = []
        size = 0
        for path in paths:
            if logs and size + files[path].size > LOG_BATCH_BYTES[tool]:
                batches.append({tool: logs})
                logs, size = [], 0
            logs.append(path)
            size += files[path].size
        if logs:
            batches.append({tool: logs})
    return batches


def _skipping_deleted(read, grouped: dict[str, list[str]]):
    """Run read(grouped), and when DuckDB cannot open a file, run it again without the
    files deleted since the scan. Benchmark harnesses remove whole AOP run directories
    seconds after a turn ends, so a listed file can be gone by the time it is read."""
    while True:
        try:
            return read(grouped)
        except duckdb.IOException:
            present = {tool: [path for path in paths if os.path.exists(path)]
                       for tool, paths in grouped.items()}
            if present == grouped:
                raise
            grouped = present


def _insert_source_files(db: duckdb.DuckDBPyConnection,
                         files: dict[str, SourceSnapshot],
                         target_table: str = "tokens",
                         agy_workspaces: dict[str, str | None] | None = None,
                         has_agy_metadata: bool | None = None) -> None:
    def insert(grouped: dict[str, list[str]]) -> None:
        # One statement per source, so only one source's parse is in memory at a time.
        for part in _build_source_sql(db, grouped, agy_workspaces=agy_workspaces,
                                      has_agy_metadata=has_agy_metadata):
            db.execute(f"INSERT INTO {target_table} BY NAME SELECT * FROM ({part})")

    # Each thread scanning logs holds read buffers that cannot spill to disk, so a full
    # build on many cores ran out of memory; parsing gains little from more threads.
    threads = db.execute("SELECT current_setting('threads')").fetchall()[0][0]
    db.execute(f"SET threads = {min(threads, SOURCE_READ_THREADS)}")
    try:
        for grouped in _source_batches(files):
            _skipping_deleted(insert, grouped)
    finally:
        db.execute(f"SET threads = {threads}")


def _build_source_sql(db: duckdb.DuckDBPyConnection,
                      grouped_files: dict[str, list[str]],
                      agy_workspaces: dict[str, str | None] | None = None,
                      has_agy_metadata: bool | None = None) -> list[str]:
    parts = []
    for tool_name, builder in SOURCES.values():
        paths = grouped_files.get(tool_name, [])
        if paths:
            if tool_name == ZCODE_TOOL:
                _load_zcode_usage(db, paths)
            if tool_name == OPENCODE_TOOL:
                _load_opencode_usage(db, paths)
            if tool_name == MUSE_TOOL:
                # A subagent's log names no workspace; its session's log does, so that
                # is read alongside without adding its rows.
                _path_table(db, "muse_logs", paths)
                _path_table(db, "muse_subagents", _muse_subagents(paths))
                parts.append(builder(_sql_file_list([*paths, *_muse_parent_logs(paths)])))
                continue
            if tool_name == "Gemini":
                # Chats in the older single-document format and in JSON Lines.
                for builder, chats in ((_gemini_sql, [p for p in paths if not p.endswith(".jsonl")]),
                                       (_gemini_jsonl_sql, [p for p in paths if p.endswith(".jsonl")])):
                    if chats:
                        parts.append(builder(_sql_file_list(chats)))
                continue
            if tool_name == "Agy":
                _load_agy_models(db, paths)
                if agy_workspaces is not None and has_agy_metadata is not None:
                    if has_agy_metadata:
                        # Load only the sessions being parsed into a tiny temp table instead
                        # of re-reading hundreds of Antigravity metadata JSON files in DuckDB.
                        needed = {Path(p).parents[2].name for p in paths}
                        db.execute(
                            f"CREATE OR REPLACE TEMP TABLE {AGY_METADATA_TABLE} "
                            "(session VARCHAR, workspace_path VARCHAR)"
                        )
                        meta_rows = [
                            (s, agy_workspaces[s]) for s in needed if s in agy_workspaces
                        ]
                        if meta_rows:
                            insert_rows(db, AGY_METADATA_TABLE, meta_rows)
                        parts.append(builder(_sql_file_list(paths), models_table=AGY_MODELS_TABLE,
                                             usage_table=AGY_USAGE_TABLE,
                                             metadata_table=AGY_METADATA_TABLE))
                    else:
                        parts.append(builder(_sql_file_list(paths), metadata_expr="",
                                             models_table=AGY_MODELS_TABLE,
                                             usage_table=AGY_USAGE_TABLE))
                    continue
                parts.append(builder(_sql_file_list(paths), models_table=AGY_MODELS_TABLE,
                                     usage_table=AGY_USAGE_TABLE))
                continue
            parts.append(builder(_sql_file_list(paths)))
    return parts


def _write_cache(db: duckdb.DuckDBPyConnection, files: dict[str, SourceSnapshot],
                 positions: dict[str, ReadPosition], timer: DebugTimer, action: str,
                 detail: str = "", missing: Iterable[str] = (),
                 agy_workspaces: dict[str, str | None] | None = None) -> int:
    with timer.span("count token rows"):
        row_count = db.sql("SELECT count(*) FROM tokens").fetchall()[0][0]
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    with timer.span("write parquet cache", CACHE_FILE.as_posix()):
        db.execute(f"COPY tokens TO '{CACHE_FILE.as_posix()}' (FORMAT PARQUET, COMPRESSION ZSTD)")
    with timer.span("write cache manifest", CACHE_META_FILE.as_posix()):
        _write_cache_meta(files, positions, missing, agy_workspaces)
    detail_part = f"{detail}; " if detail else ""
    print(f"  {action}: {detail_part}{row_count} rows → {CACHE_FILE}", file=sys.stderr)
    return row_count


def _unmigrated_aop_results(db: duckdb.DuckDBPyConnection,
                            files: dict[str, SourceSnapshot]) -> set[str]:
    """AOP results that are not v3 or name no state_root, whose cached usage is kept until
    AOP migrates them."""
    def read(grouped: dict[str, list[str]]) -> list[tuple[str]]:
        if not grouped.get(AOP_RESULT_TOOL):
            return []
        return db.execute(f"""
            SELECT replace(filename, '\\', '/')
            FROM read_json_objects({_sql_file_list(grouped[AOP_RESULT_TOOL])}, format='auto',
                                   filename=true, ignore_errors=true)
            WHERE coalesce(json_extract_string(json, '$.usage_schema'), '') != '{AOP_USAGE_SCHEMA}'
               OR json_extract_string(json, '$.state_root') IS NULL
        """).fetchall()

    unmigrated = set()
    for grouped in _source_batches(files):
        unmigrated.update(row[0] for row in _skipping_deleted(read, grouped))
    if unmigrated:
        print(f"  warning: {len(unmigrated)} AOP results are not {AOP_USAGE_SCHEMA} with a "
              "state_root; their cached usage is kept. Run aop migrate-results.", file=sys.stderr)
    return unmigrated


def _path_table(db: duckdb.DuckDBPyConnection, name: str, paths: list[str]) -> None:
    """A temporary table of paths. A list literal loads 200,000 paths in about a second,
    where a bound list takes 18 and a row at a time about a minute."""
    literals = ", ".join(_sql_literal(path) for path in paths)
    db.execute(f"CREATE OR REPLACE TEMP TABLE {name} AS "
               f"SELECT unnest([{literals}]::VARCHAR[]) AS path")


def _rebuild_tokens(db: duckdb.DuckDBPyConnection, files: dict[str, SourceSnapshot],
                    timer: DebugTimer,
                    agy_workspaces: dict[str, str | None] | None = None,
                    has_agy_metadata: bool | None = None,
                    vanished_source_view: str | None = None) -> set[str]:
    """Rebuild the table from source files, returning the AOP results left unread."""
    unmigrated = _unmigrated_aop_results(db, files)
    files = {path: snapshot for path, snapshot in files.items() if path not in unmigrated}
    _empty_tokens_table(db)
    with timer.span("build tokens table", f"{len(files)} files"):
        _insert_source_files(db, files, agy_workspaces=agy_workspaces,
                             has_agy_metadata=has_agy_metadata)
    _carry_over_vanished_rows(db, files, timer, source_view=vanished_source_view)
    _drop_other_copies_of_aop_runs(db, list(files), timer)
    _drop_moved_codex_logs(db, files, timer)
    _count_claude_messages_once(db, timer)
    _name_claude_projects(db, timer)
    _deduplicate_aop(db, timer)
    _mark_codex_credits(db, timer)
    with timer.span("price rows"):
        price_tokens(db, all_rows=True)
    return unmigrated


def _carry_over_vanished_rows(db: duckdb.DuckDBPyConnection, files: dict[str, SourceSnapshot],
                              timer: DebugTimer, source_view: str | None = None) -> None:
    """Keep the cached rows of source files this scan did not find.

    Tools prune their own logs, and AOP results are found relative to the working
    directory, so the cache can hold the only record of that usage.
    """
    if source_view is not None:
        source_sql = source_view
    elif CACHE_FILE.exists():
        cache = _sql_literal(CACHE_FILE.as_posix())
        source_sql = f"read_parquet({cache})"
    else:
        return
    cached = {row[0] for row in db.sql(f"DESCRIBE SELECT * FROM {source_sql}").fetchall()}
    if "source_file" not in cached:
        return
    current = {row[0] for row in db.sql("DESCRIBE tokens").fetchall()}
    columns = ", ".join(f'"{name}"' for name in sorted(cached & current))
    with timer.span("carry over vanished sources"):
        _path_table(db, "scanned_sources", list(files))
        db.execute(f"""
            INSERT INTO tokens BY NAME
            SELECT {columns} FROM {source_sql}
            WHERE source_file IS NOT NULL
              AND source_file NOT IN (SELECT path FROM scanned_sources)
        """)
        db.execute("DROP TABLE scanned_sources")


AOP_RUN_ID_PATTERNS = (r"/[.]aop/runs/([^/]+)/result[.]json$", r"/aop/results/([^/]+)[.]json$")


def _aop_run_id(path: str) -> str:
    """The run ID in the path of an AOP result, or '' for any other file."""
    for pattern in AOP_RUN_ID_PATTERNS:
        if match := re.search(pattern, path):
            return match.group(1)
    return ""


def _aop_run_id_sql(column: str) -> str:
    return "coalesce(" + ", ".join(
        f"nullif(regexp_extract({column}, '{pattern}', 1), '')"
        for pattern in AOP_RUN_ID_PATTERNS) + ")"


def _drop_other_copies_of_aop_runs(db: duckdb.DuckDBPyConnection, read: list[str],
                                   timer: DebugTimer) -> None:
    """Count each AOP run once when its results were copied under another path.

    A run is identified by its run ID, which names both its archived result and its run
    directory under .aop/runs. Rows read just now from `read` replace the rows of the same
    runs from any other path, such as kept rows of a run directory read before AOP
    archived its results.
    """
    read = [path for path in read if _aop_run_id(path)]
    if not read:
        return
    run = _aop_run_id_sql("source_file")
    with timer.span("drop other copies of AOP runs"):
        _path_table(db, "read_results", read)
        db.execute(f"""
            DELETE FROM tokens
            WHERE source_kind = 'aop'
              AND source_file NOT IN (SELECT path FROM read_results)
              AND {run} IN (SELECT {_aop_run_id_sql("path")} FROM read_results)
        """)
        # Copies read together keep the first path.
        db.execute(f"""
            DELETE FROM tokens
            WHERE source_kind = 'aop' AND source_file IN (
                SELECT source_file FROM (
                    SELECT source_file, min(source_file) OVER (PARTITION BY run) AS kept
                    FROM (SELECT DISTINCT source_file, {run} AS run FROM tokens
                          WHERE source_kind = 'aop'
                            AND source_file IN (SELECT path FROM read_results)))
                WHERE source_file != kept)
        """)
        db.execute("DROP TABLE read_results")


def _drop_moved_codex_logs(db: duckdb.DuckDBPyConnection, read: dict[str, SourceSnapshot],
                           timer: DebugTimer) -> None:
    """Count a Codex log once after Codex moves it from sessions to archived_sessions.

    A log keeps its file name, which ends in its thread id, so rows read just now replace
    the kept rows of a log with the same name at another path. Codex also compresses cold
    logs, adding .zst to the name, which the comparison leaves out.
    """
    logs = [path for path, snapshot in read.items() if snapshot.tool == "Codex"]
    if not logs:
        return
    name = "regexp_replace(regexp_extract(source_file, '[^/]+$'), '[.]zst$', '')"
    with timer.span("drop moved Codex logs"):
        _path_table(db, "read_logs", logs)
        db.execute(f"""
            DELETE FROM tokens
            WHERE tool = 'Codex' AND coalesce(source_kind, 'native') = 'native'
              AND source_file NOT IN (SELECT path FROM read_logs)
              AND {name} IN (SELECT regexp_replace(regexp_extract(path, '[^/]+$'), '[.]zst$', '')
                             FROM read_logs)
        """)
        db.execute("DROP TABLE read_logs")


def _count_claude_messages_once(db: duckdb.DuckDBPyConnection, timer: DebugTimer) -> None:
    """Keep one row per Claude Code API response.

    Claude Code writes a transcript line for each content block of a response, each with
    the response's usage, and only output_tokens grows on the later lines. A forked or
    resumed session copies earlier responses into its own transcript. So each response
    keeps its row with the most output, from the first transcript by path that has it.
    """
    with timer.span("count Claude messages once"):
        db.execute("""
            DELETE FROM tokens WHERE rowid IN (
                SELECT rowid FROM (
                    SELECT rowid, row_number() OVER (
                        PARTITION BY message_id
                        ORDER BY output_tokens DESC, source_file, timestamp) AS copy
                    FROM tokens
                    WHERE tool = 'Claude Code' AND message_id IS NOT NULL
                      AND coalesce(source_kind, 'native') = 'native')
                WHERE copy > 1)
        """)


def _name_claude_projects(db: duckdb.DuckDBPyConnection, timer: DebugTimer) -> None:
    """Name each Claude Code session's project after the directory it was launched in.

    Claude Code stores a session under ~/.claude/projects/<launch directory with every
    character other than a letter or digit replaced by '-'>. The launch directory is the
    ancestor of any of the folder's request directories that encodes to that name, so
    requests made in a subdirectory or another repository keep the session's project.
    A transcript in an AOP run's state root keeps the project AOP attributes the run to.
    """
    with timer.span("name Claude projects"):
        db.execute(f"""
            WITH requests AS (
                SELECT DISTINCT regexp_extract(source_file, '/projects/([^/]+)/', 1) AS folder,
                       project_path AS cwd
                FROM tokens
                WHERE tool = 'Claude Code' AND coalesce(source_kind, 'native') = 'native'
                  AND project_path IS NOT NULL AND NOT {AOP_STATE_ROOT_FILE}
            ),
            launch AS (
                SELECT folder, min(dir) AS dir FROM (
                    SELECT folder, unnest(list_filter(
                        list_transform(range(2, len(string_split(cwd, '/')) + 1),
                                       lambda i: array_to_string(string_split(cwd, '/')[1:i], '/')),
                        lambda dir: regexp_replace(dir, '[^a-zA-Z0-9]', '-', 'g') = folder)) AS dir
                    FROM requests)
                GROUP BY folder
            )
            UPDATE tokens SET project = lower(split_part(launch.dir, '/', -1))
            FROM launch
            WHERE tokens.tool = 'Claude Code' AND coalesce(tokens.source_kind, 'native') = 'native'
              AND regexp_extract(tokens.source_file, '/projects/([^/]+)/', 1) = launch.folder
              AND NOT {AOP_STATE_ROOT_FILE}
        """)


def _mark_codex_credits(db: duckdb.DuckDBPyConnection, timer: DebugTimer) -> None:
    """Mark the Codex requests paid with credits after the plan's quota ran out.

    A request is paid with credits when its own limit reading, which follows it, shows a
    window full or a limit reached on an account with credits, and the latest earlier
    reading from any session also showed a limit reached, or there is none. The request
    that fills a window is the plan's; a request after a window resets, whose own reading is
    under 100%, is the plan's again. The requests of AOP runs whose results record
    per-request facts are judged here too, alongside every native session's.
    """
    with timer.span("mark Codex credits"):
        db.execute("""
            UPDATE tokens SET billing = marked.billing
            FROM (
                SELECT rowid AS id, CASE
                    WHEN quota_limit_reached AND quota_has_credits
                     AND coalesce(lag(quota_limit_reached) OVER (
                             ORDER BY try_cast(timestamp AS TIMESTAMPTZ), source_file),
                         true)
                    THEN 'credits' END AS billing
                FROM tokens
                WHERE tool = 'Codex' AND quota_limit_reached IS NOT NULL
            ) AS marked
            WHERE tokens.rowid = marked.id
        """)


def _deduplicate_aop(db: duckdb.DuckDBPyConnection, timer: DebugTimer) -> None:
    """Prefer normalized AOP usage over overlapping provider-native sessions."""
    columns = {row[0] for row in db.sql("DESCRIBE tokens").fetchall()}
    if "source_kind" not in columns:
        return
    if "model_assumed" not in columns:
        db.execute("ALTER TABLE tokens ADD COLUMN model_assumed BOOLEAN")
    with timer.span("deduplicate AOP sessions"):
        # A run started without a model records none; take the model the session's
        # native log says it ran, by most tokens, before those rows are dropped.
        db.execute("""
            UPDATE tokens SET model = native.model
            FROM (
                SELECT tool, session, arg_max(model, tokens) AS model
                FROM (
                    SELECT tool, session, model, sum(total_tokens) AS tokens
                    FROM tokens
                    WHERE coalesce(source_kind, 'native') != 'aop' AND coalesce(model, '') != ''
                    GROUP BY ALL
                )
                GROUP BY ALL
            ) AS native
            WHERE tokens.source_kind = 'aop' AND coalesce(tokens.model, '') = ''
              AND tokens.tool = native.tool AND tokens.session = native.session
        """)
        # Without a native log, assume the tool's default was the model it ran most that
        # day, and mark the model as assumed.
        db.execute("""
            UPDATE tokens SET model = daily.model, model_assumed = true
            FROM (
                SELECT tool, date, arg_max(model, tokens) AS model
                FROM (
                    SELECT tool, date, model, sum(total_tokens) AS tokens
                    FROM tokens
                    WHERE coalesce(source_kind, 'native') != 'aop' AND coalesce(model, '') != ''
                    GROUP BY ALL
                )
                GROUP BY ALL
            ) AS daily
            WHERE tokens.source_kind = 'aop' AND coalesce(tokens.model, '') = ''
              AND tokens.tool = daily.tool AND tokens.date = daily.date
        """)
        # A run's native log read from its AOP state root times each model call, so it
        # replaces the run's AOP rows and takes the project AOP attributes the run to.
        from_state_root = f"coalesce(source_kind, 'native') != 'aop' AND {AOP_STATE_ROOT_FILE}"
        db.execute(f"""
            UPDATE tokens SET project = run.project, project_path = run.project_path,
                              execution_type = run.execution_type
            FROM (
                SELECT tool, session, any_value(project) AS project,
                       any_value(project_path) AS project_path,
                       any_value(execution_type) AS execution_type
                FROM tokens WHERE source_kind = 'aop' GROUP BY ALL
            ) AS run
            WHERE {from_state_root} AND tokens.tool = run.tool AND tokens.session = run.session
        """)
        db.execute(f"""
            DELETE FROM tokens
            WHERE source_kind = 'aop'
              AND (tool, session) IN (SELECT tool, session FROM tokens WHERE {from_state_root})
        """)
        db.execute("""
            DELETE FROM tokens
            WHERE coalesce(source_kind, 'native') != 'aop'
              AND session IS NOT NULL
              AND (tool, session) IN (
                  SELECT tool, session FROM tokens WHERE source_kind = 'aop'
              )
        """)


def _agy_transcripts_to_reread(files: dict[str, SourceSnapshot],
                               cached: dict[str, str | None] | None,
                               current: dict[str, str | None]) -> list[str]:
    """The transcripts of sessions the metadata now lists with another workspace or newly
    lists, every transcript when the cache recorded no metadata. A session the metadata no
    longer lists is not read again, which would drop its rows."""
    sessions = None if cached is None else {
        session for session, workspace in current.items()
        if session not in cached or cached[session] != workspace}
    return [path for path, snapshot in files.items() if snapshot.tool == "Agy"
            and (sessions is None or Path(path).parents[2].name in sessions)]


SESSION_ID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
# The harnesses whose native logs an AOP run of the same session replaces; each puts the
# session id in its log's path.
SESSION_LOG_TOOLS = ("Claude Code", "Codex", "Agy")


def _native_logs_of_aop_sessions(files: dict[str, SourceSnapshot],
                                 cached_files: dict[str, SourceSnapshot],
                                 changed: list[str]) -> list[str]:
    """The native logs of the sessions of changed, already cached AOP results."""
    sessions = set()
    for path in changed:
        if path not in cached_files or files[path].tool != AOP_RESULT_TOOL:
            continue
        try:
            result = json.loads(Path(path).read_text())
        except (OSError, ValueError):
            continue
        sessions.update(value for value in (result.get("session_id"), result.get("run_id"))
                        if isinstance(value, str) and value)
    if not sessions:
        return []
    return [path for path, snapshot in files.items()
            if snapshot.tool in SESSION_LOG_TOOLS
            and not sessions.isdisjoint(SESSION_ID.findall(path))]


def _append_source_files(db: duckdb.DuckDBPyConnection, files: dict[str, SourceSnapshot],
                         timer: DebugTimer, real_paths: dict[str, str] | None = None,
                         target_table: str = "tokens",
                         agy_workspaces: dict[str, str | None] | None = None,
                         has_agy_metadata: bool | None = None) -> None:
    """Parse files into the table; rows from a copy at a key of `real_paths` name the
    file it was copied from."""
    if not files:
        return
    with timer.span("append changed files", f"{len(files)} files"):
        _insert_source_files(db, files, target_table=target_table,
                             agy_workspaces=agy_workspaces,
                             has_agy_metadata=has_agy_metadata)
        if real_paths:
            db.execute("CREATE OR REPLACE TEMP TABLE copied_logs (copy VARCHAR, path VARCHAR)")
            insert_rows(db, "copied_logs", real_paths.items())
            db.execute(f"""
                UPDATE {target_table} SET source_file = copied_logs.path FROM copied_logs
                WHERE {target_table}.source_file = copied_logs.copy
            """)
            db.execute("DROP TABLE copied_logs")


# DuckDB's own default is 80% of the machine's memory, which a shared host cannot spare.
# Past this limit DuckDB spills to disk under the cache directory, and it fails only when
# spilling cannot help. The limit counts the buffers DuckDB reserves to read JSON logs,
# which exceed what it uses: a full rebuild of a million logs did not fit in 4GB.
# CLANKER_ANALYTICS_MEMORY_LIMIT sets another limit, such as 12GB.
DEFAULT_MEMORY_LIMIT = "8GB"
SOURCE_READ_THREADS = 4


def memory_limit() -> str:
    return os.environ.get("CLANKER_ANALYTICS_MEMORY_LIMIT") or DEFAULT_MEMORY_LIMIT


def connect_duckdb() -> duckdb.DuckDBPyConnection:
    db = duckdb.connect()
    db.execute(f"SET memory_limit = {_sql_literal(memory_limit())}")
    db.execute(f"SET temp_directory = {_sql_literal((CACHE_DIR / 'spill').as_posix())}")
    return db


def register_macros(db: duckdb.DuckDBPyConnection) -> None:
    """Register formatting macros."""
    db.execute("""
        CREATE MACRO fmt(n) AS
        lpad(CASE
            WHEN n >= 1e9  THEN printf('%.1fB', n / 1e9)
            WHEN n >= 1e6  THEN printf('%.1fM', n / 1e6)
            WHEN n >= 1e3  THEN printf('%.1fk', n / 1e3)
            ELSE cast(n AS VARCHAR)
        END, 7, ' ')
    """)
    db.execute("""
        CREATE MACRO fmtcost(n) AS
        CASE
            WHEN n < 10   THEN printf('$%.2f', n)
            WHEN n < 100  THEN printf('$%.1f', n)
            ELSE printf('$%.0f', n)
        END
    """)


@contextmanager
def _cache_lock(timer: DebugTimer):
    """Hold the cache's lock file, waiting while another clanker-analytics process holds
    it, so concurrent runs neither write the cache at once nor read it half written."""
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    with open(CACHE_DIR / "tokens.lock", "a+b") as lock:
        with timer.span("wait for cache lock"):
            if os.name == "nt":
                import msvcrt
                lock.seek(0)
                while True:
                    try:
                        msvcrt.locking(lock.fileno(), msvcrt.LK_LOCK, 1)
                        break
                    except OSError:
                        continue
            else:
                import fcntl
                fcntl.flock(lock, fcntl.LOCK_EX)
        yield


def load_tokens(db: duckdb.DuckDBPyConnection, refresh: bool,
                timing: DebugTimer | None = None) -> None:
    """Load tokens table from cache or rebuild from source files."""
    timer = timing or DebugTimer(False)
    with _cache_lock(timer):
        _load_tokens(db, refresh, timer)


def _split_aop_path(path: str) -> tuple[str, str]:
    idx = path.rfind("/")
    if idx < 0:
        return "", path
    return path[:idx], path[idx + 1:]


def _write_positions_to_db(conn: sqlite3.Connection,
                           positions: dict[str, ReadPosition],
                           replace_all: bool = False) -> None:
    if replace_all:
        conn.execute("DELETE FROM read_positions")
    if positions:
        conn.executemany(
            "INSERT OR REPLACE INTO read_positions (path, offset, checkpoint, context_json) "
            "VALUES (?, ?, ?, ?)",
            (
                (path, pos.offset, pos.checkpoint, json.dumps([list(s) for s in pos.context]))
                for path, pos in positions.items()
            ),
        )


def _load_positions_from_db(conn: sqlite3.Connection,
                            paths: Iterable[str] | None = None) -> dict[str, ReadPosition]:
    if paths is None:
        rows = conn.execute("SELECT path, offset, checkpoint, context_json FROM read_positions")
    else:
        path_list = list(paths)
        if not path_list:
            return {}
        placeholders = ", ".join("?" for _ in path_list)
        rows = conn.execute(
            f"SELECT path, offset, checkpoint, context_json FROM read_positions "
            f"WHERE path IN ({placeholders})",
            path_list,
        )
    return {
        str(path): ReadPosition(
            int(offset),
            str(checkpoint),
            tuple(tuple(map(int, span)) for span in json.loads(context_json)),
        )
        for path, offset, checkpoint, context_json in rows
    }


def _scan_aop_dir_inodes(dirs: Iterable[str]) -> tuple[dict[tuple[str, str], int], list[tuple[str, int, int]]]:
    """Read (dir, name) -> inode and dir_stamps for AOP archive directories in one scandir pass
    each, with zero per-file stat() syscalls."""
    inodes: dict[tuple[str, str], int] = {}
    stamps: list[tuple[str, int, int]] = []
    for dir_posix in dirs:
        try:
            dir_st = os.stat(dir_posix)
        except OSError:
            continue
        try:
            with os.scandir(dir_posix) as entries:
                for entry in entries:
                    if entry.name.endswith(".json"):
                        inodes[(dir_posix, entry.name)] = entry.inode()
        except OSError:
            continue
        stamps.append((dir_posix, dir_st.st_mtime_ns, dir_st.st_size))
    return inodes, stamps


def _migrate_legacy_cache(
    db: duckdb.DuckDBPyConnection,
    legacy_meta: tuple[int, dict[str, SourceSnapshot], str, dict[str, ReadPosition],
                       set[str] | None, dict[str, str | None] | None],
    timer: DebugTimer,
) -> sqlite3.Connection:
    """Migrate an existing tokens.parquet + tokens-meta.json cache into cache.sqlite3 +
    sorted Parquet segments without losing any rows or touching the legacy files."""
    version, cached_files, cached_basis, positions, missing, workspaces = legacy_meta
    missing_set = missing or set()
    conn = token_cache.open_cache_db(CACHE_DIR)
    cache_pq = _sql_literal(CACHE_FILE.as_posix())

    with timer.span("migrate legacy cache", CACHE_FILE.as_posix()):
        db.execute(f"CREATE OR REPLACE TEMP TABLE _mig_tokens AS FROM read_parquet({cache_pq})")
        token_cache.ensure_priced_columns(db, "_mig_tokens")
        seg_id = token_cache.next_segment_id(conn)
        seg_name = f"base-{seg_id:06d}.parquet"
        seg_path = token_cache.segments_dir_path(CACHE_DIR) / seg_name
        cols = token_cache.select_priced_columns_sql()
        row_count = token_cache.write_segment_parquet(
            db, f"SELECT {cols} FROM _mig_tokens", seg_path, sort=True
        )
        token_cache.populate_derived_metadata(db, conn, table="_mig_tokens")
        db.execute("DROP TABLE _mig_tokens")

        conn.execute("DELETE FROM segments")
        conn.execute(
            "INSERT INTO segments (id, filename, row_count, is_base) VALUES (?, ?, ?, 1)",
            (seg_id, seg_name, row_count),
        )
        conn.execute("DELETE FROM source_files")
        conn.execute("DELETE FROM aop_files")
        aop_dirs = {
            _split_aop_path(path)[0]
            for path, snap in cached_files.items()
            if snap.tool == AOP_RESULT_TOOL
        }
        aop_inodes, dir_stamps = _scan_aop_dir_inodes(aop_dirs)
        non_aop_rows = []
        aop_rows = []
        for path, snap in cached_files.items():
            is_miss = 1 if path in missing_set else 0
            if snap.tool == AOP_RESULT_TOOL:
                d, name = _split_aop_path(path)
                aop_rows.append((d, name, snap.mtime_ns, snap.size, aop_inodes.get((d, name), 0), is_miss))
            else:
                non_aop_rows.append((path, snap.tool, snap.mtime_ns, snap.size, is_miss))
        if non_aop_rows:
            conn.executemany(
                "INSERT INTO source_files (path, tool, mtime_ns, size, missing) "
                "VALUES (?, ?, ?, ?, ?)",
                non_aop_rows,
            )
        if aop_rows:
            conn.executemany(
                "INSERT INTO aop_files (dir, name, mtime_ns, size, inode, missing) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                aop_rows,
            )
        if dir_stamps:
            conn.executemany(
                "INSERT OR REPLACE INTO dir_stamps (dir, mtime_ns, size) VALUES (?, ?, ?)",
                dir_stamps,
            )
        _write_positions_to_db(conn, positions, replace_all=True)
        conn.execute("DELETE FROM agy_workspaces")
        if workspaces:
            conn.executemany(
                "INSERT INTO agy_workspaces (session, workspace_path) VALUES (?, ?)",
                workspaces.items(),
            )
        token_cache.set_meta(conn, {
            "cache_format": str(token_cache.CACHE_FORMAT_VERSION),
            "schema_version": str(version),
            "pricing_basis": cached_basis,
        })
        conn.commit()
    return conn


def _compact_cache(
    db: duckdb.DuckDBPyConnection,
    conn: sqlite3.Connection,
    timer: DebugTimer,
    *,
    reprice: bool = False,
) -> int:
    """Compact all active segments and tombstones into one sorted base Parquet segment."""
    with timer.span("compact cache"):
        token_cache.expose_tokens_view(db, conn, CACHE_DIR, "_pre_compact")
        db.execute("CREATE OR REPLACE TEMP TABLE tokens AS SELECT * FROM _pre_compact")
        db.execute("DROP VIEW _pre_compact")
        token_cache.ensure_priced_columns(db, "tokens")
        _count_claude_messages_once(db, timer)
        _name_claude_projects(db, timer)
        _deduplicate_aop(db, timer)
        _mark_codex_credits(db, timer)
        if reprice:
            with timer.span("reprice rows", pricing_basis()):
                price_tokens(db, all_rows=True)
        seg_id = token_cache.next_segment_id(conn)
        seg_name = f"base-{seg_id:06d}.parquet"
        seg_path = token_cache.segments_dir_path(CACHE_DIR) / seg_name
        cols = token_cache.select_priced_columns_sql()
        row_count = token_cache.write_segment_parquet(
            db, f"SELECT {cols} FROM tokens", seg_path, sort=True
        )
        token_cache.populate_derived_metadata(db, conn, table="tokens")
        db.execute("DROP TABLE tokens")

        conn.execute("DELETE FROM file_tombstones")
        conn.execute("DELETE FROM message_tombstones")
        conn.execute("DELETE FROM session_tombstones")
        conn.execute("DELETE FROM segments")
        conn.execute(
            "INSERT INTO segments (id, filename, row_count, is_base) VALUES (?, ?, ?, 1)",
            (seg_id, seg_name, row_count),
        )
        if reprice:
            token_cache.set_meta(conn, {"pricing_basis": cache_pricing_key()})
        conn.commit()
        token_cache.cleanup_unreferenced_segments(CACHE_DIR, conn)
        return row_count


def _scan_sources_incremental(
    conn: sqlite3.Connection,
) -> tuple[
    dict[str, SourceSnapshot],
    dict[str, tuple[SourceSnapshot, int]],
    list[str],
    list[str],
    dict[str, tuple[int, int]],
    int,
    int,
    float,
]:
    """Scan all source trees incrementally against `conn`.

    Returns:
        non_aop_current: all currently present non-AOP files -> SourceSnapshot
        aop_changed: changed/new AOP result paths -> (SourceSnapshot, inode)
        aop_newly_missing: AOP result paths that vanished since the last scan
        non_aop_newly_missing: non-AOP paths that vanished since the last scan
        updated_dir_stamps: AOP archive dir_posix -> (mtime_ns, size)
        total_file_count: total live files across all trees
        dir_count: number of scanned trees
        elapsed: scan duration in seconds
    """
    started = time.perf_counter()
    trees = _iter_source_trees()
    non_aop_current, dir_count = _scan_non_aop_trees(trees)

    cached_non_aop_present = {
        str(row[0])
        for row in conn.execute("SELECT path FROM source_files WHERE missing = 0")
    }
    non_aop_newly_missing = [p for p in cached_non_aop_present if p not in non_aop_current]

    aop_changed: dict[str, tuple[SourceSnapshot, int]] = {}
    aop_newly_missing: list[str] = []
    updated_dir_stamps: dict[str, tuple[int, int]] = {}
    total_aop_live = 0

    dir_stamps = {
        str(row[0]): (int(row[1]), int(row[2]))
        for row in conn.execute("SELECT dir, mtime_ns, size FROM dir_stamps")
    }
    seen_aop_dirs: set[str] = set()

    for tool, root, _ in trees:
        if tool != AOP_RESULT_TOOL:
            continue
        dir_posix = root.as_posix().rstrip("/")
        if dir_posix in seen_aop_dirs:
            continue
        seen_aop_dirs.add(dir_posix)
        dir_count += 1
        try:
            dir_st = os.stat(root)
        except OSError:
            # Directory gone: mark any live files under it as newly missing.
            for (name,) in conn.execute(
                "SELECT name FROM aop_files WHERE dir = ? AND missing = 0", (dir_posix,)
            ):
                aop_newly_missing.append(f"{dir_posix}/{name}")
            continue

        stamp = (dir_st.st_mtime_ns, dir_st.st_size)
        cached_count = int(
            conn.execute(
                "SELECT count(*) FROM aop_files WHERE dir = ? AND missing = 0", (dir_posix,)
            ).fetchone()[0]
        )

        if cached_count > token_cache.AOP_FAST_SCAN_THRESHOLD and dir_stamps.get(dir_posix) == stamp:
            # Large AOP archive whose directory mtime and size did not change: nothing was
            # added, deleted, or atomically replaced since the last scan.
            total_aop_live += cached_count
            continue

        if cached_count > token_cache.AOP_FAST_SCAN_THRESHOLD:
            known_inodes: dict[str, int] = {
                str(name): int(ino)
                for name, ino in conn.execute(
                    "SELECT name, inode FROM aop_files WHERE dir = ? AND missing = 0",
                    (dir_posix,),
                )
            }
            seen_known = 0
            replaced_names: set[str] = set()
            live_in_dir = 0
            try:
                with os.scandir(root) as entries:
                    for entry in entries:
                        name = entry.name
                        if not name.endswith(".json"):
                            continue
                        live_in_dir += 1
                        expected_ino = known_inodes.get(name)
                        ino = entry.inode()
                        if expected_ino is not None and expected_ino != 0 and ino == expected_ino:
                            seen_known += 1
                            continue
                        try:
                            st = entry.stat()
                        except OSError:
                            continue
                        if not stat.S_ISREG(st.st_mode):
                            live_in_dir -= 1
                            continue
                        if expected_ino is not None:
                            replaced_names.add(name)
                        aop_changed[f"{dir_posix}/{name}"] = (
                            SourceSnapshot(AOP_RESULT_TOOL, st.st_mtime_ns, st.st_size),
                            st.st_ino,
                        )
            except OSError:
                continue
            total_aop_live += live_in_dir
            if seen_known + len(replaced_names) < len(known_inodes):
                present_names: set[str] = set()
                try:
                    with os.scandir(root) as entries:
                        for entry in entries:
                            if entry.name.endswith(".json"):
                                present_names.add(entry.name)
                except OSError:
                    pass
                for name in known_inodes:
                    if name not in present_names:
                        aop_newly_missing.append(f"{dir_posix}/{name}")
            updated_dir_stamps[dir_posix] = stamp
        else:
            # Small archive (including tests): stat every entry so in-place edits are caught.
            known_rows: dict[str, tuple[int, int, int]] = {
                str(name): (int(mtime_ns), int(size), int(missing))
                for name, mtime_ns, size, missing in conn.execute(
                    "SELECT name, mtime_ns, size, missing FROM aop_files WHERE dir = ?",
                    (dir_posix,),
                )
            }
            present_names = set()
            try:
                with os.scandir(root) as entries:
                    for entry in entries:
                        name = entry.name
                        if not name.endswith(".json"):
                            continue
                        try:
                            st = entry.stat()
                        except OSError:
                            continue
                        if not stat.S_ISREG(st.st_mode):
                            continue
                        present_names.add(name)
                        total_aop_live += 1
                        cached = known_rows.get(name)
                        if cached is None or cached[0] != st.st_mtime_ns or cached[1] != st.st_size:
                            aop_changed[f"{dir_posix}/{name}"] = (
                                SourceSnapshot(AOP_RESULT_TOOL, st.st_mtime_ns, st.st_size),
                                st.st_ino,
                            )
                        elif cached[2] == 1:
                            # File reappeared unchanged; clear its missing flag via aop_changed?
                            # No need to re-parse; clear missing flag below.
                            conn.execute(
                                "UPDATE aop_files SET missing = 0, inode = ? WHERE dir = ? AND name = ?",
                                (st.st_ino, dir_posix, name),
                            )
            except OSError:
                continue
            for name, (_, _, is_miss) in known_rows.items():
                if not is_miss and name not in present_names:
                    aop_newly_missing.append(f"{dir_posix}/{name}")
            updated_dir_stamps[dir_posix] = stamp

    # Any previously known AOP dir that is no longer in _iter_source_trees() has its live
    # files marked missing (while keeping their rows!).
    for (dir_posix,) in conn.execute(
        "SELECT DISTINCT dir FROM aop_files WHERE missing = 0"
    ).fetchall():
        d = str(dir_posix)
        if d not in seen_aop_dirs:
            for (name,) in conn.execute(
                "SELECT name FROM aop_files WHERE dir = ? AND missing = 0", (d,)
            ):
                aop_newly_missing.append(f"{d}/{name}")

    return (
        non_aop_current,
        aop_changed,
        aop_newly_missing,
        non_aop_newly_missing,
        updated_dir_stamps,
        len(non_aop_current) + total_aop_live,
        dir_count,
        time.perf_counter() - started,
    )


def _apply_incremental_postprocessing(
    db: duckdb.DuckDBPyConnection,
    conn: sqlite3.Connection,
    changed_files: dict[str, SourceSnapshot],
    existing_seg_ids: list[int],
    timer: DebugTimer,
) -> bool:
    """Apply scoped dedup, project naming, AOP attribution, and Codex credit marking to
    `new_tokens` against `_existing_tokens`. Returns True if a compaction is required to
    update earlier segments (rare out-of-order historical edits)."""
    needs_compaction = False
    changed_tools = {snap.tool for snap in changed_files.values()}
    changed_paths = list(changed_files)

    # 1. Drop other copies of AOP runs.
    aop_paths = [p for p in changed_paths if _aop_run_id(p)]
    if aop_paths:
        run_sql = _aop_run_id_sql("source_file")
        with timer.span("drop other copies of AOP runs"):
            _path_table(db, "read_results", aop_paths)
            if existing_seg_ids:
                # Only scan rows from a different directory than the single archive dir
                # when all changed AOP paths live in one directory (avoids running regexes
                # over 1M+ rows in the same archive directory, where paths are unique).
                aop_dirs = {_split_aop_path(p)[0] for p in aop_paths}
                if len(aop_dirs) == 1:
                    same_dir = next(iter(aop_dirs))
                    dir_filter = (
                        f"AND NOT starts_with(source_file, {_sql_literal(same_dir + '/')})"
                    )
                else:
                    dir_filter = ""
                old_copies = [
                    str(r[0]) for r in db.execute(f"""
                        SELECT DISTINCT source_file FROM _existing_tokens
                        WHERE source_kind = 'aop'
                          {dir_filter}
                          AND source_file NOT IN (SELECT path FROM read_results)
                          AND {run_sql} IN (SELECT {_aop_run_id_sql("path")} FROM read_results)
                    """).fetchall()
                ]
                if old_copies:
                    conn.executemany(
                        "INSERT OR IGNORE INTO file_tombstones (segment_id, source_file) VALUES (?, ?)",
                        ((sid, sf) for sid in existing_seg_ids for sf in old_copies),
                    )
            db.execute(f"""
                DELETE FROM new_tokens
                WHERE source_kind = 'aop' AND source_file IN (
                    SELECT source_file FROM (
                        SELECT source_file, min(source_file) OVER (PARTITION BY run) AS kept
                        FROM (SELECT DISTINCT source_file, {run_sql} AS run FROM new_tokens
                              WHERE source_kind = 'aop'
                                AND source_file IN (SELECT path FROM read_results)))
                    WHERE source_file != kept)
            """)
            db.execute("DROP TABLE read_results")

    # 2. Drop moved/compressed Codex logs.
    codex_paths = [p for p, snap in changed_files.items() if snap.tool == "Codex"]
    if codex_paths and existing_seg_ids:
        name_sql = "regexp_replace(regexp_extract(source_file, '[^/]+$'), '[.]zst$', '')"
        with timer.span("drop moved Codex logs"):
            _path_table(db, "read_logs", codex_paths)
            moved = [
                str(r[0]) for r in db.execute(f"""
                    SELECT DISTINCT source_file FROM _existing_tokens
                    WHERE tool = 'Codex' AND coalesce(source_kind, 'native') = 'native'
                      AND source_file NOT IN (SELECT path FROM read_logs)
                      AND {name_sql} IN (
                          SELECT regexp_replace(regexp_extract(path, '[^/]+$'), '[.]zst$', '')
                          FROM read_logs)
                """).fetchall()
            ]
            db.execute("DROP TABLE read_logs")
            if moved:
                conn.executemany(
                    "INSERT OR IGNORE INTO file_tombstones (segment_id, source_file) VALUES (?, ?)",
                    ((sid, sf) for sid in existing_seg_ids for sf in moved),
                )

    # 3. Count Claude messages once (scoped to message_ids present in new_tokens).
    if "Claude Code" in changed_tools:
        with timer.span("count Claude messages once"):
            db.execute("""
                DELETE FROM new_tokens WHERE rowid IN (
                    SELECT rowid FROM (
                        SELECT rowid, row_number() OVER (
                            PARTITION BY message_id
                            ORDER BY output_tokens DESC, source_file, timestamp) AS copy
                        FROM new_tokens
                        WHERE tool = 'Claude Code' AND message_id IS NOT NULL
                          AND coalesce(source_kind, 'native') = 'native')
                    WHERE copy > 1)
            """)
            if existing_seg_ids:
                dups = db.execute("""
                    WITH new_msgs AS (
                        SELECT message_id, output_tokens, source_file, timestamp
                        FROM new_tokens
                        WHERE tool = 'Claude Code' AND message_id IS NOT NULL
                          AND coalesce(source_kind, 'native') = 'native'
                    )
                    SELECT e.source_file, e.message_id, e.output_tokens, e.timestamp,
                           n.source_file, n.output_tokens, n.timestamp
                    FROM _existing_tokens e
                    JOIN new_msgs n ON e.message_id = n.message_id
                    WHERE e.tool = 'Claude Code'
                      AND coalesce(e.source_kind, 'native') = 'native'
                """).fetchall()
                drop_new_ids: list[str] = []
                tomb_existing: list[tuple[str, str]] = []
                for e_sf, mid, e_out, e_ts, n_sf, n_out, n_ts in dups:
                    e_key = (-(e_out or 0), e_sf or "", e_ts or "")
                    n_key = (-(n_out or 0), n_sf or "", n_ts or "")
                    if e_key <= n_key:
                        drop_new_ids.append(str(mid))
                    else:
                        tomb_existing.append((str(e_sf), str(mid)))
                if drop_new_ids:
                    lits = ", ".join(_sql_literal(m) for m in set(drop_new_ids))
                    db.execute(
                        f"DELETE FROM new_tokens WHERE tool = 'Claude Code' "
                        f"AND coalesce(source_kind, 'native') = 'native' "
                        f"AND message_id IN ({lits})"
                    )
                if tomb_existing:
                    conn.executemany(
                        "INSERT OR IGNORE INTO message_tombstones (segment_id, source_file, message_id) "
                        "VALUES (?, ?, ?)",
                        ((sid, sf, mid) for sid in existing_seg_ids for sf, mid in tomb_existing),
                    )

    # 4. Name Claude projects using cached launch directories.
    if "Claude Code" in changed_tools:
        with timer.span("name Claude projects"):
            folder_map: dict[str, tuple[str, str]] = {
                str(f): (str(d), str(p))
                for f, d, p in conn.execute("SELECT folder, launch_dir, project FROM claude_folders")
            }
            new_reqs = db.execute(f"""
                SELECT DISTINCT regexp_extract(source_file, '/projects/([^/]+)/', 1) AS folder,
                       project_path AS cwd
                FROM new_tokens
                WHERE tool = 'Claude Code' AND coalesce(source_kind, 'native') = 'native'
                  AND project_path IS NOT NULL AND NOT {AOP_STATE_ROOT_FILE}
            """).fetchall()
            updated_folders: dict[str, tuple[str, str]] = {}
            for folder, cwd in new_reqs:
                if not folder or not cwd:
                    continue
                launch_dir = token_cache.claude_launch_dir(str(folder), str(cwd))
                if not launch_dir:
                    continue
                proj = launch_dir.rsplit("/", 1)[-1].lower()
                prev = folder_map.get(str(folder))
                if prev is None:
                    folder_map[str(folder)] = (launch_dir, proj)
                    updated_folders[str(folder)] = (launch_dir, proj)
                elif launch_dir < prev[0]:
                    folder_map[str(folder)] = (launch_dir, proj)
                    updated_folders[str(folder)] = (launch_dir, proj)
                    needs_compaction = True
            if updated_folders:
                conn.executemany(
                    "INSERT OR REPLACE INTO claude_folders (folder, launch_dir, project) "
                    "VALUES (?, ?, ?)",
                    ((f, d, p) for f, (d, p) in updated_folders.items()),
                )
            new_folders = {
                str(r[0]) for r in db.execute(f"""
                    SELECT DISTINCT regexp_extract(source_file, '/projects/([^/]+)/', 1)
                    FROM new_tokens
                    WHERE tool = 'Claude Code' AND coalesce(source_kind, 'native') = 'native'
                      AND NOT {AOP_STATE_ROOT_FILE}
                """).fetchall() if r[0]
            }
            applicable = [(f, folder_map[f][1]) for f in new_folders if f in folder_map]
            if applicable:
                db.execute("CREATE OR REPLACE TEMP TABLE _claude_proj (folder VARCHAR, project VARCHAR)")
                insert_rows(db, "_claude_proj", applicable)
                db.execute(f"""
                    UPDATE new_tokens SET project = p.project
                    FROM _claude_proj p
                    WHERE new_tokens.tool = 'Claude Code'
                      AND coalesce(new_tokens.source_kind, 'native') = 'native'
                      AND regexp_extract(new_tokens.source_file, '/projects/([^/]+)/', 1) = p.folder
                      AND NOT {AOP_STATE_ROOT_FILE}
                """)
                db.execute("DROP TABLE _claude_proj")

    # 5. Deduplicate AOP sessions & preserve state-root run attribution.
    if changed_tools & {AOP_RESULT_TOOL, *SESSION_LOG_TOOLS}:
        with timer.span("deduplicate AOP sessions"):
            # Apply previously cached run_attribution to any state-root native rows in new_tokens.
            state_root_sessions = db.execute(f"""
                SELECT DISTINCT tool, session FROM new_tokens
                WHERE coalesce(source_kind, 'native') != 'aop' AND {AOP_STATE_ROOT_FILE}
                  AND session IS NOT NULL
            """).fetchall()
            if state_root_sessions:
                cached_attrs = []
                for t, s in state_root_sessions:
                    row = conn.execute(
                        "SELECT project, project_path, execution_type FROM run_attribution "
                        "WHERE tool = ? AND session = ?",
                        (t, s),
                    ).fetchone()
                    if row:
                        cached_attrs.append((t, s, row[0], row[1], row[2]))
                if cached_attrs:
                    db.execute(
                        "CREATE OR REPLACE TEMP TABLE _cached_attr "
                        "(tool VARCHAR, session VARCHAR, project VARCHAR, project_path VARCHAR, "
                        "execution_type VARCHAR)"
                    )
                    insert_rows(db, "_cached_attr", cached_attrs)
                    db.execute(f"""
                        UPDATE new_tokens SET project = a.project, project_path = a.project_path,
                                              execution_type = a.execution_type
                        FROM _cached_attr a
                        WHERE coalesce(new_tokens.source_kind, 'native') != 'aop'
                          AND {AOP_STATE_ROOT_FILE}
                          AND new_tokens.tool = a.tool AND new_tokens.session = a.session
                    """)
                    db.execute("DROP TABLE _cached_attr")

            # Resolve empty-model AOP rows in new_tokens.
            empty_aop = db.execute("""
                SELECT count(*) FROM new_tokens
                WHERE source_kind = 'aop' AND coalesce(model, '') = ''
            """).fetchall()[0][0]
            if empty_aop:
                db.execute("""
                    WITH native_all AS (
                        SELECT tool, session, model, total_tokens FROM new_tokens
                        WHERE coalesce(source_kind, 'native') != 'aop' AND coalesce(model, '') != ''
                        UNION ALL
                        SELECT tool, session, model, total_tokens FROM _existing_tokens
                        WHERE coalesce(source_kind, 'native') != 'aop' AND coalesce(model, '') != ''
                          AND (tool, session) IN (
                              SELECT tool, session FROM new_tokens
                              WHERE source_kind = 'aop' AND coalesce(model, '') = '')
                    ),
                    best AS (
                        SELECT tool, session, arg_max(model, tokens) AS model
                        FROM (SELECT tool, session, model, sum(total_tokens) AS tokens
                              FROM native_all GROUP BY ALL)
                        GROUP BY ALL
                    )
                    UPDATE new_tokens SET model = best.model
                    FROM best
                    WHERE new_tokens.source_kind = 'aop' AND coalesce(new_tokens.model, '') = ''
                      AND new_tokens.tool = best.tool AND new_tokens.session = best.session
                """)
                still_empty = db.execute("""
                    SELECT count(*) FROM new_tokens
                    WHERE source_kind = 'aop' AND coalesce(model, '') = ''
                """).fetchall()[0][0]
                if still_empty:
                    db.execute("""
                        WITH daily_all AS (
                            SELECT tool, date, model, total_tokens FROM new_tokens
                            WHERE coalesce(source_kind, 'native') != 'aop' AND coalesce(model, '') != ''
                            UNION ALL
                            SELECT tool, date, model, total_tokens FROM _existing_tokens
                            WHERE coalesce(source_kind, 'native') != 'aop' AND coalesce(model, '') != ''
                              AND (tool, date) IN (
                                  SELECT tool, date FROM new_tokens
                                  WHERE source_kind = 'aop' AND coalesce(model, '') = '')
                        ),
                        daily AS (
                            SELECT tool, date, arg_max(model, tokens) AS model
                            FROM (SELECT tool, date, model, sum(total_tokens) AS tokens
                                  FROM daily_all GROUP BY ALL)
                            GROUP BY ALL
                        )
                        UPDATE new_tokens SET model = daily.model, model_assumed = true
                        FROM daily
                        WHERE new_tokens.source_kind = 'aop' AND coalesce(new_tokens.model, '') = ''
                          AND new_tokens.tool = daily.tool AND new_tokens.date = daily.date
                    """)

            # State-root native rows take attribution from matching AOP rows and drop them.
            if state_root_sessions:
                db.execute(f"""
                    CREATE OR REPLACE TEMP TABLE _sr_run AS
                    SELECT tool, session, any_value(project) AS project,
                           any_value(project_path) AS project_path,
                           any_value(execution_type) AS execution_type
                    FROM (
                        SELECT tool, session, project, project_path, execution_type
                        FROM new_tokens WHERE source_kind = 'aop'
                        UNION ALL
                        SELECT tool, session, project, project_path, execution_type
                        FROM _existing_tokens WHERE source_kind = 'aop'
                          AND (tool, session) IN (
                              SELECT tool, session FROM new_tokens
                              WHERE coalesce(source_kind, 'native') != 'aop'
                                AND {AOP_STATE_ROOT_FILE})
                    )
                    GROUP BY tool, session
                """)
                sr_attrs = db.execute("SELECT * FROM _sr_run").fetchall()
                if sr_attrs:
                    db.execute(f"""
                        UPDATE new_tokens SET project = r.project, project_path = r.project_path,
                                              execution_type = r.execution_type
                        FROM _sr_run r
                        WHERE coalesce(new_tokens.source_kind, 'native') != 'aop'
                          AND {AOP_STATE_ROOT_FILE}
                          AND new_tokens.tool = r.tool AND new_tokens.session = r.session
                    """)
                    conn.executemany(
                        "INSERT OR REPLACE INTO run_attribution "
                        "(tool, session, project, project_path, execution_type) VALUES (?, ?, ?, ?, ?)",
                        sr_attrs,
                    )
                db.execute("DROP TABLE _sr_run")
                db.execute(f"""
                    DELETE FROM new_tokens
                    WHERE source_kind = 'aop'
                      AND (tool, session) IN (
                          SELECT tool, session FROM new_tokens
                          WHERE coalesce(source_kind, 'native') != 'aop'
                            AND {AOP_STATE_ROOT_FILE})
                """)
                if existing_seg_ids:
                    existing_aop_to_drop = db.execute(f"""
                        SELECT DISTINCT tool, session FROM _existing_tokens
                        WHERE source_kind = 'aop'
                          AND (tool, session) IN (
                              SELECT tool, session FROM new_tokens
                              WHERE coalesce(source_kind, 'native') != 'aop'
                                AND {AOP_STATE_ROOT_FILE})
                    """).fetchall()
                    if existing_aop_to_drop:
                        conn.executemany(
                            "INSERT OR IGNORE INTO session_tombstones (segment_id, tool, session, kind) "
                            "VALUES (?, ?, ?, 'aop')",
                            ((sid, str(t), str(s)) for sid in existing_seg_ids
                             for t, s in existing_aop_to_drop),
                        )

            # New AOP rows whose (tool, session) already has a state-root native log in
            # earlier segments: drop those AOP rows (and compact if attribution needs updating).
            new_aop_sessions = db.execute("""
                SELECT DISTINCT tool, session FROM new_tokens
                WHERE source_kind = 'aop' AND session IS NOT NULL
            """).fetchall()
            if new_aop_sessions and existing_seg_ids:
                sr_existing = db.execute(f"""
                    SELECT DISTINCT tool, session FROM _existing_tokens
                    WHERE coalesce(source_kind, 'native') != 'aop' AND {AOP_STATE_ROOT_FILE}
                      AND (tool, session) IN (
                          SELECT tool, session FROM new_tokens
                          WHERE source_kind = 'aop' AND session IS NOT NULL)
                """).fetchall()
                if sr_existing:
                    needs_compaction = True

            # Remaining AOP rows in new_tokens shadow regular native rows in new_tokens and
            # earlier segments.
            if new_aop_sessions:
                db.execute(f"""
                    DELETE FROM new_tokens
                    WHERE coalesce(source_kind, 'native') != 'aop'
                      AND NOT ({AOP_STATE_ROOT_FILE})
                      AND session IS NOT NULL
                      AND (tool, session) IN (
                          SELECT tool, session FROM new_tokens WHERE source_kind = 'aop')
                """)
                if existing_seg_ids:
                    shadowed_existing = db.execute(f"""
                        SELECT DISTINCT tool, session FROM _existing_tokens
                        WHERE coalesce(source_kind, 'native') != 'aop'
                          AND NOT ({AOP_STATE_ROOT_FILE})
                          AND session IS NOT NULL
                          AND (tool, session) IN (
                              SELECT tool, session FROM new_tokens WHERE source_kind = 'aop')
                    """).fetchall()
                    if shadowed_existing:
                        conn.executemany(
                            "INSERT OR IGNORE INTO session_tombstones (segment_id, tool, session, kind) "
                            "VALUES (?, ?, ?, 'native')",
                            ((sid, str(t), str(s)) for sid in existing_seg_ids
                             for t, s in shadowed_existing),
                        )

            # Regular native rows in new_tokens are shadowed if earlier segments already hold
            # AOP rows for their (tool, session) (excluding AOP sessions just tombstoned above).
            new_native_sessions = db.execute(f"""
                SELECT DISTINCT tool, session FROM new_tokens
                WHERE coalesce(source_kind, 'native') != 'aop'
                  AND NOT ({AOP_STATE_ROOT_FILE})
                  AND session IS NOT NULL
            """).fetchall()
            if new_native_sessions and existing_seg_ids:
                shadowing_aop = db.execute(f"""
                    SELECT DISTINCT tool, session FROM _existing_tokens
                    WHERE source_kind = 'aop'
                      AND (tool, session) IN (
                          SELECT tool, session FROM new_tokens
                          WHERE coalesce(source_kind, 'native') != 'aop'
                            AND NOT ({AOP_STATE_ROOT_FILE})
                            AND session IS NOT NULL)
                """).fetchall()
                if shadowing_aop:
                    # Exclude any session whose AOP row we just tombstoned via state-root.
                    tomb_aop = {
                        (str(t), str(s))
                        for t, s in conn.execute(
                            "SELECT DISTINCT tool, session FROM session_tombstones WHERE kind = 'aop'"
                        )
                    }
                    active_shadow = [(str(t), str(s)) for t, s in shadowing_aop if (str(t), str(s)) not in tomb_aop]
                    if active_shadow:
                        pairs = ", ".join(
                            f"({_sql_literal(t)}, {_sql_literal(s)})" for t, s in active_shadow
                        )
                        db.execute(f"""
                            DELETE FROM new_tokens
                            WHERE coalesce(source_kind, 'native') != 'aop'
                              AND NOT ({AOP_STATE_ROOT_FILE})
                              AND (tool, session) IN ({pairs})
                        """)
                # If a native log arrived for a session whose existing AOP row had an assumed model,
                # compact so the AOP row takes the real model from the native log.
                assumed_hit = db.execute(f"""
                    SELECT 1 FROM _existing_tokens
                    WHERE source_kind = 'aop' AND coalesce(model_assumed, false)
                      AND (tool, session) IN (
                          SELECT tool, session FROM new_tokens
                          WHERE coalesce(source_kind, 'native') != 'aop'
                            AND session IS NOT NULL)
                    LIMIT 1
                """).fetchall()
                if assumed_hit:
                    needs_compaction = True

    # 6. Mark Codex credits (only if new_tokens has Codex limit readings).
    codex_limit_rows = db.execute("""
        SELECT count(*),
               bool_or(quota_limit_reached),
               min(try_cast(timestamp AS TIMESTAMPTZ))::VARCHAR,
               arg_min(source_file, struct_pack(t := try_cast(timestamp AS TIMESTAMPTZ), f := source_file)),
               max(try_cast(timestamp AS TIMESTAMPTZ))::VARCHAR,
               arg_max(source_file, struct_pack(t := try_cast(timestamp AS TIMESTAMPTZ), f := source_file)),
               arg_max(quota_limit_reached, struct_pack(t := try_cast(timestamp AS TIMESTAMPTZ), f := source_file)),
               min(date)
        FROM new_tokens
        WHERE tool = 'Codex' AND quota_limit_reached IS NOT NULL
    """).fetchall()
    codex_limit_bounds = codex_limit_rows[0] if codex_limit_rows else None
    if codex_limit_bounds and codex_limit_bounds[0] > 0:
        with timer.span("mark Codex credits"):
            _, any_new_reached, min_ts, min_sf, max_ts, max_sf, max_reached, min_date = codex_limit_bounds
            meta = token_cache.get_meta(conn)
            prev_ts = meta.get("codex_last_limit_ts")
            prev_sf = meta.get("codex_last_limit_file", "")
            prev_reached = meta.get("codex_last_limit_reached")
            in_order = (
                not existing_seg_ids
                or prev_ts is None
                or (
                    min_ts is not None
                    and (prev_ts == "" or (min_ts, min_sf or "") > (prev_ts, prev_sf))
                )
            )
            if in_order:
                seed = "true" if (prev_reached is None or prev_reached == "1") else "false"
                if any_new_reached:
                    db.execute(f"""
                        UPDATE new_tokens SET billing = marked.billing
                        FROM (
                            SELECT rowid AS id, CASE
                                WHEN quota_limit_reached AND quota_has_credits
                                 AND coalesce(lag(quota_limit_reached) OVER (
                                         ORDER BY try_cast(timestamp AS TIMESTAMPTZ), source_file),
                                     {seed})
                                THEN 'credits' END AS billing
                            FROM new_tokens
                            WHERE tool = 'Codex' AND quota_limit_reached IS NOT NULL
                        ) AS marked
                        WHERE new_tokens.rowid = marked.id
                    """)
                token_cache.set_meta(conn, {
                    "codex_last_limit_ts": "" if max_ts is None else str(max_ts),
                    "codex_last_limit_file": "" if max_sf is None else str(max_sf),
                    "codex_last_limit_reached": "1" if max_reached else "0",
                })
            else:
                # Parallel Codex sessions often finish slightly out of chronological order.
                # Only compact when a reached-limit reading is actually present in or after
                # the new rows' window (otherwise every affected row has billing = NULL).
                date_guard = f"AND date >= {_sql_literal(str(min_date))}" if min_date else ""
                ts_guard = (
                    f"AND try_cast(timestamp AS TIMESTAMPTZ) >= {_sql_literal(str(min_ts))}::TIMESTAMPTZ"
                    if min_ts else ""
                )
                existing_reached = db.execute(f"""
                    SELECT 1 FROM _existing_tokens
                    WHERE tool = 'Codex' AND quota_limit_reached = true
                      {date_guard} {ts_guard}
                    LIMIT 1
                """).fetchall()
                if any_new_reached or existing_reached:
                    needs_compaction = True
                elif max_ts is not None and (prev_ts is None or prev_ts == "" or (max_ts, max_sf or "") > (prev_ts, prev_sf)):
                    token_cache.set_meta(conn, {
                        "codex_last_limit_ts": str(max_ts),
                        "codex_last_limit_file": "" if max_sf is None else str(max_sf),
                        "codex_last_limit_reached": "1" if max_reached else "0",
                    })

    return needs_compaction


def _expose_cache_views(db: duckdb.DuckDBPyConnection, conn: sqlite3.Connection) -> None:
    token_cache.expose_tokens_view(db, conn, CACHE_DIR, "_tokens_base")
    db.execute("CREATE OR REPLACE TEMP VIEW tokens AS SELECT * FROM _tokens_base")


def _load_tokens(db: duckdb.DuckDBPyConnection, refresh: bool, timer: DebugTimer) -> None:
    db_exists = token_cache.cache_db_path(CACHE_DIR).exists()
    conn: sqlite3.Connection | None = None
    legacy_rebuild_needed = False

    if db_exists:
        conn = token_cache.open_cache_db(CACHE_DIR)
        meta_map = token_cache.get_meta(conn)
        if meta_map.get("cache_format") != str(token_cache.CACHE_FORMAT_VERSION):
            legacy_rebuild_needed = True
    elif CACHE_FILE.exists():
        legacy_meta = _load_legacy_cache_meta()
        if (not refresh and legacy_meta is not None
                and legacy_meta[0] == CACHE_SCHEMA_VERSION):
            conn = _migrate_legacy_cache(db, legacy_meta, timer)
        else:
            conn = token_cache.open_cache_db(CACHE_DIR)
            legacy_rebuild_needed = True
            if legacy_meta is None:
                timer.note("cache metadata missing or invalid; rebuilding")
            elif legacy_meta[0] != CACHE_SCHEMA_VERSION:
                timer.note(
                    f"cache metadata version {legacy_meta[0]} != {CACHE_SCHEMA_VERSION}; rebuilding"
                )
    else:
        conn = token_cache.open_cache_db(CACHE_DIR)
        legacy_rebuild_needed = True
        timer.note(f"cache missing: {CACHE_FILE}")

    try:
        meta_map = token_cache.get_meta(conn)
        schema_ok = meta_map.get("schema_version") == str(CACHE_SCHEMA_VERSION)
        has_segments = bool(token_cache.active_segments(conn))
        # Also treat a valid empty cache (0 rows, schema_ok) as valid, not needing rebuild.
        cache_valid = (not legacy_rebuild_needed) and schema_ok and ("schema_version" in meta_map)

        def full_rebuild(detail: str = "") -> None:
            # Expose existing active segments (if any) BEFORE rebuilding so vanished rows survive!
            vanished_view: str | None = None
            if has_segments:
                token_cache.expose_tokens_view(db, conn, CACHE_DIR, "_prev_tokens_for_carryover")
                vanished_view = "_prev_tokens_for_carryover"

            files, dir_count, scan_seconds = scan_source_files()
            timer.record("scan source mtimes", scan_seconds,
                         f"{len(files)} files in {dir_count} dirs")
            with timer.span("read Antigravity metadata"):
                agy_paths = _agy_metadata_paths()
                agy_workspaces = token_cache.refresh_agy_workspaces(conn, agy_paths, write=True)

            # Track previously known files that are now missing.
            prev_non_aop: dict[str, tuple[str, int, int, int]] = {
                str(p): (str(t), int(m), int(s), int(miss))
                for p, t, m, s, miss in conn.execute(
                    "SELECT path, tool, mtime_ns, size, missing FROM source_files"
                )
            }
            prev_aop: dict[str, tuple[str, str, int, int, int, int]] = {
                f"{str(d).rstrip('/')}/{n}": (str(d), str(n), int(m), int(s), int(ino), int(miss))
                for d, n, m, s, ino, miss in conn.execute(
                    "SELECT dir, name, mtime_ns, size, inode, missing FROM aop_files"
                )
            }
            newly_missing_count = (
                sum(1 for p, (_, _, _, miss) in prev_non_aop.items() if not miss and p not in files)
                + sum(1 for p, (_, _, _, _, _, miss) in prev_aop.items() if not miss and p not in files)
            )
            if not prev_non_aop and not prev_aop and CACHE_META_FILE.exists():
                legacy_m = _load_legacy_cache_meta()
                if legacy_m is not None:
                    prev_missing = legacy_m[4]
                    if prev_missing is not None:
                        newly_missing_count = sum(
                            1 for p in legacy_m[1] if p not in files and p not in prev_missing
                        )

            unread = _rebuild_tokens(
                db, files, timer,
                agy_workspaces=agy_workspaces,
                has_agy_metadata=bool(agy_paths),
                vanished_source_view=vanished_view,
            )
            if vanished_view is not None:
                db.execute(f"DROP VIEW {vanished_view}")

            token_cache.ensure_priced_columns(db, "tokens")
            seg_id = token_cache.next_segment_id(conn)
            seg_name = f"base-{seg_id:06d}.parquet"
            seg_path = token_cache.segments_dir_path(CACHE_DIR) / seg_name
            cols = token_cache.select_priced_columns_sql()
            with timer.span("write parquet cache", seg_path.as_posix()):
                row_count = token_cache.write_segment_parquet(
                    db, f"SELECT {cols} FROM tokens", seg_path, sort=True
                )
            token_cache.populate_derived_metadata(db, conn, table="tokens")
            db.execute("DROP TABLE tokens")

            with timer.span("write cache manifest", token_cache.cache_db_path(CACHE_DIR).as_posix()):
                conn.execute("DELETE FROM file_tombstones")
                conn.execute("DELETE FROM message_tombstones")
                conn.execute("DELETE FROM session_tombstones")
                conn.execute("DELETE FROM segments")
                conn.execute(
                    "INSERT INTO segments (id, filename, row_count, is_base) VALUES (?, ?, ?, 1)",
                    (seg_id, seg_name, row_count),
                )
                # Keep missing known files, update present readable files.
                non_aop_upserts = []
                aop_upserts = []
                for path, snap in files.items():
                    if path in unread:
                        continue
                    if snap.tool == AOP_RESULT_TOOL:
                        d, name = _split_aop_path(path)
                        try:
                            ino = os.stat(path).st_ino
                        except OSError:
                            ino = 0
                        aop_upserts.append((d, name, snap.mtime_ns, snap.size, ino, 0))
                    else:
                        non_aop_upserts.append((path, snap.tool, snap.mtime_ns, snap.size, 0))
                if non_aop_upserts:
                    conn.executemany(
                        "INSERT OR REPLACE INTO source_files (path, tool, mtime_ns, size, missing) "
                        "VALUES (?, ?, ?, ?, ?)",
                        non_aop_upserts,
                    )
                if aop_upserts:
                    conn.executemany(
                        "INSERT OR REPLACE INTO aop_files (dir, name, mtime_ns, size, inode, missing) "
                        "VALUES (?, ?, ?, ?, ?, ?)",
                        aop_upserts,
                    )
                # Mark vanished files as missing (preserving their metadata).
                vanished_non_aop = [p for p in prev_non_aop if p not in files]
                if vanished_non_aop:
                    conn.executemany(
                        "UPDATE source_files SET missing = 1 WHERE path = ?",
                        ((p,) for p in vanished_non_aop),
                    )
                vanished_aop = [
                    (prev_aop[p][0], prev_aop[p][1]) for p in prev_aop if p not in files
                ]
                if vanished_aop:
                    conn.executemany(
                        "UPDATE aop_files SET missing = 1 WHERE dir = ? AND name = ?",
                        vanished_aop,
                    )
                # Update dir_stamps for AOP archive dirs.
                conn.execute("DELETE FROM dir_stamps")
                for tool, root, _ in _iter_source_trees():
                    if tool == AOP_RESULT_TOOL:
                        try:
                            st = os.stat(root)
                            conn.execute(
                                "INSERT OR REPLACE INTO dir_stamps (dir, mtime_ns, size) "
                                "VALUES (?, ?, ?)",
                                (root.as_posix().rstrip("/"), st.st_mtime_ns, st.st_size),
                            )
                        except OSError:
                            pass
                positions = _positions_after_full_read(files)
                _write_positions_to_db(conn, positions, replace_all=True)
                token_cache.set_meta(conn, {
                    "cache_format": str(token_cache.CACHE_FORMAT_VERSION),
                    "schema_version": str(CACHE_SCHEMA_VERSION),
                    "pricing_basis": cache_pricing_key(),
                })
                conn.commit()
                token_cache.cleanup_unreferenced_segments(CACHE_DIR, conn)

            _expose_cache_views(db, conn)
            note = (f"{newly_missing_count} files no longer on disk, their rows kept"
                    if newly_missing_count else "")
            full_detail = f"{detail}, {note}" if (detail and note) else (detail or note)
            detail_part = f"{full_detail}; " if full_detail else ""
            print(
                f"  rebuilt cache: {detail_part}{row_count} rows → {token_cache.cache_db_path(CACHE_DIR)}",
                file=sys.stderr,
            )

        if refresh:
            timer.note("cache refresh forced by --refresh")
            full_rebuild("--refresh")
            return

        if not cache_valid:
            if not schema_ok and "schema_version" in meta_map:
                timer.note(
                    f"cache metadata version {meta_map['schema_version']} != {CACHE_SCHEMA_VERSION}; rebuilding"
                )
            full_rebuild()
            return

        # Fast incremental path on valid cache.sqlite3!
        cached_basis = meta_map.get("pricing_basis", "")
        reprice = cached_basis != cache_pricing_key()
        cached_workspaces = {
            str(s): None if w is None else str(w)
            for s, w in conn.execute("SELECT session, workspace_path FROM agy_workspaces")
        }

        monkeypatched_scan = scan_source_files is not _DEFAULT_SCAN_SOURCE_FILES
        if monkeypatched_scan:
            scanned, dir_count, scan_seconds = scan_source_files()
            timer.record("scan source mtimes", scan_seconds,
                         f"{len(scanned)} files in {dir_count} dirs")
            non_aop_current = {p: s for p, s in scanned.items() if s.tool != AOP_RESULT_TOOL}
            aop_scanned = {p: s for p, s in scanned.items() if s.tool == AOP_RESULT_TOOL}
            cached_non_aop = {
                str(p): (SourceSnapshot(str(t), int(m), int(sz)), int(miss))
                for p, t, m, sz, miss in conn.execute(
                    "SELECT path, tool, mtime_ns, size, missing FROM source_files"
                )
            }
            cached_aop = {
                f"{str(d).rstrip('/')}/{n}": (SourceSnapshot(AOP_RESULT_TOOL, int(m), int(sz)), int(miss))
                for d, n, m, sz, miss in conn.execute(
                    "SELECT dir, name, mtime_ns, size, missing FROM aop_files"
                )
            }
            aop_changed: dict[str, tuple[SourceSnapshot, int]] = {}
            for p, snap in aop_scanned.items():
                prev = cached_aop.get(p)
                if prev is None or prev[0] != snap:
                    try:
                        ino = os.stat(p).st_ino
                    except OSError:
                        ino = 0
                    aop_changed[p] = (snap, ino)
            non_aop_newly_missing = [
                p for p, (_, miss) in cached_non_aop.items() if not miss and p not in non_aop_current
            ]
            aop_newly_missing = [
                p for p, (_, miss) in cached_aop.items() if not miss and p not in aop_scanned
            ]
            updated_dir_stamps: dict[str, tuple[int, int]] = {}
            total_file_count = len(scanned)
        else:
            (
                non_aop_current,
                aop_changed,
                aop_newly_missing,
                non_aop_newly_missing,
                updated_dir_stamps,
                total_file_count,
                dir_count,
                scan_seconds,
            ) = _scan_sources_incremental(conn)
            timer.record("scan source mtimes", scan_seconds,
                         f"{total_file_count} files in {dir_count} dirs")
            cached_non_aop = {
                str(p): (SourceSnapshot(str(t), int(m), int(sz)), int(miss))
                for p, t, m, sz, miss in conn.execute(
                    "SELECT path, tool, mtime_ns, size, missing FROM source_files"
                )
            }

        with timer.span("read Antigravity metadata"):
            agy_paths = _agy_metadata_paths()
            agy_workspaces = token_cache.refresh_agy_workspaces(conn, agy_paths, write=True)

        changed_files: dict[str, SourceSnapshot] = {}
        for p, snap in non_aop_current.items():
            prev = cached_non_aop.get(p)
            if prev is None or prev[0] != snap:
                changed_files[p] = snap
            elif prev[1] == 1:
                conn.execute("UPDATE source_files SET missing = 0 WHERE path = ?", (p,))

        for p, (snap, _) in aop_changed.items():
            changed_files[p] = snap

        # Antigravity transcripts whose workspace changed in metadata must be re-read.
        if agy_workspaces != cached_workspaces:
            for p in _agy_transcripts_to_reread(non_aop_current, cached_workspaces, agy_workspaces):
                if p in non_aop_current:
                    changed_files[p] = non_aop_current[p]

        newly_missing_count = len(non_aop_newly_missing) + len(aop_newly_missing)

        if not changed_files:
            if reprice:
                if non_aop_newly_missing:
                    conn.executemany(
                        "UPDATE source_files SET missing = 1 WHERE path = ?",
                        ((p,) for p in non_aop_newly_missing),
                    )
                if aop_newly_missing:
                    conn.executemany(
                        "UPDATE aop_files SET missing = 1 WHERE dir = ? AND name = ?",
                        (_split_aop_path(p) for p in aop_newly_missing),
                    )
                if updated_dir_stamps:
                    conn.executemany(
                        "INSERT OR REPLACE INTO dir_stamps (dir, mtime_ns, size) VALUES (?, ?, ?)",
                        ((d, m, sz) for d, (m, sz) in updated_dir_stamps.items()),
                    )
                conn.commit()
                row_count = _compact_cache(db, conn, timer, reprice=True)
                _expose_cache_views(db, conn)
                note = (f"{newly_missing_count} files no longer on disk, their rows kept"
                        if newly_missing_count else "")
                detail = f"{pricing_basis()}, {note}" if note else pricing_basis()
                print(
                    f"  repriced cache: {detail}; {row_count} rows → {token_cache.cache_db_path(CACHE_DIR)}",
                    file=sys.stderr,
                )
                return
            if updated_dir_stamps and not aop_newly_missing:
                conn.executemany(
                    "INSERT OR REPLACE INTO dir_stamps (dir, mtime_ns, size) VALUES (?, ?, ?)",
                    ((d, m, sz) for d, (m, sz) in updated_dir_stamps.items()),
                )
                conn.commit()
            _expose_cache_views(db, conn)
            print("  (cached)", file=sys.stderr)
            timer.note(f"cache hit: {total_file_count} source files unchanged")
            return

        # A changed, already-cached AOP result may no longer shadow its session's native
        # logs, so re-read those native logs whole.
        replaced_aop_paths: list[str] = []
        for p in aop_changed:
            d, name = _split_aop_path(p)
            if conn.execute(
                "SELECT 1 FROM aop_files WHERE dir = ? AND name = ?", (d, name)
            ).fetchone():
                replaced_aop_paths.append(p)
        shadowed: list[str] = []
        if replaced_aop_paths:
            fake_cached = {p: aop_changed[p][0] for p in replaced_aop_paths}
            shadowed = _native_logs_of_aop_sessions(
                {**non_aop_current, **fake_cached}, fake_cached, replaced_aop_paths
            )
            if shadowed:
                timer.note(
                    f"AOP results changed; reading {len(shadowed)} native logs of their "
                    "sessions again"
                )
                conn.executemany(
                    "DELETE FROM read_positions WHERE path = ?", ((p,) for p in shadowed)
                )
                for p in shadowed:
                    if p in non_aop_current:
                        changed_files[p] = non_aop_current[p]

        unread = _unmigrated_aop_results(db, changed_files)
        for p in unread:
            changed_files.pop(p, None)

        existing_seg_ids = [seg.id for seg in token_cache.active_segments(conn)]
        timer.note(
            f"incremental update: {len(changed_files)} changed, "
            f"{newly_missing_count} newly missing and kept"
        )

        # Stage append-only logs and prepare drop_paths.
        logs = {
            p: snap for p, snap in changed_files.items()
            if snap.tool in APPEND_ONLY_TOOLS and not p.endswith(".zst")
        }
        others = {
            p: snap for p, snap in changed_files.items()
            if p not in logs and os.path.exists(p)
        }
        positions = _load_positions_from_db(conn, logs.keys())
        updated_positions: dict[str, ReadPosition] = {}
        removed_positions: list[str] = []

        CACHE_DIR.mkdir(parents=True, exist_ok=True)
        with tempfile.TemporaryDirectory(dir=CACHE_DIR, prefix="new-lines-") as copies:
            staged: dict[str, SourceSnapshot] = {}
            real_paths: dict[str, str] = {}
            from_start: list[str] = []
            with timer.span("copy new log lines", f"{len(logs)} logs"):
                for index, (path, snapshot) in enumerate(sorted(logs.items())):
                    mirror = Path(copies, str(index), path.lstrip("/").replace(":", ""))
                    try:
                        pos, whole = _stage_log(path, snapshot.tool, positions.get(path), mirror)
                    except OSError:
                        removed_positions.append(path)
                        continue
                    updated_positions[path] = pos
                    if whole:
                        from_start.append(path)
                    if mirror.stat().st_size:
                        staged[mirror.as_posix()] = snapshot
                        real_paths[mirror.as_posix()] = path

            previously_cached = set(cached_non_aop) | set(replaced_aop_paths)
            drop_paths = [p for p in (*others, *from_start) if p in previously_cached]
            if drop_paths:
                with timer.span("drop changed rows", f"{len(drop_paths)} files"):
                    if existing_seg_ids:
                        conn.executemany(
                            "INSERT OR IGNORE INTO file_tombstones (segment_id, source_file) "
                            "VALUES (?, ?)",
                            ((sid, p) for sid in existing_seg_ids for p in drop_paths),
                        )

            token_cache.expose_tokens_view(db, conn, CACHE_DIR, "_existing_tokens")
            db.execute(f"CREATE OR REPLACE TEMP TABLE new_tokens ({TOKEN_SCHEMA})")
            token_cache.ensure_priced_columns(db, "new_tokens")
            _append_source_files(
                db,
                {**others, **staged},
                timer,
                real_paths,
                target_table="new_tokens",
                agy_workspaces=agy_workspaces,
                has_agy_metadata=bool(agy_paths),
            )

        needs_global = _apply_incremental_postprocessing(
            db, conn, changed_files, existing_seg_ids, timer
        )
        with timer.span("price rows"):
            price_tokens(db, all_rows=False, table="new_tokens")

        new_count = int(db.execute("SELECT count(*) FROM new_tokens").fetchall()[0][0])
        if new_count > 0:
            seg_id = token_cache.next_segment_id(conn)
            seg_name = f"delta-{seg_id:06d}.parquet"
            seg_path = token_cache.segments_dir_path(CACHE_DIR) / seg_name
            cols = token_cache.select_priced_columns_sql()
            with timer.span("write delta segment", seg_path.as_posix()):
                written = token_cache.write_segment_parquet(
                    db, f"SELECT {cols} FROM new_tokens", seg_path, sort=False
                )
            conn.execute(
                "INSERT INTO segments (id, filename, row_count, is_base) VALUES (?, ?, ?, 0)",
                (seg_id, seg_name, written),
            )
        db.execute("DROP TABLE new_tokens")
        db.execute("DROP VIEW _existing_tokens")

        with timer.span("write cache manifest", token_cache.cache_db_path(CACHE_DIR).as_posix()):
            non_aop_upserts = [
                (p, snap.tool, snap.mtime_ns, snap.size, 0)
                for p, snap in changed_files.items()
                if snap.tool != AOP_RESULT_TOOL
            ]
            if non_aop_upserts:
                conn.executemany(
                    "INSERT OR REPLACE INTO source_files (path, tool, mtime_ns, size, missing) "
                    "VALUES (?, ?, ?, ?, ?)",
                    non_aop_upserts,
                )
            aop_upserts = [
                (*_split_aop_path(p), snap.mtime_ns, snap.size, aop_changed[p][1], 0)
                for p, snap in changed_files.items()
                if snap.tool == AOP_RESULT_TOOL and p in aop_changed
            ]
            if aop_upserts:
                conn.executemany(
                    "INSERT OR REPLACE INTO aop_files (dir, name, mtime_ns, size, inode, missing) "
                    "VALUES (?, ?, ?, ?, ?, ?)",
                    aop_upserts,
                )
            if non_aop_newly_missing:
                conn.executemany(
                    "UPDATE source_files SET missing = 1 WHERE path = ?",
                    ((p,) for p in non_aop_newly_missing),
                )
            if aop_newly_missing:
                conn.executemany(
                    "UPDATE aop_files SET missing = 1 WHERE dir = ? AND name = ?",
                    (_split_aop_path(p) for p in aop_newly_missing),
                )
            if updated_dir_stamps:
                conn.executemany(
                    "INSERT OR REPLACE INTO dir_stamps (dir, mtime_ns, size) VALUES (?, ?, ?)",
                    ((d, m, sz) for d, (m, sz) in updated_dir_stamps.items()),
                )
            if removed_positions:
                conn.executemany(
                    "DELETE FROM read_positions WHERE path = ?", ((p,) for p in removed_positions)
                )
            _write_positions_to_db(conn, updated_positions, replace_all=False)
            conn.commit()

        if reprice or needs_global or token_cache.needs_compaction(conn):
            row_count = _compact_cache(db, conn, timer, reprice=reprice)
            _expose_cache_views(db, conn)
        else:
            _expose_cache_views(db, conn)
            if token_cache.total_tombstone_count(conn) == 0:
                row_count = sum(seg.row_count for seg in token_cache.active_segments(conn))
            else:
                row_count = int(db.execute("SELECT count(*) FROM tokens").fetchall()[0][0])

        note = (f"{newly_missing_count} files no longer on disk, their rows kept"
                if newly_missing_count else "")
        detail = f"{len(changed_files)} changed"
        full_detail = f"{detail}, {note}" if note else detail
        print(
            f"  updated cache: {full_detail}; {row_count} rows → {token_cache.cache_db_path(CACHE_DIR)}",
            file=sys.stderr,
        )
    finally:
        conn.close()


SESSION_COST_COLUMNS = (
    "timestamp", "message_id", "model", "execution_type", "input_tokens", "output_tokens",
    "cache_write_tokens", "cache_write_1h_tokens", "cache_read_tokens", "total_tokens",
    "api_cost_usd", "pricing", "source_file")


def _session_sources(session: str) -> dict[str, SourceSnapshot]:
    """The source files that can hold the session whose id is or starts with session, in
    every harness: found by the names harnesses give a session's files, plus Zcode's
    database, which holds every Zcode session."""
    prefix = glob_escape(session)
    patterns = {
        "Claude Code": [f"*/{prefix}*.jsonl", f"*/{prefix}*/subagents/agent-*.jsonl"],
        "Codex": [f"**/rollout-*-{prefix}*.jsonl", f"**/rollout-*-{prefix}*.jsonl.zst"],
        # A Gemini CLI chat's name ends in the first 8 characters of its session id.
        "Gemini": [f"*/chats/session-*-{glob_escape(session[:8])}*.json",
                   f"*/chats/session-*-{glob_escape(session[:8])}*.jsonl"],
        "Agy": [f"{prefix}*/.system_generated/logs/transcript_full.jsonl"],
        MUSE_TOOL: [f"*/*/*/{prefix}*/session.jsonl", f"*/*/*/{prefix}*/subagent/*/session.jsonl"],
        ZCODE_TOOL: ["db.sqlite"],
        OPENCODE_TOOL: ["opencode*.db"],
    }
    roots = {(tool, root) for tool, root, _ in _iter_source_trees() if tool in patterns}
    found: dict[str, SourceSnapshot] = {}
    for tool, root in sorted(roots, key=lambda item: (item[0], str(item[1]))):
        for pattern in patterns[tool]:
            for path in root.glob(pattern):
                if path.is_file() and "agent-acompact-" not in path.name:
                    found[path.as_posix()] = SourceSnapshot(tool, 0, path.stat().st_size)
    return found


def glob_escape(text: str) -> str:
    return re.sub(r"([*?\\[])", r"[\\1]", text)


def _session_costs(session: str, as_json: bool, timer: DebugTimer) -> int:
    """Price one session's responses as the cache does, without scanning or loading it.

    A response a forked or resumed session copied from another is included here, since its
    copy carries this session's id; the full cache counts each copy once across sessions.
    """
    with timer.span("find session files", session):
        files = _session_sources(session)
    db = connect_duckdb()
    _empty_tokens_table(db)
    with timer.span("read session files", f"{len(files)} files"):
        _insert_source_files(db, files)
        db.execute("DELETE FROM tokens WHERE NOT starts_with(coalesce(session, ''), ?)",
                   [session])
        _count_claude_messages_once(db, timer)
    matches = db.execute("SELECT DISTINCT tool, session FROM tokens ORDER BY ALL").fetchall()
    if not matches:
        raise SystemExit(f"error: no session {session!r} with recorded usage")
    if len(matches) > 1:
        listed = ", ".join(f"{tool} {found}" for tool, found in matches[:5])
        raise SystemExit(f"error: {session!r} matches {len(matches)} sessions: {listed}"
                         + (", ..." if len(matches) > 5 else ""))
    (tool, found), = matches
    with timer.span("refresh prices"):
        refresh_prices()
    with timer.span("price rows"):
        price_tokens(db, all_rows=True)
    rows = db.execute(f"SELECT {', '.join(SESSION_COST_COLUMNS)} FROM tokens "
                      "ORDER BY timestamp, message_id").fetchall()
    responses = [dict(zip(SESSION_COST_COLUMNS, row)) for row in rows]
    if as_json:
        print(json.dumps({"session": found, "tool": tool, "pricing_basis": pricing_basis(),
                          "responses": responses}, indent=2))
        return 0
    cost = sum(item["api_cost_usd"] or 0 for item in responses)
    tokens = sum(item["total_tokens"] or 0 for item in responses)
    unpriced = sum(1 for item in responses if item["api_cost_usd"] is None)
    print(f"{tool} {found}: {len(responses)} responses, {tokens:,} tokens, "
          f"${cost:,.2f} at API rates" + (f", {unpriced} unpriced" if unpriced else ""))
    print(f"pricing: {pricing_basis()}, rates in effect when each request ran")
    return 0


def _get_version() -> str:
    try:
        from importlib.metadata import version
        return version("clanker-analytics")
    except Exception:
        return "dev"


def _emit_pace_report(args: argparse.Namespace, report: dict) -> int:
    from clanker_analytics.quota import print_report
    if args.json:
        print(json.dumps(report, indent=2))
    elif report["buckets"]:
        print_report(report, show_model_mix=args.model_mix,
                     show_session_mix=args.session_mix)
    elif report["sample_bucket_count"]:
        print(
            "No active complete pace lookbacks yet. "
            "Keep the quota recorder running or use pace --all-buckets."
        )
        return 1
    else:
        print("No quota samples found. Run clanker-analytics record-quota first.")
        return 1
    return 0


def _run(args: argparse.Namespace, timing: DebugTimer | None = None) -> int:
    timer = timing or DebugTimer(False)

    if args.command == "record-quota":
        from clanker_analytics.quota import QUOTA_PROVIDERS, record_quota
        inserted, errors = record_quota(Path(args.quota_db))
        print(f"Recorded {inserted} new quota samples in {Path(args.quota_db).expanduser()}")
        for error in errors:
            print(f"  warning: {error}", file=sys.stderr)
        return 1 if len(errors) == len(QUOTA_PROVIDERS) else 0

    if args.command == "session-costs":
        return _session_costs(args.session, args.json, timer)

    if args.command == "pace" and args.quota_only:
        from clanker_analytics.quota import DEFAULT_LOOKBACKS, build_report, connect
        lookbacks = args.periods or list(DEFAULT_LOOKBACKS)
        with connect(Path(args.quota_db), read_only=True) as quota_db:
            report = build_report(
                quota_db, None, lookbacks, COST_PER_ROW,
                include_inactive=args.all_buckets, pricing_basis="quota only",
                since=args.since, quota_only=True, windows=args.window, read_only=True,
            )
        return _emit_pace_report(args, report)

    db = connect_duckdb()
    with timer.span("register macros"):
        register_macros(db)
    with timer.span("refresh prices"):
        refresh_prices()
    with timer.span("load tokens"):
        load_tokens(db, args.refresh, timer)
    tokens_source = "_tokens_base"
    if args.prices == "current":
        # Reprice every request from today's price list; the on-disk cache keeps both. The
        # parts by token kind follow, scaled by the same ratio, so they still add up.
        scale = "current_api_cost_usd / nullif(api_cost_usd, 0)"
        replacements = ", ".join([
            *(f"api_{part}_usd * {scale} AS api_{part}_usd"
              for part in (*COST_PARTS, *PROMPT_BOUNDS)),
            "current_api_cost_usd AS api_cost_usd",
        ])
        db.execute(
            f"CREATE OR REPLACE TEMP VIEW _tokens_priced AS "
            f"SELECT * REPLACE ({replacements}) FROM {tokens_source}"
        )
        tokens_source = "_tokens_priced"
        db.execute(f"CREATE OR REPLACE TEMP VIEW tokens AS SELECT * FROM {tokens_source}")
    basis = f"{pricing_basis()}, {PRICE_BASES[args.prices]}"

    if args.command == "pace":
        from clanker_analytics.quota import DEFAULT_LOOKBACKS, build_report, connect
        lookbacks = args.periods or list(DEFAULT_LOOKBACKS)
        with connect(Path(args.quota_db)) as quota_db:
            report = build_report(
                quota_db, db, lookbacks, COST_PER_ROW,
                include_inactive=args.all_buckets, pricing_basis=basis, since=args.since,
                windows=args.window, include_session_mix=args.session_mix,
                include_history=args.json and not args.no_history,
            )
        return _emit_pace_report(args, report)

    if args.command == "model-rates":
        from clanker_analytics.model_rates import fit_window, print_breaks, print_fit, print_kinds
        from clanker_analytics.quota import connect
        start, end = (datetime.fromisoformat(value).replace(tzinfo=timezone.utc) if value else None
                      for value in (args.start, args.end))
        with connect(Path(args.quota_db)) as quota_db:
            results = [fit_window(db, quota_db, *window.split(":", 1), start, end, args.points,
                                  kinds=args.kinds, breaks=args.breaks or args.any_cause,
                                  any_cause=args.any_cause)
                       for window in args.window or DEFAULT_RATE_WINDOWS]
        if args.json:
            print(json.dumps(results, indent=2))
        else:
            for result in results:
                print_fit(result)
                if "kinds" in result:
                    print_kinds(result["kinds"])
                if "breaks" in result:
                    print_breaks(result["breaks"])
        return 0

    if args.command == "hourly":
        from clanker_analytics.quota import (
            build_hourly_report, connect, parse_duration, print_hourly_report,
        )
        since_seconds = parse_duration(args.since) if args.since else 7 * 86400
        hours = max(1, (since_seconds + 3599) // 3600)
        with timer.span("detect plans"):
            plans = plans_for(args)
        with connect(Path(args.quota_db), read_only=True) as quota_db:
            report = build_hourly_report(
                quota_db, db, hours=hours, cost_expression=COST_PER_ROW,
                pricing_basis=basis, plans=plans,
                forced={tool for tool, _ in args.plan},
            )
        if args.json:
            print(json.dumps(report, separators=(",", ":")))
        elif report["plans"]:
            print_hourly_report(report)
        else:
            print("No hourly usage found.")
            return 1
        return 0

    if args.command in ("quota-history", "value"):
        from clanker_analytics.quota import (
            account_labels, build_quota_history, build_value_report, connect, print_quota_history,
            print_value_report,
        )
        with connect(Path(args.quota_db)) as quota_db:
            report = build_quota_history(db, COST_PER_ROW, basis, quota_db)
            labels = account_labels(quota_db)
        if args.command == "value":
            with timer.span("detect plans"):
                plans = plans_for(args)
            report = build_value_report(report, plans, {tool for tool, _ in args.plan}, labels)
            if args.json:
                print(json.dumps(report, indent=2))
            elif report["tools"]:
                print_value_report(report)
            else:
                print("No weekly quota periods with local usage found.")
                return 1
            return 0
        if args.json:
            print(json.dumps(report, indent=2))
        elif report["periods"]:
            print_quota_history(report)
        else:
            print("No quota observations found in local logs or recorded snapshots.")
            return 1
        return 0

    with timer.span("count rows"):
        row_count = db.sql("SELECT count(*) FROM tokens").fetchall()[0][0]
    if row_count == 0:
        print("No data found.")
        return 1

    # Apply tool filter by narrowing the view without copying rows into RAM.
    if args.tool != "all":
        tool_name = SOURCES[args.tool][0]
        with timer.span("filter tool", tool_name):
            db.execute(f"CREATE OR REPLACE TEMP VIEW tokens_all AS SELECT * FROM {tokens_source}")
            if args.tool == "aop":
                predicate = "source_kind = 'aop'"
            else:
                predicate = f"tool = {_sql_literal(tool_name)}"
            db.execute(
                f"CREATE OR REPLACE TEMP VIEW _tokens_tool AS "
                f"SELECT * FROM {tokens_source} WHERE {predicate}"
            )
            tokens_source = "_tokens_tool"
            db.execute(f"CREATE OR REPLACE TEMP VIEW tokens AS SELECT * FROM {tokens_source}")

    if args.command in ("diagnose", "cache", "throughput"):
        from clanker_analytics.diagnose import (
            build_cache_health, build_diagnosis, build_throughput, print_cache_health,
            print_diagnosis, print_throughput,
        )
        now = datetime.now(timezone.utc)
        recent = _since_delta(args.since, now, default="3d" if args.command == "diagnose" else "7d")
        if args.command == "diagnose":
            report = build_diagnosis(db, recent, timedelta(seconds=args.vs or 7 * 86400), now,
                                     limit=min(args.limit, 10))
            report["pricing_basis"] = basis
            print(json.dumps(report, indent=2) if args.json else "", end="")
            if not args.json:
                print_diagnosis(report)
        elif args.command == "throughput":
            report = build_throughput(db, now - recent, now)
            print(json.dumps(report, indent=2) if args.json else "", end="")
            if not args.json:
                print_throughput(report)
        else:
            report = build_cache_health(db, now - recent, limit=min(args.limit, 10))
            report["pricing_basis"] = basis
            print(json.dumps(report, indent=2, default=str) if args.json else "", end="")
            if not args.json:
                print_cache_health(report)
        return 0

    # Views over a period default to the last 7 days; SQL and regime see all history.
    if args.command in ("table", "chart", "share") and not args.since:
        args.since = "7d"
    if args.since:
        with timer.span("filter since", args.since):
            m = re.fullmatch(r'(\d+)([hdw])', args.since)
            if m:
                n, unit = int(m.group(1)), m.group(2)
                interval = {'h': 'HOUR', 'd': 'DAY', 'w': 'WEEK'}[unit]
                predicate = f"date >= (current_date - INTERVAL {n} {interval})::DATE::VARCHAR"
            else:
                predicate = f"date >= '{args.since}'"
            db.execute(
                f"CREATE OR REPLACE TEMP VIEW _tokens_since AS "
                f"SELECT * FROM {tokens_source} WHERE {predicate}"
            )
            tokens_source = "_tokens_since"
            db.execute(f"CREATE OR REPLACE TEMP VIEW tokens AS SELECT * FROM {tokens_source}")

    if args.command == "sql":
        with timer.span("run custom sql"):
            result = db.sql(args.query)
            # Statements such as COPY return no rows to show.
            if result is not None:
                result.show(max_rows=100)
        return 0

    if args.command == "regime":
        from clanker_analytics.regime import detect_and_plot
        path = detect_and_plot(db, args.since, args.tool if args.tool != "all" else None,
                               output=args.output)
        if path:
            print(f"  Card saved to {path}")
        return 0

    if args.command == "table":
        with timer.span("render table", args.by):
            table_view(db, QUERIES[args.by].format(limit=args.limit)).show(max_rows=100)
        print(f"pricing: {basis}")
        return 0

    # chart or share
    with timer.span("import share module"):
        from clanker_analytics.share import generate, copy_and_open
    since = args.since
    with timer.span("detect plans"):
        plans = plans_for(args)
    cost_mode = "monthly" if args.monthly else ("prorated" if args.prorated else "auto")
    with timer.span("generate chart", since):
        path = generate(db, since, plans, cost_mode, output=args.output)
    if not path:
        pass
    elif args.command == "share":
        with timer.span("share card"):
            total_cost = db.sql(f"SELECT sum({COST_PER_ROW}) FROM tokens").fetchall()[0][0]
            sub_cost = sum(c for _, c in plans.values())
            copy_and_open(path, total_cost or 0, since, sub_cost, cost_mode)
    else:
        print(f"  Card saved to {path}")
    return 0


def _since_delta(since: str | None, now: datetime, default: str) -> timedelta:
    """A --since value, either a duration such as 3d or a start date, as a span ending now."""
    from clanker_analytics.quota import parse_duration
    value = since or default
    try:
        return timedelta(seconds=parse_duration(value))
    except ValueError:
        start = datetime.fromisoformat(value)
        return now - (start if start.tzinfo else start.replace(tzinfo=timezone.utc))


# The weekly windows model-rates fits by default.
DEFAULT_RATE_WINDOWS = ("anthropic:1w", "anthropic:Fable:1w", "openai:1w")


# Options that chose a mode before commands existed, and the command each maps to.
LEGACY_MODES = {
    "--record-quota": "record-quota", "--pace": "pace", "--quota-history": "quota-history",
    "--sql": "sql", "--regime": "regime", "--table": "table", "--share": "share",
    "--chart": "chart",
}


def _modernize_argv(argv: list[str], commands: set[str]) -> list[str]:
    """Rewrite the option-style interface of 0.4 into a command line, with a warning.

    A bare invocation, or one that starts with options, runs the default table.
    """
    if argv and (argv[0] in commands or argv[0] in ("-h", "--help", "--version")):
        return argv
    modes = [arg for arg in argv if arg in LEGACY_MODES]
    legacy = modes or any(arg in ("--lookback", "--quota-json") for arg in argv)
    command = LEGACY_MODES[modes[0]] if modes else "table"
    rest, periods = [], []
    args = iter(argv)
    for arg in args:
        if arg in LEGACY_MODES:
            if arg == "--sql":
                rest.append(next(args, ""))
        elif arg == "--lookback":
            periods.append(next(args, ""))
        elif arg == "--quota-json":
            rest.append("--json")
        else:
            rest.append(arg)
    modern = [command, *periods, *rest]
    if legacy:
        print(f"warning: options such as {modes[0] if modes else '--lookback'} are deprecated "
              f"and will be removed; run: clanker-analytics {' '.join(modern)}", file=sys.stderr)
    return modern


def main(argv: list[str] | None = None):
    from clanker_analytics.quota import DEFAULT_DB_PATH, parse_duration

    def duration(value: str) -> int:
        try:
            return parse_duration(value)
        except ValueError as error:
            raise argparse.ArgumentTypeError(str(error)) from error

    def date_time(value: str) -> datetime:
        try:
            moment = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            raise argparse.ArgumentTypeError(
                "time must be a date or ISO date-time, such as 2026-12-25T11:15:00-05:00"
            ) from None
        if moment.tzinfo is None:
            moment = moment.astimezone()
        return moment.astimezone(timezone.utc)

    def plan_setting(value: str) -> tuple[str, tuple[str, float]]:
        key, separator, choice = value.partition("=")
        if not separator:
            raise argparse.ArgumentTypeError("plan must be TOOL=PLAN or TOOL=USD, such as codex=pro_200")
        try:
            return plan_choice(key, choice)
        except ValueError as error:
            raise argparse.ArgumentTypeError(str(error)) from None

    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--prices", choices=list(PRICE_BASES), default="historical",
                        help="Price requests at the rates in effect when they ran "
                             "(historical, default) or at today's rates (current)")
    common.add_argument("--refresh", action="store_true",
                        help="Rebuild the token cache from source files first")
    common.add_argument("--debug-timing", action="store_true",
                        help="Print execution timings and cache decisions to stderr")
    common.add_argument("--profile", action="store_true",
                        help="Print a cProfile summary to stderr")
    usage = argparse.ArgumentParser(add_help=False)
    usage.add_argument("--tool", choices=[*SOURCES, "all"], default="all",
                       help="Which tool to analyze (default: all)")
    usage.add_argument("--since", type=str,
                       help="Only include data since a duration or date, such as 24h, 7d or 2026-03-01")
    quota_db = argparse.ArgumentParser(add_help=False)
    quota_db.add_argument("--quota-db", default=str(DEFAULT_DB_PATH),
                          help=f"Quota history database (default: {DEFAULT_DB_PATH})")
    as_json = argparse.ArgumentParser(add_help=False)
    as_json.add_argument("--json", action="store_true", help="Print the report as JSON")
    limit = argparse.ArgumentParser(add_help=False)
    limit.add_argument("--limit", type=int, default=50, help="Max rows to display (default: 50)")
    output = argparse.ArgumentParser(add_help=False)
    output.add_argument("-o", "--output", type=lambda value: Path(value).expanduser(),
                        metavar="PATH",
                        help="Where to save the PNG (default: in ~/.cache/clanker-analytics/)")
    plans = argparse.ArgumentParser(add_help=False)
    plans.add_argument("--plan", action="append", type=plan_setting, default=[],
                       metavar="TOOL=PLAN|USD",
                       help="Subscription plan for this run, as a model-prices plan id such as "
                            "codex=pro_200 or a monthly price such as zcode=18; overrides "
                            "the [plans] table in ~/.config/clanker-analytics/config.toml")

    parser = argparse.ArgumentParser(
        description="AI coding tool token analytics. Without a command, runs table.")
    parser.add_argument("--version", action="version", version=f"%(prog)s {_get_version()}")
    commands = parser.add_subparsers(dest="command", metavar="COMMAND", required=True)

    def command(name: str, help: str, *parents: argparse.ArgumentParser) -> argparse.ArgumentParser:
        return commands.add_parser(name, help=help, description=help, parents=[common, *parents])

    table = command("table", "Tokens and cost grouped by project, date, model, session or "
                             "execution, over --since (default 7d)", usage, limit)
    table.add_argument("--by", choices=list(QUERIES), default="project",
                       help="Group results by (default: project)")
    for name, help in (("chart", "Save a PNG chart of cost by tool per day, or per week beyond two months, over --since (default 7d)"),
                       ("share", "Save the chart, copy it to the clipboard, and open X to post it")):
        chart = command(name, help, usage, plans, output)
        cost = chart.add_mutually_exclusive_group()
        cost.add_argument("--monthly", action="store_true",
                          help="Show the full monthly subscription cost")
        cost.add_argument("--prorated", action="store_true",
                          help="Show the subscription cost pro-rated to the period")
    command("regime", "Detect and plot changes in the cache hit rate over --since", usage, output)
    sql = command("sql", "Run SQL against the 'tokens' table, over --since if given", usage)
    sql.add_argument("query", help="SQL to run, such as \"SELECT count(*) FROM tokens\"")
    diagnose = command("diagnose", "What changed in the --since period (default 3d) against "
                                   "the --vs period before it", usage, limit, as_json)
    diagnose.add_argument("--vs", type=duration, metavar="DURATION",
                          help="The baseline period before --since (default: 7d)")
    command("cache", "Prompt-cache health over --since (default 7d)", usage, limit, as_json)
    command("throughput", "Output tokens per second by day over --since (default 7d)",
            usage, as_json)
    pace = command("pace", "Compare quota-delta and local token-derived pace", quota_db, as_json)
    pace.add_argument("periods", nargs="*", type=duration, metavar="PERIOD",
                      help="Pace periods such as 3h or 7h (default: the standard set)")
    pace.add_argument("--all-buckets", action="store_true",
                      help="Include quota buckets with no activity in the periods")
    pace.add_argument("--model-mix", action="store_true", help="Include the model mix")
    pace.add_argument("--session-mix", action="store_true",
                      help="Include the project, session, and model mix")
    pace.add_argument("--since", type=date_time, metavar="TIME",
                      help="Add a pace lookback starting at this date or ISO date-time; "
                           "a time without an offset is local time")
    pace.add_argument("--window", action="append", metavar="PROVIDER:BUCKET",
                      help="Only report a recorded window, such as antigravity:Gemini:1w")
    pace.add_argument("--quota-only", action="store_true",
                      help="Use recorded quota only, without scanning or loading token logs")
    pace.add_argument("--no-history", action="store_true",
                      help="Skip completed-period history calibration (faster with --json)")
    command("value", "What each subscription's latest week is worth at API prices",
            quota_db, as_json, plans)
    hourly = command("hourly", "Hourly quota pp, API cost, and subscription cost per featured plan",
                     quota_db, as_json, plans)
    hourly.add_argument("--since", type=str, default="7d", metavar="DURATION",
                        help="Lookback duration such as 24h, 7d, or 30d (default: 7d)")
    command("quota-history", "Audit API-equivalent usage across every observed fixed quota "
                             "period", quota_db, as_json)
    command("record-quota", "Fetch and retain current provider quota percentages", quota_db)
    rates = command("model-rates", "The API value one point of a quota window holds for each "
                                   "model, fitted across the provider's accounts",
                    quota_db, as_json)
    rates.add_argument("--window", action="append", metavar="PROVIDER:BUCKET",
                       help="A recorded window, such as anthropic:1w or anthropic:Fable:1w "
                            "(default: " + ", ".join(DEFAULT_RATE_WINDOWS) + ")")
    rates.add_argument("--points", type=float, default=5,
                       help="Points of rise per sample unit (default: 5)")
    rates.add_argument("--kinds", action="store_true",
                       help="Also value each kind of token, and each model with cache reads "
                            "valued apart, to see whether model values reflect token mix")
    rates.add_argument("--breaks", action="store_true",
                       help="Also find the most likely date the values per point changed, such "
                            "as a cut in the provider's limits, and test it")
    rates.add_argument("--any-cause", action="store_true",
                       help="Like --breaks, but also count a change in value that a shift in "
                            "your own share of cache reads explains")
    rates.add_argument("--from", dest="start", metavar="DATE",
                       help="Fit readings from this UTC date or time")
    rates.add_argument("--to", dest="end", metavar="DATE",
                       help="Fit readings up to this UTC date or time")
    session = command("session-costs", "Each response of one session, in any harness, with "
                                       "its API-equivalent cost, read from that session's "
                                       "files alone", as_json)
    session.add_argument("session", help="The session id, or a unique prefix of it")

    argv = sys.argv[1:] if argv is None else list(argv)
    args = parser.parse_args(_modernize_argv(argv, set(commands.choices)))

    timer = DebugTimer(args.debug_timing)
    profiler = cProfile.Profile() if args.profile else None
    try:
        if profiler:
            profiler.enable()
        return _run(args, timer)
    except duckdb.OutOfMemoryException as error:
        detail = str(error).splitlines()[0]
        sys.exit(f"clanker-analytics: DuckDB ran out of memory under its {memory_limit()} limit "
                 f"({detail}). Set CLANKER_ANALYTICS_MEMORY_LIMIT to a larger limit, such as "
                 "CLANKER_ANALYTICS_MEMORY_LIMIT=12GB.")
    finally:
        if profiler:
            profiler.disable()
            _print_profile(profiler)
        timer.report()


if __name__ == "__main__":
    main()
