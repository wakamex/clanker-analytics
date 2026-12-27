"""Persistent SQLite manifest and immutable Parquet segment cache for token rows.

Token rows live in ZSTD-compressed Parquet segments under `<CACHE_DIR>/segments/`, and
source file metadata, read positions, directory stamps, Antigravity workspaces, and
segment tombstones live in `<CACHE_DIR>/cache.sqlite3` (WAL mode, 32 KB pages).

Incremental updates write only the newly parsed rows into a small delta segment and
record tombstones for replaced files or deduplicated rows, rather than loading and
rewriting the whole cache. Loose deltas compact automatically into a sorted base
segment once they cross a size or count threshold. Queries read through a zero-copy
DuckDB TEMP VIEW over the active Parquet segments.
"""

from __future__ import annotations

from dataclasses import dataclass
import json
import os
from pathlib import Path
import re
import sqlite3
from typing import Any, Iterable

import duckdb

CACHE_FORMAT_VERSION = 2
CACHE_DB_NAME = "cache.sqlite3"
SEGMENTS_DIR_NAME = "segments"

# Compact loose delta segments into a fresh sorted base segment once any of these
# thresholds is reached.
COMPACT_MAX_DELTAS = 16
COMPACT_MAX_DELTA_ROWS = 50_000
COMPACT_MAX_TOMBSTONES = 1_000
BASE_ROW_GROUP_SIZE = 100_000

# Directories with more than this many cached AOP result files use dir-mtime + inode
# fast scanning instead of stat'ing every file on each run. Smaller directories (including
# tests and in-place edits) stat every entry directly in milliseconds.
AOP_FAST_SCAN_THRESHOLD = 5_000

AOP_STATE_ROOT_FILE = "replace(source_file, '\\', '/') LIKE '%/.aop/provider-state/%'"

PRICED_TOKEN_COLUMNS: tuple[tuple[str, str], ...] = (
    ("tool", "VARCHAR"),
    ("project", "VARCHAR"),
    ("session", "VARCHAR"),
    ("date", "VARCHAR"),
    ("model", "VARCHAR"),
    ("input_tokens", "INTEGER"),
    ("output_tokens", "INTEGER"),
    ("cache_write_tokens", "INTEGER"),
    ("cache_read_tokens", "INTEGER"),
    ("cache_write_1h_tokens", "INTEGER"),
    ("total_tokens", "BIGINT"),
    ("execution_type", "VARCHAR"),
    ("project_path", "VARCHAR"),
    ("token_count_type", "VARCHAR"),
    ("turn_count", "INTEGER"),
    ("retained_tokens", "BIGINT"),
    ("source_kind", "VARCHAR"),
    ("cost_usd", "DOUBLE"),
    ("source_file", "VARCHAR"),
    ("timestamp", "VARCHAR"),
    ("rate_mode", "VARCHAR"),
    ("quota_used_pct", "DOUBLE"),
    ("quota_resets_at", "BIGINT"),
    ("quota_window_minutes", "INTEGER"),
    ("quota_limit_id", "VARCHAR"),
    ("quota_plan", "VARCHAR"),
    ("message_id", "VARCHAR"),
    ("billing", "VARCHAR"),
    ("quota_limit_reached", "BOOLEAN"),
    ("quota_has_credits", "BOOLEAN"),
    ("model_assumed", "BOOLEAN"),
    ("api_cost_usd", "DOUBLE"),
    ("current_api_cost_usd", "DOUBLE"),
    ("pricing", "VARCHAR"),
    ("estimated_from", "VARCHAR"),
    ("api_input_usd", "DOUBLE"),
    ("api_output_usd", "DOUBLE"),
    ("api_cache_read_usd", "DOUBLE"),
    ("api_cache_write_usd", "DOUBLE"),
    ("api_cache_write_1h_usd", "DOUBLE"),
    ("api_prompt_uncached_usd", "DOUBLE"),
    ("api_prompt_read_usd", "DOUBLE"),
)

PRICED_TOKEN_SCHEMA = ", ".join(f"{name} {kind}" for name, kind in PRICED_TOKEN_COLUMNS)

TABLES_SQL = """
CREATE TABLE IF NOT EXISTS meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS dir_stamps (
    dir TEXT PRIMARY KEY,
    mtime_ns INTEGER NOT NULL,
    size INTEGER NOT NULL
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS source_files (
    path TEXT PRIMARY KEY,
    tool TEXT NOT NULL,
    mtime_ns INTEGER NOT NULL,
    size INTEGER NOT NULL,
    missing INTEGER NOT NULL DEFAULT 0
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS aop_files (
    dir TEXT NOT NULL,
    name TEXT NOT NULL,
    mtime_ns INTEGER NOT NULL,
    size INTEGER NOT NULL,
    inode INTEGER NOT NULL,
    missing INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (dir, name)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS read_positions (
    path TEXT PRIMARY KEY,
    offset INTEGER NOT NULL,
    checkpoint TEXT NOT NULL,
    context_json TEXT NOT NULL
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS agy_metadata_files (
    path TEXT PRIMARY KEY,
    mtime_ns INTEGER NOT NULL,
    size INTEGER NOT NULL
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS agy_metadata_entries (
    source_file TEXT NOT NULL,
    session TEXT NOT NULL,
    workspace_path TEXT,
    source_rank INTEGER NOT NULL,
    PRIMARY KEY (source_file, session, source_rank)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS agy_workspaces (
    session TEXT PRIMARY KEY,
    workspace_path TEXT
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS claude_folders (
    folder TEXT PRIMARY KEY,
    launch_dir TEXT NOT NULL,
    project TEXT NOT NULL
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS run_attribution (
    tool TEXT NOT NULL,
    session TEXT NOT NULL,
    project TEXT,
    project_path TEXT,
    execution_type TEXT,
    PRIMARY KEY (tool, session)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS segments (
    id INTEGER PRIMARY KEY,
    filename TEXT NOT NULL,
    row_count INTEGER NOT NULL,
    is_base INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS file_tombstones (
    segment_id INTEGER NOT NULL,
    source_file TEXT NOT NULL,
    PRIMARY KEY (segment_id, source_file)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS message_tombstones (
    segment_id INTEGER NOT NULL,
    source_file TEXT NOT NULL,
    message_id TEXT NOT NULL,
    PRIMARY KEY (segment_id, source_file, message_id)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS session_tombstones (
    segment_id INTEGER NOT NULL,
    tool TEXT NOT NULL,
    session TEXT NOT NULL,
    kind TEXT NOT NULL,
    PRIMARY KEY (segment_id, tool, session, kind)
) WITHOUT ROWID;
"""


@dataclass(frozen=True)
class Segment:
    id: int
    filename: str
    row_count: int
    is_base: bool


def _sql_literal(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"


def cache_db_path(cache_dir: Path) -> Path:
    return cache_dir / CACHE_DB_NAME


def segments_dir_path(cache_dir: Path) -> Path:
    return cache_dir / SEGMENTS_DIR_NAME


def open_cache_db(cache_dir: Path, read_only: bool = False) -> sqlite3.Connection:
    path = cache_db_path(cache_dir)
    if read_only:
        conn = sqlite3.connect(f"{path.as_uri()}?mode=ro", uri=True, timeout=20.0)
        conn.execute("PRAGMA busy_timeout = 20000")
        return conn
    cache_dir.mkdir(parents=True, exist_ok=True)
    segments_dir_path(cache_dir).mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=20.0)
    conn.execute("PRAGMA busy_timeout = 20000")
    conn.execute("PRAGMA page_size = 32768")
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA synchronous = NORMAL")
    conn.executescript(TABLES_SQL)
    return conn


def get_meta(conn: sqlite3.Connection) -> dict[str, str]:
    return dict(conn.execute("SELECT key, value FROM meta").fetchall())


def set_meta(conn: sqlite3.Connection, values: dict[str, str]) -> None:
    conn.executemany(
        "INSERT OR REPLACE INTO meta (key, value) VALUES (?, ?)",
        values.items(),
    )


def active_segments(conn: sqlite3.Connection) -> list[Segment]:
    return [
        Segment(int(row[0]), str(row[1]), int(row[2]), bool(row[3]))
        for row in conn.execute(
            "SELECT id, filename, row_count, is_base FROM segments ORDER BY id"
        ).fetchall()
    ]


def next_segment_id(conn: sqlite3.Connection) -> int:
    row = conn.execute("SELECT value FROM meta WHERE key = 'next_segment_id'").fetchone()
    current = int(row[0]) if row else 1
    conn.execute(
        "INSERT OR REPLACE INTO meta (key, value) VALUES ('next_segment_id', ?)",
        (str(current + 1),),
    )
    return current


def total_tombstone_count(conn: sqlite3.Connection) -> int:
    counts = [
        conn.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
        for table in ("file_tombstones", "message_tombstones", "session_tombstones")
    ]
    return sum(int(c) for c in counts)


def needs_compaction(conn: sqlite3.Connection) -> bool:
    segments = active_segments(conn)
    deltas = [seg for seg in segments if not seg.is_base]
    if len(deltas) >= COMPACT_MAX_DELTAS:
        return True
    if sum(seg.row_count for seg in deltas) >= COMPACT_MAX_DELTA_ROWS:
        return True
    if total_tombstone_count(conn) >= COMPACT_MAX_TOMBSTONES:
        return True
    return False


def write_segment_parquet(
    db: duckdb.DuckDBPyConnection,
    query: str,
    dest: Path,
    *,
    sort: bool = False,
) -> int:
    """Write query results to a ZSTD Parquet segment atomically, returning its row count."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    staged = dest.with_name(dest.name + f".{os.getpid()}.tmp")
    order = " ORDER BY tool, date, timestamp" if sort else ""
    rg = f", ROW_GROUP_SIZE {BASE_ROW_GROUP_SIZE}" if sort else ""
    try:
        db.execute(
            f"COPY (SELECT * FROM ({query}){order}) TO {_sql_literal(staged.as_posix())} "
            f"(FORMAT PARQUET, COMPRESSION ZSTD{rg})"
        )
        row_count = int(
            db.execute(
                f"SELECT count(*) FROM read_parquet({_sql_literal(staged.as_posix())})"
            ).fetchall()[0][0]
        )
        os.replace(staged, dest)
        return row_count
    except BaseException:
        try:
            staged.unlink(missing_ok=True)
        except OSError:
            pass
        raise


def cleanup_unreferenced_segments(cache_dir: Path, conn: sqlite3.Connection) -> None:
    """Delete Parquet files in segments/ that are no longer referenced by `segments`."""
    seg_dir = segments_dir_path(cache_dir)
    if not seg_dir.exists():
        return
    keep = {seg.filename for seg in active_segments(conn)}
    try:
        with os.scandir(seg_dir) as entries:
            for entry in entries:
                if entry.name.endswith(".parquet") and entry.name not in keep:
                    try:
                        os.unlink(entry.path)
                    except OSError:
                        pass
    except OSError:
        pass


def ensure_priced_columns(db: duckdb.DuckDBPyConnection, table: str) -> None:
    """Ensure every column of PRICED_TOKEN_COLUMNS exists on `table`."""
    existing = {row[0] for row in db.execute(f"DESCRIBE {table}").fetchall()}
    for name, kind in PRICED_TOKEN_COLUMNS:
        if name not in existing:
            db.execute(f"ALTER TABLE {table} ADD COLUMN {name} {kind}")


def select_priced_columns_sql(alias: str = "") -> str:
    prefix = f"{alias}." if alias else ""
    return ", ".join(f'{prefix}"{name}"' for name, _ in PRICED_TOKEN_COLUMNS)


def expose_tokens_view(
    db: duckdb.DuckDBPyConnection,
    conn: sqlite3.Connection,
    cache_dir: Path,
    view_name: str = "tokens",
) -> None:
    """Create a zero-copy DuckDB TEMP VIEW over the active Parquet segments + tombstones."""
    segments = active_segments(conn)
    seg_dir = segments_dir_path(cache_dir)
    # Only include segments with files on disk and nonzero rows.
    live: list[tuple[Segment, str]] = []
    for seg in segments:
        path = seg_dir / seg.filename
        if seg.row_count > 0 and path.exists():
            live.append((seg, path.as_posix()))

    if not live:
        nulls = ", ".join(f"NULL::{kind} AS {name}" for name, kind in PRICED_TOKEN_COLUMNS)
        db.execute(f"CREATE OR REPLACE TEMP VIEW {view_name} AS SELECT {nulls} WHERE false")
        return

    file_tombs: dict[int, list[str]] = {}
    for seg_id, sf in conn.execute("SELECT segment_id, source_file FROM file_tombstones"):
        file_tombs.setdefault(int(seg_id), []).append(str(sf))

    msg_tombs: dict[int, list[tuple[str, str]]] = {}
    for seg_id, sf, mid in conn.execute(
        "SELECT segment_id, source_file, message_id FROM message_tombstones"
    ):
        msg_tombs.setdefault(int(seg_id), []).append((str(sf), str(mid)))

    sess_tombs: dict[int, dict[str, list[tuple[str, str]]]] = {}
    for seg_id, tool, session, kind in conn.execute(
        "SELECT segment_id, tool, session, kind FROM session_tombstones"
    ):
        sess_tombs.setdefault(int(seg_id), {}).setdefault(str(kind), []).append(
            (str(tool), str(session))
        )

    clean_paths: list[str] = []
    arms: list[str] = []
    for seg, posix_path in live:
        ft = file_tombs.get(seg.id)
        mt = msg_tombs.get(seg.id)
        st = sess_tombs.get(seg.id)
        if not ft and not mt and not st:
            clean_paths.append(posix_path)
            continue

        clauses: list[str] = []
        if ft:
            if len(ft) <= 200:
                lits = ", ".join(_sql_literal(p) for p in ft)
                clauses.append(f"source_file NOT IN ({lits})")
            else:
                tbl = f"_clanker_ft_{seg.id}"
                lits = ", ".join(_sql_literal(p) for p in ft)
                db.execute(
                    f"CREATE OR REPLACE TEMP TABLE {tbl} AS "
                    f"SELECT unnest([{lits}]::VARCHAR[]) AS path"
                )
                clauses.append(f"source_file NOT IN (SELECT path FROM {tbl})")

        if mt:
            pairs = ", ".join(
                f"({_sql_literal(sf)}, {_sql_literal(mid)})" for sf, mid in mt
            )
            clauses.append(
                f"NOT (tool = 'Claude Code' AND coalesce(source_kind, 'native') = 'native' "
                f"AND (source_file, message_id) IN ({pairs}))"
            )

        if st:
            native_pairs = st.get("native")
            if native_pairs:
                pairs = ", ".join(
                    f"({_sql_literal(t)}, {_sql_literal(s)})" for t, s in native_pairs
                )
                clauses.append(
                    f"NOT (coalesce(source_kind, 'native') != 'aop' "
                    f"AND NOT ({AOP_STATE_ROOT_FILE}) "
                    f"AND (tool, session) IN ({pairs}))"
                )
            aop_pairs = st.get("aop")
            if aop_pairs:
                pairs = ", ".join(
                    f"({_sql_literal(t)}, {_sql_literal(s)})" for t, s in aop_pairs
                )
                clauses.append(
                    f"NOT (source_kind = 'aop' AND (tool, session) IN ({pairs}))"
                )

        where = " AND ".join(clauses)
        arms.append(
            f"SELECT * FROM read_parquet({_sql_literal(posix_path)}, union_by_name=true) "
            f"WHERE {where}"
        )

    if clean_paths:
        if len(clean_paths) == 1:
            src = _sql_literal(clean_paths[0])
        else:
            src = "[" + ", ".join(_sql_literal(p) for p in clean_paths) + "]"
        arms.append(f"SELECT * FROM read_parquet({src}, union_by_name=true)")

    body = " UNION ALL BY NAME ".join(arms)
    db.execute(f"CREATE OR REPLACE TEMP VIEW {view_name} AS {body}")


def _parse_agy_metadata_file(path: str) -> list[tuple[str, str | None, int]]:
    """Parse one Antigravity conversation_metadata.json or last_conversations.json file.

    Returns (session, workspace_path, source_rank) tuples matching _agy_metadata_cte.
    """
    try:
        raw = Path(path).read_text(encoding="utf-8", errors="replace")
        data = json.loads(raw)
    except (OSError, ValueError):
        return []
    if not isinstance(data, dict):
        return []
    entries: list[tuple[str, str | None, int]] = []
    conversations = data.get("conversations")
    if isinstance(conversations, dict):
        values = conversations.values()
    elif isinstance(conversations, list):
        values = conversations
    else:
        values = ()
    for conv in values:
        if not isinstance(conv, dict):
            continue
        summary = conv.get("summary")
        if not isinstance(summary, dict):
            continue
        session = summary.get("ID")
        if not isinstance(session, str) or not session:
            continue
        uris = summary.get("WorkspaceURIs")
        ws: str | None = None
        if isinstance(uris, list) and uris and isinstance(uris[0], str):
            ws = re.sub(r"^file://", "", uris[0])
        entries.append((session, ws, 0))
    for key, value in data.items():
        if isinstance(value, str) and value:
            entries.append((value, str(key), 1))
    return entries


def refresh_agy_workspaces(
    conn: sqlite3.Connection | None,
    metadata_paths: list[str],
    *,
    write: bool = True,
) -> dict[str, str | None]:
    """Return session -> workspace_path from Antigravity metadata files, re-parsing only
    files whose (mtime_ns, size) changed since the last run."""
    if not metadata_paths:
        if conn is not None and write:
            if conn.execute("SELECT 1 FROM agy_metadata_files LIMIT 1").fetchone():
                conn.execute("DELETE FROM agy_metadata_files")
                conn.execute("DELETE FROM agy_metadata_entries")
                conn.execute("DELETE FROM agy_workspaces")
        return {}

    current_stats: dict[str, tuple[int, int]] = {}
    for path in metadata_paths:
        try:
            st = os.stat(path)
            current_stats[path] = (st.st_mtime_ns, st.st_size)
        except OSError:
            continue

    if conn is None:
        all_entries: list[tuple[str, str | None, int]] = []
        for path in current_stats:
            all_entries.extend(_parse_agy_metadata_file(path))
        return _resolve_agy_workspaces(all_entries)

    cached_stats = {
        str(row[0]): (int(row[1]), int(row[2]))
        for row in conn.execute("SELECT path, mtime_ns, size FROM agy_metadata_files")
    }
    if current_stats == cached_stats:
        return {
            str(row[0]): None if row[1] is None else str(row[1])
            for row in conn.execute("SELECT session, workspace_path FROM agy_workspaces")
        }

    removed = [p for p in cached_stats if p not in current_stats]
    changed = [p for p, st in current_stats.items() if cached_stats.get(p) != st]

    if not write:
        # Read-only check: start from cached entries minus removed/changed, plus freshly parsed.
        excluded = set(removed) | set(changed)
        entries: list[tuple[str, str | None, int]] = [
            (str(s), None if w is None else str(w), int(r))
            for sf, s, w, r in conn.execute(
                "SELECT source_file, session, workspace_path, source_rank FROM agy_metadata_entries"
            )
            if str(sf) not in excluded
        ]
        for path in changed:
            entries.extend(_parse_agy_metadata_file(path))
        return _resolve_agy_workspaces(entries)

    for path in removed:
        conn.execute("DELETE FROM agy_metadata_files WHERE path = ?", (path,))
        conn.execute("DELETE FROM agy_metadata_entries WHERE source_file = ?", (path,))

    for path in changed:
        mtime_ns, size = current_stats[path]
        conn.execute(
            "INSERT OR REPLACE INTO agy_metadata_files (path, mtime_ns, size) VALUES (?, ?, ?)",
            (path, mtime_ns, size),
        )
        conn.execute("DELETE FROM agy_metadata_entries WHERE source_file = ?", (path,))
        parsed = _parse_agy_metadata_file(path)
        if parsed:
            # Deduplicate per (source_file, session, source_rank) preferring non-null workspace.
            dedup: dict[tuple[str, int], str | None] = {}
            for session, ws, rank in parsed:
                key = (session, rank)
                if key not in dedup or (dedup[key] is None and ws is not None):
                    dedup[key] = ws
            conn.executemany(
                "INSERT INTO agy_metadata_entries (source_file, session, workspace_path, source_rank) "
                "VALUES (?, ?, ?, ?)",
                ((path, session, ws, rank) for (session, rank), ws in dedup.items()),
            )

    all_rows = [
        (str(s), None if w is None else str(w), int(r))
        for s, w, r in conn.execute(
            "SELECT session, workspace_path, source_rank FROM agy_metadata_entries"
        )
    ]
    resolved = _resolve_agy_workspaces(all_rows)
    conn.execute("DELETE FROM agy_workspaces")
    if resolved:
        conn.executemany(
            "INSERT INTO agy_workspaces (session, workspace_path) VALUES (?, ?)",
            resolved.items(),
        )
    return resolved


def _resolve_agy_workspaces(
    entries: Iterable[tuple[str, str | None, int]],
) -> dict[str, str | None]:
    best: dict[str, tuple[int, int, str | None]] = {}
    for session, ws, rank in entries:
        # Prefer workspace_path IS NOT NULL (0 before 1), then lower source_rank.
        priority = (0 if ws is not None else 1, rank)
        prev = best.get(session)
        if prev is None or priority < (prev[0], prev[1]):
            best[session] = (priority[0], priority[1], ws)
    return {session: item[2] for session, item in best.items()}


def claude_launch_dir(folder: str, cwd: str) -> str | None:
    """The ancestor directory of `cwd` that encodes to Claude project folder `folder`,
    matching `_name_claude_projects`."""
    if not folder or not cwd:
        return None
    parts = cwd.split("/")
    matches: list[str] = []
    for i in range(2, len(parts) + 1):
        prefix = "/".join(parts[:i])
        if re.sub(r"[^a-zA-Z0-9]", "-", prefix) == folder:
            matches.append(prefix)
    return min(matches) if matches else None


def populate_derived_metadata(
    db: duckdb.DuckDBPyConnection,
    conn: sqlite3.Connection,
    table: str = "tokens",
) -> None:
    """Populate `claude_folders`, `run_attribution`, and Codex credit tail metadata from `table`."""
    conn.execute("DELETE FROM claude_folders")
    folder_rows = db.execute(f"""
        WITH requests AS (
            SELECT DISTINCT regexp_extract(source_file, '/projects/([^/]+)/', 1) AS folder,
                   project_path AS cwd
            FROM {table}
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
        SELECT folder, dir, lower(split_part(dir, '/', -1)) FROM launch
    """).fetchall()
    if folder_rows:
        conn.executemany(
            "INSERT OR REPLACE INTO claude_folders (folder, launch_dir, project) VALUES (?, ?, ?)",
            folder_rows,
        )

    conn.execute("DELETE FROM run_attribution")
    attr_rows = db.execute(f"""
        SELECT tool, session, any_value(project), any_value(project_path), any_value(execution_type)
        FROM {table}
        WHERE coalesce(source_kind, 'native') != 'aop' AND {AOP_STATE_ROOT_FILE}
          AND session IS NOT NULL
        GROUP BY tool, session
    """).fetchall()
    if attr_rows:
        conn.executemany(
            "INSERT OR REPLACE INTO run_attribution (tool, session, project, project_path, execution_type) "
            "VALUES (?, ?, ?, ?, ?)",
            attr_rows,
        )

    codex_tail_rows = db.execute(f"""
        SELECT try_cast(timestamp AS TIMESTAMPTZ)::VARCHAR, source_file, quota_limit_reached
        FROM {table}
        WHERE tool = 'Codex' AND quota_limit_reached IS NOT NULL
        ORDER BY try_cast(timestamp AS TIMESTAMPTZ) DESC NULLS LAST, source_file DESC
        LIMIT 1
    """).fetchall()
    codex_tail = codex_tail_rows[0] if codex_tail_rows else None
    if codex_tail:
        set_meta(conn, {
            "codex_last_limit_ts": "" if codex_tail[0] is None else str(codex_tail[0]),
            "codex_last_limit_file": "" if codex_tail[1] is None else str(codex_tail[1]),
            "codex_last_limit_reached": "1" if codex_tail[2] else "0",
        })
    else:
        conn.execute(
            "DELETE FROM meta WHERE key IN "
            "('codex_last_limit_ts', 'codex_last_limit_file', 'codex_last_limit_reached')"
        )
