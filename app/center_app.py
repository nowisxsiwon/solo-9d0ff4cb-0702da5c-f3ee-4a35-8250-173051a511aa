"""Issuing center service.

The center owns the global serial sequence. It hands out *segments*
(contiguous number ranges) to work stations and receives returned tail
segments. It never issues individual serial numbers itself.

Database: a single SQLite file private to this process.
"""
from __future__ import annotations

import json
import os
import sqlite3

from flask import (Flask, flash, jsonify, redirect, render_template, request,
                   url_for)

from common import connect, env, json_error, json_ok, new_id, utcnow

SEGMENT_SIZE = int(os.environ.get("SEGMENT_SIZE", "10"))
DB_PATH = env("CENTER_DB", "/data/center.db")

app = Flask(__name__)
# Only used to sign flash messages across the scrap form redirect.
app.secret_key = os.environ.get("FLASK_SECRET", "serial-center-dev-secret")


# --------------------------------------------------------------------------
# Schema
# --------------------------------------------------------------------------
def init_db() -> None:
    conn = connect(DB_PATH)
    try:
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS meta (
                key   TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );

            -- Idempotency ledger for segment-grant requests.
            CREATE TABLE IF NOT EXISTS alloc_requests (
                request_id TEXT PRIMARY KEY,
                station_id TEXT NOT NULL,
                created_at TEXT NOT NULL,
                grant_id   TEXT NOT NULL,
                start_no   INTEGER NOT NULL,
                end_no     INTEGER NOT NULL,
                source     TEXT NOT NULL CHECK (source IN ('fresh','recycled')),
                replayed   INTEGER NOT NULL DEFAULT 0
            );

            -- Every segment ever handed to a station.
            CREATE TABLE IF NOT EXISTS allocations (
                id         INTEGER PRIMARY KEY AUTOINCREMENT,
                grant_id   TEXT NOT NULL UNIQUE,
                station_id TEXT NOT NULL,
                start_no   INTEGER NOT NULL,
                end_no     INTEGER NOT NULL,
                source     TEXT NOT NULL CHECK (source IN ('fresh','recycled')),
                status     TEXT NOT NULL
                           CHECK (status IN ('issued','returned','reallocated')),
                issued_at  TEXT NOT NULL,
                returned_at TEXT
            );

            -- Returned tail segments. Only rows in status 'available' may be
            -- handed out again, and at most once. A second return moves the
            -- segment to 'quarantined', so it can never re-enter the pool.
            CREATE TABLE IF NOT EXISTS recycled_pool (
                id                 INTEGER PRIMARY KEY AUTOINCREMENT,
                grant_id           TEXT NOT NULL,
                origin_station_id  TEXT NOT NULL,
                start_no           INTEGER NOT NULL,
                end_no             INTEGER NOT NULL,
                status             TEXT NOT NULL
                                   CHECK (status IN ('available','allocated','quarantined')),
                returned_at        TEXT NOT NULL,
                allocated_at       TEXT,
                allocated_station  TEXT
            );

            -- Idempotency ledger for return requests (receipts may be lost).
            CREATE TABLE IF NOT EXISTS return_requests (
                request_id TEXT PRIMARY KEY,
                station_id TEXT NOT NULL,
                grant_id   TEXT NOT NULL,
                start_no   INTEGER NOT NULL,
                end_no     INTEGER NOT NULL,
                created_at TEXT NOT NULL,
                result     TEXT NOT NULL
            );

            -- Serial numbers that stations report as actually issued.
            CREATE TABLE IF NOT EXISTS issued_numbers (
                serial_no  INTEGER PRIMARY KEY,
                station_id TEXT NOT NULL,
                grant_id   TEXT NOT NULL,
                issued_at  TEXT NOT NULL
            );

            -- Scrapped (damaged) number ranges, merged into disjoint,
            -- non-adjacent intervals. Persisted so the center keeps
            -- skipping them across restarts.
            CREATE TABLE IF NOT EXISTS scrapped_ranges (
                id         INTEGER PRIMARY KEY AUTOINCREMENT,
                start_no   INTEGER NOT NULL,
                end_no     INTEGER NOT NULL,
                created_at TEXT NOT NULL
            );

            -- Audit ledger of every scrap attempt, applied or rejected.
            CREATE TABLE IF NOT EXISTS scrap_requests (
                id         INTEGER PRIMARY KEY AUTOINCREMENT,
                start_no   INTEGER NOT NULL,
                end_no     INTEGER NOT NULL,
                reason     TEXT NOT NULL DEFAULT '',
                result     TEXT NOT NULL CHECK (result IN ('applied','rejected')),
                conflicts  TEXT,  -- JSON list of conflicting sub-ranges
                created_at TEXT NOT NULL
            );

            -- Simulation switches persisted across restarts.
            CREATE TABLE IF NOT EXISTS sim_flags (
                key   TEXT PRIMARY KEY,
                value INTEGER NOT NULL DEFAULT 0
            );
            """
        )
        conn.execute(
            "INSERT OR IGNORE INTO meta(key, value) VALUES ('next_fresh_start', '1')"
        )
        conn.execute(
            "INSERT OR IGNORE INTO sim_flags(key, value) VALUES ('lose_return_receipt', 0)"
        )
    finally:
        conn.close()


def get_flag(conn: sqlite3.Connection, key: str) -> bool:
    row = conn.execute("SELECT value FROM sim_flags WHERE key=?", (key,)).fetchone()
    return bool(row and row["value"])


def _next_fresh_segment(conn: sqlite3.Connection) -> tuple[int, int]:
    """First contiguous run of fresh (never-allocated, non-scrapped) numbers.

    Scrapped ranges punch permanent holes in the fresh sequence. A usable
    run in front of a hole that is shorter than SEGMENT_SIZE is granted
    as-is (a short but contiguous segment), so numbers on either side of a
    scrapped range are never stranded. The caller must hold BEGIN IMMEDIATE.
    """
    while True:
        start = int(conn.execute(
            "SELECT value FROM meta WHERE key='next_fresh_start'"
        ).fetchone()["value"])
        # First scrapped number at or after the frontier, if any.
        hole = conn.execute(
            "SELECT MIN(MAX(start_no, ?)) AS h FROM scrapped_ranges "
            "WHERE end_no >= ?",
            (start, start),
        ).fetchone()["h"]
        if hole is None or start + SEGMENT_SIZE - 1 < hole:
            end = start + SEGMENT_SIZE - 1
            conn.execute(
                "UPDATE meta SET value=? WHERE key='next_fresh_start'",
                (str(end + 1),),
            )
            return start, end
        hole_end = conn.execute(
            "SELECT end_no FROM scrapped_ranges "
            "WHERE start_no <= ? AND end_no >= ?",
            (hole, hole),
        ).fetchone()["end_no"]
        # The hole is gone from inventory forever: move the frontier past it.
        conn.execute(
            "UPDATE meta SET value=? WHERE key='next_fresh_start'",
            (str(hole_end + 1),),
        )
        if start < hole:
            # Short contiguous remnant before the hole: hand it out now.
            return start, hole - 1


# --------------------------------------------------------------------------
# Internal API used by work stations
# --------------------------------------------------------------------------
@app.post("/api/internal/segments")
def allocate_segment():
    payload = request.get_json(silent=True) or {}
    request_id = payload.get("request_id")
    station_id = payload.get("station_id")
    if not request_id or not station_id:
        return json_error("request_id and station_id are required")

    conn = connect(DB_PATH)
    try:
        # Idempotent replay: a retried pull gets the *same* grant back.
        replay = conn.execute(
            "SELECT * FROM alloc_requests WHERE request_id=?", (request_id,)
        ).fetchone()
        if replay:
            conn.execute(
                "UPDATE alloc_requests SET replayed=1 WHERE request_id=?",
                (request_id,),
            )
            return json_ok(
                {
                    "grant_id": replay["grant_id"],
                    "start_no": replay["start_no"],
                    "end_no": replay["end_no"],
                    "replayed": True,
                }
            )

        conn.execute("BEGIN IMMEDIATE")
        grant_id = new_id("grant")
        now = utcnow()
        source = "fresh"

        # Prefer an available recycled tail, strictly oldest first. A recycled
        # range gets a brand-new grant id for its new owner; the pool row keeps
        # the lineage of the original grant.
        recycled = conn.execute(
            "SELECT * FROM recycled_pool WHERE status='available' "
            "ORDER BY id LIMIT 1"
        ).fetchone()
        if recycled:
            start_no, end_no = recycled["start_no"], recycled["end_no"]
            source = "recycled"
            conn.execute(
                "UPDATE recycled_pool SET status='allocated', allocated_at=?, "
                "allocated_station=? WHERE id=? AND status='available'",
                (now, station_id, recycled["id"]),
            )
        else:
            start_no, end_no = _next_fresh_segment(conn)

        conn.execute(
            "INSERT INTO alloc_requests(request_id, station_id, created_at, "
            "grant_id, start_no, end_no, source) VALUES (?,?,?,?,?,?,?)",
            (request_id, station_id, now, grant_id, start_no, end_no, source),
        )
        conn.execute(
            "INSERT INTO allocations(grant_id, station_id, start_no, end_no, "
            "source, status, issued_at) VALUES (?,?,?,?,?,'issued',?)",
            (grant_id, station_id, start_no, end_no, source, now),
        )
        conn.commit()
        return json_ok(
            {
                "grant_id": grant_id,
                "start_no": start_no,
                "end_no": end_no,
                "source": source,
                "replayed": False,
            }
        )
    except Exception as exc:  # pragma: no cover - defensive rollback
        conn.rollback()
        return json_error(f"allocation failed: {exc}", 500)
    finally:
        conn.close()


@app.post("/api/internal/returns")
def return_segment():
    payload = request.get_json(silent=True) or {}
    request_id = payload.get("request_id")
    station_id = payload.get("station_id")
    grant_id = payload.get("grant_id")
    start_no = payload.get("start_no")
    end_no = payload.get("end_no")
    if not all([request_id, station_id, grant_id, isinstance(start_no, int),
                isinstance(end_no, int)]):
        return json_error("request_id, station_id, grant_id, start_no, end_no required")

    conn = connect(DB_PATH)
    try:
        # Idempotent replay: the retried return receives the original result.
        prior = conn.execute(
            "SELECT result FROM return_requests WHERE request_id=?", (request_id,)
        ).fetchone()
        if prior:
            result = dict(
                ok=True,
                replayed=True,
                grant_id=grant_id,
                start_no=start_no,
                end_no=end_no,
                disposition=prior["result"],
            )
            return _maybe_lose_receipt(conn, result)

        allocation = conn.execute(
            "SELECT * FROM allocations WHERE grant_id=? AND station_id=?",
            (grant_id, station_id),
        ).fetchone()
        if allocation is None:
            return json_error("grant not found for this station", 404)
        if allocation["status"] != "issued":
            # Already returned once. The tail must not enter the pool again.
            conn.execute("BEGIN IMMEDIATE")
            conn.execute(
                "INSERT INTO return_requests(request_id, station_id, grant_id, "
                "start_no, end_no, created_at, result) VALUES (?,?,?,?,?,?,?)",
                (request_id, station_id, grant_id, start_no, end_no,
                 utcnow(), "rejected_double_return"),
            )
            conn.execute(
                "UPDATE recycled_pool SET status='quarantined' "
                "WHERE grant_id=? AND status='allocated'",
                (grant_id,),
            )
            conn.commit()
            return _maybe_lose_receipt(
                conn,
                dict(ok=True, replayed=False, grant_id=grant_id,
                     start_no=start_no, end_no=end_no,
                     disposition="rejected_double_return"),
            )

        # The returned tail is the unused suffix of the station's grant.
        if not (allocation["start_no"] <= start_no <= end_no
                <= allocation["end_no"]):
            return json_error("returned tail is not a suffix of the grant")

        # Guard: numbers already issued can never be taken back.
        used = conn.execute(
            "SELECT COUNT(*) AS c FROM issued_numbers "
            "WHERE station_id=? AND serial_no BETWEEN ? AND ?",
            (station_id, start_no, end_no),
        ).fetchone()["c"]
        if used:
            return json_error(
                f"refused: {used} issued number(s) inside returned tail", 409
            )

        conn.execute("BEGIN IMMEDIATE")
        now = utcnow()
        conn.execute(
            "UPDATE allocations SET status='returned', returned_at=? WHERE grant_id=?",
            (now, grant_id),
        )
        conn.execute(
            "INSERT INTO recycled_pool(grant_id, origin_station_id, start_no, "
            "end_no, status, returned_at) VALUES (?,?,?,?,'available',?)",
            (grant_id, station_id, start_no, end_no, now),
        )
        conn.execute(
            "INSERT INTO return_requests(request_id, station_id, grant_id, "
            "start_no, end_no, created_at, result) VALUES (?,?,?,?,?,?,?)",
            (request_id, station_id, grant_id, start_no, end_no, now,
             "recycled_available"),
        )
        conn.commit()
        return _maybe_lose_receipt(
            conn,
            dict(ok=True, replayed=False, grant_id=grant_id, start_no=start_no,
                 end_no=end_no, disposition="recycled_available"),
        )
    except Exception as exc:  # pragma: no cover
        conn.rollback()
        return json_error(f"return failed: {exc}", 500)
    finally:
        conn.close()


def _maybe_lose_receipt(conn: sqlite3.Connection, result: dict):
    """Fault injection: pretend the response to the station was lost."""
    if get_flag(conn, "lose_return_receipt"):
        response = json_error("simulated lost receipt (center committed the return)",
                              502)
        return response
    return json_ok(result)


@app.post("/api/internal/issued")
def report_issued():
    payload = request.get_json(silent=True) or {}
    station_id = payload.get("station_id")
    numbers = payload.get("numbers") or []
    if not station_id or not isinstance(numbers, list):
        return json_error("station_id and numbers[] required")
    conn = connect(DB_PATH)
    try:
        conn.execute("BEGIN IMMEDIATE")
        accepted, duplicates = 0, 0
        for item in numbers:
            try:
                serial_no = int(item["serial_no"])
                grant_id = item["grant_id"]
                issued_at = item["issued_at"]
            except (KeyError, TypeError, ValueError):
                conn.rollback()
                return json_error("each number needs serial_no, grant_id, issued_at")
            try:
                conn.execute(
                    "INSERT INTO issued_numbers(serial_no, station_id, grant_id, "
                    "issued_at) VALUES (?,?,?,?)",
                    (serial_no, station_id, grant_id, issued_at),
                )
                accepted += 1
            except sqlite3.IntegrityError:
                # Same serial reported twice (or a real global collision): keep
                # the first owner and surface the conflict.
                duplicates += 1
        conn.commit()
        return json_ok({"accepted": accepted, "duplicates": duplicates})
    finally:
        conn.close()


@app.get("/api/internal/station-overview/<station_id>")
def station_overview(station_id: str):
    """Used by the center dashboard to proxy a station's local view."""
    import requests
    base = os.environ.get(f"STATION_{station_id.upper()}_URL")
    if not base:
        return json_error(f"no URL configured for station {station_id}", 502)
    try:
        resp = requests.get(f"{base}/api/overview", timeout=3)
    except requests.RequestException as exc:
        return json_error(f"station unreachable: {exc}", 503)
    if resp.status_code != 200:
        return json_error(f"station returned HTTP {resp.status_code}", 503)
    return json_ok({"station": resp.json()})


# --------------------------------------------------------------------------
# Scrapping damaged number tags (admin operation on the dashboard)
# --------------------------------------------------------------------------
# Upper bound used for the open-ended fresh interval [next_fresh_start, ∞).
_FRESH_INF = 1 << 62


def _available_intervals(conn: sqlite3.Connection) -> list[tuple[int, int]]:
    """Claimable inventory: available recycled rows plus the fresh tail."""
    rows = conn.execute(
        "SELECT start_no, end_no FROM recycled_pool WHERE status='available'"
    ).fetchall()
    intervals = [(r["start_no"], r["end_no"]) for r in rows]
    next_start = int(conn.execute(
        "SELECT value FROM meta WHERE key='next_fresh_start'"
    ).fetchone()["value"])
    intervals.append((next_start, _FRESH_INF))
    return sorted(intervals)


def _uncovered_gaps(first: int, last: int,
                    intervals: list[tuple[int, int]]) -> list[tuple[int, int]]:
    """Sub-ranges of [first, last] not covered by any available interval."""
    gaps: list[tuple[int, int]] = []
    cur = first
    for start, end in intervals:
        if end < cur:
            continue
        if start > last:
            break
        if start > cur:
            gaps.append((cur, min(start - 1, last)))
        cur = max(cur, end + 1)
        if cur > last:
            break
    if cur <= last:
        gaps.append((cur, last))
    return gaps


def _classify_gap(conn: sqlite3.Connection, gstart: int, gend: int) -> str:
    """Human-readable reason why a sub-range is not claimable."""
    if conn.execute(
        "SELECT 1 FROM scrapped_ranges WHERE start_no<=? AND end_no>=? LIMIT 1",
        (gend, gstart),
    ).fetchone():
        return "已报废"
    if conn.execute(
        "SELECT 1 FROM issued_numbers WHERE serial_no BETWEEN ? AND ? LIMIT 1",
        (gstart, gend),
    ).fetchone():
        return "已发出"
    if conn.execute(
        "SELECT 1 FROM allocations WHERE status='issued' "
        "AND start_no<=? AND end_no>=? LIMIT 1",
        (gend, gstart),
    ).fetchone():
        return "工位持有中"
    if conn.execute(
        "SELECT 1 FROM recycled_pool WHERE status<>'available' "
        "AND start_no<=? AND end_no>=? LIMIT 1",
        (gend, gstart),
    ).fetchone():
        return "回收池已分配或隔离"
    return "不在可领库存"


def _apply_scrap_tx(conn: sqlite3.Connection, first: int, last: int) -> None:
    """Remove [first, last] from inventory. Caller holds BEGIN IMMEDIATE and
    has already verified full coverage by available intervals."""
    now = utcnow()
    # 1. Split available recycled rows the range cuts into; both sides of
    #    the scrapped interval stay available.
    rows = conn.execute(
        "SELECT * FROM recycled_pool WHERE status='available' "
        "AND start_no<=? AND end_no>=? ORDER BY id",
        (last, first),
    ).fetchall()
    for row in rows:
        s, e = row["start_no"], row["end_no"]
        left = (s, first - 1) if s < first else None
        right = (last + 1, e) if e > last else None
        if left and right:
            conn.execute("UPDATE recycled_pool SET end_no=? WHERE id=?",
                         (left[1], row["id"]))
            conn.execute(
                "INSERT INTO recycled_pool(grant_id, origin_station_id, "
                "start_no, end_no, status, returned_at) "
                "VALUES (?,?,?,?,'available',?)",
                (row["grant_id"], row["origin_station_id"],
                 right[0], right[1], row["returned_at"]),
            )
        elif left:
            conn.execute("UPDATE recycled_pool SET end_no=? WHERE id=?",
                         (left[1], row["id"]))
        elif right:
            conn.execute("UPDATE recycled_pool SET start_no=? WHERE id=?",
                         (right[0], row["id"]))
        else:
            conn.execute("DELETE FROM recycled_pool WHERE id=?", (row["id"],))

    # 2. Advance the fresh frontier only when the range covers it; a range
    #    further out leaves a hole that allocation skips over, keeping the
    #    numbers before it available.
    next_start = int(conn.execute(
        "SELECT value FROM meta WHERE key='next_fresh_start'"
    ).fetchone()["value"])
    if first <= next_start <= last:
        conn.execute(
            "UPDATE meta SET value=? WHERE key='next_fresh_start'",
            (str(last + 1),),
        )

    # 3. Record the range, merging overlapping/adjacent rows so the skip-set
    #    stays disjoint and non-adjacent.
    adjacent = conn.execute(
        "SELECT * FROM scrapped_ranges WHERE start_no<=? AND end_no>=?",
        (last + 1, first - 1),
    ).fetchall()
    merged_start = min([first] + [a["start_no"] for a in adjacent])
    merged_end = max([last] + [a["end_no"] for a in adjacent])
    for a in adjacent:
        conn.execute("DELETE FROM scrapped_ranges WHERE id=?", (a["id"],))
    conn.execute(
        "INSERT INTO scrapped_ranges(start_no, end_no, created_at) "
        "VALUES (?,?,?)",
        (merged_start, merged_end, now),
    )


@app.post("/scrap")
def scrap_range():
    """Scrap [first, last]: every number must be claimable inventory, i.e.
    an unallocated fresh number or a currently available recycled number.
    The whole batch is applied or the whole batch is rejected with the
    conflicting sub-ranges. Serialized with segment pulls via BEGIN
    IMMEDIATE, so a concurrent operation sees the other's committed state.
    """
    if request.is_json:
        payload = request.get_json(silent=True) or {}
        raw_first, raw_last = payload.get("first"), payload.get("last")
        reason = payload.get("reason") or ""
    else:
        raw_first = request.form.get("first")
        raw_last = request.form.get("last")
        reason = request.form.get("reason") or ""

    def reply(message: str, status: int, applied: bool = False,
              conflicts: list | None = None, extra: dict | None = None):
        if request.is_json:
            body = {"ok": applied, "applied": applied}
            if applied:
                body["message"] = message
            else:
                body["error"] = message
            if conflicts:
                body["conflicts"] = conflicts
            if extra:
                body.update(extra)
            response = jsonify(body)
            response.status_code = status
            return response
        flash(message, "ok" if applied else "error")
        return redirect(url_for("dashboard"))

    try:
        first, last = int(raw_first), int(raw_last)
    except (TypeError, ValueError):
        return reply("首号和末号必须是整数", 400)
    if first < 1 or last < first:
        return reply(f"区间无效：需满足 1 ≤ 首号 ≤ 末号（收到 {first}–{last}）", 400)

    conn = connect(DB_PATH)
    try:
        conn.execute("BEGIN IMMEDIATE")
        gaps = _uncovered_gaps(first, last, _available_intervals(conn))
        now = utcnow()
        if gaps:
            conflicts = [
                {"start": g0, "end": g1,
                 "reason": _classify_gap(conn, g0, g1)}
                for g0, g1 in gaps
            ]
            conn.execute(
                "INSERT INTO scrap_requests(start_no, end_no, reason, result, "
                "conflicts, created_at) VALUES (?,?,?,'rejected',?,?)",
                (first, last, reason,
                 json.dumps(conflicts, ensure_ascii=False), now),
            )
            conn.commit()
            detail = "；".join(
                f"{c['start']}–{c['end']}（{c['reason']}）" for c in conflicts)
            return reply(f"整笔退回：区间含不可领号码 {detail}", 409,
                         conflicts=conflicts)

        _apply_scrap_tx(conn, first, last)
        conn.execute(
            "INSERT INTO scrap_requests(start_no, end_no, reason, result, "
            "conflicts, created_at) VALUES (?,?,?,'applied',NULL,?)",
            (first, last, reason, now),
        )
        conn.commit()
        message = f"报废生效：{first}–{last} 已从库存划除，重启后仍跳过"
        return reply(message, 200, applied=True,
                     extra={"first": first, "last": last})
    except Exception as exc:  # pragma: no cover - defensive rollback
        conn.rollback()
        return reply(f"报废失败：{exc}", 500)
    finally:
        conn.close()


@app.get("/api/scrap")
def scrap_status():
    """JSON view of the scrapped ranges and the scrap ledger."""
    conn = connect(DB_PATH)
    try:
        ranges = [dict(r) for r in conn.execute(
            "SELECT start_no, end_no, created_at FROM scrapped_ranges "
            "ORDER BY start_no").fetchall()]
        log = [dict(r) for r in conn.execute(
            "SELECT * FROM scrap_requests ORDER BY id DESC LIMIT 50"
        ).fetchall()]
    finally:
        conn.close()
    return json_ok({"scrapped_ranges": ranges, "scrap_log": log})


# --------------------------------------------------------------------------
# Dashboard UI
# --------------------------------------------------------------------------
@app.get("/")
def dashboard():
    conn = connect(DB_PATH)
    try:
        next_start = conn.execute(
            "SELECT value FROM meta WHERE key='next_fresh_start'"
        ).fetchone()["value"]
        allocations = conn.execute(
            "SELECT * FROM allocations ORDER BY id"
        ).fetchall()
        pool = conn.execute(
            "SELECT * FROM recycled_pool ORDER BY id"
        ).fetchall()
        returns = conn.execute(
            "SELECT * FROM return_requests ORDER BY created_at DESC, rowid DESC "
            "LIMIT 20"
        ).fetchall()
        issued = conn.execute(
            "SELECT * FROM issued_numbers ORDER BY serial_no"
        ).fetchall()
        scrapped = conn.execute(
            "SELECT * FROM scrapped_ranges ORDER BY start_no"
        ).fetchall()
        scrap_log = []
        for row in conn.execute(
            "SELECT * FROM scrap_requests ORDER BY id DESC LIMIT 50"
        ).fetchall():
            item = dict(row)
            if item["conflicts"]:
                try:
                    parts = json.loads(item["conflicts"])
                    item["conflicts_text"] = "；".join(
                        f"{c['start']}–{c['end']}（{c['reason']}）"
                        for c in parts)
                except ValueError:
                    item["conflicts_text"] = item["conflicts"]
            else:
                item["conflicts_text"] = "—"
            scrap_log.append(item)
        lose_receipt = get_flag(conn, "lose_return_receipt")
    finally:
        conn.close()

    # Proxy station views; offline stations simply show as unreachable.
    import requests
    station_views = {}
    for sid in ("A", "B"):
        base = os.environ.get(f"STATION_{sid}_URL")
        if not base:
            continue
        try:
            r = requests.get(f"{base}/api/overview", timeout=2)
            station_views[sid] = r.json() if r.status_code == 200 else None
        except requests.RequestException:
            station_views[sid] = None

    return render_template(
        "center.html",
        next_start=next_start,
        segment_size=SEGMENT_SIZE,
        allocations=allocations,
        pool=pool,
        returns=returns,
        issued=issued,
        scrapped=scrapped,
        scrap_log=scrap_log,
        lose_receipt=lose_receipt,
        station_views=station_views,
    )


@app.post("/sim/lose-return-receipt/<int:on>")
def sim_lose_receipt(on: int):
    conn = connect(DB_PATH)
    try:
        conn.execute(
            "UPDATE sim_flags SET value=? WHERE key='lose_return_receipt'",
            (1 if on else 0,),
        )
    finally:
        conn.close()
    return redirect(url_for("dashboard"))


@app.get("/healthz")
def healthz():
    return json_ok({"service": "center"})


init_db()


if __name__ == "__main__":
    # threaded=True so concurrent pulls/scraps really overlap; correctness
    # comes from BEGIN IMMEDIATE serialization, not from the server.
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "8000")),
            threaded=True)
