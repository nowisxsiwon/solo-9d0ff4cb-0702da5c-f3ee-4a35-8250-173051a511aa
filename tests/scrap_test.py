#!/usr/bin/env python3
"""End-to-end test for the center's scrap (报废) operation.

Runs three real Flask processes (one center, two stations) with three
separate SQLite files, then exercises:

  1. rejecting scraps that touch issued / station-held numbers, with the
     conflicting sub-ranges reported and nothing changed,
  2. scrapping across a recycled pool row and the fresh frontier, splitting
     the pool row so both sides stay available (recycled still goes first),
  3. hole skipping in fresh allocation: a short contiguous remnant in front
     of a scrapped hole is granted as-is, never stranded,
  4. persistence: scrapped ranges are still skipped after a center restart,
  5. concurrency: parallel pulls and scraps serialize on the committed
     inventory (BEGIN IMMEDIATE), with conservation and no-overlap invariants,
  6. the dashboard form (form POST + flash) and the JSON scrap view.
"""
from __future__ import annotations

import atexit
import http.cookiejar as cookiejar
import json
import os
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from urllib import request as urlrequest
from urllib.error import HTTPError
from urllib.parse import urlencode

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PYTHON = os.path.join(ROOT, ".venv", "bin", "python")
APP_DIR = os.path.join(ROOT, "app")

PASS, FAIL = "PASS", "FAIL"
results: list[tuple[str, str, str]] = []
ALL_SERVICES: list["Service"] = []


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def check(name: str, condition: bool, detail: str = "") -> None:
    results.append((PASS if condition else FAIL, name, detail))
    print(f"[{PASS if condition else FAIL}] {name} {detail}")


def http(method: str, url: str, json_body: dict | None = None):
    data = json.dumps(json_body).encode() if json_body is not None else None
    headers = {"Content-Type": "application/json"} if data is not None else {}
    req = urlrequest.Request(url, data=data, method=method, headers=headers)
    try:
        with urlrequest.urlopen(req, timeout=10) as resp:
            raw = resp.read().decode()
            status = resp.status
    except HTTPError as exc:
        raw = exc.read().decode()
        status = exc.code
    try:
        return status, json.loads(raw)
    except json.JSONDecodeError:
        return status, {"_non_json": raw[:200]}


def scrap(center_url: str, first: int, last: int, reason: str = ""):
    return http("POST", f"{center_url}/scrap",
                {"first": first, "last": last, "reason": reason})


def wait_health(url: str, timeout: float = 20) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            with urlrequest.urlopen(url, timeout=2) as resp:
                if resp.status == 200:
                    return
        except Exception:
            time.sleep(0.4)
    raise RuntimeError(f"service never became healthy: {url}")


class Service:
    def __init__(self, name: str, module: str, port: int, env: dict):
        self.name = name
        log = open(os.path.join(env["STATEDIR"], f"{name}.log"), "w")
        self.proc = subprocess.Popen(
            [PYTHON, "-m", module],
            cwd=APP_DIR,
            env={**os.environ, **env, "PORT": str(port)},
            stdout=log,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        self.url = f"http://127.0.0.1:{port}"
        ALL_SERVICES.append(self)

    def stop(self) -> None:
        if self.proc.poll() is None:
            os.killpg(os.getpgid(self.proc.pid), signal.SIGTERM)
            try:
                self.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                os.killpg(os.getpgid(self.proc.pid), signal.SIGKILL)
                self.proc.wait(timeout=5)


def _cleanup_services() -> None:
    for svc in ALL_SERVICES:
        try:
            svc.stop()
        except Exception:  # noqa: BLE001
            pass


atexit.register(_cleanup_services)


def _query(db_path: str, sql: str, params=()):
    conn = sqlite3.connect(db_path)
    try:
        return conn.execute(sql, params).fetchall()
    finally:
        conn.close()


def _covered_by(intervals: list[tuple[int, int]], n: int) -> bool:
    return any(s <= n <= e for s, e in intervals)


def _overlaps(intervals: list[tuple[int, int]], s: int, e: int) -> bool:
    return any(s <= ie and is_ <= e for is_, ie in intervals)


def main() -> int:
    state = tempfile.mkdtemp(prefix="scrap-e2e-")
    try:
        port_c, port_a, port_b = free_port(), free_port(), free_port()
        common_env = {
            "CENTER_DB": os.path.join(state, "center.db"),
            "SEGMENT_SIZE": "10",
            "STATEDIR": state,
            "FLASK_ENV": "testing",
            "STATION_A_URL": f"http://127.0.0.1:{port_a}",
            "STATION_B_URL": f"http://127.0.0.1:{port_b}",
        }
        center = Service("center", "center_app", port_c, common_env)
        env_a = {**common_env, "STATION_ID": "A",
                 "STATION_DB": os.path.join(state, "station_a.db"),
                 "CENTER_URL": center.url}
        env_b = {**common_env, "STATION_ID": "B",
                 "STATION_DB": os.path.join(state, "station_b.db"),
                 "CENTER_URL": center.url}
        station_a = Service("station-a", "station_app", port_a, env_a)
        station_b = Service("station-b", "station_app", port_b, env_b)
        for svc in (center, station_a, station_b):
            wait_health(f"{svc.url}/healthz")
        print(f"services up; state dir: {state}")
        db = common_env["CENTER_DB"]

        def frontier() -> int:
            return int(_query(db, "SELECT value FROM meta "
                              "WHERE key='next_fresh_start'")[0][0])

        def scrapped() -> list[tuple[int, int]]:
            return [(s, e) for s, e in _query(
                db, "SELECT start_no,end_no FROM scrapped_ranges ORDER BY 1")]

        def pool_avail() -> list[tuple[int, int]]:
            return [(s, e) for s, e in _query(
                db, "SELECT start_no,end_no FROM recycled_pool "
                    "WHERE status='available' ORDER BY id")]

        # ---- 1. rejects: issued / station-held numbers ------------------
        http("POST", f"{station_a.url}/pull")
        for _ in range(3):
            status, data = http("POST", f"{station_a.url}/issue")
            assert status == 200, data
        http("POST", f"{station_a.url}/sync")

        status, data = scrap(center.url, 2, 5, "印坏")
        check("含已发出号码的报废被整笔退回 (409)",
              status == 409 and data.get("applied") is False
              and data.get("conflicts"), str(data))
        check("冲突区间标出 2–5",
              data.get("conflicts")
              and data["conflicts"][0]["start"] == 2
              and data["conflicts"][0]["end"] == 5, str(data.get("conflicts")))

        status, data = scrap(center.url, 5, 7)
        check("工位持有中的号报废被退回 (409)",
              status == 409 and "工位持有" in str(data.get("conflicts")),
              str(data.get("conflicts")))

        status, data = scrap(center.url, 10, 5)
        check("首号大于末号被拒绝 (400)", status == 400, str(data))
        status, data = scrap(center.url, 0, 5)
        check("首号小于 1 被拒绝 (400)", status == 400, str(data))

        check("退回后库存零变化：无报废记录、前沿仍是 11、回收池空",
              scrapped() == [] and frontier() == 11 and pool_avail() == [],
              f"scrapped={scrapped()} frontier={frontier()} pool={pool_avail()}")

        # ---- 2. split a recycled pool row, keep both sides ---------------
        status, data = http("POST", f"{station_a.url}/return-tail", {})
        assert status == 200, data
        check("A 归还尾段 4–10 入池", pool_avail() == [(4, 10)],
              str(pool_avail()))

        status, data = scrap(center.url, 5, 6, "印坏")
        check("报废 5–6 生效", status == 200 and data.get("applied") is True,
              str(data))
        check("回收池行拆成 4–4 与 7–10（两侧都留着）",
              pool_avail() == [(4, 4), (7, 10)], str(pool_avail()))
        check("报废区间登记为 (5,6)", scrapped() == [(5, 6)], str(scrapped()))

        # Range spanning a pool row AND the fresh frontier.
        status, data = scrap(center.url, 8, 12)
        check("跨回收池+全新号的报废 8–12 生效", status == 200, str(data))
        check("池剩 4–4、7–7；前沿推进到 13",
              pool_avail() == [(4, 4), (7, 7)] and frontier() == 13,
              f"pool={pool_avail()} frontier={frontier()}")
        check("报废区间 (5,6)、(8,12) 各自独立（7 仍可用）",
              scrapped() == [(5, 6), (8, 12)], str(scrapped()))

        status, data = scrap(center.url, 8, 12)
        check("重复报废同一区间被退回并标 已报废",
              status == 409 and "已报废" in str(data.get("conflicts")),
              str(data.get("conflicts")))

        # ---- 3. recycled still first; fresh grants skip holes ------------
        http("POST", f"{station_b.url}/pull")
        segs = http("GET", f"{station_b.url}/api/overview")[1]["segments"]
        check("工位 B 先领到回收号 4–4",
              segs[-1]["start_no"] == 4 and segs[-1]["end_no"] == 4
              and segs[-1]["source"] == "recycled", str(segs[-1]))
        http("POST", f"{station_b.url}/pull")
        segs = http("GET", f"{station_b.url}/api/overview")[1]["segments"]
        check("再领到回收号 7–7（报废区间另一侧也留着）",
              segs[-1]["start_no"] == 7 and segs[-1]["end_no"] == 7,
              str(segs[-1]))
        http("POST", f"{station_b.url}/pull")
        segs = http("GET", f"{station_b.url}/api/overview")[1]["segments"]
        check("回收池空了才领全新段 13–22（连续、满 10 个）",
              segs[-1]["source"] == "fresh" and segs[-1]["start_no"] == 13
              and segs[-1]["end_no"] == 22, str(segs[-1]))

        status, data = scrap(center.url, 25, 26, "污损")
        check("报废前沿之外的 25–26 生效", status == 200, str(data))
        check("前沿不动（23–24 不能丢）", frontier() == 23, str(frontier()))
        http("POST", f"{station_b.url}/pull")
        segs = http("GET", f"{station_b.url}/api/overview")[1]["segments"]
        check("洞前余量 23–24 作为连续短段发出，不丢号",
              segs[-1]["start_no"] == 23 and segs[-1]["end_no"] == 24,
              str(segs[-1]))
        check("前沿跳过报废洞到 27", frontier() == 27, str(frontier()))
        http("POST", f"{station_b.url}/pull")
        segs = http("GET", f"{station_b.url}/api/overview")[1]["segments"]
        check("洞后正常发全新段 27–36",
              segs[-1]["start_no"] == 27 and segs[-1]["end_no"] == 36,
              str(segs[-1]))

        # Conservation: every number below the frontier is either granted
        # (in some allocation) or scrapped; nothing is lost.
        allocs = [(s, e) for s, e in _query(
            db, "SELECT start_no,end_no FROM allocations")]
        holes = [(n,) for n in range(1, frontier())
                 if not _covered_by(allocs, n) and not _covered_by(scrapped(), n)]
        check("守恒：前沿以下每个号要么已授权要么已报废，无丢失",
              holes == [], f"uncovered={holes[:10]}")

        # ---- 4. restart persistence --------------------------------------
        center.stop()
        center = Service("center", "center_app", port_c, common_env)
        wait_health(f"{center.url}/healthz")
        check("重启后报废区间仍在",
              scrapped() == [(5, 6), (8, 12), (25, 26)], str(scrapped()))
        status, data = scrap(center.url, 25, 26)
        check("重启后重复报废仍被退回（已报废）",
              status == 409 and "已报废" in str(data.get("conflicts")),
              str(data.get("conflicts")))
        http("POST", f"{station_b.url}/pull")
        segs = http("GET", f"{station_b.url}/api/overview")[1]["segments"]
        check("重启后领段继续跳过报废号（37–46）",
              segs[-1]["start_no"] == 37 and segs[-1]["end_no"] == 46,
              str(segs[-1]))

        # ---- 4.5 exact-cover scrap deletes the pool row ------------------
        http("POST", f"{station_a.url}/pull")  # A gets fresh 47..56
        http("POST", f"{station_a.url}/issue")
        http("POST", f"{station_a.url}/issue")
        status, data = http("POST", f"{station_a.url}/return-tail", {})
        assert status == 200, data
        check("A 归还尾段 49–56 入池", pool_avail() == [(49, 56)],
              str(pool_avail()))
        status, data = scrap(center.url, 49, 56, "整段印坏")
        check("报废区间精确等于池行：生效", status == 200, str(data))
        check("池行被整体删除，无残留",
              pool_avail() == [] and scrapped()[-1] == (49, 56),
              f"pool={pool_avail()} scrapped={scrapped()}")
        http("POST", f"{station_a.url}/pull")
        segs = http("GET", f"{station_a.url}/api/overview")[1]["segments"]
        check("下一段是全新 57–66（被报废的 49–56 不再出现）",
              segs[-1]["source"] == "fresh" and segs[-1]["start_no"] == 57
              and segs[-1]["end_no"] == 66, str(segs[-1]))

        # ---- 5. concurrency: pulls and scraps serialize ------------------
        base = frontier()  # 67
        scrap_ranges = [(base + 5, base + 9), (base + 15, base + 19),
                        (base + 25, base + 29), (base + 35, base + 44)]

        def pull(_):
            return http("POST", f"{center.url}/api/internal/segments",
                        {"request_id": f"conc_pull_{_}", "station_id": "C"})

        def do_scrap(rng):
            return scrap(center.url, rng[0], rng[1], "并发压测")

        with ThreadPoolExecutor(max_workers=10) as ex:
            pull_futs = [ex.submit(pull, i) for i in range(6)]
            scrap_futs = [ex.submit(do_scrap, r) for r in scrap_ranges]
            pulled = [f.result() for f in pull_futs]
            scrapped_res = [f.result() for f in scrap_futs]

        check("并发领段全部成功",
              all(s == 200 for s, _ in pulled), str([s for s, _ in pulled]))
        check("并发报废无 500（生效或整笔退回）",
              all(s in (200, 409) for s, _ in scrapped_res),
              str([s for s, _ in scrapped_res]))

        new_segs = [(d["start_no"], d["end_no"]) for s, d in pulled if s == 200]
        new_segs_sorted = sorted(new_segs)
        overlap = any(new_segs_sorted[i][1] >= new_segs_sorted[i + 1][0]
                      for i in range(len(new_segs_sorted) - 1))
        check("并发领到的号段互不重叠", not overlap, str(new_segs_sorted))
        check("领到的号段都不含报废号",
              not any(_overlaps(scrapped(), s, e) for s, e in new_segs),
              f"segs={new_segs_sorted} scrapped={scrapped()}")

        applied = [(d["first"], d["last"]) for s, d in scrapped_res if s == 200]
        check("生效的报废都落在报废区间表里",
              all(_covered_by(scrapped(), s) and _covered_by(scrapped(), e)
                  for s, e in applied), f"applied={applied}")
        rejected = [d for s, d in scrapped_res if s == 409]
        check("被退回的报废都带冲突区间",
              all(d.get("conflicts") for d in rejected), str(rejected))

        # Post-race invariants over the whole inventory.
        avail = pool_avail()
        check("可领回收池与报废区间无交集",
              not any(_overlaps(scrapped(), s, e) for s, e in avail),
              f"pool={avail} scrapped={scrapped()}")
        held = [(s, e) for s, e in _query(
            db, "SELECT start_no,end_no FROM allocations WHERE status='issued'")]
        check("工位在持号段与报废区间无交集",
              not any(_overlaps(scrapped(), s, e) for s, e in held),
              f"held={held}")
        issued_in_scrap = _query(
            db, "SELECT COUNT(*) FROM issued_numbers i WHERE EXISTS ("
                "SELECT 1 FROM scrapped_ranges r "
                "WHERE i.serial_no BETWEEN r.start_no AND r.end_no)")[0][0]
        check("已发号码与报废区间无交集", issued_in_scrap == 0,
              f"count={issued_in_scrap}")
        allocs = [(s, e) for s, e in _query(
            db, "SELECT start_no,end_no FROM allocations")]
        lost = [n for n in range(1, frontier())
                if not _covered_by(allocs, n) and not _covered_by(scrapped(), n)]
        check("并发后守恒：前沿以下无丢失号码", lost == [],
              f"lost={lost[:10]} frontier={frontier()}")

        # ---- 6. dashboard form POST + flash, JSON view -------------------
        # A browser keeps the session cookie across the redirect, so the
        # flash message shows up; urllib needs an explicit cookie jar.
        jar = cookiejar.CookieJar()
        opener = urlrequest.build_opener(
            urlrequest.HTTPCookieProcessor(jar))
        form = urlencode({"first": frontier() + 100, "last": frontier() + 101,
                          "reason": "表单测试"}).encode()
        req = urlrequest.Request(f"{center.url}/scrap", data=form,
                                 method="POST")
        with opener.open(req, timeout=10) as resp:
            html = resp.read().decode()
        check("表单报废后重定向回中心页并显示生效消息",
              resp.status == 200 and "报废生效" in html, f"status={resp.status}")
        status, data = http("GET", f"{center.url}/api/scrap")
        check("JSON 视图列出报废区间与台账",
              status == 200 and len(data["scrapped_ranges"]) >= 4
              and any(r["result"] == "applied" for r in data["scrap_log"]),
              f"ranges={len(data.get('scrapped_ranges', []))}")
        with urlrequest.urlopen(f"{center.url}/", timeout=5) as resp:
            page = resp.read().decode()
        check("中心页含报废表单与报废台账",
              'action="/scrap"' in page and "已报废区间" in page
              and "报废操作台账" in page)
        with urlrequest.urlopen(f"{station_b.url}/", timeout=5) as resp:
            page_b = resp.read().decode()
        check("工位页正常渲染（领段核对余号入口）",
              resp.status == 200 and "本地余号" in page_b)

        for svc in (station_a, station_b, center):
            svc.stop()
    except Exception:
        import traceback
        traceback.print_exc()
        print(f"\n状态目录已保留以便排查: {state}")
        for fname in sorted(os.listdir(state)):
            if fname.endswith(".log"):
                print(f"--- {fname} ---")
                with open(os.path.join(state, fname)) as fh:
                    print("".join(fh.readlines()[-25:]))
        raise
    finally:
        if os.path.isdir(state) and os.environ.get("KEEP_STATE") is None:
            shutil.rmtree(state, ignore_errors=True)

    failed = [r for r in results if r[0] == FAIL]
    print("\n================ 汇总 ================")
    print(f"通过 {len(results) - len(failed)} / {len(results)}")
    for _, name, detail in failed:
        print(f"  失败: {name} {detail}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
