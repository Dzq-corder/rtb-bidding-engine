#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
M7 · 竞价明细写入路径的端到端对照（同步单条写 vs 队列+后台批量刷盘）

=====================================================================
为什么要有这个脚本
=====================================================================
「写吞吐 xxx → xxx」是写入路径自身的上界，由 tools/bench_write_throughput.py 负责；
但「本地有界队列 + 单后台线程批量刷盘」真正的工程收益是**把写入从主链路里摘出去**，
这一半只能端到端测：同一份代码只切 rtb.detail.sync-insert 开关，看主链路变快多少。

    同步写（开关 true）  ：主链路每个请求自己执行一次 INSERT，写入延迟计入请求
    队列写（开关 false） ：主链路只做一次 offer()，由后台线程攒 500 条批量落库

=====================================================================
测什么
=====================================================================
1. 主链路延迟 P50 / P90 / P99 / max 与 QPS（这才是 ADX 感知到的东西）
2. bid_log 实际落库条数：队列模式下要等后台线程把残余明细刷完再统计，
   因此法 restql start 到「最后一行落库」的总时长才是明细写入的真实耗时
3. 明细落库吞吐 = 落库条数 / (请求全部返回 + 队列排空的总时间)

=====================================================================
用法（Windows CMD，服务需先以对应开关启动）
=====================================================================
    python tools/bench_detail_path.py --port 8081 --n 5000 --tag "A-同步单条写"
    python tools/bench_detail_path.py --port 8081 --n 5000 --tag "B-队列批量刷盘"
"""

import argparse
import csv
import json
import os
import random
import statistics
import sys
import time
import urllib.request
import urllib.error
from concurrent.futures import ThreadPoolExecutor

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DIM_DICT = os.path.join(ROOT, "data", "dim_dict.csv")
HISTORY = os.path.join(ROOT, "data", "bench_detail_history.csv")

AGES = [19, 23, 27, 29, 33, 38, 43, 48, 55, 62]
GENDERS = [1, 2]

DEFAULT_MYSQL = [
    "docker", "exec", "rtb2-mysql", "mysql", "-uroot", "rtb",
    "--default-character-set=utf8mb4", "-N", "-B", "-e",
]


def load_regions():
    if not os.path.exists(DIM_DICT):
        sys.exit(f"[x] 找不到 {DIM_DICT}")
    codes = []
    with open(DIM_DICT, "r", encoding="utf-8-sig", newline="") as f:
        for row in csv.DictReader(f):
            if row["dim_type"].strip() == "1":
                codes.append(row["dim_value"].strip())
    return codes


def pct(sorted_vals, q):
    if not sorted_vals:
        return 0.0
    n = len(sorted_vals)
    idx = max(1, min(n, int(n * q / 100.0 + 0.999999)))
    return sorted_vals[idx - 1]


def mysql_scalar(sql):
    """在容器里执行一条返回单值的 SQL。依赖本机 docker CLI。"""
    import subprocess
    out = subprocess.run(DEFAULT_MYSQL + [sql], capture_output=True, text=True, timeout=120)
    if out.returncode != 0:
        raise RuntimeError(out.stderr.strip() or "mysql 执行失败")
    return out.stdout.strip()


def one_call(port, payload, timeout_s):
    req = urllib.request.Request(
        f"http://127.0.0.1:{port}/bid",
        data=payload.encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=timeout_s) as resp:
            body = json.loads(resp.read().decode("utf-8"))
        ms = (time.perf_counter() - t0) * 1000.0
        return resp.status, bool((body.get("data") or {}).get("hasAd")), ms
    except urllib.error.HTTPError as e:
        return e.code, False, (time.perf_counter() - t0) * 1000.0
    except Exception:  # noqa: BLE001
        return 0, False, (time.perf_counter() - t0) * 1000.0


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=8081)
    ap.add_argument("--n", type=int, default=5000)
    ap.add_argument("--concurrency", type=int, default=32)
    ap.add_argument("--warmup", type=int, default=50)
    ap.add_argument("--timeout", type=float, default=30.0)
    ap.add_argument("--tag", default="")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--skip-db", action="store_true", help="不查 MySQL，只测链路延迟")
    args = ap.parse_args()

    regions = load_regions()
    rnd = random.Random(args.seed)
    payloads = [json.dumps({
        "slotCode": f"slot-{i % 20:03d}",
        "region": rnd.choice(regions),
        "age": rnd.choice(AGES),
        "gender": rnd.choice(GENDERS),
    }, ensure_ascii=False) for i in range(args.n)]

    for i in range(args.warmup):
        one_call(args.port, payloads[i % args.n], args.timeout)

    base_rows = None
    if not args.skip_db:
        base_rows = int(mysql_scalar("SELECT COALESCE(MAX(id),0) FROM bid_log"))
        time.sleep(1.0)

    lat, results = [], []
    t0 = time.perf_counter()
    with ThreadPoolExecutor(max_workers=args.concurrency) as pool:
        futs = [pool.submit(one_call, args.port, p, args.timeout) for p in payloads]
        for fu in futs:
            results.append(fu.result())
    load_wall = time.perf_counter() - t0
    for _, _, ms in results:
        lat.append(ms)
    lat.sort()

    # ---- 队列模式下后台线程可能还在刷，轮询到行数不再变化为止 ----
    rows_min = None
    total_wall = load_wall
    if not args.skip_db:
        stable = 0
        prev = base_rows
        deadline = time.perf_counter() + 120
        while time.perf_counter() < deadline:
            time.sleep(0.3)
            cur = int(mysql_scalar("SELECT COALESCE(MAX(id),0) FROM bid_log"))
            if cur == prev:
                stable += 1
                if stable >= 3:
                    break
            else:
                stable = 0
                prev = cur
        rows_min = prev
        total_wall = time.perf_counter() - t0

    http_bad = sum(1 for r in results if r[0] != 200)
    written = (rows_min - base_rows) if rows_min is not None else 0

    print("-" * 66)
    print(f"场景标签        : {args.tag or '(未命名)'}")
    print(f"并发/样本       : {args.concurrency} 线程 / {len(results)} 次  (seed={args.seed})")
    print(f"请求全部返回    : {load_wall:.2f}s   QPS ≈ {len(results) / load_wall:.1f}")
    print(f"明细全部落库    : {total_wall:.2f}s   (含队列排空等待)")
    print("-" * 66)
    print(f"HTTP 非 200     : {http_bad}")
    print(f"延迟 ms         : P50={pct(lat, 50):.2f}  P90={pct(lat, 90):.2f}  "
          f"P95={pct(lat, 95):.2f}  P99={pct(lat, 99):.2f}  max={lat[-1]:.2f}  "
          f"mean={statistics.fmean(lat):.2f}")
    if not args.skip_db:
        print(f"bid_log 新增    : {written} 条  (期望 {len(results)} 条)")
        print(f"明细落库吞吐    : {written / total_wall:,.0f} 条/秒")
    print("-" * 66)

    os.makedirs(os.path.dirname(HISTORY), exist_ok=True)
    need_header = not os.path.exists(HISTORY) or os.path.getsize(HISTORY) == 0
    with open(HISTORY, "a", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        if need_header:
            w.writerow(["tag", "total", "qps", "p50_ms", "p90_ms", "p99_ms", "max_ms",
                        "rows_written", "write_tps", "load_wall_s", "total_wall_s"])
        w.writerow([args.tag, len(results), f"{len(results) / load_wall:.1f}",
                    f"{pct(lat, 50):.2f}", f"{pct(lat, 90):.2f}", f"{pct(lat, 99):.2f}",
                    f"{lat[-1]:.2f}", written if written else "",
                    f"{written / total_wall:.0f}" if written else "",
                    f"{load_wall:.2f}", f"{total_wall:.2f}"])
    print(f"已追加到 {os.path.relpath(HISTORY, ROOT)}")


if __name__ == "__main__":
    main()
