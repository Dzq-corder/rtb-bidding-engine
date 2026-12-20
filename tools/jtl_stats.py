"""从 JMeter JTL 统计吞吐与分位（自己算，不信 Summary 的 Avg）。

吞吐口径：样本数 / (最后一个样本结束时刻 - 第一个样本开始时刻)。
分位口径：排序后第 ceil(n*q) 个（1-based），偏保守。

用法：python tools/jtl_stats.py data/sent_r1.jtl [data/sent_r2.jtl ...]
"""

import csv
import math
import sys


def stats(path):
    rows = []
    with open(path, newline="", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            rows.append((int(r["timeStamp"]), int(r["elapsed"]),
                         r["success"].strip().lower() == "true"))
    if not rows:
        return None
    n = len(rows)
    lat = sorted(r[1] for r in rows)
    t0 = min(r[0] for r in rows)
    t1 = max(r[0] + r[1] for r in rows)
    dur = max((t1 - t0) / 1000.0, 1e-9)

    def pct(q):
        return lat[min(n - 1, max(0, math.ceil(n * q) - 1))]

    return {
        "file": path.split("/")[-1],
        "n": n,
        "err": sum(1 for r in rows if not r[2]) / n,
        "tput": n / dur,
        "avg": sum(lat) / n,
        "p50": pct(0.50),
        "p90": pct(0.90),
        "p95": pct(0.95),
        "p99": pct(0.99),
        "max": lat[-1],
        "over800": sum(1 for x in lat if x > 800) / n,
    }


def main(files):
    print(f"{'file':<16}{'n':>6}{'err':>7}{'tput':>8}{'avg':>8}"
          f"{'p50':>8}{'p90':>8}{'p95':>8}{'p99':>8}{'max':>8}{'>800ms':>8}")
    for p in files:
        s = stats(p)
        if not s:
            print(f"{p}: empty")
            continue
        print(f"{s['file']:<16}{s['n']:>6}{s['err']*100:>6.1f}%{s['tput']:>8.1f}"
              f"{s['avg']:>8}{s['p50']:>8}{s['p90']:>8}{s['p95']:>8}{s['p99']:>8}"
              f"{s['max']:>8}{s['over800']*100:>7.1f}%")


if __name__ == "__main__":
    main(sys.argv[1:])
