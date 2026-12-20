"""压测前预热：16 并发打 400 次同参数请求，不计入统计。

预热目的是让 JIT、Hikari 连接池、Lettuce 连接、MySQL buffer pool 进入稳态，
否则前几十个样本会带着冷启动开销，把 P50 拉偏。

用法：python tools/preheat.py [次数] [并发] [region]
"""

import concurrent.futures as cf
import json
import sys
import time
import urllib.request

TOTAL = int(sys.argv[1]) if len(sys.argv) > 1 else 400
CONC = int(sys.argv[2]) if len(sys.argv) > 2 else 16
REGION = sys.argv[3] if len(sys.argv) > 3 else "110120"

URL = "http://127.0.0.1:18080/bid"
BODY = json.dumps(
    {"slotCode": "slot-001", "region": REGION, "age": 33, "gender": 1}
).encode()


def one(_):
    req = urllib.request.Request(
        URL, data=BODY, headers={"Content-Type": "application/json"}
    )
    with urllib.request.urlopen(req, timeout=15) as r:
        return r.status


if __name__ == "__main__":
    t0 = time.time()
    with cf.ThreadPoolExecutor(CONC) as ex:
        codes = list(ex.map(one, range(TOTAL)))
    ok = sum(1 for c in codes if c == 200)
    print(f"preheat: {ok}/{TOTAL} ok, {time.time() - t0:.1f}s")
