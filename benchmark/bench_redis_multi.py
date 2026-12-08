import time, statistics
from concurrent.futures import ThreadPoolExecutor
import redis

HOST, PORT = "127.0.0.1", 6399
N_CLIENTS = 8
OPS = 5000

def worker(idx, results):
    r = redis.Redis(host=HOST, port=PORT, socket_connect_timeout=10, socket_timeout=10)
    key = "bench:multi:%d" % idx
    r.set(key, "v")
    lat = []
    t0 = time.perf_counter()
    for _ in range(OPS):
        t1 = time.perf_counter()
        r.set(key, "v%d" % idx)
        lat.append((time.perf_counter() - t1) * 1000.0)
    for _ in range(OPS):
        t1 = time.perf_counter()
        r.get(key)
        lat.append((time.perf_counter() - t1) * 1000.0)
    dt = (time.perf_counter() - t0) * 1000.0
    lat.sort()
    results.append((idx, len(lat), dt, statistics.mean(lat), lat[int(len(lat) * 0.95)], lat[int(len(lat) * 0.99)]))

results = []
with ThreadPoolExecutor(max_workers=N_CLIENTS) as ex:
    futures = [ex.submit(worker, i, results) for i in range(N_CLIENTS)]
    for f in futures:
        f.result()

total_ops = sum(r[1] for r in results)
total_ms = sum(r[2] for r in results)
print("MULTI total_ops=%d thrpt=%.2f ops/s mean_overall=%.4fus" % (total_ops, total_ops / (total_ms / 1000.0), statistics.mean([r[3] for r in results])))
for idx, cnt, dt, mean, p95, p99 in sorted(results):
    print("client %d ops=%d thrpt=%.2f mean=%.4fus p95=%.4fus p99=%.4fus" % (idx, cnt, cnt / (dt / 1000.0), mean, p95, p99))
print("MULTI_DONE")
