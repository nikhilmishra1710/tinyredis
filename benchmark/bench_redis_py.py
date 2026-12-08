import time, statistics
import redis

r = redis.Redis(host="127.0.0.1", port=6399, socket_connect_timeout=10, socket_timeout=10)
print("PING ->", r.ping())

def run(name, fn, n=20000):
    lat = []
    t0 = time.perf_counter()
    for _ in range(n):
        t1 = time.perf_counter()
        fn()
        lat.append((time.perf_counter() - t1) * 1000.0)
    dt = (time.perf_counter() - t0) * 1000.0
    lat.sort()
    p95 = lat[int(len(lat) * 0.95)] if lat else 0.0
    p99 = lat[int(len(lat) * 0.99)] if len(lat) > 1 else 0.0
    print("%-8s ops=%-7d thrpt=%.2f ops/s  mean=%.3fus p50=%.3fus p95=%.3fus p99=%.3fus"
          % (name, n, n / (dt / 1000.0), statistics.mean(lat), lat[len(lat) // 2], p95, p99))

N = 20000
r.set("bench:set", "v")
run("SET", lambda: r.set("bench:set", "v"))
run("GET", lambda: r.get("bench:set"))
run("INCR", lambda: r.execute_command("INCR", "bench:incr"))
r.rpush("bench:l", "v")
run("RPUSH", lambda: r.rpush("bench:l", "v"))
run("ZADD", lambda: r.zadd("bench:z", {"m": 1}))
run("ZSCORE", lambda: r.zscore("bench:z", "m"))
r.hset("bench:h", "f", "v")
run("HSET", lambda: r.hset("bench:h", "f", "v"))
run("HGET", lambda: r.hget("bench:h", "f"))
run("SADD", lambda: r.sadd("bench:s", "m"))
print("BENCH_DONE")
