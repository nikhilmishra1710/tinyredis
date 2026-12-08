import socket, time, statistics

HOST, PORT = "127.0.0.1", 6399

class Redis:
    def __init__(self, host, port):
        self.sock = socket.create_connection((host, port), timeout=15)
        self.buf = b""
    def _readline(self):
        while b"\r\n" not in self.buf:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise EOFError("eof")
            self.buf += chunk
        line, self.buf = self.buf.split(b"\r\n", 1)
        return line
    def _read(self):
        line = self._readline()
        t = line[:1]
        body = line[1:]
        if t in (b"+", b"-", b":"):
            return (t.decode(), body.decode())
        if t == b"$":
            n = int(body)
            if n == -1:
                return (b"$-1", None)
            while len(self.buf) < n + 2:
                self.buf += self.sock.recv(65536)
            v = self.buf[:n]
            self.buf = self.buf[n + 2:]
            return (b"$", v.decode())
        if t == b"*":
            n = int(body)
            if n == -1:
                return (b"*-1", None)
            out = []
            for _ in range(n):
                out.append(self._read())
            return (b"*", out)
        raise ValueError("bad type %r" % t)
    def cmd(self, *args):
        out = b"*%d\r\n" % len(args)
        for a in args:
            ab = a.encode()
            out += b"$%d\r\n%s\r\n" % (len(ab), ab)
        self.sock.sendall(out)
        return self._read()
    def close(self):
        try:
            self.sock.close()
        except Exception:
            pass

def time_ops(r, name, key, n, op):
    lat = []
    t0 = time.perf_counter()
    for _ in range(n):
        t1 = time.perf_counter()
        r.cmd(*op)
        lat.append((time.perf_counter() - t1) * 1000.0)
    dt = (time.perf_counter() - t0) * 1000.0
    lat.sort()
    p95 = lat[int(len(lat) * 0.95)] if lat else 0.0
    p99 = lat[int(len(lat) * 0.99)] if len(lat) > 1 else 0.0
    return {
        "name": name, "ops": n, "total_ms": dt,
        "ops_per_sec": n / (dt / 1000.0),
        "mean_ms": statistics.mean(lat), "p50_ms": lat[len(lat) // 2],
        "p95_ms": p95, "p99_ms": p99,
    }

def main():
    r = Redis(HOST, PORT)
    print("PING ->", r.cmd("PING"))
    def run(name, key, n, op):
        res = time_ops(r, name, key, n, op)
        print("%-8s ops=%-7d thrpt=%.2f ops/s  mean=%.3fus p50=%.3fus p95=%.3fus p99=%.3fus"
              % (name, res["ops"], res["ops_per_sec"], res["mean_ms"], res["p50_ms"], res["p95_ms"], res["p99_ms"]), flush=True)
    N = 20000
    r.cmd("DEL", "bench:set")
    r.cmd("SET", "bench:set", "v")
    run("SET", "bench:set", N, ("SET", "bench:set", "v"))
    run("GET", "bench:set", N, ("GET", "bench:set"))
    run("INCR", "bench:incr", N, ("INCR", "bench:incr"))
    r.cmd("DEL", "bench:l")
    r.cmd("RPUSH", "bench:l", "v")
    run("RPUSH", "bench:l", N, ("RPUSH", "bench:l", "v"))
    run("ZADD", "bench:z", N, ("ZADD", "bench:z", "1", "m"))
    run("ZSCORE", "bench:z", N, ("ZSCORE", "bench:z", "m"))
    run("HSET", "bench:h", N, ("HSET", "bench:h", "f", "v"))
    run("HGET", "bench:h", N, ("HGET", "bench:h", "f"))
    run("SADD", "bench:s", N, ("SADD", "bench:s", "m"))
    print("BENCH_DONE")
    r.close()

if __name__ == "__main__":
    main()
