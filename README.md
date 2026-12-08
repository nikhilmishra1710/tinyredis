# C++ Redis Clone

A Redis-compatible server implemented in C++23, focused on protocol fidelity
and in-memory data structures, with persistence, replication and pub/sub.

## Overview

Implements an in-memory Redis-style server supporting core data structures,
TTL/expiry, RDB persistence, replication, pub/sub and blocking commands, all
driven by an event loop and a RESP codec.

## Architecture

```mermaid
flowchart TD
    Client["Client / Redis CLI"] -->|"RESP commands"| Server["RedisServer<br/>event loop + connection handling"]
    Server --> Dispatch["Command Dispatch<br/>execute_command"]
    Dispatch --> Store["RedisStore<br/>typed values + expiry + snapshot"]
    Dispatch --> Persist["RedisPersistence<br/>SAVE / BGSAVE"]
    Dispatch --> Repl["ReplicationManager"]
    Dispatch --> PubSub["PubSubManager"]
    Store --> Values["Data Types<br/>strings, lists, hashes, sets, sorted sets, streams, geo"]
    Persist --> Values
```

- `src/main.cpp` — entry point wiring together server, store, persistence,
  replication and pub/sub.
- `src/redisServer.cpp` — event loop, client connection handling and command
  dispatch (`execute_command`).
- `src/redisStore.cpp` — in-memory data store with typed values (strings, lists,
  hashes, sets, sorted sets, streams, geo) guarded by mutexes, plus expiry
  tracking and dataset snapshotting.
- `src/redisPersistence.cpp` — RDB persistence (save/load dataset; wired to
  `SAVE` / `BGSAVE`).
- `src/replicationManager.cpp` — master/replica replication (`SLAVEOF`,
  `PSYNC`, `REPLCONF`, `WAIT`).
- `src/pubSubManager.cpp` — pub/sub (`SUBSCRIBE`, `PUBLISH`).
- `src/respParser.cpp` — RESP encode/decode helpers.
- `src/geoHelper.cpp` — geo coordinate encode/decode (geohash) and Haversine
  distance.
- `src/redisValue.cpp`, `src/utils.cpp` — value implementations and utilities.

## Running locally

1. Ensure you have `cmake` installed locally
2. Run `./your_program.sh` to run your Redis server, which is implemented in
   `src/main.cpp`.

## Testing

- Unit tests: `./build/tests/unit_tests`
- Integration tests: `./build/tests/integration_tests`
