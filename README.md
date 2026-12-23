# High-Performance Hybrid Storage Message Bus (Linux C11)

A high-performance, cloud-native message bus implemented in native Linux C11, combining the routing and streaming semantics of NATS JetStream, the compact memory representation of Redis, and the memory/disk dual-state separation and concurrency primitives of WiredTiger.

## Key Features
- **Monotonic 64-bit Sequencing:** Loose mode (auto-assigned sequence) and Strict mode (gap rejection via `ERR_SEQ_GAP` with `req_seq` and `max_seq`).
- **4-Stage Ingestion Funnel & In-Place Overwrite:**
  1. Non-zero 128-bit `msg_uuid` validation (`ERR_INVALID_UUID`).
  2. 5-minute creation freshness validation (`msg_tm_create >= server_now - 300s`, `ERR_MSG_EXPIRED`).
  3. 1-hour (3600s) 64-shard `msg_uuid` deduplication window triggering **in-place overwrite** preserving `orig_seq` and notifying consumers via `OP_MSG_UPDATED`.
  4. Strict/Loose sequence enforcement.
- **Dual-Mode Consumption (Push + Pull):** Real-time multicast `OP_PUSH_MSG` combined with rate-limited, paginated `[begin, end]` `OP_PULL_REQ` gap healing (`CATCH_UP` -> `LIVE_PUSH` -> `GAP_HEALING`) and `OP_STATS_NOTIFY` tail silent loss detection.
- **Dual-Priority Frame Multiplexing:** Atomic frame boundaries with high-priority preemption (heartbeats, real-time push, overwrite notifications) over low-priority bulk pull responses.
- **Hybrid Hot/Cold Storage & Crash Recovery:** 64KB bidirectional compact `Hot Batch Frames` + 10-level SkipList, Group-Commit WAL (`APPEND` / `OVERWRITE`), 5-minute post-freeze Reconciliation into immutable `.seg` + `.idx` cold files, torn-write CRC32 truncation, and 1-hour deduplication table rebuild on restart.
- **Server Manager Control Plane:** Dedicated 100ms management thread handling WAL flushing, hot-to-cold reconciliation, 15s session heartbeat timeout eviction, lock-free metric aggregation (`OP_ADMIN_METRICS_REQ`), and yellow/red memory & disk backpressure protection.
- **Dynamic Multi-Stream Management & Observability:** Explicit stream creation (`OP_CREATE_STREAM_REQ`), `mb_cli` admin tool, `mb_bench` multi-threaded benchmark tool, and `mb_exporter` Prometheus HTTP `/metrics` exporter.

## Build & Run
```bash
# 1. Build & test with AddressSanitizer + UBSan
cmake -B build-asan -DSANITIZE=asan && cmake --build build-asan -j
(cd build-asan && ctest --output-on-failure)

# 2. Build Release binaries
cmake -B build-rel -DSANITIZE=none && cmake --build build-rel -j

# 3. Start daemon, create streams, benchmark & monitor
# Default bind is 127.0.0.1. Token comes from MSGBUS_AUTH_TOKEN or ./msgbus_data/auth.token.
# TLS is not enabled in this build; use a local terminator if you need encryption on the wire.
export MSGBUS_AUTH_TOKEN=change-me
./build-rel/msgbusd 9092 ./msgbus_data 127.0.0.1 &
./build-rel/mb_cli create 127.0.0.1 9092 orders.strict strict 2048
./build-rel/mb_bench 127.0.0.1 9092 8 10000 256 10
./build-rel/mb_cli metrics 127.0.0.1 9092
./build-rel/mb_exporter 127.0.0.1 9092 9105 1000 &
curl -s http://127.0.0.1:9105/metrics
```
