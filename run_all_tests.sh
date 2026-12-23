#!/usr/bin/env bash
set -euo pipefail

echo "=== [1/4] Building & Running All 8 Test Suites with AddressSanitizer + UBSan ==="
cmake -B build-asan -DSANITIZE=asan
cmake --build build-asan -j"$(nproc)"
(cd build-asan && ctest --output-on-failure)

echo "=== [2/4] Building & Running Concurrency Tests with ThreadSanitizer ==="
cmake -B build-tsan -DSANITIZE=tsan
cmake --build build-tsan -j"$(nproc)"
(cd build-tsan && ctest -R "test_sprint(0|1|2|3)" --output-on-failure)

echo "=== [3/4] Building Release Binaries (msgbusd, mb_cli, mb_bench, mb_exporter) ==="
cmake -B build-rel -DSANITIZE=none
cmake --build build-rel -j"$(nproc)"

echo "=== [4/4] Running Live Daemon Smoke & Benchmark Check ==="
rm -rf /tmp/mb_smoke_data
export MSGBUS_AUTH_TOKEN="${MSGBUS_AUTH_TOKEN:-dogbus-test-token}"
./build-rel/msgbusd 19090 /tmp/mb_smoke_data 127.0.0.1 &
SRV_PID=$!
trap 'kill -TERM $SRV_PID 2>/dev/null || true; rm -rf /tmp/mb_smoke_data' EXIT
sleep 0.4

./build-rel/mb_cli create 127.0.0.1 19090 prod.orders strict 1024
./build-rel/mb_bench 127.0.0.1 19090 4 5000 256 15
./build-rel/mb_cli metrics 127.0.0.1 19090

echo "=== ALL CHECKS PASSED SUCCESSFULLY ==="
