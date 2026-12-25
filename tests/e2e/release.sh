# Copyright 2026 Yu Lei <leiysky@outlook.com>
#
# Licensed under the Goose Community License 1.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License in the LICENSE file at the
# root of this repository.
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Run from the workspace root on Linux. Keep the performance matrix on
# a benchmark host with s1, DuckDB, GooseDB and the Iceberg fixture.
set -euo pipefail
receipts=${1:?supply a receipt directory}
mkdir -p "$receipts"
python3 -B tests/e2e/test_tpcch.py 2>&1 | tee "$receipts/test-tpcch.log"
run_gate() {
    local log="$receipts/$1.log"
    cargo +stable test --locked --release -p postberg-cli --bin postberg \
        "replication::tests::$2" -- --exact --nocapture 2>&1 | tee "$log"
    grep -Fq "$3" "$log"
}
cargo +stable test --locked --release -p postberg-engine --test publication \
    reversed_jumbo_uploads_release_staging -- --exact --nocapture 2>&1 | tee "$receipts/reversed-jumbo.log"
grep -Fq "ordered snapshots=2, exact rows=660000" "$receipts/reversed-jumbo.log"
run_gate mixed-puffin mixed_shared_puffin "targets=3072, keys=300000, jumbo=62 MiB, checkpoint and feedback=20, cold restart verified"
run_gate toast-puffin mixed_toast_shared_puffin "targets=3072, keys=300000, jumbo=62 MiB, checkpoint and feedback=20, cold restart verified"
run_gate paused-put-toast paused_put_toast_shared_puffin "cold TOAST waited for paused PUT, keys=180000, jumbo=62 MiB, checkpoint and feedback=30"
run_gate full-update-same-frame full_update_same_frame_cold_toast "FULL=52+52 MiB, same-frame cold TOAST verified, checkpoint and feedback=20"
run_gate replay-overlap mixed_replay_overlap "worker waited for 62 MiB frame, rows=300001, checkpoint and feedback=30"
run_gate recovery-1024 recovery_aggregates_1024_cancellation_windows "cold restart"
run_gate jumbo-4 four_jumbo_tables_queue_delayed_uploads "delayed PUTs=4"
run_gate jumbo-compaction jumbo_uploads_with_active_compactions "all four PUTs completed"
for mode in regular streamed; do
    run_gate "high-cardinality-$mode" "${mode}_high_cardinality_siblings" "tables=25, keys each=300000, last jumbo=62 MiB, checkpoint and feedback=20, no restart"
    run_gate "full-update-cold-toast-$mode" "${mode}_full_update_cold_toast" "targets=3860, threshold=8 MiB, FULL=52+52 MiB, cold TOAST verified, checkpoint and feedback=20"
    run_gate "cold-toast-siblings-$mode" "${mode}_cold_toast_siblings" "targets=3860, threshold=8 MiB, jumbo=62 MiB, siblings=24 x 7.75 MiB, cold TOAST verified, checkpoint and feedback=20"
    run_gate "siblings-$mode" "${mode}_mixed_siblings" "siblings=24 x 7.75 MiB, checkpoint and feedback=20, no restart"
    run_gate "coalescing-$mode" "${mode}_index_prefix" "rows=340000, checkpoint and feedback=30, cold restart verified"
    run_gate "mixed-$mode" "${mode}_mixed_size" "rows=300000, jumbo=62 MiB, checkpoint and feedback=20, cold restart verified"
    log="$receipts/huge-$mode.log"
    POSTBERG_2G_GATE=1 cargo +stable test --locked --release -p postberg-cli --bin postberg \
        "replication::tests::${mode}_wire_spool_distinct_key_gate" -- --exact --nocapture 2>&1 | tee "$log"
    grep -Eq 'bytes=2147483648, peak RSS=[0-9]+ KiB' "$log"
    log="$receipts/huge-multi-$mode.log"
    POSTBERG_2G_GATE=1 cargo +stable test --locked --release -p postberg-cli --bin postberg \
        "replication::tests::${mode}_multi_table_spill_gate" -- --exact --nocapture 2>&1 | tee "$log"
    grep -Eq 'tables=64, rows=256, bytes=2147483648, peak RSS=[0-9]+ KiB' "$log"
    log="$receipts/huge-aggregate-$mode.log"
    POSTBERG_2G_GATE=1 cargo +stable test --locked --release -p postberg-cli --bin postberg \
        "replication::tests::${mode}_aggregate_spill_gate" -- --exact --nocapture 2>&1 | tee "$log"
    grep -Eq 'tables=256, rows=64, bytes=2147483648, peak RSS=[0-9]+ KiB' "$log"
done
if [[ ${2:-} == --huge-only ]]; then
    exit 0
fi
if [[ -z ${POSTBERG_RELEASE_BINARY:-} ]]; then
    cargo +stable build --locked --release --bin postberg
    POSTBERG_RELEASE_BINARY="${CARGO_TARGET_DIR:-target}/release/postberg"
fi
test -x "$POSTBERG_RELEASE_BINARY"
sha256sum "$POSTBERG_RELEASE_BINARY" > "$receipts/binary.sha256"
python3 -B tests/e2e/run.py --smoke "$POSTBERG_RELEASE_BINARY" 2>&1 | tee "$receipts/smoke.log"
grep -F "COPY wire=1 GiB, rows=300000, jumbo=62 MiB, checkpoint and feedback verified, cold restart verified" "$receipts/smoke.log" > "$receipts/mixed-copy.log"
python3 -B tests/e2e/tpcch.py --postberg "$POSTBERG_RELEASE_BINARY" \
    --s1-profile s3-standard --max-lag-secs 2.0 2>&1 | tee "$receipts/tpcch.log"

sha256sum -c "$receipts/binary.sha256"
python3 - "$receipts/tpcch.log" <<'PYTHON'
import json
import sys
from pathlib import Path

result = json.loads(Path(sys.argv[1]).read_text().splitlines()[-1])
if not (result["passed"] is True and result["matches"] == "132/132"
        and 0 <= result["s3_standard_lag_s"] < result["limit_s"] == 2.0):
    sys.exit("invalid M2-A benchmark receipt")
PYTHON
