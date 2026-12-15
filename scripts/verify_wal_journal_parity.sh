#!/usr/bin/env bash
# E2E verification for bd-1dp9.4.1 — WAL/checkpoint/journal-mode parity closure wave
# Run from the workspace root on Unix. Cargo builds the shell under test.
set -euo pipefail

BEAD="bd-1dp9.4.1"
RESULTS_DIR="test-results"
ARTIFACT="$RESULTS_DIR/${BEAD}-wal-journal-parity-verify.json"
mkdir -p "$RESULTS_DIR"

echo "=== $BEAD E2E verification ==="

TOTAL_PASSED=0
TOTAL_FAILED=0
VERDICT=PASS
STAGES=""

# Each command selects one libtest binary. A failed build or a partial run
# must fail the gate even when there is no failed *test* to count.
run_stage() {
    local stage=$1 required=$2
    shift 2
    local output status=0 summary passed=0 failed=0 result=FAIL name successes
    local pattern='^test result: (ok|FAILED)\. (0|[1-9][0-9]*) passed; (0|[1-9][0-9]*) failed; 0 ignored; 0 measured; [0-9]+ filtered out; finished in [0-9]+[.][0-9]+s$'
    echo ">> Running $stage"
    output=$(cargo test --locked --color never "$@" --format pretty 2>&1) || status=$?
    summary=$(grep '^test result:' <<<"$output" || true)
    successes=$(grep -Ec '^test [^ ]+ \.\.\. ok$' <<<"$output" || true)
    if [[ "$summary" != *$'\n'* && "$summary" =~ $pattern ]]; then
        passed=${BASH_REMATCH[2]}
        failed=${BASH_REMATCH[3]}
        if [[ ${BASH_REMATCH[1]} == ok && $successes == "$passed" ]] &&
            (( status == 0 && passed > 0 && failed == 0 )); then
            result=PASS
        fi
    fi
    # A nonempty run can still lose one filter or a whole family of checks.
    for name in $required; do
        if ! grep -Eq "^test (.*::)?${name}[^ ]* \.\.\. ok$" <<<"$output"; then
            echo "$stage missing successful test $name" >&2
            result=FAIL
        fi
    done
    if [[ $stage == disk_interop ]]; then
        # These two exploratory probes normally print differences and exit 0.
        for name in 'PROBE SUMMARY' 'WAL PROBE SUMMARY'; do
            summary=$(grep "^${name}:" <<<"$output" || true)
            if [[ ! $summary =~ ^"$name":\ [1-9][0-9]*\ fixtures,\ 0\ divergences$ ]]; then
                echo "$stage missing clean $name" >&2
                result=FAIL
            fi
        done
    fi
    if [[ $result == FAIL ]]; then
        VERDICT=FAIL
        printf '%s\n' "$output" >&2
    fi
    echo "   $stage $result ($passed passed, $failed failed, exit $status)"
    TOTAL_PASSED=$((TOTAL_PASSED + passed))
    TOTAL_FAILED=$((TOTAL_FAILED + failed))
    STAGES+="  \"$stage\": { \"passed\": $passed, \"failed\": $failed, \"exit_code\": $status, \"verdict\": \"$result\" },"$'\n'
}

run_stage harness_integration 'all_six_journal_modes_tested all_four_checkpoint_modes_tested' \
    -p fsqlite-harness --test bd_1dp9_4_1_wal_journal_parity --
run_stage harness_unit 'assess_all_journal_modes_tested assess_all_checkpoint_modes_tested' \
    -p fsqlite-harness --lib -- wal_journal_parity
run_stage core_unit 'test_pragma_wal_checkpoint test_pragma_journal_mode' \
    -p fsqlite-core --lib -- test_pragma_wal_checkpoint test_pragma_journal_mode
run_stage e2e_differential 'txn_wal txn_journal txn_checkpoint' \
    -p fsqlite-e2e --test correctness_transactions -- txn_wal txn_journal txn_checkpoint
run_stage disk_interop 'cross_engine_ondisk_format_probe cross_engine_uncheckpointed_wal_probe' \
    -p fsqlite-e2e --test cross_engine_ondisk_format_probe -- --ignored --show-output
run_stage shell_transactions 'overlapping_writers killed_writer sqlite_reads_indexed dump_restores scoped_search' \
    -p fsqlite-cli --test transaction_interop --
run_stage shell_backup 'gh442_vacuum_into vacuum_into_reads_through' \
    -p fsqlite-cli --test gh442_vacuum_into_idle_peer --
run_stage shell_startup 'gh424_file_piped gh424_memory_piped file_backed_write_then_read' \
    -p fsqlite-cli --test gh424_startup --

echo ""
echo "=== TOTAL: $TOTAL_PASSED passed, $TOTAL_FAILED failed — $VERDICT ==="

# --- write evidence artifact ---
cat > "$ARTIFACT" <<EOF
{
  "bead_id": "$BEAD",
  "schema_version": 1,
  "verdict": "$VERDICT",
${STAGES}  "total_passed": $TOTAL_PASSED,
  "total_failed": $TOTAL_FAILED,
  "timestamp": "$(date -u +%Y-%m-%dT%H:%M:%SZ)"
}
EOF

echo "Evidence written to $ARTIFACT"
[[ $VERDICT == PASS ]]
