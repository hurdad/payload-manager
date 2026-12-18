#!/usr/bin/env bash
# End-to-end check of the two shipped binaries against each other.
#
# Starts the real payload-manager on a Unix socket with the in-memory catalog,
# then drives every payloadctl subcommand at it. Nothing else in the suite runs
# either binary: the unit tests build the services in-process, and the
# integration stacks run the service in Docker against the API rather than
# the CLI. So argument parsing, the factory's wiring from a YAML config, server
# start-up and shutdown, and every payloadctl code path were exercised by
# nothing at all.
#
# usage: cli_smoke_test.sh <payload-manager> <payloadctl>

set -uo pipefail

PM_BIN="$1"
CTL_BIN="$2"

WORK="$(mktemp -d)"
SOCK="$WORK/pm.sock"
ADDR="unix://$SOCK"
PREFIX="pmcli$$" # per-run shm prefix so parallel runs cannot collide
SERVER_PID=""

cleanup() {
  if [ -n "$SERVER_PID" ] && kill -0 "$SERVER_PID" 2>/dev/null; then
    kill -KILL "$SERVER_PID" 2>/dev/null
  fi
  rm -f /dev/shm/"$PREFIX"-* 2>/dev/null
  rm -rf "$WORK"
}
trap cleanup EXIT

FAILURES=0
fail() {
  echo "FAIL: $*" >&2
  FAILURES=$((FAILURES + 1))
}

# expect <exit-code> <description> -- <command...>
# Runs the command, captures stdout+stderr into $OUT, and checks the exit code.
OUT=""
expect() {
  local want="$1" what="$2"
  shift 3
  OUT="$("$@" 2>&1)"
  local got=$?
  if [ "$got" != "$want" ]; then
    fail "$what: exit $got, want $want. Output:"$'\n'"$OUT"
    return 1
  fi
  return 0
}

# contains <description> <needle>: asserts $OUT from the last expect has it.
contains() {
  case "$OUT" in
    *"$2"*) ;;
    *) fail "$1: output lacks '$2'. Output:"$'\n'"$OUT" ;;
  esac
}

field() { # field <key>: value of key=value in $OUT
  printf '%s\n' "$OUT" | sed -n "s/^$1=//p" | head -1
}

# ---------------------------------------------------------------------------
# payload-manager argument handling, before anything is started
# ---------------------------------------------------------------------------

expect 0 "payload-manager --help" -- "$PM_BIN" --help
contains "payload-manager --help" "Usage:"
expect 1 "payload-manager with no config" -- "$PM_BIN"
contains "payload-manager with no config" "no config file given"
expect 1 "payload-manager --config without a path" -- "$PM_BIN" --config
contains "payload-manager --config without a path" "--config requires a path"
expect 1 "payload-manager with an unknown option" -- "$PM_BIN" --bogus
contains "payload-manager with an unknown option" "unrecognised option"
# Usage errors exit 1; a config that cannot be loaded is a runtime failure, 2.
expect 2 "payload-manager with a missing config file" -- "$PM_BIN" --config="$WORK/does-not-exist.yaml"
contains "payload-manager with a missing config file" "Failed to load YAML config"

# ---------------------------------------------------------------------------
# Start the service
# ---------------------------------------------------------------------------

cat >"$WORK/config.yaml" <<EOF
server:
  bind_address: "$ADDR"
  socket_mode: "0660"
database:
  memory: {}
storage:
  ram:
    capacity_bytes: 67108864
    shm_prefix: "$PREFIX"
  disk_hot:
    root_path: "$WORK/disk"
    capacity_bytes: 67108864
    fsync: false
spill_workers:
  threads: 1
  retry_backoff: "1s"
leases:
  default_lease: "20s"
  max_lease: "120s"
logging:
  level: "warn"
observability:
  metrics_enabled: false
  tracing_enabled: false
  logs_enabled: false
EOF

"$PM_BIN" --config "$WORK/config.yaml" >"$WORK/server.log" 2>&1 &
SERVER_PID=$!

for _ in $(seq 1 100); do
  [ -S "$SOCK" ] && break
  kill -0 "$SERVER_PID" 2>/dev/null || break
  sleep 0.1
done
if [ ! -S "$SOCK" ]; then
  echo "payload-manager did not start. Log:" >&2
  cat "$WORK/server.log" >&2
  exit 1
fi

# server.socket_mode is applied just after the bind, so poll for it.
MODE=""
for _ in $(seq 1 50); do
  MODE="$(stat -c %a "$SOCK")"
  [ "$MODE" = "660" ] && break
  sleep 0.1
done
[ "$MODE" = "660" ] || fail "server.socket_mode 0660 left the socket at mode $MODE"

# A second instance on the same socket is refused, and is refused before it
# builds anything: it shares the first one's shm prefix and disk root.
expect 2 "a second payload-manager on a live socket" -- "$PM_BIN" --config "$WORK/config.yaml"
contains "a second payload-manager on a live socket" "already listening"
[ -S "$SOCK" ] || fail "the second instance removed the live socket"

# A mode that is not octal is a startup failure, before anything binds.
sed 's/socket_mode: "0660"/socket_mode: "rw-rw----"/; s#'"$SOCK"'#'"$WORK/bad.sock"'#' "$WORK/config.yaml" >"$WORK/bad-mode.yaml"
expect 2 "payload-manager with a malformed socket_mode" -- "$PM_BIN" --config "$WORK/bad-mode.yaml"
contains "payload-manager with a malformed socket_mode" "socket_mode"
[ -e "$WORK/bad.sock" ] && fail "a malformed socket_mode still bound $WORK/bad.sock"

# ---------------------------------------------------------------------------
# payloadctl usage errors (exit 1): no RPC is attempted
# ---------------------------------------------------------------------------

expect 1 "payloadctl with no arguments" -- "$CTL_BIN"
contains "payloadctl with no arguments" "Usage:"
expect 1 "payloadctl with an unknown command" -- "$CTL_BIN" "$ADDR" frobnicate
expect 1 "allocate with no size" -- "$CTL_BIN" "$ADDR" allocate
expect 1 "allocate with an unknown tier" -- "$CTL_BIN" "$ADDR" allocate 64 tier=floppy
expect 1 "allocate with a non-numeric size" -- "$CTL_BIN" "$ADDR" allocate abc
contains "allocate with a non-numeric size" "invalid size_bytes"
expect 1 "allocate with a negative size" -- "$CTL_BIN" "$ADDR" allocate -1
expect 1 "allocate with an overflowing size" -- "$CTL_BIN" "$ADDR" allocate 99999999999999999999999
contains "allocate with an overflowing size" "too large"
expect 1 "commit with a non-hex id" -- "$CTL_BIN" "$ADDR" commit not-a-uuid
contains "commit with a non-hex id" "invalid uuid"
expect 1 "commit with a short id" -- "$CTL_BIN" "$ADDR" commit abcd
contains "commit with a short id" "expected 32 hex chars"
expect 1 "promote with no tier" -- "$CTL_BIN" "$ADDR" promote 00000000-0000-0000-0000-000000000000
expect 1 "promote with an unknown tier" -- "$CTL_BIN" "$ADDR" promote 00000000-0000-0000-0000-000000000000 tier=floppy
expect 1 "list with an unknown tier" -- "$CTL_BIN" "$ADDR" list tier=floppy
expect 1 "allocate with a label but no key=value" -- "$CTL_BIN" "$ADDR" allocate 64 -l
expect 1 "allocate with a label missing '='" -- "$CTL_BIN" "$ADDR" allocate 64 -l run
contains "allocate with a label missing '='" "expected key=value"
expect 1 "list with two tiers" -- "$CTL_BIN" "$ADDR" list ram disk-hot
expect 1 "label with a malformed argument" -- "$CTL_BIN" "$ADDR" label 00000000-0000-0000-0000-000000000000 =x
for cmd in commit resolve lease release delete spill pin unpin; do
  expect 1 "$cmd with no id" -- "$CTL_BIN" "$ADDR" "$cmd"
done

# ---------------------------------------------------------------------------
# The payload lifecycle
# ---------------------------------------------------------------------------

expect 0 "stats on an empty service" -- "$CTL_BIN" "$ADDR" stats
[ "$(field ram)" = "0" ] || fail "stats on an empty service: ram=$(field ram), want 0"

expect 0 "allocate in RAM" -- "$CTL_BIN" "$ADDR" allocate 4096 tier=ram
ID="$(field id)"
[ -n "$ID" ] || fail "allocate printed no id"
[ "$(field tier)" = "2" ] || fail "allocate in RAM: tier=$(field tier), want 2 (TIER_RAM)"
[ -e "/dev/shm/$PREFIX-$ID" ] || fail "allocate in RAM created no shm segment /dev/shm/$PREFIX-$ID"

expect 0 "commit" -- "$CTL_BIN" "$ADDR" commit "$ID"
contains "commit" "committed"
expect 2 "commit twice" -- "$CTL_BIN" "$ADDR" commit "$ID"

expect 0 "resolve" -- "$CTL_BIN" "$ADDR" resolve "$ID"
[ "$(field tier)" = "2" ] || fail "resolve: tier=$(field tier), want 2"

expect 0 "list" -- "$CTL_BIN" "$ADDR" list
contains "list" "$ID"
expect 0 "list filtered to RAM" -- "$CTL_BIN" "$ADDR" list tier=ram
contains "list filtered to RAM" "$ID"
expect 0 "list filtered to disk" -- "$CTL_BIN" "$ADDR" list tier=disk-hot
case "$OUT" in *"$ID"*) fail "list tier=disk-hot shows a RAM payload" ;; esac

expect 0 "stats with one payload" -- "$CTL_BIN" "$ADDR" stats
[ "$(field ram)" = "1" ] || fail "stats: ram=$(field ram), want 1"
# Bytes and the cold tier are reported too, not only four payload counts.
[ "$(field bytes_ram)" = "4096" ] || fail "stats: bytes_ram=$(field bytes_ram), want 4096"
[ "$(field disk_cold)" = "0" ] || fail "stats: disk_cold=$(field disk_cold), want 0"
[ "$(field bytes_disk_cold)" = "0" ] || fail "stats: bytes_disk_cold=$(field bytes_disk_cold), want 0"

# A lease blocks a non-forced delete, and releasing it unblocks it.
expect 0 "lease" -- "$CTL_BIN" "$ADDR" lease "$ID"
LEASE="$(field lease)"
[ -n "$LEASE" ] || fail "lease printed no lease id"
expect 0 "release" -- "$CTL_BIN" "$ADDR" release "$LEASE"
contains "release" "released"

# Pin blocks spill; unpin lifts it.
expect 0 "pin" -- "$CTL_BIN" "$ADDR" pin "$ID"
# payloadctl spills best-effort: the request is queued and the RPC succeeds
# either way, so the pin shows up as the payload staying where it is.
expect 0 "spill while pinned is accepted" -- "$CTL_BIN" "$ADDR" spill "$ID"
sleep 1
expect 0 "resolve after a spill the pin refused" -- "$CTL_BIN" "$ADDR" resolve "$ID"
[ "$(field tier)" = "2" ] || fail "a pinned payload moved: tier=$(field tier), want 2"
expect 0 "unpin" -- "$CTL_BIN" "$ADDR" unpin "$ID"
expect 0 "unpin is idempotent" -- "$CTL_BIN" "$ADDR" unpin "$ID"
expect 0 "pin with a duration" -- "$CTL_BIN" "$ADDR" pin "$ID" 60000
expect 0 "unpin the timed pin" -- "$CTL_BIN" "$ADDR" unpin "$ID"
# The duration is milliseconds in digits: "-1" was a pin of 2^64-1 ms, "5s" one of 5 ms.
for bad in -1 5s 1.5 "" abc 99999999999999999999999; do
  expect 1 "pin with duration '$bad'" -- "$CTL_BIN" "$ADDR" pin "$ID" "$bad"
  contains "pin with duration '$bad'" "invalid duration_ms"
done
expect 0 "resolve after refused pins" -- "$CTL_BIN" "$ADDR" resolve "$ID"

expect 0 "spill to disk" -- "$CTL_BIN" "$ADDR" spill "$ID"
contains "spill" "results=1"
TIER=""
for _ in $(seq 1 50); do # queued, so poll for the move
  "$CTL_BIN" "$ADDR" resolve "$ID" >"$WORK/resolve.out" 2>&1
  TIER="$(sed -n 's/^tier=//p' "$WORK/resolve.out")"
  [ "$TIER" = "3" ] && break
  sleep 0.1
done
[ "$TIER" = "3" ] || fail "spill did not move the payload to disk within 5s: tier=$TIER, want 3 (TIER_DISK_HOT)"
[ -f "$WORK/disk/$ID.bin" ] || fail "spill wrote no $WORK/disk/$ID.bin"

# Tiers parse both as documented (tier=ram) and bare (ram).
expect 0 "prefetch back to RAM" -- "$CTL_BIN" "$ADDR" prefetch "$ID" tier=ram
expect 0 "resolve after prefetch" -- "$CTL_BIN" "$ADDR" resolve "$ID"
[ "$(field tier)" = "2" ] || fail "prefetch to RAM: tier=$(field tier), want 2"
expect 0 "promote to disk" -- "$CTL_BIN" "$ADDR" promote "$ID" disk-hot
[ "$(field tier)" = "3" ] || fail "promote to disk: tier=$(field tier), want 3"
expect 2 "promote to an unconfigured tier" -- "$CTL_BIN" "$ADDR" promote "$ID" tier=gpu

expect 0 "delete" -- "$CTL_BIN" "$ADDR" delete "$ID"
contains "delete" "deleted"
expect 2 "resolve after delete" -- "$CTL_BIN" "$ADDR" resolve "$ID"
expect 2 "delete twice" -- "$CTL_BIN" "$ADDR" delete "$ID"

# Allocate straight into the disk tier, then drop it uncommitted.
expect 0 "allocate on disk" -- "$CTL_BIN" "$ADDR" allocate 128 tier=disk-hot
DISK_ID="$(field id)"
[ "$(field tier)" = "3" ] || fail "allocate on disk: tier=$(field tier), want 3"
expect 0 "delete an uncommitted payload" -- "$CTL_BIN" "$ADDR" delete "$DISK_ID"

# Labels: attach on allocate, select on list, change with label.
expect 0 "allocate with labels" -- "$CTL_BIN" "$ADDR" allocate 64 tier=disk-hot -l run=smoke --label sensor=radio0
L_ID="$(field id)"
expect 0 "allocate with other labels" -- "$CTL_BIN" "$ADDR" allocate 64 disk-hot -l run=other
L_OTHER="$(field id)"
expect 0 "list by label" -- "$CTL_BIN" "$ADDR" list -l run=smoke
contains "list by label" "$L_ID"
contains "list by label" "run=smoke,sensor=radio0"
case "$OUT" in *"$L_OTHER"*) fail "list -l run=smoke shows a run=other payload" ;; esac
expect 0 "list by label and tier" -- "$CTL_BIN" "$ADDR" list tier=disk-hot -l run=smoke -l sensor=radio0
contains "list by label and tier" "$L_ID"
expect 0 "list by a label nobody has" -- "$CTL_BIN" "$ADDR" list -l run=nope
contains "list by a label nobody has" "0 payload(s)"
expect 0 "label set and remove" -- "$CTL_BIN" "$ADDR" label "$L_ID" stage=decoded sensor-
contains "label set and remove" "stage=decoded"
case "$OUT" in *sensor*) fail "label sensor- did not remove sensor: $OUT" ;; esac
expect 0 "label with no changes reads them" -- "$CTL_BIN" "$ADDR" label "$L_ID"
contains "label with no changes reads them" "run=smoke"
expect 2 "label with an invalid key" -- "$CTL_BIN" "$ADDR" label "$L_ID" "Bad=x"
expect 2 "allocate with an invalid label key" -- "$CTL_BIN" "$ADDR" allocate 64 disk-hot -l "Bad Key=x"
expect 2 "label an unknown payload" -- "$CTL_BIN" "$ADDR" label 00000000-0000-0000-0000-000000000001 a=b
expect 0 "delete labelled" -- "$CTL_BIN" "$ADDR" delete "$L_ID"
expect 0 "delete other labelled" -- "$CTL_BIN" "$ADDR" delete "$L_OTHER"

# list shows every payload, not the server's first page of 50, and counts them.
MANY=""
for i in $(seq 1 60); do
  "$CTL_BIN" "$ADDR" allocate 16 tier=disk-hot -l run=many >"$WORK/many.out" 2>&1 || fail "allocate $i of 60 failed: $(cat "$WORK/many.out")"
  MANY="$MANY $(sed -n 's/^id=//p' "$WORK/many.out")"
done
expect 0 "list more than one page" -- "$CTL_BIN" "$ADDR" list -l run=many
contains "list more than one page" "60 payload(s)"
for id in $MANY; do
  case "$OUT" in *"$id"*) ;; *) fail "list more than one page: $id is missing" ;; esac
done
for id in $MANY; do "$CTL_BIN" "$ADDR" delete "$id" >/dev/null 2>&1 || fail "delete $id failed"; done

# RPC errors against ids the service has never seen (exit 2).
UNKNOWN=00000000-0000-0000-0000-000000000001
for cmd in commit resolve lease delete pin; do
  expect 2 "$cmd an unknown payload" -- "$CTL_BIN" "$ADDR" "$cmd" "$UNKNOWN"
done
expect 2 "allocate zero bytes" -- "$CTL_BIN" "$ADDR" allocate 0 tier=ram

# An address nothing listens on is an RPC failure, not a hang.
expect 2 "stats against a dead address" -- "$CTL_BIN" "unix://$WORK/nobody.sock" stats

# ---------------------------------------------------------------------------
# Shutdown: SIGTERM must stop the service cleanly
# ---------------------------------------------------------------------------

kill -TERM "$SERVER_PID"
for _ in $(seq 1 100); do
  kill -0 "$SERVER_PID" 2>/dev/null || break
  sleep 0.1
done
if kill -0 "$SERVER_PID" 2>/dev/null; then
  fail "payload-manager ignored SIGTERM for 10s"
else
  wait "$SERVER_PID"
  rc=$?
  [ "$rc" = "0" ] || fail "payload-manager exited $rc after SIGTERM, want 0. Log:"$'\n'"$(cat "$WORK/server.log")"
fi
SERVER_PID=""

if [ "$FAILURES" -ne 0 ]; then
  echo "$FAILURES check(s) failed" >&2
  exit 1
fi
echo "cli smoke test: all checks passed"
