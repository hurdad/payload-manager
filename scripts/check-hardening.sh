#!/usr/bin/env bash
# Verify that ELF binaries carry the hardening cmake/BuildChecks.cmake asks for.
#
#   scripts/check-hardening.sh <binary>...
#
# Checks, per binary:
#   PIE            ELF type DYN with an interpreter (a PIE, not a shared lib)
#   RELRO          a GNU_RELRO segment
#   BIND_NOW       full RELRO: BIND_NOW or FLAGS_1 NOW in the dynamic section
#   NX stack       GNU_STACK present and not executable
#   stack protector  __stack_chk_fail imported
#   FORTIFY        a __*_chk import whenever the binary calls libc's string or
#                  stdio functions (needs an optimised build; skip with
#                  CHECK_FORTIFY=0)
#
# Exits non-zero naming each binary and the property it lost. Needs readelf
# (binutils), which every build image already has.
set -euo pipefail

if [ "$#" -eq 0 ]; then
  echo "usage: $0 <binary>..." >&2
  exit 2
fi
command -v readelf >/dev/null || { echo "check-hardening: readelf not found (install binutils)" >&2; exit 2; }

check_fortify="${CHECK_FORTIFY:-1}"
failed=0

for bin in "$@"; do
  if [ ! -f "$bin" ]; then
    echo "FAIL $bin: no such file"
    failed=1
    continue
  fi
  problems=()

  header=$(readelf -h -W "$bin")
  segments=$(readelf -l -W "$bin")
  dynamic=$(readelf -d -W "$bin")
  symbols=$(readelf --dyn-syms -W "$bin")

  if ! grep -q 'Type:[[:space:]]*DYN' <<<"$header" || ! grep -q 'INTERP' <<<"$segments"; then
    problems+=("not PIE")
  fi
  grep -q 'GNU_RELRO' <<<"$segments" || problems+=("no RELRO")
  if ! grep -Eq '\(BIND_NOW\)|\(FLAGS_1\).*NOW' <<<"$dynamic"; then
    problems+=("no BIND_NOW (partial RELRO only)")
  fi
  stack=$(grep 'GNU_STACK' <<<"$segments" || true)
  if [ -z "$stack" ]; then
    problems+=("no GNU_STACK (stack defaults to executable)")
  elif grep -Eq 'RWE|[[:space:]]E[[:space:]]*0x' <<<"$stack"; then
    problems+=("executable stack")
  fi
  grep -q '__stack_chk_fail' <<<"$symbols" || problems+=("no stack protector (__stack_chk_fail not imported)")
  # A binary can be built with FORTIFY and still import no __*_chk: the
  # compiler drops the check wherever it proves the size, which is common for
  # mem* in C++ code. So it only counts as lost when the binary calls the
  # string/stdio family FORTIFY nearly always wraps, and none of it is wrapped.
  if [ "$check_fortify" = 1 ] && ! grep -Eq '__[a-z0-9_]+_chk(@|[[:space:]]|$)' <<<"$symbols"; then
    if grep -Eq ' (strcpy|stpcpy|strcat|strncpy|strncat|sprintf|snprintf|vsprintf|vsnprintf|printf|fprintf|vfprintf|read|pread|fgets|realpath|getcwd|recv|recvfrom)@' <<<"$symbols"; then
      problems+=("no FORTIFY_SOURCE (fortifiable calls imported, no __*_chk)")
    fi
  fi

  if [ "${#problems[@]}" -eq 0 ]; then
    echo "ok   $bin"
  else
    failed=1
    for p in "${problems[@]}"; do echo "FAIL $bin: $p"; done
  fi
done

exit "$failed"
