#!/usr/bin/env bash
# Every place that pins the Apache Arrow version, checked to agree.
#
# Arrow is pinned in each Dockerfile's ARG default (compose builds use those),
# in the workflows' env (CI passes it as a build arg and to setup-cpp-deps),
# in setup-cpp-deps' own default, and as pyarrow in the Python example image.
# They drifted once already: a Dockerfile built against one Arrow while CI
# tested another. Dependabot does not see any of these, so this is what keeps
# them together.
#
#   scripts/check-arrow-version.sh             fail unless all pins agree
#   scripts/check-arrow-version.sh --set X.Y.Z rewrite every pin to X.Y.Z
set -euo pipefail
cd "$(dirname "$0")/.."

# file|extended regex whose first group is the version
pins=()
for f in docker/Dockerfile*; do
  grep -qE '^ARG (PY)?ARROW_VERSION=' "$f" && pins+=("$f|^ARG (PY)?ARROW_VERSION=([0-9.]+)$")
done
for f in .github/workflows/*.yml; do
  grep -qE '^  ARROW_VERSION: "' "$f" && pins+=("$f|^  ARROW_VERSION: \"([0-9.]+)\"$")
done
pins+=('.github/actions/setup-cpp-deps/action.yml|^    default: "([0-9.]+)"$')

version_of() { # file regex -> the captured version (last group)
  grep -E "$2" "$1" | sed -E "s/$2/\\${3}/"
}

if [ "${1:-}" = "--set" ]; then
  new="${2:?usage: $0 --set X.Y.Z}"
  [[ "$new" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || { echo "not a version: $new" >&2; exit 2; }
  for p in "${pins[@]}"; do
    f="${p%%|*}"
    sed -i -E "s/^(ARG (PY)?ARROW_VERSION=)[0-9.]+$/\1$new/; s/^(  ARROW_VERSION: \")[0-9.]+(\")$/\1$new\2/" "$f"
  done
  sed -i -E "/arrow-version:/,/default:/ s/^(    default: \")[0-9.]+(\")$/\1$new\2/" .github/actions/setup-cpp-deps/action.yml
  echo "set Arrow to $new in ${#pins[@]} files; also update docs/DEPENDENCIES.md"
fi

declare -A seen
for p in "${pins[@]}"; do
  f="${p%%|*}" re="${p#*|}"
  # The Dockerfile pattern has two groups (the optional PY and the version).
  case "$re" in *'(PY)?'*) g=2 ;; *) g=1 ;; esac
  v="$(version_of "$f" "$re" "$g")"
  [ -n "$v" ] || { echo "error: no Arrow version found in $f" >&2; exit 1; }
  seen["$v"]+="  $f"$'\n'
done

if [ "${#seen[@]}" -ne 1 ]; then
  echo "error: Arrow is pinned to ${#seen[@]} different versions:" >&2
  for v in "${!seen[@]}"; do printf '%s\n%s' "$v" "${seen[$v]}" >&2; done
  echo "fix with: $0 --set <version>" >&2
  exit 1
fi
echo "Arrow ${!seen[*]} in all ${#pins[@]} pins"
