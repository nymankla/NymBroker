#!/usr/bin/env bash
# The checks a change must pass before it is committed or merged. Stops at the first failure (non-zero exit).
# usage: bash .claude/skills/finish-change/scripts/gate.sh [--integration] [--samples]
set -u
cd "$(git rev-parse --show-toplevel)" || exit 1

integration=false
samples=false
for arg in "$@"; do
  case "$arg" in
    --integration) integration=true ;;
    --samples) samples=true ;;
    *) echo "unknown option: $arg (use --integration, --samples)"; exit 2 ;;
  esac
done

log=$(mktemp)
trap 'rm -f "$log"' EXIT

step() { echo "== $1"; }
fail() {
  echo "GATE FAILED: $1"
  rg -A 6 "^failed |: (error|warning) |FAIL" "$log" | head -40 || true
  echo "-- last lines"
  tail -15 "$log"
  exit 1
}

step "build (0 warnings; includes the samples, the analyzers and the PublicAPI check)"
dotnet build NymBroker.slnx --no-incremental > "$log" 2>&1 || fail "build"
rg -q "^\s+0 Warning\(s\)" "$log" || fail "build warnings"

if $integration; then
  step "all tests, with the integration tests (starts the Docker containers; includes the code-health gate)"
  shell=$(command -v pwsh || command -v powershell) || { echo "GATE FAILED: PowerShell not found"; exit 1; }
  "$shell" -NoProfile -ExecutionPolicy Bypass -File ./scripts/test-all.ps1 > "$log" 2>&1 || fail "./scripts/test-all.ps1"
else
  step "unit tests (includes the code-health gate; integration tests are skipped)"
  dotnet test --no-build > "$log" 2>&1 || fail "dotnet test"
fi
rg "^\s+(total|failed|succeeded|skipped):" "$log"

if $samples; then
  # Only the self-checking samples that need no server; the others are listed in the root CLAUDE.md.
  # AotSample runs on the JIT here, but with dynamic code off as in Native AOT; CI publishes and runs the native build.
  for sample in "MediatRSample --demo" "WebhookSample --demo" ResilienceSample PayloadProtectionSample AotSample; do
    step "sample: $sample"
    read -r name args <<< "$sample"
    # shellcheck disable=SC2086 # args is empty or one flag
    dotnet run --no-build --project "samples/NymBroker.$name" -- $args > "$log" 2>&1 || fail "sample $sample"
  done
fi

echo "GATE OK"
