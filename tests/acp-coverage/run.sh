#!/usr/bin/env bash
# Reproduce the Roger column of docs/acp-coverage.md.
# Runs a mirror agent direct, through `roger acp open`, and through a private
# wilco with `roger acp serve`/`connect --local`, for ACP1, ACP2 and the ACP1
# agy-1.5.32 handshake that switches Roger onto the MCP-over-ACP conductor.
# Writes roger.tsv to $OUT (default: a temp dir) and exits 1 if any row DIFFERS
# or the -32002 resume rewrite regresses. Needs node, roger and wilco on PATH.
set -euo pipefail
: "${ACP_STOP_STATE:?set ACP_STOP_STATE to the ACP2 stopped state wire value}"
here=$(cd "$(dirname "$0")" && pwd)
keys=${KEYS:-$here/keys.txt}
out=${OUT:-$(mktemp -d)}; mkdir -p "$out"
work=$(mktemp -d)
trap 'kill $(jobs -p) 2>/dev/null || true; [ -n "${wpid:-}" ] && kill "$wpid" 2>/dev/null; rm -rf "$work"' EXIT
cd "$work"
m=$here/mirror.mjs
jq -n --arg m "$m" --arg k "$keys" '{include_defaults:false,targets:[
  {id:"mir",harness_label:"M",acp_version:1,transport:"local",command:["node",$m,$k]},
  {id:"mir",harness_label:"M",acp_version:2,transport:"local",command:["node",$m,$k]},
  {id:"agy",harness_label:"M",acp_version:1,transport:"local",command:["node",$m,$k,"--agy"]},
  {id:"gone",harness_label:"G",acp_version:1,transport:"local",command:["node",($m|sub("mirror.mjs$";"gone-agent.mjs"))]},
  {id:"gone",harness_label:"G",acp_version:2,transport:"local",command:["node",($m|sub("mirror.mjs$";"gone-agent.mjs"))]}]}' > targets.json
export ROGER_ACP_CONFIG=$work/targets.json ROGER_ACP_CACHE=$work/cache
drive() { node "$here/drive.mjs" "$keys" "$@"; }
drive v1 -- node "$m" "$keys" > d1.tsv
drive v2 -- node "$m" "$keys" > d2.tsv
drive v1 -- node "$m" "$keys" --agy > dagy1.tsv
drive v1 -- roger acp open acp1/mir/m > open1.tsv
drive v2 -- roger acp open acp2/mir/m > open2.tsv
drive v1 -- roger acp open acp1/agy/m > bridge1.tsv
wilco --data-dir "$work/w" --socket "$work/w/peer.sock" --bind 127.0.0.1:0 --no-discovery > wilco.log 2>&1 &
wpid=$!
for _ in $(seq 50); do [ -S "$work/w/peer.sock" ] && break; sleep 0.1; done
serve() { # version, out, extra
  roger acp serve --data-dir "$work/w" --socket "$work/w/peer.sock" --acp-version "$1" -- node "$m" "$keys" ${3:-} > "serve-$2.log" 2>&1 &
  local spid=$!; sleep 1.5
  drive "v$1" -- roger acp connect --data-dir "$work/w" --socket "$work/w/peer.sock" --local > "$2.tsv"
  kill "$spid"; wait "$spid" 2>/dev/null || true
}
serve 1 wilco-mir-1; serve 2 wilco-mir-2; serve 1 wilco-agy-1 --agy
node "$here/column.mjs" "$keys" > "$out/roger.tsv"
gone=$(node "$here/gone-client.mjs" 1 -- roger acp open acp1/gone/m; node "$here/gone-client.mjs" 2 -- roger acp open acp2/gone/m)
printf '%s\n' "$gone" > "$out/resume-rewrite.txt"
status=0
grep -q 'v1 session/resume => -32002' <<<"$gone" && grep -q 'v1 session/load => -32002' <<<"$gone" && grep -q 'v2 session/resume => -32603' <<<"$gone" || { echo "resume rewrite regressed:"; echo "$gone"; status=1; }
if grep -q $'\tDIFFERS\t' "$out/roger.tsv"; then grep $'\tDIFFERS\t' "$out/roger.tsv"; status=1; fi
cut -f2 "$out/roger.tsv" | sort | uniq -c
echo "column: $out/roger.tsv"
exit $status
