#!/usr/bin/env bash
# Reproduce the Roger column of docs/acp-coverage.md.
# Compare the direct mirror with configured agent (raw v1), open (ACPx),
# and private wilco serve/connect routes, including the HTTP-only v1 bridge.
# Writes roger.tsv to $OUT (default: a temp dir) and exits 1 if any row DIFFERS
# or the -32002 resume rewrite regresses. Needs node, roger and wilco on PATH.
set -euo pipefail
: "${ACP_STOP_STATE:?set ACP_STOP_STATE to the v2 stopped state wire value}"
here=$(cd "$(dirname "$0")" && pwd)
keys=${KEYS:-$here/keys.txt}
out=${OUT:-$(mktemp -d)}; mkdir -p "$out"
work=$(mktemp -d)
trap 'kill $(jobs -p) 2>/dev/null || true; [ -n "${wpid:-}" ] && kill "$wpid" 2>/dev/null; rm -rf "$work"' EXIT
cd "$work"
m=$here/mirror.mjs
jq -n --arg m "$m" --arg k "$keys" '{include_defaults:false,targets:[
  {id:"raw",harness_label:"M",acp_version:1,transport:"local",command:["node",$m,$k]},
  {id:"mir",harness_label:"M",acp_version:2,transport:"local",command:["node",$m,$k]},
  {id:"http",harness_label:"M",acp_version:1,transport:"local",command:["node",$m,$k,"--http"]},
  {id:"missing",harness_label:"G",acp_version:1,transport:"local",command:["node",($m|sub("mirror.mjs$";"gone-agent.mjs"))]},
  {id:"gone",harness_label:"G",acp_version:2,transport:"local",command:["node",($m|sub("mirror.mjs$";"gone-agent.mjs"))]}]}' > targets.json
export ROGER_ACP_CONFIG=$work/targets.json ROGER_ACP_CACHE=$work/cache
drive() { node "$here/drive.mjs" "$keys" "$@"; }
drive v1 -- node "$m" "$keys" > d1.tsv
drive v2 -- node "$m" "$keys" > d2.tsv
drive v1 -- node "$m" "$keys" --http > dhttp1.tsv
drive v1 -- roger acpx agent --target raw > agent1.tsv
drive v2 -- roger acpx open acpx/mir/m > open2.tsv
drive v1 -- roger acpx agent --target http > bridge1.tsv
wilco --data-dir "$work/w" --socket "$work/w/peer.sock" --bind 127.0.0.1:0 --no-discovery > wilco.log 2>&1 &
wpid=$!
for _ in $(seq 50); do [ -S "$work/w/peer.sock" ] && break; sleep 0.1; done
serve() { # version, out, extra
  roger acpx serve --data-dir "$work/w" --socket "$work/w/peer.sock" --acp-version "$1" -- node "$m" "$keys" ${3:-} > "serve-$2.log" 2>&1 &
  local spid=$!; sleep 1.5
  drive "v$1" -- roger acpx connect --data-dir "$work/w" --socket "$work/w/peer.sock" --local > "$2.tsv"
  kill "$spid"; wait "$spid" 2>/dev/null || true
}
serve 1 wilco-mir-1; serve 2 wilco-mir-2; serve 1 wilco-http-1 --http
node "$here/column.mjs" "$keys" > "$out/roger.tsv"
gone=$(node "$here/gone-client.mjs" 1 -- roger acpx agent --target missing; node "$here/gone-client.mjs" 2 -- roger acpx open gone/m)
printf '%s\n' "$gone" > "$out/resume-rewrite.txt"
status=0
for op in 'v1 session/resume' 'v1 session/load' 'v2 session/resume'; do
  grep -q "^$op => -32002 .* data.sessionId=gone$" <<<"$gone" || { echo "restore rewrite regressed: $op"; echo "$gone"; status=1; }
done
if grep -q $'\tDIFFERS\t' "$out/roger.tsv"; then grep $'\tDIFFERS\t' "$out/roger.tsv"; status=1; fi
cut -f2 "$out/roger.tsv" | sort | uniq -c
echo "column: $out/roger.tsv"
exit $status
