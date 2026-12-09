#!/bin/sh
set -eu

tool=${1:-target/release/nullraster}
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT HUP INT TERM

"$tool" pack samples/telemetry.tsv "$tmp/telemetry.nr"
"$tool" export --seek --index required --columns 7,2,7 --range 11:22     --evidence "$tmp/telemetry.nr" "$tmp/seek.tsv" 2>"$tmp/seek.log"
"$tool" export --stream --chunk 1 --columns 7,2,7 --range 11:22     "$tmp/telemetry.nr" "$tmp/stream.tsv"
cmp "$tmp/seek.tsv" "$tmp/stream.tsv"
awk -F '\t' '$1 == "D"' "$tmp/seek.tsv" >"$tmp/rows.tsv"
printf 'D\t11\t~\t-\t~\nD\t12\t100002\t0\t100002\nD\t20\t-\t4\t-\nD\t21\t-5\t~\t-5\n' >"$tmp/expected.tsv"
cmp "$tmp/rows.tsv" "$tmp/expected.tsv"
"$tool" verify "$tmp/seek.tsv" >"$tmp/verify.tsv"
awk -F '\t' '$1 == "rows" && $2 == 4 {found=1} END {exit !found}' "$tmp/verify.tsv"

"$tool" export --seek --columns 7=raw,2,7=copy --range 11:22 "$tmp/telemetry.nr" "$tmp/aliased.tsv"
"$tool" export --stream --columns 7=raw,2,7=copy --range 11:22 "$tmp/telemetry.nr" "$tmp/aliased-stream.tsv"
cmp "$tmp/aliased.tsv" "$tmp/aliased-stream.tsv"
awk -F '\t' '$1 == "P"' "$tmp/aliased.tsv" >"$tmp/positions.tsv"
printf 'P\t7\traw\nP\t2\tbaseline\nP\t7\tcopy\n' >"$tmp/expected-positions.tsv"
cmp "$tmp/positions.tsv" "$tmp/expected-positions.tsv"
"$tool" verify "$tmp/aliased.tsv" >"$tmp/aliased-verify.tsv"
"$tool" pack --exchange "$tmp/aliased.tsv" "$tmp/aliased.nr"
"$tool" export "$tmp/aliased.nr" "$tmp/roundtrip.tsv"
awk -F '\t' '$1 == "P"' "$tmp/roundtrip.tsv" >"$tmp/restored-positions.tsv"
printf 'P\t7\traw\nP\t2\tbaseline\n' >"$tmp/expected-restored.tsv"
cmp "$tmp/restored-positions.tsv" "$tmp/expected-restored.tsv"
awk -F '\t' '$1 == "D"' "$tmp/roundtrip.tsv" >"$tmp/roundtrip-rows.tsv"
printf 'D\t11\t~\t-\nD\t12\t100002\t0\nD\t20\t-\t4\nD\t21\t-5\t~\n' >"$tmp/expected-roundtrip.tsv"
cmp "$tmp/roundtrip-rows.tsv" "$tmp/expected-roundtrip.tsv"
if "$tool" export --columns 7=same,2=same "$tmp/telemetry.nr" "$tmp/conflicting.tsv" 2>"$tmp/conflicting.log"; then
    echo "a position name bound to two columns was accepted" >&2
    exit 1
fi
test ! -e "$tmp/conflicting.tsv"

"$tool" pack --sparse samples/sparse.tsv "$tmp/sparse.nr"
"$tool" export "$tmp/sparse.nr" "$tmp/sparse.tsv"
"$tool" export "$tmp/telemetry.nr" "$tmp/dense.tsv"
awk -F '\t' '$1 == "D"' "$tmp/sparse.tsv" >"$tmp/sparse-rows.tsv"
awk -F '\t' '$1 == "D"' "$tmp/dense.tsv" >"$tmp/dense-rows.tsv"
cmp "$tmp/sparse-rows.tsv" "$tmp/dense-rows.tsv"

count=$(wc -c <"$tmp/telemetry.nr")
head -c "$((count - 1))" "$tmp/telemetry.nr" >"$tmp/missing-footer.nr"
if "$tool" export --seek --index required "$tmp/missing-footer.nr" "$tmp/unexpected.tsv" 2>"$tmp/required.log"; then
    echo "required-index operation accepted a truncated footer" >&2
    exit 1
fi
test ! -e "$tmp/unexpected.tsv"
"$tool" export --seek --index recover --evidence "$tmp/missing-footer.nr" "$tmp/recovered.tsv" 2>"$tmp/recovery.log"
awk -F '\t' '$1 == "coverage" && $2 == "rebuilt" {found=1} END {exit !found}' "$tmp/recovery.log"
cmp "$tmp/recovered.tsv" "$tmp/dense.tsv"
"$tool" repair-index "$tmp/missing-footer.nr" "$tmp/repaired.nr"
cmp "$tmp/telemetry.nr" "$tmp/repaired.nr"

if "$tool" export --stream --damage report --max-cells 2     "$tmp/telemetry.nr" "$tmp/over-limit.tsv" 2>"$tmp/limit.log"; then
    echo "row allocation limit did not reject a group" >&2
    exit 1
fi
grep '^limit@' "$tmp/limit.log" >/dev/null
test ! -e "$tmp/over-limit.tsv"

"$tool" pack samples/legacy.tsv "$tmp/legacy.nr"
"$tool" export --stream --chunk 3 "$tmp/legacy.nr" "$tmp/legacy.tsv"
"$tool" verify "$tmp/legacy.tsv" >"$tmp/legacy-audit.tsv"
grep '9223372036854775807' "$tmp/legacy-audit.tsv" >/dev/null
grep -- '-9223372036854775808' "$tmp/legacy-audit.tsv" >/dev/null

echo "NullRaster archive, range, recovery, limits, aliases, and legacy checks passed"
