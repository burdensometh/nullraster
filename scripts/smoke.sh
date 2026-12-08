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

"$tool" pack samples/fixed.tsv "$tmp/fixed.nr"
"$tool" export --stream --chunk 1 "$tmp/fixed.nr" "$tmp/fixed-stream.tsv"
"$tool" export --seek --index required "$tmp/fixed.nr" "$tmp/fixed-seek.tsv"
cmp "$tmp/fixed-stream.tsv" "$tmp/fixed-seek.tsv"
"$tool" export --range 21:22 --columns 7,2,7 --damage report "$tmp/fixed.nr" "$tmp/fixed-range.tsv"
awk -F '\t' '$1 == "D"' "$tmp/fixed-range.tsv" >"$tmp/fixed-rows.tsv"
printf 'D\t21\t-5.0000\t~\t-5.0000\n' >"$tmp/fixed-expected.tsv"
cmp "$tmp/fixed-rows.tsv" "$tmp/fixed-expected.tsv"
"$tool" pack --exchange "$tmp/fixed-range.tsv" "$tmp/fixed-imported.nr"
"$tool" export --columns 7,2,7 "$tmp/fixed-imported.nr" "$tmp/fixed-imported.tsv"
awk -F '\t' '$1 == "D"' "$tmp/fixed-imported.tsv" >"$tmp/fixed-imported-rows.tsv"
cmp "$tmp/fixed-rows.tsv" "$tmp/fixed-imported-rows.tsv"
"$tool" pack --sparse samples/sparse-fixed.tsv "$tmp/fixed-sparse.nr"
"$tool" export "$tmp/fixed-sparse.nr" "$tmp/fixed-sparse.tsv"
awk -F '\t' '$1 == "D"' "$tmp/fixed-sparse.tsv" >"$tmp/fixed-sparse-rows.tsv"
awk -F '\t' '$1 == "D"' "$tmp/fixed-seek.tsv" >"$tmp/fixed-dense-rows.tsv"
cmp "$tmp/fixed-sparse-rows.tsv" "$tmp/fixed-dense-rows.tsv"
"$tool" verify "$tmp/fixed-imported.tsv" >/dev/null

echo "NullRaster archive, range, recovery, limits, legacy, and fixed-point checks passed"
