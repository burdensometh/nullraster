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

# Batch: one shared read/decode, shuffled requests, per-request windows and
# column order (with repeats), and verifiable empty windows.
printf 'NRBATCH\t1\nR\tb1\t11:22\t7,2,7\nR\tb2\t*\t7\nR\tb3\t20:23\t2,7,2\nR\tb4\t100:200\t7,2\nR\tb5\t12:12\t7\n' >"$tmp/batch-requests.tsv"
mkdir -p "$tmp/batch-out"
"$tool" batch --spec "$tmp/batch-requests.tsv" --outdir "$tmp/batch-out" --evidence "$tmp/telemetry.nr" 2>"$tmp/batch.log"
cmp "$tmp/batch-out/b1.nrx" "$tmp/seek.tsv"
for tag in b1 b2 b3 b4 b5; do
    "$tool" verify "$tmp/batch-out/$tag.nrx" >/dev/null
done
awk -F '\t' '$1 == "E" && $2 == 0 && $3 == 0 && $4 == 0 {found=1} END {exit !found}' "$tmp/batch-out/b4.nrx"
awk -F '\t' '$1 == "E" && $2 == 0 && $3 == 0 && $4 == 0 {found=1} END {exit !found}' "$tmp/batch-out/b5.nrx"
grep -q '^groups_decoded	2$' "$tmp/batch.log"
grep -q '^batch_request	0	b1	2	0	2	4	12	0	2	' "$tmp/batch.log"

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

echo "NullRaster archive, range, recovery, limits, batch fan-out, and legacy checks passed"
