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

# --- merge shards: identical column IDs/names, different column order ---
printf 'NRINPUT\t2\t3\nC\t7\tsignal\nC\t2\tbaseline\nC\t19\tunused\nG\t10\t3\nD\t10\t100000\t~\t-\nD\t11\t~\t-\t-\nD\t12\t100002\t0\t-\n' >"$tmp/merge-a.tsv"
printf 'NRINPUT\t2\t3\nC\t2\tbaseline\nC\t7\tsignal\nC\t19\tunused\nG\t20\t3\nD\t20\t4\t-\t-\nD\t21\t~\t-5\t-\nD\t22\t-\t~\t-\n' >"$tmp/merge-b.tsv"
"$tool" pack "$tmp/merge-a.tsv" "$tmp/merge-a.nr"
"$tool" pack "$tmp/merge-b.tsv" "$tmp/merge-b.nr"
"$tool" merge "$tmp/merge-a.nr" "$tmp/merge-b.nr" "$tmp/merged.nr" >"$tmp/merge-prov.tsv"
"$tool" provenance "$tmp/merged.nr" >"$tmp/merge-prov-reopen.tsv"
cmp "$tmp/merge-prov.tsv" "$tmp/merge-prov-reopen.tsv"
awk -F '\t' -v path="$tmp/merge-a.nr" '$1 ~ /^[0-9]+$/ && $3 == path {if ($4 != 10 || $5 != 13 || $6 != 57) exit 1; found=1} END {exit !found}' "$tmp/merge-prov-reopen.tsv"
awk -F '\t' -v path="$tmp/merge-b.nr" '$1 ~ /^[0-9]+$/ && $3 == path {if ($4 != 20 || $5 != 23) exit 1; found=1} END {exit !found}' "$tmp/merge-prov-reopen.tsv"
"$tool" export "$tmp/merged.nr" "$tmp/merged-exchange.tsv"
awk -F '\t' '$1 == "D"' "$tmp/merged-exchange.tsv" >"$tmp/merged-rows.tsv"
printf 'D\t10\t100000\t~\t-\nD\t11\t~\t-\t-\nD\t12\t100002\t0\t-\nD\t20\t-\t4\t-\nD\t21\t-5\t~\t-\nD\t22\t~\t-\t-\n' >"$tmp/merged-expected.tsv"
cmp "$tmp/merged-rows.tsv" "$tmp/merged-expected.tsv"
"$tool" verify "$tmp/merged-exchange.tsv" >"$tmp/merged-verify.tsv"
awk -F '\t' '$1 == "rows" && $2 == 6 {found=1} END {exit !found}' "$tmp/merged-verify.tsv"

# overlapping row ranges must name both sources and leave no target archive
printf 'NRINPUT\t2\t3\nC\t7\tsignal\nC\t2\tbaseline\nC\t19\tunused\nG\t11\t3\nD\t11\t9\t~\t-\nD\t12\t8\t1\t-\nD\t13\t7\t2\t-\n' >"$tmp/merge-c.tsv"
"$tool" pack "$tmp/merge-c.tsv" "$tmp/merge-c.nr"
if "$tool" merge "$tmp/merge-a.nr" "$tmp/merge-c.nr" "$tmp/merge-overlap.nr" 2>"$tmp/merge-overlap.log"; then
    echo "overlapping shards were accepted" >&2
    exit 1
fi
grep -F "$tmp/merge-a.nr" "$tmp/merge-overlap.log" >/dev/null
grep -F "$tmp/merge-c.nr" "$tmp/merge-overlap.log" >/dev/null
grep 'overlap' "$tmp/merge-overlap.log" >/dev/null
test ! -e "$tmp/merge-overlap.nr"
test -z "$(find "$tmp" -name '.nullraster-*.part' -print -quit)"

# a damaged group must report the shard and fault offset, and publish nothing
cp "$tmp/merge-a.nr" "$tmp/merge-bad.nr"
printf '\377' | dd of="$tmp/merge-bad.nr" bs=1 seek=120 count=1 conv=notrunc status=none
if "$tool" merge "$tmp/merge-bad.nr" "$tmp/merge-b.nr" "$tmp/merge-bad-out.nr" 2>"$tmp/merge-bad.log"; then
    echo "corrupt shard was accepted" >&2
    exit 1
fi
grep -F "$tmp/merge-bad.nr" "$tmp/merge-bad.log" >/dev/null
grep 'checksum@' "$tmp/merge-bad.log" >/dev/null
test ! -e "$tmp/merge-bad-out.nr"

echo "NullRaster archive, range, recovery, limits, merge lineage, and legacy checks passed"
