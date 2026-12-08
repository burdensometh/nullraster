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

# Filtered inspection export: only result columns are projected while filter
# conditions may name unexported measurement columns.
"$tool" pack samples/telemetry.tsv "$tmp/filter.nr"
"$tool" export --seek --index required --columns 7 \
    --filter '7>100000,2~' --filter-mode or \
    "$tmp/filter.nr" "$tmp/filter-or.tsv"
awk -F '\t' '$1 == "D" {print}' "$tmp/filter-or.tsv" >"$tmp/filter-d.tsv"
printf 'D\t10\t100000\nD\t12\t100002\nD\t21\t-5\n' >"$tmp/filter-d-expected.tsv"
cmp "$tmp/filter-d.tsv" "$tmp/filter-d-expected.tsv"
awk -F '\t' '$1 == "X" {print $2}' "$tmp/filter-or.tsv" >"$tmp/filter-x.tsv"
printf '11\n20\n22\n' >"$tmp/filter-x-expected.tsv"
cmp "$tmp/filter-x.tsv" "$tmp/filter-x-expected.tsv"
awk -F '\t' '$1 == "F" && $2 == "or" && $3 == "7>100000,2~" {found=1} END {exit !found}' "$tmp/filter-or.tsv"
"$tool" verify "$tmp/filter-or.tsv" >"$tmp/filter-verify.tsv"
awk -F '\t' '$1 == "rows" && $2 == 3 {found=1} END {exit !found}' "$tmp/filter-verify.tsv"
awk -F '\t' '$1 == "excluded" && $2 == 3 {found=1} END {exit !found}' "$tmp/filter-verify.tsv"

# Intersection (default AND), one-byte streaming, strict greater-than.
"$tool" export --stream --chunk 1 --columns 7 --filter '7>0,2~' \
    "$tmp/filter.nr" "$tmp/filter-and.tsv"
awk -F '\t' '$1 == "D" {print}' "$tmp/filter-and.tsv" >"$tmp/filter-and-d.tsv"
printf 'D\t10\t100000\n' >"$tmp/filter-and-expected.tsv"
cmp "$tmp/filter-and-d.tsv" "$tmp/filter-and-expected.tsv"
awk -F '\t' '$1 == "X" {c++} END {exit c != 5}' "$tmp/filter-and.tsv"
"$tool" verify "$tmp/filter-and.tsv" >/dev/null

# Explicit-null and absent predicates on columns that stay unexported.
"$tool" export --columns 7 --filter '2~' "$tmp/filter.nr" "$tmp/filter-null.tsv"
awk -F '\t' '$1 == "D" {print $2}' "$tmp/filter-null.tsv" | tr '\n' ' ' | grep -q '10 21'
"$tool" export --columns 7 --filter '19-' "$tmp/filter.nr" "$tmp/filter-absent.tsv"
awk -F '\t' '$1 == "D" {c++} END {exit c != 6}' "$tmp/filter-absent.tsv"

# Repeated filter flags accumulate; shorthand flags and aliases work.
"$tool" export --columns 7 --filter '7>100000' --filter '7~' --filter-mode or \
    "$tmp/filter.nr" "$tmp/filter-repeat.tsv"
awk -F '\t' '$1 == "D" {print $2}' "$tmp/filter-repeat.tsv" | tr '\n' ' ' | grep -q '11 12 22'
"$tool" export --columns 2 --gt '7:100000' "$tmp/filter.nr" "$tmp/filter-gt.tsv"
awk -F '\t' '$1 == "D" {print}' "$tmp/filter-gt.tsv" >"$tmp/filter-gt-d.tsv"
printf 'D\t12\t0\n' >"$tmp/filter-gt-expected.tsv"
cmp "$tmp/filter-gt-d.tsv" "$tmp/filter-gt-expected.tsv"

# Unknown filter columns are operation errors and publish no output file.
if "$tool" export --filter '99>1' "$tmp/filter.nr" "$tmp/should-not-exist.tsv" 2>"$tmp/filter-bad.log"; then
    echo "unknown filter column was accepted" >&2
    exit 1
fi
grep '^column@0' "$tmp/filter-bad.log" >/dev/null
test ! -e "$tmp/should-not-exist.tsv"

echo "NullRaster archive, range, recovery, limits, filter, and legacy checks passed"
