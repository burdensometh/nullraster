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

# Alternating values and nulls must trigger automatic frame grouping: every
# group payload stays within --max-frame, and absolute rows and tri-state cells
# survive stream reading with the same receiver cap.
cat >"$tmp/alt-split.tsv" <<'EOF'
NRINPUT	2	1
C	1	signal
G	0	12
D	0	100000
D	1	~
D	2	100001
D	3	~
D	4	100002
D	5	~
D	6	100003
D	7	~
D	8	100004
D	9	~
D	10	100005
D	11	~
EOF
"$tool" pack --max-frame 64 --no-index "$tmp/alt-split.tsv" "$tmp/alt-split.nr"
"$tool" inspect --index recover --max-frame 64 "$tmp/alt-split.nr" >"$tmp/alt-inventory.tsv" 2>/dev/null
awk -F '\t' '$1 == "group" {next} $1 ~ /^[0-9]+$/ {payload=$5-$4-16; if (payload > 64) {print "group payload " payload " exceeds 64" > "/dev/stderr"; exit 1}; groups++} END {if (groups < 2) {print "expected automatic split groups" > "/dev/stderr"; exit 1}}' "$tmp/alt-inventory.tsv"
"$tool" export --stream --chunk 1 --max-frame 64 "$tmp/alt-split.nr" "$tmp/alt-split-exchange.tsv"
awk -F '\t' '$1 == "D" {print}' "$tmp/alt-split-exchange.tsv" >"$tmp/alt-rows.tsv"
printf 'D\t0\t100000\nD\t1\t~\nD\t2\t100001\nD\t3\t~\nD\t4\t100002\nD\t5\t~\nD\t6\t100003\nD\t7\t~\nD\t8\t100004\nD\t9\t~\nD\t10\t100005\nD\t11\t~\n' >"$tmp/alt-expected.tsv"
cmp "$tmp/alt-rows.tsv" "$tmp/alt-expected.tsv"

# When even one row cannot fit, the error names the absolute row and the
# failed pack must not leave a published archive behind.
cat >"$tmp/row-too-big.tsv" <<'EOF'
NRINPUT	2	1
C	1	s
G	10	4
D	10	~
D	11	~
D	12	0
D	13	~
EOF
if "$tool" pack --max-frame 38 "$tmp/row-too-big.tsv" "$tmp/row-too-big.nr" 2>"$tmp/row-too-big.log"; then
    echo "single-row overflow pack unexpectedly succeeded" >&2
    exit 1
fi
grep '^limit@12 ' "$tmp/row-too-big.log" >/dev/null
grep 'absolute row 12' "$tmp/row-too-big.log" >/dev/null
test ! -e "$tmp/row-too-big.nr"
echo "Frame-bounded grouping and absolute-row overflow checks passed"

echo "NullRaster archive, range, recovery, limits, and legacy checks passed"
