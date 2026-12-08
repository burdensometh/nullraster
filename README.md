# NullRaster

NullRaster is a Rust library for interchanging sparse numeric columns. Each absolute row position has one of three states per column. Absent means no field was supplied, explicit null is a supplied empty field, and a signed integer can include zero. Files contain ordered, independently framed row groups with stable column IDs. The library can deliver projected row events or retain a damaged group's original row and byte intervals when its outer framing and row prefix remain verifiable.

## Run

```sh
cargo test --locked --offline
cargo build --release --locked --offline
sh scripts/smoke.sh target/release/nullraster
```

Rust 1.85 or newer is sufficient. There are no crate dependencies, services, or network requirements. The shell smoke check uses the standard Debian command-line utilities. Run it from the repository root.

```sh
target/release/nullraster pack samples/telemetry.tsv sample.nr
target/release/nullraster export --stream --chunk 1 sample.nr output.tsv
target/release/nullraster export --range 11:22 --columns 7,2,7 --evidence sample.nr range.tsv
target/release/nullraster verify range.tsv
target/release/nullraster inspect --index required sample.nr
target/release/nullraster audit-archive sample.nr
# Result columns only (7,2); the filter reads unexported column 19 and column 2.
target/release/nullraster export --columns 7,2 \
  --filter '19-,7>0' --filter-mode and sample.nr filtered.tsv
target/release/nullraster verify filtered.tsv
```

Input and output can use standard streams where the operation can run sequentially. Output paths require a new file and a filesystem that supports adjacent hard links. The CLI stages file outputs before publishing a completed result. Standard output can already contain a prefix when a later record fails. A consumer should read the exchange footer before treating a transfer as complete.

## Reading and recovery

The library exports `archive::StreamReader` for arbitrary chunks and `archive::SeekReader` for half-open row windows. A requested projection controls column order and can repeat an ID. Omitted columns produce absent cells. Readers validate every stored column in a selected group, even when it has no output slots. With a range, ignored groups still have their framing and row prefix checked. Their remaining payload is outside the checked scope. Seek readers avoid reading that payload. Streaming readers consume the bytes without a full payload reservation.

`Damage::Report` reports recoverable in-scope payload damage as a gap. Resource limits, failed reads, missing schema, damaged outer boundaries and unreliable row intervals are terminal. Gaps carry the fault category, absolute source byte offset and clipped row interval. Natural gaps between valid groups remain unrepresented. CLI errors render as `category@offset detail`. Text verification uses its own physical offsets for problems in an exchange. `inspect` describes structural evidence. `audit-archive` validates group payloads and lists damaged groups with their source positions.

Seek readers accept a required index or rebuild from the schema and checked frame boundaries. They validate a stored index against physical group headers and independently checked row prefixes. Recovery does not scan for marker-like bytes inside arbitrary payloads. `repair-index` checks source groups before copying the original group region into a new archive and appending rebuilt metadata. Treat archive inputs as immutable during a read or repair. CRC is an integrity check for this local exchange format.

## Filtered inspection export

`export --filter COND[,COND...]` selects rows with predicates on column IDs. Each condition is one of `ID>INTEGER` (strict numeric greater-than against the decoded, multiplier-applied value), `ID~` (explicit null, the `~` cell) or `ID-` (absent/not supplied, the `-` cell, including a column omitted by a whole group). Keyword forms such as `7:gt:100`, `2:null`, `19:absent` and the shorthand flags `--gt SPEC`, `--null ID`, `--absent ID` are also accepted; `--filter` and the shorthand flags may be repeated. `--filter-mode and` (default, intersection) requires every condition; `--filter-mode or` (union) requires at least one. `--where` and `--combine` are aliases.

The projection (`--columns`, or the full schema by default) controls only the `P` result columns and the order and repetition of `D` cells; a filter column that is not projected is still decoded for evaluation and never appears in the output unless its ID is also in `--columns`. `D` records keep the absolute original row number and the requested column order. Every valid row in the effective window is classified exactly once: a passing row is emitted as `D`, a failing row as an `X  row` record inside its group's `B` batch, and a row inside a damaged group is emitted as a `G` gap when `--damage report` is set and cannot be judged. Valid groups before and after a damaged group are filtered normally in both seek and streaming modes. The exchange carries the canonical `F  combine  spec` descriptor after the `P` lines and the `E  events  rows  lost  excluded  digest` footer; `verify` re-checks the descriptor, every `X` position and the digest, and prints `excluded` alongside `rows` and `lost`. Consumers can list the three populations directly with `awk -F '\t' '$1=="D" || $1=="X" || $1=="G"'`. A filtered exchange cannot be fed to `pack --exchange`, because its `X` rows carry no cells and would lose data. The library equivalent is `rows::Filter` / `rows::Condition` in `rows::Query::filter` and `delivery::apply_filter`; `export_seek` and `export_stream` perform the classification.

## Writing and evidence

`archive::ArchiveWriter` accepts dense row groups or sparse column intervals. Dense text starts with `NRINPUT`, a version and a column count. Sparse text starts with `NRSPARSE` and the same schema. See the three files in [samples](samples) and the [wire format](FORMAT.md). `pack --exchange` accepts a completed exchange with unique projected column IDs and no damage gaps.

Use `--max-frame`, `--max-columns`, `--max-rows`, `--max-cells`, `--max-groups`, `--max-line`, `--max-working` and `--max-work` for bounded operations. The working-set counter describes logical frame and row buffers. Physical bytes count actual input reads, including duplicate metadata reads in seek or repair. The exchange verifier checks record ordering, requested bounds, duplicate slot equality, the filter descriptor and the final digest. For a narrow export, the report only covers delivered, filter-excluded or explicitly damaged rows.
