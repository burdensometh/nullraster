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
target/release/nullraster export --columns 7=raw,2,7=copy sample.nr aliased.tsv
target/release/nullraster pack --exchange aliased.tsv restored.nr
target/release/nullraster verify range.tsv
target/release/nullraster inspect --index required sample.nr
target/release/nullraster audit-archive sample.nr
```

Input and output can use standard streams where the operation can run sequentially. Output paths require a new file and a filesystem that supports adjacent hard links. The CLI stages file outputs before publishing a completed result. Standard output can already contain a prefix when a later record fails. A consumer should read the exchange footer before treating a transfer as complete.

## Reading and recovery

The library exports `archive::StreamReader` for arbitrary chunks and `archive::SeekReader` for half-open row windows. A requested projection controls column order and can repeat an ID. A repeated ID may give each position its own name, as in `--columns 7=raw,2,7=copy`; the exchange records each position's name beside the stable source column ID, so a receiver can tell that two positions draw from the same column. Omitted columns produce absent cells. Readers validate every stored column in a selected group, even when it has no output slots. With a range, ignored groups still have their framing and row prefix checked. Their remaining payload is outside the checked scope. Seek readers avoid reading that payload. Streaming readers consume the bytes without a full payload reservation.

`Damage::Report` reports recoverable in-scope payload damage as a gap. Resource limits, failed reads, missing schema, damaged outer boundaries and unreliable row intervals are terminal. Gaps carry the fault category, absolute source byte offset and clipped row interval. Natural gaps between valid groups remain unrepresented. CLI errors render as `category@offset detail`. Text verification uses its own physical offsets for problems in an exchange. `inspect` describes structural evidence. `audit-archive` validates group payloads and lists damaged groups with their source positions.

Seek readers accept a required index or rebuild from the schema and checked frame boundaries. They validate a stored index against physical group headers and independently checked row prefixes. Recovery does not scan for marker-like bytes inside arbitrary payloads. `repair-index` checks source groups before copying the original group region into a new archive and appending rebuilt metadata. Treat archive inputs as immutable during a read or repair. CRC is an integrity check for this local exchange format.

## Writing and evidence

`archive::ArchiveWriter` accepts dense row groups or sparse column intervals. Dense text starts with `NRINPUT`, a version and a column count. Sparse text starts with `NRSPARSE` and the same schema. See the three files in [samples](samples) and the [wire format](FORMAT.md). `pack --exchange` accepts a completed exchange with no damage gaps. A source column projected at several positions is restored once, under its first position's name. Positions that share a source column must agree on every row, and one position name cannot select different source columns; either conflict rejects the exchange.

Use `--max-frame`, `--max-columns`, `--max-rows`, `--max-cells`, `--max-groups`, `--max-line`, `--max-working` and `--max-work` for bounded operations. The working-set counter describes logical frame and row buffers. Physical bytes count actual input reads, including duplicate metadata reads in seek or repair. The exchange verifier checks record ordering, requested bounds, position name consistency, duplicate slot equality and the final digest. For a narrow export, the report only covers delivered or explicitly damaged rows.
