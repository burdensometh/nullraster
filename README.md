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
printf 'NRBATCH\t1\nR\tone\t11:22\t7,2,7\nR\ttwo\t*\t7\n' > requests.tsv
target/release/nullraster batch --spec requests.tsv --outdir batch-out --evidence sample.nr
target/release/nullraster verify batch-out/one.nrx
```

Input and output can use standard streams where the operation can run sequentially. Output paths require a new file and a filesystem that supports adjacent hard links. The CLI stages file outputs before publishing a completed result. Standard output can already contain a prefix when a later record fails. A consumer should read the exchange footer before treating a transfer as complete.

## Reading and recovery

The library exports `archive::StreamReader` for arbitrary chunks and `archive::SeekReader` for half-open row windows. A requested projection controls column order and can repeat an ID. Omitted columns produce absent cells. Readers validate every stored column in a selected group, even when it has no output slots. With a range, ignored groups still have their framing and row prefix checked. Their remaining payload is outside the checked scope. Seek readers avoid reading that payload. Streaming readers consume the bytes without a full payload reservation.

`Damage::Report` reports recoverable in-scope payload damage as a gap. Resource limits, failed reads, missing schema, damaged outer boundaries and unreliable row intervals are terminal. Gaps carry the fault category, absolute source byte offset and clipped row interval. Natural gaps between valid groups remain unrepresented. CLI errors render as `category@offset detail`. Text verification uses its own physical offsets for problems in an exchange. `inspect` describes structural evidence. `audit-archive` validates group payloads and lists damaged groups with their source positions.

Seek readers accept a required index or rebuild from the schema and checked frame boundaries. They validate a stored index against physical group headers and independently checked row prefixes. Recovery does not scan for marker-like bytes inside arbitrary payloads. `repair-index` checks source groups before copying the original group region into a new archive and appending rebuilt metadata. Treat archive inputs as immutable during a read or repair. CRC is an integrity check for this local exchange format.

## Batch queries

`batch` serves many receivers from one archive read. A request is its own half-open window (`*` for the whole archive or `START:END`, which may be empty) and its own ordered column list; an ID may repeat and an empty list is a zero-width projection. The request list may arrive in any order: every result is aligned with the request's list position and tagged in the report, while physical groups are always scanned in archive order.

The engine opens the archive and index once. For each physical group it computes the intersections with all requests, reads the group frame bytes once and decodes the group once against the union of the selected columns and the bounding window of the intersections. The shared matrix is then reprojected per request into that request's window and slot order, so overlapping windows and repeated columns never cause a second physical read or decode. The shared `Evidence` ledger (`physical_bytes`, `payload_bytes`, `groups_decoded`, `raw_cells`, `work` and the per-kind work counters) books each shared operation exactly once; per-request rows, cells and gap rows are reported separately in the `batch_request` evidence lines and in the structured `RequestTally`.

Each request receives an independent, standard `NREX` exchange: `batch --spec requests.tsv --outdir DIR` writes `DIR/TAG.nrx` through the same staging-and-hard-link publication as other outputs, and each file closes with its own digest footer and passes `verify`. An empty or out-of-archive window still produces a complete `E 0 0 0 <digest>` exchange whose manifest records the requested window and projection. With `--damage report` (the batch default), a damaged group produces one `G` record per intersecting request whose row interval is that request's clipped intersection and whose fault category and original source offset are unchanged; requests not intersecting the bad group are unaffected. `--damage stop` makes the shared scan terminal and publishes no outputs. `--request 'TAG|WINDOW|COLUMNS'` may be repeated as an alternative to a spec file; omitting the column field selects every schema column. The library entry points are `nullraster::batch::run_batch` (collected `BatchReport` with per-request `Event` streams and sealed `Summary`) and `nullraster::batch::export_batch` (one `ExchangeWriter` per caller-supplied writer). The request-list text form is documented in [FORMAT.md](FORMAT.md#batch-request-lists).

## Writing and evidence

`archive::ArchiveWriter` accepts dense row groups or sparse column intervals. Dense text starts with `NRINPUT`, a version and a column count. Sparse text starts with `NRSPARSE` and the same schema. See the three files in [samples](samples) and the [wire format](FORMAT.md). `pack --exchange` accepts a completed exchange with unique projected column IDs and no damage gaps.

Use `--max-frame`, `--max-columns`, `--max-rows`, `--max-cells`, `--max-groups`, `--max-line`, `--max-working` and `--max-work` for bounded operations. The working-set counter describes logical frame and row buffers. Physical bytes count actual input reads, including duplicate metadata reads in seek or repair. The exchange verifier checks record ordering, requested bounds, duplicate slot equality and the final digest. For a narrow export, the report only covers delivered or explicitly damaged rows.
