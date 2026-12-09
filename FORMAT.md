# NullRaster archive format

Integer fields use little-endian byte order. Offsets and row coordinates are zero-based unsigned byte and row positions. Ranges are half-open. Each file starts with the eight bytes `NULLRAS\n`. A schema frame follows, then zero or more group frames, optionally an index frame and a footer. CRC fields use CRC-32/ISO-HDLC as in zlib. There is no padding between frames. CRCs detect accidental damage.

| Frame offset | Size | Field |
| --- | --- | --- |
| 0 | 1 | Kind, 1 schema, 2 group, 3 index, 4 provenance |
| 1 | 3 | Reserved zeros |
| 4 | 4 | Payload byte length |
| 8 | 4 | Payload CRC |
| 12 | 4 | CRC of the first 12 frame header bytes |
| 16 | Declared length | Payload |

Schema payloads contain a version byte, a reserved zero, a u16 column count and a list of columns. A column contains a u16 ID, a u8 name length and that many identifier bytes. IDs are positive and unique. Names are unique ASCII identifiers of 1–48 bytes, allowing letters, digits, underscore, dash and period. Schema order controls the default projection.

A group prefix contains a u64 row start, u32 positive row count, u16 count of stored columns, u16 reserved zero, and a CRC covering the preceding 16 prefix bytes. Groups are ordered and cannot overlap. An omitted column is absent throughout that group. Each stored column begins with the following fields, followed immediately by its state section and value section.

| Offset within column | Size | Field |
| --- | --- | --- |
| 0 | 2 | Positive schema column ID |
| 2 | 1 | Value codec |
| 3 | 1 | Optional multiplier flag |
| 4 | 4 | Signed multiplier, zero when flag is zero |
| 8 | 4 | State section length |
| 12 | 4 | Value section length |

State sections use a tag followed by a positive canonical unsigned base-128 length. Tags are 0 absent, 1 explicit null and 2 value. Adjacent equal state tags are merged. The sum of run lengths equals the group row count. A value token exists only for a value slot. Each section must end exactly at its declared extent. Multiple records for the same stored column ID are invalid.

Version 1 uses codec 0, fixed signed i64 tokens and no multiplier. Version 2 offers codec 1 for absolute ZigZag varints and codec 2 for an absolute initial ZigZag value and signed ZigZag differences. Delta state is the preceding **raw numeric** token result; absent and null leave it unchanged. Each column in each group has independent delta state. Multiplier flag 1 names an exact, nonzero signed integer multiplier. The decoder applies it after reconstructing raw values. Checked arithmetic is used for both operations.

The index payload has a u32 entry count then 32 bytes per entry. An entry consists of u64 row start, u64 row end, u64 frame offset, u32 frame length including the header, and u32 group payload CRC. Entries enumerate every group in physical order. The 20-byte footer contains `NRTX`, u64 index offset, u32 total index frame bytes and a CRC of the preceding 16 footer bytes.

### Merge provenance frame (kind 4)

A `merge` output is an ordinary indexed archive whose groups are re-encoded in the first shard's schema order, with one kind-4 provenance frame placed immediately after the last group frame and before the index frame. Readers that only decode rows verify and skip this frame; the index still binds directly to the group region. The provenance payload begins with u8 catalog version `1`, then u16 source count. Each source record contains: u16 ordinal, u32 UTF-8 name length and name bytes (the path as supplied to `merge`), u64 source file size, u64 FNV-1a-64 fingerprint of the complete source bytes (basis `0xcbf29ce484222325`, prime `0x100000001b3`), u8 schema version, u16 column count and that many `u16 ID, u8 name length, name bytes` columns in the source's own order, and u32 decoded group count. After the sources comes a u32 record count and one record per merged group: u16 source ordinal; u64/u64 source row start/end; u64 source frame offset, u64 source frame end and u32 source payload CRC; then u64/u64 merged row start/end and u64 merged frame offset, u64 merged frame end and u32 merged payload CRC. All integers are little-endian and every section must be consumed exactly. The `provenance` command walks frames physically and prints these tables; `repair-index` copies only the group prefix and therefore drops the provenance frame when it rebuilds metadata.

Merging requires every shard to declare the same positive column IDs with identical ID→name mappings; schema column order may differ. Groups are decoded with the full three-state model (so omitted columns stay absent and supplied empty fields stay explicit null; multipliers and codecs are normalized to logical signed values) and re-encoded. All groups are sorted by absolute row start; half-open ranges from different shards must not overlap (adjacent or gapped ranges are allowed). Any schema disagreement, cross-shard overlap or damaged/unreadable group aborts the merge with the source name/ordinal, row interval and byte offset; the CLI stages the output and publishes the path only after success, so a failed merge leaves no target archive.

## Text forms

Text lines are tab-separated and newline-terminated. A cell is `-` for absent, `~` for null, or a canonical signed decimal integer. `NRINPUT` is followed by version and schema count on the same line. Schema lines are `C  id  name`. A group starts with `G  start  row_count` and may have `id=factor` fields. Rows are `D  absolute_row  cells...`. `NRSPARSE` uses the same schema, then `G  start  end  stored_columns`, a `C  id  factor  segment_count` record per stored column, and `S  start  end  cell` records for explicit null or numeric ranges. Unspecified sparse positions are absent.

Exchange headers start with `NREX  1  archive_version` plus `*` or the requested start and end. A `C  count` line precedes exactly that many `P  id  name` lines in output slot order. Each data batch starts with `B  row_start  row_end  file_offset  file_end  payload_crc`, followed by the corresponding `D` records. A gap uses `G` and the same extent fields, then a fault code and original fault offset. An `E  events  rows  lost  digest` footer closes the exchange. The digest is FNV-1a with its 64-bit offset basis. It covers archive version, projection and effective window, then the canonical binary representations of the extents, states, numeric values and gap categories and positions. It supports internal consistency checking.
