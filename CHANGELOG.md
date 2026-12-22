# Changelog

This file starts at v1.2.0; earlier releases (v1.1.0, v1.1.1) are described
in their GitHub release notes.

## v1.5.1 — 2026-12-22

### Fixed

- `go install github.com/xogtatech/mainframeconv/cmd/mainframeconv@v1.5.1`
  works; it was checkout-only (iteration-17 low "avro replace blocks
  `go install @version`"). go.mod no longer replaces hamba/avro: avroguard
  v0.2.1 requires the XogtaTech fork under its own module path,
  `github.com/xogtatech/avro/v2` v2.32.0, so every build of mainframeconv and
  every module that requires it decodes Avro with the GO-2026-5046/5047/5048
  fixes.

## v1.5.0 — 2026-12-21

### Security

- `-to-ebcdic` reads Avro input through avroguard instead of goavro. goavro
  allocated whatever a file declared: a 108-byte file claiming a 1.5 GB block,
  or an array claiming 100 million elements, made the reader allocate about
  1.5 GB before failing. avroguard checks every declared block size, record
  count, array and map element count and string or bytes length against its
  limits before allocating, and refuses the file with the bound it broke
  (`convert.ErrAvroLimit`); runs of empty blocks are bounded too. New `-avro-max-records` and `-avro-max-bytes`
  bound the whole file; library callers set `WriteOptions.AvroLimits`.
  hamba/avro, which avroguard decodes with, is replaced by the XogtaTech fork
  that carries GO-2026-5046/5047/5048.

- CONTRIBUTING.md says what `ci/check.sh` needs from the network, and how to run
  it air-gapped.

### Changed

- Dependencies at their releases: avroguard v0.2.0 (was the pseudo-version
  at commit `64a5161`) and gomainframe v1.5.0, whose layout sizes are checked
  and whose ODO counts must fit the record (D-03).
- Install from a checkout of the tag (`go install ./cmd/mainframeconv`):
  the hamba/avro `replace` makes `go install …@version` refuse the module.

## v1.4.0 — 2026-12-21

### A plain-http `s3_endpoint` is warned and recorded; a malformed one is refused

- `-O s3_endpoint=http://…` was accepted without a word. It is still accepted
  (the store is the customer's, and so is its TLS choice), but every run now
  prints `warning: s3_endpoint … is plain http` to stderr, `-to-ebcdic`
  records it in the `warnings` array of its report (text and `-report` JSON),
  and `config.Config.Warnings()` / `storage.Config.Warnings()` expose it to
  library callers for their own evidence.
- An endpoint that is not one is refused when options are parsed and again by
  the S3 client (for callers that build `storage.Config` directly): no scheme,
  a scheme other than http/https, no host, a query or fragment, or
  credentials in the URL. Credentials come from the SDK chain only.

### DB2 VARGRAPHIC reads its length in characters

- A DB2 VARGRAPHIC column's 2-byte length counts double-byte characters, not
  bytes. The Parquet writer read it as bytes and kept half the value; Avro,
  JSON, JSONL and CSV (through gomainframe's canon) ignored it and wrote the
  prefix and the stale bytes past the value. All formats now write exactly
  the characters the prefix names. gomainframe moves to v1.4.1, the release
  with the fix, which also writes VARGRAPHIC
  correctly in the reverse direction.

### Integers are never wrapped

- **`COMP-5` is typed for its storage.** A `COMP-5` item holds its whole
  binary range, not its PICTURE's digits, but its Parquet and Avro type
  followed the digits: `PIC 9(9) COMP-5` was `int32`, so 4,294,967,295 was
  written as -1. It is now `int64` (Avro `long`); `PIC 9(18) COMP-5` is
  `decimal128(20, 0)` (Avro `decimal`). Signed `COMP-5` up to 4 bytes stays
  `int32`.
- **A value past its column is refused.** A `COMP`, `COMP-4` or `BINARY`
  value with more digits than its PICTURE allows (data written under
  `TRUNC(BIN)`) that does not fit its `int32` or `int64` column was wrapped
  into a different number on both the column and record paths; it is now an
  error naming the field, under the field-error policy like any other.
- The column path hands a block whose text could pass Arrow's 2 GiB string
  offsets to the general path instead of building it.
- `to-ebcdic -report` writes its report 0640, like every output: its control
  sums come from the data.
- A decimal scale too large for an `int32` is refused like any other scale
  Parquet cannot declare. Narrowing it wrapped it first, so a PICTURE scale
  of 2^32+1 became a valid-looking `decimal(38,1)`.

## v1.3.0 — 2026-12-19

### Platform floor: Cloudera Base on premises 7.3.1 SP3

- The Parquet writer is back on arrow-go's defaults: format version 2.6 in
  the footer and v1 data pages, Snappy unless `compression` says otherwise.
  The footer 1.0 setting written for Impala 4.0 (CDP 7.1.9) and the test
  that pinned it are gone. Impala 4.4 and later, Spark 3.5 and Parquet 1.12
  readers accept these files.
- README "Supported platforms": the floor is Cloudera Base on premises 7.3.1
  SP3 (7.3.1.500) or later, tested up to 7.3.5.0. CDP 7.1.9 and 7.3.1 before
  SP3 are not supported (Impala 4.0, Spark 3.4 or older); upgrade to 7.3.1
  SP3.

### `flatten_groups`

- New option, Parquet only: `-O flatten_groups=true` writes each leaf of a
  group as a top-level column named by its path (`05 CUST-ADDR. 10 CITY`
  becomes `cust_addr_city`) instead of the group as a struct. A group that
  OCCURS stays a list of structs. A path that collides with a column the
  copybook names at the top level takes the numeric suffix, not the
  top-level column. `rename` and `drop` then name the columns as written.
  Refused with `keep_original` and with non-Parquet output.
- Library: `parquetw.Columns(root, bhv)` lists the data columns a file is
  written with, under the names the writer gives them, for a caller whose
  manifest or table schema has to agree with the file.
  `parquetw.Behaviour.FlattenGroups` and `Behaviour.Rename`,
  `config.Config.FlattenGroups`.

## v1.2.1 — 2026-12-19

### Changed

- Dependencies, for published advisories: Apache Thrift v0.24.0 (through
  the Parquet writer), golang.org/x/net v0.64.0, gRPC v1.83.2,
  golang.org/x/crypto v0.60.0 and golang.org/x/sys v0.50.0. No change in
  behaviour.

## v1.2.0 — 2026-12-14

### Fix: OCCURS DEPENDING ON in Avro, CSV, JSON and JSONL

- A copybook with `OCCURS ... DEPENDING ON` converted to Parquet but failed
  in every other output format with `canon: field "X" out of bounds`. Those
  formats decode each record with gomainframe's `canon.DecodeOneRecord`,
  which laid every ODO table out at its maximum size, so a shorter table put
  each later field past the end of the record. Fixed in gomainframe; this
  release requires that fix. Every format now reads the same rows, and a
  counter above the table's maximum fails with `writing record N: canon: ODO
  count C for "T" exceeds maximum M` in every format.
- `go.mod` pins a gomainframe pseudo-version from its `odo-read` branch
  until gomainframe tags a release with the fix; the pin then moves to that
  tag.

### Fix: `-emit json` honours the framing options

- `-emit json` dropped every framing `-O` option: `is_rdw_big_endian`,
  `is_bdw_big_endian`, `rdw_adjustment`, `bdw_adjustment`,
  `is_rdw_part_of_record_length`, `record_start_offset`,
  `record_end_offset`, `minimum_record_length`, `maximum_record_length`,
  `ignore_spanned_flag`, `file_start_offset`, `file_end_offset`, and also
  `copybook_format` and `record_name`. A file that converted to Parquet
  failed as JSON (`reader: short RDW record`), or decoded its header bytes
  as data. All of them now reach the decoder, as on the Parquet path.

### Writing mainframe files: `-to-ebcdic`

- New reverse mode: `mainframeconv -to-ebcdic -copybook C -data ROWS -out FILE`
  reads CSV, JSON, JSONL, Parquet or Avro and writes the EBCDIC data file the
  copybook (or a DB2 LOAD card, `-loadcard`) describes, fixed, RDW or
  BDW-blocked, in any code page the reading side supports.
- Write policies, strict by default: `-text-overflow`, `-unmappable`,
  `-rounding`, `-on-missing`, `-filler`, `-trunc-bin`, `-positive-sign`,
  `-unsigned-sign`, `-redefine`, `-reject-unknown`, `-block-size`,
  `-input-format`, `-report`.
- A run report (records written, the sum of every numeric field, read back
  from the bytes written) goes to stderr, and with `-report` to a JSON file.
- Library: `convert.RunToEBCDIC`, `convert.WriteOptions`, `convert.Report`,
  `convert.InputFormatFromPath`.
- Requires the gomainframe encoder. Until gomainframe tags a release with it,
  `go.mod` pins a gomainframe pseudo-version from its `ebcdic-write` branch;
  gomainframe is released first, then this pin moves to that tag.
