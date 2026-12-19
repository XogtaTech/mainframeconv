# Changelog

This file starts at v1.2.0; earlier releases (v1.1.0, v1.1.1) are described
in their GitHub release notes.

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
