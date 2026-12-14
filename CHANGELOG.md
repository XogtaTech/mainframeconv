# Changelog

mainframeconv has no tagged releases yet (see README, "Status"); this file
records changes from here on.

## Unreleased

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
