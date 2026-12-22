# mainframeconv

A pure-Go CLI and library that reads mainframe EBCDIC data files — described by a
COBOL copybook or a DB2 UNLOAD LOAD card — and writes them in the output format
you ask for, and writes EBCDIC back from CSV, JSON, JSONL, Parquet or Avro
([`-to-ebcdic`](#writing-mainframe-files--to-ebcdic)). A single static binary. No
Spark, no JVM, no cgo; runs anywhere.

| Output format | Nested data (groups, OCCURS) | Notes |
| --- | --- | --- |
| **Parquet** (default) | native | columnar; Decimal128 for scaled numerics |
| **Avro** | native | Object Container File; `bytes`/decimal logical type |
| **CSV** | **rejected** | rows are flat — see below |
| **JSON** / **JSONL** | native | one array, or one object per line |

CSV rows are flat, so a copybook containing a group item or an `OCCURS` array is
**rejected before anything is written**, naming every offending field, rather
than silently flattening structure into a cell that a downstream loader would
read as an opaque string. Pass `-csv-flatten-nested` to accept that lossy
behaviour deliberately.

> **Built on [gomainframe](https://github.com/xogtatech/gomainframe).** The
> decode engine — copybook parsing, EBCDIC/DBCS, every numeric format, DB2
> schemas — lives in that standalone library (stdlib + `x/text`, nothing else).
> mainframeconv adds the output writers on top. To decode mainframe data into
> your *own* pipeline instead of a file, import gomainframe directly.

**Status:** the latest release is v1.5.0. Install it from a checkout of the
tag (`git clone --branch v1.5.0 https://github.com/xogtatech/mainframeconv &&
cd mainframeconv && go install ./cmd/mainframeconv`): go.mod replaces
hamba/avro with the XogtaTech fork that carries GO-2026-5046/5047/5048, and
`go install …@version` refuses a module with a `replace`. Read CHANGELOG.md before moving between releases. The exported Go packages (`convert`, `config`, `parquetw`,
`avrow`, `storage`) are consumed by other XogtaTech modules by release tag
and changed compatibly. Security reports go to security@xogtatech.com
([SECURITY.md](SECURITY.md)).

---

## Contents

- **[User Guide](USERGUIDE.md)** — start here if you have an EBCDIC file and a copybook
- [Install](#install) · [Quick start](#quick-start)
- Guides: [CLI](#guide-the-cli) · [Go library](#guide-the-go-library) · [Cookbook](#guide-cookbook)
- [Writing mainframe files (`-to-ebcdic`)](#writing-mainframe-files--to-ebcdic)
- Reference: [What it decodes](#what-it-decodes) · [Output formats](#output-formats) · [Parquet types](#parquet-type-mapping) · [Record formats](#record-formats) · [Options](#option-reference)
- [Supported platforms](#supported-platforms) · [Building & releases](#building--cross-platform-releases) · [Code pages](#adding-code-pages) · [Testing](#testing--validation) · [Security](#security--file-permissions) · [Project layout](#project-layout) · [Dependencies](#dependencies)

---

## Install

```bash
go mod tidy                   # resolves gomainframe, arrow-go, goavro and the storage SDKs
go build ./cmd/mainframeconv  # or: make build   (static, versioned binary)
```

Requires Go 1.26 (the `go` line in go.mod is `go 1.26.0`). Builds inside
this repository use go1.26.12 (the `toolchain` line in go.mod), so the standard
library carries the current patches. The result is a single static binary with no runtime
dependencies. Prebuilt cross-platform archives: see [releases](#building--cross-platform-releases).

### Behind a module proxy

All dependencies are public modules fetched the normal way. Where outbound
access goes through an internal Go module proxy, point `GOPROXY` at it:

```bash
export GOPROXY=https://<proxy-host>/api/go/go,direct
go mod download
```

## Quick start

```bash
# Fixed-length EBCDIC file -> Parquet, using the default US/Canada code page (cp037):
mainframeconv -copybook customer.cpy -data customer.dat -out customer.parquet

# ...or Avro, or CSV:
mainframeconv -copybook customer.cpy -data customer.dat -out customer.avro -output-format avro
mainframeconv -copybook customer.cpy -data customer.dat -out customer.csv  -output-format csv

# Not sure of the record length? Print what the copybook implies:
mainframeconv -copybook customer.cpy -reclen-only

# Variable-length (RDW) file in a German code page, zstd-compressed:
mainframeconv -copybook cust.cpy -data cust.dat -out cust.parquet -format rdw -codepage cp273 -compression zstd
```

That covers 90% of jobs. The rest of this README is task-oriented guides.

---

## Guide: the CLI

> **ORC is not supported.** Apache ORC's reference implementations are C++ and
> Java; no production-quality pure-Go writer exists. Selecting it returns an
> error that says so and points at Parquet — the closest equivalent, and read by
> Hive, Spark, Impala and Trino alike.

```bash
mainframeconv -copybook C -data D -out O [flags]
```

| Flag | Default | Meaning |
| --- | --- | --- |
| `-copybook` | (required) | Path **or URL** of the COBOL copybook. |
| `-data` | (required for convert) | Path or URL of the EBCDIC data file, `-` for stdin. See [object storage](USERGUIDE.md#8b-reading-and-writing-object-storage). |
| `-out` | (required for convert) | Output path or URL, `-` for stdout — or a directory/prefix when using `-target-part-mb`/`-shards`. |
| `-reclen-only` | | Print the copybook's implied record length and exit (validate F/FB files). |
| `-codepage` | `cp037` | EBCDIC code page (see [code pages](#adding-code-pages)). |
| `-format` | `fixed` | `fixed` (FB) · `rdw` (V) · `bdw` (VB). |
| `-reclen` | `0` | Override the fixed record length; `0` = derive from copybook. |
| `-compression` | `snappy` | `snappy` · `zstd` · `gzip` · `none` (Parquet only). |
| `-output-format` | from `-out` extension, else `parquet` | `parquet` · `avro` · `csv` · `json` · `jsonl`. A `.csv`/`.json`/`.jsonl`/`.avro`/`.parquet` output name selects the writer; a name that contradicts an explicit flag is refused. |
| `-trim` | `true` | Trim trailing spaces/NULs on text fields. |
| `-batch` | `8192` | Rows per Arrow record batch. |
| `-shards` | | In-process parallel shards → `-out` directory. |
| `-byte-range` | | Convert one record-aligned byte range, e.g. `0:1048576`. |
| `-index-slice` | | Convert slice `i/n` (e.g. `3/8`) for external orchestration. |
| `-target-part-mb` | | Write a directory of ~N-MB `part-*.parquet` files. |
| `-O key=value` | | Any of the ~60 ingestion options (repeatable) — see [Options](#option-reference). |
| `-stats` | `true` | After a conversion, print elapsed time, throughput, CPU and peak memory to stderr. |
| `-version` | | Print version and exit. |

Anything not exposed as a dedicated flag is available through `-O key=value`,
e.g. `-O on_short=null -O improved_null_detection=true`.

## Guide: the Go library

Two option styles: a small typed `Options` for common cases, or a full
`config.Config` (built from a `-O`-style map) for everything.

```go
import "github.com/xogtatech/mainframeconv/convert"

// Simple: typed options.
opt := convert.Default()
opt.CodePage = "cp273"
opt.RecordFormat = "rdw"                       // fixed | rdw | bdw
n, err := convert.RunFiles("cust.cpy", "cust.dat", "cust.parquet", opt)

// Streaming (wire into an ingestion pipeline; no temp files):
n, err = convert.Run(copybookText, reader, writer, opt)
```

For the full option surface, build a `config.Config` and use the `*WithConfig`
entry points:

```go
import "github.com/xogtatech/mainframeconv/config"

cfg, err := config.FromOptions(map[string]string{
    "ebcdic_code_page":         "cp500",
    "record_format":            "V",
    "improved_null_detection":  "true",
    "on_short":                 "null",
    "nest_children":            "true",
})
n, err := convert.RunFilesWithConfig("f.cpy", "f.dat", "f.parquet", cfg)
```

Large-file entry points (all take a `config.Config`):

```go
convert.RunFilesSharded(cpy, dat, outDir, cfg, 8)     // 8 parallel in-process shards
convert.RunFilesParted(cpy, dat, outDir, cfg, 128)    // ~128 MB part files
convert.RunFilesRange(cpy, dat, out, cfg, start, end) // one record-aligned byte range
convert.RunFilesIndexSlice(cpy, dat, out, cfg, 3, 8)  // slice 3 of 8

// Your own outputs (an object store, a pipe), rolling to the next one when
// the current reaches ~128 MB. Each returned ShardStat says what one holds.
stats, err := convert.RunShardedWithConfig(copybookText, reader, func(n int) (io.WriteCloser, error) {
    return openPart(n)
}, 128<<20, cfg)
```

### Embedding: hooks and the column path

A program that embeds the converter can go further than the command line.
These are Go fields on `config.Config` with no `-O` key, and apply to Parquet
output only (another `output_format` with any of them set is refused):

| Field | What it does |
|---|---|
| `Transform func(arrow.Record) (arrow.Record, error)` | rewrites each batch before it is written — validation or tokenization in flight, with no cleartext temp file |
| `Rename map[string]string` | writes a column under another name (keyed by the sanitised name); applies to every output format |
| `Drop []string` | leaves columns out entirely (sanitised names); applies to every output format |
| `AddColumns []config.AddedColumn` | constant columns (`string`, `long`, `date`, `timestamp`) appended after the data and generated columns; under `nest_children`, one value per written (parent) row |
| `IcebergFieldIDs bool` | stamps Iceberg field IDs into the Parquet schema, numbered 1.. in written order, nested fields included (struct members, a list and its element, the `nest_children` children list). arrow-go before v18.6.0 drops the IDs of struct and list nodes, so with an older arrow-go linked a schema with nested columns is refused rather than written with an incomplete set |

And these behaviours, off by default, are options (`-O key=value` or the
same-named `Config` fields):

| Option | Effect |
|---|---|
| `fast_path=true` | flat fixed-width layouts are decoded a block of records at a time, column by column. Same values as the record path; the files differ in row-group size and have no dictionary encoding (see `parquet_dictionary`). Layouts it cannot reproduce exactly stay on the record path |
| `fast_path_block_rows=N` | the column path's block (and row-group) size; default 16384 |
| `parquet_dictionary=off\|text` | `off` turns Parquet dictionary encoding off everywhere; `text` turns it on for text columns on the column path |
| `parquet_skip=true` | lets `on_record_error=skip` drop a bad record from Parquet output — the half-built row is taken back out and the rows around it are kept. Without it skip is refused for Parquet |
| `failed_output=keep` | a failed run leaves its local output: a valid Parquet file of the rows before the failure. The default (`delete`) removes it, so no downstream job mistakes a failure for an empty extract |

`import _ "github.com/xogtatech/mainframeconv/parquetw/fastsnappy"` swaps in a
faster Snappy encoder for every Parquet file the program writes — standard
Snappy, a few percent larger, about twice as fast to write.

## Guide: cookbook

Task-oriented recipes. CLI shown; each maps to a `config`/`Options` field.

**Variable-length records (RDW / BDW).**
```bash
mainframeconv -copybook c.cpy -data c.dat -out c.parquet -format rdw
# BDW blocked files: -format bdw. Endianness/length adjustments:
mainframeconv ... -O is_rdw_big_endian=true -O rdw_adjustment=-4
```

**Pick a code page** (national, euro, or East-Asian DBCS):
```bash
mainframeconv ... -codepage cp297     # France
mainframeconv ... -codepage cp1147    # France, euro
mainframeconv ... -codepage cp939     # Japanese (after generating the table, see below)
```

**OCCURS and OCCURS DEPENDING ON.** Fixed `OCCURS` become Parquet `LIST`
automatically. Variable `OCCURS ... DEPENDING ON` resolve the count from the
named field at decode time (single, multiple, and nested ODO all supported) —
no flags needed.

**Multisegment / multi-record-type files.** Point mainframeconv at the discriminator
field; it selects the matching REDEFINES layout per record and can emit segment
and record IDs:
```bash
mainframeconv ... -O segment_field=REC-TYPE \
             -O redefine_segment_id_map='{"01":"CUSTOMER","02":"ADDRESS"}' \
             -O generate_record_id=true
```

**Nested output shape.** `-O nest_children=true` emits nested data as a native
`LIST<STRUCT>` when children are homogeneous, or a `children_json` string column
when heterogeneous. Force one with `-O nest_mode=struct|json`.

**Report-edited and national fields.** `PIC ZZ,ZZ9.99`, `$**,**9.99CR`, etc. are
sized correctly and decoded to a normalized numeric string. `PIC N`/`PIC G`
(DISPLAY-1) double-byte fields decode via the active DBCS code page. Both are
automatic once the field is in the copybook.

**Tolerate short or dirty records.**
```bash
mainframeconv ... -O on_short=null          # null the missing trailing fields (V-files)
mainframeconv ... -O on_short=pad           # or zero-pad to layout width
mainframeconv ... -O on_field_error=null    # null a field that fails to decode instead of failing the run
```

**Big files.** Any of these (mutually exclusive):
```bash
mainframeconv ... -shards 8                  # parallel, in-process, -> out/ dir
mainframeconv ... -target-part-mb 128        # -> dir of ~128 MB part files
mainframeconv ... -byte-range 0:1073741824   # one record-aligned range (external fan-out)
mainframeconv ... -index-slice 3/8           # slice 3 of 8 (external orchestration)
```

### Schema source: copybook **or** DB2 UNLOAD (no copybook)

DB2 (z/OS) UNLOAD has no copybook — its schema is the **LOAD control card** DB2
emits alongside the data. mainframeconv reads it directly; the same decode + Parquet
pipeline handles it, because the card's `POSITION(start:end)` gives absolute
field offsets and the DB2 types map onto decoders mainframeconv already has.

```bash
mainframeconv -loadcard customer.ctl -data customer.dat -out customer.parquet
```

Handled: `CHAR`/`VARCHAR`, `SMALLINT`/`INTEGER`/`BIGINT`, `DECIMAL(p,s)`,
`FLOAT`/`REAL`/`DOUBLE` (HFP by default on z/OS), `DATE`/`TIME`/`TIMESTAMP`,
`GRAPHIC`/`VARGRAPHIC` (DBCS), and nullable columns via `NULLIF(pos)=X'FF'`.
Library entry points: `convert.RunDB2Files(cardPath, dataPath, outPath, cfg)`
and `convert.RunDB2(cardText, in, out, cfg)`.

**Output format.** mainframeconv writes Parquet by default, but the same decode
pipeline feeds any sink:
```bash
mainframeconv -copybook c.cpy -data c.dat -out c.csv   -output-format csv
mainframeconv -copybook c.cpy -data c.dat -out c.jsonl -output-format jsonl   # one JSON object per line
mainframeconv -loadcard t.ctl -data t.dat -out t.json  -output-format json     # works for DB2 unloads too
```
Parquet uses the Arrow writer; csv/json/jsonl decode each record with the
gomainframe library and render the value map (no Arrow), so they're lighter and
stream row-by-row. Nested groups / OCCURS arrays become JSON in a CSV cell, or
native nested objects in JSON.

---

## What it decodes

| COBOL construct | Handling |
| --- | --- |
| `PIC X(n)` / `A(n)` | EBCDIC → UTF-8 string (via code-page table) |
| `PIC N(n)` / `G(n)` (DISPLAY-1) | double-byte (DBCS) → UTF-8, via the mixed code page |
| report-editing `PIC` (`Z 0 , . / B * $ + - CR DB`) | recovered to a normalized numeric string |
| `PIC 9(n)` DISPLAY | zoned decimal; sign in the trailing zone nibble |
| `PIC S9(n)` DISPLAY | signed zoned, including overpunch and `SIGN LEADING`/`SEPARATE` |
| `COMP-3` / `PACKED-DECIMAL` / `COMP-3U` | packed decimal (signed / unsigned) |
| `COMP` / `COMP-4` / `COMP-5` / `BINARY` | two's-complement integer (big- or little-endian `COMP-9`) |
| `COMP-1` / `COMP-2` | IEEE-754 **and** IBM hexadecimal floating point |
| `V` implied decimal, `P` scaling | carried as Parquet `DECIMAL(precision, scale)` |
| `OCCURS n` / `OCCURS DEPENDING ON` | Parquet `LIST` (fixed and variable, incl. nested) |
| group items | Parquet nested `STRUCT` (or JSON, see nesting) |
| `REDEFINES` | overlapping offset; record extended to cover the largest alternative |
| `SYNCHRONIZED` | COMP/COMP-1/COMP-2 aligned on their natural boundary (slack bytes) |
| multisegment / hierarchical | discriminator-driven layout selection + segment/record IDs |
| level 66/88 | ignored (no storage) |

### Parquet type mapping

- alphanumeric / DBCS / report-edited → `string`
- numeric, scale 0, ≤9 digits → `int32`; ≤18 → `int64`; wider → `decimal128`
- numeric, scale >0 → `decimal128(digits, scale)`
- `COMP-5` holds its whole storage, not its PICTURE's digits, and is typed
  for it: `PIC 9(9) COMP-5` (up to 4,294,967,295) → `int64`,
  `PIC 9(18) COMP-5` → `decimal128(20, 0)`; signed items up to 4 bytes stay
  `int32`. Avro follows the same rule (`int`, `long`, `decimal`).
- A `COMP`/`COMP-4`/`BINARY` value with more digits than its PICTURE (data
  written under `TRUNC(BIN)`) that does not fit its column is refused with the
  field's name, never wrapped into another number; declare such a field
  `COMP-5`.
- `COMP-1` / `COMP-2` → `float32` / `float64`
- COBOL `NAME-LIKE-THIS` → `name_like_this` (snake_case) column names

Column names are made distinct within each struct. COBOL allows what Parquet
readers cannot disambiguate — two `FILLER`s in a group, the same data name
twice, or `CUST-ID` beside `CUST_ID` once hyphens become underscores — so the
second and later columns take a numeric suffix (`cust_id`, `cust_id2`) in
copybook order. The same applies to generated columns: if a copybook already
has a `RECORD-ID`, its column keeps that name and `-generate-record-id` emits
`record_id2`. Names are made unique within one struct only, so a name reused in
a different group is left alone, and `field_code_page` is still keyed by the
plain copybook name rather than the suffixed one. The rule is the same on the
column path (`fast_path`). Constant columns added through `AddColumns` keep
the names the caller gave them.

### Record formats

- **fixed (FB)** — every record is the copybook length (auto-derived, or set `-reclen`).
- **rdw (V)** — each record prefixed by a 4-byte Record Descriptor Word (endianness/adjustment configurable).
- **bdw (VB)** — blocked: a Block Descriptor Word per block, RDW per record.
- **D / D2 / T** — ASCII/text line formats (`-O record_format=D`).
- gzip-compressed input is detected/handled transparently.

### Option reference

The full `-O key=value` surface (~60 options: trimming, null detection, ODO
mapping, segment handling, per-field code pages, framing adjustments, …) is
documented in [PARAMETERS.md](PARAMETERS.md).

---

## Writing mainframe files (`-to-ebcdic`)

The other direction: rows in CSV, JSON, JSONL, Parquet or Avro, plus the
copybook (or a DB2 LOAD card), written out as the EBCDIC data file a program
reading that copybook expects. Legacy applications that take mainframe files
as input can then be fed from ordinary data.

```bash
mainframeconv -to-ebcdic -copybook cust.cpy -data cust.csv -out CUST.DAT
mainframeconv -to-ebcdic -copybook cust.cpy -data cust.parquet -out CUST.DAT \
    -format rdw -codepage cp1140 -report cust.report.json
```

- **Columns** are matched to copybook fields by the names the forward
  direction writes (lower case, `-` as `_`; matching ignores case and treats
  `-` and `_` alike), so a file mainframeconv produced converts back. Groups
  are nested objects (Parquet structs, Avro records, JSON objects, or a JSON
  object in a CSV cell); `OCCURS` tables are lists. An `OCCURS DEPENDING ON`
  counter is set from the list's length.
- **Input format** comes from the `-data` extension (`.csv`, `.json`,
  `.jsonl`/`.ndjson`, `.parquet`/`.pq`, `.avro`), or `-input-format`.
- **Avro input is read through avroguard**, which parses the container
  framing itself and checks every declared size and count before anything is
  allocated: a block is at most 64 MiB stored and decompressed and 4,194,304
  records, an array or map at most 4,194,304 elements, a string or bytes value
  at most 16 MiB. A file that claims more is refused with the bound it broke.
  `-avro-max-records` and `-avro-max-bytes` also bound the whole file
  (default: unlimited); library callers set `WriteOptions.AvroLimits`.
- **Output layout** uses the reading flags: `-codepage`, `-format fixed|rdw|bdw`,
  `-reclen`, and the `-O` framing options (`is_rdw_big_endian`,
  `rdw_adjustment`, `record_length_field`, ...), so a file written with a set
  of options reads back with the same set. `-block-size` bounds VB blocks
  (default 32,760).
- **Strict by default.** A value with more digits than its PICTURE, a negative
  value in an unsigned field, extra decimal places, text longer than its
  field, a character the code page lacks, or a missing value stops the run
  with the record number and field name, and no partial output is left
  behind. Each has an opt-in: `-rounding half-up|half-even|truncate`,
  `-text-overflow truncate`, `-unmappable substitute`,
  `-on-missing default|spaces|low-values`. `COMP`/`BINARY` fields follow
  `TRUNC(STD)` unless `-trunc-bin`; `COMP-5` always has its full binary range.
- **Signs and fill**: `-positive-sign C|F`, `-unsigned-sign F|C` (IBM's C/D/F
  by default), `-filler spaces|low-values` for FILLER and padding.
  `-redefine BASE=MEMBER` picks the `REDEFINES` member to write; otherwise it
  is the longest one the row has a value for. `-reject-unknown` refuses
  input columns that name no field.
- **Report**: after a successful run the record count and the sum of every
  numeric field are printed to stderr, read back from the bytes written (so
  they reflect any rounding the options allowed); `-report path` also writes
  them as JSON.

What is tested (`convert/reverse_test.go`): a file with text, zoned, packed,
binary, floating-point, `SIGN SEPARATE`, group and `OCCURS` fields, converted
to each of the five formats and back, comes back byte for byte, with and
without text trimming, and with the expected sums. The field encoders and
their round-trip proof against every gomainframe fixture live in gomainframe
(see its README, "Writing mainframe files"). Nothing has been tested against a
specific program or product that reads mainframe files: check the output with
the program that will consume it before relying on it.

Not written: report-edited PICTUREs and spanned (VS/VBS) records.
`file_start_offset`/`file_end_offset` are refused.

## Output formats

Selected with `-output-format` (or `-O output_format=`), and otherwise by the
`-out` extension — `.parquet`/`.pq`, `.csv`, `.json`, `.jsonl`/`.ndjson`,
`.avro`. Stdout, a shard directory, or any other name keeps the Parquet default.
A filename that contradicts an explicit format is refused rather than silently
resolved: writing Parquet to a name ending `.csv` produces a file that opens as
binary in every tool that trusts the extension.

The decode step is identical for every format — framing, code pages, ODO and
multisegment handling all happen once, in gomainframe — so a given copybook and
data file produce the same values whichever writer you choose.

| Format | Value | Groups / OCCURS | Compression |
| --- | --- | --- | --- |
| Parquet | `parquet` (default) | native struct / list | `snappy`, `zstd`, `gzip`, `none` |
| Avro | `avro` | nested record / array | `snappy`, `deflate`, `zstd`, `none` |
| CSV | `csv` | **rejected** unless `-csv-flatten-nested` | n/a |
| JSON | `json` | native | n/a |
| JSON Lines | `jsonl` (or `ndjson`) | native | n/a |

### Avro type mapping

Every field is a `["null", T]` union, so a short record, a DB2 null indicator or
an `on_field_error=null` decode produces a real Avro null rather than a zero.

| Copybook | Avro |
| --- | --- |
| `PIC X`/`A`, `PIC N`/`G`, report-edited | `string` |
| numeric, scale 0, ≤ 9 digits | `int` |
| numeric, scale 0, ≤ 18 digits | `long` |
| numeric, scale > 0, or > 18 digits | `bytes` with `logicalType: decimal` |
| `COMP-1` / `COMP-2` | `float` / `double` |
| `DECFLOAT` | `string` (exact, arbitrary precision) |
| group item | nested `record` |
| `OCCURS` / `OCCURS DEPENDING ON` | `array` |

Scaled numerics never pass through a float: the library hands them over as exact
decimal strings, which become the decimal logical type's unscaled value
directly.

Avro requires the fields of a record to have distinct names, and COBOL does not:
a group can hold two `FILLER`s, the same data name twice, or names such as
`CUST-ID` and `CUST_ID` that collide once hyphens become underscores. Where that
happens the second and later fields take a numeric suffix — `cust_id`,
`cust_id2`, `cust_id3` — in copybook order. Names are made unique within one
record only, so the same name reused in a different group is left alone.

### Why CSV fails instead of flattening

A copybook with a group or an `OCCURS` array has no faithful CSV representation.
Writing JSON into a cell looks like it worked, then silently becomes a string
column in whatever loads the file. So the default is to refuse, up front, listing
every field responsible:

```
convert: output_format=csv cannot represent this copybook, because CSV rows are flat.

  OCCURS arrays (1): cust_codes

  group items (1): cust_address

  Use output_format=parquet or avro, which model groups and arrays natively,
  or output_format=jsonl for a flat file that keeps the structure.

  If a lossy CSV really is what you want, set csv_flatten_nested=true: each
  nested field is then JSON-encoded into a single cell.
```

### ORC

Not supported, and the error says why rather than failing obscurely. Apache
ORC's reference implementations are C++ and Java; the Go ecosystem has no
maintained writer (`scritchley/orc` has been dormant since 2021 and marks its
own writer as not recommended; `graphaelli/gorc` is archived). Supporting it
would mean either an unvetted dependency or a cgo build, neither of which suits
a single static binary. Parquet is the closest equivalent and is read by Hive,
Spark, Impala and Trino.

## Supported platforms

mainframeconv runs anywhere Go builds a static binary; nothing on the reading
side has to be installed. The Parquet it writes is for the engines of
**Cloudera Base on premises 7.3.1 SP3 (build 7.3.1.500) or later**, the
platform's on-premises floor, and is tested up to 7.3.5.0:

| Component | 7.3.1 SP3 (7.3.1.500+) | 7.3.5.0 |
| --- | --- | --- |
| Hadoop | 3.1.1 | 3.4.2 |
| Hive | 3.1.3000 | 3.1.3000 |
| Spark 3 | 3.5.4 | 3.5.8 |
| Impala | 4.4.0 | 4.5.0 |
| Iceberg | 1.5.2 | 1.10.1 |
| Parquet | 1.12.3 | 1.16.0 |
| ORC | 1.8.3 | 2.0.3 |
| Kafka | 3.4.1 | 3.9.2 |
| ZooKeeper | 3.8.1 | 3.8.5 |

Files are written with arrow-go's defaults: format version 2.6 in the footer,
v1 data pages, Snappy unless `compression` says otherwise. Impala 4.4 and 4.5,
Spark 3.5 and every Parquet 1.12 or later reader accept them. The `hdfs://`
backend speaks the HDFS protocol of Hadoop 3.1 and later.

The cluster side of the platform runs on JDK 17 and Python 3.11 only, as 7.3.1
SP3 does; mainframeconv itself needs neither.

**Not supported: CDP 7.1.9 (every service pack) and 7.3.1 before SP3.** CDP
7.1.9 ships Impala 4.0, which refuses any Parquet file whose footer records
format version 2 ("unsupported version. file version: 2"), and both ship
Spark 3.4 or older. mainframeconv does not write down to them; upgrade the cluster to 7.3.1 SP3
(7.3.1.500) or later. Nothing Cloudera has deprecated is supported either:
Spark 2, RHEL 7.9, PostgreSQL below 14.

## Dependencies

A standalone Go package. Each direct dependency in `go.mod` does one job:

| Dependency | Purpose | Licence |
| --- | --- | --- |
| `github.com/xogtatech/gomainframe` | the decode engine — copybook parsing, EBCDIC/DBCS code pages, packed/zoned/binary/HFP/DECFLOAT numerics, DB2 UNLOAD schemas, record framing | Apache-2.0 |
| `github.com/apache/arrow-go/v18` | Parquet writer | Apache-2.0 |
| `github.com/linkedin/goavro/v2` | Avro Object Container File writer | Apache-2.0 |
| `github.com/aws/aws-sdk-go-v2/*` | S3, S3-compatible stores, and GCS over its S3 interop API | Apache-2.0 |
| `github.com/Azure/azure-sdk-for-go/sdk/*` | Azure Blob and ADLS Gen2 | MIT |
| `github.com/colinmarc/hdfs/v2` | HDFS native protocol | MIT |
| `github.com/jcmturner/gokrb5/v8` | Kerberos authentication for HDFS | Apache-2.0 |
| `github.com/golang/snappy` | Avro snappy codec | BSD-3-Clause |
| `github.com/klauspost/compress` | Avro zstandard codec (`zstd`) | BSD-3-Clause, with some files under Apache-2.0 and MIT |

Nothing else directly; `go list -m all` shows the transitive set (150
modules, mostly the cloud SDKs). No JVM, no Spark, no cgo; `go build` produces a single static
binary. CSV, JSON and JSONL are written with the standard library alone.

**The cloud SDKs are only linked where a remote URL can be used.** Each storage
backend registers itself when its package is imported (`storage/s3`,
`storage/azure`, `storage/hdfs`, or `storage/all` for every one). The library
packages a Go program embeds — `convert`, `config`, `parquetw`, `avrow` — import
none of them, so a program that converts local files links no cloud SDK at all.
The command links all three by default, and each can be left out with a build
tag:

| Build | Remote schemes | Binary (`go build`) | Stripped (`make build`) | Modules linked | Packages |
| --- | --- | ---: | ---: | ---: | ---: |
| default | `s3://` `gs://` `abfss://` `az://` `hdfs://` | 65.3 MB | 44.0 MB | 59 | 652 |
| `-tags no_hdfs` | all but `hdfs://` | 61.0 MB | | 51 | 598 |
| `-tags no_azure` | all but Azure | 60.5 MB | | 50 | 579 |
| `-tags no_s3` | all but `s3://` and `gs://` | 54.5 MB | | 40 | 553 |
| `-tags nocloud` | none — local files and stdio | 43.3 MB | 28.8 MB | 22 | 422 |

Measured on darwin/arm64 with go1.26.11. `go install ./cmd/mainframeconv`
in a checkout gives the default build; add `-tags nocloud` to it, or `make build TAGS=nocloud`, for the slim
one. A URL whose backend a build left out is refused with an error that names
the tag. `ci/check.sh` builds every variant and fails if `nocloud` links a
cloud SDK.

GCS is reached through its S3 interop API rather than a second SDK.

The package assumes no surrounding platform: no catalog, orchestrator or key
manager is required, and none is referenced. It reads a file, a stream, or an
object in a bucket, and writes one — and when every path is local, none of the
storage code is reached and nothing is dialled.

## Repository

```
Browse   https://github.com/xogtatech/mainframeconv
Clone    https://github.com/xogtatech/mainframeconv.git
Import   github.com/xogtatech/mainframeconv
```

The import path is lower-cased throughout, because Go module paths are
case-sensitive and an upper-case element is escaped in the module cache.

Consuming it from another Go module:

```bash
go get github.com/xogtatech/mainframeconv
```

## Provenance

Copyright 2026 **Xogta Technologies Limited**.

Released under the **Apache License 2.0**. See `LICENSE` and `NOTICE`.

---

## Building & cross-platform releases

```bash
make build                       # static binary for this host
make release                     # all targets, packaged, + SHA256SUMS -> dist/
make dist-aix-ppc64              # just one target
make release PLATFORMS="linux/ppc64le aix/ppc64"   # a subset
make list-platforms              # what your Go toolchain can target
```

Binaries are pure-Go and statically linked, so cross-compiling needs no
toolchains. Targets: `linux/{amd64,arm64,ppc64le,ppc64}`, `aix/ppc64`,
`windows/{amd64,arm64}`, `darwin/{amd64,arm64}`. Windows ships `.zip`, everything
else `.tar.gz`, each bundling README/LICENSE/NOTICE.

## Platform releases

This repository keeps its own semver releases. Artio is also released as one
platform, tagged on [artio](https://github.com/xogtatech/artio): `v1.0.0`
for GA, `v1.0.0.100` for its first service pack, `v1.0.0.101` for that
service pack's first cumulative hotfix. Every artifact of one platform drop
carries `<this repository's version>.<platform>.<service pack>-<build>`, the
way Cloudera Runtime's hadoop-common `3.1.1.7.3.1.700-158` does: v1.4.0 in Artio 1.0.0 GA, build 1, is `1.4.0.1.0.0.0-1`.
`mainframeconv -version` prints whatever `-ldflags "-X
main.version=..."` stamps, that string included. The Go module's tags stay
plain semver.
The build number and every part's release are in the umbrella's
`platform.json`; `scripts/platform.py` there prints each full version.

## Adding code pages

Built in: `cp037`, the Latin-1 national family (`cp273/277/278/280/284/285/297/
500/871`) and their euro variants (`cp1140–cp1149`), plus `cp1047`. Any other
CCSID — including Japanese/Korean/Chinese **DBCS** host pages and non-Latin
single-byte pages (Greek, Cyrillic) — is generated in one command from the
authoritative ICU `.ucm` mapping file and dropped into `encoding/`:

```bash
python3 tools/ucm2go.py ibm-939_P120-1999.ucm --page cp939 --aliases cp939,ibm939,939 --out ../encoding/cp939_table.go
```

Full instructions and the common CCSIDs are in [tools/README.md](tools/README.md).

## Checks

```bash
ci/check.sh
```

gofmt, vet, build and `go test -race` over every module in the repository,
plus what the repository has beyond Go. It prints, on success, the list of
things it does not cover — the live databases, the cloud accounts, the
fuzzers beyond their seed corpus. A gate that quietly covers less than the
reader assumes is how a guarantee turns back into a habit.

## Testing & validation

Correctness of the decoding rests on gomainframe's independent, hand-computed
oracle (its `internal/conformance` harness and fixture corpus), not on matching
another engine. This repository tests what it adds: the writers, the
sharded, ranged and parted conversions, the storage backends and the CLI.

```bash
make test           # go test ./...
make test-all       # go test -race ./...
ci/check.sh         # gofmt, vet, build (every backend tag), race tests
```

See [HARNESS.md](HARNESS.md) for the conformance harness design.

## Security & file permissions

- Output directories are created `0750`, output files `0640` — group-readable,
  never world-readable (sensitive extracts should not be exposed to `other`).
  On Windows there are no mode bits: an output takes the ACL of the directory
  it is written to, so write into one that only the service account can read.
- Record allocations are bounded before they happen: a corrupt length prefix or
  `OCCURS DEPENDING ON` counter can't force a huge allocation (256 MiB per-record
  cap unless `maximum_record_length` is set).
- Parted/streamed conversions fail closed on a read error rather than finalizing
  partial output as success.

## Project layout

```
convert/    orchestration + options (single, sharded, ranged, parted)
config/     option map → typed config, honest gating
parquetw/   copybook AST → Arrow schema, record-batch writer (flat/nest/multiseg)
avrow/      Avro Object Container File writer
index/      one-pass record-offset index + shard planning
storage/    local and stdio, plus s3/, azure/, hdfs/ backends registered by import
cmd/mainframeconv/  CLI (backend_*.go: the build-tagged backends)
ci/         check.sh, the gate CI runs
```

Copybook parsing, EBCDIC/DBCS code pages, the numeric decoders and record
framing are in [gomainframe](https://github.com/xogtatech/gomainframe).

See [ARCHITECTURE.md](ARCHITECTURE.md) for the design and decision records,
[ROADMAP.md](ROADMAP.md) for what's next, and [BACKLOG.md](BACKLOG.md) for the
reconciled feature status.
