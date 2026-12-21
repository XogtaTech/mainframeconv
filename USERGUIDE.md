# mainframeconv — User Guide

You have an EBCDIC file from a mainframe and a copybook that describes it. This
guide takes you from there to a Parquet, Avro or CSV file, then extends the same
path to DB2 UNLOAD extracts.

Read it in order the first time. Each section builds on the one before.

---

## Contents

1. [Before you start](#1-before-you-start) — what you need in hand
2. [Your first conversion](#2-your-first-conversion)
3. [Getting the record format right](#3-getting-the-record-format-right)
4. [Getting the code page right](#4-getting-the-code-page-right)
5. [Choosing an output format](#5-choosing-an-output-format)
6. [Copybooks that need more than the defaults](#6-copybooks-that-need-more-than-the-defaults)
7. [When records go wrong](#7-when-records-go-wrong)
8. [Large files](#8-large-files)
8b. [Reading and writing object storage](#8b-reading-and-writing-object-storage)
8a. [Getting the data off the mainframe](#8a-getting-the-data-off-the-mainframe)
9. [DB2 UNLOAD extracts](#9-db2-unload-extracts)
10. [Using it as a Go library](#10-using-it-as-a-go-library)
11. [Troubleshooting](#11-troubleshooting)

---

## 1. Before you start

Four things determine whether a conversion is correct. Two you usually know, two
you often have to ask for:

| | What it is | How to find out |
| --- | --- | --- |
| **Copybook** | the COBOL layout | ships with the extract, or from the application team |
| **Data file** | the EBCDIC bytes | **must be transferred in binary** — see below |
| **Record format** | fixed, RDW, or BDW | the JCL that wrote it, or §3 |
| **Code page** | which EBCDIC variant | the originating region, or §4 |

> **The single most common cause of garbage output is an FTP transfer in text
> mode.** That silently converts EBCDIC to ASCII, mangles the packed-decimal and
> binary fields, and often rewrites line endings. Always transfer with `binary`
> (or `quote type i`) and confirm the byte count matches the mainframe's.

Install:

```bash
go build ./cmd/mainframeconv     # or: make build
```

---

## 2. Your first conversion

Start by checking that the copybook parses and see what record length it implies:

```bash
mainframeconv -copybook customer.cpy -reclen-only
```

```
record length: 33 bytes
```

If your file size divides evenly by that number, you have a fixed-length file
and the defaults will work:

```bash
ls -l customer.dat        # 99 bytes -> 99 / 33 = 3 records
```

Convert it:

```bash
mainframeconv -copybook customer.cpy -data customer.dat -out customer.parquet
```

```
wrote 3 records to customer.parquet
```

**Before trusting it, look at the values.** `-emit json` decodes to the terminal
without writing a file:

```bash
mainframeconv -copybook customer.cpy -data customer.dat -emit json
```

```json
[
  {
    "cust_id": 42,
    "cust_name": "ACME TOOLS",
    "balance": "1234.56",
    "txn_count": 12,
    "status_flag": "A"
  },
  ...
]
```

Names should be readable, numbers should be plausible, and amounts should have
the decimal point in the right place. If names look like `ÁÃÔÅ` you have the
wrong code page (§4). If every field is shifted, the record format or record
length is wrong (§3).

---

## 3. Getting the record format right

Three formats cover almost everything.

### Fixed (FB) — the default

Every record is the same length, with no descriptors. This is right when the
file size is an exact multiple of the copybook's record length.

```bash
mainframeconv -copybook cust.cpy -data cust.dat -out cust.parquet
```

Override the length when the copybook and the file disagree — a trailing FILLER
that was never written, for instance:

```bash
mainframeconv -copybook cust.cpy -data cust.dat -out cust.parquet -reclen 80
```

### RDW (V / VB deblocked)

Each record is preceded by a 4-byte Record Descriptor Word holding its length.
Use this when the file size is *not* a multiple of the record length and the
first two bytes look like a small number.

```bash
mainframeconv -copybook cust.cpy -data cust.dat -out cust.parquet -format rdw
```

Real extracts vary in how the RDW is written. If `-format rdw` fails, try:

```bash
-O is_rdw_big_endian=false        # little-endian length
-O rdw_adjustment=-4              # length excludes the descriptor
-O is_rdw_part_of_record_length=false
```

### BDW (VB blocked)

Blocks of records, each block prefixed by a Block Descriptor Word and each
record inside it by an RDW.

```bash
mainframeconv -copybook cust.cpy -data cust.dat -out cust.parquet -format bdw
```

### Spanned records (VS / VBS)

Handled automatically. Byte 2 of each RDW carries the segment code, and segments
of one logical record are reassembled — including across block boundaries. If
your extract uses that byte for something else, disable it with
`-O ignore_spanned_flag=true`.

### Compressed input

A gzipped file is detected and decompressed transparently. No flag needed.

---

## 4. Getting the code page right

The code page decides how bytes become characters. It does **not** affect
numbers — packed, zoned and binary fields decode identically under any EBCDIC
page — so wrong-looking text with correct-looking numbers is a code-page
problem, not a layout problem.

| Region | Code page |
| --- | --- |
| US / Canada (default) | `cp037` |
| International / Latin-1 | `cp500` |
| UK | `cp285` |
| Germany / Austria | `cp273` |
| France | `cp297` |
| Nordic | `cp277`, `cp278` |
| Italy, Spain | `cp280`, `cp284` |
| Iceland | `cp871` |
| Unix System Services (z/OS) | `cp1047` |
| Euro variants of the above | `cp1140`–`cp1149` |

```bash
mainframeconv -copybook cust.cpy -data cust.dat -out cust.parquet -codepage cp285
```

Different fields in different pages — a name in one, a description in another:

```bash
-O field_code_page.cust_name=cp285
```

Currency symbols are the giveaway: `£` appearing as `$` means cp037 where cp285
was needed.

---

## 5. Choosing an output format

```bash
-output-format parquet | avro | csv | json | jsonl
```

The `-out` filename picks the format when the flag is absent: `.parquet`/`.pq`,
`.csv`, `.json`, `.jsonl`/`.ndjson` and `.avro` each select the writer that
produces them. Any other name — or `-` for stdout, or a directory for a sharded
run — leaves the default, Parquet, in place.

If the flag and the filename disagree the run is refused, because the two ways
that can end are both bad: `-out extract.csv` used to write **Parquet** into a
file named `.csv`, and a Parquet file opened as text is a screen of binary
starting with its magic number, `PAR1`. If you see that, you are looking at
Parquet, not at damaged CSV.

| Format | Groups / OCCURS | Use it when |
| --- | --- | --- |
| `parquet` *(default)* | native | analytics, Spark/Trino/Databricks, large volumes |
| `avro` | native | streaming, schema registries, row-by-row consumers |
| `csv` | **refused** | flat copybooks only, for spreadsheets or legacy loaders |
| `jsonl` | native | one JSON object per line; good for inspection and pipelines |
| `json` | native | a single array; small extracts only |

### Why CSV refuses nested data

A copybook with a group item or an `OCCURS` array has no faithful CSV form.
mainframeconv rejects it **before writing anything**, naming each offending
field:

```
convert: output_format=csv cannot represent this copybook, because CSV rows are flat.

  OCCURS arrays (1): cust_codes
  group items (1): cust_address

  Use output_format=parquet or avro, which model groups and arrays natively,
  or output_format=jsonl for a flat file that keeps the structure.

  If a lossy CSV really is what you want, set csv_flatten_nested=true: each
  nested field is then JSON-encoded into a single cell.
```

The alternative — silently writing `{"city":"TORONTO","zip":90210}` into one
cell — looks like it worked and becomes an opaque string column downstream.

### Decimals

Scaled numerics are carried as exact decimals end to end: `Decimal128` in
Parquet, the `decimal` logical type in Avro, exact digits in CSV and JSON. No
value passes through a float, so `305039325767626.76` stays itself rather than
becoming `...626.75`.

### Compression

```bash
-compression snappy | zstd | gzip | none      # parquet
-compression snappy | deflate | zstd | none   # avro
```

---

## 6. Copybooks that need more than the defaults

### Several record layouts in one copybook

Header / detail / trailer members are normal. mainframeconv will not guess:

```
canon: this copybook declares 3 record layouts (CLI-HEADER, CLI-DETAIL,
CLI-TRAILER); set RecordName to decode one of them, or RecordSelector to
dispatch each record to a layout by a discriminator field
```

Convert one layout:

```bash
mainframeconv -copybook cli.cpy -data cli.dat -out detail.parquet \
              -O record_name=CLI-DETAIL
```

Run it once per layout to get one file per record type:

```bash
for r in CLI-HEADER CLI-DETAIL CLI-TRAILER; do
  mainframeconv -copybook cli.cpy -data cli.dat -out "$r.parquet" -record-name "$r"
done
```

Note what this does **not** do: each run applies its layout to *every* record in
the file, including the ones belonging to the other layouts. Filter afterwards on
the record-type column, or use the library, which can dispatch each record to its
own layout in a single pass:

```go
opt := canon.Default()
opt.RecordSelector = &canon.RecordSelector{
    Offset: 0, Length: 2,
    Map: map[string]string{
        "01": "CLI-HEADER", "02": "CLI-DETAIL", "99": "CLI-TRAILER",
    },
}
rows, err := canon.DecodeFile(copybookText, data, opt)
```

Single-pass dispatch produces rows with different shapes, which suits a
schema-less sink (JSON, a database, your own structs) but not one file with one
Parquet or Avro schema — hence the CLI's one-layout-per-run model.

### OCCURS DEPENDING ON

Handled automatically: the array is sized from its counter field, per record. To
use the declared maximum instead and keep every record the same length:

```bash
-O variable_size_occurs=false
```

### REDEFINES

Every view is emitted by default, which is fine only when each view can decode
the same bytes. It usually cannot: where one view has text another declares a
zoned number, and a comma, period or colon in that text is not a legal zoned
digit — so the run fails with `invalid zoned digit nibble 0xB at byte 1`,
naming a field belonging to a view the record is not. When a record-type field
says which view is live, select it, and only that view is decoded:

```bash
-O segment_field=COM-RECORD-TYPE-CODE \
   -O redefine_segment_id_map:DHS-CASH-DEMAND-SUMMARY=DHS \
   -O redefine_segment_id_map:TAS-TERM-SUMMARY-REC=TAS
```

The discriminator may sit at any depth — it is normally a `05` inside the group
of fields common to every view, not a direct child of the `01`. Views with no
entry in the map are emitted as null.

Two other spellings do the same thing. One `-O` per entry:

```bash
-O 'redefine_segment_id_map=DHS-CASH-DEMAND-SUMMARY => DHS' \
-O 'redefine_segment_id_map=TAS-TERM-SUMMARY-REC => TAS'
```

or the whole map at once as JSON:

```bash
-O redefine_segment_id_map='{"DHS-CASH-DEMAND-SUMMARY":"DHS","TAS-TERM-SUMMARY-REC":"TAS"}'
```

If you do not know the record-type values yet, `-O on_field_error=null` will
get a file through: it nulls the fields that fail to decode, leaving the live
view intact. It also nulls genuinely corrupt data, so it is a way in, not a
setting to leave on.

### FILLERs

Kept by default, renamed `filler_1`, `filler_2`, …. Drop them:

```bash
-O drop_value_fillers=true -O drop_group_fillers=true
```

**Whether that is safe depends on how you are reading the file.** FILLER does not
mean "padding"; it means "not named by this layout". Those bytes may be reserved
space, or they may be live data that a different layout names — and on a copybook
with REDEFINES they usually are.

Drop them when you are reading one view at a time — a segment discriminator
(`-O segment_field`, `-O redefine_segment_id_map`) or a single redefine view. The
FILLER in the view you selected belongs to the segments you did not select, so it
carries nothing you can use, and dropping it removes a wide column of noise.

Keep them when you are reading a multi-view copybook flat, with one layout applied
to every record. There the FILLER in your layout is another segment's real data,
and dropping it discards those bytes with nothing to show that it happened.

`CIOICCPY` is the worked example. Its three views — `DHS-CASH-DEMAND-SUMMARY`,
`TAS-TERM-SUMMARY-REC` and `CI-CUSTOMER-PLAN-ACCOUNT-INFO` — all redefine the same
1000 bytes, and the DHS view ends with `FILLER PIC X(509)`. Over half that record
is FILLER in one view and named fields in the other two. Read it flat with fillers
dropped and every TAS and CI field past the DHS tail is gone.

Expect the setting to move output size a lot on such copybooks, in both directions:
the columns it removes are as wide as the fields they shadow, and they hold real
data rather than blanks, so they do not compress away. Size is a poor reason to
choose here — decide on whether you are selecting a view, then live with the size.

Note when comparing against Spark + Cobrix: Cobrix drops FILLERs by default, so
the same copybook yields fewer columns there than here. Line the setting up before
concluding that two schemas or two output sizes disagree.

### Free-format copybooks

Line format is detected automatically. Force it if a copybook is unusual:

```bash
-O copybook_format=free      # or: fixed
```

---

## 7. When records go wrong

Real extracts contain bad records. Choose deliberately.

**Default — stop at the first bad record.** Nothing is written and no partial
output file is left behind:

```
conversion failed after 0 records: writing record 2:
  canon: field "BALANCE" (offset 25, 5 bytes): decode: invalid packed nibble 0xC
```

The error names the field, its offset and its width, which is usually enough to
identify a layout mismatch.

**Null the field that failed and keep the record** — recommended when you expect
sporadic bad data:

```bash
-O on_field_error=null
```

Add `-O corrupt_fields=true` for a `_corrupt_fields` column listing what was
nulled in each record, so the damage is auditable rather than invisible.

**Skip the whole record** — row-oriented formats only:

```bash
mainframeconv ... -output-format jsonl -O on_record_error=skip
```

This is **not available for Parquet**, and the tool says so rather than
producing misaligned columns:

```
convert: on_record_error=skip cannot be used with output_format=parquet — a
partially decoded row cannot be removed from a columnar writer without
misaligning every following value.
  Use on_field_error=null to null just the field that failed and keep the
  record, or choose a row-oriented output_format (avro, jsonl, csv).
```

**Records shorter than the layout** — a V-file that omits trailing optional
fields:

```bash
-O on_short=null     # missing trailing fields become null
-O on_short=pad      # treat the record as space-padded
```

---

## 8. Large files

### Parallel shards, one command

```bash
mainframeconv -copybook cust.cpy -data big.dat -out outdir/ -shards 8
```

Writes `outdir/part-00000.parquet` … `part-00007.parquet`, decoded in parallel.

Sharding is used only when it is safe — fixed/RDW/BDW framing, uncompressed
input, no `record_length_field`, no ODO, and no cross-record state such as
`generate_record_id`. Otherwise it silently falls back to one part file, which
is correct but not faster.

### What the run cost

Every conversion prints what it used, to stderr, so `-out -` stays pipeable:

```
stats: 200,000 records in 1.57s — 127,151 rec/s, 190.7 MiB read (121.3 MiB/s)
stats: cpu 12 cores, GOMAXPROCS 12, 4 shards — 6.79s cpu time, 432% of one core
stats: memory peak RSS 335.0 MiB, go heap 34.2 MiB in use, 7.2 GiB allocated in total
```

Two numbers are worth watching when sizing a batch window. **Percent of one
core** says whether the shards are really running in parallel — the run above
is using 4.3 cores, so `-shards 8` has room; a figure near 100% means the job is
I/O-bound and more shards will not help. **Peak RSS** is the high-water mark to
compare against a container limit, and it grows with shard count: the same file
on one shard peaks at 121 MiB, on four at 335 MiB.

`-stats=false` silences the block. Nothing is printed when a conversion fails.

### Size-bounded parts

```bash
mainframeconv -copybook cust.cpy -data big.dat -out outdir/ -target-part-mb 256
```

### External orchestration

Run the binary once per shard, on different machines if you like:

```bash
mainframeconv -copybook cust.cpy -data big.dat -out part-3.parquet -index-slice 3/8
```

---

## 8b. Reading and writing object storage

`-data`, `-out` and `-copybook` all take a URL as readily as a path, so an
extract can be read from a bucket and written to another one without ever
touching local disk:

| Scheme | Store |
| --- | --- |
| `s3://bucket/key` | AWS S3, and with `-O s3_endpoint=` any S3-compatible store (MinIO, Ceph, ECS) |
| `gs://bucket/key` | Google Cloud Storage, over its S3 interop API |
| `abfss://container@account.dfs.core.windows.net/path` | ADLS Gen2 |
| `az://container/blob` | Azure Blob, with `-O azure_account=` |
| `hdfs://namenode:8020/path` | HDFS, Kerberos or simple auth |
| `/local/path`, `file:///local/path`, `-` | filesystem and stdio, as before |

```bash
# local extract on the LPAR-adjacent box, Parquet into the lake
mainframeconv -copybook cust.cpy -data /staging/cust.dat \
              -out abfss://extracts@bnsdata.dfs.core.windows.net/mainframe/cust.parquet

# bucket to bucket, sharded: each part is its own object under the prefix
mainframeconv -copybook s3://schemas/cust.cpy -data s3://raw/cust.dat \
              -out s3://curated/cust/ -shards 8
```

Output is streamed as it is produced, so converting a 200 GB extract never needs
200 GB of local scratch. Sharding and `-byte-range` against a remote object use
ranged reads, so each shard fetches only its own span rather than pulling the
whole file per worker.

A Go program that embeds the converter (`convert.RunFiles*`) links only the
local filesystem by default, so it does not carry the cloud SDKs it does not
use. It adds remote references by importing the backends for their side
effect: `github.com/xogtatech/mainframeconv/storage/all` for every scheme
above, or `storage/s3`, `storage/azure`, `storage/hdfs` one at a time. Without
the import, a remote reference is refused with an error naming the package.
The `mainframeconv` command imports them all.

### Credentials

**No flag or option carries a secret.** Options say *where* a thing is —
endpoint, region, account, namenode, principal — and every backend resolves the
secret itself from the chain its SDK already implements. A secret in `argv` is
readable from the process table by any other user on the box, and it lands in
shell history and job logs.

| Store | Where credentials come from |
| --- | --- |
| S3 / S3-compatible | The AWS chain: pod identity (IRSA), instance role, `AWS_*` environment, `~/.aws/config` |
| GCS | HMAC interop keys in `GCS_ACCESS_KEY_ID` / `GCS_SECRET_ACCESS_KEY`, else the AWS chain |
| Azure / ADLS | `AZURE_STORAGE_SAS_TOKEN`, or `AZURE_STORAGE_KEY`, else the default identity chain (workload identity, managed identity, CLI) |
| HDFS | Kerberos keytab or ticket cache; see below |

### HDFS and Kerberos

A scheduled job wants a keytab, since it needs no prior `kinit` and no ticket to
expire mid-run:

```bash
mainframeconv -copybook cust.cpy -data hdfs://nn1:8020/raw/cust.dat -out cust.parquet \
  -O kerberos_principal=svc_ingest@BANK.EXAMPLE.COM \
  -O kerberos_keytab=/etc/security/svc_ingest.keytab
```

With no keytab the ambient ticket cache is used — whatever `kinit` or the pod's
sidecar put in place — found via `-O kerberos_ccache`, then `KRB5CCNAME`, then
the default location. `krb5.conf` comes from `-O kerberos_conf`, then
`KRB5_CONFIG`, then `/etc/krb5.conf`. The namenode service principal defaults to
`nn` and is overridden with `-O hdfs_service_principal`.

With none of those set the client uses simple authentication, which an
unsecured cluster accepts and a secured one refuses with a GSS error naming the
realm — that error means Kerberos is required, not that the path is wrong.

For `hdfs:///path` with no host in the URL, list the namenodes with
`-O hdfs_namenodes=nn1:8020,nn2:8020`.

### On-prem S3-compatible stores

Most need path-style addressing, because virtual-host addressing needs wildcard
DNS:

```bash
mainframeconv -copybook cust.cpy -data s3://raw/cust.dat -out s3://curated/cust.parquet \
  -O s3_endpoint=https://minio.bank.internal -O s3_path_style=true -O s3_region=us-east-1
```

`s3_endpoint` is a URL: `https://host[:port][/path]`. A store with no TLS can be
given as `http://`; that is the store owner's choice, so it is accepted, but the
run prints `warning: s3_endpoint … is plain http` to stderr and `-to-ebcdic`
writes the same line into the `warnings` array of its `-report` JSON (library
callers get it from `config.Config.Warnings()`). A value with no scheme, another
scheme, no host, a query or fragment, or credentials in the URL
(`https://key:secret@host`) is refused: credentials come from the SDK chain,
never from an option.

## 8a. Getting the data off the mainframe

mainframeconv converts bytes; it does not move them. Any transport that delivers
the dataset unaltered will do — the requirement is only that it is **binary**,
byte-for-byte, with no EBCDIC→ASCII translation and no record reformatting.

Managed file transfer (Connect:Direct, MQ FTE and similar) is one option and is
often mandated in regulated environments for audit and non-repudiation. Where it
is not, these all work:

| Transport | Notes |
| --- | --- |
| **Zowe CLI** (`zowe files download data-set --binary`) | over z/OSMF REST; no MFT product needed |
| **z/OSMF REST** (`GET /zosmf/restfiles/ds/<dsn>`, `X-IBM-Data-Type: binary`) | plain HTTPS; scriptable from anything |
| **SFTP / FTPS from z/OS** | Co:Z or OpenSSH for z/OS; must be binary mode |
| **z/OS NFS server** | mount the dataset and read it directly |
| **Object storage** | some sites write extracts straight to S3/ADLS from the LPAR |

> If your organisation mandates a particular transfer product for control
> reasons, that is a governance decision, not a technical one. Route the change
> through whoever owns the control rather than around it — mainframeconv works
> the same either way.

### Converting straight from a pipe

`-data -` reads stdin and `-out -` writes stdout, so the extract never has to be
staged on local disk:

```bash
# Zowe straight into Parquet
zowe files download data-set "PROD.CUST.EXTRACT" --binary --stdout \
  | mainframeconv -copybook cust.cpy -data - -out cust.parquet

# z/OSMF REST, no local file at either end
curl -sk -H "X-IBM-Data-Type: binary" \
     "https://zosmf.host:443/zosmf/restfiles/ds/PROD.CUST.EXTRACT" \
  | mainframeconv -copybook cust.cpy -data - -out - -output-format jsonl \
  | your-loader
```

Gzipped streams are decompressed transparently, so a compressed transfer needs
no extra step:

```bash
sftp mainframe:/extract.dat.gz | mainframeconv -copybook cust.cpy -data - -out cust.parquet
```

This works for DB2 UNLOAD too — swap `-copybook` for `-loadcard`.

**Sharding needs a real file.** `-shards`, `-byte-range`, `-index-slice` and
`-target-part-mb` all seek, so they are refused on a pipe rather than silently
degrading to one sequential pass:

```
error: -shards needs a seekable file, not a pipe
```

Stage the file first if you need parallelism.

---

## 9. DB2 UNLOAD extracts

A DB2 UNLOAD carries no copybook. Its schema is the **LOAD control card** that
DB2 generates alongside the data — the `SYSPUNCH` output. It gives absolute
field positions, so no record length has to be derived:

```
LOAD DATA INDDN SYSREC LOG NO
INTO TABLE SCHEMA.CUSTOMER
(
  ACCT_ID    POSITION(1:4)   INTEGER
, REGION     POSITION(5:6)   SMALLINT
, CUST_NAME  POSITION(7:26)  CHAR(20)
, BALANCE    POSITION(27:33) DECIMAL(13,2)
, RATE       POSITION(34:41) FLOAT
, STATUS     POSITION(42:42) CHAR(1) NULLIF(42)=X'FF'
)
```

Everything from the previous sections applies unchanged — swap `-copybook` for
`-loadcard`:

```bash
mainframeconv -loadcard customer.ctl -data customer.dat -out customer.parquet
mainframeconv -loadcard customer.ctl -data customer.dat -out customer.avro  -output-format avro
mainframeconv -loadcard customer.ctl -data customer.dat -out customer.jsonl -output-format jsonl
```

```json
{"acct_id":42,"region":1,"cust_name":"ACME TOOLS","balance":"1234.56",
 "rate":3.5,"status":"A","open_date":"2021-03-14","fee":"12.50",
 "last_ts":"2021-03-14-09.30.00.000000","bignum":"1234567890.12345","note":"priority"}
```

### What the LOAD card path handles

| DB2 type | Decoded as |
| --- | --- |
| `SMALLINT`, `INTEGER`, `BIGINT` | binary integers |
| `DECIMAL(p,s)` | packed decimal, exact |
| `DECIMAL EXTERNAL`, `DECIMAL ZONED` | zoned decimal text |
| `INTEGER EXTERNAL` and friends | zoned decimal text |
| `FLOAT`, `DOUBLE`, `REAL` | IEEE, or IBM HFP with `-O floating_point_format=ibm` |
| `DECFLOAT`, `DECFLOAT(34)` | exact decimal string (34 digits) |
| `CHAR(n)`, `VARCHAR` | text; VARCHAR reads its 2-byte length prefix |
| `GRAPHIC`, `VARGRAPHIC` | double-byte |
| `DATE`, `TIME`, `TIMESTAMP` | fixed EBCDIC text, as unloaded |
| `NULLIF(pos)=X'hh'` | a real null in the output |

### Two things to watch

**Null indicators.** `NULLIF(42)=X'FF'` means byte 42 flags the column as null.
Those become genuine nulls — `null` in Avro and JSON, an empty cell in CSV — not
zeros or blanks. Make sure the UNLOAD job actually emitted the indicator bytes;
if the card declares them and the data lacks them, every field after the first
indicator shifts.

**Floating point.** DB2 on z/OS historically unloads `FLOAT` as IBM hexadecimal
floating point, not IEEE. If float columns come out wrong by a factor that looks
like a power of 16:

```bash
mainframeconv -loadcard cust.ctl -data cust.dat -out cust.parquet \
              -O floating_point_format=ibm
```

---

## 10. Using it as a Go library

### Convert a file

```go
import (
    "github.com/xogtatech/mainframeconv/config"
    "github.com/xogtatech/mainframeconv/convert"
)

cfg := config.Default()
cfg.OutputFormat = "avro"

n, err := convert.RunFilesWithConfig("cust.cpy", "cust.dat", "cust.avro", cfg)
```

Entry points, all taking the same `config.Config`:

| Function | For |
| --- | --- |
| `RunWithConfig(copybook, in, out, cfg)` | streams — `io.Reader` to `io.Writer` |
| `RunFilesWithConfig(cbPath, dataPath, outPath, cfg)` | files |
| `RunDB2(loadcard, in, out, cfg)` | DB2 UNLOAD, streams |
| `RunDB2Files(cardPath, dataPath, outPath, cfg)` | DB2 UNLOAD, files |
| `RunFilesSharded(cb, data, outDir, cfg, n)` | parallel shards |
| `RunFilesParted(cb, data, outDir, cfg, mb)` | size-bounded parts |
| `RunFilesRange(cb, data, out, cfg, start, end)` | one byte range |
| `RunFilesIndexSlice(cb, data, out, cfg, i, n)` | shard *i* of *n* |
| `DeriveRecordLength(copybook)` | the record length alone |

### Decode into your own pipeline

If you want the values rather than a file, skip mainframeconv and use the decode
library directly. It has no Arrow or Avro dependency:

```go
import "github.com/xogtatech/gomainframe/canon"

rows, err := canon.DecodeFile(copybookText, ebcdicBytes, canon.Default())
// rows is []map[string]any — send it to a database, Kafka, or your own structs.
```

See the [gomainframe documentation](https://pkg.go.dev/github.com/xogtatech/gomainframe).

---

## 11. Troubleshooting

### Text is unreadable, numbers look fine
Wrong code page. See §4. If *everything* is unreadable including numbers, the
file was transferred in text mode — get it again in binary.

### Every field after the first few is shifted
The layout and the data disagree. In order of likelihood:

1. Wrong record format — try `-format rdw`.
2. Wrong record length — compare `-reclen-only` against the file size.
3. A copybook clause was lost. If it is free-format with long lines, try
   `-O copybook_format=free`.
4. The copybook is not the one that produced this extract.

### `invalid packed nibble` / `invalid zoned digit nibble`
The bytes at that offset are not the type the copybook claims. The error names
the field and its offset — check whether the field before it has the right
width. Common causes: a `COMP` field whose digit count implies a different size,
or a missing `SIGN SEPARATE` byte.

**Look at which field is named first.** If the copybook has `REDEFINES` views
and the named field belongs to a view this record is not — a `TAS-*` field on a
record whose type code says `DHS` — nothing is wrong with the data or the
copybook. Every view is decoded by default, so a text field in the live view is
being read as a number by a view that is not live. Select the live view
(§6, REDEFINES) rather than adjusting field widths. Punctuation is the usual
trigger: `,` `.` `:` are `0x6B` `0x4B` `0x7A` in EBCDIC, and a low nibble of
`B` or `A` is not a digit.

### `is not a whole number of N-byte records`
The file size is not a multiple of the record length. Either the record length
is wrong, or the file is variable-length (`-format rdw`), or it is truncated.

### `this copybook declares N record layouts`
Header/detail/trailer in one copybook. See §6 — pick one with
`-O record_name=`, or decode them all with `record_selector`.

### `output_format=csv cannot represent this copybook`
The copybook has groups or `OCCURS` arrays. Use `parquet`, `avro` or `jsonl`, or
accept the lossy form with `-csv-flatten-nested`.

### `on_record_error=skip cannot be used with output_format=parquet`
Use `-O on_field_error=null` to keep the record with the bad field nulled, or
switch to `avro`/`jsonl`/`csv`.

### The output file is missing after a failure
Intentional. A failed conversion removes its output rather than leaving a
zero-byte or half-written file that a downstream job might pick up as valid.

### Getting help from the error itself
Most errors name the field, its offset and its width. Combined with
`-reclen-only` and `-emit json` on a few records, that is usually enough to
locate a layout mismatch without a hex editor.
