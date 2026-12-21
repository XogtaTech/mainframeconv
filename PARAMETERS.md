# mainframeconv — Parameter Reference

The ~60 ingestion option names that are the de-facto standard surface for
COBOL/EBCDIC tooling, and what mainframeconv does with each. Every status here
is read from `config/config.go` (`knownOptions`, `FromOptions`) and the code
that consumes the field, not carried over from an earlier version of this page.

Legend: **yes** supported · **partial** partially supported · **no** missing · **extra** mainframeconv-only

## Copybook input
| Option | mainframeconv | Status |
|---|---|---|
| `copybook` (path) | `-copybook` | yes |
| `copybook_contents` (inline) | library `convert.Run(copybookText,…)` | yes — (API) |
| multiple copybooks (`multi_copybook`) | recognized | no — recognized, not implemented |

## Record format / framing
| Option | mainframeconv | Status |
|---|---|---|
| `record_format` F/FB | `-format fixed` | yes |
| `record_format` V (RDW) | `-format rdw` / `-O record_format=V` | yes — endianness + adjustment configurable |
| `record_format` VB (BDW) | `-format bdw` / `-O record_format=VB` | yes — endianness + adjustment configurable |
| `record_format` D/D2/T (ASCII text) | `-O record_format=D` | yes |
| `record_length` | `-reclen` / `-O record_length` | yes |
| `record_length_field` | `-O record_length_field=NAME` | yes — per-record length from a field |
| `record_length_map` (`{"A":4,"B":7}`) | `-O record_length_map=...` | yes — length by discriminator value |
| `on_short` (short-record policy) | `-O on_short=error\|null\|pad` | yes — `error` (default) rejects; `null` nulls the missing trailing fields; `pad` zero-pads to layout width |
| `is_rdw_big_endian` | `-O is_rdw_big_endian` | yes |
| `is_rdw_part_of_record_length` | `-O is_rdw_part_of_record_length` | yes |
| `rdw_adjustment` / `bdw_adjustment` | `-O rdw_adjustment` / `-O bdw_adjustment` | yes |
| `is_bdw_big_endian` | `-O is_bdw_big_endian` | yes |
| `minimum_record_length` / `maximum_record_length` | `-O minimum_record_length` / … | yes — Also enforced *before* allocation for length-field/RDW/BDW records; without an explicit `maximum_record_length`, a 256 MiB per-record safety cap guards against a corrupt length driving a huge allocation. |
| `file_start_offset` / `file_end_offset` | `-O file_start_offset` / … | yes |
| `record_start_offset` / `record_end_offset` | `-O record_start_offset` / … | yes |
| custom `record_extractor` / record header parser | recognized | partial — recognized, not implemented |

## Encoding
| Option | mainframeconv | Status |
|---|---|---|
| `encoding` ebcdic | default | yes |
| `encoding` ascii + `ascii_charset` | `-O encoding=ascii -O ascii_charset=latin1` | yes |
| `ebcdic_code_page` | `-codepage` / `-O ebcdic_code_page` | yes — cp037, cp273, cp277, cp278, cp280, cp284, cp285, cp297, cp500, cp871, cp1047, cp1140–cp1149 (US + German/Nordic/Italian/Spanish/UK/French/Icelandic/International + all euro variants); more via `Register` |
| `ebcdic_code_page_class` (custom) | recognized | no — recognized, not implemented; a Go program registers a page with gomainframe's `encoding.Register` |
| `field_code_page:<page>` (per-field) | `-O field_code_page:cp273=FIELD-A,FIELD-B` | yes — the named fields decode in that page (the bare key `field_code_page` is recognized, not implemented) |
| `is_utf16_big_endian` (PIC N) | recognized | no — recognized, not implemented; PIC N / PIC G decode through a DBCS host page |

## Numeric / type handling
| Option | mainframeconv | Status |
|---|---|---|
| `floating_point_format` IEEE754 | default | yes |
| `floating_point_format` IBM (HFP) | `-O floating_point_format=ibm` | yes |
| `strict_sign_overpunch` | `-O strict_sign_overpunch=true` | yes — every output (csv, json, jsonl, avro, parquet on both the record and column paths, `-emit json`) rejects an overpunch sign on an unsigned DISPLAY field and a non-F zone on a digit, with the same error, and applies `on_record_error` / `on_field_error` to the reject the same way. The digit rules follow the encoding. EBCDIC: every digit byte must be `0xF0`–`0xF9`, and a signed field's sign byte may carry any sign zone. `encoding=ascii` (any `ascii_charset`): every digit byte, and an unsigned field's sign position, must be `'0'`–`'9'`; a signed field's sign position (last byte, or first with `SIGN LEADING`) may be any byte of the ASCII overpunch table, which both decodes read: `'0'`–`'9'`, `'{'`, `'A'`–`'I'` positive; `'}'`, `'J'`–`'R'` and Micro Focus / GnuCOBOL `'p'`–`'y'` negative. Strict never changes a value: what it accepts decodes as it does without it. `SIGN SEPARATE` fields take the file's own `'+'`/`'-'` (EBCDIC `0x4E`/`0x60`, ASCII `0x2B`/`0x2D`; a blank is not a sign) with or without the option, and strict also requires their digit bytes to be the charset's digits |
| `improved_null_detection` | `-O improved_null_detection=true` | yes — (low-values / all-spaces → null) |
| `strict_integral_precision` (always decimal(n)) | `-O strict_integral_precision=true` | yes |
| `display_pic_always_string` | `-O display_pic_always_string=true` | yes — DISPLAY numerics as digit strings, leading zeros kept |
| COMP-9 (little-endian binary) | copybook usage | yes |
| COMP-3U (unsigned packed) | copybook usage | yes |
| `P` scaling positions | copybook PICTURE | yes — trailing `P` (`9(2)PPP`) widens the integer: an integer or `decimal(n+p,0)`; leading `P` (`PPP9(2)`, `SVPPP9(2)`) adds to the scale: `decimal(5,5)` holds 0.00042. Precision is never below the scale |

## OCCURS
| Option | mainframeconv | Status |
|---|---|---|
| fixed `OCCURS` | list | yes |
| `OCCURS DEPENDING ON` (`variable_size_occurs`) | `-O variable_size_occurs` | yes — dynamic per-record sizing |

## Multisegment / hierarchical
| Option | mainframeconv | Status |
|---|---|---|
| `segment_field` | `-O segment_field=NAME` | yes — the discriminator; found below the 01 as well as at it |
| `segment_id_level0` / `segment_id_level1` | `-O segment_id_level0=R` | yes — `seg_id0` / `seg_id1` hierarchy columns |
| `segment_id_prefix` | `-O segment_id_prefix=P` | yes — string segment ids |
| `redefine_segment_id_map` | `-O redefine_segment_id_map:VIEW=ID` (repeatable), JSON, or `NAME => ID` | yes — only the matching REDEFINES branch is decoded |
| `nest_children` / `segment_children` (hierarchical rebuild) | `-O nest_children=true`, `-O nest_mode=auto\|struct\|json` | yes — one row per root, children as `LIST<STRUCT>` or `children_json`; needs `segment_id_level0`; not with `keep_original`, `debug`, `non_terminals`, sharding or parted output |
| `generate_record_id` | `-O generate_record_id=true` | yes |
| `generate_record_bytes` | `-O generate_record_bytes=true` | yes — the raw record as hex |
| `generate_seg_id_fields_cnt` | recognized | no — recognized, not implemented |

## Schema shaping
| Option | mainframeconv | Status |
|---|---|---|
| `schema_retention_policy` collapse_root | default behaviour | yes |
| `schema_retention_policy` keep_original | `-O schema_retention_policy=keep_original` | yes |
| `drop_group_fillers` / `drop_value_fillers` | `-O drop_*_fillers=true` | yes — (fillers also auto-renamed); **off by default here, on in Cobrix** — see USERGUIDE "FILLERs" before matching them up |
| `filler_naming_policy` | recognized | no — recognized, not implemented |
| `non_terminals` (keep group as string) | `-O non_terminals=NAME` | yes |
| `string_trimming_policy` both/none/left/right | `-O string_trimming_policy` | yes — (keep_all ≈ none) |

## Parallelism / performance
| Option | mainframeconv | Status |
|---|---|---|
| `enable_indexes` | recognized | no — recognized, not implemented; `-shards`, `-byte-range` and `-index-slice` split a file instead |
| `input_split_records` / `input_split_size_mb` | recognized | no — recognized, not implemented |
| compressed **input** | gzip: detected by its magic bytes, or forced with `-O input_gzip=true` | yes for gzip; bzip2 no |
| `target_part_mb` | `-target-part-mb 128` / `-O target_part_mb` | yes — size-bounded part-*.parquet (approx, biased low); not with `nest_children` |

## Remote storage

`-copybook`, `-data` and `-out` take `s3://`, `gs://`, `abfss://`, `az://` and
`hdfs://` URLs in the `mainframeconv` command (see USERGUIDE §8b). These
options say where a store is, never what the secret is:

| Option | Status |
|---|---|
| `s3_endpoint`, `s3_region`, `s3_path_style` | yes (`s3_endpoint`: http(s) URL, no credentials; plain http warned and recorded) |
| `azure_account` | yes |
| `hdfs_namenodes`, `hdfs_user`, `hdfs_service_principal` | yes |
| `kerberos_principal`, `kerberos_keytab`, `kerberos_ccache`, `kerberos_conf` | yes |

A Go program that embeds `convert` gets local files only, unless it imports
`github.com/xogtatech/mainframeconv/storage/all` (or one backend) for its side
effect.

## Output and error handling
| Option | mainframeconv | Status |
|---|---|---|
| `output_format` | `-output-format` / `-O output_format=parquet\|avro\|csv\|json\|jsonl` | yes — `orc` is refused |
| `csv_flatten_nested` | `-csv-flatten-nested` | yes — CSV otherwise refuses groups and OCCURS |
| `flatten_groups` | `-O flatten_groups=true` | yes — Parquet only: each leaf of a group is a top-level column named by its path (`cust_addr_city`) instead of the group being a struct; a group that OCCURS stays a list; `rename` and `drop` then name the columns as written; not with `keep_original` |
| `on_record_error` | `-O on_record_error=halt\|skip` | yes — skip is refused for Parquet unless `parquet_skip=true` |
| `on_field_error` | `-O on_field_error=fail\|null` | yes |
| `corrupt_fields` | `-O corrupt_fields=true` | yes — a `_corrupt_fields` column |
| `record_name` | `-record-name` | yes — pick one 01 from a copybook that declares several |
| `copybook_format` | `-copybook-format auto\|fixed\|free` | yes |
| `ignore_spanned_flag` | `-O ignore_spanned_flag=true` | yes — no VS/VBS spanned-record reassembly |

## Debug / misc
| Option | mainframeconv | Status |
|---|---|---|
| `debug` (hex columns) | `-O debug=hex` | yes |
| `pedantic` (reject unknown options) | `-O pedantic=true` | yes |

## Option surface

All ~60 standard option names are **recognized** by the config layer
(`config/config.go`) and accepted via `-O key=value`, so existing
`.option()` maps port over. Options that are implemented take effect; options
recognized-but-not-yet-implemented fail with a clear error (or are skipped with
`-allow-unimplemented`) rather than silently no-op'ing. Unknown options are
rejected under `-O pedantic=true`.

## mainframeconv-only (different tool, not parity gaps)
| mainframeconv | Note |
|---|---|
| `-compression snappy/zstd/gzip/none` | extra — output Parquet codec (written directly) |
| `-emit json` | extra — canonical decode to stdout, no Parquet |
| `-reclen-only` | extra — print derived record length |
| `-batch` | extra — Arrow record-batch sizing |
| `-stats` | extra — elapsed time, throughput, CPU and peak RSS to stderr (default on; `-stats=false` to silence) |
| `-O fast_path=true` | extra — column-at-a-time decode of flat fixed-width layouts (off by default) |
| `-O fast_path_block_rows=N` | extra — column path block / row-group size (default 16384) |
| `-O parquet_dictionary=off\|text` | extra — Parquet dictionary encoding off, or on for text columns on the column path |
| `-O parquet_skip=true` | extra — `on_record_error=skip` drops bad records from Parquet output instead of being refused |
| `-O failed_output=keep` | extra — keep a failed run's valid partial output (default `delete`) |

## Summary
Everything above marked **no** is recognized and refused (or skipped with
`-allow-unimplemented`): multiple copybooks, a custom record extractor, a
custom code-page class, UTF-16 PIC N, `generate_seg_id_fields_cnt`,
`filler_naming_policy` and the index/split options. bzip2 input is not read.
The rest of the surface is implemented.

## Output file permissions

Converted extracts can contain sensitive data, so mainframeconv never writes
world-readable output. Output **directories** (parted/sharded modes) are created
`0750` (owner rwx, group r-x) and output **files** are created `0640` (owner rw,
group r) — group can read results, "other" has no access. Existing files are
chmod-ed to `0640` on overwrite rather than keeping looser permissions.
On Windows there are no mode bits: an output takes the ACL of the directory it
is written to, so write into one that only the service account can read.
