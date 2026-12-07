# mainframeconv — Parameter Reference

mainframeconv exposes ~60 ingestion options (the de-facto standard surface for COBOL/EBCDIC tooling); this reference lists them and mainframeconv
exposes ~7 today. This is the honest option-by-option picture.

Legend: **yes** supported · **partial** partially supported · **no** missing · **extra** mainframeconv-only

## Copybook input
| Option | mainframeconv | Status |
|---|---|---|
| `copybook` (path) | `-copybook` | yes |
| `copybook_contents` (inline) | library `convert.Run(copybookText,…)` | yes — (API) |
| multiple copybooks | — | no |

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
| `ebcdic_code_page_class` (custom) | — | no |
| `field_code_page:xxx` (per-field) | — | no |
| `is_utf16_big_endian` (PIC N) | — | no |

## Numeric / type handling
| Option | mainframeconv | Status |
|---|---|---|
| `floating_point_format` IEEE754 | default | yes |
| `floating_point_format` IBM (HFP) | `-O floating_point_format=ibm` | yes |
| `strict_sign_overpunch` | recognized | partial — recognized, not implemented |
| `improved_null_detection` | `-O improved_null_detection=true` | yes — (low-values / all-spaces → null) |
| `strict_integral_precision` (always decimal(n)) | `-O strict_integral_precision=true` | yes |
| `display_pic_always_string` | recognized | partial — recognized, not implemented |
| COMP-9 (little-endian binary) | copybook usage | yes |
| COMP-3U (unsigned packed) | copybook usage | yes |

## OCCURS
| Option | mainframeconv | Status |
|---|---|---|
| fixed `OCCURS` | list | yes |
| `OCCURS DEPENDING ON` (`variable_size_occurs`) | `-O variable_size_occurs` | yes — dynamic per-record sizing |

## Multisegment / hierarchical
| Option | mainframeconv | Status |
|---|---|---|
| `segment_field` | — | no |
| `segment_id_level0/1/…` | — | no |
| `segment_id_prefix` | — | no |
| `redefine-segment-id-map:N` | — | no |
| `segment-children:N` (hierarchical rebuild) | — | no |
| `generate_record_id` | — | no |
| `generate_record_bytes` | — | no |
| `generate_seg_id_fields_cnt` | — | no |

## Schema shaping
| Option | mainframeconv | Status |
|---|---|---|
| `schema_retention_policy` collapse_root | default behaviour | partial — collapse only, no option to keep |
| `schema_retention_policy` keep_original | `-O schema_retention_policy=keep_original` | yes |
| `drop_group_fillers` / `drop_value_fillers` | `-O drop_*_fillers=true` | yes — (fillers also auto-renamed); **off by default here, on in Cobrix** — see USERGUIDE "FILLERs" before matching them up |
| `filler_naming_policy` | — | no |
| `non_terminals` (keep group as string) | `-O non_terminals=NAME` | yes |
| `string_trimming_policy` both/none/left/right | `-O string_trimming_policy` | yes — (keep_all ≈ none) |

## Parallelism / performance
| Option | mainframeconv | Status |
|---|---|---|
| `enable_indexes` | — | no — (see BACKLOG "Large-file processing") |
| `input_split_records` / `input_split_size_mb` | — | no |
| compressed **input** (gzip/bzip2) | — | no — (backlog) |

| `target_part_mb` (mainframeconv) | `-target-part-mb 128` | yes — size-bounded part-*.parquet (approx, biased low) |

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
Common-path parity is decent for **fixed-length EBCDIC with standard types**.
The missing options cluster exactly where the feature gaps are (BACKLOG/GAP-ANALYSIS):
variable-length framing knobs, multisegment, null detection, schema shaping, and
the long tail of code pages / type toggles. None are architecturally blocked.

## Output file permissions

Converted extracts can contain sensitive data, so mainframeconv never writes
world-readable output. Output **directories** (parted/sharded modes) are created
`0750` (owner rwx, group r-x) and output **files** are created `0640` (owner rw,
group r) — group can read results, "other" has no access. Existing files are
chmod-ed to `0640` on overwrite rather than keeping looser permissions.
