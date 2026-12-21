// Package config defines mainframeconv's configuration surface. It uses the de-facto
// standard COBOL/EBCDIC ingestion option names (string_trimming,
// improved_null_detection, occurs_mapping, rdw/bdw framing, …), so option maps
// from other mainframe tooling port over directly.
//
// Honesty model: recognized options whose behaviour is implemented take effect;
// options that are recognized but not yet implemented are rejected with a clear
// "not yet implemented in this build" error (never silently ignored, which would
// let a user believe e.g. null detection is active when it is not). Unknown
// options are rejected only under pedantic mode.
package config

import (
	"github.com/apache/arrow-go/v18/arrow"

	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"

	"github.com/xogtatech/mainframeconv/storage"
)

// Config is the resolved, validated configuration.
type Config struct {
	// --- programmatic hooks (no option keys) ---
	//
	// These are for a program that embeds the converter; the command line
	// cannot set them. They apply to Parquet output only: a run that sets
	// Transform, AddColumns or IcebergFieldIDs with another output_format is
	// refused rather than silently written without them.

	// Transform rewrites each decoded batch before it is written. A pipeline
	// uses it to apply its own stages (validation, tokenization) to a
	// mainframe extract without the cleartext ever reaching a file — see
	// parquetw.Behaviour.Transform.
	Transform func(arrow.Record) (arrow.Record, error)

	// Rename maps a sanitised source column name to the name it should be
	// written under. Empty means every column keeps its own name.
	//
	// Applied to the schema tree before anything reads it, so the column names
	// and the writer's lookup keys are derived from one set of names rather
	// than kept in agreement by hand.
	Rename map[string]string

	// Drop lists sanitised source column names to leave out of the output
	// entirely. Applied to the schema tree, so the column is absent from the
	// output rather than written and ignored.
	Drop []string

	// AddColumns are constant columns not present in the source — a process
	// timestamp, a source-system label, a batch date supplied at run time.
	// Constant for the whole run by design: no per-row expressions.
	AddColumns []AddedColumn

	// IcebergFieldIDs stamps Iceberg field IDs into the written Parquet, so a
	// reader does not have to fall back to matching columns by name. Only
	// correct when the destination table was created from this file's schema.
	// Nested fields are numbered too; a nested schema is refused when the
	// linked arrow-go (before v18.6.0) would drop the IDs of its group nodes.
	IcebergFieldIDs bool

	// --- copybook input ---
	CopybookPath     string
	CopybookContents string

	// --- record format / framing ---
	RecordFormat            RecordFormat
	RecordLength            int
	RecordLengthField       string
	RecordLengthMap         map[string]int
	IsRDWBigEndian          bool
	IsBDWBigEndian          bool
	RDWAdjustment           int
	BDWAdjustment           int
	IsRDWPartOfRecordLength bool
	FileStartOffset         int
	FileEndOffset           int
	RecordStartOffset       int
	RecordEndOffset         int
	MinimumRecordLength     int
	MaximumRecordLength     int

	// --- encoding ---
	Encoding       Encoding
	EBCDICCodePage string
	StringTrimming TrimPolicy

	// --- numeric / type handling (Build 3) ---
	SegmentField            string
	RedefineSegmentIdMap    map[string]string // upper(redefineName) -> segment-id value
	GenerateRecordId        bool
	GenerateRecordBytes     bool
	SchemaKeepOriginal      bool
	DropGroupFillers        bool
	DropValueFillers        bool
	SegmentIdLevel0         string
	SegmentIdLevel1         string
	SegmentIdPrefix         string
	NonTerminals            []string
	Debug                   string // "" | hex
	NestChildren            bool
	NestMode                string // auto (default) | struct | json
	OnFieldError            string // fail (default) | null
	OnShort                 string // error (default) | null | pad: short-record handling
	OutputFormat            string // parquet (default) | avro | csv | json | jsonl
	CSVFlattenNested        bool   // csv only: JSON-encode nested fields instead of failing
	FlattenGroups           bool   // parquet: a group's leaves as top-level <group>_<leaf> columns, not a struct
	RecordName              string // select one 01-level layout from a multi-record copybook
	CopybookFormat          string // "" / auto | fixed | free
	IgnoreSpannedFlag       bool   // disable VS/VBS spanned-record reassembly
	AsciiCharset            string // for encoding=ascii: ascii|latin1|windows-1252
	CorruptFields           bool   // emit a _corrupt_fields list column
	ImprovedNullDetection   bool
	StrictIntegralPrecision bool
	FloatingPointIBM        bool
	StrictSignOverpunch     bool
	FieldCodePages          map[string]string // sanitized field name -> code page
	DisplayPicAlwaysString  bool
	VariableSizeOccurs      bool // default true: ODO uses the counter, not max

	// --- output (mainframeconv-specific) ---
	Compression string
	BatchSize   int

	// --- remote storage ---
	//
	// Where a thing is, never what the secret is. Every backend resolves
	// credentials from its own ambient chain — instance or pod identity,
	// environment, shared config, a Kerberos ticket cache — because a secret
	// passed on the command line is readable from the process table by any
	// other user on the box and lands in shell history and job logs.
	S3Endpoint        string   // custom S3 endpoint (MinIO, Ceph, ECS)
	S3Region          string   // S3 region
	S3PathStyle       bool     // path-style addressing, usual for on-prem stores
	AzureAccount      string   // storage account for az:// URLs
	HDFSNamenodes     []string // namenodes for hdfs:/// URLs with no host
	HDFSUser          string   // simple-auth user (unsecured clusters)
	HDFSServicePrinc  string   // namenode service principal, default "nn"
	KerberosPrincipal string   // user@REALM
	KerberosKeytab    string   // keytab path; unset means use the ticket cache
	KerberosCCache    string   // ticket cache path; else KRB5CCNAME
	KerberosConf      string   // krb5.conf path; else KRB5_CONFIG, /etc/krb5.conf

	// --- behaviour ---
	Pedantic      bool
	OnRecordError string // halt (default) | skip
	// ParquetSkip lets on_record_error=skip drop a bad record from Parquet
	// output: the writer takes the half-built row back out and keeps the rows
	// around it. Off by default, when skip is refused for Parquet as before.
	ParquetSkip bool
	// KeepFailedOutput leaves a failed run's local output in place — a valid
	// Parquet file of the rows written before the failure — instead of
	// removing it. Off by default: a downstream job cannot tell an empty
	// failure from a successful empty extract, so nothing is left behind.
	KeepFailedOutput bool
	// FastPath decodes flat fixed-width layouts a block of records at a time,
	// column by column, instead of record by record. Same values; the files
	// differ in row-group size and in having no dictionary encoding
	// (see Dictionary). Off by default.
	FastPath bool
	// FastPathBlockRows is the column path's block size in records (0 means
	// 16384, or BatchSize if larger).
	FastPathBlockRows int
	// ParquetDictionary is "" (each writer's default), "off", or "text"
	// (column path only: dictionary-encode text columns).
	ParquetDictionary string
	InputGzip         bool // force gzip input (otherwise auto-detected)
	TargetPartMB      int  // approximate part-file size for parted output (0=off)

	// pending holds recognized-but-unimplemented options the caller set, so
	// convert can produce one clear error listing them.
	pending []string
}

type RecordFormat int

const (
	FormatFixed     RecordFormat = iota // F / FB
	FormatRDW                           // V
	FormatBDW                           // VB
	FormatASCIIText                     // D / D2 / T  (recognized, not implemented)
)

type Encoding int

const (
	EncodingEBCDIC Encoding = iota
	EncodingASCII           // recognized, not implemented
)

type TrimPolicy int

const (
	TrimBoth TrimPolicy = iota // default
	TrimNone
	TrimLeft
	TrimRight
	TrimKeepAll
)

// Default returns mainframeconv defaults.
func Default() Config {
	return Config{
		RecordFormat:            FormatFixed,
		IsRDWBigEndian:          true,
		IsBDWBigEndian:          true,
		IsRDWPartOfRecordLength: true,
		Encoding:                EncodingEBCDIC,
		EBCDICCodePage:          "cp037",
		StringTrimming:          TrimBoth,
		Compression:             "snappy",
		BatchSize:               8192,
		VariableSizeOccurs:      true,
	}
}

// knownOptions is the full recognized surface. The bool is whether the option
// is implemented in the current build.
var knownOptions = map[string]bool{
	// copybook input
	"copybook": true, "copybook_contents": true, "multi_copybook": false,
	// record format / framing
	"record_format": true, "record_length": true,
	"is_rdw_big_endian": true, "is_bdw_big_endian": true,
	"rdw_adjustment": true, "bdw_adjustment": true,
	"is_rdw_part_of_record_length": true,
	"file_start_offset":            true, "file_end_offset": true,
	"record_start_offset": true, "record_end_offset": true,
	"minimum_record_length": true, "maximum_record_length": true,
	"record_length_field": true, "record_length_map": true,
	"record_extractor": false,
	// encoding
	"encoding": true, "ebcdic_code_page": true, "string_trimming_policy": true,
	"ascii_charset": true, "ebcdic_code_page_class": false,
	"field_code_page": false, "is_utf16_big_endian": false,
	// numeric / type handling
	"floating_point_format": true, "strict_sign_overpunch": true,
	"improved_null_detection": true, "strict_integral_precision": true,
	"display_pic_always_string": true,
	// occurs
	"variable_size_occurs": true,
	// multisegment / hierarchical
	"segment_field": true, "segment_id_prefix": true,
	"redefine_segment_id_map": true, "generate_record_id": true,
	"generate_record_bytes": true, "generate_seg_id_fields_cnt": false,
	"segment_id_level0": true, "segment_id_level1": true,
	// schema shaping
	"schema_retention_policy": true, "drop_group_fillers": true,
	"drop_value_fillers": true, "filler_naming_policy": false,
	"non_terminals": true,
	// parallelism / performance
	"enable_indexes": false, "input_split_records": false,
	"input_split_size_mb": false,
	// remote storage (see the storage package)
	"s3_endpoint": true, "s3_region": true, "s3_path_style": true,
	"azure_account":  true,
	"hdfs_namenodes": true, "hdfs_user": true, "hdfs_service_principal": true,
	"kerberos_principal": true, "kerberos_keytab": true,
	"kerberos_ccache": true, "kerberos_conf": true,

	// debug / misc
	"debug": true, "pedantic": true,
	// mainframeconv-specific
	"compression": true, "batch": true, "target_part_mb": true,
	"on_record_error": true, "input_gzip": true,
	"parquet_skip": true, "failed_output": true, "fast_path": true,
	"fast_path_block_rows": true, "parquet_dictionary": true,
	"on_field_error": true, "on_short": true, "output_format": true, "csv_flatten_nested": true, "flatten_groups": true, "record_name": true, "copybook_format": true, "ignore_spanned_flag": true, "nest_children": true, "segment_children": true, "corrupt_fields": true, "nest_mode": true,
}

// FromOptions builds a Config from a key=value option map.
func FromOptions(opts map[string]string) (Config, error) {
	c := Default()

	// pedantic first so it governs unknown-key handling below.
	if v, ok := opts["pedantic"]; ok {
		c.Pedantic = parseBool(v, false)
	}

	for rawKey, val := range opts {
		// field_code_page:<codepage> = "FIELD1, FIELD2" (per-field encoding)
		if lk := strings.ToLower(strings.TrimSpace(rawKey)); strings.HasPrefix(lk, "field_code_page:") {
			cp := strings.TrimSpace(rawKey[strings.IndexByte(rawKey, ':')+1:])
			if c.FieldCodePages == nil {
				c.FieldCodePages = map[string]string{}
			}
			for _, fld := range strings.Split(val, ",") {
				name := strings.ToLower(strings.ReplaceAll(strings.TrimSpace(fld), "-", "_"))
				if name != "" {
					c.FieldCodePages[name] = cp
				}
			}
			continue
		}

		// redefine_segment_id_map:<REDEFINE-NAME> = <segment-id value>, one -O
		// per view. This is the per-entry form; the whole map can also be given
		// at once as JSON, or entry by entry as "NAME => VALUE". A "." separator
		// is accepted for the name because the user guide has long shown it.
		//
		// The name is taken from rawKey rather than the normalized key: a COBOL
		// name carries hyphens, and normalizing would turn DHS-CASH-SUMMARY into
		// DHS_CASH_SUMMARY, which matches no node in the copybook.
		if lk := strings.ToLower(strings.TrimSpace(rawKey)); strings.HasPrefix(lk, "redefine_segment_id_map:") ||
			strings.HasPrefix(lk, "redefine_segment_id_map.") || strings.HasPrefix(lk, "redefine-segment-id-map:") ||
			strings.HasPrefix(lk, "redefine-segment-id-map.") {
			name := strings.ToUpper(strings.TrimSpace(rawKey[strings.IndexAny(rawKey, ":.")+1:]))
			if name == "" {
				return c, fmt.Errorf("config: redefine_segment_id_map needs a redefine name, as redefine_segment_id_map:NAME=VALUE")
			}
			if c.RedefineSegmentIdMap == nil {
				c.RedefineSegmentIdMap = map[string]string{}
			}
			c.RedefineSegmentIdMap[name] = strings.TrimSpace(val)
			continue
		}

		key := normalizeKey(rawKey)
		implemented, known := lookup(key)
		if !known {
			if c.Pedantic {
				return c, fmt.Errorf("config: unrecognized option %q", rawKey)
			}
			continue // unknown options are ignored unless pedantic mode
		}
		if !implemented {
			c.pending = append(c.pending, rawKey)
			continue
		}
		if err := c.apply(key, val); err != nil {
			return c, err
		}
	}

	sort.Strings(c.pending)
	return c, nil
}

// Pending returns the recognized-but-unimplemented options the caller set.
func (c Config) Pending() []string { return c.pending }

// Warnings lists the settings that weaken a run's transport — today an
// s3_endpoint over plain http. The store is the customer's, so they are
// allowed, but never silent: the command prints them and writes them into its
// report, and a library caller should record them in its own evidence.
func (c Config) Warnings() []string {
	return storage.Config{S3Endpoint: c.S3Endpoint}.Warnings()
}

// RequireImplemented returns an error if any set option is not yet implemented.
func (c Config) RequireImplemented() error {
	if len(c.pending) == 0 {
		return nil
	}
	return fmt.Errorf("config: option(s) recognized but not yet implemented in this build: %s "+
		"(see PARAMETERS.md / BACKLOG.md)", strings.Join(c.pending, ", "))
}

func (c *Config) apply(key, val string) error {
	switch key {
	case "copybook":
		c.CopybookPath = val
	case "copybook_contents":
		c.CopybookContents = val
	case "record_format":
		f, err := parseRecordFormat(val)
		if err != nil {
			return err
		}
		c.RecordFormat = f
	case "record_length":
		return setInt(&c.RecordLength, val, key)
	case "record_length_field":
		c.RecordLengthField = strings.TrimSpace(val)
	case "record_length_map":
		m := map[string]int{}
		if err := json.Unmarshal([]byte(val), &m); err != nil {
			return fmt.Errorf("config: record_length_map must be JSON like {\"A\":4}: %w", err)
		}
		c.RecordLengthMap = m
	case "is_rdw_big_endian":
		c.IsRDWBigEndian = parseBool(val, true)
	case "is_bdw_big_endian":
		c.IsBDWBigEndian = parseBool(val, true)
	case "rdw_adjustment":
		return setInt(&c.RDWAdjustment, val, key)
	case "bdw_adjustment":
		return setInt(&c.BDWAdjustment, val, key)
	case "is_rdw_part_of_record_length":
		c.IsRDWPartOfRecordLength = parseBool(val, true)
	case "file_start_offset":
		return setInt(&c.FileStartOffset, val, key)
	case "file_end_offset":
		return setInt(&c.FileEndOffset, val, key)
	case "record_start_offset":
		return setInt(&c.RecordStartOffset, val, key)
	case "record_end_offset":
		return setInt(&c.RecordEndOffset, val, key)
	case "minimum_record_length":
		return setInt(&c.MinimumRecordLength, val, key)
	case "maximum_record_length":
		return setInt(&c.MaximumRecordLength, val, key)
	case "encoding":
		switch strings.ToLower(strings.TrimSpace(val)) {
		case "ebcdic":
			c.Encoding = EncodingEBCDIC
		case "ascii":
			c.Encoding = EncodingASCII
		default:
			return fmt.Errorf("config: unknown encoding %q", val)
		}
	case "ebcdic_code_page":
		c.EBCDICCodePage = val
	case "string_trimming_policy":
		t, err := parseTrim(val)
		if err != nil {
			return err
		}
		c.StringTrimming = t
	case "improved_null_detection":
		c.ImprovedNullDetection = parseBool(val, false)
	case "strict_integral_precision":
		c.StrictIntegralPrecision = parseBool(val, false)
	case "display_pic_always_string":
		c.DisplayPicAlwaysString = parseBool(val, false)
	case "strict_sign_overpunch":
		c.StrictSignOverpunch = parseBool(val, false)
	case "variable_size_occurs":
		c.VariableSizeOccurs = parseBool(val, true)
	case "segment_field":
		c.SegmentField = strings.TrimSpace(val)
	case "generate_record_id":
		c.GenerateRecordId = parseBool(val, false)
	case "generate_record_bytes":
		c.GenerateRecordBytes = parseBool(val, false)
	case "drop_group_fillers":
		c.DropGroupFillers = parseBool(val, false)
	case "drop_value_fillers":
		c.DropValueFillers = parseBool(val, false)
	case "segment_id_level0":
		c.SegmentIdLevel0 = strings.TrimSpace(val)
	case "segment_id_level1":
		c.SegmentIdLevel1 = strings.TrimSpace(val)
	case "segment_id_prefix":
		c.SegmentIdPrefix = strings.TrimSpace(val)
	case "non_terminals":
		for _, p := range strings.Split(val, ",") {
			if p = strings.TrimSpace(p); p != "" {
				c.NonTerminals = append(c.NonTerminals, p)
			}
		}
	case "s3_endpoint":
		ep := strings.TrimSpace(val)
		if _, err := storage.CheckS3Endpoint(ep); err != nil {
			return fmt.Errorf("config: %w", err)
		}
		c.S3Endpoint = ep
	case "s3_region":
		c.S3Region = strings.TrimSpace(val)
	case "s3_path_style":
		c.S3PathStyle = parseBool(val, false)
	case "azure_account":
		c.AzureAccount = strings.TrimSpace(val)
	case "hdfs_namenodes":
		c.HDFSNamenodes = nil
		for _, p := range strings.Split(val, ",") {
			if p = strings.TrimSpace(p); p != "" {
				c.HDFSNamenodes = append(c.HDFSNamenodes, p)
			}
		}
	case "hdfs_user":
		c.HDFSUser = strings.TrimSpace(val)
	case "hdfs_service_principal":
		c.HDFSServicePrinc = strings.TrimSpace(val)
	case "kerberos_principal":
		c.KerberosPrincipal = strings.TrimSpace(val)
	case "kerberos_keytab":
		c.KerberosKeytab = strings.TrimSpace(val)
	case "kerberos_ccache":
		c.KerberosCCache = strings.TrimSpace(val)
	case "kerberos_conf":
		c.KerberosConf = strings.TrimSpace(val)
	case "debug":
		v := strings.ToLower(strings.TrimSpace(val))
		if v == "true" || v == "hex" || v == "1" {
			c.Debug = "hex"
		}
	case "nest_children", "segment_children":
		c.NestChildren = parseBool(val, false)
	case "nest_mode":
		switch strings.ToLower(strings.TrimSpace(val)) {
		case "", "auto", "struct", "json":
			c.NestMode = strings.ToLower(strings.TrimSpace(val))
		default:
			return fmt.Errorf("config: nest_mode must be auto, struct or json")
		}
	case "ascii_charset":
		c.AsciiCharset = strings.TrimSpace(val)
	case "corrupt_fields":
		c.CorruptFields = parseBool(val, false)
	case "on_field_error":
		switch strings.ToLower(strings.TrimSpace(val)) {
		case "", "fail", "null":
			c.OnFieldError = strings.ToLower(strings.TrimSpace(val))
		default:
			return fmt.Errorf("config: on_field_error must be fail or null")
		}
	case "on_short":
		switch strings.ToLower(strings.TrimSpace(val)) {
		case "", "error", "null", "pad":
			c.OnShort = strings.ToLower(strings.TrimSpace(val))
		default:
			return fmt.Errorf("config: on_short must be error, null or pad")
		}
	case "output_format":
		switch strings.ToLower(strings.TrimSpace(val)) {
		case "", "parquet", "avro", "csv", "json", "jsonl", "ndjson":
			c.OutputFormat = strings.ToLower(strings.TrimSpace(val))
		case "orc":
			return fmt.Errorf("config: output_format=orc is not supported. " +
				"No production-quality pure-Go ORC writer exists, and adding one would mean " +
				"either an unmaintained dependency or a cgo build. Use parquet (columnar, the " +
				"closest equivalent) or avro; both are read by Hive, Spark, Impala and Trino")
		default:
			return fmt.Errorf("config: output_format must be parquet, avro, csv, json or jsonl")
		}
	case "parquet_skip":
		c.ParquetSkip = parseBool(val, false)
	case "failed_output":
		switch strings.ToLower(strings.TrimSpace(val)) {
		case "", "delete", "remove":
			c.KeepFailedOutput = false
		case "keep":
			c.KeepFailedOutput = true
		default:
			return fmt.Errorf("config: failed_output must be delete or keep")
		}
	case "fast_path":
		c.FastPath = parseBool(val, false)
	case "fast_path_block_rows":
		return setInt(&c.FastPathBlockRows, val, key)
	case "parquet_dictionary":
		switch v := strings.ToLower(strings.TrimSpace(val)); v {
		case "", "default", "on":
			c.ParquetDictionary = ""
		case "off", "text":
			c.ParquetDictionary = v
		default:
			return fmt.Errorf("config: parquet_dictionary must be default, off or text")
		}
	case "csv_flatten_nested":
		c.CSVFlattenNested = parseBool(val, false)
	case "flatten_groups":
		c.FlattenGroups = parseBool(val, false)
	case "record_name":
		c.RecordName = strings.TrimSpace(val)
	case "copybook_format":
		switch strings.ToLower(strings.TrimSpace(val)) {
		case "", "auto", "fixed", "free":
			c.CopybookFormat = strings.ToLower(strings.TrimSpace(val))
		default:
			return fmt.Errorf("config: copybook_format must be auto, fixed or free")
		}
	case "ignore_spanned_flag":
		c.IgnoreSpannedFlag = parseBool(val, false)
	case "schema_retention_policy":
		switch strings.ToLower(strings.TrimSpace(val)) {
		case "", "collapse_root":
			c.SchemaKeepOriginal = false
		case "keep_original":
			c.SchemaKeepOriginal = true
		default:
			return fmt.Errorf("config: unknown schema_retention_policy %q", val)
		}
	case "redefine_segment_id_map":
		if c.RedefineSegmentIdMap == nil {
			c.RedefineSegmentIdMap = map[string]string{}
		}
		// Repeated -O flags for this option arrive joined by newlines: one map,
		// several entries. A single value is just the one-line case.
		for _, line := range strings.Split(val, "\n") {
			t := strings.TrimSpace(line)
			if t == "" {
				continue
			}
			if strings.HasPrefix(t, "{") {
				m := map[string]string{}
				if err := json.Unmarshal([]byte(t), &m); err != nil {
					return fmt.Errorf("config: redefine_segment_id_map JSON: %w", err)
				}
				for k, v := range m {
					c.RedefineSegmentIdMap[strings.ToUpper(k)] = v
				}
			} else if strings.Contains(t, "=>") {
				parts := strings.SplitN(t, "=>", 2)
				name := strings.ToUpper(strings.TrimSpace(parts[0]))
				c.RedefineSegmentIdMap[name] = strings.TrimSpace(parts[1])
			} else {
				return fmt.Errorf("config: redefine_segment_id_map must be JSON, " +
					"\"NAME => VALUE\", or redefine_segment_id_map:NAME=VALUE")
			}
		}
	case "floating_point_format":
		switch strings.ToLower(strings.TrimSpace(val)) {
		case "", "ieee754", "ieee":
			c.FloatingPointIBM = false
		case "ibm", "ibm_hex", "hfp":
			c.FloatingPointIBM = true
		default:
			return fmt.Errorf("config: unknown floating_point_format %q", val)
		}
	case "compression":
		c.Compression = val
	case "batch":
		return setInt(&c.BatchSize, val, key)
	case "pedantic":
		c.Pedantic = parseBool(val, false)
	case "on_record_error":
		switch strings.ToLower(strings.TrimSpace(val)) {
		case "", "halt", "skip":
			c.OnRecordError = strings.ToLower(strings.TrimSpace(val))
		default:
			return fmt.Errorf("config: on_record_error must be halt or skip")
		}
	case "input_gzip":
		c.InputGzip = parseBool(val, false)
	case "target_part_mb":
		return setInt(&c.TargetPartMB, val, key)
	}
	return nil
}

func lookup(key string) (implemented, known bool) {
	// exact match
	if impl, ok := knownOptions[key]; ok {
		return impl, true
	}
	// prefixed families ("field_code_page:NAME", "redefine-segment-id-map:0", …)
	for _, fam := range []string{"field_code_page", "redefine_segment_id_map", "segment_id_level", "segment_children"} {
		if strings.HasPrefix(key, fam) {
			return false, true
		}
	}
	return false, false
}

func normalizeKey(k string) string {
	k = strings.ToLower(strings.TrimSpace(k))
	k = strings.ReplaceAll(k, "-", "_")
	// collapse "segment_id_level0" → family "segment_id_level"; keep suffix out
	if i := strings.IndexByte(k, ':'); i >= 0 {
		k = k[:i]
	}
	return k
}

func parseRecordFormat(v string) (RecordFormat, error) {
	switch strings.ToUpper(strings.TrimSpace(v)) {
	case "", "F", "FB", "FIXED":
		return FormatFixed, nil
	case "V", "RDW", "VARIABLE":
		return FormatRDW, nil
	case "VB", "BDW":
		return FormatBDW, nil
	case "D", "D2", "T":
		return FormatASCIIText, nil
	default:
		return FormatFixed, fmt.Errorf("config: unknown record_format %q", v)
	}
}

func parseTrim(v string) (TrimPolicy, error) {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "", "both":
		return TrimBoth, nil
	case "none":
		return TrimNone, nil
	case "left":
		return TrimLeft, nil
	case "right":
		return TrimRight, nil
	case "keep_all":
		return TrimKeepAll, nil
	default:
		return TrimBoth, fmt.Errorf("config: unknown string_trimming_policy %q", v)
	}
}

func parseBool(v string, def bool) bool {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "true", "t", "1", "yes":
		return true
	case "false", "f", "0", "no":
		return false
	default:
		return def
	}
}

func setInt(dst *int, v, key string) error {
	n, err := strconv.Atoi(strings.TrimSpace(v))
	if err != nil {
		return fmt.Errorf("config: option %q expects an integer, got %q", key, v)
	}
	*dst = n
	return nil
}

// AddedColumn is a constant column appended to the output.
//
// Mirrors parquetw.AddedColumn rather than importing it, following the same
// split the Behaviour struct already uses: config is the user-facing shape,
// parquetw is the writer's.
type AddedColumn struct {
	Name  string
	Type  string // string | long | date | timestamp
	Value string
}
