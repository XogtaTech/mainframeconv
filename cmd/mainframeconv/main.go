// Command mainframeconv reads an EBCDIC mainframe data file — described by a
// COBOL copybook or a DB2 UNLOAD LOAD card — and writes it in the output format
// you ask for: Parquet, Avro, CSV, JSON or JSONL. With -to-ebcdic it runs the
// other way, writing the mainframe file from those formats (see toebcdic.go).
//
//	mainframeconv -copybook cust.cpy -data cust.dat -out cust.parquet
//	mainframeconv -copybook cust.cpy -data cust.dat -out cust.avro -output-format avro
//	mainframeconv -copybook cust.cpy -data cust.dat -out cust.csv  -output-format csv
//	mainframeconv -copybook cust.cpy -reclen-only
//	mainframeconv -copybook c.cpy -data c.dat -out c.parquet \
//	         -O record_format=V -O is_rdw_big_endian=true -O rdw_adjustment=-4
//
// CSV rows are flat, so a copybook containing a group item or an OCCURS array is
// rejected before anything is written rather than silently flattened; pass
// -O csv_flatten_nested=true to accept the lossy behaviour deliberately.
//
// Options can be given as friendly flags (-codepage, -format, …) or as
// -O key=value option pairs (repeatable). -O values win on conflict. Recognized
// options that are not yet implemented cause a clear error unless
// -allow-unimplemented is set (they are then skipped with a warning).
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/xogtatech/gomainframe/canon"
	"github.com/xogtatech/mainframeconv/config"
	"github.com/xogtatech/mainframeconv/convert"
	"github.com/xogtatech/mainframeconv/storage"
	// The remote backends (s3://, gs://, abfss://, az://, hdfs://) are linked
	// by backend_*.go, each behind a build tag that leaves it out: see there.
)

type optionFlags map[string]string

// version is set at build time via -ldflags "-X main.version=<v>"; it defaults
// to "dev" for plain `go build`.
var version = "dev"

func (o optionFlags) String() string { return "" }
func (o optionFlags) Set(kv string) error {
	i := strings.IndexByte(kv, '=')
	if i < 0 {
		return fmt.Errorf("expected key=value, got %q", kv)
	}
	key, val := strings.TrimSpace(kv[:i]), kv[i+1:]

	// One map, several -O flags: a redefine map needs an entry per view, and
	// storing them under the same key means a plain overwrite keeps only the
	// last one — leaving every other view unselected and silently decoded over
	// every record. Accumulate instead; config splits the lines apart again.
	if accumulates(key) {
		if old, dup := o[key]; dup {
			o[key] = old + "\n" + val
			return nil
		}
	}
	o[key] = val
	return nil
}

// accumulates reports whether repeated -O flags for a key describe one
// collection rather than overriding each other.
func accumulates(key string) bool {
	k := strings.ToLower(strings.TrimSpace(key))
	k = strings.ReplaceAll(k, "-", "_")
	return k == "redefine_segment_id_map"
}

// streaming reports whether either end of the conversion is a pipe rather than
// a file. "-" means stdin for -data and stdout for -out, which lets the tool sit
// in a pipeline behind any transport — z/OSMF, Zowe, SFTP, an object store —
// without staging the extract on local disk first.
func streaming(dataPath, outPath string) bool {
	return dataPath == "-" || outPath == "-"
}

// runStreaming converts from stdin and/or to stdout. schemaPath is a copybook
// unless isLoadcard is set, in which case it is a DB2 LOAD control card.
func runStreaming(schemaPath, dataPath, outPath string, cfg config.Config, isLoadcard bool) (int, error) {
	schema, err := readRef(cfg, schemaPath)
	if err != nil {
		return 0, err
	}

	// storage.Open/Create handle "-" as stdio, a local path, or a bucket URL,
	// so a pipeline can pull from an object store and push to another one
	// without either end touching local disk.
	inRC, err := storage.Open(context.Background(), dataPath, storageFor(cfg))
	if err != nil {
		return 0, err
	}
	defer inRC.Close()
	in := io.Reader(inRC)

	outWC, err := storage.Create(context.Background(), outPath, storageFor(cfg))
	if err != nil {
		return 0, err
	}
	// Close is the commit point for a remote object, so its error decides
	// whether the run succeeded; a deferred close would discard it.
	defer outWC.Close()
	out := io.Writer(outWC)

	if isLoadcard {
		return convert.RunDB2(string(schema), in, out, cfg)
	}
	return convert.RunWithConfig(string(schema), in, out, cfg)
}

func main() {
	copybookPath := flag.String("copybook", "", "path to the COBOL copybook (required)")
	loadcardPath := flag.String("loadcard", "", "path to a DB2 UNLOAD LOAD control card (schema source, instead of -copybook)")
	dataPath := flag.String("data", "", "path to the EBCDIC data file, or - to read stdin")
	outPath := flag.String("out", "", "output file path, - for stdout, or a directory when sharding")
	reclenOnly := flag.Bool("reclen-only", false, "print the derived fixed record length and exit")
	emit := flag.String("emit", "parquet", "output mode: parquet | json")
	allowUnimpl := flag.Bool("allow-unimplemented", false, "skip recognized-but-unimplemented options with a warning instead of erroring")
	shards := flag.Int("shards", 1, "parallel shards; when >1, -out is a directory of part-*.parquet")
	byteRange := flag.String("byte-range", "", "convert only byte range START:END (record-aligned) to -out")
	indexSlice := flag.String("index-slice", "", "convert only shard I/N (0-based) to -out, for external orchestration")
	targetPartMB := flag.Int("target-part-mb", 0, "when >0, -out is a directory of size-bounded part-*.parquet files")

	// Friendly flags (seed the option map; -O overrides).
	codepage := flag.String("codepage", "cp037", "EBCDIC code page: cp037 | cp1047 | cp273 | cp277 | cp278 | cp280 | cp284 | cp285 | cp297 | cp500 | cp871 | cp1140-cp1149 (ibmNNN or NNN also accepted)")
	format := flag.String("format", "fixed", "record format: fixed | rdw | bdw")
	reclen := flag.Int("reclen", 0, "fixed record length override (0 = derive)")
	compression := flag.String("compression", "snappy", "compression: snappy | zstd | gzip | none")
	outputFormat := flag.String("output-format", "parquet", "output format: parquet | avro | csv | json | jsonl")
	csvFlatten := flag.Bool("csv-flatten-nested", false, "csv only: JSON-encode nested fields instead of failing")
	recordName := flag.String("record-name", "", "select one 01-level layout from a copybook that declares several")
	copybookFormat := flag.String("copybook-format", "", "copybook line format: auto (default) | fixed | free")
	trim := flag.Bool("trim", true, "trim trailing spaces/NULs on text fields")
	batch := flag.Int("batch", 8192, "rows per Arrow record batch")

	opts := optionFlags{}
	flag.Var(&opts, "O", "ingestion option as key=value (repeatable)")

	showVersion := flag.Bool("version", false, "print version and exit")
	showStats := flag.Bool("stats", true, "after a conversion, print elapsed time, throughput, CPU and peak memory to stderr")

	flag.Parse()

	// Measured from here, so the figures cover copybook parsing and schema
	// construction too — not just the record loop. Reported on the way out of a
	// successful conversion; the error paths exit before it and stay silent.
	stats := newRunStats(*showStats, *dataPath, *shards)
	defer stats.report(os.Stderr)

	if *showVersion {
		fmt.Printf("mainframeconv %s\n", version)
		fmt.Println("Copyright 2026 Xogta Technologies Limited")
		fmt.Println("Apache-2.0.")
		return
	}

	if *copybookPath == "" && *loadcardPath == "" {
		fmt.Fprintln(os.Stderr, "error: -copybook or -loadcard is required")
		flag.Usage()
		os.Exit(2)
	}

	// The output format has never been taken from the -out extension, so
	// `-out data.csv` with no -output-format wrote Parquet into a file named
	// .csv — bytes that open as a screenful of binary. Take the extension as
	// the format when nothing else says otherwise, and refuse the combination
	// outright when it contradicts an explicit choice.
	if ext, ok := formatFromPath(*outPath); ok && !*toEBCDIC {
		explicit := explicitOutputFormat(opts)
		switch {
		case !explicit:
			*outputFormat = ext
		case !sameFormat(*outputFormat, ext):
			fmt.Fprintf(os.Stderr,
				"error: -out %q names a %s file but the output format is %s.\n"+
					"  Writing %s bytes to that name produces a file nothing can open by its extension.\n"+
					"  Drop the format flag to write %s, or give the file a matching name.\n",
				*outPath, ext, canonFormat(*outputFormat), canonFormat(*outputFormat), ext)
			os.Exit(2)
		}
	}

	// Seed option map from friendly flags, then let -O win.
	merged := map[string]string{
		"ebcdic_code_page":       *codepage,
		"record_format":          friendlyFormat(*format),
		"compression":            *compression,
		"batch":                  fmt.Sprintf("%d", *batch),
		"string_trimming_policy": trimPolicy(*trim),
		"output_format":          *outputFormat,
		"csv_flatten_nested":     fmt.Sprintf("%t", *csvFlatten),
		"record_name":            *recordName,
		"copybook_format":        *copybookFormat,
	}
	if *reclen > 0 {
		merged["record_length"] = fmt.Sprintf("%d", *reclen)
	}
	for k, v := range opts {
		merged[k] = v
	}

	cfg, err := config.FromOptions(merged)
	if err != nil {
		fatal(err)
	}
	// Allowed, because the store is the customer's, but never silent.
	for _, w := range cfg.Warnings() {
		fmt.Fprintf(os.Stderr, "warning: %s\n", w)
	}

	// Reverse mode: rows in, mainframe file out.
	if *toEBCDIC {
		schemaPath, isLoadcard := *copybookPath, false
		if *loadcardPath != "" {
			schemaPath, isLoadcard = *loadcardPath, true
		}
		n, err := runToEBCDIC(schemaPath, isLoadcard, *dataPath, *outPath, cfg)
		if err != nil {
			fmt.Fprintf(os.Stderr, "to-ebcdic failed after %d records: %v\n", n, err)
			os.Exit(1)
		}
		if *outPath != "-" {
			fmt.Printf("wrote %d records to %s\n", n, *outPath)
		}
		stats.finished(int(n))
		return
	}

	// DB2 UNLOAD (LOAD-card schema source) short-circuits the copybook paths.
	if *loadcardPath != "" {
		var n int
		var err error
		if streaming(*dataPath, *outPath) {
			n, err = runStreaming(*loadcardPath, *dataPath, *outPath, cfg, true)
		} else {
			n, err = convert.RunDB2Files(*loadcardPath, *dataPath, *outPath, cfg)
		}
		if err != nil {
			fmt.Fprintf(os.Stderr, "conversion failed after %d records: %v\n", n, err)
			os.Exit(1)
		}
		fmt.Printf("wrote %d records to %s\n", n, *outPath)
		stats.finished(n)
		return
	}

	if *reclenOnly {
		cb, err := readRef(cfg, *copybookPath)
		if err != nil {
			fatal(err)
		}
		n, err := convert.DeriveRecordLength(string(cb))
		if err != nil {
			fatal(err)
		}
		fmt.Printf("record length: %d bytes\n", n)
		return
	}

	if pending := cfg.Pending(); len(pending) > 0 {
		if *allowUnimpl {
			fmt.Fprintf(os.Stderr, "warning: ignoring not-yet-implemented option(s): %s\n", strings.Join(pending, ", "))
		} else {
			fatal(cfg.RequireImplemented())
		}
	}

	if *emit == "json" {
		if *dataPath == "" {
			fmt.Fprintln(os.Stderr, "error: -data is required for -emit json")
			os.Exit(2)
		}
		if err := emitJSON(*copybookPath, *dataPath, cfg); err != nil {
			fatal(err)
		}
		return
	}

	if *dataPath == "" || *outPath == "" {
		fmt.Fprintln(os.Stderr, "error: -data and -out are required")
		os.Exit(2)
	}

	// A pipe on either end: convert as a stream. Sharding, byte ranges and
	// parted output all need to seek, so they are rejected rather than silently
	// falling back to a single sequential pass.
	if streaming(*dataPath, *outPath) {
		for flag, set := range map[string]bool{
			"-shards": *shards > 1, "-byte-range": *byteRange != "",
			"-index-slice": *indexSlice != "", "-target-part-mb": *targetPartMB > 0,
		} {
			if set {
				fmt.Fprintf(os.Stderr, "error: %s needs a seekable file, not a pipe\n", flag)
				os.Exit(2)
			}
		}
		n, err := runStreaming(*copybookPath, *dataPath, *outPath, cfg, false)
		if err != nil {
			fmt.Fprintf(os.Stderr, "conversion failed after %d records: %v\n", n, err)
			os.Exit(1)
		}
		if *outPath != "-" {
			fmt.Printf("wrote %d records to %s\n", n, *outPath)
		} else {
			fmt.Fprintf(os.Stderr, "wrote %d records\n", n)
		}
		stats.finished(n)
		return
	}

	if *byteRange != "" {
		var start, end int64
		if _, err := fmt.Sscanf(*byteRange, "%d:%d", &start, &end); err != nil {
			fmt.Fprintf(os.Stderr, "error: -byte-range must be START:END: %v\n", err)
			os.Exit(2)
		}
		n, err := convert.RunFilesRange(*copybookPath, *dataPath, *outPath, cfg, start, end)
		if err != nil {
			fmt.Fprintf(os.Stderr, "conversion failed after %d records: %v\n", n, err)
			os.Exit(1)
		}
		fmt.Printf("wrote %d records to %s (byte range %s)\n", n, *outPath, *byteRange)
		stats.finished(n)
		return
	}
	if *indexSlice != "" {
		var i, n int
		if _, err := fmt.Sscanf(*indexSlice, "%d/%d", &i, &n); err != nil {
			fmt.Fprintf(os.Stderr, "error: -index-slice must be I/N: %v\n", err)
			os.Exit(2)
		}
		got, err := convert.RunFilesIndexSlice(*copybookPath, *dataPath, *outPath, cfg, i, n)
		if err != nil {
			fmt.Fprintf(os.Stderr, "conversion failed after %d records: %v\n", got, err)
			os.Exit(1)
		}
		fmt.Printf("wrote %d records to %s (slice %s)\n", got, *outPath, *indexSlice)
		stats.finished(got)
		return
	}

	if *targetPartMB > 0 {
		cfg.TargetPartMB = *targetPartMB
	}
	if cfg.TargetPartMB > 0 {
		n, err := convert.RunFilesParted(*copybookPath, *dataPath, *outPath, cfg, cfg.TargetPartMB)
		if err != nil {
			fmt.Fprintf(os.Stderr, "conversion failed after %d records: %v\n", n, err)
			os.Exit(1)
		}
		fmt.Printf("wrote %d records to %s (~%d MB parts)\n", n, *outPath, cfg.TargetPartMB)
		stats.finished(n)
		return
	}

	if *shards > 1 {
		n, err := convert.RunFilesSharded(*copybookPath, *dataPath, *outPath, cfg, *shards)
		if err != nil {
			fmt.Fprintf(os.Stderr, "conversion failed after %d records: %v\n", n, err)
			os.Exit(1)
		}
		fmt.Printf("wrote %d records to %s (sharded)\n", n, *outPath)
		stats.finished(n)
		return
	}

	n, err := convert.RunFilesWithConfig(*copybookPath, *dataPath, *outPath, cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "conversion failed after %d records: %v\n", n, err)
		os.Exit(1)
	}
	fmt.Printf("wrote %d records to %s\n", n, *outPath)
	stats.finished(n)
}

func friendlyFormat(f string) string {
	switch strings.ToLower(f) {
	case "rdw":
		return "V"
	case "bdw":
		return "VB"
	default:
		return "F"
	}
}

func trimPolicy(trim bool) string {
	if trim {
		return "right"
	}
	return "none"
}

func emitJSON(copybookPath, dataPath string, cfg config.Config) error {
	cb, err := readRef(cfg, copybookPath)
	if err != nil {
		return err
	}
	data, err := readRef(cfg, dataPath)
	if err != nil {
		return err
	}
	rows, err := decodeJSONRows(string(cb), data, cfg)
	if err != nil {
		return err
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(rows)
}

// decodeJSONRows decodes data for -emit json. file_start_offset and
// file_end_offset window it as they window the Parquet path's input.
func decodeJSONRows(copybookText string, data []byte, cfg config.Config) ([]map[string]any, error) {
	if cfg.FileStartOffset > 0 || cfg.FileEndOffset > 0 {
		start, end := cfg.FileStartOffset, len(data)-cfg.FileEndOffset
		if start < 0 || end < start {
			return nil, fmt.Errorf("file offsets [%d,%d] invalid for %d-byte input", cfg.FileStartOffset, cfg.FileEndOffset, len(data))
		}
		data = data[start:end]
	}
	return canon.DecodeFile(copybookText, data, jsonOptions(cfg))
}

// jsonOptions maps the -O options onto the library's decode options for
// -emit json.
//
// The framing options must be here as well as the decode ones: this path
// frames records itself, through canon, and an option left out is silently
// discarded. rdw_adjustment, is_rdw_big_endian and record_start_offset were
// accepted and ignored here while the Parquet path honoured them, so a file
// that converted to Parquet failed with -emit json ("short RDW record").
func jsonOptions(cfg config.Config) canon.Options {
	format := "fixed"
	switch cfg.RecordFormat {
	case config.FormatRDW:
		format = "rdw"
	case config.FormatBDW:
		format = "bdw"
	case config.FormatASCIIText:
		format = "d"
	}
	codePage := cfg.EBCDICCodePage
	if cfg.Encoding == config.EncodingASCII {
		codePage = "ascii"
		if cfg.AsciiCharset != "" {
			codePage = cfg.AsciiCharset
		}
	}
	return canon.Options{
		CodePage:       codePage,
		RecordFormat:   format,
		RecordLength:   cfg.RecordLength,
		CopybookFormat: cfg.CopybookFormat,
		RecordName:     cfg.RecordName,

		// Framing.
		RDWBigEndian:          &cfg.IsRDWBigEndian,
		BDWBigEndian:          &cfg.IsBDWBigEndian,
		RDWAdjustment:         cfg.RDWAdjustment,
		BDWAdjustment:         cfg.BDWAdjustment,
		RDWPartOfRecordLength: &cfg.IsRDWPartOfRecordLength,
		RecordStartOffset:     cfg.RecordStartOffset,
		RecordEndOffset:       cfg.RecordEndOffset,
		MinRecordLength:       cfg.MinimumRecordLength,
		MaxRecordLength:       cfg.MaximumRecordLength,
		IgnoreSpannedFlag:     cfg.IgnoreSpannedFlag,
		RecordLengthField:     cfg.RecordLengthField,
		RecordLengthMap:       cfg.RecordLengthMap,

		TrimRight:            cfg.StringTrimming != config.TrimNone && cfg.StringTrimming != config.TrimKeepAll,
		NullDetection:        cfg.ImprovedNullDetection,
		StrictDecimal:        cfg.StrictIntegralPrecision,
		FloatIBM:             cfg.FloatingPointIBM,
		DisplayAlwaysString:  cfg.DisplayPicAlwaysString,
		ODOUseMaxSize:        !cfg.VariableSizeOccurs,
		StrictOverpunch:      cfg.StrictSignOverpunch,
		FieldCodePages:       cfg.FieldCodePages,
		SegmentField:         cfg.SegmentField,
		RedefineSegmentIdMap: cfg.RedefineSegmentIdMap,
		GenerateRecordId:     cfg.GenerateRecordId,
		GenerateRecordBytes:  cfg.GenerateRecordBytes,
		SchemaKeepOriginal:   cfg.SchemaKeepOriginal,
		DropGroupFillers:     cfg.DropGroupFillers,
		DropValueFillers:     cfg.DropValueFillers,
		SegmentIdLevel0:      cfg.SegmentIdLevel0,
		SegmentIdLevel1:      cfg.SegmentIdLevel1,
		SegmentIdPrefix:      cfg.SegmentIdPrefix,
		NonTerminals:         cfg.NonTerminals,
		Debug:                cfg.Debug != "",
		NestChildren:         cfg.NestChildren,
		OnFieldErrorNull:     cfg.OnFieldError == "null",
		OnShort:              cfg.OnShort,
		CorruptFields:        cfg.CorruptFields,
	}
}

func fatal(err error) {
	fmt.Fprintf(os.Stderr, "error: %v\n", err)
	os.Exit(1)
}
