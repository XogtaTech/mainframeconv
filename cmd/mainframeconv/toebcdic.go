package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"

	"github.com/xogtatech/mainframeconv/config"
	"github.com/xogtatech/mainframeconv/convert"
	"github.com/xogtatech/mainframeconv/storage"
)

// The reverse direction: -to-ebcdic reads rows (CSV, JSON, JSONL, Parquet or
// Avro) from -data and writes the mainframe data file the copybook describes
// to -out.
//
//	mainframeconv -to-ebcdic -copybook cust.cpy -data cust.csv -out cust.dat
//	mainframeconv -to-ebcdic -copybook cust.cpy -data cust.parquet -out cust.dat -format rdw
//
// The code page, record format and framing come from the same flags and -O
// options as reading, so a file converts back with the options it was read
// with. The policies below exist only in this direction; each defaults to the
// strict choice.

var (
	toEBCDIC      = flag.Bool("to-ebcdic", false, "reverse mode: write a mainframe data file to -out from the rows in -data (csv, json, jsonl, parquet or avro)")
	inputFormat   = flag.String("input-format", "", "to-ebcdic: input format csv | json | jsonl | parquet | avro (default: from the -data extension)")
	reportPath    = flag.String("report", "", "to-ebcdic: also write the run report (record count, numeric field sums) as JSON to this path")
	textOverflow  = flag.String("text-overflow", "error", "to-ebcdic: text longer than its PIC X field: error | truncate")
	unmappable    = flag.String("unmappable", "error", "to-ebcdic: a character the code page cannot represent: error | substitute")
	rounding      = flag.String("rounding", "error", "to-ebcdic: decimal places a field has no room for: error | half-up | half-even | truncate")
	onMissing     = flag.String("on-missing", "error", "to-ebcdic: a field with no value: error | default (zero / spaces) | spaces | low-values")
	fillerFill    = flag.String("filler", "spaces", "to-ebcdic: FILLER and padding bytes: spaces | low-values")
	truncBin      = flag.Bool("trunc-bin", false, "to-ebcdic: COMP/COMP-4/BINARY hold their full binary range (TRUNC(BIN)) instead of their PICTURE digits")
	positiveSign  = flag.String("positive-sign", "C", "to-ebcdic: sign nibble for positive values of signed zoned and packed fields: C | F")
	unsignedSign  = flag.String("unsigned-sign", "F", "to-ebcdic: sign nibble of unsigned zoned and packed fields: F | C")
	rejectUnknown = flag.Bool("reject-unknown", false, "to-ebcdic: an input column that names no copybook field is an error")
	blockSize     = flag.Int("block-size", 0, "to-ebcdic: largest VB block in bytes, BDW included (0 = 32760)")
	avroMaxRecs   = flag.Int64("avro-max-records", 0, "to-ebcdic: most records an Avro input may hold (0 = unlimited)")
	avroMaxBytes  = flag.Int64("avro-max-bytes", 0, "to-ebcdic: most decompressed bytes an Avro input may hold (0 = unlimited)")
	redefines     = redefineFlags{}
)

func init() {
	flag.Var(redefines, "redefine", "to-ebcdic: MEMBER or BASE=MEMBER, the REDEFINES member to write (repeatable; default: the longest member the row has a value for)")
}

// redefineFlags collects -redefine choices, keyed by an upper-case member name.
type redefineFlags map[string]string

func (r redefineFlags) String() string { return "" }
func (r redefineFlags) Set(v string) error {
	base, member, ok := strings.Cut(v, "=")
	if !ok {
		member = base
	}
	base, member = strings.ToUpper(strings.TrimSpace(base)), strings.TrimSpace(member)
	if base == "" || member == "" {
		return fmt.Errorf("expected MEMBER or BASE=MEMBER, got %q", v)
	}
	r[base] = member
	return nil
}

func writeOptions() convert.WriteOptions {
	return convert.WriteOptions{
		InputFormat:    *inputFormat,
		TextOverflow:   *textOverflow,
		Unmappable:     *unmappable,
		Rounding:       *rounding,
		OnMissing:      *onMissing,
		Filler:         *fillerFill,
		TruncBin:       *truncBin,
		PositiveSign:   *positiveSign,
		UnsignedSign:   *unsignedSign,
		RejectUnknown:  *rejectUnknown,
		BlockSize:      *blockSize,
		RedefineChoice: map[string]string(redefines),
		AvroLimits:     convert.AvroLimits{MaxRecords: *avroMaxRecs, MaxTotalBytes: *avroMaxBytes},
	}
}

// runToEBCDIC runs the reverse conversion and prints the report to stderr.
func runToEBCDIC(schemaPath string, isLoadcard bool, dataPath, outPath string, cfg config.Config) (int64, error) {
	if dataPath == "" || outPath == "" {
		return 0, fmt.Errorf("-data (the rows to write) and -out (the mainframe file) are required")
	}
	w := writeOptions()
	if w.InputFormat == "" {
		if f, ok := convert.InputFormatFromPath(dataPath); ok {
			w.InputFormat = f
		}
	}
	schema, err := readRef(cfg, schemaPath)
	if err != nil {
		return 0, err
	}
	in, err := storage.Open(context.Background(), dataPath, storageFor(cfg))
	if err != nil {
		return 0, err
	}
	defer in.Close()
	out, err := storage.Create(context.Background(), outPath, storageFor(cfg))
	if err != nil {
		return 0, err
	}
	rep, runErr := convert.RunToEBCDIC(string(schema), isLoadcard, in, out, cfg, w)
	if cerr := out.Close(); runErr == nil {
		runErr = cerr
	}
	if runErr != nil {
		// A partial mainframe file looks like a complete one to whatever
		// reads it next, so a failed run leaves no local output behind.
		if outPath != "-" && !strings.Contains(outPath, "://") && !cfg.KeepFailedOutput {
			_ = os.Remove(outPath)
		}
		var n int64
		if rep != nil {
			n = rep.Records
		}
		return n, runErr
	}
	rep.WriteText(os.Stderr)
	if *reportPath != "" {
		b, err := json.MarshalIndent(rep, "", "  ")
		if err != nil {
			return rep.Records, err
		}
		if err := os.WriteFile(*reportPath, append(b, '\n'), 0o640); err != nil { // #nosec G306 -- 0640 like every output: the report's control sums come from the data, so not world-readable; group-readable by intent
			return rep.Records, err
		}
	}
	return rep.Records, nil
}
