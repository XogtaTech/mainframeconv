package convert

import (
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"strconv"
	"strings"

	"github.com/apache/arrow-go/v18/parquet/compress"

	"github.com/xogtatech/gomainframe/canon"
	"github.com/xogtatech/gomainframe/copybook"
	"github.com/xogtatech/gomainframe/encoding"
	"github.com/xogtatech/mainframeconv/avrow"
	"github.com/xogtatech/mainframeconv/config"
)

// Sink consumes raw mainframe records and writes them in some output format.
// Every format flows through the same record loop in runWithRoot, so framing,
// ODO, and multisegment handling are shared. Parquet uses the Arrow-based
// writer; the text formats decode each record with the gomainframe library
// (canon) and render the resulting value map — no Arrow involved.
type Sink interface {
	WriteRecord(rec []byte) error
	Close() error
}

// errSkipWithParquet refuses on_record_error=skip wherever the writer is
// Parquet — the record loop and the parted path — unless parquet_skip is set.
//
// The Parquet writer builds each row column by column. A record that fails
// part-way is taken back out (the rows around it are kept), so skipping it is
// safe; it stays opt-in because it was refused for so long that a caller may
// rely on the refusal.
var errSkipWithParquet = fmt.Errorf(
	"convert: on_record_error=skip with output_format=parquet needs parquet_skip=true, " +
		"which drops each bad record and keeps the rows around it.\n  Or use " +
		"on_field_error=null to null just the field that failed and keep the record, or " +
		"choose a row-oriented output_format (avro, jsonl, csv)")

// buildSink builds the writer for a row-oriented cfg.OutputFormat. Parquet is
// not built here: the record loop builds it, because it is the one format that
// can roll to a new output by size and take the column-at-a-time path.
func buildSink(cfg config.Config, out io.Writer, root *copybook.Node, dec *encoding.Decoder, mixed *encoding.MixedDecoder, codec compress.Compression) (Sink, error) {
	format := strings.ToLower(strings.TrimSpace(cfg.OutputFormat))
	switch format {
	case "", "parquet":
		return nil, fmt.Errorf("convert: buildSink does not build Parquet; the record loop does")
	case "avro":
		return avrow.NewWriter(out, root, dec, canonOptionsFor(cfg, mixed),
			cfg.Compression, cfg.BatchSize, cfg.StrictIntegralPrecision, cfg.DisplayPicAlwaysString)
	case "csv":
		return newCSVSink(out, root, dec, canonOptionsFor(cfg, mixed), cfg.CSVFlattenNested)
	case "jsonl", "ndjson":
		return newJSONLSink(out, root, dec, canonOptionsFor(cfg, mixed)), nil
	case "json":
		return newJSONSink(out, root, dec, canonOptionsFor(cfg, mixed)), nil
	default:
		return nil, fmt.Errorf("convert: unknown output_format %q (want parquet, avro, csv, json, or jsonl)", cfg.OutputFormat)
	}
}

// canonOptionsFor maps the tool config onto the library's decode options.
//
// Every option the library honours per record must be copied here. These are
// the decode options for the row-oriented sinks (avro, csv, json, jsonl), which
// hand each record to canon.DecodeOneRecord; the parquet writer takes the same
// settings through behaviourFor. An option left out is not left at its default
// — it is silently discarded, which is how segment_field and
// redefine_segment_id_map came to be accepted on the command line and then
// ignored, leaving every redefine view decoded over every record.
//
// Framing options (record_format, record_length, the RDW/BDW knobs) are
// deliberately absent: they belong to the record reader in runWithRoot, which
// has already split the stream by the time a record reaches a sink.
func canonOptionsFor(cfg config.Config, mixed *encoding.MixedDecoder) canon.Options {
	o := canon.Default()
	o.CodePage = codePageFor(cfg)
	o.TrimRight = cfg.StringTrimming != config.TrimNone && cfg.StringTrimming != config.TrimKeepAll
	o.NullDetection = cfg.ImprovedNullDetection
	o.StrictDecimal = cfg.StrictIntegralPrecision
	o.FloatIBM = cfg.FloatingPointIBM
	o.DisplayAlwaysString = cfg.DisplayPicAlwaysString
	o.ODOUseMaxSize = !cfg.VariableSizeOccurs
	o.StrictOverpunch = cfg.StrictSignOverpunch
	o.FieldCodePages = cfg.FieldCodePages
	o.OnFieldErrorNull = cfg.OnFieldError == "null"
	o.OnShort = cfg.OnShort
	o.CopybookFormat = cfg.CopybookFormat
	o.RecordName = cfg.RecordName
	o.IgnoreSpannedFlag = cfg.IgnoreSpannedFlag

	// Multisegment and redefine-view selection.
	o.SegmentField = cfg.SegmentField
	o.RedefineSegmentIdMap = cfg.RedefineSegmentIdMap
	o.SegmentIdLevel0 = cfg.SegmentIdLevel0
	o.SegmentIdLevel1 = cfg.SegmentIdLevel1
	o.SegmentIdPrefix = cfg.SegmentIdPrefix
	o.NestChildren = cfg.NestChildren

	// Generated and retained columns.
	o.GenerateRecordId = cfg.GenerateRecordId
	o.GenerateRecordBytes = cfg.GenerateRecordBytes
	o.SchemaKeepOriginal = cfg.SchemaKeepOriginal
	o.DropGroupFillers = cfg.DropGroupFillers
	o.DropValueFillers = cfg.DropValueFillers
	o.NonTerminals = cfg.NonTerminals
	o.Debug = cfg.Debug != ""
	o.CorruptFields = cfg.CorruptFields

	o.DBCS = mixed
	return o
}

func sanitizeName(s string) string { return strings.ToLower(strings.ReplaceAll(s, "-", "_")) }

// columnNames returns the top-level output columns in copybook order.
func columnNames(root *copybook.Node) []string {
	cols := make([]string, 0, len(root.Children))
	for _, c := range root.Children {
		if c.Drop {
			continue
		}
		cols = append(cols, sanitizeName(c.Name))
	}
	return cols
}

// rowSink decodes each record with the library and hands the value map to a
// format-specific renderer.
type rowSink struct {
	root    *copybook.Node
	dec     *encoding.Decoder
	opt     canon.Options
	render  func(map[string]any) error
	closeFn func() error
}

func (s *rowSink) WriteRecord(rec []byte) error {
	row, err := canon.DecodeOneRecord(s.root, rec, s.dec, s.opt)
	if err != nil {
		return err
	}
	return s.render(row)
}

func (s *rowSink) Close() error {
	if s.closeFn != nil {
		return s.closeFn()
	}
	return nil
}

// newCSVSink writes flat rows. CSV has no way to express a group item or an
// OCCURS array, so by default a copybook containing either is rejected up front
// — before a single row is written — rather than silently stuffing JSON into a
// cell where a downstream loader would read it as an opaque string. Set
// csv_flatten_nested to accept that lossy behaviour deliberately.
func newCSVSink(out io.Writer, root *copybook.Node, dec *encoding.Decoder, opt canon.Options, flatten bool) (*rowSink, error) {
	if !flatten {
		if err := checkCSVFlat(root); err != nil {
			return nil, err
		}
	}
	cw := csv.NewWriter(out)
	cols := columnNames(root)
	if err := cw.Write(cols); err != nil {
		return nil, err
	}
	render := func(row map[string]any) error {
		rec := make([]string, len(cols))
		for i, c := range cols {
			rec[i] = cellString(row[c])
		}
		return cw.Write(rec)
	}
	return &rowSink{root: root, dec: dec, opt: opt, render: render,
		closeFn: func() error { cw.Flush(); return cw.Error() }}, nil
}

// checkCSVFlat reports every field CSV cannot represent, naming all of them so
// one run tells the operator the whole story instead of one field per attempt.
func checkCSVFlat(root *copybook.Node) error {
	var groups, arrays []string
	var walk func(n *copybook.Node, path string)
	walk = func(n *copybook.Node, path string) {
		for _, c := range n.Children {
			if c.Drop {
				continue
			}
			name := sanitizeName(c.Name)
			if path != "" {
				name = path + "." + name
			}
			if c.Occurs > 1 || c.DependingOn != "" {
				arrays = append(arrays, name)
			}
			if c.IsGroup() {
				groups = append(groups, name)
				walk(c, name)
			}
		}
	}
	walk(root, "")
	if len(groups) == 0 && len(arrays) == 0 {
		return nil
	}

	var b strings.Builder
	b.WriteString("convert: output_format=csv cannot represent this copybook, because CSV rows are flat.\n")
	if len(arrays) > 0 {
		fmt.Fprintf(&b, "\n  OCCURS arrays (%d): %s\n", len(arrays), strings.Join(arrays, ", "))
	}
	if len(groups) > 0 {
		fmt.Fprintf(&b, "\n  group items (%d): %s\n", len(groups), strings.Join(groups, ", "))
	}
	b.WriteString(
		"\n  Use output_format=parquet or avro, which model groups and arrays natively,\n" +
			"  or output_format=jsonl for a flat file that keeps the structure.\n" +
			"\n  If a lossy CSV really is what you want, set csv_flatten_nested=true: each\n" +
			"  nested field is then JSON-encoded into a single cell.\n")
	return fmt.Errorf("%s", b.String())
}

func newJSONLSink(out io.Writer, root *copybook.Node, dec *encoding.Decoder, opt canon.Options) *rowSink {
	enc := json.NewEncoder(out)
	return &rowSink{root: root, dec: dec, opt: opt,
		render: func(row map[string]any) error { return enc.Encode(row) }} // Encode appends a newline
}

func newJSONSink(out io.Writer, root *copybook.Node, dec *encoding.Decoder, opt canon.Options) *rowSink {
	first := true
	_, _ = io.WriteString(out, "[\n")
	render := func(row map[string]any) error {
		if !first {
			if _, err := io.WriteString(out, ",\n"); err != nil {
				return err
			}
		}
		first = false
		b, err := json.Marshal(row)
		if err != nil {
			return err
		}
		_, err = out.Write(b)
		return err
	}
	return &rowSink{root: root, dec: dec, opt: opt, render: render,
		closeFn: func() error { _, err := io.WriteString(out, "\n]\n"); return err }}
}

// cellString renders a decoded value for a flat CSV cell. Nested structures
// (groups, OCCURS arrays) are JSON-encoded into the cell.
func cellString(v any) string {
	switch t := v.(type) {
	case nil:
		return ""
	case string:
		return t
	case int64:
		return strconv.FormatInt(t, 10)
	case float64:
		return strconv.FormatFloat(t, 'g', -1, 64)
	case bool:
		return strconv.FormatBool(t)
	default:
		b, err := json.Marshal(t)
		if err != nil {
			return fmt.Sprintf("%v", t)
		}
		return string(b)
	}
}
