package convert

import (
	"bufio"
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"io"
	"math/big"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/xogtatech/avroguard"

	"github.com/xogtatech/gomainframe/canon"
	"github.com/xogtatech/gomainframe/copybook"
	"github.com/xogtatech/gomainframe/db2"
	"github.com/xogtatech/gomainframe/encode"
	"github.com/xogtatech/mainframeconv/config"
)

// The reverse direction: rows in CSV, JSON, JSONL, Parquet or Avro, plus the
// copybook, written out as a mainframe data file. Columns are matched to
// copybook fields by the names the forward direction writes them under
// (lower case, '-' as '_'), so a file this tool produced converts back.

// WriteOptions are the encode policies of the reverse direction. Their zero
// values are the strict choices, as in canon.EncodeOptions.
type WriteOptions struct {
	InputFormat    string // csv | json | jsonl | parquet | avro ("" = from the file name)
	TextOverflow   string // error | truncate
	Unmappable     string // error | substitute
	Rounding       string // error | half-up | half-even | truncate
	OnMissing      string // error | default | spaces | low-values
	Filler         string // spaces | low-values
	TruncBin       bool
	PositiveSign   string // C | F: zoned and packed sign for positive signed values
	UnsignedSign   string // F | C: zoned and packed sign for unsigned fields
	RejectUnknown  bool
	BlockSize      int
	RedefineChoice map[string]string
	// AvroLimits bounds what an Avro input may make the reader do: block
	// size, records per block and per file, total bytes, array and map
	// elements, string and bytes length. A zero field takes avroguard's
	// default; the file-wide record and byte totals are unlimited unless set.
	AvroLimits AvroLimits
}

// AvroLimits are the feed limits on an Avro input; see avroguard.Limits.
type AvroLimits = avroguard.Limits

// ErrAvroLimit marks an Avro input refused for exceeding an AvroLimits bound
// (as opposed to one that is malformed).
var ErrAvroLimit = avroguard.ErrLimit

// Report summarises a reverse run: how many records were written and the sum
// of every numeric field, read back from the bytes written.
// Warnings carries the run's transport warnings (config.Config.Warnings), so
// a weakened setting such as a plain-http s3_endpoint is on the record and not
// only on a terminal.
type Report struct {
	Records  int64             `json:"records"`
	Sums     map[string]string `json:"sums"`
	Warnings []string          `json:"warnings,omitempty"`
	order    []string
}

// encodeOptionsFor maps the tool config and write policies onto the library's
// encode options. Framing is included here, unlike canonOptionsFor: the
// encoder frames its own output.
func encodeOptionsFor(cfg config.Config, w WriteOptions) (canon.EncodeOptions, error) {
	if cfg.FileStartOffset > 0 || cfg.FileEndOffset > 0 {
		return canon.EncodeOptions{}, fmt.Errorf("convert: file_start_offset/file_end_offset describe bytes around the records that a written file does not have; leave them unset when writing")
	}
	o := canon.EncodeOptions{Options: canonOptionsFor(cfg, nil)}
	switch cfg.RecordFormat {
	case config.FormatFixed:
		o.RecordFormat = "fixed"
	case config.FormatRDW:
		o.RecordFormat = "rdw"
	case config.FormatBDW:
		o.RecordFormat = "bdw"
	case config.FormatASCIIText:
		o.RecordFormat = "d"
	}
	o.RecordLength = cfg.RecordLength
	o.RDWBigEndian = &cfg.IsRDWBigEndian
	o.BDWBigEndian = &cfg.IsBDWBigEndian
	o.RDWPartOfRecordLength = &cfg.IsRDWPartOfRecordLength
	o.RDWAdjustment = cfg.RDWAdjustment
	o.BDWAdjustment = cfg.BDWAdjustment
	o.RecordStartOffset = cfg.RecordStartOffset
	o.RecordEndOffset = cfg.RecordEndOffset
	o.MinRecordLength = cfg.MinimumRecordLength
	o.MaxRecordLength = cfg.MaximumRecordLength
	o.RecordLengthField = cfg.RecordLengthField
	o.RecordLengthMap = cfg.RecordLengthMap
	// Read-back for the report decodes with the text untrimmed, so the sums
	// see exactly what was written.
	o.TrimRight = false

	o.TextOverflow = w.TextOverflow
	o.Unmappable = w.Unmappable
	o.OnMissing = w.OnMissing
	o.Filler = w.Filler
	o.TruncBin = w.TruncBin
	o.RejectUnknown = w.RejectUnknown
	o.BlockSize = w.BlockSize
	o.RedefineChoice = w.RedefineChoice
	r, err := encode.ParseRounding(w.Rounding)
	if err != nil {
		return o, err
	}
	o.Rounding = r
	pos, err := signNibble(w.PositiveSign, 0xC, "positive")
	if err != nil {
		return o, err
	}
	uns, err := signNibble(w.UnsignedSign, 0xF, "unsigned")
	if err != nil {
		return o, err
	}
	o.ZonedSigns = encode.ZonedSigns{Positive: pos, Unsigned: uns}
	o.PackedSigns = encode.PackedSigns{Positive: pos, Unsigned: uns}
	return o, nil
}

func signNibble(s string, def byte, what string) (byte, error) {
	switch strings.ToUpper(strings.TrimSpace(s)) {
	case "":
		return def, nil
	case "C":
		return 0xC, nil
	case "F":
		return 0xF, nil
	}
	return 0, fmt.Errorf("convert: %s sign %q (want C or F)", what, s)
}

// InputFormatFromPath infers the input format from a file name.
func InputFormatFromPath(path string) (string, bool) {
	switch strings.ToLower(filepath.Ext(strings.TrimSuffix(path, ".gz"))) {
	case ".csv":
		return "csv", true
	case ".json":
		return "json", true
	case ".jsonl", ".ndjson":
		return "jsonl", true
	case ".parquet", ".pq":
		return "parquet", true
	case ".avro":
		return "avro", true
	}
	return "", false
}

// RunToEBCDIC reads rows from in and writes them as a mainframe data file to
// out, returning the run report. schema is a copybook, or a DB2 LOAD card
// when isLoadcard is set.
func RunToEBCDIC(schema string, isLoadcard bool, in io.Reader, out io.Writer, cfg config.Config, w WriteOptions) (*Report, error) {
	if err := cfg.RequireImplemented(); err != nil {
		return nil, err
	}
	eo, err := encodeOptionsFor(cfg, w)
	if err != nil {
		return nil, err
	}
	var codec *canon.Codec
	if isLoadcard {
		root, err := db2.Parse(schema)
		if err != nil {
			return nil, err
		}
		codec, err = canon.NewCodecFromRoot(root, eo)
		if err != nil {
			return nil, err
		}
	} else {
		codec, err = canon.NewCodec(schema, eo)
		if err != nil {
			return nil, err
		}
	}
	enc, err := canon.NewEncoderFor(codec, out)
	if err != nil {
		return nil, err
	}
	rep := newReport(codec.Root())
	sink := func(row map[string]any) error {
		back, err := enc.WriteChecked(row)
		if err != nil {
			return err
		}
		rep.add(codec.Root(), back)
		return nil
	}
	format := strings.ToLower(strings.TrimSpace(w.InputFormat))
	switch format {
	case "csv":
		err = readCSV(in, sink)
	case "json":
		err = readJSONArray(in, sink)
	case "jsonl", "ndjson":
		err = readJSONL(in, sink)
	case "parquet":
		err = readParquet(in, sink)
	case "avro":
		err = readAvro(in, sink, w.AvroLimits)
	case "":
		err = fmt.Errorf("convert: name the input format (csv, json, jsonl, parquet or avro); it cannot be told from the input name")
	default:
		err = fmt.Errorf("convert: unknown input format %q (want csv, json, jsonl, parquet or avro)", w.InputFormat)
	}
	if err == nil {
		err = enc.Close()
	}
	rep.flush()
	rep.Records = enc.Records()
	rep.Warnings = cfg.Warnings()
	return rep.Report, err
}

// ---- input readers ----------------------------------------------------------

func readCSV(in io.Reader, sink func(map[string]any) error) error {
	r := csv.NewReader(in)
	r.ReuseRecord = false
	header, err := r.Read()
	if err == io.EOF {
		return nil
	}
	if err != nil {
		return fmt.Errorf("convert: csv header: %w", err)
	}
	if len(header) > 0 {
		header[0] = strings.TrimPrefix(header[0], "\uFEFF")
	}
	for line := 2; ; line++ {
		rec, err := r.Read()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return fmt.Errorf("convert: csv: %w", err)
		}
		row := make(map[string]any, len(header))
		for i, h := range header {
			if i < len(rec) {
				row[h] = rec[i]
			}
		}
		if err := sink(row); err != nil {
			return err
		}
	}
}

func readJSONArray(in io.Reader, sink func(map[string]any) error) error {
	d := json.NewDecoder(bufio.NewReader(in))
	d.UseNumber()
	tok, err := d.Token()
	if err == io.EOF {
		return nil
	}
	if err != nil {
		return fmt.Errorf("convert: json: %w", err)
	}
	if delim, ok := tok.(json.Delim); !ok || delim != '[' {
		return fmt.Errorf("convert: json input must be an array of objects (use jsonl for one object per line)")
	}
	for d.More() {
		var row map[string]any
		if err := d.Decode(&row); err != nil {
			return fmt.Errorf("convert: json: %w", err)
		}
		if err := sink(row); err != nil {
			return err
		}
	}
	_, err = d.Token()
	return err
}

func readJSONL(in io.Reader, sink func(map[string]any) error) error {
	d := json.NewDecoder(bufio.NewReader(in))
	d.UseNumber()
	for {
		var row map[string]any
		err := d.Decode(&row)
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return fmt.Errorf("convert: jsonl: %w", err)
		}
		if err := sink(row); err != nil {
			return err
		}
	}
}

func readParquet(in io.Reader, sink func(map[string]any) error) error {
	var ra interface {
		io.ReaderAt
		io.Seeker
	}
	if f, ok := in.(*os.File); ok {
		ra = f
	} else {
		b, err := io.ReadAll(in) // Parquet keeps its footer at the end
		if err != nil {
			return err
		}
		ra = bytes.NewReader(b)
	}
	pf, err := file.NewParquetReader(ra)
	if err != nil {
		return fmt.Errorf("convert: parquet: %w", err)
	}
	defer pf.Close()
	fr, err := pqarrow.NewFileReader(pf, pqarrow.ArrowReadProperties{BatchSize: 8192}, memory.DefaultAllocator)
	if err != nil {
		return fmt.Errorf("convert: parquet: %w", err)
	}
	rr, err := fr.GetRecordReader(context.Background(), nil, nil)
	if err != nil {
		return fmt.Errorf("convert: parquet: %w", err)
	}
	defer rr.Release()
	for rr.Next() {
		rec := rr.Record()
		sc := rec.Schema()
		for i := 0; i < int(rec.NumRows()); i++ {
			row := make(map[string]any, int(rec.NumCols()))
			for c := 0; c < int(rec.NumCols()); c++ {
				row[sc.Field(c).Name] = arrowValue(rec.Column(c), i)
			}
			if err := sink(row); err != nil {
				return err
			}
		}
	}
	if err := rr.Err(); err != nil && err != io.EOF {
		return fmt.Errorf("convert: parquet: %w", err)
	}
	return nil
}

// arrowValue converts one cell to the plain Go value the encoder takes.
// Decimals become exact decimal strings.
func arrowValue(col arrow.Array, i int) any {
	if col.IsNull(i) {
		return nil
	}
	switch a := col.(type) {
	case *array.String:
		return a.Value(i)
	case *array.LargeString:
		return a.Value(i)
	case *array.Binary:
		return string(a.Value(i))
	case *array.Int8:
		return int64(a.Value(i))
	case *array.Int16:
		return int64(a.Value(i))
	case *array.Int32:
		return int64(a.Value(i))
	case *array.Int64:
		return a.Value(i)
	case *array.Uint8:
		return uint64(a.Value(i))
	case *array.Uint16:
		return uint64(a.Value(i))
	case *array.Uint32:
		return uint64(a.Value(i))
	case *array.Uint64:
		return a.Value(i)
	case *array.Float32:
		return a.Value(i)
	case *array.Float64:
		return a.Value(i)
	case *array.Boolean:
		return a.Value(i)
	case *array.Decimal128:
		scale := a.DataType().(*arrow.Decimal128Type).Scale
		return decimalString(a.Value(i).BigInt(), int(scale))
	case *array.Struct:
		st := a.DataType().(*arrow.StructType)
		m := make(map[string]any, st.NumFields())
		for f := 0; f < st.NumFields(); f++ {
			m[st.Field(f).Name] = arrowValue(a.Field(f), i)
		}
		return m
	case *array.List:
		start, end := a.ValueOffsets(i)
		vals := a.ListValues()
		out := make([]any, 0, end-start)
		for k := start; k < end; k++ {
			out = append(out, arrowValue(vals, int(k)))
		}
		return out
	}
	return col.ValueStr(i)
}

func decimalString(v *big.Int, scale int) string {
	neg := v.Sign() < 0
	s := new(big.Int).Abs(v).String()
	if scale > 0 {
		if len(s) <= scale {
			s = strings.Repeat("0", scale-len(s)+1) + s
		}
		s = s[:len(s)-scale] + "." + s[len(s)-scale:]
	}
	if neg {
		s = "-" + s
	}
	return s
}

// readAvro reads an Avro object container file through avroguard, which
// parses the framing itself and checks every declared size and count against
// lim before anything is allocated or handed to a decoder: a file is input,
// and a 100-byte file claiming a gigabyte block or array is refused on the
// claim.
func readAvro(in io.Reader, sink func(map[string]any) error, lim AvroLimits) error {
	dec, err := avroguard.NewDecoder(in, lim)
	if err != nil {
		return fmt.Errorf("convert: avro: %w", err)
	}
	defer dec.Close()
	var schema any
	if err := json.Unmarshal(dec.Metadata()["avro.schema"], &schema); err != nil {
		return fmt.Errorf("convert: avro schema: %w", err)
	}
	for dec.HasNext() {
		var v any
		if err := dec.Decode(&v); err != nil {
			return fmt.Errorf("convert: avro: %w", err)
		}
		row, ok := unwrapAvro(v, schema).(map[string]any)
		if !ok {
			return fmt.Errorf("convert: avro: top-level value is %T, not a record", v)
		}
		if err := sink(row); err != nil {
			return err
		}
	}
	if err := dec.Error(); err != nil {
		return fmt.Errorf("convert: avro: %w", err)
	}
	return nil
}

// unwrapAvro removes the union wrappers goavro puts on a union's value —
// {"long": 5} becomes 5, {"bytes.decimal": r} becomes r — guided by the
// file's own schema, so a record whose single field happens to share a type
// name is not mistaken for a wrapper.
func unwrapAvro(v any, typ any) any {
	switch t := typ.(type) {
	case []any: // a union
		u, ok := v.(map[string]any)
		if v == nil || !ok || len(u) != 1 {
			return v
		}
		for branch, inner := range u {
			return unwrapAvro(inner, avroBranch(t, branch))
		}
	case map[string]any:
		switch t["type"] {
		case "record":
			m, ok := v.(map[string]any)
			if !ok {
				return v
			}
			fields, _ := t["fields"].([]any)
			out := make(map[string]any, len(m))
			for k, x := range m {
				out[k] = x
			}
			for _, f := range fields {
				fm, _ := f.(map[string]any)
				name, _ := fm["name"].(string)
				if x, ok := m[name]; ok {
					out[name] = unwrapAvro(x, fm["type"])
				}
			}
			return out
		case "array":
			l, ok := v.([]any)
			if !ok {
				return v
			}
			out := make([]any, len(l))
			for i, x := range l {
				out[i] = unwrapAvro(x, t["items"])
			}
			return out
		}
	}
	return v
}

// avroBranch finds the member of a union a goavro branch name refers to.
func avroBranch(union []any, branch string) any {
	for _, m := range union {
		switch t := m.(type) {
		case string:
			if t == branch {
				return t
			}
		case map[string]any:
			name, _ := t["name"].(string)
			typ, _ := t["type"].(string)
			lt, _ := t["logicalType"].(string)
			if name != "" && (name == branch || strings.HasSuffix(branch, "."+name)) {
				return t
			}
			if typ != "" && (typ == branch || typ+"."+lt == branch) {
				return t
			}
		}
	}
	return nil
}

// ---- report -----------------------------------------------------------------

type sumAcc struct {
	v     *big.Int
	scale int
	float bool
	f     float64
}

type reportAcc struct {
	*Report
	sums map[string]*sumAcc
}

func newReport(root *copybook.Node) *reportAcc {
	r := &reportAcc{Report: &Report{Sums: map[string]string{}}, sums: map[string]*sumAcc{}}
	var walk func(n *copybook.Node, path string)
	walk = func(n *copybook.Node, path string) {
		for _, c := range n.Children {
			if c.Drop {
				continue
			}
			p := sanitizeName(c.Name)
			if path != "" {
				p = path + "." + p
			}
			if c.IsGroup() {
				walk(c, p)
				continue
			}
			if c.Pic == nil || c.Pic.Category == copybook.CatNumeric {
				r.sums[p] = &sumAcc{v: new(big.Int), scale: scaleOf(c), float: c.Pic == nil && c.Usage != copybook.DecFloat}
				r.order = append(r.order, p)
			}
		}
	}
	walk(root, "")
	return r
}

func scaleOf(n *copybook.Node) int {
	if n.Pic == nil {
		return 0
	}
	return n.Pic.Scale
}

func (r *reportAcc) add(root *copybook.Node, row map[string]any) {
	var walk func(v any, path string)
	walk = func(v any, path string) {
		switch t := v.(type) {
		case map[string]any:
			for k, x := range t {
				p := k
				if path != "" {
					p = path + "." + k
				}
				walk(x, p)
			}
		case []any:
			for _, x := range t {
				walk(x, path)
			}
		case nil:
		default:
			acc, ok := r.sums[path]
			if !ok {
				return
			}
			if acc.float {
				if f, ok := t.(float64); ok {
					acc.f += f
				}
				return
			}
			d, scale, err := encode.ParseDecimal(fmt.Sprint(t))
			if err != nil {
				return // DECFLOAT NaN / Infinity: not summable
			}
			if scale > acc.scale {
				acc.v.Mul(acc.v, pow10(scale-acc.scale))
				acc.scale = scale
			} else if scale < acc.scale {
				d.Mul(d, pow10(acc.scale-scale))
			}
			acc.v.Add(acc.v, d)
		}
	}
	walk(row, "")
}

func pow10(n int) *big.Int { return new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(n)), nil) }

func (r *reportAcc) flush() {
	for p, acc := range r.sums {
		if acc.float {
			r.Sums[p] = strconv.FormatFloat(acc.f, 'g', -1, 64)
		} else {
			r.Sums[p] = decimalString(acc.v, acc.scale)
		}
	}
}

// Fields returns the summed field names in copybook order.
func (r *Report) Fields() []string {
	if r.order != nil {
		return r.order
	}
	keys := make([]string, 0, len(r.Sums))
	for k := range r.Sums {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// WriteText prints the report as plain lines.
func (r *Report) WriteText(w io.Writer) {
	fmt.Fprintf(w, "records written: %d\n", r.Records)
	for _, warn := range r.Warnings {
		fmt.Fprintf(w, "warning: %s\n", warn)
	}
	fields := r.Fields()
	if len(fields) == 0 {
		return
	}
	fmt.Fprintln(w, "numeric field sums (read back from the bytes written):")
	width := 0
	for _, f := range fields {
		if len(f) > width {
			width = len(f)
		}
	}
	for _, f := range fields {
		fmt.Fprintf(w, "  %-*s  %s\n", width, f, r.Sums[f])
	}
}
