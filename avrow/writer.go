package avrow

import (
	"fmt"
	"io"
	"math/big"
	"strings"

	"github.com/linkedin/goavro/v2"

	"github.com/xogtatech/gomainframe/canon"
	"github.com/xogtatech/gomainframe/copybook"
	"github.com/xogtatech/gomainframe/encoding"
)

// Writer streams decoded records into an Avro Object Container File.
type Writer struct {
	root   *copybook.Node
	dec    *encoding.Decoder
	opt    canon.Options
	schema *Schema
	ocf    *goavro.OCFWriter
	batch  []any
	limit  int
}

// Codec names accepted for the OCF compression block.
var codecNames = map[string]string{
	"":          "null",
	"none":      "null",
	"null":      "null",
	"snappy":    "snappy",
	"deflate":   "deflate",
	"gzip":      "deflate", // Avro's deflate block is the closest equivalent
	"zstd":      "zstandard",
	"zstandard": "zstandard",
}

// NewWriter builds an Avro writer for the given record layout. compression is a
// mainframeconv codec name; it is mapped onto the codecs an OCF block supports.
func NewWriter(out io.Writer, root *copybook.Node, dec *encoding.Decoder, opt canon.Options,
	compression string, batchSize int, strictDecimal, displayString bool) (*Writer, error) {

	schema, err := BuildSchema(root, root.Name, strictDecimal, displayString)
	if err != nil {
		return nil, err
	}
	codec, err := goavro.NewCodec(schema.JSON)
	if err != nil {
		return nil, fmt.Errorf("avrow: building codec from the derived schema: %w", err)
	}
	name, ok := codecNames[strings.ToLower(strings.TrimSpace(compression))]
	if !ok {
		return nil, fmt.Errorf("avrow: compression %q is not supported for Avro (want none, snappy, deflate or zstd)", compression)
	}
	ocf, err := goavro.NewOCFWriter(goavro.OCFConfig{W: out, Codec: codec, CompressionName: name})
	if err != nil {
		return nil, fmt.Errorf("avrow: opening the container file: %w", err)
	}
	// An OCF block is not an Arrow batch, and sizing it like one is expensive.
	// Arrow fills columnar builders, where 8192 rows is a cheap default; Avro
	// holds every pending row as a map[string]any with one entry per field, so
	// a block of 8192 rows of a wide copybook is tens of thousands of live map
	// entries per shard, and the allocation churn turns into GC pressure.
	//
	// Measured on a 370-field copybook, 100 MiB across 8 shards: 8192 rows took
	// 20.9s and peaked at 14.4 GB, 1024 took 5.9s at 4.3 GB, 128 took 5.9s at
	// 0.6 GB. Below about 1024 the time curve is flat and only memory falls, so the
	// block is capped well below it rather than following -batch (an Arrow
	// setting) upwards. A caller asking for something smaller is still honoured.
	const maxBlockRows = 256
	if batchSize <= 0 {
		batchSize = 512
	}
	if batchSize > maxBlockRows {
		batchSize = maxBlockRows
	}
	return &Writer{
		root: root, dec: dec, opt: opt, schema: schema, ocf: ocf,
		batch: make([]any, 0, batchSize), limit: batchSize,
	}, nil
}

// Schema returns the derived Avro schema as JSON, for callers that want to
// publish it to a schema registry or write it alongside the data.
func (w *Writer) Schema() string { return w.schema.JSON }

// WriteRecord decodes one raw record and appends it to the current block.
func (w *Writer) WriteRecord(rec []byte) error {
	row, err := canon.DecodeOneRecord(w.root, rec, w.dec, w.opt)
	if err != nil {
		return err
	}
	native, err := encodeRecord(w.schema.fields, row)
	if err != nil {
		return err
	}
	w.batch = append(w.batch, native)
	if len(w.batch) >= w.limit {
		return w.flush()
	}
	return nil
}

func (w *Writer) flush() error {
	if len(w.batch) == 0 {
		return nil
	}
	if err := w.ocf.Append(w.batch); err != nil {
		return fmt.Errorf("avrow: appending a block: %w", err)
	}
	w.batch = w.batch[:0]
	return nil
}

// Close flushes the final block. The OCF itself needs no trailer.
func (w *Writer) Close() error { return w.flush() }

// encodeRecord converts a decoded value map into goavro's native form, where
// every non-null union value is wrapped as {branchName: value}.
func encodeRecord(fields []encField, row map[string]any) (map[string]any, error) {
	out := make(map[string]any, len(fields))
	for _, f := range fields {
		v, err := encodeValue(&f, row[f.name])
		if err != nil {
			return nil, fmt.Errorf("field %q: %w", f.name, err)
		}
		out[f.name] = v
	}
	return out, nil
}

func encodeValue(f *encField, v any) (any, error) {
	if v == nil {
		return nil, nil // the null branch of the union
	}
	switch f.kind {
	case kindArray:
		items, ok := v.([]any)
		if !ok {
			return nil, fmt.Errorf("expected a list, got %T", v)
		}
		enc := make([]any, len(items))
		for i, it := range items {
			ev, err := encodeValue(f.elem, it)
			if err != nil {
				return nil, fmt.Errorf("element %d: %w", i, err)
			}
			enc[i] = ev
		}
		return map[string]any{"array": enc}, nil

	case kindRecord:
		m, ok := v.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("expected a group, got %T", v)
		}
		rec, err := encodeRecord(f.children, m)
		if err != nil {
			return nil, err
		}
		return map[string]any{f.branch: rec}, nil

	case kindString:
		return map[string]any{"string": fmt.Sprint(v)}, nil

	case kindInt:
		n, err := asInt64(v)
		if err != nil {
			return nil, err
		}
		return map[string]any{"int": int32(n)}, nil

	case kindLong:
		n, err := asInt64(v)
		if err != nil {
			return nil, err
		}
		return map[string]any{"long": n}, nil

	case kindFloat:
		x, err := asFloat64(v)
		if err != nil {
			return nil, err
		}
		return map[string]any{"float": float32(x)}, nil

	case kindDouble:
		x, err := asFloat64(v)
		if err != nil {
			return nil, err
		}
		return map[string]any{"double": x}, nil

	case kindDecimal:
		r, err := asRat(v)
		if err != nil {
			return nil, err
		}
		return map[string]any{"bytes.decimal": r}, nil
	}
	return nil, fmt.Errorf("unhandled Avro kind %d", f.kind)
}

func asInt64(v any) (int64, error) {
	switch t := v.(type) {
	case int64:
		return t, nil
	case int:
		return int64(t), nil
	case string:
		// A value wider than int64 reaches us as an exact decimal string; it
		// should have been typed as a decimal, so this is a schema/value
		// disagreement rather than something to silently truncate.
		return 0, fmt.Errorf("integer field carries the string %q, which does not fit an Avro long", t)
	}
	return 0, fmt.Errorf("expected an integer, got %T", v)
}

func asFloat64(v any) (float64, error) {
	switch t := v.(type) {
	case float64:
		return t, nil
	case float32:
		return float64(t), nil
	case int64:
		return float64(t), nil
	}
	return 0, fmt.Errorf("expected a float, got %T", v)
}

// asRat converts a decoded numeric into the *big.Rat goavro wants for a decimal
// logical type. The library emits scaled numerics as exact decimal strings, so
// no float ever enters the conversion.
func asRat(v any) (*big.Rat, error) {
	switch t := v.(type) {
	case string:
		r, ok := new(big.Rat).SetString(t)
		if !ok {
			return nil, fmt.Errorf("cannot read %q as a decimal", t)
		}
		return r, nil
	case int64:
		return new(big.Rat).SetInt64(t), nil
	case float64:
		return new(big.Rat).SetFloat64(t), nil
	case *big.Rat:
		return t, nil
	}
	return nil, fmt.Errorf("expected a decimal, got %T", v)
}
