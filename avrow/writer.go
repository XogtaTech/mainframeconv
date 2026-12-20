package avrow

import (
	"fmt"
	"io"
	"math"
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
	ocf    *ocfWriter
	codec  *goavro.Codec // fallback path only: native map -> binary
	batch  []any
	limit  int

	// Direct path: raw record bytes straight to Avro bytes. Non-nil when the
	// layout and options are ones it covers; otherwise the canon path runs and
	// produces identical output more slowly.
	direct  []fieldEnc
	payload []byte // one reusable buffer holding the pending block
	count   int
	scratch *big.Int

	// One reusable buffer tree per batch slot. goavro's native form needs a
	// map per record and a one-entry wrapper map per non-null union value, so
	// a 370-field copybook allocated ~370 maps for every record — the churn
	// that made Avro scale worse than linearly. The maps are built once per
	// slot and refilled in place; a slot is only reused after Append has
	// encoded and released it.
	bufs []*recBuf
}

// recBuf holds the reusable native map for one record (or nested group) and
// the per-field buffers beneath it.
type recBuf struct {
	m    map[string]any
	kids []fieldBuf
}

// fieldBuf is the reusable union wrapper for one field, plus whatever that
// field's kind needs underneath.
type fieldBuf struct {
	wrap  map[string]any // exactly one key, fixed for the field's branch
	rec   *recBuf        // kindRecord
	items []any          // kindArray: the element slice, reused
	elems []fieldBuf     // kindArray: per-element buffers, grown as needed
}

func newRecBuf(fields []encField) *recBuf {
	return &recBuf{m: make(map[string]any, len(fields)), kids: make([]fieldBuf, len(fields))}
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
	ocf, err := newOCFWriter(out, schema.JSON, name)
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
	w := &Writer{
		root: root, dec: dec, opt: opt, schema: schema, ocf: ocf, codec: codec,
		limit: batchSize, scratch: new(big.Int),
		payload: make([]byte, 0, 1<<20),
	}
	if directSupported(opt) {
		if fes, ok := buildFieldEncs(schema.fields, root.Children); ok {
			w.direct = fes
		}
	}
	if w.direct == nil {
		// Fallback: build goavro's native form, then encode it into the same
		// container. Slower, byte-identical.
		w.batch = make([]any, 0, batchSize)
		w.bufs = make([]*recBuf, batchSize)
		for i := range w.bufs {
			w.bufs[i] = newRecBuf(schema.fields)
		}
	}
	return w, nil
}

// Schema returns the derived Avro schema as JSON, for callers that want to
// publish it to a schema registry or write it alongside the data.
func (w *Writer) Schema() string { return w.schema.JSON }

// WriteRecord decodes one raw record and appends it to the current block.
func (w *Writer) WriteRecord(rec []byte) error {
	if w.direct != nil {
		buf, err := encodeRecordDirect(w.payload, w.direct, rec, 0, w.dec, w.opt, w.scratch)
		if err != nil {
			return err
		}
		w.payload = buf
		w.count++
		if w.count >= w.limit {
			return w.flush()
		}
		return nil
	}

	row, err := canon.DecodeOneRecord(w.root, rec, w.dec, w.opt)
	if err != nil {
		return err
	}
	native, err := encodeRecordInto(w.schema.fields, w.bufs[len(w.batch)], row)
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
	if w.direct != nil {
		if w.count == 0 {
			return nil
		}
		if err := w.ocf.writeBlock(w.count, w.payload); err != nil {
			return err
		}
		w.payload, w.count = w.payload[:0], 0
		return nil
	}

	if len(w.batch) == 0 {
		return nil
	}
	// Encode the natives into the same container the direct path writes.
	buf := w.payload[:0]
	for _, native := range w.batch {
		b, err := w.codec.BinaryFromNative(buf, native)
		if err != nil {
			return fmt.Errorf("avrow: encoding a record: %w", err)
		}
		buf = b
	}
	w.payload = buf
	if err := w.ocf.writeBlock(len(w.batch), w.payload); err != nil {
		return err
	}
	w.payload, w.batch = w.payload[:0], w.batch[:0]
	return nil
}

// Close flushes the final block. The OCF itself needs no trailer.
func (w *Writer) Close() error {
	if err := w.flush(); err != nil {
		_ = w.ocf.Close()
		return err
	}
	return w.ocf.Close()
}

// encodeRecordInto fills a reusable native map from a decoded row. It writes
// through the buffer tree rather than allocating, so a record costs no map
// allocations after the first pass over each slot.
func encodeRecordInto(fields []encField, rb *recBuf, row map[string]any) (map[string]any, error) {
	for i := range fields {
		f := &fields[i]
		// Read under canon's key, write under the schema's: the two differ when
		// a sibling name collided and the schema name carries a suffix.
		v, err := encodeValueInto(f, &rb.kids[i], row[f.src])
		if err != nil {
			return nil, fmt.Errorf("field %q: %w", f.name, err)
		}
		rb.m[f.name] = v
	}
	return rb.m, nil
}

// encodeValueInto returns the field's native value: nil for the null branch of
// the union, otherwise the field's own wrapper map with its single branch key
// set. The wrapper is created once and reused for every later record.
func encodeValueInto(f *encField, fb *fieldBuf, v any) (any, error) {
	if v == nil {
		return nil, nil // the null branch of the union
	}
	branch := f.branch
	switch f.kind {
	case kindArray:
		branch = "array"
	case kindString:
		branch = "string"
	case kindInt:
		branch = "int"
	case kindLong:
		branch = "long"
	case kindFloat:
		branch = "float"
	case kindDouble:
		branch = "double"
	case kindDecimal:
		branch = "bytes.decimal"
	}
	if fb.wrap == nil {
		fb.wrap = make(map[string]any, 1)
	}

	switch f.kind {
	case kindArray:
		items, ok := v.([]any)
		if !ok {
			return nil, fmt.Errorf("expected a list, got %T", v)
		}
		if cap(fb.elems) < len(items) {
			fb.elems = make([]fieldBuf, len(items))
		}
		fb.elems = fb.elems[:len(items)]
		fb.items = fb.items[:0]
		for i, it := range items {
			ev, err := encodeValueInto(f.elem, &fb.elems[i], it)
			if err != nil {
				return nil, fmt.Errorf("element %d: %w", i, err)
			}
			fb.items = append(fb.items, ev)
		}
		fb.wrap[branch] = fb.items
		return fb.wrap, nil

	case kindRecord:
		m, ok := v.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("expected a group, got %T", v)
		}
		if fb.rec == nil {
			fb.rec = newRecBuf(f.children)
		}
		rec, err := encodeRecordInto(f.children, fb.rec, m)
		if err != nil {
			return nil, err
		}
		fb.wrap[branch] = rec
		return fb.wrap, nil

	case kindString:
		fb.wrap[branch] = fmt.Sprint(v)
		return fb.wrap, nil

	case kindInt:
		n, err := asInt64(v)
		if err != nil {
			return nil, err
		}
		if n < math.MinInt32 || n > math.MaxInt32 {
			return nil, fmt.Errorf("avrow: %d does not fit an Avro int", n)
		}
		fb.wrap[branch] = int32(n) // #nosec G115 -- range checked above
		return fb.wrap, nil

	case kindLong:
		n, err := asInt64(v)
		if err != nil {
			return nil, err
		}
		fb.wrap[branch] = n
		return fb.wrap, nil

	case kindFloat:
		x, err := asFloat64(v)
		if err != nil {
			return nil, err
		}
		fb.wrap[branch] = float32(x)
		return fb.wrap, nil

	case kindDouble:
		x, err := asFloat64(v)
		if err != nil {
			return nil, err
		}
		fb.wrap[branch] = x
		return fb.wrap, nil

	case kindDecimal:
		r, err := asRat(v)
		if err != nil {
			return nil, err
		}
		fb.wrap[branch] = r
		return fb.wrap, nil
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
