package parquetw

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"

	"github.com/xogtatech/gomainframe/canon"
	"github.com/xogtatech/gomainframe/copybook"
	"github.com/xogtatech/gomainframe/encoding"
)

// decideNestJSON chooses the children representation. auto: homogeneous children
// (0-1 distinct child segment types) -> native LIST<STRUCT>; heterogeneous
// (multiple types) -> JSON string.
func decideNestJSON(bhv Behaviour) bool {
	switch strings.ToLower(bhv.NestMode) {
	case "json":
		return true
	case "struct":
		return false
	}
	types := map[string]bool{}
	for _, v := range bhv.RedefineSegmentIdMap {
		if v != bhv.SegmentIdLevel0 {
			types[v] = true
		}
	}
	return len(types) > 1
}

func buildCanonOpt(bhv Behaviour) canon.Options {
	return canon.Options{
		TrimRight:            true,
		NullDetection:        bhv.NullDetection,
		StrictDecimal:        bhv.StrictDecimal,
		FloatIBM:             bhv.FloatIBM,
		DisplayAlwaysString:  bhv.DisplayString,
		StrictOverpunch:      bhv.StrictOverpunch,
		OnFieldErrorNull:     bhv.OnFieldErrorNull,
		OnShort:              bhv.OnShort,
		SegmentField:         bhv.SegmentField,
		RedefineSegmentIdMap: bhv.RedefineSegmentIdMap,
	}
}

func newNestWriter(w io.Writer, root *copybook.Node, dec *encoding.Decoder, codec compress.Compression, batch int, bhv Behaviour, dataFields []arrow.Field) (*Writer, error) {
	if bhv.SegmentIdLevel0 == "" {
		return nil, fmt.Errorf("parquetw: nest_children requires segment_id_level0")
	}
	nestJSON := decideNestJSON(bhv)

	fields := append([]arrow.Field{}, dataFields...)
	childrenCol := len(dataFields)
	// Same scope as the data columns, so a copybook field called CHILDREN or
	// RECORD-ID keeps its name and the generated column takes the suffix.
	names := newNameSet()
	names.seed(fields)
	if nestJSON {
		fields = append(fields, arrow.Field{Name: names.take("children_json"), Type: arrow.BinaryTypes.String, Nullable: true})
	} else {
		fields = append(fields, arrow.Field{Name: names.take("children"), Type: arrow.ListOf(arrow.StructOf(dataFields...)), Nullable: true})
	}
	if bhv.GenerateRecordId {
		fields = append(fields, arrow.Field{Name: names.take("record_id"), Type: arrow.PrimitiveTypes.Int64})
	}
	if bhv.GenerateRecordBytes {
		fields = append(fields, arrow.Field{Name: names.take("record_bytes"), Type: arrow.BinaryTypes.String})
	}
	// Constant columns and field IDs as NewWriter has them: the constants
	// last, under the caller's own names, one value per written (parent) row;
	// the IDs over the finished schema, so the children list, its element
	// struct and each member of it get IDs of their own (Iceberg numbers
	// every field, nested ones included, uniquely across the schema).
	added, err := resolveAdded(bhv.AddColumns)
	if err != nil {
		return nil, err
	}
	for _, a := range added {
		fields = append(fields, a.field)
	}
	if bhv.IcebergFieldIDs {
		if fields, err = stampFieldIDs(fields); err != nil {
			return nil, err
		}
	}
	if err := checkDecimals(fields); err != nil {
		return nil, err
	}
	schema := arrow.NewSchema(fields, nil)

	cw := &countWriter{w: w}
	props := parquet.NewWriterProperties(parquet.WithCompression(codec))
	fw, err := pqarrow.NewFileWriter(schema, cw, props, pqarrow.DefaultWriterProps())
	if err != nil {
		return nil, err
	}
	if batch <= 0 {
		batch = 8192
	}
	if len(bhv.FieldCodePages) > 0 {
		bhv.fieldDec = map[string]*encoding.Decoder{}
		for field, cp := range bhv.FieldCodePages {
			fd, err := encoding.NewDecoder(cp, true)
			if err != nil {
				return nil, err
			}
			bhv.fieldDec[field] = fd
		}
	}
	segField, segFieldAt := findFieldW(root, bhv.SegmentField)
	return &Writer{
		schema:      schema,
		root:        root,
		fw:          fw,
		count:       cw,
		rb:          array.NewRecordBuilder(memory.NewGoAllocator(), schema),
		dec:         dec,
		batch:       batch,
		bhv:         bhv,
		segField:    segField,
		segFieldAt:  segFieldAt,
		targets:     redefineTargetsW(root),
		dataCols:    len(dataFields),
		nest:        true,
		nestJSON:    nestJSON,
		childrenCol: childrenCol,
		added:       added,
		canonOpt:    buildCanonOpt(bhv),
	}, nil
}

// writeNest buffers records into parent+children groups, emitting one row per
// root record.
func (w *Writer) writeNest(rec []byte) error {
	isRoot := w.segField != nil && w.readSegID(rec) == w.bhv.SegmentIdLevel0
	cp := append([]byte(nil), rec...)
	if isRoot {
		if err := w.flushPending(); err != nil {
			return err
		}
		w.pendingParent = cp
		w.pendingChildren = nil
		return nil
	}
	if w.pendingParent == nil {
		// child before any root: treat as a childless parent
		w.pendingParent = cp
		return nil
	}
	w.pendingChildren = append(w.pendingChildren, cp)
	return nil
}

// flushPending writes the buffered parent+children as one row.
func (w *Writer) flushPending() error {
	if w.pendingParent == nil {
		return nil
	}
	rec := w.pendingParent

	bi := 0
	for _, c := range w.root.Children {
		if c.Drop {
			continue
		}
		if err := appendNode(w.rb.Field(bi), c, rec, c.Offset, w.dec, w.bhv); err != nil {
			return err
		}
		bi++
	}

	if w.nestJSON {
		sb, ok := w.rb.Field(w.childrenCol).(*array.StringBuilder)
		if !ok {
			return fmt.Errorf("parquetw: children_json builder missing")
		}
		arr := make([]map[string]any, 0, len(w.pendingChildren))
		for _, ch := range w.pendingChildren {
			m, err := canon.DecodeOneRecord(w.root, ch, w.dec, w.canonOpt)
			if err != nil {
				return err
			}
			arr = append(arr, m)
		}
		b, err := json.Marshal(arr)
		if err != nil {
			return err
		}
		sb.Append(string(b))
	} else {
		lb, ok := w.rb.Field(w.childrenCol).(*array.ListBuilder)
		if !ok {
			return fmt.Errorf("parquetw: children list builder missing")
		}
		lb.Append(true)
		vb, ok := lb.ValueBuilder().(*array.StructBuilder)
		if !ok {
			return fmt.Errorf("parquetw: children struct builder missing")
		}
		for _, ch := range w.pendingChildren {
			vb.Append(true)
			cbi := 0
			for _, c := range w.root.Children {
				if c.Drop {
					continue
				}
				if err := appendNode(vb.FieldBuilder(cbi), c, ch, c.Offset, w.dec, w.bhv); err != nil {
					return err
				}
				cbi++
			}
		}
	}

	next := w.childrenCol + 1
	if w.bhv.GenerateRecordId {
		w.rb.Field(next).(*array.Int64Builder).Append(w.recordCount)
		next++
	}
	if w.bhv.GenerateRecordBytes {
		w.rb.Field(next).(*array.StringBuilder).Append(hex.EncodeToString(rec))
		next++
	}
	if _, err := appendAdded(w.rb, w.added, next); err != nil {
		return err
	}

	w.recordCount++
	w.pendingParent = nil
	w.pendingChildren = nil
	w.pending++
	if w.pending >= w.batch {
		return w.flush()
	}
	return nil
}
