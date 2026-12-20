package parquetw

import (
	"encoding/hex"
	"fmt"
	"io"
	"math"
	"math/big"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"

	"github.com/xogtatech/gomainframe/canon"
	"github.com/xogtatech/gomainframe/copybook"
	"github.com/xogtatech/gomainframe/decode"
	"github.com/xogtatech/gomainframe/encoding"
)

// Writer decodes fixed-layout records and streams them to a Parquet file in
// Arrow record batches.
// Behaviour carries Build 3 decode toggles.
type Behaviour struct {
	NullDetection        bool              // improved_null_detection
	StrictDecimal        bool              // strict_integral_precision
	FloatIBM             bool              // floating_point_format = IBM (HFP)
	DisplayString        bool              // display_pic_always_string
	ODOUseMaxSize        bool              // variable_size_occurs=false: fixed max OCCURS instead of the counter
	SegmentField         string            // segment_field discriminator
	SegmentIdLevel0      string            // hierarchical: value marking a root record
	RedefineSegmentIdMap map[string]string // upper(name) -> segment-id value
	AddColumns           []AddedColumn     // constant columns not present in the source
	GenerateRecordId     bool              // generate_record_id
	GenerateRecordBytes  bool              // generate_record_bytes (raw record as hex string)
	OnFieldErrorNull     bool              // on decode error, null the field instead of failing
	OnShort              string            // "" (error) | "null" | "pad": handling for records shorter than the layout
	SchemaKeepOriginal   bool              // wrap data fields under the 01 name (keep_original)
	SegmentIdPrefix      string            // prefix for generated Seg_Id values (makes them strings)
	Debug                bool              // per-field debug hex columns (top-level)
	NonTerminals         []string          // group names to also emit as raw-string columns
	NestChildren         bool              // nest level-1 children under level-0 roots
	NestMode             string            // auto | struct | json (children representation)
	FieldCodePages       map[string]string // field_code_page: sanitized name -> code page
	StrictOverpunch      bool              // strict_sign_overpunch: decode zoned fields as canon does with the option set

	// FlattenGroups writes each leaf of a group as a top-level column named
	// by its path (cust_addr_city) instead of the group as a struct; a group
	// that OCCURS stays a list of structs. See flatten.go.
	FlattenGroups bool

	// Rename maps a written column name to the name it is written under. It
	// is read only with FlattenGroups, where a name is a path rather than
	// one copybook item's, so it applies to the written columns; otherwise
	// the caller renames the items themselves.
	Rename map[string]string

	// IcebergFieldIDs writes Iceberg field IDs into the Parquet schema.
	//
	// Off by default because it is only correct when the destination table's
	// schema is the one this file describes — this package decodes mainframe
	// records and knows nothing about any table. The caller that does know,
	// and that commits the file, is the one that turns it on.
	IcebergFieldIDs bool

	// Dictionary chooses Parquet dictionary encoding: "" is each writer's
	// default (on for the record writer, off for the column-at-a-time
	// FlatWriter), "off" turns it off everywhere, and "text" turns it on for
	// the FlatWriter's text columns only (the record writer keeps its default).
	//
	// A dictionary is actively harmful for high-cardinality columns such as
	// tokens: the dictionary never converges, and a CPU profile of a warm
	// 100M-row run spent 12.6% of all samples in arrow's hash-table lookup
	// and another 6.4% growing it.
	Dictionary string

	// Transform rewrites each batch on its way to the file. It is how a
	// pipeline applies its own stages (validation, tokenization) to decoded
	// records without the cleartext ever reaching a file: the alternative —
	// decode to a temporary file and re-read it — puts it on disk.
	//
	// nil means write what was decoded.
	Transform func(arrow.Record) (arrow.Record, error)

	fieldDec map[string]*encoding.Decoder // built by NewWriter
	dbcs     *encoding.MixedDecoder       // set via Writer.SetDBCS for mixed host pages
}

type Writer struct {
	schema          *arrow.Schema
	root            *copybook.Node
	fw              *pqarrow.FileWriter
	rb              *array.RecordBuilder
	dec             *encoding.Decoder
	batch           int
	pending         int
	bhv             Behaviour
	dyn             bool // dynamic OCCURS DEPENDING ON layout per record
	multiseg        bool
	segField        *copybook.Node
	segFieldAt      int // record offset of segField (Node.Offset is parent-relative)
	targets         map[string]bool
	added           []addedField
	recordCount     int64
	dataCols        int // number of non-dropped top-level data columns
	hier            bool
	seg0, seg1      int64
	keepOrig        bool
	debugNodes      []*copybook.Node
	nontermNodes    []*copybook.Node
	nest            bool
	nestJSON        bool
	childrenCol     int
	canonOpt        canon.Options
	pendingParent   []byte
	pendingChildren [][]byte
	count           *countWriter
	flat            *flattener // nil unless Behaviour.FlattenGroups
}

// countWriter counts bytes passing through to the underlying writer, so the
// part-rolling logic can approximate on-disk part size without depending on the
// Parquet writer's internal byte accounting.
type countWriter struct {
	w io.Writer
	n int64
}

func (c *countWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.n += int64(n)
	return n, err
}

// BytesWritten returns the approximate number of bytes flushed to the output so
// far (finalized row groups; excludes the in-memory current batch and footer).
func (w *Writer) BytesWritten() int64 {
	if w.count == nil {
		return 0
	}
	return w.count.n
}

// SetDBCS attaches a mixed (DBCS) host decoder for East-Asian code pages. When
// set, PIC N/PIC G fields decode as pure double-byte and PIC X fields decode
// with SI/SO shift handling. Must be called before the first WriteRecord. A nil
// argument (non-DBCS pages) leaves behaviour unchanged.
func (w *Writer) SetDBCS(md *encoding.MixedDecoder) { w.bhv.dbcs = md }

// NewWriter creates a Parquet writer for the given copybook root. Layout must
// already have been run on root.
func NewWriter(w io.Writer, root *copybook.Node, dec *encoding.Decoder, codec compress.Compression, batch int, bhv Behaviour) (*Writer, error) {
	dataFields := BuildSchema(root, bhv.StrictDecimal, bhv.DisplayString).Fields()
	if bhv.FlattenGroups && bhv.SchemaKeepOriginal {
		// keep_original puts the whole record in one struct; flattening
		// would take it straight back out.
		return nil, fmt.Errorf("parquetw: flatten_groups can't be combined with keep_original")
	}

	// Nesting is its own output shape: parent data fields + a children column
	// (native LIST<STRUCT> for homogeneous children, JSON string otherwise).
	if bhv.NestChildren {
		return newNestWriter(w, root, dec, codec, batch, bhv, dataFields)
	}

	var fields []arrow.Field
	if bhv.SchemaKeepOriginal {
		fields = []arrow.Field{{Name: Sanitize(root.Name), Type: arrow.StructOf(dataFields...), Nullable: true}}
	} else {
		fields = append(fields, dataFields...)
	}

	// The columns appended below are siblings of the data columns, so they draw
	// from the same scope: the data columns keep the names the copybook asked
	// for, and a generated column that would clash takes the suffix.
	names := newNameSet()
	names.seed(fields)

	// debug hex + non-terminal raw columns (top-level)
	var debugNodes, nontermNodes []*copybook.Node
	ntset := map[string]bool{}
	for _, nt := range bhv.NonTerminals {
		ntset[strings.ToUpper(nt)] = true
	}
	for _, c := range root.Children {
		if c.Drop || c.IsGroup() {
			continue
		}
		if bhv.Debug {
			debugNodes = append(debugNodes, c)
			fields = append(fields, arrow.Field{Name: names.take(Sanitize(c.Name) + "_debug"), Type: arrow.BinaryTypes.String, Nullable: true})
		}
	}
	for _, c := range root.Children {
		if c.Drop || !c.IsGroup() {
			continue
		}
		if ntset[strings.ToUpper(c.Name)] {
			nontermNodes = append(nontermNodes, c)
			fields = append(fields, arrow.Field{Name: names.take(Sanitize(c.Name) + "_raw"), Type: arrow.BinaryTypes.String, Nullable: true})
		}
	}

	if bhv.SegmentIdLevel0 != "" {
		if bhv.SegmentIdPrefix != "" {
			fields = append(fields,
				arrow.Field{Name: names.take("seg_id0"), Type: arrow.BinaryTypes.String},
				arrow.Field{Name: names.take("seg_id1"), Type: arrow.BinaryTypes.String, Nullable: true})
		} else {
			fields = append(fields,
				arrow.Field{Name: names.take("seg_id0"), Type: arrow.PrimitiveTypes.Int64},
				arrow.Field{Name: names.take("seg_id1"), Type: arrow.PrimitiveTypes.Int64, Nullable: true})
		}
	}
	if bhv.GenerateRecordId {
		fields = append(fields, arrow.Field{Name: names.take("record_id"), Type: arrow.PrimitiveTypes.Int64})
	}
	if bhv.GenerateRecordBytes {
		fields = append(fields, arrow.Field{Name: names.take("record_bytes"), Type: arrow.BinaryTypes.String})
	}
	// Constant columns last, so the source columns keep the order the copybook
	// declares them in and a reader can still follow the record layout. Their
	// names are the caller's own, so they are not suffixed: a clash is the
	// caller's to resolve, not the writer's to rename silently.
	added, err := resolveAdded(bhv.AddColumns)
	if err != nil {
		return nil, err
	}
	for _, a := range added {
		fields = append(fields, a.field)
	}
	// Last, so every column the file will actually contain is numbered —
	// source, generated and constant alike — in the order they are written.
	schema, written, flat, err := outputSchema(fields, bhv)
	if err != nil {
		return nil, err
	}
	cw := &countWriter{w: w}
	var opts []parquet.WriterProperty
	if strings.EqualFold(strings.TrimSpace(bhv.Dictionary), "off") {
		opts = append(opts, parquet.WithDictionaryDefault(false))
	}
	fw, err := pqarrow.NewFileWriter(written, cw, writerProperties(codec, opts...), pqarrow.DefaultWriterProps())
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
		schema:       schema,
		root:         root,
		added:        added,
		fw:           fw,
		flat:         flat,
		count:        cw,
		rb:           array.NewRecordBuilder(memory.NewGoAllocator(), schema),
		dec:          dec,
		batch:        batch,
		bhv:          bhv,
		dyn:          copybook.HasODO(root) && !bhv.ODOUseMaxSize,
		multiseg:     bhv.SegmentField != "",
		segField:     segField,
		segFieldAt:   segFieldAt,
		targets:      redefineTargetsW(root),
		dataCols:     dataColSpan(bhv.SchemaKeepOriginal, root.Children),
		hier:         bhv.SegmentIdLevel0 != "",
		keepOrig:     bhv.SchemaKeepOriginal,
		debugNodes:   debugNodes,
		nontermNodes: nontermNodes,
	}, nil
}

// writeRecord decodes one raw record and appends it to the current batch.
func (w *Writer) writeRecord(rec []byte) error {
	if w.nest {
		return w.writeNest(rec)
	}
	var segID string
	if (w.multiseg || w.hier) && w.segField != nil {
		segID = w.readSegID(rec)
	}

	fieldAt := w.rb.Field
	if w.keepOrig {
		sb, ok := w.rb.Field(0).(*array.StructBuilder)
		if !ok {
			return fmt.Errorf("parquetw: keep_original struct builder missing")
		}
		sb.Append(true)
		fieldAt = sb.FieldBuilder
	}

	if w.dyn {
		counters := map[string]int64{}
		cursor := 0
		bi := 0
		for _, c := range w.root.Children {
			if c.Drop {
				cursor += c.Span
				continue
			}
			ec, err := appendNodeDyn(fieldAt(bi), c, rec, cursor, counters, w.dec, w.bhv)
			if err != nil {
				return err
			}
			cursor += ec
			bi++
		}
		return w.finishRecord(rec, segID)
	}

	bi := 0
	for _, c := range w.root.Children {
		if c.Drop {
			continue
		}
		if w.multiseg && isRedefineMemberW(c, w.targets) {
			if w.bhv.RedefineSegmentIdMap[strings.ToUpper(c.Name)] != segID {
				fieldAt(bi).AppendNull()
				bi++
				continue
			}
		}
		if err := appendNode(fieldAt(bi), c, rec, c.Offset, w.dec, w.bhv); err != nil {
			return err
		}
		bi++
	}
	return w.finishRecord(rec, segID)
}

// finishRecord appends the trailing extra columns (debug, non-terminal raw, seg
// ids, record_id, record_bytes) in schema order and flushes on batch.
func (w *Writer) finishRecord(rec []byte, segID string) error {
	next := w.dataCols

	for _, dn := range w.debugNodes {
		sb, ok := w.rb.Field(next).(*array.StringBuilder)
		if !ok {
			return fmt.Errorf("parquetw: debug builder missing")
		}
		if end := dn.Offset + dn.ElemLen; end <= len(rec) {
			sb.Append(hex.EncodeToString(rec[dn.Offset:end]))
		} else {
			sb.AppendNull()
		}
		next++
	}
	for _, nn := range w.nontermNodes {
		sb, ok := w.rb.Field(next).(*array.StringBuilder)
		if !ok {
			return fmt.Errorf("parquetw: non-terminal builder missing")
		}
		if end := nn.Offset + nn.Span; end <= len(rec) {
			sb.Append(w.dec.String(rec[nn.Offset:end]))
		} else {
			sb.AppendNull()
		}
		next++
	}

	if w.hier {
		isRoot := segID == w.bhv.SegmentIdLevel0
		if isRoot {
			w.seg0++
			w.seg1 = 0
		} else {
			w.seg1++
		}
		if w.bhv.SegmentIdPrefix != "" {
			id0 := w.rb.Field(next).(*array.StringBuilder)
			id1 := w.rb.Field(next + 1).(*array.StringBuilder)
			id0.Append(fmt.Sprintf("%s_%d", w.bhv.SegmentIdPrefix, w.seg0))
			if isRoot {
				id1.AppendNull()
			} else {
				id1.Append(fmt.Sprintf("%s_%d", w.bhv.SegmentIdPrefix, w.seg1))
			}
		} else {
			id0 := w.rb.Field(next).(*array.Int64Builder)
			id1 := w.rb.Field(next + 1).(*array.Int64Builder)
			id0.Append(w.seg0)
			if isRoot {
				id1.AppendNull()
			} else {
				id1.Append(w.seg1)
			}
		}
		next += 2
	}
	if w.bhv.GenerateRecordId {
		idb, ok := w.rb.Field(next).(*array.Int64Builder)
		if !ok {
			return fmt.Errorf("parquetw: record_id builder missing")
		}
		idb.Append(w.recordCount)
		next++
	}
	if w.bhv.GenerateRecordBytes {
		sb, ok := w.rb.Field(next).(*array.StringBuilder)
		if !ok {
			return fmt.Errorf("parquetw: record_bytes builder missing")
		}
		sb.Append(hex.EncodeToString(rec))
		next++
	}
	if len(w.added) > 0 {
		if _, err := appendAdded(w.rb, w.added, next); err != nil {
			return err
		}
	}
	w.recordCount++
	w.pending++
	if w.pending >= w.batch {
		return w.flush()
	}
	return nil
}

func dataColSpan(keepOrig bool, children []*copybook.Node) int {
	if keepOrig {
		return 1
	}
	return countNonDrop(children)
}

func countNonDrop(children []*copybook.Node) int {
	n := 0
	for _, c := range children {
		if !c.Drop {
			n++
		}
	}
	return n
}

func (w *Writer) flush() error {
	if w.pending == 0 {
		return nil
	}
	decoded := w.rb.NewRecord()
	defer decoded.Release()
	rec := w.flat.apply(decoded)
	defer rec.Release()
	out := rec
	if w.bhv.Transform != nil {
		t, err := w.bhv.Transform(rec)
		if err != nil {
			return err
		}
		out = t
	}
	if err := w.fw.Write(out); err != nil {
		return err
	}
	w.pending = 0
	return nil
}

// Close flushes the final batch and finalizes the Parquet footer.
func (w *Writer) Close() error {
	if w.nest {
		if err := w.flushPending(); err != nil {
			_ = w.fw.Close()
			return err
		}
	}
	if err := w.flush(); err != nil {
		_ = w.fw.Close()
		return err
	}
	return w.fw.Close()
}

// appendNode appends a node, handling OCCURS arrays as Arrow lists.
func appendNode(b array.Builder, n *copybook.Node, rec []byte, base int, dec *encoding.Decoder, bhv Behaviour) error {
	if n.Occurs > 1 {
		lb, ok := b.(*array.ListBuilder)
		if !ok {
			return fmt.Errorf("parquetw: expected list builder for %q, got %T", n.Name, b)
		}
		lb.Append(true)
		vb := lb.ValueBuilder()
		for k := 0; k < n.Occurs; k++ {
			if err := appendElement(vb, n, rec, base+k*n.ElemLen, dec, bhv); err != nil {
				return err
			}
		}
		return nil
	}
	return appendElement(b, n, rec, base, dec, bhv)
}

// appendElement appends a single occurrence (group or scalar).
func appendElement(b array.Builder, n *copybook.Node, rec []byte, base int, dec *encoding.Decoder, bhv Behaviour) error {
	if n.IsGroup() {
		sb, ok := b.(*array.StructBuilder)
		if !ok {
			return fmt.Errorf("parquetw: expected struct builder for %q, got %T", n.Name, b)
		}
		sb.Append(true)
		bi := 0
		for _, c := range n.Children {
			if c.Drop {
				continue
			}
			if err := appendNode(sb.FieldBuilder(bi), c, rec, base+c.Offset, dec, bhv); err != nil {
				return err
			}
			bi++
		}
		return nil
	}

	// DB2 null indicator: a separate byte flags the column as NULL.
	if n.HasNullInd && n.NullIndAt >= 0 && n.NullIndAt < len(rec) && rec[n.NullIndAt] == n.NullIndVal {
		b.AppendNull()
		return nil
	}

	end := base + n.ElemLen
	if base < 0 {
		return fmt.Errorf("parquetw: field %q negative offset %d", n.Name, base)
	}
	if end > len(rec) {
		// Short record (V-file omitting trailing optional fields): apply the
		// on-short policy before erroring.
		switch bhv.OnShort {
		case "null":
			b.AppendNull()
			return nil
		case "pad":
			cell := make([]byte, n.ElemLen)
			if base < len(rec) {
				copy(cell, rec[base:])
			}
			return appendScalar(b, n, cell, dec, bhv)
		}
		if bhv.OnFieldErrorNull {
			b.AppendNull()
			return nil
		}
		return fmt.Errorf("parquetw: field %q out of bounds [%d:%d] (record %d bytes)", n.Name, base, end, len(rec))
	}
	return appendScalar(b, n, rec[base:end], dec, bhv)
}

func appendScalar(b array.Builder, n *copybook.Node, cell []byte, dec *encoding.Decoder, bhv Behaviour) error {
	err := appendScalarStrict(b, n, cell, dec, bhv)
	if err != nil && bhv.OnFieldErrorNull {
		b.AppendNull()
		return nil
	}
	return err
}

func appendScalarStrict(b array.Builder, n *copybook.Node, cell []byte, dec *encoding.Decoder, bhv Behaviour) error {
	if bhv.NullDetection && decode.IsNull(cell) {
		b.AppendNull()
		return nil
	}
	switch bb := b.(type) {
	case *array.StringBuilder:
		// DB2 VARCHAR: 2-byte big-endian length prefix, then that many bytes.
		// DB2 VARGRAPHIC: the prefix counts double-byte characters.
		if n.VarLen == 2 && len(cell) >= 2 {
			ln := int(cell[0])<<8 | int(cell[1])
			if n.Pic != nil && n.Pic.Category == copybook.CatDBCS {
				ln *= 2
			}
			if 2+ln <= len(cell) {
				cell = cell[2 : 2+ln]
			} else {
				cell = cell[2:]
			}
		}
		if n.Usage == copybook.DecFloat {
			s, err := decode.DecodeDecFloat(cell)
			if err != nil {
				return err
			}
			bb.Append(s)
			return nil
		}
		// A DISPLAY numeric routed to String (display_pic_always_string) must be
		// rendered as its digit string, not decoded as EBCDIC text (the sign
		// overpunch byte would mistranslate).
		if n.Pic != nil && n.Pic.Category == copybook.CatNumeric {
			v, err := decodeInteger(n, cell, bhv.StrictOverpunch, zonedCharset(dec))
			if err != nil {
				return err
			}
			bb.Append(displayString(v, n.Pic.Digits, n.Pic.Signed))
			return nil
		}
		if n.Pic != nil && n.Pic.Category == copybook.CatEdited {
			// Report-edited DISPLAY: recover the numeric value from the stored
			// formatted string.
			bb.Append(decode.ParseEdited(dec.String(cell)))
			return nil
		}
		if bhv.fieldDec != nil {
			if fd, ok := bhv.fieldDec[Sanitize(n.Name)]; ok {
				bb.Append(fd.String(cell))
				return nil
			}
		}
		// Mixed East-Asian host page: PIC N/G is pure double-byte; PIC X may
		// carry SI/SO-shifted double-byte runs.
		if bhv.dbcs != nil {
			if n.Pic != nil && n.Pic.Category == copybook.CatDBCS {
				bb.Append(bhv.dbcs.DecodeDouble(cell))
				return nil
			}
			bb.Append(bhv.dbcs.DecodeMixed(cell))
			return nil
		}
		if n.Pic != nil && n.Pic.Category == copybook.CatDBCS {
			bb.Append(hex.EncodeToString(cell)) // no DBCS page active: preserve bytes
			return nil
		}
		bb.Append(dec.String(cell))
		return nil

	case *array.Int32Builder:
		v, err := decodeInteger(n, cell, bhv.StrictOverpunch, zonedCharset(dec))
		if err != nil {
			return err
		}
		if !fitsInt(v, 32) {
			return overflowError(n, v, "int32")
		}
		bb.Append(int32(v.Int64())) // #nosec G115 -- fitsInt checked the range
		return nil

	case *array.Int64Builder:
		v, err := decodeInteger(n, cell, bhv.StrictOverpunch, zonedCharset(dec))
		if err != nil {
			return err
		}
		if !fitsInt(v, 64) {
			return overflowError(n, v, "int64")
		}
		bb.Append(v.Int64())
		return nil

	case *array.Decimal128Builder:
		v, err := decodeInteger(n, cell, bhv.StrictOverpunch, zonedCharset(dec))
		if err != nil {
			return err
		}
		bb.Append(decimal128.FromBigInt(v))
		return nil

	case *array.Float32Builder:
		f, err := decodeFloat(cell, bhv)
		if err != nil {
			return err
		}
		bb.Append(float32(f))
		return nil

	case *array.Float64Builder:
		f, err := decodeFloat(cell, bhv)
		if err != nil {
			return err
		}
		bb.Append(f)
		return nil

	default:
		return fmt.Errorf("parquetw: unsupported builder %T for %q", b, n.Name)
	}
}

// zonedCharset is the character set zoned bytes are written in, from the
// decoder for the file's text: ASCII for an ASCII-family page, EBCDIC
// otherwise. It picks the overpunch table, the SIGN SEPARATE '+'/'-' bytes and
// the digits a strict check expects. canon derives it the same way.
func zonedCharset(dec *encoding.Decoder) decode.Charset {
	if dec.IsASCII() {
		return decode.ASCII
	}
	return decode.EBCDIC
}

// decodeInteger decodes an integer-shaped cell to its unscaled value.
//
// strict is strict_sign_overpunch and cs the file's charset. It goes to the
// same gomainframe primitive canon calls (decode.DecodeZonedCharset), so the
// two accept and reject exactly the same bytes, and a strict decode error
// carries canon's wording — the field's name, offset and width — so a rejected
// record reads the same whether it was written as Parquet, Avro, CSV or JSON.
// Without strict the decode is the same lenient one canon makes for cs, and
// its error is passed through as it always was.
func decodeInteger(n *copybook.Node, cell []byte, strict bool, cs decode.Charset) (*big.Int, error) {
	signed := n.Pic != nil && n.Pic.Signed
	var v *big.Int
	var err error
	switch n.Usage {
	case copybook.Display:
		// SIGN SEPARATE goes to the separate decoder whether or not the
		// PICTURE says S, as in canon: the layout gives the field its sign
		// byte either way, so the zoned decoder would read that byte as a digit.
		if n.SignSeparate {
			if v, err = decode.DecodeZonedSeparateCharset(cell, n.SignLeading, strict, cs); err != nil && strict {
				return nil, canonFieldError(n, err)
			}
		} else if strict {
			if v, err = decode.DecodeZonedCharset(cell, signed, n.SignLeading, true, cs); err != nil {
				return nil, canonFieldError(n, err)
			}
		} else {
			v, err = decode.DecodeZonedCharset(cell, signed, n.SignLeading, false, cs)
		}
	case copybook.Packed:
		// COMP-3U has no sign nibble: every nibble is a digit. DecodePacked
		// with signed=false still reads the last nibble as a sign, which
		// dropped the last digit.
		if n.PackedUnsigned {
			v, err = decode.DecodePackedUnsigned(cell)
		} else {
			v, err = decode.DecodePacked(cell, signed)
		}
	case copybook.Binary:
		v, err = decode.DecodeBinaryEndian(cell, signed, !n.BinaryLittleEndian)
	default:
		return nil, fmt.Errorf("parquetw: field %q has non-integer usage", n.Name)
	}
	if err != nil {
		return nil, err
	}
	if n.Pic != nil && n.Pic.ScaleUp > 0 {
		mul := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(n.Pic.ScaleUp)), nil)
		v = new(big.Int).Mul(v, mul)
	}
	return v, nil
}

// canonFieldError wraps a field decode error exactly as canon does (its
// decodeScalarPolicy), so a strict_sign_overpunch rejection reads the same
// here as in the canon-backed formats.
// fitsInt says v fits a signed integer of that many bits.
func fitsInt(v *big.Int, bits int) bool {
	return v.IsInt64() && (bits == 64 || (v.Int64() >= math.MinInt32 && v.Int64() <= math.MaxInt32))
}

// overflowError refuses a value wider than its column. The column's type
// follows the PICTURE (a COMP-5 item's, its storage), so this is a value the
// PICTURE does not allow — say a COMP field written under TRUNC(BIN). It is
// never wrapped into a different number.
func overflowError(n *copybook.Node, v *big.Int, typ string) error {
	return canonFieldError(n, fmt.Errorf("the value %s does not fit the field's %s column: it has more digits than "+
		"its PICTURE allows (a COMP field written under TRUNC(BIN)? declare it COMP-5, which holds its whole storage)", v, typ))
}

func canonFieldError(n *copybook.Node, err error) error {
	return fmt.Errorf("canon: field %q (offset %d, %d bytes): %w", n.Name, n.Offset, n.ElemLen, err)
}

func decodeFloat(cell []byte, bhv Behaviour) (float64, error) {
	if bhv.FloatIBM {
		return decode.DecodeFloatHFP(cell)
	}
	return decode.DecodeFloat(cell)
}

// displayString renders a DISPLAY numeric as a fixed-width digit string with
// leading zeros retained (display_pic_always_string).
func displayString(v *big.Int, width int, signed bool) string {
	neg := v.Sign() < 0
	s := new(big.Int).Abs(v).String()
	if len(s) < width {
		s = strings.Repeat("0", width-len(s)) + s
	}
	if signed && neg {
		return "-" + s
	}
	return s
}
