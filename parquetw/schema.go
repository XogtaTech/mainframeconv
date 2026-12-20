package parquetw

import (
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/arrow-go/v18/parquet/schema"

	"github.com/xogtatech/gomainframe/copybook"
)

// BuildSchema maps the children of the root record node to an Arrow schema.
// Type mapping:
//
//	alphanumeric (X/A)      -> UTF-8 string
//	numeric scale 0, <=9    -> int32
//	numeric scale 0, <=18   -> int64
//	numeric scale 0, >18    -> decimal128(digits, 0)
//	numeric scale > 0       -> decimal128(digits, scale)
//	COMP-1 / COMP-2         -> float32 / float64
//	group item              -> struct
//	OCCURS n                -> list<element>
func BuildSchema(root *copybook.Node, strictDecimal, displayString bool) *arrow.Schema {
	names := newNameSet()
	fields := make([]arrow.Field, 0, len(root.Children))
	for _, c := range root.Children {
		if c.Drop {
			continue
		}
		fields = append(fields, fieldFor(c, names, strictDecimal, displayString))
	}
	return arrow.NewSchema(fields, nil)
}

// checkDecimals refuses a decimal Parquet cannot declare (scale above 38, the
// decimal128 ceiling, or above its precision). arrow-go panics on one while
// converting the schema; COBOL caps a numeric item at 31 digit positions, P
// included, so only a malformed PICTURE such as P(40)9 reaches this.
func checkDecimals(fields []arrow.Field) error {
	for _, f := range fields {
		switch t := f.Type.(type) {
		case *arrow.Decimal128Type:
			if t.Scale < 0 || t.Scale > t.Precision {
				return fmt.Errorf("parquetw: field %q needs decimal(%d,%d), which Parquet cannot declare (at most 38 digits, scale within precision)",
					f.Name, t.Precision, t.Scale)
			}
		case *arrow.StructType:
			if err := checkDecimals(t.Fields()); err != nil {
				return err
			}
		case *arrow.ListType:
			if err := checkDecimals([]arrow.Field{t.ElemField()}); err != nil {
				return err
			}
		}
	}
	return nil
}

// fieldIDKey is the Arrow field-metadata key that arrow-go turns into a
// Parquet field_id. Spelled out rather than imported because pqarrow keeps its
// copy unexported.
const fieldIDKey = "PARQUET:field_id"

// AssignFieldIDs stamps Iceberg field IDs onto a written schema, numbering from
// 1 in written order and descending into structs and lists.
//
// Why this exists. A Parquet file written without field IDs can only be read
// through an Iceberg table by falling back to matching columns by name, which
// the table advertises as schema.name-mapping.default. That fallback is the
// corner of the spec engines skip: PyIceberg tracked it as a gap, iceberg-rust
// could not read such files at all until recently, and Databricks' own
// Iceberg-to-Delta converter refuses a table that carries the property outright
// — "Cannot convert Iceberg tables with column name mapping". Writing the IDs
// into the file removes the dependency rather than betting on it.
//
// The numbering assumes the destination table's schema is the one this file
// describes, which holds when the table is created from it. Committing a file
// whose IDs disagree with an existing table's would map columns to the wrong
// data, so the caller must verify rather than assume.
func AssignFieldIDs(fields []arrow.Field) []arrow.Field {
	next := 1
	return assignIDs(fields, &next)
}

func assignIDs(fields []arrow.Field, next *int) []arrow.Field {
	out := make([]arrow.Field, len(fields))
	for i, f := range fields {
		f.Metadata = withFieldID(f.Metadata, *next)
		*next++
		f.Type = assignIDsIn(f.Type, next)
		out[i] = f
	}
	return out
}

// stampFieldIDs is AssignFieldIDs for a schema about to be written. arrow-go
// before v18.6.0 writes a field ID only on a leaf column: a struct's or a
// list's own ID, and a list element's, are dropped on the way into the Parquet
// schema. Iceberg numbers those fields too, so a nested column written by such
// a build would silently carry an incomplete set. Refused instead, naming the
// column; every flat schema, and every schema under a newer arrow-go, is
// numbered as before.
func stampFieldIDs(fields []arrow.Field) ([]arrow.Field, error) {
	if !groupFieldIDsReachParquet() {
		for _, f := range fields {
			switch f.Type.(type) {
			case *arrow.StructType, *arrow.ListType:
				return nil, fmt.Errorf("parquetw: IcebergFieldIDs cannot number nested column %q: the linked arrow-go "+
					"drops field IDs on Parquet group nodes (fixed in v18.6.0); require a newer arrow-go", f.Name)
			}
		}
	}
	return AssignFieldIDs(fields), nil
}

var (
	groupIDsOnce sync.Once
	groupIDsOK   bool
)

// groupFieldIDsReachParquet probes the linked arrow-go once: does a list of
// structs keep the IDs of the list, its element and its member?
func groupFieldIDsReachParquet() bool {
	groupIDsOnce.Do(func() {
		probe := AssignFieldIDs([]arrow.Field{{Name: "l", Nullable: true,
			Type: arrow.ListOf(arrow.StructOf(arrow.Field{Name: "m", Type: arrow.PrimitiveTypes.Int32, Nullable: true}))}})
		sc, err := pqarrow.ToParquet(arrow.NewSchema(probe, nil), parquet.NewWriterProperties(), pqarrow.DefaultWriterProps())
		if err != nil {
			return
		}
		ids := map[int32]bool{}
		var walk func(n schema.Node)
		walk = func(n schema.Node) {
			ids[n.FieldID()] = true
			if g, ok := n.(*schema.GroupNode); ok {
				for i := 0; i < g.NumFields(); i++ {
					walk(g.Field(i))
				}
			}
		}
		walk(sc.Root().Field(0))
		groupIDsOK = ids[1] && ids[2] && ids[3]
	})
	return groupIDsOK
}

// assignIDsIn descends into the types that carry fields of their own. A list's
// element and a struct's members are schema fields in Iceberg and need IDs the
// same way the top level does.
func assignIDsIn(dt arrow.DataType, next *int) arrow.DataType {
	switch t := dt.(type) {
	case *arrow.StructType:
		return arrow.StructOf(assignIDs(t.Fields(), next)...)
	case *arrow.ListType:
		elem := t.ElemField()
		elem.Metadata = withFieldID(elem.Metadata, *next)
		*next++
		elem.Type = assignIDsIn(elem.Type, next)
		return arrow.ListOfField(elem)
	default:
		return dt
	}
}

// withFieldID returns md with the field-id key set, replacing any existing one
// rather than appending a duplicate.
func withFieldID(md arrow.Metadata, id int) arrow.Metadata {
	keys := make([]string, 0, md.Len()+1)
	vals := make([]string, 0, md.Len()+1)
	for i := 0; i < md.Len(); i++ {
		if md.Keys()[i] == fieldIDKey {
			continue
		}
		keys = append(keys, md.Keys()[i])
		vals = append(vals, md.Values()[i])
	}
	keys = append(keys, fieldIDKey)
	vals = append(vals, strconv.Itoa(id))
	return arrow.NewMetadata(keys, vals)
}

// fieldFor builds one column. names belongs to the struct this node is a field
// of and keeps the column name distinct within it.
func fieldFor(n *copybook.Node, names *nameSet, strictDecimal, displayString bool) arrow.Field {
	dt := dataTypeFor(n, strictDecimal, displayString)
	if n.Occurs > 1 || n.DependingOn != "" {
		dt = arrow.ListOf(dt)
	}
	return arrow.Field{Name: names.take(Sanitize(n.Name)), Type: dt, Nullable: true}
}

func dataTypeFor(n *copybook.Node, strictDecimal, displayString bool) arrow.DataType {
	if n.IsGroup() {
		// A fresh scope: a struct's fields only have to be distinct among
		// themselves, so a name reused in another group is left alone.
		groupNames := newNameSet()
		children := make([]arrow.Field, 0, len(n.Children))
		for _, c := range n.Children {
			if c.Drop {
				continue
			}
			children = append(children, fieldFor(c, groupNames, strictDecimal, displayString))
		}
		return arrow.StructOf(children...)
	}

	if n.Usage == copybook.DecFloat { // DECFLOAT decoded to a decimal string
		return arrow.BinaryTypes.String
	}

	if n.Pic == nil { // COMP-1 / COMP-2 without PICTURE
		if n.Usage == copybook.Comp1 {
			return arrow.PrimitiveTypes.Float32
		}
		return arrow.PrimitiveTypes.Float64
	}

	p := n.Pic
	if p.Category == copybook.CatAlnum || p.Category == copybook.CatDBCS || p.Category == copybook.CatEdited {
		return arrow.BinaryTypes.String
	}

	// display_pic_always_string: DISPLAY numerics kept as strings.
	if displayString && n.Usage == copybook.Display {
		return arrow.BinaryTypes.String
	}

	// effective integer width includes trailing-P scaling (value * 10^ScaleUp):
	// PIC 9(2)PPP holds 42000, so decimal(5,0) / an integer, never a negative
	// scale. Leading P (PIC PPP9(2), SVPPP9) puts the digits behind assumed
	// zeros, so the scale (5) exceeds the stored digits (2); Parquet and Arrow
	// need precision >= scale, and decimal(5,5) holds 0.00042 exactly.
	effDigits := p.Digits + p.ScaleUp
	// COMP-5 holds its storage's whole range: the type must too.
	bits := nativeBits(n)
	if bits > 0 {
		effDigits = max(effDigits, bitsDigits(bits)+p.ScaleUp)
	}
	precision := int32(min(max(effDigits, p.Scale), 38)) // #nosec G115 -- min(..., 38) caps it at decimal128's 38 digits and PICTURE digit counts are non-negative, so 0..38
	// Clamped to -1..39 before narrowing so a huge scale cannot wrap into a
	// small valid-looking one: anything outside 0..38 stays outside, and
	// checkDecimals refuses it with the field's name.
	scale := int32(min(max(p.Scale, -1), 39)) // #nosec G115 -- clamped to -1..39 on this line
	if p.Scale > 0 {
		return &arrow.Decimal128Type{Precision: precision, Scale: scale}
	}
	if strictDecimal {
		return &arrow.Decimal128Type{Precision: precision, Scale: 0}
	}
	switch {
	case bits > 0 && p.ScaleUp == 0 && bits <= 31, bits == 0 && effDigits <= 9:
		return arrow.PrimitiveTypes.Int32
	case bits > 0 && p.ScaleUp == 0 && bits <= 63, bits == 0 && effDigits <= 18:
		return arrow.PrimitiveTypes.Int64
	default:
		return &arrow.Decimal128Type{Precision: precision, Scale: 0}
	}
}

// nativeBits is the number of magnitude bits a COMP-5 item's storage holds,
// or 0 for any other item. COMP-5 ranges over its whole storage, not its
// PICTURE's digits: PIC 9(9) COMP-5 holds up to 4,294,967,295, which no
// int32 can. COMP, COMP-4 and BINARY follow their PICTURE (TRUNC(STD)).
func nativeBits(n *copybook.Node) int {
	if n.Usage != copybook.Binary || !n.NativeBinary || n.Pic == nil {
		return 0
	}
	bits := 8 * copybook.BinaryWidth(n.Pic.Digits)
	if n.Pic.Signed {
		bits--
	}
	return bits
}

// bitsDigits is the decimal digits a magnitude of that many bits can need.
func bitsDigits(bits int) int {
	return int(math.Ceil(float64(bits) * math.Log10(2)))
}

// Sanitize converts COBOL hyphenated names into snake_case, which downstream
// SQL engines (Spark, Databricks, Trino) handle without quoting. It is the rule
// the writer applies to every column name, exported so a caller that has to
// match a column by the name it will be written under uses this rule rather
// than a copy of it. Sibling names that collide after it are then made unique
// by the writer (see nameSet).
func Sanitize(name string) string {
	return strings.ToLower(strings.ReplaceAll(name, "-", "_"))
}

// nameSet hands out names that are distinct within one struct, suffixing a
// counter onto any repeat. COBOL lets a group hold two FILLERs, the same data
// name twice, or names such as CUST-ID and CUST_ID that only collide once
// sanitize maps the hyphen to an underscore. Parquet does not reject duplicate
// column names, so without this the file is written happily and the ambiguity
// surfaces later, in whichever engine reads it — worse than an error.
//
// Only the column name is affected. Values are placed into the builders by
// position, and field_code_page is keyed by the plain sanitized copybook name,
// so a suffix here changes nothing about how a record is decoded.
type nameSet struct{ seen map[string]bool }

func newNameSet() *nameSet { return &nameSet{seen: map[string]bool{}} }

func (n *nameSet) take(base string) string {
	name := base
	for i := 2; n.seen[name]; i++ {
		name = fmt.Sprintf("%s%d", base, i)
	}
	n.seen[name] = true
	return name
}

// seed registers names already in use so later take calls avoid them. The
// generated columns (_debug, _raw, seg_id0, record_id, record_bytes) are
// siblings of the data columns, and a copybook is free to contain a field
// called RECORD-ID.
func (n *nameSet) seed(fields []arrow.Field) {
	for _, f := range fields {
		n.seen[f.Name] = true
	}
}
