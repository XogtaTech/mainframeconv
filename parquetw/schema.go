package parquetw

import (
	"fmt"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"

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

// fieldFor builds one column. names belongs to the struct this node is a field
// of and keeps the column name distinct within it.
func fieldFor(n *copybook.Node, names *nameSet, strictDecimal, displayString bool) arrow.Field {
	dt := dataTypeFor(n, strictDecimal, displayString)
	if n.Occurs > 1 || n.DependingOn != "" {
		dt = arrow.ListOf(dt)
	}
	return arrow.Field{Name: names.take(sanitize(n.Name)), Type: dt, Nullable: true}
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

	// effective integer width includes trailing-P scaling (value * 10^ScaleUp).
	effDigits := p.Digits + p.ScaleUp
	precision := int32(effDigits)
	if precision > 38 {
		precision = 38 // decimal128 ceiling; wider values are rare in COBOL
	}
	if p.Scale > 0 {
		return &arrow.Decimal128Type{Precision: precision, Scale: int32(p.Scale)}
	}
	if strictDecimal {
		return &arrow.Decimal128Type{Precision: precision, Scale: 0}
	}
	switch {
	case effDigits <= 9:
		return arrow.PrimitiveTypes.Int32
	case effDigits <= 18:
		return arrow.PrimitiveTypes.Int64
	default:
		return &arrow.Decimal128Type{Precision: precision, Scale: 0}
	}
}

// sanitize converts COBOL hyphenated names into snake_case, which downstream
// SQL engines (Spark, Databricks, Trino) handle without quoting.
func sanitize(name string) string {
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
