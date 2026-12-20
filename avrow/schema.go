// Package avrow writes decoded mainframe records as Avro Object Container Files.
//
// The Avro schema is derived from the same copybook node tree the Parquet writer
// uses, so a copybook produces the same logical shape in either format. Because
// Avro schemas and values must agree exactly — every value in a union has to
// carry its branch name — the schema and the value encoder are generated from
// one walk of the tree rather than written twice.
package avrow

import (
	"encoding/json"
	"fmt"
	"math"
	"strings"

	"github.com/xogtatech/gomainframe/copybook"
)

// avroKind is what a decoded value has to be converted into, and which union
// branch name it carries in the encoded record.
type avroKind int

const (
	kindString avroKind = iota
	kindInt
	kindLong
	kindFloat
	kindDouble
	kindDecimal
	kindRecord
	kindArray
)

// encField mirrors one schema field and knows how to tag its value.
type encField struct {
	name string // output name, unique among its siblings
	// src is the key canon puts this field under in a decoded row, which is
	// plain sanitize(node name). It is separate from name because Avro requires
	// sibling field names to be unique and canon has no such rule: where two
	// siblings sanitize alike, name carries a suffix and src does not.
	src      string
	kind     avroKind
	branch   string // union branch name for a non-null value
	scale    int    // kindDecimal only
	children []encField
	elem     *encField // kindArray only: the element encoder
}

// Schema is a derived Avro schema plus the encoder that matches it.
type Schema struct {
	JSON   string
	fields []encField
}

// BuildSchema maps the children of the root record node to an Avro record
// schema. Type mapping mirrors the Parquet writer:
//
//	alphanumeric (X/A), DBCS, edited -> string
//	numeric scale 0, <=9 digits      -> int
//	numeric scale 0, <=18 digits     -> long
//	numeric scale 0, >18 digits      -> bytes/decimal(digits, 0)
//	numeric scale > 0                -> bytes/decimal(digits, scale)
//	COMP-1 / COMP-2                  -> float / double
//	DECFLOAT                         -> string (exact, arbitrary precision)
//	group item                       -> nested record
//	OCCURS n / DEPENDING ON          -> array
//
// Every field is a ["null", T] union so a short record, a null indicator or an
// on_field_error=null decode yields a real Avro null rather than a zero value.
func BuildSchema(root *copybook.Node, recordName string, strictDecimal, displayString bool) (*Schema, error) {
	if recordName == "" {
		recordName = "Record"
	}
	names := &nameSet{seen: map[string]bool{}}
	fieldNames := &nameSet{seen: map[string]bool{}}
	fields := make([]encField, 0, len(root.Children))
	jsonFields := make([]any, 0, len(root.Children))
	for _, c := range root.Children {
		if c.Drop {
			continue
		}
		ef, jf := fieldFor(c, names, fieldNames, strictDecimal, displayString)
		fields = append(fields, ef)
		jsonFields = append(jsonFields, jf)
	}
	if len(fields) == 0 {
		return nil, fmt.Errorf("avrow: the record has no output fields")
	}
	doc := map[string]any{
		"type":   "record",
		"name":   avroName(names.take(recordName)),
		"fields": jsonFields,
	}
	b, err := json.Marshal(doc)
	if err != nil {
		return nil, err
	}
	return &Schema{JSON: string(b), fields: fields}, nil
}

// nameSet hands out unique names by suffixing a counter onto any repeat. Avro
// requires uniqueness in two separate scopes, so there is one set for record
// type names spanning the whole schema, and one per record for its own field
// names — a name used as a field in two different groups is not a clash.
type nameSet struct{ seen map[string]bool }

func (n *nameSet) take(base string) string {
	name := base
	for i := 2; n.seen[name]; i++ {
		name = fmt.Sprintf("%s%d", base, i)
	}
	n.seen[name] = true
	return name
}

// fieldFor returns the encoder and the JSON schema fragment for one node.
// fieldNames belongs to the record this node is a field of, and makes the
// output name unique within it; src keeps the unsuffixed name canon uses.
func fieldFor(n *copybook.Node, names, fieldNames *nameSet, strictDecimal, displayString bool) (encField, map[string]any) {
	inner, innerJSON := typeFor(n, names, strictDecimal, displayString)

	src := sanitize(n.Name)
	out := fieldNames.take(src)

	if n.Occurs > 1 || n.DependingOn != "" {
		elem := inner
		arr := encField{
			name:   out,
			src:    src,
			kind:   kindArray,
			branch: "array",
			elem:   &elem,
		}
		arrJSON := map[string]any{
			"type":  "array",
			"items": nullable(innerJSON),
		}
		return arr, map[string]any{
			"name":    out,
			"type":    nullable(arrJSON),
			"default": nil,
		}
	}
	inner.name, inner.src = out, src
	return inner, map[string]any{
		"name":    out,
		"type":    nullable(innerJSON),
		"default": nil,
	}
}

// typeFor returns the unwrapped (non-null) encoder and JSON type for a node.
func typeFor(n *copybook.Node, names *nameSet, strictDecimal, displayString bool) (encField, any) {
	if n.IsGroup() {
		recName := avroName(names.take(sanitize(n.Name)))
		// A fresh scope: this group's fields only have to be unique among
		// themselves, not against fields of any enclosing or sibling record.
		groupFields := &nameSet{seen: map[string]bool{}}
		children := make([]encField, 0, len(n.Children))
		jsonFields := make([]any, 0, len(n.Children))
		for _, c := range n.Children {
			if c.Drop {
				continue
			}
			ef, jf := fieldFor(c, names, groupFields, strictDecimal, displayString)
			children = append(children, ef)
			jsonFields = append(jsonFields, jf)
		}
		return encField{kind: kindRecord, branch: recName, children: children},
			map[string]any{"type": "record", "name": recName, "fields": jsonFields}
	}

	// DECFLOAT carries up to 34 digits and a wide exponent; the library decodes
	// it to an exact decimal string, which is what we store.
	if n.Usage == copybook.DecFloat {
		return encField{kind: kindString, branch: "string"}, "string"
	}
	if n.Pic == nil { // COMP-1 / COMP-2 without a PICTURE
		if n.Usage == copybook.Comp1 {
			return encField{kind: kindFloat, branch: "float"}, "float"
		}
		return encField{kind: kindDouble, branch: "double"}, "double"
	}

	p := n.Pic
	switch p.Category {
	case copybook.CatAlnum, copybook.CatDBCS, copybook.CatEdited:
		return encField{kind: kindString, branch: "string"}, "string"
	}
	if displayString && n.Usage == copybook.Display {
		return encField{kind: kindString, branch: "string"}, "string"
	}
	if n.Usage == copybook.Comp1 {
		return encField{kind: kindFloat, branch: "float"}, "float"
	}
	if n.Usage == copybook.Comp2 {
		return encField{kind: kindDouble, branch: "double"}, "double"
	}

	// Trailing-P scaling widens the effective integer.
	digits := p.Digits + p.ScaleUp
	// COMP-5 holds its storage's whole range: the type must too.
	bits := nativeBits(n)
	if bits > 0 {
		digits = max(digits, bitsDigits(bits)+p.ScaleUp)
		if p.ScaleUp > 0 || bits > 63 {
			return decimalField(digits, p.Scale)
		}
	}
	if p.Scale > 0 || strictDecimal || (bits == 0 && digits > 18) {
		return decimalField(digits, p.Scale)
	}
	if (bits > 0 && bits <= 31) || (bits == 0 && digits <= 9) {
		return encField{kind: kindInt, branch: "int"}, "int"
	}
	return encField{kind: kindLong, branch: "long"}, "long"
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

func decimalField(precision, scale int) (encField, any) {
	if precision < 1 {
		precision = 1
	}
	if scale > precision {
		precision = scale
	}
	return encField{kind: kindDecimal, branch: "bytes.decimal", scale: scale},
		map[string]any{
			"type": "bytes", "logicalType": "decimal",
			"precision": precision, "scale": scale,
		}
}

// nullable wraps a type in a ["null", T] union.
func nullable(t any) []any { return []any{"null", t} }

func sanitize(s string) string {
	return strings.ToLower(strings.ReplaceAll(s, "-", "_"))
}

// avroName makes an identifier legal for an Avro record name: it must match
// [A-Za-z_][A-Za-z0-9_]*. Copybook names can contain characters (and COPY
// REPLACING placeholders such as ":TAG:") that do not.
func avroName(s string) string {
	var b strings.Builder
	for i, r := range s {
		switch {
		case r == '_' || (r >= 'A' && r <= 'Z') || (r >= 'a' && r <= 'z'):
			b.WriteRune(r)
		case r >= '0' && r <= '9' && i > 0:
			b.WriteRune(r)
		default:
			b.WriteByte('_')
		}
	}
	out := b.String()
	if out == "" || (out[0] >= '0' && out[0] <= '9') {
		out = "_" + out
	}
	return out
}
