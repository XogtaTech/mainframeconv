package parquetw

import (
	"fmt"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/arrow/memory"

	"github.com/xogtatech/gomainframe/copybook"
)

// Flattened groups (Behaviour.FlattenGroups).
//
// A COBOL group is a struct by default: 05 CUST-ADDR with 10 CITY and 10 ZIP
// under it is one column cust_addr STRUCT<city, zip>. With FlattenGroups each
// leaf of a group becomes a top-level column named by its path, cust_addr_city
// and cust_addr_zip, through every level of nesting. A group that OCCURS stays
// one column, a list of structs, because its elements cannot be spread across
// a fixed set of columns.
//
// The records are still decoded into the struct shape; the flattening happens
// on each finished batch, before Transform and the file, and costs no copy:
// a leaf column is the struct's child array as it stands, unless the group
// itself is null on some row, when the leaf takes the group's nulls too.

// Column is one column of the file as written.
type Column struct {
	Name string         // the column's name in the file
	Type arrow.DataType // its Arrow type
	// Node is the copybook item the column holds: an elementary item, or a
	// group or OCCURS item written whole (a struct, or a list).
	Node *copybook.Node
}

// Columns lists the data columns a copybook's records are written as, in
// order, under the names the writer gives them: what a manifest or a table
// schema has to agree with. Only BuildSchema's options and FlattenGroups are
// read from bhv; generated and constant columns are not listed.
func Columns(root *copybook.Node, bhv Behaviour) []Column {
	fields := BuildSchema(root, bhv.StrictDecimal, bhv.DisplayString).Fields()
	nodes := make([]*copybook.Node, 0, len(fields))
	for _, c := range root.Children {
		if !c.Drop {
			nodes = append(nodes, c)
		}
	}
	if !bhv.FlattenGroups {
		out := make([]Column, len(fields))
		for i, f := range fields {
			out[i] = Column{Name: f.Name, Type: f.Type, Node: nodes[i]}
		}
		return out
	}
	var out []Column
	flattenFields(fields, nodes, func(c flatColumn) {
		out = append(out, Column{Name: c.field.Name, Type: c.field.Type, Node: c.node})
	})
	return out
}

// flatColumn is one output column: its field, the path of child indices that
// reaches it from the top-level column, and (when known) its copybook item.
type flatColumn struct {
	field arrow.Field
	path  []int
	node  *copybook.Node
}

// flattenFields spreads every struct column (a group without OCCURS) into one
// column per leaf, named <group>_<leaf> through each level, and calls emit for
// each output column in order. nodes, when given, runs parallel to fields.
//
// The names of the columns that are not flattened are kept as they are, and
// reserved first, so a flattened name that happens to equal one of them is the
// one that takes the numeric suffix: a column the copybook names at the top
// level is never renamed by a group elsewhere.
func flattenFields(fields []arrow.Field, nodes []*copybook.Node, emit func(flatColumn)) {
	names := newNameSet()
	for _, f := range fields {
		if _, ok := f.Type.(*arrow.StructType); !ok {
			names.seen[f.Name] = true
		}
	}
	nodeAt := func(ns []*copybook.Node, i int) *copybook.Node {
		if ns == nil {
			return nil
		}
		return ns[i]
	}
	var walk func(prefix string, f arrow.Field, path []int, n *copybook.Node)
	walk = func(prefix string, f arrow.Field, path []int, n *copybook.Node) {
		st, ok := f.Type.(*arrow.StructType)
		if !ok {
			if prefix != "" {
				f.Name = names.take(prefix + "_" + f.Name)
			}
			emit(flatColumn{field: f, path: append([]int(nil), path...), node: n})
			return
		}
		var kids []*copybook.Node
		if n != nil {
			for _, c := range n.Children {
				if !c.Drop {
					kids = append(kids, c)
				}
			}
		}
		name := f.Name
		if prefix != "" {
			name = prefix + "_" + f.Name
		}
		for i, c := range st.Fields() {
			walk(name, c, append(path, i), nodeAt(kids, i))
		}
	}
	for i, f := range fields {
		walk("", f, []int{i}, nodeAt(nodes, i))
	}
}

// flattener turns a batch in the decoded (struct) shape into the written one.
type flattener struct {
	out   *arrow.Schema
	paths [][]int
}

// newFlattener returns the flattener for a decoded schema and the fields of
// the schema it writes, with rename applied to the written names. A nil
// flattener (flattening off) writes batches as they are.
func newFlattener(fields []arrow.Field, rename map[string]string) (*flattener, []arrow.Field, error) {
	fl := &flattener{}
	var out []arrow.Field
	flattenFields(fields, nil, func(c flatColumn) {
		// The decoded struct carries no field ids (they are stamped on the
		// written schema), and a renamed column is named by the caller.
		if target, ok := rename[c.field.Name]; ok {
			c.field.Name = target
		}
		out = append(out, c.field)
		fl.paths = append(fl.paths, c.path)
	})
	seen := map[string]bool{}
	for _, f := range out {
		if seen[f.Name] {
			return nil, nil, fmt.Errorf("parquetw: two columns would both be written as %q", f.Name)
		}
		seen[f.Name] = true
	}
	return fl, out, nil
}

// apply returns rec in the written shape. The caller releases the result.
func (fl *flattener) apply(rec arrow.Record) arrow.Record {
	if fl == nil {
		rec.Retain()
		return rec
	}
	cols := make([]arrow.Array, len(fl.paths))
	for i, path := range fl.paths {
		cols[i] = leaf(rec.Column(path[0]), path[1:])
	}
	out := array.NewRecord(fl.out, cols, rec.NumRows())
	for _, c := range cols {
		c.Release()
	}
	return out
}

// leaf follows path down from a struct array to one of its leaves. A row on
// which any struct on the way is null is null in the result. The caller
// releases the result.
func leaf(a arrow.Array, path []int) arrow.Array {
	a.Retain()
	for _, i := range path {
		st := a.(*array.Struct)
		child := st.Field(i)
		next := child
		if st.NullN() > 0 {
			next = withNullsOf(child, st)
		} else {
			child.Retain()
		}
		a.Release()
		a = next
	}
	return a
}

// withNullsOf returns child with parent's nulls added to its own. Only the
// validity bitmap is new; the values are child's own buffers.
func withNullsOf(child, parent arrow.Array) arrow.Array {
	d := child.Data()
	n, off := d.Len(), d.Offset()
	bm := memory.NewResizableBuffer(memory.DefaultAllocator)
	bm.Resize(int(bitutil.BytesForBits(int64(off + n))))
	bits := bm.Bytes()
	for i := 0; i < n; i++ {
		bitutil.SetBitTo(bits, off+i, parent.IsValid(i) && child.IsValid(i))
	}
	bufs := append([]*memory.Buffer{bm}, d.Buffers()[1:]...)
	nd := array.NewData(d.DataType(), n, bufs, d.Children(), array.UnknownNullCount, off)
	bm.Release()
	defer nd.Release()
	return array.MakeFromData(nd)
}
