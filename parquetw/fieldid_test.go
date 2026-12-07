package parquetw

import (
	"bytes"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/xogtatech/gomainframe/encoding"
)

// The one that matters: the id has to reach the Parquet schema itself, not just
// the Arrow metadata alongside it.
//
// An Iceberg reader looks at the Parquet schema element's field_id. Checking
// the Arrow schema after a round trip would not prove that — arrow-go stores
// its own copy of the schema in the file's key-value metadata, so a field id
// could survive an Arrow read back while being absent from the place every
// other engine looks.
func TestFieldIDsReachTheParquetSchema(t *testing.T) {
	root := buildRoot(t, `      01  T-REC.
          05  T-ID    PIC 9(3).
          05  T-NAME  PIC X(4).
`)
	rec := []byte{0xF1, 0xF2, 0xF3, 0xC1, 0xC2, 0x40, 0x40}

	dec, err := encoding.NewDecoderWithPolicy("cp037", encoding.TrimRight)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		on   bool
		want []int32
	}{
		{"stamped", true, []int32{1, 2}},
		// Off by default, and -1 is how the Parquet library spells "absent".
		{"not stamped", false, []int32{-1, -1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			w, err := NewWriter(&buf, root, dec, compress.Codecs.Snappy, 8192,
				Behaviour{IcebergFieldIDs: tc.on})
			if err != nil {
				t.Fatalf("NewWriter: %v", err)
			}
			if err := w.WriteRecord(rec); err != nil {
				t.Fatalf("WriteRecord: %v", err)
			}
			if err := w.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			rdr, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()))
			if err != nil {
				t.Fatalf("parquet reader: %v", err)
			}
			defer rdr.Close()

			sch := rdr.MetaData().Schema
			if sch.NumColumns() != len(tc.want) {
				t.Fatalf("columns: got %d want %d", sch.NumColumns(), len(tc.want))
			}
			for i, want := range tc.want {
				got := sch.Column(i).SchemaNode().FieldID()
				if got != want {
					t.Errorf("column %d (%s): field_id %d, want %d",
						i, sch.Column(i).Name(), got, want)
				}
			}
		})
	}
}

func idOf(t *testing.T, f arrow.Field) string {
	t.Helper()
	v, ok := f.Metadata.GetValue("PARQUET:field_id")
	if !ok {
		t.Fatalf("field %q carries no field id", f.Name)
	}
	return v
}

// Flat schemas are the ordinary case: numbered from 1, in written order.
func TestAssignFieldIDsFlat(t *testing.T) {
	in := []arrow.Field{
		{Name: "cust_id", Type: arrow.PrimitiveTypes.Int32},
		{Name: "cust_name", Type: arrow.BinaryTypes.String},
		{Name: "card_number", Type: arrow.BinaryTypes.String},
	}
	got := AssignFieldIDs(in)
	for i, want := range []string{"1", "2", "3"} {
		if id := idOf(t, got[i]); id != want {
			t.Errorf("%s: id %s, want %s", got[i].Name, id, want)
		}
	}
}

// A struct's members and a list's element are schema fields in Iceberg, so they
// need IDs too — a nested column left unnumbered puts the reader straight back
// on the name-mapping fallback this exists to avoid.
func TestAssignFieldIDsDescendsIntoNesting(t *testing.T) {
	inner := arrow.StructOf(
		arrow.Field{Name: "line1", Type: arrow.BinaryTypes.String},
		arrow.Field{Name: "line2", Type: arrow.BinaryTypes.String},
	)
	in := []arrow.Field{
		{Name: "cust_id", Type: arrow.PrimitiveTypes.Int32},          // 1
		{Name: "address", Type: inner},                               // 2, members 3 and 4
		{Name: "tags", Type: arrow.ListOf(arrow.BinaryTypes.String)}, // 5, element 6
	}
	got := AssignFieldIDs(in)

	if id := idOf(t, got[0]); id != "1" {
		t.Errorf("cust_id id %s, want 1", id)
	}
	if id := idOf(t, got[1]); id != "2" {
		t.Errorf("address id %s, want 2", id)
	}
	st, ok := got[1].Type.(*arrow.StructType)
	if !ok {
		t.Fatalf("address is %T, want struct", got[1].Type)
	}
	for i, want := range []string{"3", "4"} {
		if id := idOf(t, st.Field(i)); id != want {
			t.Errorf("address.%s id %s, want %s", st.Field(i).Name, id, want)
		}
	}
	if id := idOf(t, got[2]); id != "5" {
		t.Errorf("tags id %s, want 5", id)
	}
	lt, ok := got[2].Type.(*arrow.ListType)
	if !ok {
		t.Fatalf("tags is %T, want list", got[2].Type)
	}
	if id := idOf(t, lt.ElemField()); id != "6" {
		t.Errorf("tags element id %s, want 6", id)
	}
}

// Re-stamping must replace, not append. Two field_id entries on one field is a
// file whose schema says two different things.
func TestAssignFieldIDsReplacesExisting(t *testing.T) {
	f := arrow.Field{
		Name:     "cust_id",
		Type:     arrow.PrimitiveTypes.Int32,
		Metadata: arrow.NewMetadata([]string{"PARQUET:field_id", "other"}, []string{"99", "keep"}),
	}
	got := AssignFieldIDs([]arrow.Field{f})[0]
	if id := idOf(t, got); id != "1" {
		t.Errorf("id %s, want 1", id)
	}
	n := 0
	for i := 0; i < got.Metadata.Len(); i++ {
		if got.Metadata.Keys()[i] == "PARQUET:field_id" {
			n++
		}
	}
	if n != 1 {
		t.Errorf("field carries %d field_id entries, want 1", n)
	}
	if v, ok := got.Metadata.GetValue("other"); !ok || v != "keep" {
		t.Errorf("unrelated metadata lost: %v %q", ok, v)
	}
}
