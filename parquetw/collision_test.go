package parquetw

import (
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"

	"github.com/xogtatech/gomainframe/copybook"
)

// colNames lists the top-level column names of a schema.
func colNames(s *arrow.Schema) []string {
	out := make([]string, 0, len(s.Fields()))
	for _, f := range s.Fields() {
		out = append(out, f.Name)
	}
	return out
}

func sameNames(got, want []string) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range got {
		if got[i] != want[i] {
			return false
		}
	}
	return true
}

// Sibling names that survive sanitize() as the same string. COBOL permits all
// of these. Parquet does not reject duplicate column names, so before this the
// file was written happily and the ambiguity landed on whoever read it.
func TestSiblingColumnNamesAreMadeUnique(t *testing.T) {
	cases := []struct {
		name string
		src  string
		want []string
	}{
		{
			"fillers",
			"      01  R.\n          05  A       PIC X(2).\n          05  FILLER  PIC X(2).\n          05  FILLER  PIC X(2).\n",
			[]string{"a", "filler", "filler2"},
		},
		{
			"identical",
			"      01  R.\n          05  AMT  PIC 9(4).\n          05  AMT  PIC 9(4).\n",
			[]string{"amt", "amt2"},
		},
		{
			// Distinct COBOL names colliding only because sanitize maps the
			// hyphen to an underscore. No upstream pass renames these.
			"hyphen-vs-underscore",
			"      01  R.\n          05  CUST-ID  PIC 9(4).\n          05  CUST_ID  PIC 9(4).\n",
			[]string{"cust_id", "cust_id2"},
		},
		{
			"three-way",
			"      01  R.\n          05  X-Y  PIC X(2).\n          05  X_Y  PIC X(2).\n          05  x-y  PIC X(2).\n",
			[]string{"x_y", "x_y2", "x_y3"},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			root := buildRoot(t, c.src)
			got := colNames(BuildSchema(root, false, false))
			if !sameNames(got, c.want) {
				t.Errorf("got %v, want %v", got, c.want)
			}
		})
	}
}

// Uniqueness is per struct, so the same name in two different groups is left
// alone. Suffixing across groups would rename columns of a legal copybook.
func TestColumnNamesAreScopedPerStruct(t *testing.T) {
	root := buildRoot(t, `      01  R.
          05  G1.
              10  CODE  PIC X(2).
              10  AMT   PIC 9(3).
          05  G2.
              10  CODE  PIC X(2).
              10  AMT   PIC 9(3).
`)
	s := BuildSchema(root, false, false)
	if got, want := colNames(s), []string{"g1", "g2"}; !sameNames(got, want) {
		t.Fatalf("top level: got %v, want %v", got, want)
	}
	for i, f := range s.Fields() {
		st, ok := f.Type.(*arrow.StructType)
		if !ok {
			t.Fatalf("field %d is %T, want a struct", i, f.Type)
		}
		var inner []string
		for _, sf := range st.Fields() {
			inner = append(inner, sf.Name)
		}
		if want := []string{"code", "amt"}; !sameNames(inner, want) {
			t.Errorf("group %d: got %v, want %v", i, inner, want)
		}
	}
}

// The end-to-end proof: two colliding fields go in as distinct bytes and come
// back out of a real Parquet file as distinct columns holding their own values.
// Values are placed by builder position, so the rename cannot misdirect one.
func TestCollidingColumnsRoundTrip(t *testing.T) {
	root := buildRoot(t, "      01  COLL-REC.\n"+
		"          05  CUST-ID  PIC 9(4).\n"+
		"          05  CUST_ID  PIC 9(4).\n")
	// "1234" then "5678" in EBCDIC zoned digits.
	rec := []byte{0xF1, 0xF2, 0xF3, 0xF4, 0xF5, 0xF6, 0xF7, 0xF8}
	tbl := writeAndRead(t, root, Behaviour{}, rec)
	defer tbl.Release()

	if got, want := colNames(tbl.Schema()), []string{"cust_id", "cust_id2"}; !sameNames(got, want) {
		t.Fatalf("columns: got %v, want %v", got, want)
	}
	if got := chunk(t, tbl, 0).(*array.Int32).Value(0); got != 1234 {
		t.Errorf("cust_id: got %d, want 1234", got)
	}
	if got := chunk(t, tbl, 1).(*array.Int32).Value(0); got != 5678 {
		t.Errorf("cust_id2: got %d, want 5678", got)
	}
}

// A generated column can collide with a real one: a copybook is free to contain
// RECORD-ID while generate_record_id is on. The copybook keeps the name it
// asked for and the generated column takes the suffix, so existing queries
// against the data column do not silently start reading a counter.
func TestGeneratedColumnYieldsToCopybookName(t *testing.T) {
	root := buildRoot(t, "      01  R.\n          05  RECORD-ID  PIC 9(2).\n")
	bhv := Behaviour{GenerateRecordId: true}
	tbl := writeAndRead(t, root, bhv, []byte{0xF0, 0xF7}, []byte{0xF0, 0xF8})
	defer tbl.Release()

	if got, want := colNames(tbl.Schema()), []string{"record_id", "record_id2"}; !sameNames(got, want) {
		t.Fatalf("columns: got %v, want %v", got, want)
	}
	// Column 0 is the copybook's own field: 07 and 08 from the records.
	data := chunk(t, tbl, 0).(*array.Int32)
	if data.Value(0) != 7 || data.Value(1) != 8 {
		t.Errorf("record_id (copybook): got %d, %d; want 7, 8", data.Value(0), data.Value(1))
	}
	// Column 1 is the generated counter.
	gen := chunk(t, tbl, 1).(*array.Int64)
	if gen.Value(0) != 0 || gen.Value(1) != 1 {
		t.Errorf("record_id2 (generated): got %d, %d; want 0, 1", gen.Value(0), gen.Value(1))
	}
}

// A debug column is named after its field, so two colliding fields would
// produce two identically named _debug columns as well.
func TestDebugColumnsAreAlsoMadeUnique(t *testing.T) {
	root := buildRoot(t, "      01  R.\n"+
		"          05  CUST-ID  PIC 9(2).\n"+
		"          05  CUST_ID  PIC 9(2).\n")
	tbl := writeAndRead(t, root, Behaviour{Debug: true},
		[]byte{0xF1, 0xF2, 0xF3, 0xF4})
	defer tbl.Release()

	want := []string{"cust_id", "cust_id2", "cust_id_debug", "cust_id_debug2"}
	if got := colNames(tbl.Schema()); !sameNames(got, want) {
		t.Fatalf("columns: got %v, want %v", got, want)
	}
	if got := chunk(t, tbl, 2).(*array.String).Value(0); got != "f1f2" {
		t.Errorf("cust_id_debug: got %q, want %q", got, "f1f2")
	}
	if got := chunk(t, tbl, 3).(*array.String).Value(0); got != "f3f4" {
		t.Errorf("cust_id_debug2: got %q, want %q", got, "f3f4")
	}
}

// The production copybook must be untouched by all of this: after the filler
// pass that the conversion runs, no column should acquire a suffix.
func TestNoRenamesWithoutCollisions(t *testing.T) {
	root := buildRoot(t, `      01  R.
          05  A-ONE   PIC X(2).
          05  A-TWO   PIC 9(3).
          05  G.
              10  B-ONE  PIC X(2).
              10  B-TWO  PIC 9(3).
`)
	copybook.ResolveFillers(root, false, false)
	s := BuildSchema(root, false, false)
	if got, want := colNames(s), []string{"a_one", "a_two", "g"}; !sameNames(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
}
