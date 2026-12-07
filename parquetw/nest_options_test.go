package parquetw

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/xogtatech/gomainframe/encoding"
)

// nest_children used to drop AddColumns and IcebergFieldIDs without a word:
// the file had no constant columns and no field IDs. Both now apply to nested
// output the way they do to flat output.
func TestNestHonoursAddColumnsAndFieldIDs(t *testing.T) {
	root := buildRoot(t, `      01  NS-REC.
          05  NS-TYPE  PIC X.
          05  NS-VAL   PIC X(3).
`)
	dec, err := encoding.NewDecoderWithPolicy("cp037", encoding.TrimRight)
	if err != nil {
		t.Fatal(err)
	}
	// R AAA, C BBB, C CCC, R DDD, C EEE
	recs := [][]byte{
		{0xD9, 0xC1, 0xC1, 0xC1}, {0xC3, 0xC2, 0xC2, 0xC2}, {0xC3, 0xC3, 0xC3, 0xC3},
		{0xD9, 0xC4, 0xC4, 0xC4}, {0xC3, 0xC5, 0xC5, 0xC5},
	}
	for _, tc := range []struct {
		mode string
		ids  bool
	}{{"struct", false}, {"struct", true}, {"json", true}} {
		mode := tc.mode
		t.Run(fmt.Sprintf("%s/ids=%v", mode, tc.ids), func(t *testing.T) {
			var buf bytes.Buffer
			w, err := NewWriter(&buf, root, dec, compress.Codecs.Snappy, 8192, Behaviour{
				NestChildren: true, NestMode: mode, SegmentField: "NS-TYPE", SegmentIdLevel0: "R",
				GenerateRecordId: true,
				AddColumns:       []AddedColumn{{Name: "src", Value: "HOST1"}, {Name: "batch_no", Type: "long", Value: "7"}},
				IcebergFieldIDs:  tc.ids,
			})
			if tc.ids && mode == "struct" && !groupFieldIDsReachParquet() {
				// This arrow-go would drop the IDs of the children list and
				// its element: refused, naming the column, not written short.
				if err == nil || !strings.Contains(err.Error(), `"children"`) {
					t.Fatalf("err = %v, want the refusal naming children", err)
				}
				t.Log("linked arrow-go predates group field IDs: refusal checked")
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			for _, r := range recs {
				if err := w.WriteRecord(r); err != nil {
					t.Fatal(err)
				}
			}
			if err := w.Close(); err != nil {
				t.Fatal(err)
			}

			rdr, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()))
			if err != nil {
				t.Fatal(err)
			}
			// Every node below the root, group or leaf, carries an ID, and no
			// two share one.
			seen := map[int32]string{}
			var walk func(n schema.Node, path string)
			walk = func(n schema.Node, path string) {
				id := n.FieldID()
				if !tc.ids {
					if id != -1 {
						t.Errorf("%s: field id %d without IcebergFieldIDs", path, id)
					}
				} else if id <= 0 {
					t.Errorf("%s: no field id (%d)", path, id)
				} else if prev, dup := seen[id]; dup {
					t.Errorf("%s: field id %d already used by %s", path, id, prev)
				}
				seen[id] = path
				g, ok := n.(*schema.GroupNode)
				if !ok {
					return
				}
				if _, isList := g.LogicalType().(schema.ListLogicalType); isList {
					// The repeated middle group of the three-level LIST is
					// structure, not a field: Iceberg numbers the list and its
					// element, which is that group's child.
					mid := g.Field(0).(*schema.GroupNode)
					walk(mid.Field(0), path+".element")
					return
				}
				for i := 0; i < g.NumFields(); i++ {
					walk(g.Field(i), path+"."+g.Field(i).Name())
				}
			}
			top := rdr.MetaData().Schema.Root()
			var names []string
			for i := 0; i < top.NumFields(); i++ {
				names = append(names, top.Field(i).Name())
				walk(top.Field(i), top.Field(i).Name())
			}
			children := "children"
			if mode == "json" {
				children = "children_json"
			}
			want := fmt.Sprint([]string{"ns_type", "ns_val", children, "record_id", "src", "batch_no"})
			if got := fmt.Sprint(names); got != want {
				t.Fatalf("columns %s, want %s", got, want)
			}
			if tc.ids && mode == "struct" && len(seen) != 9 { // 6 top + list element + its 2 members
				t.Errorf("only %d ids for the nested schema", len(seen))
			}

			fr, err := pqarrow.NewFileReader(rdr, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
			if err != nil {
				t.Fatal(err)
			}
			tbl, err := fr.ReadTable(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			defer tbl.Release()
			if tbl.NumRows() != 2 {
				t.Fatalf("%d rows, want 2 (one per root)", tbl.NumRows())
			}
			col := func(name string) string {
				for i := 0; i < int(tbl.NumCols()); i++ {
					if tbl.Column(i).Name() == name {
						return tbl.Column(i).Data().Chunk(0).String()
					}
				}
				t.Fatalf("no column %s", name)
				return ""
			}
			if got := col("src"); got != `["HOST1" "HOST1"]` {
				t.Errorf("src = %s", got)
			}
			if got := col("batch_no"); got != "[7 7]" {
				t.Errorf("batch_no = %s", got)
			}
			if got := col("ns_val"); got != `["AAA" "DDD"]` {
				t.Errorf("ns_val = %s", got)
			}
		})
	}
}

// The same rule on the flat writer: an OCCURS group is a list of structs, and
// its IDs either all reach the Parquet schema or the run is refused.
func TestFieldIDsOnOccursAreCompleteOrRefused(t *testing.T) {
	root := buildRoot(t, `      01  R.
          05  A  PIC X.
          05  G  OCCURS 2 TIMES.
              10  B PIC X.
              10  C PIC X.
`)
	dec, err := encoding.NewDecoderWithPolicy("cp037", encoding.TrimRight)
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	w, err := NewWriter(&buf, root, dec, compress.Codecs.Snappy, 8192, Behaviour{IcebergFieldIDs: true})
	if !groupFieldIDsReachParquet() {
		if err == nil || !strings.Contains(err.Error(), `"g"`) {
			t.Fatalf("err = %v, want the refusal naming g", err)
		}
		return
	}
	if err != nil {
		t.Fatal(err)
	}
	if err := w.WriteRecord([]byte{0xC1, 0xC2, 0xC3, 0xC4, 0xC5}); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	rdr, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	g := rdr.MetaData().Schema.Root().Field(1).(*schema.GroupNode)
	elem := g.Field(0).(*schema.GroupNode).Field(0).(*schema.GroupNode)
	got := []int32{g.FieldID(), elem.FieldID(), elem.Field(0).FieldID(), elem.Field(1).FieldID()}
	if fmt.Sprint(got) != "[2 3 4 5]" {
		t.Errorf("g, element, b, c ids %v, want [2 3 4 5]", got)
	}
}
