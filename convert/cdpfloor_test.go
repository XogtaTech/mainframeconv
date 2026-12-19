package convert

import (
	"bytes"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"

	"github.com/xogtatech/mainframeconv/config"
	"github.com/xogtatech/mainframeconv/parquetw"
)

// A record with a group, a group inside it, a group that OCCURS, and a
// top-level item whose name is the path of one of the group's leaves.
const groupCopybook = `
       01  REC.
           05  CUST-ID          PIC 9(4).
           05  CUST-ADDR.
               10  CITY         PIC X(4).
               10  POST.
                   15  ZIP      PIC 9(5).
           05  AMOUNTS OCCURS 2 TIMES.
               10  AMT          PIC S9(3)V99 COMP-3.
           05  CUST-ADDR-CITY   PIC X(2).
`

// ebc encodes digits, capital letters and spaces in EBCDIC (cp037).
func ebc(s string) []byte {
	out := make([]byte, 0, len(s))
	for _, c := range []byte(s) {
		switch {
		case c >= '0' && c <= '9':
			out = append(out, 0xF0|(c-'0'))
		case c >= 'A' && c <= 'I':
			out = append(out, 0xC1+(c-'A'))
		case c >= 'J' && c <= 'R':
			out = append(out, 0xD1+(c-'J'))
		case c >= 'S' && c <= 'Z':
			out = append(out, 0xE2+(c-'S'))
		default:
			out = append(out, 0x40)
		}
	}
	return out
}

// groupData is two records: ids 7 and 42, in LEED and YORK.
func groupData() []byte {
	var b []byte
	for _, r := range []struct {
		id, city, zip, short string
		amts                 [2][3]byte
	}{
		{"0007", "LEED", "12345", "LS", [2][3]byte{{0x12, 0x34, 0x5C}, {0x00, 0x10, 0x0D}}},
		{"0042", "YORK", "54321", "YO", [2][3]byte{{0x99, 0x99, 0x9C}, {0x00, 0x00, 0x0C}}},
	} {
		b = append(b, ebc(r.id)...)
		b = append(b, ebc(r.city)...)
		b = append(b, ebc(r.zip)...)
		b = append(b, r.amts[0][:]...)
		b = append(b, r.amts[1][:]...)
		b = append(b, ebc(r.short)...)
	}
	return b
}

func convertGroups(t *testing.T, mut func(*config.Config)) []byte {
	t.Helper()
	cfg := config.Default()
	if mut != nil {
		mut(&cfg)
	}
	var out bytes.Buffer
	n, err := RunWithConfig(groupCopybook, bytes.NewReader(groupData()), &out, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if n != 2 {
		t.Fatalf("converted %d records, want 2", n)
	}
	return out.Bytes()
}

// Every Parquet file this converter writes must be one the readers of
// Cloudera CDP 7.1.9 accept: Impala 4.0 refuses a footer that says format
// version 2 before it reads a page, and Hive 3.1 (Parquet 1.10) reads v1 data
// pages. Snappy is what the CDP engines are configured for out of the box.
// Both decode paths, with and without flattened groups.
func TestAWrittenFileIsOneCDPReads(t *testing.T) {
	for _, fast := range []bool{false, true} {
		for _, flatten := range []bool{false, true} {
			t.Run(fmt.Sprintf("fast=%v,flatten=%v", fast, flatten), func(t *testing.T) {
				b := convertGroups(t, func(c *config.Config) {
					c.FastPath, c.FlattenGroups = fast, flatten
				})
				r, err := file.NewParquetReader(bytes.NewReader(b))
				if err != nil {
					t.Fatal(err)
				}
				defer r.Close()
				md := r.MetaData()
				if v := md.Version(); v != parquet.V1_0 {
					t.Errorf("footer format version %v; Impala 4.0 reads only 1.0", v)
				}
				for g := 0; g < r.NumRowGroups(); g++ {
					rg := r.RowGroup(g)
					for i := 0; i < md.Schema.NumColumns(); i++ {
						cc, err := md.RowGroup(g).ColumnChunk(i)
						if err != nil {
							t.Fatal(err)
						}
						if cc.Compression() != compress.Codecs.Snappy {
							t.Errorf("column %s is %v, want SNAPPY", md.Schema.Column(i).Path(), cc.Compression())
						}
						pr, err := rg.GetColumnPageReader(i)
						if err != nil {
							t.Fatal(err)
						}
						for pr.Next() {
							if _, v2 := pr.Page().(*file.DataPageV2); v2 {
								t.Errorf("column %s has a v2 data page", md.Schema.Column(i).Path())
							}
						}
						if err := pr.Err(); err != nil {
							t.Fatal(err)
						}
					}
				}
			})
		}
	}
}

func topNames(s *arrow.Schema) []string {
	var out []string
	for _, f := range s.Fields() {
		out = append(out, f.Name)
	}
	return out
}

// flatten_groups writes a group's leaves as top-level columns named by their
// path. The column a copybook names at the top level keeps its name; the
// group's leaf that would collide with it takes the suffix. A group that
// OCCURS stays a list. parquetw.Columns, which is what a manifest is built
// from, names exactly the columns the file holds.
func TestFlattenGroups(t *testing.T) {
	want := []string{"cust_id", "cust_addr_city2", "cust_addr_post_zip", "amounts", "cust_addr_city"}
	for _, fast := range []bool{false, true} {
		t.Run(fmt.Sprintf("fast=%v", fast), func(t *testing.T) {
			b := convertGroups(t, func(c *config.Config) { c.FastPath, c.FlattenGroups = fast, true })
			tbl := readTable(t, b)
			defer tbl.Release()
			if got := topNames(tbl.Schema()); !reflect.DeepEqual(got, want) {
				t.Fatalf("columns %v, want %v", got, want)
			}
			if _, ok := tbl.Schema().Field(3).Type.(*arrow.ListType); !ok {
				t.Errorf("amounts is %v, want a list", tbl.Schema().Field(3).Type)
			}
			col := func(i int) arrow.Array { return tbl.Column(i).Data().Chunk(0) }
			if got := col(1).(*array.String).Value(1); got != "YORK" {
				t.Errorf("cust_addr_city2[1] = %q, want YORK", got)
			}
			if got := col(2).(*array.Int32).Value(0); got != 12345 {
				t.Errorf("cust_addr_post_zip[0] = %d, want 12345", got)
			}
			if got := col(4).(*array.String).Value(0); got != "LS" {
				t.Errorf("cust_addr_city[0] = %q, want LS", got)
			}

			cfg := config.Default()
			cfg.FlattenGroups = true
			root, err := parseSchema(groupCopybook, cfg)
			if err != nil {
				t.Fatal(err)
			}
			prepareTree(root, cfg)
			var listed []string
			for _, c := range parquetw.Columns(root, behaviourFor(cfg)) {
				listed = append(listed, c.Name)
			}
			if !reflect.DeepEqual(listed, want) {
				t.Errorf("Columns lists %v, the file holds %v", listed, want)
			}
		})
	}
}

// With flatten_groups a rename and a drop name the column as written, which
// for a group's leaf is its path.
func TestFlattenGroupsRenameAndDrop(t *testing.T) {
	b := convertGroups(t, func(c *config.Config) {
		c.FlattenGroups = true
		c.Rename = map[string]string{"cust_addr_post_zip": "postcode"}
		c.Drop = []string{"cust_addr_city2"}
	})
	tbl := readTable(t, b)
	defer tbl.Release()
	want := []string{"cust_id", "postcode", "amounts", "cust_addr_city"}
	if got := topNames(tbl.Schema()); !reflect.DeepEqual(got, want) {
		t.Fatalf("columns %v, want %v", got, want)
	}
}

// Flattening is Parquet's: the other formats are refused rather than written
// nested under an option that says otherwise.
func TestFlattenGroupsIsParquetOnly(t *testing.T) {
	cfg := config.Default()
	cfg.FlattenGroups = true
	cfg.OutputFormat = "jsonl"
	_, err := RunWithConfig(groupCopybook, bytes.NewReader(groupData()), &bytes.Buffer{}, cfg)
	if err == nil || !strings.Contains(err.Error(), "flatten_groups") {
		t.Fatalf("err = %v, want flatten_groups refused for jsonl", err)
	}
}
