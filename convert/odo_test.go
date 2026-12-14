package convert

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"math/big"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/linkedin/goavro/v2"

	"github.com/xogtatech/mainframeconv/config"
)

// OCCURS DEPENDING ON through every output format. Parquet resolved ODO per
// record; Avro, CSV, JSON and JSONL decode through canon.DecodeOneRecord, which
// laid ODO tables out at their maximum, so every record with a shorter table
// failed with `field "X" out of bounds`. Each format must now read the same
// rows, and those rows must be the ones the counters describe.

var odoFormats = []string{"parquet", "avro", "csv", "json", "jsonl"}

// odoTrailerCopybook has a table that may be empty, then a group whose offset
// moves with the table's size.
const odoTrailerCopybook = `
       01  R.
           05  CNT     PIC 9(2).
           05  ITEM    OCCURS 0 TO 3 TIMES DEPENDING ON CNT.
               10  CODE  PIC X(2).
               10  QTY   PIC 9(3) COMP-3.
           05  TRAILER.
               10  TAG   PIC X(3).
               10  AMT   PIC S9(3)V99 COMP-3.
`

// odoTrailerRecord is one record with n table entries (codes AA, BB, CC; qty
// 1, 2, 3) and the trailer "END", -123.45 after them.
func odoTrailerRecord(n int) []byte {
	rec := []byte{0xF0, 0xF0 + byte(n)}
	for k := 0; k < n; k++ {
		rec = append(rec, 0xC1+byte(k), 0xC1+byte(k), 0x00, byte(k+1)<<4|0x0F)
	}
	return append(rec, 0xC5, 0xD5, 0xC4, 0x12, 0x34, 0x5D)
}

// rdw frames records as a V file: a 4-byte RDW holding the payload length.
func rdw(recs ...[]byte) []byte {
	var out []byte
	for _, r := range recs {
		var h [4]byte
		binary.BigEndian.PutUint16(h[:2], uint16(len(r)+4))
		out = append(out, h[:]...)
		out = append(out, r...)
	}
	return out
}

func odoConfig(format string) config.Config {
	cfg := config.Default()
	cfg.OutputFormat = format
	cfg.RecordFormat = config.FormatRDW
	cfg.CSVFlattenNested = true // the table is an array; CSV carries it as JSON
	return cfg
}

// convertODO runs one conversion and returns its rows normalised so that the
// five formats compare equal: unions unwrapped, CSV's JSON cells parsed, and
// every number (an Avro decimal, a Parquet int32, a JSON string decimal) as
// its exact rational value.
func convertODO(t *testing.T, cpy string, data []byte, format string) []any {
	t.Helper()
	var out bytes.Buffer
	if _, err := RunWithConfig(cpy, bytes.NewReader(data), &out, odoConfig(format)); err != nil {
		t.Fatalf("%s: %v", format, err)
	}
	var rows []any
	switch format {
	case "json":
		rows = decodeJSON(t, out.Bytes()).([]any)
	case "jsonl":
		for _, line := range strings.Split(strings.TrimSpace(out.String()), "\n") {
			rows = append(rows, decodeJSON(t, []byte(line)))
		}
	case "csv":
		recs, err := csv.NewReader(&out).ReadAll()
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range recs[1:] {
			row := map[string]any{}
			for i, cell := range r {
				var v any = cell
				if strings.HasPrefix(cell, "[") || strings.HasPrefix(cell, "{") {
					v = decodeJSON(t, []byte(cell))
				}
				row[recs[0][i]] = v
			}
			rows = append(rows, row)
		}
	case "avro":
		r, err := goavro.NewOCFReader(&out)
		if err != nil {
			t.Fatal(err)
		}
		var schema any
		if err := json.Unmarshal([]byte(r.Codec().Schema()), &schema); err != nil {
			t.Fatal(err)
		}
		collectAvroRecords(schema)
		for r.Scan() {
			v, err := r.Read()
			if err != nil {
				t.Fatal(err)
			}
			rows = append(rows, v)
		}
		if err := r.Err(); err != nil {
			t.Fatal(err)
		}
	case "parquet":
		pr, err := file.NewParquetReader(bytes.NewReader(out.Bytes()))
		if err != nil {
			t.Fatal(err)
		}
		fr, err := pqarrow.NewFileReader(pr, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
		if err != nil {
			t.Fatal(err)
		}
		tbl, err := fr.ReadTable(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		defer tbl.Release()
		tr := array.NewTableReader(tbl, -1)
		defer tr.Release()
		for tr.Next() {
			var js bytes.Buffer
			if err := array.RecordToJSON(tr.Record(), &js); err != nil {
				t.Fatal(err)
			}
			for _, line := range strings.Split(strings.TrimSpace(js.String()), "\n") {
				rows = append(rows, decodeJSON(t, []byte(line)))
			}
		}
	}
	for i := range rows {
		rows[i] = normODO(rows[i])
	}
	return rows
}

func decodeJSON(t *testing.T, b []byte) any {
	t.Helper()
	d := json.NewDecoder(bytes.NewReader(b))
	d.UseNumber()
	var v any
	if err := d.Decode(&v); err != nil {
		t.Fatalf("%v: %s", err, b)
	}
	return v
}

// avroBranches holds the names goavro uses as union keys when the rows came
// from Avro: the primitive and logical types and every record type the schema
// declares. Other formats never produce a map keyed by one of them here.
var avroBranches = map[string]bool{
	"string": true, "int": true, "long": true, "float": true, "double": true,
	"boolean": true, "bytes": true, "bytes.decimal": true, "array": true,
}

// collectAvroRecords adds every record type the schema declares to
// avroBranches.
func collectAvroRecords(v any) {
	switch x := v.(type) {
	case map[string]any:
		if x["type"] == "record" {
			if name, ok := x["name"].(string); ok {
				avroBranches[name] = true
				if ns, ok := x["namespace"].(string); ok && ns != "" {
					avroBranches[ns+"."+name] = true
				}
			}
		}
		for _, inner := range x {
			collectAvroRecords(inner)
		}
	case []any:
		for _, inner := range x {
			collectAvroRecords(inner)
		}
	}
}

// normODO makes one format's value comparable with another's. A string is
// left alone unless it is a number (canon renders decimals as strings), so
// these fixtures use no digit-only text fields.
func normODO(v any) any {
	switch x := v.(type) {
	case map[string]any:
		// goavro's union: a single-key map naming the branch type.
		if len(x) == 1 {
			for k, inner := range x {
				if avroBranches[k] {
					return normODO(inner)
				}
			}
		}
		m := make(map[string]any, len(x))
		for k, inner := range x {
			m[k] = normODO(inner)
		}
		return m
	case []any:
		out := make([]any, len(x))
		for i := range x {
			out[i] = normODO(x[i])
		}
		return out
	case *big.Rat:
		return x.RatString()
	case json.Number:
		return ratString(string(x))
	case string:
		if r, ok := new(big.Rat).SetString(x); ok {
			return r.RatString()
		}
		return x
	case nil:
		return nil
	default:
		return ratString(fmt.Sprint(x))
	}
}

func ratString(s string) any {
	if r, ok := new(big.Rat).SetString(s); ok {
		return r.RatString()
	}
	return s
}

// agreeODO converts data to every format and requires identical rows.
func agreeODO(t *testing.T, cpy string, data []byte) []any {
	t.Helper()
	want := convertODO(t, cpy, data, "parquet")
	for _, f := range odoFormats[1:] {
		got := convertODO(t, cpy, data, f)
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s disagrees with parquet:\n %s  %v\n parquet %v", f, f, got, want)
		}
	}
	return want
}

func TestODOFixtureEveryFormat(t *testing.T) {
	cpy, err := os.ReadFile("testdata/odo.cpy")
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile("testdata/odo.dat")
	if err != nil {
		t.Fatal(err)
	}
	rows := agreeODO(t, string(cpy), data)
	// gomainframe's testdata/odo.expected.json, normalised.
	want := []any{
		map[string]any{"odo_count": "2", "odo_item": []any{
			map[string]any{"odo_code": "AAA", "odo_qty": "10"},
			map[string]any{"odo_code": "BBB", "odo_qty": "20"},
		}},
		map[string]any{"odo_count": "3", "odo_item": []any{
			map[string]any{"odo_code": "CCC", "odo_qty": "1"},
			map[string]any{"odo_code": "DDD", "odo_qty": "2"},
			map[string]any{"odo_code": "EEE", "odo_qty": "3"},
		}},
		map[string]any{"odo_count": "1", "odo_item": []any{
			map[string]any{"odo_code": "ZZZ", "odo_qty": "9999"},
		}},
	}
	if !reflect.DeepEqual(rows, want) {
		t.Errorf("rows:\n got  %v\n want %v", rows, want)
	}
}

// A counter of 0, the maximum, and one in between, each followed by a group
// whose offset depends on the table's size.
func TestODOEmptyMaxAndTrailingGroup(t *testing.T) {
	counts := []int{0, 3, 1}
	var recs [][]byte
	for _, n := range counts {
		recs = append(recs, odoTrailerRecord(n))
	}
	rows := agreeODO(t, odoTrailerCopybook, rdw(recs...))
	if len(rows) != len(counts) {
		t.Fatalf("%d rows, want %d", len(rows), len(counts))
	}
	codes := []string{"AA", "BB", "CC"}
	for i, n := range counts {
		row := rows[i].(map[string]any)
		items, ok := row["item"].([]any)
		if !ok {
			t.Errorf("record %d: item is %T, want a list", i+1, row["item"])
			continue
		}
		if len(items) != n {
			t.Errorf("record %d: %d items, want %d", i+1, len(items), n)
			continue
		}
		for k, it := range items {
			m := it.(map[string]any)
			if m["code"] != codes[k] || m["qty"] != fmt.Sprint(k+1) {
				t.Errorf("record %d item %d: %v", i+1, k, m)
			}
		}
		tr, _ := row["trailer"].(map[string]any)
		if tr["tag"] != "END" || tr["amt"] != "-2469/20" { // -123.45
			t.Errorf("record %d: trailer read at the wrong offset: %v", i+1, tr)
		}
	}
}

// A counter above the table's maximum fails the conversion with an error that
// names the record and the table, in every format, without a panic.
func TestODOCounterOverMaximum(t *testing.T) {
	bad := odoTrailerRecord(3)
	bad[1] = 0xF4 // CNT = 4, maximum 3
	data := rdw(odoTrailerRecord(1), bad)
	for _, f := range odoFormats {
		t.Run(f, func(t *testing.T) {
			var out bytes.Buffer
			_, err := RunWithConfig(odoTrailerCopybook, bytes.NewReader(data), &out, odoConfig(f))
			if err == nil {
				t.Fatal("a counter above the maximum was accepted")
			}
			for _, want := range []string{"record 2", `"ITEM"`, "exceeds maximum 3"} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error %q does not mention %s", err, want)
				}
			}
		})
	}
}
