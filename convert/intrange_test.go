// SPDX-License-Identifier: Apache-2.0

package convert

import (
	"bytes"
	"strings"
	"testing"

	"github.com/linkedin/goavro/v2"
)

// A COMP-5 item holds its whole storage, so its column is wide enough for
// it; a COMP item holds its PICTURE's digits, and a value past its column
// is refused, never wrapped into another number. Both writers, both paths.
const intRangeCopybook = `       01  R.
           05  N4   PIC 9(9) COMP-5.
           05  N8   PIC 9(18) COMP-5.
           05  S4   PIC S9(9) COMP-5.
           05  C4   PIC 9(9) COMP.
`

func intRangeData(c4 []byte) []byte {
	d := []byte{
		0xFF, 0xFF, 0xFF, 0xFF, // N4: 4,294,967,295
		0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, // N8: 18,446,744,073,709,551,615
		0x80, 0x00, 0x00, 0x00, // S4: -2,147,483,648
	}

	return append(d, c4...)
}

func TestCOMP5ColumnsHoldTheirStorage(t *testing.T) {
	data := intRangeData([]byte{0x3B, 0x9A, 0xC9, 0xFF}) // C4: 999,999,999
	for _, fast := range []bool{false, true} {
		cfg := baseConfig("parquet")
		cfg.FastPath = fast
		var out bytes.Buffer
		if _, err := RunWithConfig(intRangeCopybook, bytes.NewReader(data), &out, cfg); err != nil {
			t.Fatalf("fast=%v: %v", fast, err)
		}
		tbl := readTable(t, out.Bytes())
		want := map[string]struct {
			typ, val string
		}{
			"n4": {"int64", "4294967295"},
			"n8": {"decimal(20, 0)", "18446744073709551615"},
			"s4": {"int32", "-2147483648"},
			"c4": {"int32", "999999999"},
		}
		for i := 0; i < int(tbl.NumCols()); i++ {
			f := tbl.Schema().Field(i)
			w := want[f.Name]
			col := tbl.Column(i).Data().Chunk(0)
			if f.Type.String() != w.typ || col.ValueStr(0) != w.val {
				t.Errorf("fast=%v: %s is %s %s, want %s %s", fast, f.Name, f.Type, col.ValueStr(0), w.typ, w.val)
			}
		}
		tbl.Release()
	}

	var out bytes.Buffer
	if _, err := RunWithConfig(intRangeCopybook, bytes.NewReader(data), &out, baseConfig("avro")); err != nil {
		t.Fatal(err)
	}
	r, err := goavro.NewOCFReader(bytes.NewReader(out.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	if !r.Scan() {
		t.Fatal("no Avro record")
	}
	rec, err := r.Read()
	if err != nil {
		t.Fatal(err)
	}
	m := rec.(map[string]any)
	if v := unionValue(m["n4"]); v != int64(4294967295) {
		t.Errorf("avro n4 = %#v, want the long 4294967295", v)
	}
	if v := unionValue(m["s4"]); v != int32(-2147483648) {
		t.Errorf("avro s4 = %#v, want the int -2147483648", v)
	}
	if v := unionValue(m["n8"]); v == nil {
		t.Error("avro n8 is missing")
	}
}

func TestACOMPValuePastItsColumnIsRefused(t *testing.T) {
	data := intRangeData([]byte{0xC0, 0x00, 0x00, 0x00}) // C4: 3,221,225,472, past PIC 9(9) and int32
	for _, format := range []string{"parquet", "avro"} {
		for _, fast := range []bool{false, true} {
			cfg := baseConfig(format)
			cfg.FastPath = fast
			var out bytes.Buffer
			_, err := RunWithConfig(intRangeCopybook, bytes.NewReader(data), &out, cfg)
			if err == nil || !strings.Contains(err.Error(), "3221225472 does not fit") {
				t.Errorf("%s fast=%v: err = %v, want the value refused", format, fast, err)
			}
		}
	}
}

// Under on_field_error=null the refused value is a null, as any other field
// error is.
func TestACOMPValuePastItsColumnIsNullUnderTheNullPolicy(t *testing.T) {
	data := intRangeData([]byte{0xC0, 0x00, 0x00, 0x00})
	for _, format := range []string{"parquet", "avro"} {
		for _, fast := range []bool{false, true} {
			cfg := baseConfig(format)
			cfg.FastPath = fast
			cfg.OnFieldError = "null"
			var out bytes.Buffer
			if _, err := RunWithConfig(intRangeCopybook, bytes.NewReader(data), &out, cfg); err != nil {
				t.Errorf("%s fast=%v: %v", format, fast, err)
				continue
			}
			if format != "parquet" {
				continue
			}
			tbl := readTable(t, out.Bytes())
			for i := 0; i < int(tbl.NumCols()); i++ {
				if tbl.Schema().Field(i).Name == "c4" && !tbl.Column(i).Data().Chunk(0).IsNull(0) {
					t.Errorf("parquet fast=%v: c4 is %s, want null", fast, tbl.Column(i).Data().Chunk(0).ValueStr(0))
				}
			}
			tbl.Release()
		}
	}
}
