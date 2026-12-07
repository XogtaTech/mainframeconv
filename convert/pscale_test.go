package convert

import (
	"bytes"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"math/big"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/linkedin/goavro/v2"
)

// PICTURE P is a scaling position: no storage, an assumed zero. Trailing P
// (9(2)PPP) multiplies the stored digits by 10^n; leading P (PPP9(2), and
// SVPPP9(2) with an explicit V) puts n assumed zeros between the point and the
// digits. Leading P used to give decimal(2,5) — scale past precision — which
// arrow-go's Parquet schema conversion panics on.
const pscaleCopybook = `
       01  PS-REC.
           05  UP-D     PIC 9(2)PPP.
           05  UPS-D    PIC S9(2)PPP.
           05  DN-D     PIC PPP9(2).
           05  DNS-D    PIC SVPPP9(2).
           05  UPS-P    PIC S9(3)PPP COMP-3.
           05  UP-P     PIC 9(3)PPP COMP-3.
           05  DNS-P    PIC SPPP9(3) COMP-3.
           05  DN-P     PIC PPP9(3) COMP-3.
           05  WIDE-P   PIC S9(16)PPP COMP-3.
           05  DNW-P    PIC SVP(10)9(5) COMP-3.
`

func pscaleData() []byte {
	return []byte{
		0xF4, 0xF2, // UP-D   42      -> 42000
		0xF4, 0xD2, // UPS-D  -42     -> -42000
		0xF4, 0xF2, // DN-D   42      -> 0.00042
		0xF0, 0xD7, // DNS-D  -07     -> -0.00007
		0x12, 0x3D, // UPS-P  -123    -> -123000
		0x12, 0x3F, // UP-P   123     -> 123000
		0x12, 0x3C, // DNS-P  +123    -> 0.000123
		0x98, 0x7F, // DN-P   987     -> 0.000987
		0x09, 0x99, 0x99, 0x99, 0x99, 0x99, 0x99, 0x99, 0x9D, // WIDE-P -9999999999999999 -> -9999999999999999000
		0x12, 0x34, 0x5D, // DNW-P -12345 -> -0.000000000012345
	}
}

var pscaleWant = map[string]string{
	"up_d":   "42000",
	"ups_d":  "-42000",
	"dn_d":   "0.00042",
	"dns_d":  "-0.00007",
	"ups_p":  "-123000",
	"up_p":   "123000",
	"dns_p":  "0.000123",
	"dn_p":   "0.000987",
	"wide_p": "-9999999999999999000",
	"dnw_p":  "-0.000000000012345",
}

var pscaleCols = []string{"up_d", "ups_d", "dn_d", "dns_d", "ups_p", "up_p", "dns_p", "dn_p", "wide_p", "dnw_p"}

// Parquet, through the record path and the column (fast) path, with and
// without strict_integral_precision: every value exact, and the declared
// types legal (precision >= scale >= 0).
func TestPScaleParquet(t *testing.T) {
	for _, fast := range []bool{false, true} {
		for _, strict := range []bool{false, true} {
			t.Run(fmt.Sprintf("fast=%v/strict=%v", fast, strict), func(t *testing.T) {
				cfg := baseConfig("parquet")
				cfg.FastPath = fast
				cfg.StrictIntegralPrecision = strict
				var out bytes.Buffer
				if _, err := RunWithConfig(pscaleCopybook, bytes.NewReader(pscaleData()), &out, cfg); err != nil {
					t.Fatal(err)
				}
				tbl := readTable(t, out.Bytes())
				defer tbl.Release()
				for i := 0; i < int(tbl.NumCols()); i++ {
					col := tbl.Column(i)
					if d, ok := col.DataType().(*arrow.Decimal128Type); ok && (d.Scale < 0 || d.Scale > d.Precision) {
						t.Errorf("%s: illegal %v", col.Name(), d)
					}
					got := cellText(t, col.Data().Chunk(0), 0)
					if want := pscaleWant[col.Name()]; got != want {
						t.Errorf("%s (%v) = %s, want %s", col.Name(), col.DataType(), got, want)
					}
				}
				if int(tbl.NumCols()) != len(pscaleCols) {
					t.Errorf("%d columns, want %d", tbl.NumCols(), len(pscaleCols))
				}
				for _, c := range []struct {
					name string
					want string
				}{{"dn_d", "decimal(5, 5)"}, {"dns_p", "decimal(6, 6)"}, {"dnw_p", "decimal(15, 15)"}, {"wide_p", "decimal(19, 0)"}} {
					f, _ := tbl.Schema().FieldsByName(c.name)
					if got := f[0].Type.String(); got != c.want {
						t.Errorf("%s type %s, want %s", c.name, got, c.want)
					}
				}
			})
		}
	}
}

func cellText(t *testing.T, a arrow.Array, i int) string {
	t.Helper()
	switch c := a.(type) {
	case *array.Int32:
		return fmt.Sprint(c.Value(i))
	case *array.Int64:
		return fmt.Sprint(c.Value(i))
	case *array.Decimal128:
		return c.Value(i).ToString(c.DataType().(*arrow.Decimal128Type).Scale)
	}
	t.Fatalf("unexpected column type %T", a)
	return ""
}

func TestPScaleAvro(t *testing.T) {
	var out bytes.Buffer
	if _, err := RunWithConfig(pscaleCopybook, bytes.NewReader(pscaleData()), &out, baseConfig("avro")); err != nil {
		t.Fatal(err)
	}
	r, err := goavro.NewOCFReader(bytes.NewReader(out.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	if !r.Scan() {
		t.Fatal("no record")
	}
	v, err := r.Read()
	if err != nil {
		t.Fatal(err)
	}
	row := v.(map[string]any)
	for _, name := range pscaleCols {
		var got string
		switch x := unionValue(row[name]).(type) {
		case *big.Rat:
			got = ratText(x)
		default:
			got = fmt.Sprint(x)
		}
		if got != pscaleWant[name] {
			t.Errorf("avro %s = %s, want %s", name, got, pscaleWant[name])
		}
	}
	// The schema's decimals must be legal too (precision >= scale).
	var sch map[string]any
	if err := json.Unmarshal([]byte(r.Codec().Schema()), &sch); err != nil {
		t.Fatal(err)
	}
	for _, f := range sch["fields"].([]any) {
		fm := f.(map[string]any)
		for _, br := range fm["type"].([]any) {
			if m, ok := br.(map[string]any); ok && m["logicalType"] == "decimal" {
				if m["scale"].(float64) > m["precision"].(float64) {
					t.Errorf("avro %s: scale %v > precision %v", fm["name"], m["scale"], m["precision"])
				}
			}
		}
	}
}

// ratText renders an exact rational with no trailing fractional zeros.
func ratText(r *big.Rat) string {
	if r.IsInt() {
		return r.Num().String()
	}
	s := r.FloatString(40)
	return strings.TrimRight(s, "0")
}

func TestPScaleText(t *testing.T) {
	for _, format := range []string{"jsonl", "csv"} {
		var out bytes.Buffer
		if _, err := RunWithConfig(pscaleCopybook, bytes.NewReader(pscaleData()), &out, baseConfig(format)); err != nil {
			t.Fatalf("%s: %v", format, err)
		}
		got := map[string]string{}
		if format == "jsonl" {
			dec := json.NewDecoder(&out)
			dec.UseNumber()
			var row map[string]any
			if err := dec.Decode(&row); err != nil {
				t.Fatal(err)
			}
			for k, v := range row {
				got[k] = fmt.Sprint(v)
			}
		} else {
			rows, err := csv.NewReader(&out).ReadAll()
			if err != nil || len(rows) != 2 {
				t.Fatalf("csv: %v %d rows", err, len(rows))
			}
			for i, h := range rows[0] {
				got[h] = rows[1][i]
			}
		}
		for _, name := range pscaleCols {
			if got[name] != pscaleWant[name] {
				t.Errorf("%s %s = %s, want %s", format, name, got[name], pscaleWant[name])
			}
		}
	}
}

// A PICTURE no COBOL compiler accepts (41 digit positions) needs a scale past
// what Parquet can declare: an error naming the field, not arrow-go's panic.
func TestPScaleBeyondParquetIsAnError(t *testing.T) {
	const cb = "       01  R.\n           05  TOO-FINE  PIC SVP(40)9 COMP-3.\n"
	for _, fast := range []bool{false, true} {
		cfg := baseConfig("parquet")
		cfg.FastPath = fast
		var out bytes.Buffer
		_, err := RunWithConfig(cb, bytes.NewReader([]byte{0x1C}), &out, cfg)
		if err == nil || !strings.Contains(err.Error(), "too_fine") {
			t.Errorf("fast=%v: err = %v, want a refusal naming too_fine", fast, err)
		}
	}
}
