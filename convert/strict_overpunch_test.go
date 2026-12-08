package convert

import (
	"bytes"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/linkedin/goavro/v2"

	"github.com/xogtatech/mainframeconv/config"
)

// strict_sign_overpunch must mean the same thing in every output format: the
// same records accepted and rejected, the same error, and the same
// on_record_error / on_field_error outcome. It used to be honoured only by the
// canon-backed formats (csv, json, jsonl); Parquet (both paths) and Avro
// decoded zoned fields leniently whatever was asked.

const strictCopybook = `
       01  REC.
           05  ID    PIC 9(4).
           05  U     PIC 9(3).
           05  S     PIC S9(3).
           05  L     PIC S9(3) SIGN LEADING.
`

const strictRecLen = 4 + 3 + 3 + 3

// strictCases are the U/S/L bytes of each kind of record: what lenient decoding
// reads them as, and whether strict decoding rejects them.
var strictCases = []struct {
	name    string
	u, s, l string // hex
	strict  bool   // rejected under strict_sign_overpunch
}{
	{"clean", "F1F2F3", "F4F5C6", "D7F8F9", false},
	{"unsigned-positive-overpunch", "F1F2C3", "F4F5C6", "C7F8F9", true},
	{"unsigned-negative-overpunch", "F1F2D3", "F4F5F6", "F7F8F9", true},
	{"unsigned-brace", "F1F2C0", "F4F5F6", "F7F8F9", true}, // '{' on an unsigned field
	{"signed-zone-on-digit", "F1F2F3", "C4F5D6", "F7F8F9", true},
	{"leading-zone-on-digit", "F1F2F3", "F4F5F6", "D7C8F9", true},
	{"signed-ambiguous-sign-A", "F1F2F3", "F4F5A6", "F7F8F9", false}, // any sign zone is a sign
	{"signed-ambiguous-sign-B", "F1F2F3", "F4F5B6", "E7F8F9", false},
	{"space-in-unsigned", "40F2F3", "F4F5F6", "F7F8F9", true}, // zone 4, digit 0
	{"digit-nibble", "F1FAF3", "F4F5F6", "F7F8F9", true},      // bad in both modes
}

func strictData(n int) []byte {
	var b bytes.Buffer
	for i := 0; i < n; i++ {
		c := strictCases[i%len(strictCases)]
		fmt.Fprintf(&b, "%s", hexBytes(fmt.Sprintf("F%dF%dF%dF%d", i/1000%10, i/100%10, i/10%10, i%10)+c.u+c.s+c.l))
	}
	return b.Bytes()
}

func hexBytes(h string) []byte {
	out := make([]byte, len(h)/2)
	for i := range out {
		fmt.Sscanf(h[2*i:2*i+2], "%02X", &out[i])
	}
	return out
}

// strictOutput names one output path: a format, and for Parquet the path.
type strictOutput struct {
	name   string
	format string
	fast   bool
}

var strictOutputs = []strictOutput{
	{"csv", "csv", false},
	{"json", "json", false},
	{"jsonl", "jsonl", false},
	{"avro", "avro", false},
	{"parquet-record", "parquet", false},
	{"parquet-column", "parquet", true},
}

// runStrict converts data to one output and returns its rows as "id,u,s,l"
// strings (null as "null"), the reported row count and the error.
func runStrict(t *testing.T, o strictOutput, data []byte, mut func(*config.Config)) ([]string, int, error) {
	t.Helper()
	return runCopybook(t, strictCopybook, o, data, mut)
}

// runCopybook is runStrict for another copybook with the same ID, U, S and L
// fields.
func runCopybook(t *testing.T, cpy string, o strictOutput, data []byte, mut func(*config.Config)) ([]string, int, error) {
	t.Helper()
	setBlockRows(t, 7) // several column-path blocks, some with a bad cell, some without
	cfg := config.Default()
	cfg.OutputFormat = o.format
	cfg.RecordFormat = config.FormatFixed
	cfg.FastPath = o.fast
	cfg.FastPathBlockRows = testBlockRows
	cfg.ParquetSkip = true
	mut(&cfg)
	s := &sink{}
	stats, err := RunShardedWithConfig(cpy, bytes.NewReader(data), s.open, 0, cfg)
	rows := 0
	for _, st := range stats {
		rows += st.Rows
	}
	if err != nil {
		return nil, rows, err
	}
	return strictRows(t, o.format, s.bufs[0].Bytes()), rows, nil
}

func strictRows(t *testing.T, format string, b []byte) []string {
	t.Helper()
	cols := []string{"id", "u", "s", "l"}
	join := func(get func(string) string) string {
		parts := make([]string, len(cols))
		for i, c := range cols {
			parts[i] = get(c)
		}
		return strings.Join(parts, ",")
	}
	var out []string
	switch format {
	case "csv":
		recs, err := csv.NewReader(bytes.NewReader(b)).ReadAll()
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range recs[1:] {
			for i := range r {
				if r[i] == "" {
					r[i] = "null"
				}
			}
			out = append(out, strings.Join(r, ","))
		}
	case "json", "jsonl":
		var rows []map[string]any
		if format == "json" {
			if err := json.Unmarshal(b, &rows); err != nil {
				t.Fatal(err)
			}
		} else {
			for _, line := range strings.Split(strings.TrimSpace(string(b)), "\n") {
				var m map[string]any
				if err := json.Unmarshal([]byte(line), &m); err != nil {
					t.Fatal(err)
				}
				rows = append(rows, m)
			}
		}
		for _, m := range rows {
			out = append(out, join(func(c string) string {
				if m[c] == nil {
					return "null"
				}
				return fmt.Sprint(m[c])
			}))
		}
	case "avro":
		r, err := goavro.NewOCFReader(bytes.NewReader(b))
		if err != nil {
			t.Fatal(err)
		}
		for r.Scan() {
			v, err := r.Read()
			if err != nil {
				t.Fatal(err)
			}
			m := v.(map[string]any)
			out = append(out, join(func(c string) string {
				if x := unionValue(m[c]); x != nil {
					return fmt.Sprint(x)
				}
				return "null"
			}))
		}
	case "parquet":
		tbl := readTable(t, b)
		idx := map[string]int{}
		for i, f := range tbl.Schema().Fields() {
			idx[f.Name] = i
		}
		tr := array.NewTableReader(tbl, 1<<20)
		defer tr.Release()
		for tr.Next() {
			rec := tr.Record()
			for i := 0; i < int(rec.NumRows()); i++ {
				out = append(out, join(func(c string) string {
					a := rec.Column(idx[c])
					if a.IsNull(i) {
						return "null"
					}
					return cellText(t, a, i)
				}))
			}
		}
	}
	return out
}

// expectRows is what every format must produce: lenient values, with the
// rejected records dropped (skip) or their failing field nulled (null).
func expectRows(n int, strict bool, policy string) []string {
	lenient := map[string]string{ // U,S,L as lenient decoding reads them
		"clean":                       "123,456,-789",
		"unsigned-positive-overpunch": "123,456,789",
		"unsigned-negative-overpunch": "123,456,789",
		"unsigned-brace":              "120,456,789",
		"signed-zone-on-digit":        "123,-456,789",
		"leading-zone-on-digit":       "123,456,-789",
		"signed-ambiguous-sign-A":     "123,456,789",
		"signed-ambiguous-sign-B":     "123,-456,789",
		"space-in-unsigned":           "23,456,789",
	}
	// The field each rejected record fails on, under strict.
	failing := map[string]int{
		"unsigned-positive-overpunch": 0, "unsigned-negative-overpunch": 0, "unsigned-brace": 0,
		"signed-zone-on-digit": 1, "leading-zone-on-digit": 2, "space-in-unsigned": 0, "digit-nibble": 0,
	}
	var out []string
	for i := 0; i < n; i++ {
		c := strictCases[i%len(strictCases)]
		vals, ok := lenient[c.name]
		bad := c.name == "digit-nibble" || (strict && c.strict)
		if !bad {
			out = append(out, fmt.Sprintf("%d,%s", i, vals))
			continue
		}
		switch policy {
		case "skip":
			continue
		case "null":
			parts := strings.Split(vals, ",")
			if !ok {
				parts = []string{"", "456", "789"}
			}
			parts[failing[c.name]] = "null"
			out = append(out, fmt.Sprintf("%d,%s", i, strings.Join(parts, ",")))
		}
	}
	return out
}

func TestStrictOverpunchAgreesAcrossFormats(t *testing.T) {
	const n = 40 // four of each kind
	data := strictData(n)

	for _, strict := range []bool{false, true} {
		mode := map[bool]string{false: "lenient", true: "strict"}[strict]
		set := func(c *config.Config) { c.StrictSignOverpunch = strict }

		// Halt: every output fails on the same record with the same error.
		var haltErr string
		for _, o := range strictOutputs {
			t.Run(mode+"/halt/"+o.name, func(t *testing.T) {
				_, _, err := runStrict(t, o, data, set)
				if err == nil {
					t.Fatal("no error")
				}
				want := "writing record 10:" // the digit-nibble record, which no mode accepts
				if strict {
					want = `writing record 2: canon: field "U" (offset 4, 3 bytes): decode: unexpected sign overpunch (zone 0xC) on unsigned field`
				}
				if !strings.Contains(err.Error(), want) {
					t.Fatalf("err = %v\nwant %s", err, want)
				}
				if strict {
					if haltErr == "" {
						haltErr = err.Error()
					} else if err.Error() != haltErr {
						t.Fatalf("err = %v\nother formats: %s", err, haltErr)
					}
				}
			})
		}

		for _, policy := range []string{"skip", "null"} {
			want := expectRows(n, strict, policy)
			for _, o := range strictOutputs {
				t.Run(mode+"/"+policy+"/"+o.name, func(t *testing.T) {
					rows, count, err := runStrict(t, o, data, func(c *config.Config) {
						set(c)
						if policy == "skip" {
							c.OnRecordError = "skip"
						} else {
							c.OnFieldError = "null"
						}
					})
					if err != nil {
						t.Fatal(err)
					}
					if count != len(want) {
						t.Errorf("reported %d rows, want %d", count, len(want))
					}
					if strings.Join(rows, "|") != strings.Join(want, "|") {
						t.Fatalf("rows\n%s\nwant\n%s", strings.Join(rows, "\n"), strings.Join(want, "\n"))
					}
				})
			}
		}
	}
}

// asciiStrictCases are the U/S/L bytes of ASCII records. Both decodes read a
// signed field's sign position with the ASCII overpunch table ('{' 'A'-'I'
// positive, '}' 'J'-'R' 'p'-'y' negative); strict also rejects anything other
// than '0'-'9' elsewhere and any overpunch on an unsigned field. lenient is
// what the lenient decode gives ("" where it errors too).
var asciiStrictCases = []struct {
	name, u, s, l string
	lenient       string
	strict        bool // rejected under strict_sign_overpunch
}{
	{"clean", "123", "456", "789", "123,456,789", false},
	{"positive-overpunch", "123", "45F", "C89", "123,456,389", false},
	{"unsigned-overpunch", "12C", "456", "789", "123,456,789", true},
	{"overpunch-off-sign", "123", "4E6", "789", "123,456,789", true},
	{"negative-overpunch-R", "123", "45R", "789", "123,-459,789", false},
	{"micro-focus-p", "123", "456", "p89", "123,456,-89", false},
	{"space-in-unsigned", " 23", "456", "789", "23,456,789", true},
	{"negative-brace", "123", "45}", "789", "123,-450,789", false},
	{"micro-focus-y", "123", "45y", "789", "123,-459,789", false},
	{"positive-brace", "123", "45{", "{89", "123,450,89", false},
	{"negative-J-leading", "123", "456", "J89", "123,456,-189", false},
	{"not-a-sign-S", "123", "45S", "789", "123,453,789", true}, // outside the table: lenient reads the low nibble
}

func TestStrictOverpunchASCIIAgreesAcrossFormats(t *testing.T) {
	var data bytes.Buffer
	n := 2 * len(asciiStrictCases)
	for i := 0; i < n; i++ {
		c := asciiStrictCases[i%len(asciiStrictCases)]
		fmt.Fprintf(&data, "%04d%s%s%s", i, c.u, c.s, c.l)
	}
	for _, cs := range []string{"ascii", "latin1", "windows-1252"} {
		for _, strict := range []bool{false, true} {
			mode := map[bool]string{false: "lenient", true: "strict"}[strict]
			var want []string
			for i := 0; i < n; i++ {
				c := asciiStrictCases[i%len(asciiStrictCases)]
				if c.lenient == "" || (strict && c.strict) {
					continue
				}
				want = append(want, fmt.Sprintf("%d,%s", i, c.lenient))
			}
			for _, o := range strictOutputs {
				t.Run(cs+"/"+mode+"/"+o.name, func(t *testing.T) {
					rows, count, err := runStrict(t, o, data.Bytes(), func(c *config.Config) {
						c.Encoding = config.EncodingASCII
						c.AsciiCharset = cs
						c.StrictSignOverpunch = strict
						c.OnRecordError = "skip"
					})
					if err != nil {
						t.Fatal(err)
					}
					if count != len(want) {
						t.Errorf("reported %d rows, want %d", count, len(want))
					}
					if strings.Join(rows, "|") != strings.Join(want, "|") {
						t.Fatalf("rows\n%s\nwant\n%s", strings.Join(rows, "\n"), strings.Join(want, "\n"))
					}
				})
			}
		}
	}
	// Halt: the first strict reject, the same error in every format.
	for _, o := range strictOutputs {
		_, _, err := runStrict(t, o, data.Bytes(), func(c *config.Config) {
			c.Encoding = config.EncodingASCII
			c.StrictSignOverpunch = true
		})
		want := `writing record 3: canon: field "U" (offset 4, 3 bytes): decode: unexpected sign overpunch (byte 0x43) on unsigned ASCII field`
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: err = %v\nwant %s", o.name, err, want)
		}
	}
}

// SIGN SEPARATE decodes the same in every output, in an EBCDIC file and an
// ASCII one, lenient and strict: each charset's own '+'/'-', and under strict
// a digit byte that is not the charset's digit rejects the record everywhere.
func TestSignSeparateAgreesAcrossFormats(t *testing.T) {
	const cpy = `
       01  REC.
           05  ID    PIC 9(4).
           05  U     PIC 9(3) SIGN TRAILING SEPARATE.
           05  S     PIC S9(3) SIGN LEADING SEPARATE.
           05  L     PIC S9(3) SIGN TRAILING SEPARATE.
`
	type rec struct {
		u, s, l   string // ASCII text; '+'/'-' are the charset's sign bytes
		lenient   string // "" where both decodes reject it
		strictBad bool
	}
	recs := []rec{
		{"123+", "-456", "789-", "123,-456,-789", false},
		{"000-", "+000", "001+", "0,0,1", false},
		{"1A3+", "+456", "789+", "113,456,789", true}, // a letter in a digit position
		{"123 ", "+456", "789+", "", true},            // a blank is not a sign
	}
	for _, cs := range []string{"cp037", "ascii"} {
		var data bytes.Buffer
		n := 2 * len(recs)
		for i := 0; i < n; i++ {
			r := recs[i%len(recs)]
			line := fmt.Sprintf("%04d%s%s%s", i, r.u, r.s, r.l)
			if cs == "cp037" {
				b := []byte(line)
				for j, c := range b {
					switch {
					case c >= '0' && c <= '9':
						b[j] = 0xF0 | (c - '0')
					case c >= 'A' && c <= 'I':
						b[j] = 0xC1 + (c - 'A')
					case c == '+':
						b[j] = 0x4E
					case c == '-':
						b[j] = 0x60
					case c == ' ':
						b[j] = 0x40
					}
				}
				line = string(b)
			}
			data.WriteString(line)
		}
		for _, strict := range []bool{false, true} {
			var want []string
			for i := 0; i < n; i++ {
				r := recs[i%len(recs)]
				if r.lenient == "" || (strict && r.strictBad) {
					continue
				}
				want = append(want, fmt.Sprintf("%d,%s", i, r.lenient))
			}
			for _, o := range strictOutputs {
				t.Run(fmt.Sprintf("%s/strict=%v/%s", cs, strict, o.name), func(t *testing.T) {
					rows, count, err := runCopybook(t, cpy, o, data.Bytes(), func(c *config.Config) {
						if cs == "ascii" {
							c.Encoding = config.EncodingASCII
							c.AsciiCharset = "ascii"
						}
						c.StrictSignOverpunch = strict
						c.OnRecordError = "skip"
					})
					if err != nil {
						t.Fatal(err)
					}
					if count != len(want) {
						t.Errorf("reported %d rows, want %d", count, len(want))
					}
					if strings.Join(rows, "|") != strings.Join(want, "|") {
						t.Fatalf("rows\n%s\nwant\n%s", strings.Join(rows, "\n"), strings.Join(want, "\n"))
					}
				})
			}
		}
	}
}
