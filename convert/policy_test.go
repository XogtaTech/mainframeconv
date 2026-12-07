package convert

import (
	"bytes"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/array"

	"github.com/xogtatech/mainframeconv/config"
)

// policyKinds are the invalid-data kinds, as the byte to damage in a fastData
// record: F-AMT is the packed field at offset 18, F-QTY the zoned one at 23.
var policyKinds = []struct {
	name string
	set  func(rec []byte)
}{
	{"packed-nibble", func(r []byte) { r[18] = 0xAB }},
	{"packed-sign", func(r []byte) { r[18+4] = r[18+4]&0xF0 | 0x3 }},
	{"zoned-digit", func(r []byte) { r[18+5+3] = 0xFA }},
}

const (
	policyRows = 200
	policyBad  = 77
)

func policyIDs(t *testing.T, b []byte) []string {
	t.Helper()
	tbl := readTable(t, b)
	var out []string
	for _, ch := range tbl.Column(0).Data().Chunks() {
		a := ch.(*array.Int32)
		for i := 0; i < a.Len(); i++ {
			out = append(out, itoa(int(a.Value(i))))
		}
	}
	return out
}

// runPolicy converts the data with the column path on or off and returns every
// shard's bytes, the rows the run reports, and its error. A panic fails the
// test, which is the point: it used to be the outcome for all of these.
func runPolicy(t *testing.T, fast bool, data []byte, mut func(*config.Config)) (*sink, int, error) {
	t.Helper()
	setBlockRows(t, 40)
	cfg := config.Default()
	cfg.FastPath = fast
	cfg.FastPathBlockRows = testBlockRows
	cfg.ParquetSkip = true
	mut(&cfg)
	s := &sink{}
	stats, err := RunShardedWithConfig(fastCopybook, bytes.NewReader(data), s.open, 0, cfg)
	rows := 0
	for _, st := range stats {
		rows += st.Rows
	}
	return s, rows, err
}

func TestInvalidDataPolicies(t *testing.T) {
	for _, k := range policyKinds {
		data := fastData(policyRows, func(i int, rec []byte) {
			if i == policyBad {
				k.set(rec)
			}
		})
		for _, fast := range []bool{false, true} {
			path := map[bool]string{false: "record", true: "column"}[fast]

			// on_record_error=halt (the default): a typed error naming the
			// record, no panic, and the output is a valid file holding the
			// records before the bad one.
			t.Run(k.name+"/halt/"+path, func(t *testing.T) {
				s, _, err := runPolicy(t, fast, data, func(c *config.Config) {})
				if err == nil || !strings.Contains(err.Error(), "writing record 78") {
					t.Fatalf("err = %v, want a writing-record-78 error", err)
				}
				if got := policyIDs(t, s.bufs[0].Bytes()); len(got) != policyBad {
					t.Fatalf("partial output has %d rows, want %d", len(got), policyBad)
				}
			})

			// on_record_error=skip: the bad record is dropped, the run
			// completes, and the reported count excludes it.
			t.Run(k.name+"/skip/"+path, func(t *testing.T) {
				s, rows, err := runPolicy(t, fast, data, func(c *config.Config) { c.OnRecordError = "skip" })
				if err != nil {
					t.Fatalf("err = %v", err)
				}
				if rows != policyRows-1 {
					t.Fatalf("reported rows = %d, want %d", rows, policyRows-1)
				}
				got := policyIDs(t, s.bufs[0].Bytes())
				if len(got) != policyRows-1 {
					t.Fatalf("output rows = %d, want %d", len(got), policyRows-1)
				}
				for _, id := range got {
					if id == itoa(policyBad) {
						t.Fatalf("skipped record %d is in the output", policyBad)
					}
				}
			})

			// on_field_error=null: the field is null and the record is kept.
			t.Run(k.name+"/null/"+path, func(t *testing.T) {
				s, rows, err := runPolicy(t, fast, data, func(c *config.Config) { c.OnFieldError = "null" })
				if err != nil {
					t.Fatalf("err = %v", err)
				}
				if rows != policyRows || len(policyIDs(t, s.bufs[0].Bytes())) != policyRows {
					t.Fatalf("rows = %d, want %d", rows, policyRows)
				}
			})
		}
	}
}

// Several bad records, in different blocks and in the same one, and the first
// and last records of the file: every one is skipped and the rest survive, the
// same on both paths.
func TestSkipManyBadRecords(t *testing.T) {
	badAt := map[int]bool{0: true, 3: true, 4: true, 39: true, 40: true, 120: true, policyRows - 1: true}
	data := fastData(policyRows, func(i int, rec []byte) {
		if badAt[i] {
			policyKinds[i%len(policyKinds)].set(rec)
		}
	})
	var first []string
	for _, fast := range []bool{false, true} {
		s, rows, err := runPolicy(t, fast, data, func(c *config.Config) { c.OnRecordError = "skip" })
		if err != nil {
			t.Fatalf("fast=%v: %v", fast, err)
		}
		got := policyIDs(t, s.bufs[0].Bytes())
		if want := policyRows - len(badAt); rows != want || len(got) != want {
			t.Fatalf("fast=%v: rows %d / %d, want %d", fast, rows, len(got), want)
		}
		if first == nil {
			first = got
		} else if strings.Join(first, ",") != strings.Join(got, ",") {
			t.Fatal("record path and column path kept different rows")
		}
	}
}
