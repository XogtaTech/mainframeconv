package parquetw

import (
	"bytes"
	"context"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/xogtatech/gomainframe/encoding"
)

const rollbackCopybook = `
       01  REC.
           05  R-ID     PIC 9(4).
           05  R-AMT    PIC S9(5) COMP-3.
           05  R-QTY    PIC S9(3).
           05  R-GRP OCCURS 3.
               10  G-NAME PIC X(2).
               10  G-VAL  PIC S9(3) COMP-3.
           05  R-TAIL   PIC X(2).
`

// rollbackRecLen = 4 + 3 + 3 + 3*(2+2) + 2
const rollbackRecLen = 24

func rollbackRec(id int) []byte {
	r := make([]byte, 0, rollbackRecLen)
	for _, d := range []byte{byte(id / 1000 % 10), byte(id / 100 % 10), byte(id / 10 % 10), byte(id % 10)} {
		r = append(r, 0xF0|d)
	}
	r = append(r, 0x00, 0x12, 0x3C) // packed +123
	r = append(r, 0xF0, 0xF1, 0xC2) // zoned +12
	for k := 0; k < 3; k++ {
		r = append(r, 0xC1, 0xC2, 0x01, 0x5C)
	}
	return append(r, 0xE3, 0xE3)
}

// invalid-data kinds: the byte to overwrite and its value.
var rollbackKinds = []struct {
	name string
	off  int
	set  func(b []byte) byte
}{
	{"packed-nibble", 5, func(b []byte) byte { return 0xAB }},                       // R-AMT digit nibble
	{"packed-sign", 6, func(b []byte) byte { return b[6]&0xF0 | 0x3 }},              // R-AMT sign nibble
	{"zoned-digit", 8, func(b []byte) byte { return 0xFA }},                         // R-QTY digit
	{"packed-in-group", 4 + 3 + 3 + 4 + 4 + 2, func(b []byte) byte { return 0x0A }}, // R-GRP(3).G-VAL, the last cell of the row
}

func rollbackRead(t *testing.T, b []byte) arrow.Table {
	t.Helper()
	rdr, err := file.NewParquetReader(bytes.NewReader(b))
	if err != nil {
		t.Fatalf("parquet reader: %v", err)
	}
	fr, err := pqarrow.NewFileReader(rdr, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	if err != nil {
		t.Fatal(err)
	}
	tbl, err := fr.ReadTable(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return tbl
}

func ids(t *testing.T, tbl arrow.Table) []int64 {
	t.Helper()
	var out []int64
	for _, ch := range tbl.Column(0).Data().Chunks() {
		a := ch.(*array.Int32)
		for i := 0; i < a.Len(); i++ {
			out = append(out, int64(a.Value(i)))
		}
	}
	return out
}

// A record that fails to decode is taken back out of the batch: the error is
// returned, nothing panics, the rows before it and after it are written, and
// the writer closes cleanly. batch is small so both the flush-on-batch and the
// flush-on-close paths meet a rolled-back row.
func TestWriteRecordErrorRollsBackRow(t *testing.T) {
	for _, k := range rollbackKinds {
		for _, batch := range []int{2, 8192} {
			for _, badAt := range []int{0, 1, 2, 5} {
				t.Run(k.name, func(t *testing.T) {
					root := buildRoot(t, rollbackCopybook)
					dec, err := encoding.NewDecoderWithPolicy("cp037", encoding.TrimRight)
					if err != nil {
						t.Fatal(err)
					}
					var buf bytes.Buffer
					w, err := NewWriter(&buf, root, dec, compress.Codecs.Snappy, batch, Behaviour{})
					if err != nil {
						t.Fatal(err)
					}
					var want []int64
					for i := 0; i < 8; i++ {
						rec := rollbackRec(i)
						if i == badAt {
							rec[k.off] = k.set(rec)
						}
						werr := w.WriteRecord(rec)
						if i == badAt {
							if werr == nil {
								t.Fatalf("record %d: want a decode error", i)
							}
							continue
						}
						if werr != nil {
							t.Fatalf("record %d: %v", i, werr)
						}
						want = append(want, int64(i))
					}
					if err := w.Close(); err != nil {
						t.Fatalf("Close: %v", err)
					}
					got := ids(t, rollbackRead(t, buf.Bytes()))
					if len(got) != len(want) {
						t.Fatalf("batch %d bad %d: rows %v, want %v", batch, badAt, got, want)
					}
					for i := range got {
						if got[i] != want[i] {
							t.Fatalf("rows %v, want %v", got, want)
						}
					}
				})
			}
		}
	}
}

// With on_field_error=null the same cells become nulls and no row is lost.
func TestWriteRecordFieldNullKeepsRow(t *testing.T) {
	for _, k := range rollbackKinds {
		t.Run(k.name, func(t *testing.T) {
			root := buildRoot(t, rollbackCopybook)
			var recs [][]byte
			for i := 0; i < 5; i++ {
				rec := rollbackRec(i)
				if i == 2 {
					rec[k.off] = k.set(rec)
				}
				recs = append(recs, rec)
			}
			tbl := writeAndRead(t, root, Behaviour{OnFieldErrorNull: true}, recs...)
			if tbl.NumRows() != 5 {
				t.Fatalf("rows = %d, want 5", tbl.NumRows())
			}
		})
	}
}

// Closing right after a failed record, with nothing pending, writes a valid
// file with no rows; with rows pending it writes exactly those.
func TestCloseAfterFailedRecord(t *testing.T) {
	root := buildRoot(t, rollbackCopybook)
	dec, _ := encoding.NewDecoderWithPolicy("cp037", encoding.TrimRight)
	for _, good := range []int{0, 3} {
		var buf bytes.Buffer
		w, err := NewWriter(&buf, root, dec, compress.Codecs.Snappy, 8192, Behaviour{})
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < good; i++ {
			if err := w.WriteRecord(rollbackRec(i)); err != nil {
				t.Fatal(err)
			}
		}
		bad := rollbackRec(99)
		bad[5] = 0xAB
		if err := w.WriteRecord(bad); err == nil {
			t.Fatal("want error")
		}
		if err := w.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if n := rollbackRead(t, buf.Bytes()).NumRows(); int(n) != good {
			t.Fatalf("rows = %d, want %d", n, good)
		}
	}
}

// keep_original wraps every field in one struct, so a half-built row has a
// struct whose children disagree about their length.
func TestWriteRecordErrorRollsBackKeepOriginal(t *testing.T) {
	root := buildRoot(t, rollbackCopybook)
	dec, _ := encoding.NewDecoderWithPolicy("cp037", encoding.TrimRight)
	var buf bytes.Buffer
	w, err := NewWriter(&buf, root, dec, compress.Codecs.Snappy, 8192, Behaviour{SchemaKeepOriginal: true})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		rec := rollbackRec(i)
		if i == 2 {
			rec[8] = 0xFA
		}
		if err := w.WriteRecord(rec); (err != nil) != (i == 2) {
			t.Fatalf("record %d: %v", i, err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if n := rollbackRead(t, buf.Bytes()).NumRows(); n != 3 {
		t.Fatalf("rows = %d, want 3", n)
	}
}
