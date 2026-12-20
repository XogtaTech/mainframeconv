package parquetw

import (
	"bytes"
	"context"
	"fmt"
	"math/rand" // nosemgrep: go.lang.security.audit.crypto.math_random.math-random-used -- test only: seeded random data for reproducible tests
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"

	"github.com/xogtatech/gomainframe/canon"
	"github.com/xogtatech/gomainframe/copybook"
	"github.com/xogtatech/gomainframe/decode"
	"github.com/xogtatech/gomainframe/encoding"
)

// The ASCII kernel is DecodeZonedCharset with decode.ASCII: every byte at the
// sign position, with random digits around it, at every width and sign shape.
func TestZonedKernelASCIIMatchesDecodeZonedCharset(t *testing.T) {
	r := rand.New(rand.NewSource(3))
	cases := 0
	for ln := 1; ln <= 18; ln++ {
		for _, signed := range []bool{false, true} {
			for _, lead := range []bool{false, true} {
				for b := 0; b < 256; b++ {
					cell := make([]byte, ln)
					for i := range cell {
						cell[i] = byte('0' + r.Intn(10))
						if r.Intn(40) == 0 {
							cell[i] = byte(r.Intn(256))
						}
					}
					k := ln - 1
					if lead {
						k = 0
					}
					cell[k] = byte(b)
					want, err := decode.DecodeZonedCharset(cell, signed, lead, false, decode.ASCII)
					dst := make([]int64, 1)
					bad := zonedKernelASCII(cell, ln, 0, ln, 1, signed, lead, dst)
					if (err != nil) != bad {
						t.Fatalf("len %d signed %v lead %v % x: err=%v bad=%v", ln, signed, lead, cell, err, bad)
					}
					if err == nil && dst[0] != want.Int64() {
						t.Fatalf("len %d signed %v lead %v % x: got %d want %s", ln, signed, lead, cell, dst[0], want)
					}
					cases++
				}
			}
		}
	}
	t.Logf("%d ASCII zoned cases", cases)
}

// signRec is one record of the SIGN SEPARATE parity test: U and S as the
// copybook lays them out, and whether canon is expected to accept it.
type signRec struct {
	name string
	raw  []byte
}

// SIGN SEPARATE decodes the same in Parquet (record path and column path) as
// in canon, which is what CSV and JSON write: for a signed field and for one
// whose node is unsigned (the layout gives it a sign byte either way), in an
// EBCDIC file and an ASCII one, lenient and strict.
func TestSignSeparateParquetMatchesCanon(t *testing.T) {
	const cpy = `
       01  R.
           05  U   PIC S9(3) SIGN IS TRAILING SEPARATE.
           05  S   PIC S9(3) SIGN IS LEADING SEPARATE.
`
	e := func(s string) []byte { // EBCDIC bytes for digits and +/-
		out := make([]byte, len(s))
		for i := range s {
			switch c := s[i]; {
			case c == '+':
				out[i] = 0x4E
			case c == '-':
				out[i] = 0x60
			case c == ' ':
				out[i] = 0x40
			case c >= '0' && c <= '9':
				out[i] = 0xF0 | (c - '0')
			case c >= 'A' && c <= 'I':
				out[i] = 0xC1 + (c - 'A')
			}
		}
		return out
	}
	sets := []struct {
		cp   string
		recs []signRec
	}{
		{"cp037", []signRec{
			{"pos", e("123+-456")},
			{"neg", e("123--456")},
			{"zero", e("000++000")},
			{"letters-in-digits", e("1B3+-4C6")}, // lenient reads the nibble, strict rejects
			{"blank-sign", e("123 -456")},        // no sign under either
			{"ascii-sign", append(e("123"), '+', '-', 0xF4, 0xF5, 0xF6)},
		}},
		{"ascii", []signRec{
			{"pos", []byte("123+-456")},
			{"neg", []byte("123--456")},
			{"zero", []byte("000++000")},
			{"letters-in-digits", []byte("1B3+-4C6")},
			{"blank-sign", []byte("123 -456")},
			{"ebcdic-sign", []byte{'1', '2', '3', 0x4E, 0x60, '4', '5', '6'}},
			{"ebcdic-digits", []byte{0xF1, 0xF2, 0xF3, '+', '-', '4', '5', '6'}},
		}},
	}
	for _, set := range sets {
		for _, unsigned := range []bool{false, true} {
			for _, strict := range []bool{false, true} {
				root := buildRoot(t, cpy)
				if unsigned {
					// The parser makes any SIGN clause signed; a node built
					// another way may still say unsigned, and the layout gives
					// it the sign byte all the same.
					for _, n := range root.Children[0:1] {
						n.Pic.Signed = false
					}
					if root.Children[0].ElemLen != 4 {
						t.Fatalf("unsigned separate field laid out as %d bytes", root.Children[0].ElemLen)
					}
				}
				bhv := Behaviour{StrictOverpunch: strict}
				dec, err := encoding.NewDecoderWithPolicy(set.cp, encoding.TrimRight)
				if err != nil {
					t.Fatal(err)
				}
				raw, _ := encoding.NewDecoderWithPolicy(set.cp, encoding.TrimNone)
				opt := canon.Default()
				opt.CodePage = set.cp
				opt.StrictOverpunch = strict

				plan, ok := NewFlatPlan(root, dec, raw, encoding.TrimRight, bhv, root.RecordLength())
				if !ok {
					t.Fatal("no flat plan")
				}
				for _, c := range plan.cols {
					if c.kind == kZoned {
						t.Fatalf("SIGN SEPARATE column %s put on the zoned kernel (unsigned=%v)", c.node.Name, unsigned)
					}
				}

				for _, rec := range set.recs {
					label := fmt.Sprintf("%s/unsigned=%v/strict=%v/%s", set.cp, unsigned, strict, rec.name)
					want, werr := canon.DecodeOneRecord(root, rec.raw, dec, opt)
					got, gerr := parquetOneRecord(t, root, dec, bhv, rec.raw)
					col, cok := columnOneRecord(t, plan, rec.raw)
					if (werr == nil) != (gerr == nil) {
						t.Errorf("%s: canon err %v, parquet err %v", label, werr, gerr)
						continue
					}
					if werr != nil {
						if cok {
							t.Errorf("%s: column path accepted a record canon rejects (%v)", label, werr)
						}
						continue
					}
					for i, f := range []string{"u", "s"} {
						if fmt.Sprint(want[f]) != fmt.Sprint(got[i]) {
							t.Errorf("%s: %s canon %v, parquet %v", label, f, want[f], got[i])
						}
						if cok && fmt.Sprint(want[f]) != fmt.Sprint(col[i]) {
							t.Errorf("%s: %s canon %v, column path %v", label, f, want[f], col[i])
						}
					}
					if !cok {
						t.Errorf("%s: column path refused a record canon accepts", label)
					}
				}
			}
		}
	}
}

// parquetOneRecord writes rec through the record path and reads its two int32
// columns back.
func parquetOneRecord(t *testing.T, root *copybook.Node, dec *encoding.Decoder, bhv Behaviour, rec []byte) ([]int64, error) {
	t.Helper()
	var buf bytes.Buffer
	w, err := NewWriter(&buf, root, dec, compress.Codecs.Uncompressed, 16, bhv)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.WriteRecord(rec); err != nil {
		return nil, err
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	rdr, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatal(err)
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
	out := make([]int64, tbl.NumCols())
	for i := range out {
		out[i] = int64(tbl.Column(i).Data().Chunk(0).(*array.Int32).Value(0))
	}
	return out, nil
}

// columnOneRecord decodes rec through the column path; ok is false when the
// block was refused (the caller would replay it through the record path).
func columnOneRecord(t *testing.T, plan *FlatPlan, rec []byte) ([]int64, bool) {
	t.Helper()
	var r arrow.Record
	r, ok := plan.DecodeBlock(rec, 1, &Scratch{})
	if !ok {
		return nil, false
	}
	defer r.Release()
	out := make([]int64, r.NumCols())
	for i := range out {
		out[i] = int64(r.Column(i).(*array.Int32).Value(0))
	}
	return out, true
}
