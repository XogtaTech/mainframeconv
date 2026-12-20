package parquetw

import (
	"bytes"
	"context"
	"io"
	"math/big"
	"math/rand" // nosemgrep: go.lang.security.audit.crypto.math_random.math-random-used -- test only: seeded random data for reproducible tests
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/xogtatech/gomainframe/copybook"
	"github.com/xogtatech/gomainframe/decode"
	"github.com/xogtatech/gomainframe/encoding"
)

// Property tests: each column kernel is compared with the record-at-a-time
// decoder it replaces, on random inputs including invalid ones. A kernel may
// only report "bad" when the old decoder returns an error, and must agree with
// it on the value otherwise.

func randCell(r *rand.Rand, n int, mode int) []byte {
	b := make([]byte, n)
	for i := range b {
		switch mode {
		case 0: // anything
			b[i] = byte(r.Intn(256))
		case 1: // mostly valid zoned digits
			b[i] = 0xF0 | byte(r.Intn(10))
			if r.Intn(40) == 0 {
				b[i] = byte(r.Intn(256))
			}
		default: // mostly valid packed nibbles
			b[i] = byte(r.Intn(10))<<4 | byte(r.Intn(10))
			if r.Intn(60) == 0 {
				b[i] = byte(r.Intn(256))
			}
		}
	}
	return b
}

func TestZonedKernelMatchesDecodeZoned(t *testing.T) {
	r := rand.New(rand.NewSource(1))
	cases := 0
	for ln := 1; ln <= 18; ln++ {
		for _, signed := range []bool{false, true} {
			for _, lead := range []bool{false, true} {
				for it := 0; it < 300; it++ {
					cell := randCell(r, ln, it%2)
					if signed && it%3 == 0 { // exercise every sign zone
						k := ln - 1
						if lead {
							k = 0
						}
						cell[k] = byte(r.Intn(16))<<4 | byte(r.Intn(10))
					}
					want, err := decode.DecodeZoned(cell, signed, lead)
					dst := make([]int64, 1)
					bad := zonedKernel(cell, ln, 0, ln, 1, signed, lead, dst)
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
	t.Logf("%d zoned cases", cases)
}

func TestPackedKernelMatchesDecodePacked(t *testing.T) {
	r := rand.New(rand.NewSource(2))
	cases := 0
	for ln := 1; ln <= 9; ln++ {
		for _, signed := range []bool{false, true} {
			for _, up := range []bool{false, true} {
				for it := 0; it < 600; it++ {
					cell := randCell(r, ln, 2)
					if it%3 != 0 { // a valid sign nibble most of the time
						cell[ln-1] = cell[ln-1]&0xF0 | []byte{0xA, 0xB, 0xC, 0xD, 0xE, 0xF}[r.Intn(6)]
					}
					var want *big.Int
					var err error
					if up {
						want, err = decode.DecodePackedUnsigned(cell)
					} else {
						want, err = decode.DecodePacked(cell, signed)
					}
					dst := make([]int64, 1)
					bad := packedKernel(cell, ln, 0, ln, 1, signed, up, dst)
					if (err != nil) != bad {
						t.Fatalf("len %d signed %v up %v % x: err=%v bad=%v", ln, signed, up, cell, err, bad)
					}
					if err == nil && dst[0] != want.Int64() {
						t.Fatalf("len %d signed %v up %v % x: got %d want %s", ln, signed, up, cell, dst[0], want)
					}
					cases++
				}
			}
		}
	}
	t.Logf("%d packed cases", cases)
}

func TestBinaryKernelMatchesDecodeBinary(t *testing.T) {
	r := rand.New(rand.NewSource(3))
	cases := 0
	for ln := 1; ln <= 8; ln++ {
		for _, signed := range []bool{false, true} {
			for _, little := range []bool{false, true} {
				for it := 0; it < 500; it++ {
					cell := randCell(r, ln, 0)
					if it%5 == 0 { // edges
						for i := range cell {
							cell[i] = []byte{0x00, 0xFF, 0x7F, 0x80}[r.Intn(4)]
						}
					}
					want, err := decode.DecodeBinaryEndian(cell, signed, !little)
					if err != nil {
						t.Fatal(err)
					}
					dst := make([]int64, 1)
					binaryKernel(cell, ln, 0, ln, 1, signed, little, dst)
					// The old path stores want.Int64() (int64 and int32 columns, low
					// bits for an out-of-range unsigned 8-byte value) or the full
					// value as decimal128.
					if dst[0] != want.Int64() {
						t.Fatalf("len %d signed %v little %v % x: got %d want %s", ln, signed, little, cell, dst[0], want)
					}
					if int32(dst[0]) != int32(want.Int64()) {
						t.Fatalf("int32 narrowing differs")
					}
					// decimal128: lo/hi as the plan stores them.
					lo, hi := uint64(dst[0]), uint64(dst[0]>>63)
					if !signed && ln == 8 {
						hi = 0
					}
					got := decimal128.New(int64(hi), lo)
					if got != decimal128.FromBigInt(want) {
						t.Fatalf("decimal128 differs for % x signed %v: %v vs %v", cell, signed, got, decimal128.FromBigInt(want))
					}
					cases++
				}
			}
		}
	}
	t.Logf("%d binary cases", cases)
}

func TestTextColumnMatchesDecoderString(t *testing.T) {
	r := rand.New(rand.NewSource(4))
	pages := []string{"cp037", "cp500", "cp1047", "cp1140", "cp1148", "latin1", "ascii", "windows-1252"}
	policies := []encoding.TrimPolicy{encoding.TrimBoth, encoding.TrimLeft, encoding.TrimRight, encoding.TrimNone, encoding.TrimKeepAll}
	cases := 0
	for _, page := range pages {
		raw, err := encoding.NewDecoderWithPolicy(page, encoding.TrimNone)
		if err != nil {
			t.Fatalf("%s: %v", page, err)
		}
		for _, pol := range policies {
			dec, err := encoding.NewDecoderWithPolicy(page, pol)
			if err != nil {
				t.Fatal(err)
			}
			p := &FlatPlan{tt: buildTextTab(raw, pol), stride: 0}
			for _, ln := range []int{1, 2, 3, 8, 30} {
				p.stride = ln + 3
				const n = 64
				buf := make([]byte, p.stride*n)
				for i := range buf {
					switch r.Intn(4) {
					case 0:
						buf[i] = 0x40 // EBCDIC space
					case 1:
						buf[i] = 0x00
					case 2:
						buf[i] = 0x20
					default:
						buf[i] = byte(r.Intn(256))
					}
				}
				c := &flatCol{kind: kText, off: 2, ln: ln}
				arr := p.textColumn(c, buf, n).(*array.String)
				for i := 0; i < n; i++ {
					want := dec.String(buf[i*p.stride+2 : i*p.stride+2+ln])
					if arr.Value(i) != want {
						t.Fatalf("%s policy %d len %d row %d: got %q want %q", page, pol, ln, i, arr.Value(i), want)
					}
					cases++
				}
				arr.Release()
			}
		}
	}
	t.Logf("%d text cells", cases)
}

const flatCopybook = `
       01  REC.
           05  A-TEXT      PIC X(12).
           05  A-ID        PIC 9(10).
           05  A-CUST      PIC S9(9) COMP-3.
           05  A-DATE      PIC 9(8).
           05  A-AMT       PIC S9(9)V99 COMP-3.
           05  A-BAL       PIC S9(11)V99 COMP-3.
           05  A-FEE       PIC S9(5)V99.
           05  A-LEAD      PIC S9(5) SIGN IS LEADING.
           05  A-UPK       PIC 9(5) COMP-3.
           05  A-U3        PIC 9(7) COMP-3U.
           05  A-B2        PIC S9(4) COMP.
           05  A-B2U       PIC 9(4) COMP.
           05  A-B4        PIC S9(9) COMP.
           05  A-B8        PIC S9(18) COMP.
           05  A-B8U       PIC 9(18) COMP.
           05  A-B8D       PIC 9(11)V99 COMP.
           05  A-LE        PIC S9(9) COMP-9.
           05  A-F1        COMP-1.
           05  A-F2        COMP-2.
           05  A-BIG       PIC S9(20) COMP-3.
           05  A-ZBIG      PIC 9(20).
           05  A-ARR       PIC X(3) OCCURS 3 TIMES.
           05  A-GRP.
               10  G-X     PIC X(4).
               10  G-N     PIC S9(4) COMP-3.
           05  A-PSC       PIC 9(3)PP.
           05  A-NOTE      PIC X(30).
           05  FILLER      PIC X(4).
`

// fieldGen fills a record with mostly valid data; badRate is the chance per
// field of garbage bytes.
func fillRecord(r *rand.Rand, root *copybook.Node, rec []byte, badRate float64) {
	var walk func(n *copybook.Node, base int)
	walk = func(n *copybook.Node, base int) {
		for _, c := range n.Children {
			if c.IsGroup() {
				walk(c, base+c.Offset)
				continue
			}
			for k := 0; k < max(c.Occurs, 1); k++ {
				off := base + c.Offset + k*c.ElemLen
				cell := rec[off : off+c.ElemLen]
				fillCell(r, c, cell, badRate)
			}
		}
	}
	walk(root, 0)
}

func fillCell(r *rand.Rand, c *copybook.Node, cell []byte, badRate float64) {
	if r.Float64() < badRate {
		for i := range cell {
			cell[i] = byte(r.Intn(256))
		}
		return
	}
	switch {
	case c.Pic == nil: // float: any finite bytes (NaN compares unequal to itself)
		for i := range cell {
			cell[i] = byte(r.Intn(256))
		}
		cell[0] &= 0x3F
	case c.Pic.Category == copybook.CatAlnum:
		for i := range cell {
			switch r.Intn(5) {
			case 0:
				cell[i] = 0x40
			default:
				cell[i] = byte(r.Intn(256))
			}
		}
		if r.Intn(4) == 0 { // a typical space-padded value
			for i := 3 + r.Intn(3); i < len(cell); i++ {
				cell[i] = 0x40
			}
		}
	case c.Usage == copybook.Display:
		for i := range cell {
			cell[i] = 0xF0 | byte(r.Intn(10))
		}
		if c.Pic.Signed {
			k := len(cell) - 1
			if c.SignLeading {
				k = 0
			}
			cell[k] = []byte{0xC0, 0xD0, 0xF0}[r.Intn(3)] | cell[k]&0x0F
		}
	case c.Usage == copybook.Packed:
		for i := range cell {
			cell[i] = byte(r.Intn(10))<<4 | byte(r.Intn(10))
		}
		if !c.PackedUnsigned {
			cell[len(cell)-1] = cell[len(cell)-1]&0xF0 | []byte{0xC, 0xD, 0xF, 0xA, 0xB, 0xE}[r.Intn(6)]
		}
	default: // binary
		for i := range cell {
			cell[i] = byte(r.Intn(256))
		}
		if r.Intn(3) == 0 {
			for i := range cell {
				cell[i] = []byte{0, 0xFF}[r.Intn(2)]
			}
		}
		if !c.Pic.Signed && len(cell) == 8 && !c.NativeBinary {
			// PIC 9(18) COMP holds at most 18 digits, below 2^63: a value
			// past int64 is one its PICTURE refuses (the bad-rate path
			// still makes some, which both writers refuse).
			top := 0
			if c.BinaryLittleEndian {
				top = 7
			}
			cell[top] &= 0x7F
		}
	}
}

// slowBatch decodes recs with the record-at-a-time Writer and returns the
// Arrow record it would have written, or the first error.
func slowBatch(t *testing.T, root *copybook.Node, dec *encoding.Decoder, bhv Behaviour, recs [][]byte) (arrow.Record, error) {
	t.Helper()
	var got arrow.Record
	bhv.Transform = func(rec arrow.Record) (arrow.Record, error) {
		rec.Retain()
		got = rec
		return rec, nil
	}
	w, err := NewWriter(io.Discard, root, dec, compress.Codecs.Snappy, len(recs)+1, bhv)
	if err != nil {
		t.Fatal(err)
	}
	for _, rc := range recs {
		if err := w.WriteRecord(rc); err != nil {
			// Not closed: a record that fails part-way leaves the builders
			// ragged (a pre-existing property of the record writer), and Close
			// would panic building the batch.
			return nil, err
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return got, nil
}

func TestFlatPlanMatchesRecordWriter(t *testing.T) {
	root := buildRoot(t, flatCopybook)
	copybook.ResolveFillers(root, false, false)
	recLen := root.RecordLength()
	for _, tc := range []struct {
		name string
		bhv  Behaviour
		pol  encoding.TrimPolicy
	}{
		{"default", Behaviour{}, encoding.TrimBoth},
		{"trim-right", Behaviour{}, encoding.TrimRight},
		{"strict-decimal", Behaviour{StrictDecimal: true}, encoding.TrimBoth},
		{"display-string", Behaviour{DisplayString: true}, encoding.TrimBoth},
		{"field-error-null", Behaviour{OnFieldErrorNull: true}, encoding.TrimNone},
		{"iceberg-ids", Behaviour{IcebergFieldIDs: true}, encoding.TrimBoth},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if !FlatEligible(root, tc.bhv, false) {
				t.Fatal("not eligible")
			}
			dec, _ := encoding.NewDecoderWithPolicy("cp037", tc.pol)
			if tc.bhv.IcebergFieldIDs && !groupFieldIDsReachParquet() {
				// This copybook has an OCCURS (a list), whose IDs the linked
				// arrow-go would drop: both writers refuse rather than write
				// an incomplete set. The comparison runs under a newer one.
				if _, err := NewWriter(io.Discard, root, dec, compress.Codecs.Snappy, 0, tc.bhv); err == nil {
					t.Fatal("record writer numbered a nested schema it cannot write IDs for")
				}
				if _, err := NewFlatWriter(io.Discard, root, dec, compress.Codecs.Snappy, 0, tc.bhv); err == nil {
					t.Fatal("column writer numbered a nested schema it cannot write IDs for")
				}
				return
			}
			raw, _ := encoding.NewDecoderWithPolicy("cp037", encoding.TrimNone)
			plan, ok := NewFlatPlan(root, dec, raw, tc.pol, tc.bhv, recLen)
			if !ok {
				t.Fatal("no plan")
			}
			kinds := map[colKind]int{}
			for _, c := range plan.cols {
				kinds[c.kind]++
			}
			if tc.name == "default" && (kinds[kText] == 0 || kinds[kZoned] == 0 || kinds[kPacked] == 0 || kinds[kBinary] == 0 || kinds[kGeneric] == 0) {
				t.Fatalf("copybook does not exercise every kernel: %v", kinds)
			}
			r := rand.New(rand.NewSource(7))
			var sc Scratch
			agreed, declined := 0, 0
			for it := 0; it < 400; it++ {
				n := 1 + r.Intn(40)
				badRate := 0.0
				if it%4 == 3 {
					badRate = 0.02
				}
				recs := make([][]byte, n)
				buf := make([]byte, n*recLen)
				for i := range recs {
					recs[i] = buf[i*recLen : (i+1)*recLen]
					fillRecord(r, root, recs[i], badRate)
				}
				want, werr := slowBatch(t, root, dec, tc.bhv, recs)
				got, ok := plan.DecodeBlock(buf, n, &sc)
				switch {
				case werr != nil && tc.bhv.OnFieldErrorNull:
					t.Fatalf("field-error-null still errored: %v", werr)
				case werr != nil:
					if ok {
						got.Release()
						t.Fatalf("iteration %d: record writer failed (%v) but the column path accepted the block", it, werr)
					}
					declined++
				case !ok:
					// A block the record writer accepts may be declined only when a
					// kernel saw an invalid cell and the field-error policy nulls it.
					if !tc.bhv.OnFieldErrorNull {
						t.Fatalf("iteration %d: record writer accepted the block but the column path declined it", it)
					}
					want.Release()
					declined++
				default:
					if !array.RecordEqual(want, got) {
						for c := 0; c < int(want.NumCols()); c++ {
							if !array.Equal(want.Column(c), got.Column(c)) {
								for i := 0; i < int(want.NumRows()); i++ {
									if !array.SliceEqual(want.Column(c), int64(i), int64(i+1), got.Column(c), int64(i), int64(i+1)) {
										t.Fatalf("iteration %d col %d (%s) row %d: want %v got %v", it, c, want.ColumnName(c), i,
											want.Column(c).ValueStr(i), got.Column(c).ValueStr(i))
									}
								}
							}
						}
						t.Fatalf("iteration %d: records differ", it)
					}
					if !want.Schema().Equal(got.Schema()) {
						t.Fatalf("schema differs:\n%v\n%v", want.Schema(), got.Schema())
					}
					want.Release()
					got.Release()
					agreed++
				}
			}
			t.Logf("%d blocks identical, %d declined", agreed, declined)
			if agreed < 100 {
				t.Fatalf("too few valid blocks to mean anything: %d", agreed)
			}
		})
	}
}

// A handful of exact-value checks, so the equivalence above cannot pass by both
// sides being wrong in the same way.
func TestFlatPlanKnownValues(t *testing.T) {
	root := buildRoot(t, `
       01  R.
           05  T   PIC X(6).
           05  N   PIC S9(5)V99.
           05  P   PIC S9(5) COMP-3.
           05  D   PIC 9(8).
           05  B   PIC S9(4) COMP.
`)
	dec, _ := encoding.NewDecoderWithPolicy("cp037", encoding.TrimRight)
	raw, _ := encoding.NewDecoderWithPolicy("cp037", encoding.TrimNone)
	plan, ok := NewFlatPlan(root, dec, raw, encoding.TrimRight, Behaviour{}, root.RecordLength())
	if !ok {
		t.Fatal("no plan")
	}
	rec := []byte{
		0xC8, 0x85, 0x93, 0x93, 0x96, 0x40, // "Hello "
		0xF0, 0xF0, 0xF1, 0xF2, 0xF3, 0xF4, 0xD5, // -12345.. zoned, trailing D5 => -(...5)
		0x12, 0x34, 0x5D, // -12345
		0xF2, 0xF0, 0xF2, 0xF6, 0xF1, 0xF1, 0xF0, 0xF4, // 20261104
		0xFF, 0x38, // -200
	}
	rb, ok := plan.DecodeBlock(rec, 1, &Scratch{})
	if !ok {
		t.Fatal("declined")
	}
	defer rb.Release()
	if s := rb.Column(0).(*array.String).Value(0); s != "Hello" {
		t.Errorf("text %q", s)
	}
	if v := rb.Column(1).(*array.Decimal128).Value(0); v != decimal128.FromI64(-12345) {
		t.Errorf("zoned %v", v)
	}
	if v := rb.Column(2).(*array.Int32).Value(0); v != -12345 {
		t.Errorf("packed %v", v)
	}
	if v := rb.Column(3).(*array.Int32).Value(0); v != 20261104 {
		t.Errorf("date %v", v)
	}
	if v := rb.Column(4).(*array.Int32).Value(0); v != -200 {
		t.Errorf("binary %v", v)
	}
}

// FlatWriter must produce a readable file whose rows equal the record writer's,
// including when a declined block is replayed between fast blocks.
func TestFlatWriterRoundTrip(t *testing.T) {
	root := buildRoot(t, flatCopybook)
	copybook.ResolveFillers(root, false, false)
	recLen := root.RecordLength()
	dec, _ := encoding.NewDecoderWithPolicy("cp037", encoding.TrimBoth)
	raw, _ := encoding.NewDecoderWithPolicy("cp037", encoding.TrimNone)
	plan, _ := NewFlatPlan(root, dec, raw, encoding.TrimBoth, Behaviour{}, recLen)

	r := rand.New(rand.NewSource(11))
	var all [][]byte
	var fastOut, slowOut bytes.Buffer
	fw, err := NewFlatWriter(&fastOut, root, dec, compress.Codecs.Snappy, 8192, Behaviour{})
	if err != nil {
		t.Fatal(err)
	}
	var sc Scratch
	for blk := 0; blk < 12; blk++ {
		n := 50 + r.Intn(50)
		buf := make([]byte, n*recLen)
		for i := 0; i < n; i++ {
			fillRecord(r, root, buf[i*recLen:(i+1)*recLen], 0)
			all = append(all, buf[i*recLen:(i+1)*recLen])
		}
		if blk%4 == 3 { // replay this block record by record
			for i := 0; i < n; i++ {
				if err := fw.WriteRecord(buf[i*recLen : (i+1)*recLen]); err != nil {
					t.Fatal(err)
				}
			}
			if err := fw.Sync(); err != nil {
				t.Fatal(err)
			}
			continue
		}
		rec, ok := plan.DecodeBlock(buf, n, &sc)
		if !ok {
			t.Fatal("declined")
		}
		if err := fw.WriteBatch(rec); err != nil {
			t.Fatal(err)
		}
	}
	if err := fw.Close(); err != nil {
		t.Fatal(err)
	}
	sw, err := NewWriter(&slowOut, root, dec, compress.Codecs.Snappy, 8192, Behaviour{})
	if err != nil {
		t.Fatal(err)
	}
	for _, rc := range all {
		if err := sw.WriteRecord(rc); err != nil {
			t.Fatal(err)
		}
	}
	if err := sw.Close(); err != nil {
		t.Fatal(err)
	}
	a := readAll(t, fastOut.Bytes())
	b := readAll(t, slowOut.Bytes())
	defer a.Release()
	defer b.Release()
	if a.NumRows() != int64(len(all)) || b.NumRows() != a.NumRows() {
		t.Fatalf("rows %d / %d, want %d", a.NumRows(), b.NumRows(), len(all))
	}
	if !array.TableEqual(a, b) {
		t.Fatal("tables differ")
	}
}

func readAll(t *testing.T, b []byte) arrow.Table {
	t.Helper()
	rdr, err := file.NewParquetReader(bytes.NewReader(b))
	if err != nil {
		t.Fatalf("parquet reader: %v", err)
	}
	fr, err := pqarrow.NewFileReader(rdr, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	if err != nil {
		t.Fatalf("arrow reader: %v", err)
	}
	tbl, err := fr.ReadTable(context.Background())
	if err != nil {
		t.Fatalf("ReadTable: %v", err)
	}
	return tbl
}
