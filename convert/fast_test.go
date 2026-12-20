package convert

import (
	"bytes"
	"compress/gzip"
	"context"
	"io"
	"math/rand" // nosemgrep: go.lang.security.audit.crypto.math_random.math-random-used -- test only: seeded random data for reproducible tests
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"

	"github.com/xogtatech/mainframeconv/config"
)

const fastCopybook = `
       01  REC.
           05  F-ID      PIC 9(8).
           05  F-NAME    PIC X(10).
           05  F-AMT     PIC S9(7)V99 COMP-3.
           05  F-QTY     PIC S9(4).
           05  F-BIN     PIC S9(9) COMP.
           05  F-NOTE    PIC X(6).
`

const fastRecLen = 8 + 10 + 5 + 4 + 4 + 6

func fastRecord(r *rand.Rand, i int) []byte {
	b := make([]byte, 0, fastRecLen)
	for _, c := range []byte(strings.Repeat("0", 8-len(itoa(i))) + itoa(i)) {
		b = append(b, 0xF0|(c-'0'))
	}
	for k := 0; k < 10; k++ {
		if r.Intn(3) == 0 {
			b = append(b, 0x40)
		} else {
			b = append(b, byte(0x81+r.Intn(9))) // a-i
		}
	}
	for k := 0; k < 4; k++ {
		b = append(b, byte(r.Intn(10))<<4|byte(r.Intn(10)))
	}
	b = append(b, byte(r.Intn(10))<<4|[]byte{0xC, 0xD, 0xF}[r.Intn(3)])
	for k := 0; k < 3; k++ {
		b = append(b, 0xF0|byte(r.Intn(10)))
	}
	b = append(b, []byte{0xC0, 0xD0, 0xF0}[r.Intn(3)]|byte(r.Intn(10)))
	for k := 0; k < 4; k++ {
		b = append(b, byte(r.Intn(256)))
	}
	for k := 0; k < 6; k++ {
		b = append(b, byte(r.Intn(256)))
	}
	return b
}

func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	var s []byte
	for ; i > 0; i /= 10 {
		s = append([]byte{byte('0' + i%10)}, s...)
	}
	return string(s)
}

func fastData(n int, mutate func(i int, rec []byte)) []byte {
	r := rand.New(rand.NewSource(99))
	var out []byte
	for i := 0; i < n; i++ {
		rec := fastRecord(r, i)
		if mutate != nil {
			mutate(i, rec)
		}
		out = append(out, rec...)
	}
	return out
}

type sink struct{ bufs []*bytes.Buffer }

func (s *sink) open(n int) (io.WriteCloser, error) {
	for len(s.bufs) <= n {
		s.bufs = append(s.bufs, &bytes.Buffer{})
	}
	return nopWriteCloser{s.bufs[n]}, nil
}

func readTable(t *testing.T, b []byte) arrow.Table {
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

// runFast converts data with the column path on or off and returns the rows as
// one table (all shards, in shard order) with the error, if any.
func runFast(t *testing.T, fast bool, data []byte, target int64, mut func(*config.Config)) (arrow.Table, int, error) {
	t.Helper()
	cfg := config.Default()
	cfg.FastPath = fast
	cfg.FastPathBlockRows = testBlockRows
	cfg.ParquetSkip = true
	if mut != nil {
		mut(&cfg)
	}
	s := &sink{}
	stats, err := RunShardedWithConfig(fastCopybook, bytes.NewReader(data), s.open, target, cfg)
	rows := 0
	t.Logf("fast=%v: %d shard(s)", fast, len(stats))
	var tables []arrow.Table
	for i, st := range stats {
		rows += st.Rows
		if st.Rows > 0 {
			tables = append(tables, readTable(t, s.bufs[i].Bytes()))
		}
	}
	if len(tables) == 0 {
		return nil, rows, err
	}
	var recs []arrow.Record
	for _, tb := range tables {
		tr := array.NewTableReader(tb, 1<<20)
		for tr.Next() {
			r := tr.Record()
			r.Retain()
			recs = append(recs, r)
		}
		tr.Release()
	}
	return array.NewTableFromRecords(recs[0].Schema(), recs), rows, err
}

func sameTables(t *testing.T, a, b arrow.Table) {
	t.Helper()
	if a == nil || b == nil {
		if a != b {
			t.Fatalf("one side has no rows: %v / %v", a, b)
		}
		return
	}
	if a.NumRows() != b.NumRows() {
		t.Fatalf("rows %d vs %d", a.NumRows(), b.NumRows())
	}
	if !a.Schema().Equal(b.Schema()) {
		t.Fatalf("schema differs:\n%v\n%v", a.Schema(), b.Schema())
	}
	if !array.TableEqual(a, b) {
		t.Fatal("tables differ")
	}
}

func TestFastPathEqualsRecordPath(t *testing.T) {
	setBlockRows(t, 97) // many blocks, none aligned to anything
	for _, n := range []int{0, 1, 96, 97, 98, 1000} {
		data := fastData(n, nil)
		a, ra, ea := runFast(t, false, data, 0, nil)
		b, rb, eb := runFast(t, true, data, 0, nil)
		if ea != nil || eb != nil || ra != n || rb != n {
			t.Fatalf("n=%d: rows %d/%d err %v/%v", n, ra, rb, ea, eb)
		}
		sameTables(t, a, b)
	}
}

func TestFastPathTruncatedFinalRecord(t *testing.T) {
	setBlockRows(t, 50)
	for _, tail := range []int{1, 7, fastRecLen - 1} {
		data := append(fastData(130, nil), fastData(1, nil)[:tail]...)
		a, ra, ea := runFast(t, false, data, 0, nil)
		b, rb, eb := runFast(t, true, data, 0, nil)
		// Both stop with the record reader's own verdict on the tail. Neither
		// reports the shard's rows (the output is abandoned), so the error is
		// what there is to compare.
		if ea == nil || eb == nil || ea.Error() != eb.Error() || ra != rb {
			t.Fatalf("tail %d: rows %d/%d err %v / %v", tail, ra, rb, ea, eb)
		}
		if !strings.Contains(eb.Error(), "reading record 131") {
			t.Fatalf("unexpected error: %v", eb)
		}
		sameTables(t, a, b)
	}
}

func TestFastPathInvalidCells(t *testing.T) {
	setBlockRows(t, 40)
	// Invalid packed nibble in F-AMT, invalid zoned digit in F-QTY, bad packed sign.
	bad := func(i int, rec []byte) {
		switch i {
		case 41:
			rec[18] = 0xAB
		case 77:
			rec[18+5+3] = 0xFA
		case 120:
			rec[18+4] = rec[18+4]&0xF0 | 0x3
		}
	}
	data := fastData(200, bad)
	// on_record_error=skip and halt are covered by TestInvalidDataPolicies.
	for _, mode := range []struct {
		name string
		mut  func(*config.Config)
	}{
		{"field-null", func(c *config.Config) { c.OnFieldError = "null" }},
	} {
		t.Run(mode.name, func(t *testing.T) {
			a, ra, ea := runFast(t, false, data, 0, mode.mut)
			b, rb, eb := runFast(t, true, data, 0, mode.mut)
			if ea != nil || eb != nil {
				t.Fatalf("errors: %v / %v", ea, eb)
			}
			if ra != rb {
				t.Fatalf("rows %d vs %d", ra, rb)
			}
			sameTables(t, a, b)
			t.Logf("%d rows", ra)
		})
	}
}

func TestFastPathSharded(t *testing.T) {
	setBlockRows(t, 64)
	data := fastData(3000, nil)
	a, ra, ea := runFast(t, false, data, 4000, nil)
	b, rb, eb := runFast(t, true, data, 4000, nil)
	if ea != nil || eb != nil || ra != 3000 || rb != 3000 {
		t.Fatalf("rows %d/%d err %v/%v", ra, rb, ea, eb)
	}
	// Shard boundaries differ (they follow bytes written); the rows in order do not.
	sameTables(t, a, b)
}

func TestFastPathGzipInput(t *testing.T) {
	data := fastData(300, nil)
	var gz bytes.Buffer
	zw := gzip.NewWriter(&gz)
	zw.Write(data)
	zw.Close()
	a, ra, ea := runFast(t, false, gz.Bytes(), 0, nil)
	b, rb, eb := runFast(t, true, gz.Bytes(), 0, nil)
	if ea != nil || eb != nil || ra != 300 || rb != 300 {
		t.Fatalf("rows %d/%d err %v/%v", ra, rb, ea, eb)
	}
	sameTables(t, a, b)
}

func TestFastPathIneligibleStaysOnRecordPath(t *testing.T) {
	data := fastData(10, nil)
	for name, mut := range map[string]func(*config.Config){
		"record-id":      func(c *config.Config) { c.GenerateRecordId = true },
		"null-detection": func(c *config.Config) { c.ImprovedNullDetection = true },
	} {
		cfg := config.Default()
		cfg.FastPath = true
		mut(&cfg)
		s := &sink{}
		stats, err := RunShardedWithConfig(fastCopybook, bytes.NewReader(data), s.open, 0, cfg)
		if err != nil || len(stats) != 1 || stats[0].Rows != 10 {
			t.Fatalf("%s: %v %v", name, stats, err)
		}
	}
}

// testBlockRows is the column path's block size for the test that set it.
var testBlockRows int

func setBlockRows(t *testing.T, n int) {
	t.Helper()
	old := testBlockRows
	testBlockRows = n
	t.Cleanup(func() { testBlockRows = old })
}
