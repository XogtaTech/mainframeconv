package convert

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"

	"github.com/xogtatech/mainframeconv/config"
)

// The column path's Parquet writer used to allocate from the same buffer pool
// as the decoded blocks. Under concurrent writers — every sharded run — a
// page's min/max statistics were sometimes encoded from a buffer the pool had
// already handed to another writer and cleared, so one input produced files
// that differed run to run, with wrong statistics in some of them. Measured on
// the old code: about one three-shard run in four; forty runs of 24 small
// shards here failed on the old code every time they were tried.
func TestShardedColumnPathIsDeterministic(t *testing.T) {
	dir := t.TempDir()
	cb := filepath.Join(dir, "rec.cpy")
	data := filepath.Join(dir, "rec.dat")
	if err := os.WriteFile(cb, []byte(fastCopybook), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(data, fastData(240, nil), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := config.Default()
	cfg.FastPath = true
	var want []string
	for run := 0; run < 40; run++ {
		out := filepath.Join(dir, "out", itoa(run))
		if _, err := RunFilesSharded(cb, data, out, cfg, 24); err != nil {
			t.Fatal(err)
		}
		var got []string
		for i := 0; i < 24; i++ {
			b, err := os.ReadFile(filepath.Join(out, fmt.Sprintf("part-%05d.parquet", i)))
			if err != nil {
				t.Fatal(err)
			}
			sum := sha256.Sum256(b)
			got = append(got, string(sum[:]))
		}
		if want == nil {
			want = got
			continue
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("run %d: part %d differs from run 0's", run, i)
			}
		}
	}
}

// Duplicate sibling names are made unique on the column path as on the record
// path, so the two never name a column differently.
func TestColumnPathNamesDuplicatesLikeRecordPath(t *testing.T) {
	const cb = `
       01  REC.
           05  CUST-ID   PIC X(3).
           05  CUST_ID   PIC X(3).
           05  AMT       PIC S9(5) COMP-3.
`
	rec := []byte{0xC1, 0xC2, 0xC3, 0xC4, 0xC5, 0xC6, 0x00, 0x12, 0x3C}
	data := bytes.Repeat(rec, 10)
	names := func(fast bool) []string {
		cfg := config.Default()
		cfg.FastPath = fast
		s := &sink{}
		if _, err := RunShardedWithConfig(cb, bytes.NewReader(data), s.open, 0, cfg); err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, f := range readTable(t, s.bufs[0].Bytes()).Schema().Fields() {
			out = append(out, f.Name)
		}
		return out
	}
	rec1, col := names(false), names(true)
	if strings.Join(rec1, ",") != "cust_id,cust_id2,amt" || strings.Join(col, ",") != strings.Join(rec1, ",") {
		t.Fatalf("record path %v, column path %v; want [cust_id cust_id2 amt] on both", rec1, col)
	}
}

// failed_output=keep leaves the valid partial file a failed run wrote; the
// default removes it.
func TestFailedOutputPolicy(t *testing.T) {
	dir := t.TempDir()
	cb := filepath.Join(dir, "rec.cpy")
	data := filepath.Join(dir, "rec.dat")
	if err := os.WriteFile(cb, []byte(fastCopybook), 0o600); err != nil {
		t.Fatal(err)
	}
	bad := fastData(50, func(i int, rec []byte) {
		if i == 30 {
			rec[18] = 0xAB // invalid packed nibble
		}
	})
	if err := os.WriteFile(data, bad, 0o600); err != nil {
		t.Fatal(err)
	}
	for _, keep := range []bool{false, true} {
		cfg, err := config.FromOptions(map[string]string{"failed_output": map[bool]string{false: "delete", true: "keep"}[keep]})
		if err != nil {
			t.Fatal(err)
		}
		out := filepath.Join(dir, "out.parquet")
		if _, err := RunFilesWithConfig(cb, data, out, cfg); err == nil {
			t.Fatal("the run must fail on record 31")
		}
		b, err := os.ReadFile(out)
		switch {
		case !keep && err == nil:
			t.Fatal("failed_output=delete left the output in place")
		case keep && err != nil:
			t.Fatalf("failed_output=keep removed the output: %v", err)
		case keep:
			if n := readTable(t, b).NumRows(); n != 30 {
				t.Fatalf("kept output has %d rows, want the 30 before the bad record", n)
			}
			_ = os.Remove(out)
		}
	}
}

// The programmatic Parquet hooks are refused for a row-oriented format rather
// than silently not applied.
func TestParquetHooksRefusedForOtherFormats(t *testing.T) {
	data := fastData(3, nil)
	for name, mut := range map[string]func(*config.Config){
		"transform":   func(c *config.Config) { c.Transform = func(r arrow.Record) (arrow.Record, error) { return r, nil } },
		"add-columns": func(c *config.Config) { c.AddColumns = []config.AddedColumn{{Name: "x", Value: "y"}} },
		"field-ids":   func(c *config.Config) { c.IcebergFieldIDs = true },
	} {
		cfg := config.Default()
		cfg.OutputFormat = "jsonl"
		mut(&cfg)
		var out bytes.Buffer
		if _, err := RunWithConfig(fastCopybook, bytes.NewReader(data), &out, cfg); err == nil ||
			!strings.Contains(err.Error(), "Parquet output only") {
			t.Errorf("%s with jsonl: err = %v, want a refusal", name, err)
		}
	}
	// Rename and Drop work on the tree, so they apply to every format.
	cfg := config.Default()
	cfg.OutputFormat = "jsonl"
	cfg.Rename = map[string]string{"f_name": "name"}
	cfg.Drop = []string{"f_note"}
	var out bytes.Buffer
	if _, err := RunWithConfig(fastCopybook, bytes.NewReader(data), &out, cfg); err != nil {
		t.Fatal(err)
	}
	if s := out.String(); !strings.Contains(s, `"name":`) || strings.Contains(s, "f_note") || strings.Contains(s, "f_name") {
		t.Fatalf("jsonl with rename/drop:\n%s", s)
	}
}

// Parted output now applies Rename and Drop as every other path does, and is
// refused for a format it does not write.
func TestPartedRenameDropAndFormat(t *testing.T) {
	dir := t.TempDir()
	cb := filepath.Join(dir, "rec.cpy")
	data := filepath.Join(dir, "rec.dat")
	if err := os.WriteFile(cb, []byte(fastCopybook), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(data, fastData(20, nil), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := config.Default()
	cfg.Rename = map[string]string{"f_name": "name"}
	cfg.Drop = []string{"f_note"}
	out := filepath.Join(dir, "parts")
	if _, err := RunFilesParted(cb, data, out, cfg, 1); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(filepath.Join(out, "part-00000.parquet"))
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, f := range readTable(t, b).Schema().Fields() {
		got = append(got, f.Name)
	}
	if strings.Join(got, ",") != "f_id,name,f_amt,f_qty,f_bin" {
		t.Fatalf("parted columns %v", got)
	}

	cfg = config.Default()
	cfg.OutputFormat = "avro"
	if _, err := RunFilesParted(cb, data, filepath.Join(dir, "avro"), cfg, 1); err == nil {
		t.Fatal("parted output with output_format=avro must be refused: it writes Parquet")
	}
}

// Index slicing computes record boundaries from the framing. A fixed-format
// file whose record lengths come from a field in the record cannot be sliced
// that way; it used to be cut at the layout's nominal length.
func TestIndexSliceRefusesContentSizedRecords(t *testing.T) {
	dir := t.TempDir()
	cb := filepath.Join(dir, "rec.cpy")
	data := filepath.Join(dir, "rec.dat")
	if err := os.WriteFile(cb, []byte(fastCopybook), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(data, fastData(10, nil), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := config.Default()
	cfg.RecordLengthField = "F-ID"
	_, err := RunFilesIndexSlice(cb, data, filepath.Join(dir, "out.parquet"), cfg, 0, 2)
	if err == nil || !strings.Contains(err.Error(), "index slicing") {
		t.Fatalf("err = %v, want the refusal", err)
	}
}
