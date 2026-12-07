package convert

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/linkedin/goavro/v2"

	"github.com/xogtatech/mainframeconv/config"
)

// COMP-3U has no sign nibble, so all six nibbles of 01 23 45 are digits. The
// Parquet and Avro writers read the last one as a sign and wrote 1234, while
// the text formats, which decode through gomainframe's canon, wrote 12345.
func TestPackedUnsignedKeepsItsLastDigit(t *testing.T) {
	const cb = "       01  R.\n           05  A  PIC 9(5) COMP-3U.\n"
	data := []byte{0x01, 0x23, 0x45}

	// Parquet.
	{
		cfg := baseConfig("parquet")
		var out bytes.Buffer
		if _, err := RunWithConfig(cb, bytes.NewReader(data), &out, cfg); err != nil {
			t.Fatal(err)
		}
		got := parquetColumn(t, out.Bytes(), "a")
		if got != "[12345]" {
			t.Errorf("parquet: a = %s, want [12345]", got)
		}
	}

	// Avro.
	{
		var out bytes.Buffer
		if _, err := RunWithConfig(cb, bytes.NewReader(data), &out, baseConfig("avro")); err != nil {
			t.Fatal(err)
		}
		r, err := goavro.NewOCFReader(bytes.NewReader(out.Bytes()))
		if err != nil {
			t.Fatal(err)
		}
		if !r.Scan() {
			t.Fatal("avro: no record")
		}
		v, err := r.Read()
		if err != nil {
			t.Fatal(err)
		}
		if got := fmt.Sprint(unionValue(v.(map[string]any)["a"])); got != "12345" {
			t.Errorf("avro: a = %s, want 12345", got)
		}
	}

	// JSON lines, which was already right: the reference.
	{
		var out bytes.Buffer
		if _, err := RunWithConfig(cb, bytes.NewReader(data), &out, baseConfig("jsonl")); err != nil {
			t.Fatal(err)
		}
		var row map[string]any
		if err := json.Unmarshal(bytes.TrimSpace(out.Bytes()), &row); err != nil {
			t.Fatal(err)
		}
		if got := fmt.Sprint(row["a"]); got != "12345" {
			t.Errorf("jsonl: a = %s, want 12345", got)
		}
	}
}

// Parted output is Parquet, which cannot skip a record. It used to accept
// on_record_error=skip anyway: the first bad record poisoned the writer, every
// later one was counted as skipped, and the run succeeded over empty parts.
func TestPartedRefusesSkip(t *testing.T) {
	dir := t.TempDir()
	cbp := filepath.Join(dir, "r.cpy")
	if err := os.WriteFile(cbp, []byte("       01  R.\n           05  A  PIC X(2).\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	dp := filepath.Join(dir, "r.dat")
	if err := os.WriteFile(dp, []byte{0xC1, 0xC1}, 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := config.Default()
	cfg.OnRecordError = "skip"
	_, err := RunFilesParted(cbp, dp, filepath.Join(dir, "parts"), cfg, 1)
	if err == nil || !strings.Contains(err.Error(), "on_record_error=skip") {
		t.Fatalf("RunFilesParted with skip: err = %v, want the refusal", err)
	}
}

// parquetColumn reads a Parquet file back with Arrow and renders one column.
func parquetColumn(t *testing.T, b []byte, name string) string {
	t.Helper()
	r, err := file.NewParquetReader(bytes.NewReader(b))
	if err != nil {
		t.Fatal(err)
	}
	fr, err := pqarrow.NewFileReader(r, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	if err != nil {
		t.Fatal(err)
	}
	tbl, err := fr.ReadTable(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer tbl.Release()
	for i := 0; i < int(tbl.NumCols()); i++ {
		if tbl.Column(i).Name() == name {
			var s string
			for _, ch := range tbl.Column(i).Data().Chunks() {
				s += ch.String()
			}
			return s
		}
	}
	t.Fatalf("no column %q", name)
	return ""
}
