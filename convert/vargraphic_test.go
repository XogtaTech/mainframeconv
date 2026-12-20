package convert

import (
	"bytes"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/linkedin/goavro/v2"
)

// A DB2 VARGRAPHIC's 2-byte length counts double-byte characters, not bytes.
// The record is laid out that way by hand: a 12-byte area holding 2
// characters (4 bytes) and stale bytes past them. Without a double-byte code
// page every format writes the hex of exactly those 4 bytes.
func TestVargraphicLengthCountsCharacters(t *testing.T) {
	const card = "INTO TABLE T (W POSITION(1:12) VARGRAPHIC, X POSITION(13:14) CHAR(2))"
	data := []byte{
		0x00, 0x02, // 2 characters
		0x44, 0x8A, 0x45, 0x7C,
		0x44, 0x8A, 0x44, 0x8A, 0x44, 0x8A, // past the length
		0xC1, 0xC2,
	}
	const want = "448a457c"

	run := func(format string) []byte {
		t.Helper()
		var out bytes.Buffer
		if _, err := RunDB2(card, bytes.NewReader(data), &out, baseConfig(format)); err != nil {
			t.Fatalf("%s: %v", format, err)
		}
		return out.Bytes()
	}

	if got := parquetColumn(t, run("parquet"), "w"); got != `["`+want+`"]` {
		t.Errorf("parquet: w = %s, want [%s]", got, want)
	}

	r, err := goavro.NewOCFReader(bytes.NewReader(run("avro")))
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
	if got := fmt.Sprint(unionValue(v.(map[string]any)["w"])); got != want {
		t.Errorf("avro: w = %s, want %s", got, want)
	}

	var row map[string]any
	if err := json.Unmarshal(bytes.TrimSpace(run("jsonl")), &row); err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprint(row["w"]); got != want {
		t.Errorf("jsonl: w = %s, want %s", got, want)
	}
}
