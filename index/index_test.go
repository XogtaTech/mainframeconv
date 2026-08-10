package index

import (
	"reflect"
	"testing"

	"github.com/xogtatech/gomainframe/reader"
)

// framed builds an RDW stream whose records have the given payload lengths.
func framed(payloads ...int) []byte {
	var out []byte
	for _, n := range payloads {
		out = append(out, byte((n+4)>>8), byte(n+4), 0, 0)
		out = append(out, make([]byte, n)...)
	}
	return out
}

func TestBuildFixed(t *testing.T) {
	// Three 41-byte records. The bytes themselves are irrelevant to framing.
	data := make([]byte, 41*3)
	offs, err := Build(data, reader.Config{Format: reader.Fixed, RecordLength: 41})
	if err != nil {
		t.Fatal(err)
	}
	if want := []int64{0, 41, 82}; !reflect.DeepEqual(offs, want) {
		t.Fatalf("fixed offsets: got %v want %v", offs, want)
	}
}

func TestBuildFixedRejectsRagged(t *testing.T) {
	if _, err := Build(make([]byte, 100), reader.Config{Format: reader.Fixed, RecordLength: 41}); err == nil {
		t.Error("a file that is not a whole number of records must be rejected")
	}
}

func TestBuildRDW(t *testing.T) {
	// Payloads of 14, 20 and 8 bytes put record starts at 0, 18 and 42.
	offs, err := Build(framed(14, 20, 8), reader.DefaultConfig(reader.VariableRDW, 0))
	if err != nil {
		t.Fatal(err)
	}
	if want := []int64{0, 18, 42}; !reflect.DeepEqual(offs, want) {
		t.Fatalf("rdw offsets: got %v want %v", offs, want)
	}
}

func TestShards(t *testing.T) {
	got := Shards(10, 3)
	want := [][2]int{{0, 4}, {4, 7}, {7, 10}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("shards: got %v want %v", got, want)
	}
	if s := Shards(2, 5); len(s) != 2 { // n capped at total
		t.Fatalf("shards cap: got %v", s)
	}
}
