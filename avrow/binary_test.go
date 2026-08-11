package avrow

import (
	"bytes"
	"fmt"
	"math"
	"math/big"
	"testing"

	"github.com/linkedin/goavro/v2"
)

// goavro is the oracle for this package's hand-written encoder. It is a test
// dependency only: the write path no longer uses it, but it is a mature,
// independent implementation of the same specification, so "our bytes equal
// its bytes" is a far stronger check than "our bytes round-trip through us".
func oracle(t *testing.T, schema string, native any) []byte {
	t.Helper()
	c, err := goavro.NewCodec(schema)
	if err != nil {
		t.Fatalf("building oracle codec for %s: %v", schema, err)
	}
	b, err := c.BinaryFromNative(nil, native)
	if err != nil {
		t.Fatalf("oracle encoding %v as %s: %v", native, schema, err)
	}
	return b
}

func TestAppendLongMatchesOracle(t *testing.T) {
	// Boundaries of each varint width, both signs, plus the extremes: zig-zag
	// gets these wrong in the obvious implementations.
	vals := []int64{
		0, 1, -1, 2, -2, 63, 64, -64, -65, 127, 128, -128, -129,
		8191, 8192, -8192, -8193, 1 << 20, -(1 << 20), 1 << 34, -(1 << 34),
		math.MaxInt64, math.MinInt64, math.MaxInt32, math.MinInt32,
	}
	for _, v := range vals {
		got := appendLong(nil, v)
		want := oracle(t, `"long"`, v)
		if !bytes.Equal(got, want) {
			t.Errorf("appendLong(%d) = %x, oracle = %x", v, got, want)
		}
	}
}

func TestAppendIntMatchesOracle(t *testing.T) {
	for _, v := range []int32{0, 1, -1, 63, 64, -64, math.MaxInt32, math.MinInt32} {
		got := appendInt(nil, v)
		want := oracle(t, `"int"`, v)
		if !bytes.Equal(got, want) {
			t.Errorf("appendInt(%d) = %x, oracle = %x", v, got, want)
		}
	}
}

func TestAppendScalarsMatchOracle(t *testing.T) {
	if got, want := appendString(nil, "ACME TOOLS"), oracle(t, `"string"`, "ACME TOOLS"); !bytes.Equal(got, want) {
		t.Errorf("string: %x vs %x", got, want)
	}
	if got, want := appendString(nil, ""), oracle(t, `"string"`, ""); !bytes.Equal(got, want) {
		t.Errorf("empty string: %x vs %x", got, want)
	}
	// EBCDIC-decoded text can carry anything the code page maps to; make sure
	// multi-byte UTF-8 is length-prefixed in bytes, not runes.
	if got, want := appendString(nil, "café £"), oracle(t, `"string"`, "café £"); !bytes.Equal(got, want) {
		t.Errorf("utf-8 string: %x vs %x", got, want)
	}
	if got, want := appendBytes(nil, []byte{0, 1, 0xFF}), oracle(t, `"bytes"`, []byte{0, 1, 0xFF}); !bytes.Equal(got, want) {
		t.Errorf("bytes: %x vs %x", got, want)
	}
	if got, want := appendBool(nil, true), oracle(t, `"boolean"`, true); !bytes.Equal(got, want) {
		t.Errorf("bool true: %x vs %x", got, want)
	}
	if got, want := appendBool(nil, false), oracle(t, `"boolean"`, false); !bytes.Equal(got, want) {
		t.Errorf("bool false: %x vs %x", got, want)
	}
	for _, f := range []float32{0, 1.5, -1.5, math.MaxFloat32} {
		if got, want := appendFloat(nil, f), oracle(t, `"float"`, f); !bytes.Equal(got, want) {
			t.Errorf("float %v: %x vs %x", f, got, want)
		}
	}
	for _, d := range []float64{0, 1.5, -1.5, math.MaxFloat64, math.SmallestNonzeroFloat64} {
		if got, want := appendDouble(nil, d), oracle(t, `"double"`, d); !bytes.Equal(got, want) {
			t.Errorf("double %v: %x vs %x", d, got, want)
		}
	}
}

// Every nullable field is ["null", T]: null is branch 0, a value is branch 1.
// Getting this backwards would put every value in the file under the wrong
// branch, which a reader reports as a type error rather than as bad data.
func TestUnionBranchesMatchOracle(t *testing.T) {
	const schema = `["null","string"]`
	got := appendUnionIndex(nil, branchNull)
	if want := oracle(t, schema, nil); !bytes.Equal(got, want) {
		t.Errorf("null branch: %x vs %x", got, want)
	}
	got = appendUnionIndex(nil, branchValue)
	got = appendString(got, "X")
	if want := oracle(t, schema, map[string]any{"string": "X"}); !bytes.Equal(got, want) {
		t.Errorf("value branch: %x vs %x", got, want)
	}
}

func TestArrayFramingMatchesOracle(t *testing.T) {
	const schema = `{"type":"array","items":"long"}`

	// Empty: a single zero-count block.
	got := appendArrayEnd(nil)
	if want := oracle(t, schema, []any{}); !bytes.Equal(got, want) {
		t.Errorf("empty array: %x vs %x", got, want)
	}

	items := []int64{1, -2, 300}
	got = appendArrayHeader(nil, len(items))
	for _, it := range items {
		got = appendLong(got, it)
	}
	got = appendArrayEnd(got)
	native := make([]any, len(items))
	for i, it := range items {
		native[i] = it
	}
	if want := oracle(t, schema, native); !bytes.Equal(got, want) {
		t.Errorf("array: %x vs %x", got, want)
	}
}

// Decimals carry the money, so they get the most attention: both signs, the
// values whose magnitude sits exactly on a byte boundary (where the sign bit
// forces an extra leading byte), and several scales.
func TestDecimalMatchesOracle(t *testing.T) {
	cases := []struct {
		s     string
		scale int
	}{
		{"0", 2}, {"1", 2}, {"-1", 2},
		{"1234.56", 2}, {"-1234.56", 2},
		{"0.01", 2}, {"-0.01", 2},
		{"127", 0}, {"128", 0}, {"-128", 0}, {"-129", 0},
		{"255", 0}, {"256", 0}, {"-255", 0}, {"-256", 0},
		{"32767", 0}, {"32768", 0}, {"-32768", 0}, {"-32769", 0},
		{"99999999999999999999", 0}, {"-99999999999999999999", 0},
		{"123456789012345678.90", 2}, {"-123456789012345678.90", 2},
		{"5", 6}, {"-5", 6},
	}
	scratch := new(big.Int)
	for _, c := range cases {
		r, ok := new(big.Rat).SetString(c.s)
		if !ok {
			t.Fatalf("bad fixture %q", c.s)
		}
		got, err := appendDecimal(nil, r, c.scale, scratch)
		if err != nil {
			t.Fatalf("appendDecimal(%s, scale %d): %v", c.s, c.scale, err)
		}
		schema := fmt.Sprintf(`{"type":"bytes","logicalType":"decimal","precision":38,"scale":%d}`, c.scale)
		if want := oracle(t, schema, r); !bytes.Equal(got, want) {
			t.Errorf("decimal %s scale %d: %x vs %x", c.s, c.scale, got, want)
		}
	}
}

// A value that cannot be represented exactly at the schema's scale is refused.
// Rounding it silently would defeat the reason the field is a decimal.
func TestDecimalRefusesInexactValue(t *testing.T) {
	r := new(big.Rat).SetFrac64(1, 3) // 0.333... at any finite scale
	if _, err := appendDecimal(nil, r, 2, new(big.Int)); err == nil {
		t.Error("a value needing rounding should be refused")
	}
}

// The buffer is reused for the life of the writer, so appending must respect
// whatever is already there rather than assuming it starts empty.
func TestAppendersRespectExistingBuffer(t *testing.T) {
	prefix := []byte{0xDE, 0xAD}
	got := appendLong(append([]byte(nil), prefix...), 300)
	if !bytes.HasPrefix(got, prefix) {
		t.Fatalf("appendLong overwrote the buffer: %x", got)
	}
	if want := append(append([]byte(nil), prefix...), oracle(t, `"long"`, int64(300))...); !bytes.Equal(got, want) {
		t.Errorf("got %x, want %x", got, want)
	}
}
