package avrow

import (
	"fmt"
	"math"
	"math/big"
)

// Avro binary encoding, written directly.
//
// The writer this supports decodes each field straight out of the record and
// appends its bytes here, so a record never becomes a map on the way to the
// file. Everything appends to a caller-owned buffer and allocates nothing: the
// buffer is reused for the life of the writer.
//
// The encoding is from the Avro 1.11 specification, "Binary encoding". It is
// small enough to state in full:
//
//   - null      no bytes
//   - boolean   one byte, 0 or 1
//   - int/long  zig-zag, then variable-length, seven bits per byte, high bit
//     set on every byte but the last
//   - float     four bytes, IEEE 754 little-endian
//   - double    eight bytes, IEEE 754 little-endian
//   - bytes     a long length, then that many bytes
//   - string    a bytes, holding UTF-8
//   - record    its fields, in declaration order, nothing between them
//   - union     a long holding the branch index, then that branch's value
//   - array     one or more blocks; a block is a positive long count then that
//     many items; a zero count ends the array
//
// A decimal logical type is a bytes holding the unscaled value as a
// two's-complement big-endian integer.

// appendLong writes a zig-zag variable-length integer. Zig-zag maps signed to
// unsigned so that small negatives stay short: -1 becomes 1, 1 becomes 2.
func appendLong(dst []byte, v int64) []byte {
	u := uint64(v<<1) ^ uint64(v>>63) // #nosec G115 -- Avro zigzag encoding: the int64's two's-complement bits, by the spec
	for u&^0x7F != 0 {
		dst = append(dst, byte(u&0x7F|0x80)) // #nosec G115 -- varint byte packing: the low 7 bits
		u >>= 7
	}
	return append(dst, byte(u))
}

// appendInt is appendLong; Avro encodes int and long identically on the wire
// and they differ only in the range the schema permits.
func appendInt(dst []byte, v int32) []byte { return appendLong(dst, int64(v)) }

func appendBool(dst []byte, b bool) []byte {
	if b {
		return append(dst, 1)
	}
	return append(dst, 0)
}

func appendBytes(dst []byte, b []byte) []byte {
	dst = appendLong(dst, int64(len(b)))
	return append(dst, b...)
}

func appendString(dst []byte, s string) []byte {
	dst = appendLong(dst, int64(len(s)))
	return append(dst, s...)
}

func appendFloat(dst []byte, f float32) []byte {
	u := math.Float32bits(f)
	return append(dst, byte(u), byte(u>>8), byte(u>>16), byte(u>>24)) // #nosec G115 -- little-endian byte packing of the float's bits
}

func appendDouble(dst []byte, f float64) []byte {
	u := math.Float64bits(f)
	return append(dst, byte(u), byte(u>>8), byte(u>>16), byte(u>>24), // #nosec G115 -- little-endian byte packing of the double's bits
		byte(u>>32), byte(u>>40), byte(u>>48), byte(u>>56)) // #nosec G115 -- little-endian byte packing of the double's bits
}

// appendUnionIndex selects a branch. Every nullable field in a derived schema
// is ["null", T], so null is branch 0 and the value is branch 1 — stated here
// once rather than repeated as a literal at every call site.
func appendUnionIndex(dst []byte, idx int) []byte { return appendLong(dst, int64(idx)) }

const (
	branchNull  = 0
	branchValue = 1
)

// appendArrayHeader starts a block of n items. A zero count ends the array, so
// an empty array is a single zero byte and a populated one is a count, the
// items, then a zero.
func appendArrayHeader(dst []byte, n int) []byte { return appendLong(dst, int64(n)) }

func appendArrayEnd(dst []byte) []byte { return appendLong(dst, 0) }

// appendDecimal writes a decimal logical type: the value scaled to an integer,
// then encoded as a two's-complement big-endian byte string.
//
// The scale comes from the schema, and the value must be exact at that scale —
// a decimal that would need rounding is a schema/value disagreement, not
// something to quietly truncate, because the whole point of decimal over
// double is that no value is approximated.
func appendDecimal(dst []byte, r *big.Rat, scale int, scratch *big.Int) ([]byte, error) {
	// unscaled = r * 10^scale, which must divide exactly.
	pow := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(scale)), nil)
	num := new(big.Int).Mul(r.Num(), pow)
	q, rem := new(big.Int).QuoRem(num, r.Denom(), new(big.Int))
	if rem.Sign() != 0 {
		return dst, fmt.Errorf("value %s does not fit scale %d exactly", r.RatString(), scale)
	}
	return appendBytes(dst, twosComplement(q, scratch)), nil
}

// twosComplement renders v as the shortest big-endian two's-complement byte
// string that round-trips, which is what a decimal's bytes payload holds.
//
// Go's big.Int gives sign and magnitude, so the negative case is done by hand:
// take the magnitude's bytes, widen if the top bit would read as a sign bit,
// then negate the whole string. scratch is reused across calls.
func twosComplement(v *big.Int, scratch *big.Int) []byte {
	if v.Sign() == 0 {
		return []byte{0}
	}
	if v.Sign() > 0 {
		b := v.Bytes()
		if b[0]&0x80 != 0 {
			return append([]byte{0x00}, b...) // keep it positive
		}
		return b
	}
	// Negative: encode |v| - 1, invert every bit, and ensure the sign bit is set.
	scratch.Neg(v)
	scratch.Sub(scratch, big.NewInt(1))
	b := scratch.Bytes()
	if len(b) == 0 {
		b = []byte{0}
	}
	if b[0]&0x80 != 0 {
		b = append([]byte{0x00}, b...)
	}
	out := make([]byte, len(b))
	for i, c := range b {
		out[i] = ^c
	}
	return out
}
