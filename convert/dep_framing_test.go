package convert

import (
	"bytes"
	"errors"
	"io"
	"testing"

	"github.com/xogtatech/gomainframe/reader"
)

// The framing correction has to reach the consumers, not just exist upstream.
//
// Both resolved v1.0.3, which predates it, so a block whose RDW claimed more
// bytes than the block held was read across the boundary and two logical
// records came back concatenated — with nothing to say so, which is worse than
// a short read because it looks like data.
func TestTheFramingCorrectionIsInTheResolvedDependency(t *testing.T) {
	// A block of twelve bytes whose RDW claims a payload running past its end.
	spill := []byte{
		0x00, 0x0c, 0x00, 0x00, // BDW: this block is 12 bytes
		0x00, 0x10, 0x00, 0x00, // RDW: 16, which does not fit in what remains
		'A', 'A', 'A', 'A',
		0x00, 0x0c, 0x00, 0x00, // the next block, which must not be absorbed
		0x00, 0x08, 0x00, 0x00,
		'W', 'X', 'Y', 'Z',
	}
	cfg := reader.DefaultConfig(reader.VariableBlockedBDW, 0)
	cfg.NoDecompress = true
	rec, err := reader.NewWithConfig(bytes.NewReader(spill), cfg).Next()
	if err == nil {
		t.Fatalf("a record claiming more than its block returned %q instead of an error", rec)
	}
	if bytes.Contains(rec, []byte("WXYZ")) {
		t.Errorf("the record absorbed the next block: %q", rec)
	}
}

// And the truncation distinction, which the same release carries.
func TestTruncationIsDistinguishableHere(t *testing.T) {
	cfg := reader.DefaultConfig(reader.VariableBlockedBDW, 0)
	cfg.NoDecompress = true
	_, err := reader.NewWithConfig(bytes.NewReader([]byte{0x01, 0x2c, 0x00, 0x00}), cfg).Next()
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Errorf("a block ending early reported as %v; a cut-short transfer would look complete", err)
	}
}
