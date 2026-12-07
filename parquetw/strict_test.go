package parquetw

import (
	"testing"

	"github.com/xogtatech/gomainframe/encoding"
)

// Under strict_sign_overpunch the column path must not decode zoned cells with
// its lenient kernel: those columns go through the record path's decoder, and
// every other column keeps its kernel.
func TestStrictOverpunchKeepsZonedOffTheKernel(t *testing.T) {
	root := buildRoot(t, `
       01  R.
           05  U   PIC 9(3).
           05  S   PIC S9(3).
           05  P   PIC S9(5) COMP-3.
           05  B   PIC S9(4) COMP.
`)
	dec, _ := encoding.NewDecoderWithPolicy("cp037", encoding.TrimRight)
	raw, _ := encoding.NewDecoderWithPolicy("cp037", encoding.TrimNone)
	want := map[bool][]colKind{
		false: {kZoned, kZoned, kPacked, kBinary},
		true:  {kGeneric, kGeneric, kPacked, kBinary},
	}
	for strict, kinds := range want {
		plan, ok := NewFlatPlan(root, dec, raw, encoding.TrimRight, Behaviour{StrictOverpunch: strict}, root.RecordLength())
		if !ok {
			t.Fatal("no plan")
		}
		for i, c := range plan.cols {
			if c.kind != kinds[i] {
				t.Errorf("strict=%v: column %s kind %d, want %d", strict, c.node.Name, c.kind, kinds[i])
			}
		}
	}
}

// The nested writer decodes children through canon, so the option has to
// reach canon's options.
func TestStrictOverpunchReachesNestedCanon(t *testing.T) {
	if !buildCanonOpt(Behaviour{StrictOverpunch: true}).StrictOverpunch {
		t.Fatal("buildCanonOpt drops StrictOverpunch")
	}
	if buildCanonOpt(Behaviour{}).StrictOverpunch {
		t.Fatal("buildCanonOpt sets StrictOverpunch unasked")
	}
}
