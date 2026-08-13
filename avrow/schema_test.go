package avrow

import (
	"testing"

	"github.com/linkedin/goavro/v2"

	"github.com/xogtatech/gomainframe/copybook"
)

// A layout that reaches every branch of typeFor: text, a signed packed decimal
// with a scale, a binary integer wide enough to need a long, a >18-digit value
// that must become a decimal, both floating usages, a nested group, and an
// OCCURS array of groups.
const schemaCopybook = `
       01  TEST-REC.
           05  T-NAME              PIC X(20).
           05  T-COUNT             PIC S9(4) COMP.
           05  T-BIG               PIC S9(15) COMP-3.
           05  T-HUGE              PIC 9(20).
           05  T-AMOUNT            PIC S9(13)V99 COMP-3.
           05  T-RATE              COMP-1.
           05  T-PRECISE           COMP-2.
           05  T-ADDR.
               10  T-LINE1         PIC X(30).
               10  T-ZIP           PIC 9(5).
           05  T-HIST OCCURS 12 TIMES.
               10  T-PERIOD        PIC 9(6).
               10  T-VALUE         PIC S9(7)V99 COMP-3.
`

// The derived schema is written into the OCF header verbatim, so a schema no
// Avro implementation accepts would produce a file that only fails when
// somebody reads it. NewWriter guards against that by building a goavro codec
// from the derived JSON on construction; this checks the derivation itself for
// a layout covering every type branch.
func TestDerivedSchemaIsValidAvro(t *testing.T) {
	root, err := copybook.Parse(schemaCopybook)
	if err != nil {
		t.Fatalf("parsing the fixture copybook: %v", err)
	}
	for _, c := range []struct {
		name                      string
		strictDecimal, displayStr bool
	}{
		{"defaults", false, false},
		{"strict-decimal", true, false},
		{"display-as-string", false, true},
		{"both", true, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			s, err := BuildSchema(root, root.Name, c.strictDecimal, c.displayStr)
			if err != nil {
				t.Fatalf("BuildSchema: %v", err)
			}
			if _, err := goavro.NewCodec(s.JSON); err != nil {
				t.Fatalf("goavro rejects the derived schema: %v\n%s", err, s.JSON)
			}
		})
	}
}

// BuildSchema takes each field's name straight from the node and does not make
// sibling names unique — Avro requires that, so it depends on the caller having
// run copybook.ResolveFillers first, which is what gives the several FILLERs in
// a group distinct names. Skipping that step yields a schema goavro rejects
// with `field N ought to have unique name: "filler"`, so this pins the coupling:
// if ResolveFillers ever stops uniquifying, this fails rather than the schema
// silently reaching an OCF header.
func TestFillerNamesAreUniqueAfterResolve(t *testing.T) {
	const dupFillers = `
       01  DUP-REC.
           05  D-KEY               PIC X(4).
           05  FILLER              PIC X(2).
           05  D-VAL               PIC 9(3).
           05  FILLER              PIC X(6).
`
	root, err := copybook.Parse(dupFillers)
	if err != nil {
		t.Fatalf("parsing: %v", err)
	}
	copybook.ResolveFillers(root, false, false) // the conversion defaults
	s, err := BuildSchema(root, root.Name, false, false)
	if err != nil {
		t.Fatalf("BuildSchema: %v", err)
	}
	if _, err := goavro.NewCodec(s.JSON); err != nil {
		t.Fatalf("goavro rejects the schema after ResolveFillers: %v\n%s", err, s.JSON)
	}
}

// Why the codec build in NewWriter is not worth deferring to the fallback path.
// On the 370-field production copybook it costs ~0.8 ms and ~1.5 MB — about
// 6 ms across 8 shards, against conversions measured in seconds to minutes —
// and in exchange it validates the schema before a single byte of the container
// is written. The saving is noise; the check is not.
func BenchmarkNewCodec(b *testing.B) {
	root, err := copybook.Parse(schemaCopybook)
	if err != nil {
		b.Fatalf("parsing the fixture copybook: %v", err)
	}
	s, err := BuildSchema(root, root.Name, false, false)
	if err != nil {
		b.Fatalf("BuildSchema: %v", err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := goavro.NewCodec(s.JSON); err != nil {
			b.Fatal(err)
		}
	}
}
