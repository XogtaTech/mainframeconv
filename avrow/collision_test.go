package avrow

import (
	"bytes"
	"testing"

	"github.com/linkedin/goavro/v2"

	"github.com/xogtatech/gomainframe/canon"
	"github.com/xogtatech/gomainframe/copybook"
	"github.com/xogtatech/gomainframe/encoding"
)

// Sibling field names that survive sanitize() as the same string. COBOL allows
// all of these; Avro allows none of them in one record.
func TestSiblingNameCollisionsAreMadeUnique(t *testing.T) {
	cases := []struct {
		name string
		src  string
		want []string
	}{
		{
			// Two FILLERs, with ResolveFillers deliberately not run: the schema
			// must stand on its own rather than lean on an upstream pass.
			"fillers",
			"       01  R.\n           05  A       PIC X(2).\n           05  FILLER  PIC X(2).\n           05  FILLER  PIC X(2).\n",
			[]string{"a", "filler", "filler2"},
		},
		{
			// The same data name twice, which a copybook can legitimately carry.
			"identical",
			"       01  R.\n           05  AMT  PIC 9(4).\n           05  AMT  PIC 9(4).\n",
			[]string{"amt", "amt2"},
		},
		{
			// Distinct COBOL names that only collide because sanitize maps the
			// hyphen to an underscore. No upstream pass renames these.
			"hyphen-vs-underscore",
			"       01  R.\n           05  CUST-ID  PIC 9(4).\n           05  CUST_ID  PIC 9(4).\n",
			[]string{"cust_id", "cust_id2"},
		},
		{
			// Three in a row, to check the counter keeps going.
			"three-way",
			"       01  R.\n           05  X-Y  PIC X(2).\n           05  X_Y  PIC X(2).\n           05  x-y  PIC X(2).\n",
			[]string{"x_y", "x_y2", "x_y3"},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			root, err := copybook.Parse(c.src)
			if err != nil {
				t.Fatalf("parsing: %v", err)
			}
			s, err := BuildSchema(root, root.Name, false, false)
			if err != nil {
				t.Fatalf("BuildSchema: %v", err)
			}
			if _, err := goavro.NewCodec(s.JSON); err != nil {
				t.Fatalf("goavro rejects the schema: %v\n%s", err, s.JSON)
			}
			var got []string
			for _, f := range s.fields {
				got = append(got, f.name)
			}
			if len(got) != len(c.want) {
				t.Fatalf("got %v, want %v", got, c.want)
			}
			for i := range got {
				if got[i] != c.want[i] {
					t.Fatalf("got %v, want %v", got, c.want)
				}
			}
			// The suffix belongs to the schema only: canon's key is untouched,
			// or the fallback path would look up a field that is not in the row.
			for i, f := range s.fields {
				if i > 0 && f.src == s.fields[0].src && f.name == s.fields[0].name {
					t.Errorf("field %d shares both name and src with field 0", i)
				}
			}
		})
	}
}

// Uniqueness is per record, so the same name in two different groups must be
// left alone. Suffixing across groups would rename fields for no reason and
// break every downstream consumer of a perfectly legal copybook.
func TestFieldNamesAreScopedPerRecord(t *testing.T) {
	const src = `
       01  R.
           05  G1.
               10  CODE  PIC X(2).
               10  AMT   PIC 9(3).
           05  G2.
               10  CODE  PIC X(2).
               10  AMT   PIC 9(3).
`
	root, err := copybook.Parse(src)
	if err != nil {
		t.Fatalf("parsing: %v", err)
	}
	s, err := BuildSchema(root, root.Name, false, false)
	if err != nil {
		t.Fatalf("BuildSchema: %v", err)
	}
	if _, err := goavro.NewCodec(s.JSON); err != nil {
		t.Fatalf("goavro rejects the schema: %v\n%s", err, s.JSON)
	}
	if len(s.fields) != 2 {
		t.Fatalf("want 2 groups, got %d", len(s.fields))
	}
	for i, g := range s.fields {
		if len(g.children) != 2 {
			t.Fatalf("group %d: want 2 fields, got %d", i, len(g.children))
		}
		if g.children[0].name != "code" || g.children[1].name != "amt" {
			t.Errorf("group %d renamed its fields: %q, %q",
				i, g.children[0].name, g.children[1].name)
		}
	}
}

const collisionCopybook = "       01  COLL-REC.\n" +
	"           05  CUST-ID  PIC 9(4).\n" +
	"           05  CUST_ID  PIC 9(4).\n"

// EBCDIC (cp037) zoned digits: '0'-'9' are 0xF0-0xF9.
func zoned(s string) []byte {
	b := make([]byte, len(s))
	for i := 0; i < len(s); i++ {
		b[i] = 0xF0 | (s[i] - '0')
	}
	return b
}

func readBack(t *testing.T, buf *bytes.Buffer) map[string]any {
	t.Helper()
	r, err := goavro.NewOCFReader(bytes.NewReader(buf.Bytes()))
	if err != nil {
		t.Fatalf("opening the container: %v", err)
	}
	if !r.Scan() {
		t.Fatalf("no record in the container: %v", r.Err())
	}
	d, err := r.Read()
	if err != nil {
		t.Fatalf("reading the record: %v", err)
	}
	m, ok := d.(map[string]any)
	if !ok {
		t.Fatalf("want a record, got %T", d)
	}
	return m
}

// unionInt pulls the value out of a ["null","int"] union.
func unionInt(t *testing.T, m map[string]any, field string) int32 {
	t.Helper()
	v, ok := m[field]
	if !ok {
		t.Fatalf("field %q missing; record has %v", field, keysOf(m))
	}
	w, ok := v.(map[string]any)
	if !ok {
		t.Fatalf("field %q is %T, want a union wrapper", field, v)
	}
	n, ok := w["int"].(int32)
	if !ok {
		t.Fatalf("field %q holds %v, want an int branch", field, w)
	}
	return n
}

func keysOf(m map[string]any) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

// The end-to-end proof: two colliding fields go in as distinct bytes and come
// back out of a real container as distinct values under distinct names. The
// direct encoder reads by record offset, so it never sees the name clash.
func TestCollidingFieldsRoundTripDirect(t *testing.T) {
	root, err := copybook.Parse(collisionCopybook)
	if err != nil {
		t.Fatalf("parsing: %v", err)
	}
	if err := copybook.Layout(root); err != nil {
		t.Fatalf("layout: %v", err)
	}
	dec, err := encoding.NewDecoder("cp037", true)
	if err != nil {
		t.Fatalf("decoder: %v", err)
	}
	var buf bytes.Buffer
	w, err := NewWriter(&buf, root, dec, canon.Options{}, "none", 8, false, false)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	if w.direct == nil {
		t.Fatal("expected the direct encoder for this layout")
	}
	if err := w.WriteRecord(zoned("12345678")); err != nil {
		t.Fatalf("WriteRecord: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	m := readBack(t, &buf)
	if got := unionInt(t, m, "cust_id"); got != 1234 {
		t.Errorf("cust_id = %d, want 1234", got)
	}
	if got := unionInt(t, m, "cust_id2"); got != 5678 {
		t.Errorf("cust_id2 = %d, want 5678", got)
	}
}

// The same layout on the fallback path. It produces a valid container with both
// fields, which is the fix working — but both carry the *second* field's value,
// because canon's decoded row is a map keyed by the sanitized name, so the
// second sibling overwrites the first before avrow ever sees it. That loss is
// upstream of this package and cannot be repaired here; the direct path above
// is what preserves both. Pinned so that if canon ever stops collapsing the
// key, this fails and the expectation gets revisited rather than quietly
// staying wrong.
func TestCollidingFieldsOnFallbackPathShareCanonValue(t *testing.T) {
	root, err := copybook.Parse(collisionCopybook)
	if err != nil {
		t.Fatalf("parsing: %v", err)
	}
	if err := copybook.Layout(root); err != nil {
		t.Fatalf("layout: %v", err)
	}
	dec, err := encoding.NewDecoder("cp037", true)
	if err != nil {
		t.Fatalf("decoder: %v", err)
	}
	var buf bytes.Buffer
	// Debug is not something the direct encoder covers, so this takes the
	// canon path while leaving the value types alone.
	w, err := NewWriter(&buf, root, dec, canon.Options{Debug: true}, "none", 8, false, false)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	if w.direct != nil {
		t.Fatal("expected the fallback encoder")
	}
	if err := w.WriteRecord(zoned("12345678")); err != nil {
		t.Fatalf("WriteRecord: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	m := readBack(t, &buf)
	a, b := unionInt(t, m, "cust_id"), unionInt(t, m, "cust_id2")
	if a != b {
		t.Fatalf("canon no longer collapses the colliding key (%d vs %d); the "+
			"fallback path can now carry both values and this test should "+
			"assert 1234 and 5678", a, b)
	}
	if a != 5678 {
		t.Errorf("collapsed value = %d, want the last sibling's 5678", a)
	}
}
