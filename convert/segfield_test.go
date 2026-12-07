package convert

import (
	"bytes"
	"testing"

	"github.com/xogtatech/mainframeconv/config"
)

// The segment discriminator one level below the 01, inside a header group —
// the usual place for it. It used to be looked up among the 01's direct
// children only, so it was never found, view selection was silently off, and
// every view column came out null with no error.
func TestSegmentFieldBelowTheRecordLevel(t *testing.T) {
	const cb = "       01  R.\n" +
		"           05  HDR.\n" +
		"               10  SEG-ID  PIC X(1).\n" +
		"           05  VIEW-A  PIC X(4).\n" +
		"           05  VIEW-B REDEFINES VIEW-A PIC 9(4).\n"
	// "A" + "ABCD", then "B" + "1234", in EBCDIC.
	data := []byte{0xC1, 0xC1, 0xC2, 0xC3, 0xC4, 0xC2, 0xF1, 0xF2, 0xF3, 0xF4}
	cfg, err := config.FromOptions(map[string]string{
		"segment_field":           "SEG-ID",
		"redefine_segment_id_map": `{"VIEW-A":"A","VIEW-B":"B"}`,
	})
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if _, err := RunWithConfig(cb, bytes.NewReader(data), &out, cfg); err != nil {
		t.Fatal(err)
	}
	tbl := readTable(t, out.Bytes())
	got := map[string]string{}
	for i := 0; i < int(tbl.NumCols()); i++ {
		var s string
		for _, ch := range tbl.Column(i).Data().Chunks() {
			s += ch.String()
		}
		got[tbl.Column(i).Name()] = s
	}
	if got["view_a"] != "[\"ABCD\" (null)]" {
		t.Errorf("view_a = %s, want the first record's value and null for the second", got["view_a"])
	}
	if got["view_b"] != "[(null) 1234]" {
		t.Errorf("view_b = %s, want null for the first record and the second's value", got["view_b"])
	}
}
