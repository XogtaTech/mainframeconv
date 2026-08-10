package convert

import (
	"bytes"
	"strings"
	"testing"

	"github.com/linkedin/goavro/v2"

	"bitbucket.agile.bns/scm/gcfoi/mainframeconv/config"
)

// A flat copybook: every field maps to a single CSV column.
const flatCopybook = `
       01  CUSTOMER-RECORD.
           05  CUST-ID        PIC 9(4).
           05  CUST-NAME      PIC X(10).
           05  CUST-BALANCE   PIC S9(5)V99 COMP-3.
`

// The same record with a group and an OCCURS array, which CSV cannot express.
const nestedCopybook = `
       01  CUSTOMER-RECORD.
           05  CUST-ID        PIC 9(4).
           05  CUST-ADDRESS.
               10  CITY       PIC X(6).
               10  ZIP        PIC 9(5).
           05  CUST-CODES     PIC X(2) OCCURS 3 TIMES.
`

// flatData is one 18-byte cp037 record: 0042, "ACME TOOLS", +1234.56.
func flatData() []byte {
	return []byte{
		0xF0, 0xF0, 0xF4, 0xF2,
		0xC1, 0xC3, 0xD4, 0xC5, 0x40, 0xE3, 0xD6, 0xD6, 0xD3, 0xE2,
		0x01, 0x23, 0x45, 0x6C,
	}
}

func baseConfig(format string) config.Config {
	cfg := config.Default()
	cfg.OutputFormat = format
	cfg.RecordFormat = config.FormatFixed
	return cfg
}

func TestAvroRoundTrip(t *testing.T) {
	var out bytes.Buffer
	n, err := RunWithConfig(flatCopybook, bytes.NewReader(flatData()), &out, baseConfig("avro"))
	if err != nil {
		t.Fatalf("convert to avro: %v", err)
	}
	if n != 1 {
		t.Fatalf("wrote %d records, want 1", n)
	}

	// Read it back with an independent Avro reader — the file has to be valid
	// OCF, not merely bytes we produced.
	r, err := goavro.NewOCFReader(bytes.NewReader(out.Bytes()))
	if err != nil {
		t.Fatalf("reopening the container file: %v", err)
	}
	var rows []map[string]any
	for r.Scan() {
		v, err := r.Read()
		if err != nil {
			t.Fatalf("reading a record: %v", err)
		}
		m, ok := v.(map[string]any)
		if !ok {
			t.Fatalf("record is %T, want a map", v)
		}
		rows = append(rows, m)
	}
	if err := r.Err(); err != nil {
		t.Fatalf("scanning: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("read back %d records, want 1", len(rows))
	}

	// Values arrive union-tagged.
	if got := unionValue(rows[0]["cust_id"]); got != int32(42) {
		t.Errorf("cust_id = %v (%T), want int32(42)", got, got)
	}
	if got := unionValue(rows[0]["cust_name"]); got != "ACME TOOLS" {
		t.Errorf("cust_name = %v, want ACME TOOLS", got)
	}
	// The decimal comes back exact, as a rational, not a lossy float.
	if got := unionValue(rows[0]["cust_balance"]); got == nil {
		t.Error("cust_balance is null")
	} else if s := stringify(got); s != "1234.56" {
		t.Errorf("cust_balance = %s, want 1234.56", s)
	}
}

func TestAvroSchemaShape(t *testing.T) {
	var out bytes.Buffer
	if _, err := RunWithConfig(nestedCopybook, bytes.NewReader(make([]byte, 21)), &out, baseConfig("avro")); err != nil {
		t.Fatalf("convert: %v", err)
	}
	r, err := goavro.NewOCFReader(bytes.NewReader(out.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	schema := r.Codec().Schema()
	for _, want := range []string{
		`"name":"cust_id"`,
		`"name":"cust_address"`, `"type":"record"`, // the group is a nested record
		`"name":"cust_codes"`, `"type":"array"`, // OCCURS is an array
		`"null"`, // every field is nullable
	} {
		if !strings.Contains(schema, want) {
			t.Errorf("derived schema is missing %s\n%s", want, schema)
		}
	}
}

// CSV must refuse a copybook it cannot represent, before writing anything, and
// the error has to name every offending field.
func TestCSVFailsLoudOnNested(t *testing.T) {
	var out bytes.Buffer
	_, err := RunWithConfig(nestedCopybook, bytes.NewReader(make([]byte, 21)), &out, baseConfig("csv"))
	if err == nil {
		t.Fatal("csv must reject a copybook containing a group or an OCCURS array")
	}
	msg := err.Error()
	for _, want := range []string{"cust_address", "cust_codes", "OCCURS", "group", "parquet", "avro", "csv_flatten_nested"} {
		if !strings.Contains(msg, want) {
			t.Errorf("error should mention %q; got:\n%s", want, msg)
		}
	}
	if out.Len() != 0 {
		t.Errorf("nothing should have been written, got %d bytes", out.Len())
	}
}

// A flat copybook is fine for CSV.
func TestCSVFlatIsAccepted(t *testing.T) {
	var out bytes.Buffer
	if _, err := RunWithConfig(flatCopybook, bytes.NewReader(flatData()), &out, baseConfig("csv")); err != nil {
		t.Fatalf("csv on a flat copybook: %v", err)
	}
	got := out.String()
	for _, want := range []string{"cust_id,cust_name,cust_balance", "42,ACME TOOLS,1234.56"} {
		if !strings.Contains(got, want) {
			t.Errorf("csv missing %q; got:\n%s", want, got)
		}
	}
}

// Opting in makes the lossy behaviour explicit rather than silent.
func TestCSVFlattenNestedOptIn(t *testing.T) {
	cfg := baseConfig("csv")
	cfg.CSVFlattenNested = true
	var out bytes.Buffer
	if _, err := RunWithConfig(nestedCopybook, bytes.NewReader(make([]byte, 21)), &out, cfg); err != nil {
		t.Fatalf("csv_flatten_nested: %v", err)
	}
	if !strings.Contains(out.String(), "cust_address") {
		t.Errorf("expected a header with the nested column; got:\n%s", out.String())
	}
}

func TestUnknownAndUnsupportedFormats(t *testing.T) {
	set := func(v string) error {
		_, err := config.FromOptions(map[string]string{"output_format": v})
		return err
	}
	if err := set("orc"); err == nil {
		t.Error("orc must be rejected")
	} else {
		for _, want := range []string{"pure-Go ORC writer", "parquet", "avro"} {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("the orc error should explain and redirect; missing %q: %v", want, err)
			}
		}
	}
	if err := set("nonsense"); err == nil {
		t.Error("an unknown format must be rejected")
	}
	for _, ok := range []string{"parquet", "avro", "csv", "json", "jsonl"} {
		if err := set(ok); err != nil {
			t.Errorf("%s must be accepted: %v", ok, err)
		}
	}
}

// unionValue unwraps goavro's {branch: value} representation.
func unionValue(v any) any {
	m, ok := v.(map[string]any)
	if !ok {
		return v
	}
	for _, val := range m {
		return val
	}
	return nil
}

func stringify(v any) string {
	type ratLike interface{ FloatString(int) string }
	if r, ok := v.(ratLike); ok {
		return r.FloatString(2)
	}
	return ""
}

// A record that fails part-way through leaves the Parquet column builders
// ragged. Flushing those panics inside Arrow, so the writer must refuse to
// flush — the caller gets the decode error, not a crash.
func TestPartialRecordDoesNotPanic(t *testing.T) {
	// CUST-BALANCE is COMP-3; 0xFF is not a valid packed nibble, so the record
	// fails after the first two fields have already been appended.
	rec := flatData()
	rec[15] = 0xFF
	var out bytes.Buffer
	_, err := RunWithConfig(flatCopybook, bytes.NewReader(rec), &out, baseConfig("parquet"))
	if err == nil {
		t.Fatal("a record with an undecodable field must fail the conversion")
	}
	if !strings.Contains(err.Error(), "nibble") {
		t.Errorf("expected the decode error to surface, got: %v", err)
	}
}

// on_record_error=skip cannot work with a columnar writer: the partially
// appended row cannot be removed, and continuing would misalign every later
// value. The combination is refused with a pointer at what does work.
func TestSkipRejectedForParquet(t *testing.T) {
	cfg := baseConfig("parquet")
	cfg.OnRecordError = "skip"
	var out bytes.Buffer
	_, err := RunWithConfig(flatCopybook, bytes.NewReader(flatData()), &out, cfg)
	if err == nil {
		t.Fatal("parquet + on_record_error=skip must be rejected")
	}
	for _, want := range []string{"on_record_error=skip", "on_field_error=null", "avro", "jsonl"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error should mention %q; got: %v", want, err)
		}
	}

	// Row-oriented formats can skip a whole record safely.
	for _, f := range []string{"jsonl", "csv", "avro"} {
		cfg = baseConfig(f)
		cfg.OnRecordError = "skip"
		out.Reset()
		if _, err := RunWithConfig(flatCopybook, bytes.NewReader(flatData()), &out, cfg); err != nil {
			t.Errorf("%s + skip: %v", f, err)
		}
	}
}

// The conversion must work as a pure stream, so the tool can sit in a pipeline
// behind any transport without staging the extract on disk.
func TestStreamingConversion(t *testing.T) {
	for _, format := range []string{"parquet", "avro", "csv", "jsonl"} {
		var out bytes.Buffer
		n, err := RunWithConfig(flatCopybook, bytes.NewReader(flatData()), &out, baseConfig(format))
		if err != nil {
			t.Errorf("%s from a stream: %v", format, err)
			continue
		}
		if n != 1 || out.Len() == 0 {
			t.Errorf("%s: wrote %d records, %d bytes", format, n, out.Len())
		}
	}
	// Parquet needs its footer written even to a non-seekable writer.
	var out bytes.Buffer
	if _, err := RunWithConfig(flatCopybook, bytes.NewReader(flatData()), &out, baseConfig("parquet")); err != nil {
		t.Fatal(err)
	}
	b := out.Bytes()
	if string(b[:4]) != "PAR1" || string(b[len(b)-4:]) != "PAR1" {
		t.Errorf("parquet written to a stream is missing its magic: %q ... %q", b[:4], b[len(b)-4:])
	}
}
