package convert

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"github.com/xogtatech/gomainframe/canon"
	"github.com/xogtatech/mainframeconv/config"
)

// reverseCopybook covers text, zoned, packed, binary, floats, a group and an
// OCCURS table.
const reverseCopybook = `
       01  ACCT-REC.
           05  ACCT-ID        PIC 9(6).
           05  ACCT-NAME      PIC X(12).
           05  BALANCE        PIC S9(7)V99 COMP-3.
           05  TXN-COUNT      PIC S9(4) COMP.
           05  RATE           COMP-2.
           05  ADJ            PIC S9(3)V9 SIGN LEADING SEPARATE.
           05  ADDR.
               10  CITY       PIC X(8).
               10  ZIP        PIC 9(5).
           05  MONTHS         PIC S9(5) COMP-3 OCCURS 3 TIMES.
`

func reverseRows() []map[string]any {
	return []map[string]any{
		{"acct_id": 1, "acct_name": "ALPHA LTD", "balance": "1234.56", "txn_count": 12, "rate": 0.5,
			"adj": "-1.5", "addr": map[string]any{"city": "LEEDS", "zip": 12345}, "months": []any{1, -2, 3}},
		{"acct_id": 999999, "acct_name": "Ömega & Co", "balance": "-9999999.99", "txn_count": -9999, "rate": -2.25,
			"adj": "99.9", "addr": map[string]any{"city": "", "zip": 0}, "months": []any{99999, -99999, 0}},
	}
}

func sourceFile(t *testing.T, cb string, rows []map[string]any, opt canon.EncodeOptions) []byte {
	t.Helper()
	b, err := canon.EncodeFile(cb, rows, opt)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// TestToEBCDICRoundTripEveryFormat converts a mainframe file to each output
// format with the forward direction and back with RunToEBCDIC, requiring the
// original bytes.
func TestToEBCDICRoundTripEveryFormat(t *testing.T) {
	opt := canon.DefaultEncode()
	opt.CodePage = "cp1140"
	src := sourceFile(t, reverseCopybook, reverseRows(), opt)
	for _, format := range []string{"parquet", "avro", "csv", "json", "jsonl"} {
		for _, trim := range []config.TrimPolicy{config.TrimRight, config.TrimNone} {
			cfg := baseConfig(format)
			cfg.EBCDICCodePage = "cp1140"
			cfg.CSVFlattenNested = true
			cfg.StringTrimming = trim
			var mid bytes.Buffer
			if _, err := RunWithConfig(reverseCopybook, bytes.NewReader(src), &mid, cfg); err != nil {
				t.Fatalf("%s: forward: %v", format, err)
			}
			var back bytes.Buffer
			rep, err := RunToEBCDIC(reverseCopybook, false, bytes.NewReader(mid.Bytes()), &back, cfg, WriteOptions{InputFormat: format})
			if err != nil {
				t.Fatalf("%s: reverse: %v", format, err)
			}
			if !bytes.Equal(back.Bytes(), src) {
				t.Fatalf("%s (trim %v): not byte-identical\n got  % X\n want % X", format, trim, back.Bytes(), src)
			}
			if rep.Records != 2 {
				t.Fatalf("%s: %d records", format, rep.Records)
			}
			want := map[string]string{"acct_id": "1000000", "balance": "-9998765.43", "txn_count": "-9987",
				"rate": "-1.75", "adj": "98.4", "addr.zip": "12345", "months": "2"}
			for k, v := range want {
				if rep.Sums[k] != v {
					t.Fatalf("%s: sum %s = %s, want %s", format, k, rep.Sums[k], v)
				}
			}
		}
	}
}

// TestToEBCDICFraming writes RDW and BDW files that read back with the same
// options.
func TestToEBCDICFraming(t *testing.T) {
	rows := `{"acct_id":7,"acct_name":"X","balance":1,"txn_count":1,"rate":1,"adj":1,"addr":{"city":"C","zip":1},"months":[1,2,3]}` + "\n"
	for _, rf := range []config.RecordFormat{config.FormatRDW, config.FormatBDW} {
		cfg := baseConfig("jsonl")
		cfg.RecordFormat = rf
		cfg.IsRDWBigEndian, cfg.IsBDWBigEndian, cfg.IsRDWPartOfRecordLength = true, true, true
		var out bytes.Buffer
		if _, err := RunToEBCDIC(reverseCopybook, false, strings.NewReader(rows+rows), &out, cfg, WriteOptions{InputFormat: "jsonl"}); err != nil {
			t.Fatal(err)
		}
		var js bytes.Buffer
		if _, err := RunWithConfig(reverseCopybook, bytes.NewReader(out.Bytes()), &js, cfgWith(cfg, "jsonl")); err != nil {
			t.Fatalf("%v: read back: %v", rf, err)
		}
		if strings.Count(js.String(), "\n") != 2 || !strings.Contains(js.String(), `"acct_id":7`) {
			t.Fatalf("%v: %s", rf, js.String())
		}
	}
}

func cfgWith(cfg config.Config, format string) config.Config {
	cfg.OutputFormat = format
	return cfg
}

// TestToEBCDICHandWrittenCSV is the main use: a CSV someone typed, not one
// this tool produced.
func TestToEBCDICHandWrittenCSV(t *testing.T) {
	cb := "01 R.\n 05 CUST-ID PIC 9(4).\n 05 NAME PIC X(6).\n 05 AMT PIC S9(5)V99 COMP-3.\n"
	csv := "\uFEFFCUST-ID,name,Amt\n42,Smith,12.5\n7,Jones,-0.01\n"
	cfg := baseConfig("csv")
	var out bytes.Buffer
	rep, err := RunToEBCDIC(cb, false, strings.NewReader(csv), &out, cfg, WriteOptions{InputFormat: "csv"})
	if err != nil {
		t.Fatal(err)
	}
	want := "F0F0F4F2E29489A388400001250CF0F0F0F7D1969585A2400000001D"
	if got := strings.ToUpper(hexOf(out.Bytes())); got != want {
		t.Fatalf("got %s\nwant %s", got, want)
	}
	if rep.Sums["amt"] != "12.49" || rep.Sums["cust_id"] != "49" {
		t.Fatalf("sums %v", rep.Sums)
	}
	var txt bytes.Buffer
	rep.WriteText(&txt)
	if !strings.Contains(txt.String(), "records written: 2") || !strings.Contains(txt.String(), "amt      12.49") {
		t.Fatalf("report text:\n%s", txt.String())
	}
	b, _ := json.Marshal(rep)
	if !strings.Contains(string(b), `"records":2`) {
		t.Fatal(string(b))
	}
}

func hexOf(b []byte) string {
	const h = "0123456789abcdef"
	out := make([]byte, 0, 2*len(b))
	for _, x := range b {
		out = append(out, h[x>>4], h[x&15])
	}
	return string(out)
}

func TestToEBCDICErrorsAndPolicies(t *testing.T) {
	cb := "01 R.\n 05 ID PIC 9(2).\n 05 NAME PIC X(3).\n"
	cfg := baseConfig("csv")
	run := func(in string, w WriteOptions) (string, error) {
		var out bytes.Buffer
		w.InputFormat = "csv"
		_, err := RunToEBCDIC(cb, false, strings.NewReader(in), &out, cfg, w)
		return strings.ToUpper(hexOf(out.Bytes())), err
	}
	if _, err := run("id,name\n100,abc\n", WriteOptions{}); err == nil || !strings.Contains(err.Error(), "record 1, field ID") {
		t.Fatalf("overflow: %v", err)
	}
	if _, err := run("id,name\n1,abcd\n", WriteOptions{}); err == nil {
		t.Fatal("long text accepted")
	}
	if got, err := run("id,name\n1,abcd\n", WriteOptions{TextOverflow: "truncate"}); err != nil || got != "F0F1818283" {
		t.Fatalf("truncate: %s %v", got, err)
	}
	if _, err := run("id\n1\n", WriteOptions{}); err == nil {
		t.Fatal("missing column accepted")
	}
	if got, err := run("id\n1\n", WriteOptions{OnMissing: "default"}); err != nil || got != "F0F1404040" {
		t.Fatalf("on-missing default: %s %v", got, err)
	}
	if _, err := run("id,name,extra\n1,a,b\n", WriteOptions{RejectUnknown: true}); err == nil {
		t.Fatal("unknown column accepted")
	}
	if _, err := run("id,name\n1,a\n", WriteOptions{PositiveSign: "X"}); err == nil {
		t.Fatal("bad sign accepted")
	}
	if _, err := run("id,name\n1,a\n", WriteOptions{Rounding: "sideways"}); err == nil {
		t.Fatal("bad rounding accepted")
	}
	var out bytes.Buffer
	if _, err := RunToEBCDIC(cb, false, strings.NewReader(""), &out, cfg, WriteOptions{}); err == nil {
		t.Fatal("no input format accepted")
	}
	if _, err := RunToEBCDIC(cb, false, strings.NewReader("{}"), &out, cfg, WriteOptions{InputFormat: "json"}); err == nil {
		t.Fatal("json object (not array) accepted")
	}
	c2 := cfg
	c2.FileStartOffset = 4
	if _, err := RunToEBCDIC(cb, false, strings.NewReader(""), &out, c2, WriteOptions{InputFormat: "csv"}); err == nil {
		t.Fatal("file offsets accepted")
	}
	for path, want := range map[string]string{"a.csv": "csv", "a.JSON": "json", "a.ndjson": "jsonl", "a.pq": "parquet", "a.avro": "avro", "a.csv.gz": "csv"} {
		if got, ok := InputFormatFromPath(path); !ok || got != want {
			t.Errorf("%s: %s", path, got)
		}
	}
	if _, ok := InputFormatFromPath("a.dat"); ok {
		t.Error(".dat implied a format")
	}
}

// TestToEBCDICLoadcard writes a DB2 UNLOAD layout from JSON.
func TestToEBCDICLoadcard(t *testing.T) {
	card := `LOAD DATA INDDN SYSREC LOG NO
INTO TABLE S.T
(
  ID    POSITION(1:4) INTEGER
, NAME  POSITION(5:9) CHAR(5)
)`
	cfg := baseConfig("json")
	var out bytes.Buffer
	_, err := RunToEBCDIC(card, true, strings.NewReader(`[{"id":-1,"name":"ab"}]`), &out, cfg, WriteOptions{InputFormat: "json"})
	if err != nil || strings.ToUpper(hexOf(out.Bytes())) != "FFFFFFFF8182404040" {
		t.Fatalf("%X %v", out.Bytes(), err)
	}
}

// A plain-http s3_endpoint is recorded in the run report, not only printed.
func TestToEBCDICReportRecordsPlainHTTPEndpoint(t *testing.T) {
	cb := "01 R.\n 05 CUST-ID PIC 9(4).\n"
	cfg := baseConfig("csv")
	cfg.S3Endpoint = "http://minio.example:9000"
	var out bytes.Buffer
	rep, err := RunToEBCDIC(cb, false, strings.NewReader("cust_id\n1\n"), &out, cfg, WriteOptions{InputFormat: "csv"})
	if err != nil {
		t.Fatal(err)
	}
	if len(rep.Warnings) != 1 || !strings.Contains(rep.Warnings[0], "plain http") {
		t.Fatalf("report warnings %q", rep.Warnings)
	}
	js, err := json.Marshal(rep)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(js), `"warnings":["s3_endpoint http://minio.example:9000 is plain http`) {
		t.Fatalf("report JSON %s", js)
	}
	var txt bytes.Buffer
	rep.WriteText(&txt)
	if !strings.Contains(txt.String(), "warning: s3_endpoint http://minio.example:9000") {
		t.Fatalf("report text:\n%s", txt.String())
	}
}
