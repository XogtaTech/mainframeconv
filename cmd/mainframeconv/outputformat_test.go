package main

import "testing"

func TestFormatFromPath(t *testing.T) {
	cases := []struct {
		path string
		want string
		ok   bool
	}{
		{"extract.parquet", "parquet", true},
		{"extract.pq", "parquet", true},
		{"extract.csv", "csv", true},
		{"extract.json", "json", true},
		{"extract.jsonl", "jsonl", true},
		{"extract.ndjson", "jsonl", true},
		{"extract.avro", "avro", true},
		{"EXTRACT.CSV", "csv", true},
		{"/tmp/a.b/extract.csv", "csv", true},

		// No preference expressed: stdout, a shard directory, or a name that
		// says nothing about format.
		{"-", "", false},
		{"", "", false},
		{"outdir/", "", false},
		{"extract.dat", "", false},
		{"extract", "", false},
	}
	for _, c := range cases {
		got, ok := formatFromPath(c.path)
		if got != c.want || ok != c.ok {
			t.Errorf("formatFromPath(%q) = (%q, %v), want (%q, %v)", c.path, got, ok, c.want, c.ok)
		}
	}
}

func TestSameFormat(t *testing.T) {
	// The empty format is the parquet default, and ndjson is jsonl — neither
	// must be reported as a contradiction.
	same := [][2]string{{"", "parquet"}, {"ndjson", "jsonl"}, {"CSV", "csv"}, {"parquet", "parquet"}}
	for _, p := range same {
		if !sameFormat(p[0], p[1]) {
			t.Errorf("sameFormat(%q, %q) = false, want true", p[0], p[1])
		}
	}
	differ := [][2]string{{"parquet", "csv"}, {"", "csv"}, {"avro", "jsonl"}}
	for _, p := range differ {
		if sameFormat(p[0], p[1]) {
			t.Errorf("sameFormat(%q, %q) = true, want false", p[0], p[1])
		}
	}
}

func TestExplicitOutputFormatFromOption(t *testing.T) {
	if explicitOutputFormat(optionFlags{"batch": "10"}) {
		t.Error("no output_format option should not count as explicit")
	}
	for _, k := range []string{"output_format", "output-format", " Output_Format "} {
		if !explicitOutputFormat(optionFlags{k: "csv"}) {
			t.Errorf("-O %s=csv should count as explicit", k)
		}
	}
}
