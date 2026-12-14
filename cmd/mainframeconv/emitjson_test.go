package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/xogtatech/mainframeconv/config"
)

// -emit json frames records through canon, so every framing option the
// Parquet path honours has to reach it. rdw_adjustment, is_rdw_big_endian and
// the record offsets were accepted and dropped: rdw_le_adj failed with "short
// RDW record" and rec_offsets decoded its header bytes as data.
func TestEmitJSONHonoursFramingOptions(t *testing.T) {
	for _, tc := range []struct {
		fixture string
		opts    map[string]string
		wrap    func([]byte) []byte
	}{
		{"rdw_le_adj", map[string]string{"record_format": "V", "is_rdw_big_endian": "false", "rdw_adjustment": "-4"}, nil},
		{"rec_offsets", map[string]string{"record_length": "13", "record_start_offset": "2", "record_end_offset": "1"}, nil},
		// file_start_offset / file_end_offset window the input, as for Parquet.
		{"rdw_be", map[string]string{"record_format": "V", "file_start_offset": "6", "file_end_offset": "3"},
			func(b []byte) []byte { return append(append([]byte("HEADER"), b...), "TRL"...) }},
	} {
		t.Run(tc.fixture, func(t *testing.T) {
			cpy, err := os.ReadFile(filepath.Join("testdata", tc.fixture+".cpy"))
			if err != nil {
				t.Fatal(err)
			}
			data, err := os.ReadFile(filepath.Join("testdata", tc.fixture+".dat"))
			if err != nil {
				t.Fatal(err)
			}
			if tc.wrap != nil {
				data = tc.wrap(data)
			}
			cfg, err := config.FromOptions(tc.opts)
			if err != nil {
				t.Fatal(err)
			}
			rows, err := decodeJSONRows(string(cpy), data, cfg)
			if err != nil {
				t.Fatal(err)
			}
			// Compare as JSON, the form -emit json writes.
			b, err := json.Marshal(rows)
			if err != nil {
				t.Fatal(err)
			}
			var got []any
			if err := json.Unmarshal(b, &got); err != nil {
				t.Fatal(err)
			}
			if want := expectedRecords(t, tc.fixture); !reflect.DeepEqual(got, want) {
				t.Errorf("got  %v\nwant %v", got, want)
			}
		})
	}
}

func expectedRecords(t *testing.T, fixture string) []any {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", fixture+".expected.json"))
	if err != nil {
		t.Fatal(err)
	}
	var exp struct {
		Records []any `json:"records"`
	}
	if err := json.Unmarshal(b, &exp); err != nil {
		t.Fatal(err)
	}
	return exp.Records
}
