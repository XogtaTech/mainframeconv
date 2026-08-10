package main

import (
	"flag"
	"path/filepath"
	"strings"
)

// Matching the output format to the -out filename.
//
// The format is a setting, not a consequence of the filename, and for a long
// time the two were allowed to disagree silently: the default is parquet, so
// `-out extract.csv` wrote a Parquet file under a .csv name. Nothing downstream
// can recover from that automatically — a spreadsheet, a text editor and every
// CSV loader all open it and show the Parquet magic "PAR1" followed by binary.
//
// So the filename now decides the format when nothing else has, and an explicit
// disagreement is refused rather than resolved by precedence.

// extFormats maps an output extension to the format that writes it.
var extFormats = map[string]string{
	".parquet": "parquet",
	".pq":      "parquet",
	".csv":     "csv",
	".json":    "json",
	".jsonl":   "jsonl",
	".ndjson":  "jsonl",
	".avro":    "avro",
}

// formatFromPath returns the output format implied by a path's extension.
// "-" (stdout), a directory, and any unrecognised extension imply nothing: a
// sharded run writes a directory, and an operator naming a file .dat or .out
// has expressed no preference.
func formatFromPath(path string) (string, bool) {
	if path == "" || path == "-" || strings.HasSuffix(path, "/") {
		return "", false
	}
	f, ok := extFormats[strings.ToLower(filepath.Ext(path))]
	return f, ok
}

// explicitOutputFormat reports whether the operator named a format, by the
// -output-format flag or by -O output_format=…. Only then can the filename and
// the format actually contradict each other.
func explicitOutputFormat(opts optionFlags) bool {
	set := false
	flag.Visit(func(f *flag.Flag) {
		if f.Name == "output-format" {
			set = true
		}
	})
	for k := range opts {
		if strings.ReplaceAll(strings.ToLower(strings.TrimSpace(k)), "-", "_") == "output_format" {
			return true
		}
	}
	return set
}

// canonFormat normalises a format name: empty means the parquet default, and
// ndjson is jsonl under another name.
func canonFormat(f string) string {
	switch strings.ToLower(strings.TrimSpace(f)) {
	case "":
		return "parquet"
	case "ndjson":
		return "jsonl"
	default:
		return strings.ToLower(strings.TrimSpace(f))
	}
}

func sameFormat(a, b string) bool { return canonFormat(a) == canonFormat(b) }
