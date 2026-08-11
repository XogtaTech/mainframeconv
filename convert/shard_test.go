package convert

import (
	"bitbucket.agile.bns/scm/gcfoi/mainframeconv/config"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/xogtatech/gomainframe/copybook"
	"github.com/xogtatech/gomainframe/reader"
)

// writeTemp puts data in a temp file and returns its path and size.
func writeTemp(t *testing.T, name string, data []byte) (string, int64) {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	return path, int64(len(data))
}

func rdwStream(payloads ...int) []byte {
	var out []byte
	for _, n := range payloads {
		out = append(out, byte((n+4)>>8), byte(n+4), 0, 0)
		out = append(out, make([]byte, n)...)
	}
	return out
}

func TestBuildOffsetsFixed(t *testing.T) {
	path, size := writeTemp(t, "fixed.dat", make([]byte, 41*3))
	offs, err := buildOffsets(config.Config{}, path, &copybook.Node{},
		reader.Config{Format: reader.Fixed, RecordLength: 41}, size)
	if err != nil {
		t.Fatal(err)
	}
	if want := []int64{0, 41, 82}; !reflect.DeepEqual(offs, want) {
		t.Fatalf("fixed offsets: got %v want %v", offs, want)
	}
}

func TestBuildOffsetsRDW(t *testing.T) {
	path, size := writeTemp(t, "rdw.dat", rdwStream(14, 20, 8))
	offs, err := buildOffsets(config.Config{}, path, &copybook.Node{},
		reader.DefaultConfig(reader.VariableRDW, 0), size)
	if err != nil {
		t.Fatal(err)
	}
	if want := []int64{0, 18, 42}; !reflect.DeepEqual(offs, want) {
		t.Fatalf("rdw offsets: got %v want %v", offs, want)
	}
}
