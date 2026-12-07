package hdfs

import (
	"testing"

	"github.com/xogtatech/mainframeconv/storage"
)

func TestParseHDFS(t *testing.T) {
	h, err := parseHDFS("hdfs://nn1.bank:8020/data/extract.dat", storage.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if len(h.addrs) != 1 || h.addrs[0] != "nn1.bank:8020" || h.path != "/data/extract.dat" {
		t.Errorf("got %+v", h)
	}
	// hdfs:///path takes its namenodes from configuration.
	h2, err := parseHDFS("hdfs:///data/extract.dat", storage.Config{HDFSNamenodes: []string{"nn1:8020", "nn2:8020"}})
	if err != nil {
		t.Fatal(err)
	}
	if len(h2.addrs) != 2 || h2.path != "/data/extract.dat" {
		t.Errorf("got %+v", h2)
	}
	if _, err := parseHDFS("hdfs:///data/x.dat", storage.Config{}); err == nil {
		t.Error("hdfs:/// with no configured namenode should be rejected")
	}
}
