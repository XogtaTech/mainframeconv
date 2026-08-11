package storage

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"testing"
)

func TestScheme(t *testing.T) {
	cases := map[string]string{
		"s3://bucket/key":                       "s3",
		"gs://bucket/key":                       "gs",
		"abfss://c@acct.dfs.core.windows.net/p": "abfss",
		"az://container/blob":                   "az",
		"hdfs://nn:8020/path":                   "hdfs",
		"file:///tmp/x":                         "file",
		"/tmp/x":                                "",
		"relative/path.dat":                     "",
		"-":                                     "",
		"":                                      "",
		// A Windows path is a path, not a scheme.
		`C:\data\extract.dat`: "",
	}
	for in, want := range cases {
		if got := Scheme(in); got != want {
			t.Errorf("Scheme(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestIsRemote(t *testing.T) {
	remote := []string{"s3://b/k", "gs://b/k", "abfss://c@a.dfs.core.windows.net/p", "hdfs://nn/p", "az://c/b"}
	for _, r := range remote {
		if !IsRemote(r) {
			t.Errorf("IsRemote(%q) = false, want true", r)
		}
	}
	// A local file and stdio are not remote; file:// is still the filesystem.
	for _, l := range []string{"/tmp/x", "x.dat", "-", "file:///tmp/x", ""} {
		if IsRemote(l) {
			t.Errorf("IsRemote(%q) = true, want false", l)
		}
	}
}

func TestJoinUsesSlashesForRemote(t *testing.T) {
	// filepath.Join would produce s3:\bucket\part-00000.parquet on Windows,
	// which is not a URL anywhere.
	if got, want := Join("s3://bucket/prefix", "part-00000.parquet"), "s3://bucket/prefix/part-00000.parquet"; got != want {
		t.Errorf("Join remote = %q, want %q", got, want)
	}
	if got, want := Join("s3://bucket/prefix/", "part-00000.parquet"), "s3://bucket/prefix/part-00000.parquet"; got != want {
		t.Errorf("Join remote with trailing slash = %q, want %q", got, want)
	}
	if got, want := Join("/tmp/out", "part-00000.parquet"), filepath.Join("/tmp/out", "part-00000.parquet"); got != want {
		t.Errorf("Join local = %q, want %q", got, want)
	}
}

func TestLocalPath(t *testing.T) {
	for in, want := range map[string]string{
		"file:///tmp/x":          "/tmp/x",
		"file://localhost/tmp/x": "/tmp/x",
		"/tmp/x":                 "/tmp/x",
	} {
		if got := localPath(in); got != want {
			t.Errorf("localPath(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestParseS3(t *testing.T) {
	r, err := parseS3("s3://my-bucket/some/deep/key.dat")
	if err != nil {
		t.Fatal(err)
	}
	if r.bucket != "my-bucket" || r.key != "some/deep/key.dat" || r.gcs {
		t.Errorf("got %+v", r)
	}
	g, err := parseS3("gs://gbucket/k")
	if err != nil {
		t.Fatal(err)
	}
	if !g.gcs || g.bucket != "gbucket" {
		t.Errorf("gs:// should parse as a GCS reference, got %+v", g)
	}
	for _, bad := range []string{"s3://bucket", "s3://", "s3:///key", "s3://bucket/"} {
		if _, err := parseS3(bad); err == nil {
			t.Errorf("parseS3(%q) should have failed", bad)
		}
	}
}

func TestParseAzure(t *testing.T) {
	// Hadoop-style carries the account in the host.
	a, err := parseAzure("abfss://extracts@bnsdata.dfs.core.windows.net/mainframe/cust.dat", Config{})
	if err != nil {
		t.Fatal(err)
	}
	if a.account != "bnsdata" || a.container != "extracts" || a.blob != "mainframe/cust.dat" {
		t.Errorf("got %+v", a)
	}
	// Short form takes the account from configuration.
	b, err := parseAzure("az://extracts/cust.dat", Config{AzureAccount: "bnsdata"})
	if err != nil {
		t.Fatal(err)
	}
	if b.account != "bnsdata" || b.container != "extracts" || b.blob != "cust.dat" {
		t.Errorf("got %+v", b)
	}
	// Short form without an account must say so rather than guess.
	t.Setenv("AZURE_STORAGE_ACCOUNT", "")
	if _, err := parseAzure("az://extracts/cust.dat", Config{}); err == nil {
		t.Error("az:// with no account should be rejected")
	}
}

func TestParseHDFS(t *testing.T) {
	h, err := parseHDFS("hdfs://nn1.bank:8020/data/extract.dat", Config{})
	if err != nil {
		t.Fatal(err)
	}
	if len(h.addrs) != 1 || h.addrs[0] != "nn1.bank:8020" || h.path != "/data/extract.dat" {
		t.Errorf("got %+v", h)
	}
	// hdfs:///path takes its namenodes from configuration.
	h2, err := parseHDFS("hdfs:///data/extract.dat", Config{HDFSNamenodes: []string{"nn1:8020", "nn2:8020"}})
	if err != nil {
		t.Fatal(err)
	}
	if len(h2.addrs) != 2 || h2.path != "/data/extract.dat" {
		t.Errorf("got %+v", h2)
	}
	if _, err := parseHDFS("hdfs:///data/x.dat", Config{}); err == nil {
		t.Error("hdfs:/// with no configured namenode should be rejected")
	}
}

func TestLocalRoundTrip(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "out.bin")
	payload := []byte("EBCDIC bytes would go here")

	w, err := Create(context.Background(), path, Config{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(payload); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	// Converted extracts can contain sensitive data: never world-readable.
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if perm := fi.Mode().Perm(); perm != 0o640 {
		t.Errorf("output mode = %o, want 640", perm)
	}

	r, err := Open(context.Background(), path, Config{})
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(r)
	if err != nil {
		t.Fatal(err)
	}
	_ = r.Close()
	if !bytes.Equal(got, payload) {
		t.Errorf("read back %q, want %q", got, payload)
	}

	size, err := Size(context.Background(), path, Config{})
	if err != nil {
		t.Fatal(err)
	}
	if size != int64(len(payload)) {
		t.Errorf("Size = %d, want %d", size, len(payload))
	}
}

func TestLocalReaderAt(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "in.bin")
	if err := os.WriteFile(path, []byte("0123456789"), 0o600); err != nil {
		t.Fatal(err)
	}
	ra, err := OpenReaderAt(context.Background(), path, Config{})
	if err != nil {
		t.Fatal(err)
	}
	defer ra.Close()
	if ra.Size() != 10 {
		t.Fatalf("Size = %d, want 10", ra.Size())
	}
	buf := make([]byte, 4)
	if _, err := ra.ReadAt(buf, 3); err != nil {
		t.Fatal(err)
	}
	if string(buf) != "3456" {
		t.Errorf("ReadAt = %q, want %q", buf, "3456")
	}
	// A section of it is what sharding hands to the record reader.
	sec := io.NewSectionReader(ra, 2, 3)
	got, err := io.ReadAll(sec)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "234" {
		t.Errorf("section = %q, want %q", got, "234")
	}
}

// Stdin cannot be read at an offset, so the modes that need one must say so
// rather than fail later with a confusing read error.
func TestReaderAtRejectsStdin(t *testing.T) {
	if _, err := OpenReaderAt(context.Background(), "-", Config{}); err == nil {
		t.Error("OpenReaderAt(\"-\") should fail")
	}
}

func TestUnsupportedSchemeNamesTheKnownOnes(t *testing.T) {
	_, err := Open(context.Background(), "wasbs://c@a.blob.core.windows.net/p", Config{})
	if err == nil {
		t.Fatal("an unknown scheme should be refused")
	}
	if !bytes.Contains([]byte(err.Error()), []byte("s3")) {
		t.Errorf("error should list the supported schemes, got %v", err)
	}
}

// rangeAt is the shared bridge from ranged HTTP reads to ReadAt semantics: fill
// the buffer, or report io.EOF at the end of the object.
func TestRangeAtReportsEOF(t *testing.T) {
	const size = 10
	src := []byte("0123456789")
	read := func(off, n int64) (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(src[off : off+n])), nil
	}
	buf := make([]byte, 4)
	n, err := rangeAt(buf, 8, size, read) // only 2 bytes left
	if n != 2 {
		t.Errorf("n = %d, want 2", n)
	}
	if err != io.EOF {
		t.Errorf("err = %v, want io.EOF", err)
	}
	if _, err := rangeAt(buf, size, size, read); err != io.EOF {
		t.Errorf("reading at EOF: err = %v, want io.EOF", err)
	}
}
