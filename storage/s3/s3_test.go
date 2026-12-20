package s3

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/xogtatech/mainframeconv/storage"
)

// A stub S3 endpoint, so the client wiring is exercised for real: request
// signing, path-style addressing, ranged GETs and the streaming upload. Those
// are the parts most likely to be wrong, and none of them can be checked by
// parsing a URL. It is not a conformance test of S3 — it is a test that this
// package drives the SDK the way it thinks it does.
type stubS3 struct {
	mu      sync.Mutex
	objects map[string][]byte
}

func newStubS3(t *testing.T) (*stubS3, string) {
	t.Helper()
	s := &stubS3{objects: map[string][]byte{}}
	srv := httptest.NewServer(s)
	t.Cleanup(srv.Close)
	// Credentials must exist for the signer; the stub does not verify them.
	t.Setenv("AWS_ACCESS_KEY_ID", "test")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test")
	t.Setenv("AWS_REGION", "us-east-1")
	return s, srv.URL
}

func (s *stubS3) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimPrefix(r.URL.Path, "/") // path-style: /bucket/key
	s.mu.Lock()
	defer s.mu.Unlock()

	switch r.Method {
	case http.MethodPut:
		body, _ := io.ReadAll(r.Body)
		s.objects[key] = body
		w.WriteHeader(http.StatusOK)
	case http.MethodHead:
		obj, ok := s.objects[key]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(obj)))
		w.WriteHeader(http.StatusOK)
	case http.MethodGet:
		obj, ok := s.objects[key]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if rng := r.Header.Get("Range"); rng != "" {
			var start, end int
			if _, err := fmt.Sscanf(rng, "bytes=%d-%d", &start, &end); err == nil {
				if end >= len(obj) {
					end = len(obj) - 1
				}
				w.Header().Set("Content-Length", strconv.Itoa(end-start+1))
				w.WriteHeader(http.StatusPartialContent)
				_, _ = w.Write(obj[start : end+1]) // nosemgrep: go.lang.security.audit.xss.no-direct-write-to-responsewriter.no-direct-write-to-responsewriter -- test only: a fake S3 server returning object bytes
				return
			}
		}
		w.Header().Set("Content-Length", strconv.Itoa(len(obj)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(obj) // nosemgrep: go.lang.security.audit.xss.no-direct-write-to-responsewriter.no-direct-write-to-responsewriter -- test only: a fake S3 server returning object bytes
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func TestS3RoundTrip(t *testing.T) {
	stub, endpoint := newStubS3(t)
	cfg := storage.Config{S3Endpoint: endpoint, S3PathStyle: true, S3Region: "us-east-1"}
	ctx := context.Background()
	const ref = "s3://bucket/prefix/extract.parquet"
	payload := []byte("PAR1 pretend this is a converted extract PAR1")

	w, err := storage.Create(ctx, ref, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(payload); err != nil {
		t.Fatal(err)
	}
	// Close is the commit point: the object must not exist before it, and the
	// error it returns is the one that decides whether the run succeeded.
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	stub.mu.Lock()
	stored, ok := stub.objects["bucket/prefix/extract.parquet"]
	stub.mu.Unlock()
	if !ok {
		t.Fatal("object was not uploaded under the expected key")
	}
	if !bytes.Equal(stored, payload) {
		t.Errorf("stored %q, want %q", stored, payload)
	}

	size, err := storage.Size(ctx, ref, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if size != int64(len(payload)) {
		t.Errorf("Size = %d, want %d", size, len(payload))
	}

	r, err := storage.Open(ctx, ref, cfg)
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(r)
	_ = r.Close()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, payload) {
		t.Errorf("read back %q, want %q", got, payload)
	}
}

// Sharding reads spans of one object concurrently; each shard must see its own
// bytes and nothing else.
func TestS3RangedReads(t *testing.T) {
	stub, endpoint := newStubS3(t)
	cfg := storage.Config{S3Endpoint: endpoint, S3PathStyle: true, S3Region: "us-east-1"}
	ctx := context.Background()
	const ref = "s3://bucket/data.dat"
	stub.objects["bucket/data.dat"] = []byte("0123456789ABCDEF")

	ra, err := storage.OpenReaderAt(ctx, ref, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer ra.Close()
	if ra.Size() != 16 {
		t.Fatalf("Size = %d, want 16", ra.Size())
	}

	buf := make([]byte, 6)
	if _, err := ra.ReadAt(buf, 4); err != nil {
		t.Fatal(err)
	}
	if string(buf) != "456789" {
		t.Errorf("ReadAt(6, 4) = %q, want %q", buf, "456789")
	}

	// The shape sharding actually uses.
	sec := io.NewSectionReader(ra, 10, 6)
	got, err := io.ReadAll(sec)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "ABCDEF" {
		t.Errorf("section = %q, want %q", got, "ABCDEF")
	}

	// Reading past the end reports EOF rather than hanging or over-reading.
	if _, err := ra.ReadAt(buf, 14); err != io.EOF {
		t.Errorf("ReadAt past end: err = %v, want io.EOF", err)
	}
}

// gs:// is GCS through its S3 interop API, so it must resolve to the interop
// endpoint and path-style addressing unless told otherwise.
func TestGCSUsesInteropDefaults(t *testing.T) {
	r, err := parseS3("gs://bucket/key")
	if err != nil {
		t.Fatal(err)
	}
	if !r.gcs {
		t.Fatal("gs:// should be flagged as GCS")
	}
	t.Setenv("GCS_ACCESS_KEY_ID", "hmac-id")
	t.Setenv("GCS_SECRET_ACCESS_KEY", "hmac-secret")
	c, err := s3Client(context.Background(), r, storage.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if c.Options().BaseEndpoint == nil || *c.Options().BaseEndpoint != gcsInteropEndpoint {
		t.Errorf("BaseEndpoint = %v, want %s", c.Options().BaseEndpoint, gcsInteropEndpoint)
	}
	if !c.Options().UsePathStyle {
		t.Error("GCS interop needs path-style addressing")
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
