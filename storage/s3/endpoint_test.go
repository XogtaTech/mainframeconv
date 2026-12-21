package s3

import (
	"context"
	"strings"
	"testing"

	"github.com/xogtatech/mainframeconv/storage"
)

// A library caller can build storage.Config without going through option
// parsing; the client still refuses an endpoint that carries credentials or is
// not an endpoint at all.
func TestClientRefusesBadEndpoint(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "test")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test")
	t.Setenv("AWS_REGION", "us-east-1")
	for _, ep := range []string{"https://user:secret@minio.example", "minio.example:9000", "file:///tmp"} {
		_, err := storage.Open(context.Background(), "s3://bucket/key", storage.Config{S3Endpoint: ep})
		if err == nil || !strings.Contains(err.Error(), "s3_endpoint") {
			t.Fatalf("%q: err %v, want an s3_endpoint refusal", ep, err)
		}
		if strings.Contains(err.Error(), "secret") {
			t.Fatalf("%q: error echoes the credential: %v", ep, err)
		}
	}
}

func TestConfigWarnsOnPlainHTTP(t *testing.T) {
	if w := (storage.Config{S3Endpoint: "http://127.0.0.1:9000"}).Warnings(); len(w) != 1 {
		t.Fatalf("warnings %q", w)
	}
	if w := (storage.Config{S3Endpoint: "https://s3.example"}).Warnings(); len(w) != 0 {
		t.Fatalf("warnings %q", w)
	}
}
