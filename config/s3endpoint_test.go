package config

import (
	"strings"
	"testing"
)

// The S3 endpoint is the customer's store, so plain http is allowed — but it
// is never silent, and a value that is not an endpoint is refused.
func TestS3EndpointHTTPIsAllowedAndWarned(t *testing.T) {
	c, err := FromOptions(map[string]string{"s3_endpoint": "http://minio.example:9000"})
	if err != nil {
		t.Fatalf("http endpoint refused: %v", err)
	}
	w := c.Warnings()
	if len(w) != 1 || !strings.Contains(w[0], "plain http") || !strings.Contains(w[0], "minio.example:9000") {
		t.Fatalf("warnings %q, want one naming the plain-http endpoint", w)
	}
}

func TestS3EndpointHTTPSHasNoWarning(t *testing.T) {
	for _, ep := range []string{"https://minio.example", "HTTPS://minio.example:9443/base", ""} {
		c, err := FromOptions(map[string]string{"s3_endpoint": ep})
		if err != nil {
			t.Fatalf("%q: %v", ep, err)
		}
		if w := c.Warnings(); len(w) != 0 {
			t.Fatalf("%q: unexpected warnings %q", ep, w)
		}
	}
}

func TestS3EndpointMalformedRefused(t *testing.T) {
	cases := map[string]string{
		"minio.example":                      "no scheme",
		"minio.example:9000":                 "is not http or https",
		"ftp://minio.example":                "is not http or https",
		"http://":                            "no host",
		"https://user:secret@minio.example":  "credentials",
		"https://key@minio.example":          "credentials",
		"https://minio.example/?X-Amz-Sig=1": "only scheme, host, port and path",
		"https://minio.example/#frag":        "only scheme, host, port and path",
		"https://minio.example:bad":          "not a URL",
	}
	for ep, want := range cases {
		_, err := FromOptions(map[string]string{"s3_endpoint": ep})
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%q: err %v, want one containing %q", ep, err, want)
		}
		if err != nil && strings.Contains(err.Error(), "secret") {
			t.Errorf("%q: error echoes the credential: %v", ep, err)
		}
	}
}
