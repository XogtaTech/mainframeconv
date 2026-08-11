package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/feature/s3/manager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// One S3 client serves three things, which is why there is no separate GCS SDK
// here. s3:// is AWS or, with s3_endpoint set, any S3-compatible store — MinIO,
// Ceph, ECS, NetApp. gs:// is Google Cloud Storage through its S3 interop API,
// the same route cloudcopy takes: an HMAC key pair against
// storage.googleapis.com. Adding cloud.google.com/go/storage for that would
// pull gRPC and its transitive weight into every build for behaviour the S3
// client already covers.
const gcsInteropEndpoint = "https://storage.googleapis.com"

// s3Ref is a parsed bucket/key pair.
type s3Ref struct {
	bucket string
	key    string
	gcs    bool
}

func parseS3(ref string) (s3Ref, error) {
	scheme := Scheme(ref)
	rest := ref[len(scheme)+3:]
	i := strings.Index(rest, "/")
	if i <= 0 || i == len(rest)-1 {
		return s3Ref{}, fmt.Errorf("storage: %q needs the form %s://bucket/key", ref, scheme)
	}
	return s3Ref{bucket: rest[:i], key: rest[i+1:], gcs: scheme == "gs"}, nil
}

// s3Client builds a client for the reference. Credentials come from the SDK's
// own chain — environment, shared config, IRSA/pod identity, EC2 role — with
// one addition: GCS interop keys are conventionally carried in GCS-specific
// variables, so those are honoured before falling back to the chain.
func s3Client(ctx context.Context, r s3Ref, cfg Config) (*s3.Client, error) {
	opts := []func(*awsconfig.LoadOptions) error{}
	region := cfg.S3Region
	if region == "" {
		region = os.Getenv("AWS_REGION")
	}
	if region == "" && r.gcs {
		region = "auto"
	}
	if region != "" {
		opts = append(opts, awsconfig.WithRegion(region))
	}
	if r.gcs {
		if id, secret := os.Getenv("GCS_ACCESS_KEY_ID"), os.Getenv("GCS_SECRET_ACCESS_KEY"); id != "" && secret != "" {
			opts = append(opts, awsconfig.WithCredentialsProvider(
				credentials.NewStaticCredentialsProvider(id, secret, "")))
		}
	}

	awsCfg, err := awsconfig.LoadDefaultConfig(ctx, opts...)
	if err != nil {
		return nil, fmt.Errorf("storage: loading cloud credentials: %w", err)
	}
	if awsCfg.Region == "" {
		awsCfg.Region = "us-east-1" // required by the signer; ignored by most stores
	}

	endpoint := cfg.S3Endpoint
	pathStyle := cfg.S3PathStyle
	if r.gcs && endpoint == "" {
		endpoint = gcsInteropEndpoint
		pathStyle = true
	}
	return s3.NewFromConfig(awsCfg, func(o *s3.Options) {
		if endpoint != "" {
			o.BaseEndpoint = aws.String(endpoint)
		}
		// On-prem stores rarely have wildcard DNS for virtual-host addressing.
		if pathStyle {
			o.UsePathStyle = true
		}
	}), nil
}

func openS3(ctx context.Context, ref string, cfg Config) (io.ReadCloser, error) {
	r, err := parseS3(ref)
	if err != nil {
		return nil, err
	}
	c, err := s3Client(ctx, r, cfg)
	if err != nil {
		return nil, err
	}
	out, err := c.GetObject(ctx, &s3.GetObjectInput{Bucket: &r.bucket, Key: &r.key})
	if err != nil {
		return nil, fmt.Errorf("storage: reading %s: %w", ref, err)
	}
	return out.Body, nil
}

func sizeS3(ctx context.Context, ref string, cfg Config) (int64, error) {
	r, err := parseS3(ref)
	if err != nil {
		return 0, err
	}
	c, err := s3Client(ctx, r, cfg)
	if err != nil {
		return 0, err
	}
	head, err := c.HeadObject(ctx, &s3.HeadObjectInput{Bucket: &r.bucket, Key: &r.key})
	if err != nil {
		return 0, fmt.Errorf("storage: stat %s: %w", ref, err)
	}
	if head.ContentLength == nil {
		return 0, fmt.Errorf("storage: %s reported no length", ref)
	}
	return *head.ContentLength, nil
}

type s3ReaderAt struct {
	ctx  context.Context
	c    *s3.Client
	r    s3Ref
	size int64
}

func (s *s3ReaderAt) Size() int64  { return s.size }
func (s *s3ReaderAt) Close() error { return nil }

func (s *s3ReaderAt) ReadAt(p []byte, off int64) (int, error) {
	return rangeAt(p, off, s.size, func(off, n int64) (io.ReadCloser, error) {
		rng := fmt.Sprintf("bytes=%d-%d", off, off+n-1)
		out, err := s.c.GetObject(s.ctx, &s3.GetObjectInput{
			Bucket: &s.r.bucket, Key: &s.r.key, Range: &rng,
		})
		if err != nil {
			return nil, err
		}
		return out.Body, nil
	})
}

func openS3At(ctx context.Context, ref string, cfg Config) (ReaderAtCloser, error) {
	r, err := parseS3(ref)
	if err != nil {
		return nil, err
	}
	c, err := s3Client(ctx, r, cfg)
	if err != nil {
		return nil, err
	}
	head, err := c.HeadObject(ctx, &s3.HeadObjectInput{Bucket: &r.bucket, Key: &r.key})
	if err != nil {
		return nil, fmt.Errorf("storage: stat %s: %w", ref, err)
	}
	if head.ContentLength == nil {
		return nil, fmt.Errorf("storage: %s reported no length", ref)
	}
	return &s3ReaderAt{ctx: ctx, c: c, r: r, size: *head.ContentLength}, nil
}

func createS3(ctx context.Context, ref string, cfg Config) (io.WriteCloser, error) {
	r, err := parseS3(ref)
	if err != nil {
		return nil, err
	}
	c, err := s3Client(ctx, r, cfg)
	if err != nil {
		return nil, err
	}
	up := manager.NewUploader(c)
	return newPipeUploader(func(body io.Reader) error {
		_, err := up.Upload(ctx, &s3.PutObjectInput{Bucket: &r.bucket, Key: &r.key, Body: body})
		if err != nil {
			return fmt.Errorf("storage: writing %s: %w", ref, err)
		}
		return nil
	}), nil
}

// pipeUploader turns an SDK "upload everything this reader produces" call into
// the io.WriteCloser the conversion loop expects. The upload runs in its own
// goroutine and consumes the pipe as rows are written, so memory stays at the
// multipart buffer rather than the size of the extract.
//
// Close is the commit point. It closes the write half, waits for the upload to
// finish, and returns its error — an ignored Close error means reporting
// success on an object that may not exist.
type pipeUploader struct {
	pw   *io.PipeWriter
	done chan error
	once bool
	err  error
}

func newPipeUploader(upload func(io.Reader) error) *pipeUploader {
	pr, pw := io.Pipe()
	done := make(chan error, 1)
	go func() {
		err := upload(pr)
		// Unblock any writer still going if the upload died early, so a failed
		// conversion surfaces the upload error instead of deadlocking.
		if err != nil {
			_ = pr.CloseWithError(err)
		} else {
			_ = pr.Close()
		}
		done <- err
	}()
	return &pipeUploader{pw: pw, done: done}
}

func (u *pipeUploader) Write(p []byte) (int, error) { return u.pw.Write(p) }

func (u *pipeUploader) Close() error {
	if u.once {
		return u.err
	}
	u.once = true
	closeErr := u.pw.Close()
	uploadErr := <-u.done
	switch {
	case uploadErr != nil:
		u.err = uploadErr
	case closeErr != nil && !errors.Is(closeErr, io.ErrClosedPipe):
		u.err = closeErr
	}
	return u.err
}
