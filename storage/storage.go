// Package storage opens this tool's inputs and outputs, local or remote.
//
// A mainframe extract is increasingly not a local file. It lands in ADLS or S3
// straight off the LPAR, or it has to arrive in a bucket for the lakehouse to
// pick it up, and staging it on local disk in between costs the one thing an
// AIX or container host does not have: space. So -data, -out and -copybook all
// accept a URL as readily as a path:
//
//	s3://bucket/key                                   AWS S3
//	s3://bucket/key      -O s3_endpoint=…             any S3-compatible store
//	gs://bucket/key                                   GCS, over its S3 interop API
//	abfss://container@account.dfs.core.windows.net/p  ADLS Gen2
//	az://container/blob  -O azure_account=…           Azure Blob
//	hdfs://namenode:8020/path                         HDFS, Kerberos or simple auth
//	/local/path, file:///local/path, -                filesystem and stdio
//
// # Backends are linked by import
//
// This package holds the local filesystem, stdio and the dispatch. Each remote
// backend lives in a subpackage that registers its schemes when imported, so a
// program that only reads local files does not link the cloud SDKs:
//
//	import _ "github.com/xogtatech/mainframeconv/storage/all"   // every backend
//	import _ "github.com/xogtatech/mainframeconv/storage/s3"    // s3://, gs://
//	import _ "github.com/xogtatech/mainframeconv/storage/azure" // abfss://, abfs://, az://, azblob://
//	import _ "github.com/xogtatech/mainframeconv/storage/hdfs"  // hdfs://
//
// The mainframeconv command links all three by default; -tags nocloud, no_s3,
// no_azure or no_hdfs leaves them out (cmd/mainframeconv/backend_*.go). A URL
// whose backend is not linked is refused with an error naming the package.
//
// The backend set and the URL forms follow cloudcopy, which already moves this
// platform's data: the same providers, the same auth strategies, and GCS
// reached through its S3 interop API rather than a second SDK. A file that
// cloudcopy can transfer is a file mainframeconv can read or write directly.
//
// # Credentials are never taken from the command line
//
// Every backend resolves credentials from the ambient chain its SDK already
// implements — environment, instance or pod identity, workload federation, the
// shared config file, a Kerberos ticket cache. Options configure *where* a
// thing is (endpoint, region, account, namenode, principal) and never *what the
// secret is*. A secret in argv is visible in the process table to every other
// user on the box, and lands in shell history and job logs; there is no flag
// here that can leak one.
package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
)

// Config carries the non-secret settings a backend needs. It is populated from
// -O options; see config.Config for the option names.
type Config struct {
	// S3, S3-compatible and GCS-over-interop.
	S3Endpoint  string // custom endpoint: MinIO, Ceph, ECS, storage.googleapis.com
	S3Region    string // region; defaults to the SDK chain, then us-east-1
	S3PathStyle bool   // path-style addressing, required by most on-prem stores

	// Azure Blob / ADLS Gen2.
	AzureAccount string // storage account, when the URL does not carry it

	// HDFS.
	HDFSNamenodes []string // namenode host:port list, when the URL has no host
	HDFSUser      string   // simple-auth user; ignored when Kerberos is on

	// Kerberos, for HDFS.
	KerberosPrincipal string // e.g. svc_ingest@BANK.EXAMPLE.COM
	KerberosKeytab    string // path to a keytab; unset means use the ticket cache
	KerberosCCache    string // explicit ticket cache path; else KRB5CCNAME/default
	KerberosConf      string // krb5.conf path; else KRB5_CONFIG, then /etc/krb5.conf
	HDFSServicePrinc  string // namenode service principal name, default "nn"
}

// ReaderAtCloser is random-access input: what sharding, -byte-range and
// -index-slice need, because each worker reads a different span of the same
// object. Every remote backend here serves it with ranged reads rather than by
// downloading the object first.
type ReaderAtCloser interface {
	io.ReaderAt
	io.Closer
	Size() int64
}

// Scheme returns the URL scheme of ref, or "" when it names a local path.
// A bare Windows drive letter (C:\data) is a path, not a scheme.
func Scheme(ref string) string {
	if ref == "" || ref == "-" {
		return ""
	}
	i := strings.Index(ref, "://")
	if i <= 0 {
		return ""
	}
	s := strings.ToLower(ref[:i])
	for _, c := range s {
		if !(c >= 'a' && c <= 'z') && !(c >= '0' && c <= '9') && c != '+' && c != '-' && c != '.' {
			return ""
		}
	}
	return s
}

// IsRemote reports whether ref names something other than the local filesystem
// or stdio. Callers use it to refuse combinations that need a real file.
func IsRemote(ref string) bool {
	switch Scheme(ref) {
	case "", "file":
		return false
	default:
		return true
	}
}

// Supported lists every scheme a backend of this module serves, linked or not,
// for error messages. Registered says which of them this build has linked.
var Supported = []string{"s3", "gs", "abfss", "abfs", "az", "azblob", "hdfs", "file"}

// backendPackage names the subpackage that serves each remote scheme.
var backendPackage = map[string]string{
	"s3": "storage/s3", "gs": "storage/s3",
	"abfss": "storage/azure", "abfs": "storage/azure", "az": "storage/azure", "azblob": "storage/azure",
	"hdfs": "storage/hdfs",
}

// Backend is a remote store: sequential and random-access input, streaming
// output, and size. A backend subpackage registers one from its init.
type Backend struct {
	Open   func(ctx context.Context, ref string, cfg Config) (io.ReadCloser, error)
	OpenAt func(ctx context.Context, ref string, cfg Config) (ReaderAtCloser, error)
	Create func(ctx context.Context, ref string, cfg Config) (io.WriteCloser, error)
	Size   func(ctx context.Context, ref string, cfg Config) (int64, error)
}

var (
	backendsMu sync.RWMutex
	backends   = map[string]Backend{}
)

// Register makes b serve the given schemes. It is called from a backend
// subpackage's init; registering a scheme twice is a programming error.
func Register(b Backend, schemes ...string) {
	backendsMu.Lock()
	defer backendsMu.Unlock()
	for _, s := range schemes {
		s = strings.ToLower(s)
		if _, dup := backends[s]; dup {
			panic("storage: scheme " + s + " registered twice")
		}
		backends[s] = b
	}
}

// Registered lists the remote schemes linked into this build, sorted.
func Registered() []string {
	backendsMu.RLock()
	defer backendsMu.RUnlock()
	out := make([]string, 0, len(backends))
	for s := range backends {
		out = append(out, s)
	}
	sort.Strings(out)
	return out
}

func backendFor(ref string) (Backend, error) {
	backendsMu.RLock()
	b, ok := backends[Scheme(ref)]
	backendsMu.RUnlock()
	if ok {
		return b, nil
	}
	return Backend{}, unsupported(ref)
}

func unsupported(ref string) error {
	s := Scheme(ref)
	if pkg, known := backendPackage[s]; known {
		return fmt.Errorf("storage: %q uses scheme %q, whose backend is not linked into this program "+
			"(the mainframeconv command links it unless built with -tags nocloud or no_%s; "+
			"a Go program imports github.com/xogtatech/mainframeconv/%s, or storage/all, to add it)",
			ref, s, strings.TrimPrefix(pkg, "storage/"), pkg)
	}
	return fmt.Errorf("storage: %q uses scheme %q, which this build does not support (known: %s)",
		ref, s, strings.Join(Supported, ", "))
}

// Open returns sequential input. "-" is stdin.
func Open(ctx context.Context, ref string, cfg Config) (io.ReadCloser, error) {
	if ref == "-" {
		return io.NopCloser(os.Stdin), nil
	}
	switch Scheme(ref) {
	case "", "file":
		return os.Open(localPath(ref))
	default:
		b, err := backendFor(ref)
		if err != nil {
			return nil, err
		}
		return b.Open(ctx, ref, cfg)
	}
}

// OpenReaderAt returns random-access input. Sharding and byte ranges need it;
// stdin cannot provide it, which is why those modes reject a pipe.
func OpenReaderAt(ctx context.Context, ref string, cfg Config) (ReaderAtCloser, error) {
	if ref == "-" {
		return nil, fmt.Errorf("storage: stdin cannot be read at an offset; this mode needs a file or an object")
	}
	switch Scheme(ref) {
	case "", "file":
		return openLocalAt(localPath(ref))
	default:
		b, err := backendFor(ref)
		if err != nil {
			return nil, err
		}
		return b.OpenAt(ctx, ref, cfg)
	}
}

// Create returns output. "-" is stdout.
//
// A remote writer streams: bytes go up as they are produced, so converting a
// 200 GB extract never needs 200 GB of local disk. Close is where an upload is
// finished and verified, so its error matters as much as any write error — a
// caller that ignores it can report success on an object that was never
// completed.
func Create(ctx context.Context, ref string, cfg Config) (io.WriteCloser, error) {
	if ref == "-" {
		return nopWriteCloser{os.Stdout}, nil
	}
	switch Scheme(ref) {
	case "", "file":
		return createLocal(localPath(ref))
	default:
		b, err := backendFor(ref)
		if err != nil {
			return nil, err
		}
		return b.Create(ctx, ref, cfg)
	}
}

// Size reports the byte length of an object or file, for progress and for the
// record-count arithmetic that fixed-length sharding does before reading.
func Size(ctx context.Context, ref string, cfg Config) (int64, error) {
	switch Scheme(ref) {
	case "", "file":
		fi, err := os.Stat(localPath(ref))
		if err != nil {
			return 0, err
		}
		return fi.Size(), nil
	default:
		b, err := backendFor(ref)
		if err != nil {
			return 0, err
		}
		return b.Size(ctx, ref, cfg)
	}
}

// Join extends a directory-like reference with a filename. Sharded and parted
// output write many files under one destination, and a URL joins with "/"
// whatever the host platform's separator is — filepath.Join would produce
// s3:\bucket\part-00000.parquet on Windows.
func Join(ref, name string) string {
	if IsRemote(ref) {
		return strings.TrimSuffix(ref, "/") + "/" + name
	}
	return filepath.Join(localPath(ref), name)
}

// MkdirAll creates a local directory. Object stores have no directories — a
// prefix exists because objects carry it — so this is a no-op for them.
func MkdirAll(ref string) error {
	if IsRemote(ref) {
		return nil
	}
	return os.MkdirAll(localPath(ref), 0o750)
}

// localPath strips a file:// prefix, leaving a path os can open.
func localPath(ref string) string {
	if Scheme(ref) != "file" {
		return ref
	}
	u, err := url.Parse(ref)
	if err != nil {
		return strings.TrimPrefix(ref, "file://")
	}
	// file:///a/b -> /a/b; file://host/a is not something we resolve.
	if u.Host != "" && u.Host != "localhost" {
		return u.Host + u.Path
	}
	return u.Path
}

// createLocal is the local output path, with the permissions the tool has
// always used: converted extracts can contain sensitive data and must never be
// world-readable. Chmod as well as create mode, so a path that already existed
// with looser permissions is tightened rather than left as-is.
func createLocal(path string) (io.WriteCloser, error) {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o640) // #nosec G302 G304 -- the output path the operator gave; 0640 by design (never world-readable, group-readable for the pipeline)
	if err != nil {
		return nil, err
	}
	if err := f.Chmod(0o640); err != nil {
		_ = f.Close()
		return nil, err
	}
	return f, nil
}

type localReaderAt struct {
	f    *os.File
	size int64
}

func (l *localReaderAt) ReadAt(p []byte, off int64) (int, error) { return l.f.ReadAt(p, off) }
func (l *localReaderAt) Close() error                            { return l.f.Close() }
func (l *localReaderAt) Size() int64                             { return l.size }

func openLocalAt(path string) (ReaderAtCloser, error) {
	f, err := os.Open(path) // #nosec G304 -- the input path the operator gave
	if err != nil {
		return nil, err
	}
	fi, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	return &localReaderAt{f: f, size: fi.Size()}, nil
}

type nopWriteCloser struct{ io.Writer }

func (nopWriteCloser) Close() error { return nil }

// RangeAt turns a ranged-read function into ReadAt semantics, which every
// remote backend shares: ReadAt must fill p or report io.EOF, while an HTTP
// range read is free to return short.
func RangeAt(p []byte, off, size int64, read func(off, n int64) (io.ReadCloser, error)) (int, error) {
	if off >= size {
		return 0, io.EOF
	}
	n := int64(len(p))
	if off+n > size {
		n = size - off
	}
	rc, err := read(off, n)
	if err != nil {
		return 0, err
	}
	defer rc.Close()
	got, err := io.ReadFull(rc, p[:n])
	if err == io.ErrUnexpectedEOF {
		err = io.EOF
	}
	if err == nil && int64(got) < int64(len(p)) {
		err = io.EOF
	}
	return got, err
}

// PipeUploader turns an SDK "upload everything this reader produces" call into
// the io.WriteCloser the conversion loop expects. The upload runs in its own
// goroutine and consumes the pipe as rows are written, so memory stays at the
// multipart buffer rather than the size of the extract.
//
// Close is the commit point. It closes the write half, waits for the upload to
// finish, and returns its error — an ignored Close error means reporting
// success on an object that may not exist.
type PipeUploader struct {
	pw   *io.PipeWriter
	done chan error
	once bool
	err  error
}

func NewPipeUploader(upload func(io.Reader) error) *PipeUploader {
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
	return &PipeUploader{pw: pw, done: done}
}

func (u *PipeUploader) Write(p []byte) (int, error) { return u.pw.Write(p) }

func (u *PipeUploader) Close() error {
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

// CheckS3Endpoint validates an s3_endpoint value and reports whether it is
// plain http. The endpoint is the customer's object store, so its transport is
// the customer's choice: http is accepted, and the caller warns and records it
// (see Config.Warnings). What is never accepted is a value that is not an
// endpoint: no scheme, a scheme other than http or https, no host, a query or
// fragment the client would silently drop, or credentials in the URL — this
// package never takes a secret as an option, and userinfo in an endpoint would
// be one, readable from the process table and job logs. An empty value means
// "the SDK's default endpoint" and is valid.
func CheckS3Endpoint(raw string) (plaintext bool, err error) {
	if raw == "" {
		return false, nil
	}
	u, err := url.Parse(raw)
	if err != nil {
		return false, fmt.Errorf("storage: s3_endpoint is not a URL: %w", err)
	}
	switch strings.ToLower(u.Scheme) {
	case "https":
	case "http":
		plaintext = true
	case "":
		return false, fmt.Errorf("storage: s3_endpoint %q has no scheme; give https://host[:port] (or http:// for a store that has no TLS)", raw)
	default:
		return false, fmt.Errorf("storage: s3_endpoint scheme %q is not http or https", u.Scheme)
	}
	if u.User != nil {
		return false, errors.New("storage: s3_endpoint carries credentials in the URL; remove them and use the SDK credential chain (environment, shared config, instance or pod identity)")
	}
	if u.Hostname() == "" {
		return false, fmt.Errorf("storage: s3_endpoint %q has no host", u.Redacted())
	}
	if u.Opaque != "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return false, fmt.Errorf("storage: s3_endpoint %q may carry only scheme, host, port and path", u.Redacted())
	}
	return plaintext, nil
}

// Warnings lists the settings that weaken the transport of a run. They are
// allowed — the store is the customer's and so is its TLS choice — but never
// silent: the command prints them and writes them into its report, and a
// library caller is expected to record them in its own evidence.
func (c Config) Warnings() []string {
	var w []string
	if plain, err := CheckS3Endpoint(c.S3Endpoint); err == nil && plain {
		w = append(w, fmt.Sprintf("s3_endpoint %s is plain http: object data travels unencrypted and the store's identity is not verified", c.S3Endpoint))
	}
	return w
}
