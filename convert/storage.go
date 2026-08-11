package convert

import (
	"context"
	"io"
	"os"

	"bitbucket.agile.bns/scm/gcfoi/mainframeconv/config"
	"bitbucket.agile.bns/scm/gcfoi/mainframeconv/storage"
)

// Inputs and outputs are references, not paths: a local path, or a bucket URL.
// Everything that used to call os.Open or os.Create goes through here, so the
// copybook, the data file and the output all gained remote support at once and
// none of the conversion logic had to learn about it.

// storageFor maps the tool's options onto the storage layer's settings.
func storageFor(cfg config.Config) storage.Config {
	return storage.Config{
		S3Endpoint:        cfg.S3Endpoint,
		S3Region:          cfg.S3Region,
		S3PathStyle:       cfg.S3PathStyle,
		AzureAccount:      cfg.AzureAccount,
		HDFSNamenodes:     cfg.HDFSNamenodes,
		HDFSUser:          cfg.HDFSUser,
		HDFSServicePrinc:  cfg.HDFSServicePrinc,
		KerberosPrincipal: cfg.KerberosPrincipal,
		KerberosKeytab:    cfg.KerberosKeytab,
		KerberosCCache:    cfg.KerberosCCache,
		KerberosConf:      cfg.KerberosConf,
	}
}

func openInput(cfg config.Config, ref string) (io.ReadCloser, error) {
	return storage.Open(context.Background(), ref, storageFor(cfg))
}

// openInputAt is random-access input, for sharding and byte ranges. Remote
// objects serve it with ranged reads, so a shard fetches only its own span.
func openInputAt(cfg config.Config, ref string) (storage.ReaderAtCloser, error) {
	return storage.OpenReaderAt(context.Background(), ref, storageFor(cfg))
}

func inputSize(cfg config.Config, ref string) (int64, error) {
	return storage.Size(context.Background(), ref, storageFor(cfg))
}

func readRef(cfg config.Config, ref string) ([]byte, error) {
	rc, err := openInput(cfg, ref)
	if err != nil {
		return nil, err
	}
	defer rc.Close()
	return io.ReadAll(rc)
}

// createOutput creates (or truncates) the output. Locally that means 0640
// permissions — converted extracts can contain sensitive data and must never be
// world-readable — and remotely it means a streaming upload, so a large
// conversion never has to be staged on local disk first.
func createOutput(cfg config.Config, ref string) (io.WriteCloser, error) {
	return storage.Create(context.Background(), ref, storageFor(cfg))
}

// finishOutput closes the output and reports the first failure.
//
// Close matters more than it looks. Locally it flushes; remotely it is the
// commit point of the upload, so an error there means the object was never
// completed and the run must not report success.
//
// A failed run removes a local part-written file so no downstream job reads it.
// A remote object is left to the store's own semantics: a multipart upload that
// never completed does not appear, and one that did is replaced by the next
// run rather than deleted here — issuing a delete on a failure path risks
// removing a good object when the failure was in reporting, not writing.
func finishOutput(w io.WriteCloser, cfg config.Config, ref string, n int, err error) (int, error) {
	cerr := w.Close()
	if err == nil && cerr != nil {
		err = cerr
	}
	if err != nil {
		if !storage.IsRemote(ref) {
			_ = os.Remove(ref)
		}
		return 0, err
	}
	return n, nil
}
