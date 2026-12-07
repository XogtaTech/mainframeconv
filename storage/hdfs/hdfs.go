// Package hdfs adds hdfs:// (native protocol, Kerberos or simple auth) to
// package storage. Import it for its side effect.
package hdfs

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/user"
	"strings"

	gohdfs "github.com/colinmarc/hdfs/v2"
	krb "github.com/jcmturner/gokrb5/v8/client"
	krbconfig "github.com/jcmturner/gokrb5/v8/config"
	"github.com/jcmturner/gokrb5/v8/credentials"
	"github.com/jcmturner/gokrb5/v8/keytab"

	"github.com/xogtatech/mainframeconv/storage"
)

func init() {
	storage.Register(storage.Backend{Open: openHDFS, OpenAt: openHDFSAt, Create: createHDFS, Size: sizeHDFS}, "hdfs")
}

// HDFS speaks its native protocol here rather than WebHDFS: the same wire
// protocol the Hadoop client uses, so namenode failover, block locations and
// short-circuit reads behave as the cluster expects, and a ranged read is a
// real seek rather than a fresh HTTP request.
//
//	hdfs://namenode.bank.example.com:8020/data/extract.dat
//	hdfs:///data/extract.dat        with -O hdfs_namenodes=nn1:8020,nn2:8020
//
// # Kerberos
//
// A secured cluster is the normal case in a bank, and there are two ways in.
// A keytab is the one a scheduled job wants, since it needs no prior kinit and
// no ticket to expire mid-run:
//
//	-O kerberos_principal=svc_ingest@BANK.EXAMPLE.COM -O kerberos_keytab=/etc/security/svc.keytab
//
// Otherwise the ambient ticket cache is used — whatever kinit or the pod's
// sidecar has already put in place, found via -O kerberos_ccache, then
// KRB5CCNAME, then the default location. With neither, the client falls back to
// simple authentication, which an unsecured cluster accepts and a secured one
// will refuse with a GSS error naming the realm.
type hdfsRef struct {
	addrs []string
	path  string
}

func parseHDFS(ref string, cfg storage.Config) (hdfsRef, error) {
	rest := ref[len("hdfs://"):]
	var h hdfsRef
	slash := strings.Index(rest, "/")
	switch {
	case slash < 0:
		return h, fmt.Errorf("storage: %q names no path", ref)
	case slash == 0:
		// hdfs:///path — the namenodes must come from configuration.
		h.addrs = cfg.HDFSNamenodes
		h.path = rest
	default:
		h.addrs = []string{rest[:slash]}
		h.path = rest[slash:]
	}
	if len(h.addrs) == 0 {
		return h, fmt.Errorf("storage: %q gives no namenode; put one in the URL or set -O hdfs_namenodes", ref)
	}
	return h, nil
}

// kerberosClient builds a Kerberos client, or returns nil when the cluster is
// to be addressed with simple authentication.
func kerberosClient(cfg storage.Config) (*krb.Client, error) {
	confPath := cfg.KerberosConf
	if confPath == "" {
		confPath = os.Getenv("KRB5_CONFIG")
	}
	if confPath == "" {
		confPath = "/etc/krb5.conf"
	}

	ccache := cfg.KerberosCCache
	if ccache == "" {
		ccache = strings.TrimPrefix(os.Getenv("KRB5CCNAME"), "FILE:")
	}

	// Nothing configured and no ambient ticket: simple auth.
	if cfg.KerberosPrincipal == "" && cfg.KerberosKeytab == "" && ccache == "" {
		return nil, nil
	}

	krbCfg, err := krbconfig.Load(confPath)
	if err != nil {
		return nil, fmt.Errorf("storage: reading krb5 config %s: %w", confPath, err)
	}

	if cfg.KerberosKeytab != "" {
		if cfg.KerberosPrincipal == "" {
			return nil, fmt.Errorf("storage: kerberos_keytab needs kerberos_principal (user@REALM)")
		}
		user, realm, ok := strings.Cut(cfg.KerberosPrincipal, "@")
		if !ok {
			return nil, fmt.Errorf("storage: kerberos_principal %q must be user@REALM", cfg.KerberosPrincipal)
		}
		kt, err := keytab.Load(cfg.KerberosKeytab)
		if err != nil {
			return nil, fmt.Errorf("storage: reading keytab %s: %w", cfg.KerberosKeytab, err)
		}
		cl := krb.NewWithKeytab(user, realm, kt, krbCfg)
		if err := cl.Login(); err != nil {
			return nil, fmt.Errorf("storage: kerberos login for %s: %w", cfg.KerberosPrincipal, err)
		}
		return cl, nil
	}

	if ccache == "" {
		return nil, fmt.Errorf("storage: kerberos_principal set without a keytab and with no ticket cache; run kinit or set kerberos_keytab")
	}
	cc, err := credentials.LoadCCache(ccache)
	if err != nil {
		return nil, fmt.Errorf("storage: reading kerberos ticket cache %s: %w", ccache, err)
	}
	cl, err := krb.NewFromCCache(cc, krbCfg)
	if err != nil {
		return nil, fmt.Errorf("storage: kerberos ticket cache %s: %w", ccache, err)
	}
	return cl, nil
}

func hdfsClient(ref string, cfg storage.Config) (*gohdfs.Client, hdfsRef, error) {
	h, err := parseHDFS(ref, cfg)
	if err != nil {
		return nil, h, err
	}
	opts := gohdfs.ClientOptions{Addresses: h.addrs}

	kc, err := kerberosClient(cfg)
	if err != nil {
		return nil, h, err
	}
	if kc != nil {
		opts.KerberosClient = kc
		opts.KerberosServicePrincipleName = cfg.HDFSServicePrinc
		if opts.KerberosServicePrincipleName == "" {
			opts.KerberosServicePrincipleName = "nn"
		}
	} else {
		opts.User = cfg.HDFSUser
		if opts.User == "" {
			opts.User = os.Getenv("HADOOP_USER_NAME")
		}
		if opts.User == "" {
			if u, err := user.Current(); err == nil {
				opts.User = u.Username
			}
		}
	}

	c, err := gohdfs.NewClient(opts)
	if err != nil {
		return nil, h, fmt.Errorf("storage: connecting to %s: %w", strings.Join(h.addrs, ","), err)
	}
	return c, h, nil
}

// hdfsFile ties the open file to its client, so closing the file also releases
// the namenode connection rather than leaking it for the life of the process.
type hdfsFile struct {
	*gohdfs.FileReader
	c    *gohdfs.Client
	size int64
}

func (f *hdfsFile) Size() int64 { return f.size }

func (f *hdfsFile) Close() error {
	err := f.FileReader.Close()
	if cerr := f.c.Close(); err == nil {
		err = cerr
	}
	return err
}

func openHDFSFile(ref string, cfg storage.Config) (*hdfsFile, error) {
	c, h, err := hdfsClient(ref, cfg)
	if err != nil {
		return nil, err
	}
	fi, err := c.Stat(h.path)
	if err != nil {
		_ = c.Close()
		return nil, fmt.Errorf("storage: stat %s: %w", ref, err)
	}
	r, err := c.Open(h.path)
	if err != nil {
		_ = c.Close()
		return nil, fmt.Errorf("storage: reading %s: %w", ref, err)
	}
	return &hdfsFile{FileReader: r, c: c, size: fi.Size()}, nil
}

func openHDFS(_ context.Context, ref string, cfg storage.Config) (io.ReadCloser, error) {
	return openHDFSFile(ref, cfg)
}

func openHDFSAt(_ context.Context, ref string, cfg storage.Config) (storage.ReaderAtCloser, error) {
	return openHDFSFile(ref, cfg)
}

func sizeHDFS(_ context.Context, ref string, cfg storage.Config) (int64, error) {
	c, h, err := hdfsClient(ref, cfg)
	if err != nil {
		return 0, err
	}
	defer c.Close()
	fi, err := c.Stat(h.path)
	if err != nil {
		return 0, fmt.Errorf("storage: stat %s: %w", ref, err)
	}
	return fi.Size(), nil
}

// hdfsWriter closes the file and then the client, and reports whichever failed
// first: an HDFS write is not durable until the file is closed and the lease
// released, so a swallowed Close error is a silently truncated file.
type hdfsWriter struct {
	w *gohdfs.FileWriter
	c *gohdfs.Client
}

func (h *hdfsWriter) Write(p []byte) (int, error) { return h.w.Write(p) }

func (h *hdfsWriter) Close() error {
	err := h.w.Close()
	if cerr := h.c.Close(); err == nil {
		err = cerr
	}
	return err
}

func createHDFS(_ context.Context, ref string, cfg storage.Config) (io.WriteCloser, error) {
	c, h, err := hdfsClient(ref, cfg)
	if err != nil {
		return nil, err
	}
	// Replace rather than fail: a rerun of a job must be able to overwrite the
	// output it produced last time, which is how every other backend behaves.
	if _, statErr := c.Stat(h.path); statErr == nil {
		if rmErr := c.Remove(h.path); rmErr != nil {
			_ = c.Close()
			return nil, fmt.Errorf("storage: replacing %s: %w", ref, rmErr)
		}
	}
	if dir := parentDir(h.path); dir != "" && dir != "/" {
		_ = c.MkdirAll(dir, 0o750)
	}
	w, err := c.Create(h.path)
	if err != nil {
		_ = c.Close()
		return nil, fmt.Errorf("storage: writing %s: %w", ref, err)
	}
	return &hdfsWriter{w: w, c: c}, nil
}

func parentDir(p string) string {
	if i := strings.LastIndex(p, "/"); i > 0 {
		return p[:i]
	}
	return ""
}
