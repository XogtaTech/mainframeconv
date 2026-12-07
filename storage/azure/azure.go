// Package azure adds abfss://, abfs://, az:// and azblob:// (Azure Blob and
// ADLS Gen2) to package storage. Import it for its side effect.
package azure

import (
	"context"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"

	"github.com/xogtatech/mainframeconv/storage"
)

func init() {
	storage.Register(storage.Backend{Open: openAzure, OpenAt: openAzureAt, Create: createAzure, Size: sizeAzure},
		"abfss", "abfs", "az", "azblob")
}

// ADLS Gen2 is Blob storage with a hierarchical namespace, and the Blob API
// reads and writes the same bytes the abfss:// driver does. Both URL dialects
// are accepted because both appear in the wild — Hadoop-style, which carries
// the account in the host:
//
//	abfss://container@account.dfs.core.windows.net/path/to/blob
//
// and the short form, where the account comes from -O azure_account or
// AZURE_STORAGE_ACCOUNT:
//
//	az://container/path/to/blob
type azureRef struct {
	account   string
	container string
	blob      string
}

func parseAzure(ref string, cfg storage.Config) (azureRef, error) {
	scheme := storage.Scheme(ref)
	rest := ref[len(scheme)+3:]

	var a azureRef
	if at := strings.Index(rest, "@"); at >= 0 && (scheme == "abfss" || scheme == "abfs") {
		a.container = rest[:at]
		host := rest[at+1:]
		slash := strings.Index(host, "/")
		if slash < 0 {
			return a, fmt.Errorf("storage: %q needs a path after the account host", ref)
		}
		a.account = strings.SplitN(host[:slash], ".", 2)[0]
		a.blob = strings.TrimPrefix(host[slash:], "/")
	} else {
		slash := strings.Index(rest, "/")
		if slash <= 0 {
			return a, fmt.Errorf("storage: %q needs the form %s://container/blob", ref, scheme)
		}
		a.container, a.blob = rest[:slash], rest[slash+1:]
		a.account = cfg.AzureAccount
		if a.account == "" {
			a.account = os.Getenv("AZURE_STORAGE_ACCOUNT")
		}
	}
	if a.account == "" {
		return a, fmt.Errorf("storage: %q does not name a storage account; set -O azure_account or AZURE_STORAGE_ACCOUNT", ref)
	}
	if a.blob == "" {
		return a, fmt.Errorf("storage: %q names a container but no blob", ref)
	}
	return a, nil
}

// azureClient authenticates in the order a managed environment expects.
//
// A SAS token is used when one is present, because a SAS is frequently the only
// thing a locked-down pipeline is granted. Otherwise the default identity chain
// runs: workload identity, managed identity, environment, developer CLI. An
// account key is deliberately not read from an option — only from the
// environment, where the platform's secret injection puts it.
func azureClient(a azureRef) (*azblob.Client, error) {
	svc := fmt.Sprintf("https://%s.blob.core.windows.net", a.account)

	if sas := strings.TrimSpace(os.Getenv("AZURE_STORAGE_SAS_TOKEN")); sas != "" {
		return azblob.NewClientWithNoCredential(svc+"?"+strings.TrimPrefix(sas, "?"), nil)
	}
	if key := strings.TrimSpace(os.Getenv("AZURE_STORAGE_KEY")); key != "" {
		cred, err := azblob.NewSharedKeyCredential(a.account, key)
		if err != nil {
			return nil, fmt.Errorf("storage: azure shared key: %w", err)
		}
		return azblob.NewClientWithSharedKeyCredential(svc, cred, nil)
	}
	cred, err := azidentity.NewDefaultAzureCredential(nil)
	if err != nil {
		return nil, fmt.Errorf("storage: azure credentials: %w", err)
	}
	return azblob.NewClient(svc, cred, nil)
}

func openAzure(ctx context.Context, ref string, cfg storage.Config) (io.ReadCloser, error) {
	a, err := parseAzure(ref, cfg)
	if err != nil {
		return nil, err
	}
	c, err := azureClient(a)
	if err != nil {
		return nil, err
	}
	resp, err := c.DownloadStream(ctx, a.container, a.blob, nil)
	if err != nil {
		return nil, fmt.Errorf("storage: reading %s: %w", ref, err)
	}
	return resp.Body, nil
}

func sizeAzure(ctx context.Context, ref string, cfg storage.Config) (int64, error) {
	a, err := parseAzure(ref, cfg)
	if err != nil {
		return 0, err
	}
	c, err := azureClient(a)
	if err != nil {
		return 0, err
	}
	props, err := c.ServiceClient().NewContainerClient(a.container).NewBlobClient(a.blob).GetProperties(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("storage: stat %s: %w", ref, err)
	}
	if props.ContentLength == nil {
		return 0, fmt.Errorf("storage: %s reported no length", ref)
	}
	return *props.ContentLength, nil
}

type azureReaderAt struct {
	ctx  context.Context
	c    *azblob.Client
	a    azureRef
	size int64
}

func (z *azureReaderAt) Size() int64  { return z.size }
func (z *azureReaderAt) Close() error { return nil }

func (z *azureReaderAt) ReadAt(p []byte, off int64) (int, error) {
	return storage.RangeAt(p, off, z.size, func(off, n int64) (io.ReadCloser, error) {
		resp, err := z.c.DownloadStream(z.ctx, z.a.container, z.a.blob, &azblob.DownloadStreamOptions{
			Range: azblob.HTTPRange{Offset: off, Count: n},
		})
		if err != nil {
			return nil, err
		}
		return resp.Body, nil
	})
}

func openAzureAt(ctx context.Context, ref string, cfg storage.Config) (storage.ReaderAtCloser, error) {
	a, err := parseAzure(ref, cfg)
	if err != nil {
		return nil, err
	}
	c, err := azureClient(a)
	if err != nil {
		return nil, err
	}
	size, err := sizeAzure(ctx, ref, cfg)
	if err != nil {
		return nil, err
	}
	return &azureReaderAt{ctx: ctx, c: c, a: a, size: size}, nil
}

func createAzure(ctx context.Context, ref string, cfg storage.Config) (io.WriteCloser, error) {
	a, err := parseAzure(ref, cfg)
	if err != nil {
		return nil, err
	}
	c, err := azureClient(a)
	if err != nil {
		return nil, err
	}
	return storage.NewPipeUploader(func(body io.Reader) error {
		_, err := c.UploadStream(ctx, a.container, a.blob, body, nil)
		if err != nil {
			return fmt.Errorf("storage: writing %s: %w", ref, err)
		}
		return nil
	}), nil
}
