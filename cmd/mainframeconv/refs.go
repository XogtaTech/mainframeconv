package main

import (
	"context"
	"io"

	"bitbucket.agile.bns/scm/gcfoi/mainframeconv/config"
	"bitbucket.agile.bns/scm/gcfoi/mainframeconv/storage"
)

// The CLI reads its copybook and LOAD card through the same layer as the data,
// so a job can keep the schema next to the extract — both in the same bucket —
// rather than needing a local copy of one to read the other.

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

func readRef(cfg config.Config, ref string) ([]byte, error) {
	rc, err := storage.Open(context.Background(), ref, storageFor(cfg))
	if err != nil {
		return nil, err
	}
	defer rc.Close()
	return io.ReadAll(rc)
}
