package azure

import (
	"testing"

	"github.com/xogtatech/mainframeconv/storage"
)

func TestParseAzure(t *testing.T) {
	// Hadoop-style carries the account in the host.
	a, err := parseAzure("abfss://extracts@bnsdata.dfs.core.windows.net/mainframe/cust.dat", storage.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if a.account != "bnsdata" || a.container != "extracts" || a.blob != "mainframe/cust.dat" {
		t.Errorf("got %+v", a)
	}
	// Short form takes the account from configuration.
	b, err := parseAzure("az://extracts/cust.dat", storage.Config{AzureAccount: "bnsdata"})
	if err != nil {
		t.Fatal(err)
	}
	if b.account != "bnsdata" || b.container != "extracts" || b.blob != "cust.dat" {
		t.Errorf("got %+v", b)
	}
	// Short form without an account must say so rather than guess.
	t.Setenv("AZURE_STORAGE_ACCOUNT", "")
	if _, err := parseAzure("az://extracts/cust.dat", storage.Config{}); err == nil {
		t.Error("az:// with no account should be rejected")
	}
}
