//go:build !nocloud && !no_azure

// Remote storage backends linked into the command. A default build (and
// `go install github.com/xogtatech/mainframeconv/cmd/mainframeconv@main`)
// links all three. Each can be left out with a build tag, which drops its
// SDK from the binary; a URL whose backend is not linked is refused with an
// error naming it:
//
//	-tags nocloud    local files and stdio only
//	-tags no_s3      without s3:// and gs://   (AWS SDK)
//	-tags no_azure   without abfss:// and az://  (Azure SDK)
//	-tags no_hdfs    without hdfs://           (HDFS client, gokrb5)

package main

// abfss://, abfs://, az:// and azblob://, through the Azure SDK.
import _ "github.com/xogtatech/mainframeconv/storage/azure"
