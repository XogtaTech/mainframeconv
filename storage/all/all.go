// Package all links every remote storage backend: S3 (and GCS over its S3
// interop API), Azure Blob / ADLS Gen2, and HDFS. Import it for its side
// effect where a program should accept every URL form package storage knows.
package all

import (
	_ "github.com/xogtatech/mainframeconv/storage/azure"
	_ "github.com/xogtatech/mainframeconv/storage/hdfs"
	_ "github.com/xogtatech/mainframeconv/storage/s3"
)
