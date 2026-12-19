package parquetw

import (
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
)

// writerProperties is how every Parquet file this package writes is encoded:
// the codec asked for (Snappy unless configured otherwise), data page v1, and
// format version 1.0 in the footer, plus whatever a writer adds on top.
//
// The footer version is the one that matters to an older reader. arrow-go's
// default records version 2 there, and Impala 4.0 — the Impala of Cloudera
// CDP 7.1.9 — refuses such a file before reading a page ("unsupported
// version. file version: 2"). Version 1.0 is what parquet-mr itself writes,
// and every type this package produces (int32, int64, float, double, UTF-8
// string, decimal, and the structs and lists of groups and OCCURS) is
// expressible in it. v1 data pages are what Hive 3.1's Parquet 1.10 and
// every CDP engine read.
func writerProperties(codec compress.Compression, opts ...parquet.WriterProperty) *parquet.WriterProperties {
	base := []parquet.WriterProperty{
		parquet.WithCompression(codec),
		parquet.WithVersion(parquet.V1_0),
		parquet.WithDataPageVersion(parquet.DataPageV1),
	}
	return parquet.NewWriterProperties(append(base, opts...)...)
}

// outputSchema settles, from the fields records are decoded into, the schema
// the file is written with: groups flattened when Behaviour.FlattenGroups asks
// (the flattener is nil otherwise), Iceberg field ids stamped on the written
// columns, and the decimals checked. decoded is the schema the builders use;
// without flattening it is the written schema itself.
func outputSchema(fields []arrow.Field, bhv Behaviour) (decoded, written *arrow.Schema, fl *flattener, err error) {
	out := fields
	if bhv.FlattenGroups {
		if fl, out, err = newFlattener(fields, bhv.Rename); err != nil {
			return nil, nil, nil, err
		}
	}
	if bhv.IcebergFieldIDs {
		if out, err = stampFieldIDs(out); err != nil {
			return nil, nil, nil, err
		}
	}
	if err := checkDecimals(out); err != nil {
		return nil, nil, nil, err
	}
	written = arrow.NewSchema(out, nil)
	if fl == nil {
		return written, written, nil, nil
	}
	fl.out = written
	return arrow.NewSchema(fields, nil), written, fl, nil
}
