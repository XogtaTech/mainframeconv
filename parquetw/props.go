package parquetw

import (
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
)

// writerProperties is how every Parquet file this package writes is encoded:
// the codec asked for (Snappy unless configured otherwise) on arrow-go's
// defaults, plus whatever a writer adds on top.
func writerProperties(codec compress.Compression, opts ...parquet.WriterProperty) *parquet.WriterProperties {
	return parquet.NewWriterProperties(append([]parquet.WriterProperty{parquet.WithCompression(codec)}, opts...)...)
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
