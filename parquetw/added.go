package parquetw

import (
	"fmt"
	"strconv"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
)

// AddedColumn is a column that is not in the source: a constant for the whole
// run. Process timestamps, a source-system label, a batch date passed in at
// run time — values the pipeline knows and the record does not carry.
//
// Constant per run is the whole design. It keeps the writer honest (no
// per-row expression evaluation, no partial rows) and it keeps the value
// auditable: whatever went into the file is in the run manifest's argv.
type AddedColumn struct {
	Name  string
	Type  string // string | long | date | timestamp
	Value string
}

// addedField is an AddedColumn resolved to an Arrow field and a parsed value,
// so a malformed literal fails before any data is written rather than on the
// row that happens to reach it.
type addedField struct {
	field arrow.Field
	str   string
	num   int64
	ts    arrow.Timestamp
	date  arrow.Date32
}

func resolveAdded(cols []AddedColumn) ([]addedField, error) {
	out := make([]addedField, 0, len(cols))
	for _, c := range cols {
		if c.Name == "" {
			return nil, fmt.Errorf("parquetw: added column with no name")
		}
		var a addedField
		switch c.Type {
		case "", "string":
			a.field = arrow.Field{Name: c.Name, Type: arrow.BinaryTypes.String}
			a.str = c.Value
		case "long":
			n, err := strconv.ParseInt(c.Value, 10, 64)
			if err != nil {
				return nil, fmt.Errorf("parquetw: added column %s: %q is not a long", c.Name, c.Value)
			}
			a.field = arrow.Field{Name: c.Name, Type: arrow.PrimitiveTypes.Int64}
			a.num = n
		case "date":
			t, err := time.Parse("2006-01-02", c.Value)
			if err != nil {
				return nil, fmt.Errorf("parquetw: added column %s: %q is not a date (YYYY-MM-DD)", c.Name, c.Value)
			}
			a.field = arrow.Field{Name: c.Name, Type: arrow.FixedWidthTypes.Date32}
			a.date = arrow.Date32FromTime(t)
		case "timestamp":
			t, err := time.Parse(time.RFC3339, c.Value)
			if err != nil {
				return nil, fmt.Errorf("parquetw: added column %s: %q is not an RFC3339 timestamp", c.Name, c.Value)
			}
			a.field = arrow.Field{Name: c.Name, Type: arrow.FixedWidthTypes.Timestamp_us}
			a.ts = arrow.Timestamp(t.UTC().UnixMicro())
		default:
			return nil, fmt.Errorf("parquetw: added column %s: unsupported type %q (string|long|date|timestamp)", c.Name, c.Type)
		}
		out = append(out, a)
	}
	return out, nil
}

// appendAdded writes one row's worth of the constant columns.
func appendAdded(rb *array.RecordBuilder, added []addedField, next int) (int, error) {
	for _, a := range added {
		switch a.field.Type.ID() {
		case arrow.STRING:
			b, ok := rb.Field(next).(*array.StringBuilder)
			if !ok {
				return next, fmt.Errorf("parquetw: builder for %s is not a string builder", a.field.Name)
			}
			b.Append(a.str)
		case arrow.INT64:
			b, ok := rb.Field(next).(*array.Int64Builder)
			if !ok {
				return next, fmt.Errorf("parquetw: builder for %s is not an int64 builder", a.field.Name)
			}
			b.Append(a.num)
		case arrow.DATE32:
			b, ok := rb.Field(next).(*array.Date32Builder)
			if !ok {
				return next, fmt.Errorf("parquetw: builder for %s is not a date32 builder", a.field.Name)
			}
			b.Append(a.date)
		case arrow.TIMESTAMP:
			b, ok := rb.Field(next).(*array.TimestampBuilder)
			if !ok {
				return next, fmt.Errorf("parquetw: builder for %s is not a timestamp builder", a.field.Name)
			}
			b.Append(a.ts)
		default:
			return next, fmt.Errorf("parquetw: added column %s has unhandled type", a.field.Name)
		}
		next++
	}
	return next, nil
}
