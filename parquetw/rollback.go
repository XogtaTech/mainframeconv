package parquetw

import "github.com/apache/arrow-go/v18/arrow/array"

// WriteRecord decodes one raw record and appends it to the current batch.
//
// A record that fails to decode leaves the row's builders at different
// lengths: the cells before the bad one are appended, the rest are not. Arrow
// panics on such a batch the moment it is built, which would turn a typed
// error (or an on_record_error=skip) into a crash, so the half-built row is
// taken back out before the error is returned. The rows before it are kept.
func (w *Writer) WriteRecord(rec []byte) error {
	err := w.writeRecord(rec)
	if err != nil {
		if rerr := w.dropPartialRow(); rerr != nil {
			return rerr
		}
	}
	return err
}

// dropPartialRow removes the row that failed part way from the builders.
//
// Arrow builders cannot be truncated, so the short builders are padded with
// nulls, the batch is built, and the last row is sliced off. The rows before
// it, w.pending of them, are written as they are. Afterwards every builder is
// empty and the writer can carry on, or be closed, as if the record had never
// been offered.
func (w *Writer) dropPartialRow() error {
	n := w.pending + 1
	for i := 0; i < w.schema.NumFields(); i++ {
		b := w.rb.Field(i)
		padBuilder(b, n)
		balanceBuilder(b)
	}
	rec := w.rb.NewRecord()
	defer rec.Release()
	// Nest mode buffers the parent and its children until the next root: the
	// row that failed is that buffer, so it goes too.
	w.pendingParent, w.pendingChildren = nil, nil
	if w.pending == 0 {
		return nil
	}
	slice := rec.NewSlice(0, int64(w.pending))
	defer slice.Release()
	good := w.flat.apply(slice)
	defer good.Release()
	out := good
	if w.bhv.Transform != nil {
		t, err := w.bhv.Transform(good)
		if err != nil {
			return err
		}
		out = t
	}
	if err := w.fw.Write(out); err != nil {
		return err
	}
	w.pending = 0
	return nil
}

// padBuilder appends nulls until b holds n values.
func padBuilder(b array.Builder, n int) {
	for b.Len() < n {
		b.AppendNull()
	}
}

// balanceBuilder makes the children of every struct under b as long as the
// struct itself, which is the invariant Arrow checks when it builds the array.
func balanceBuilder(b array.Builder) {
	switch t := b.(type) {
	case *array.StructBuilder:
		for i := 0; i < t.NumField(); i++ {
			c := t.FieldBuilder(i)
			padBuilder(c, t.Len())
			balanceBuilder(c)
		}
	case interface{ ValueBuilder() array.Builder }:
		balanceBuilder(t.ValueBuilder())
	}
}
