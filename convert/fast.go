package convert

import (
	"bytes"
	"io"

	"github.com/xogtatech/gomainframe/copybook"
	"github.com/xogtatech/gomainframe/encoding"
	"github.com/xogtatech/gomainframe/reader"

	"github.com/xogtatech/mainframeconv/config"
	"github.com/xogtatech/mainframeconv/parquetw"
)

// blockRows is how many records are decoded, and written as one row group, at
// a time on the column path. A larger BatchSize in the config raises it.
//
// 16Ki rows of a 160-byte record is a 2.6 MiB read; the decoded columns are a
// little larger, and two blocks are alive at once (one decoding while the
// previous is encoded), per worker. fast_path_block_rows overrides it.
const blockRows = 1 << 14

// fastPath decodes whole blocks of fixed-width records column by column.
type fastPath struct {
	plan   *parquetw.FlatPlan
	recLen int
	rows   int
}

// newFastPath returns nil unless the run asked for the column path (fast_path)
// and is one the column path reproduces exactly: fixed framing with no per-record trimming or length checks, a flat
// layout (parquetw.FlatEligible), and a single-byte-per-character decoder.
func newFastPath(root *copybook.Node, rcfg reader.Config, dec *encoding.Decoder,
	mixed *encoding.MixedDecoder, cfg config.Config) *fastPath {
	if !cfg.FastPath {
		return nil
	}
	if rcfg.Format != reader.Fixed || rcfg.RecordLength <= 0 ||
		rcfg.RecordStartOffset != 0 || rcfg.RecordEndOffset != 0 ||
		rcfg.MinRecordLength != 0 || rcfg.MaxRecordLength != 0 ||
		rcfg.LengthResolver != nil || rcfg.LengthPrefixSize != 0 {
		return nil
	}
	bhv := behaviourFor(cfg)
	if !parquetw.FlatEligible(root, bhv, mixed != nil) {
		return nil
	}
	raw, _, err := encoding.BuildDecoders(codePageFor(cfg), encoding.TrimNone)
	if err != nil {
		return nil
	}
	plan, ok := parquetw.NewFlatPlan(root, dec, raw, trimPolicy(cfg.StringTrimming), bhv, rcfg.RecordLength)
	if !ok {
		return nil
	}
	rows := blockRows
	if cfg.BatchSize > rows {
		rows = cfg.BatchSize
	}
	if cfg.FastPathBlockRows > 0 {
		rows = cfg.FastPathBlockRows
	}
	return &fastPath{plan: plan, recLen: rcfg.RecordLength, rows: rows}
}

// failure says which step of the record loop an error came from, so the caller
// can word it as the record loop always has.
type failure int

const (
	failNone   failure = iota
	failRead           // reading record N
	failWrite          // writing record N
	failDone           // already worded and cleaned up (a replayed record)
	failGzipIn         // not an error: the stream is gzip, use the record reader
)

// run reads whole records from in a block at a time and writes each block as a
// row group. A block holding a cell the kernels decline is replayed one record
// at a time through replay, which owns every error and field-error rule.
// cur is the output being written, which changes when a shard rolls; written
// is told how many rows each fast block added and is where rolling happens. The returned reader
// carries whatever the loop did not consume — the final partial record, if
// any — for the record reader to report as it always has.
func (f *fastPath) run(in io.Reader, cur func() *parquetw.FlatWriter,
	replay func(rec []byte) error, written func(rows int) error) (io.Reader, failure, error) {

	buf := make([]byte, f.recLen*f.rows)
	var sc parquetw.Scratch
	first := true
	for {
		n, err := io.ReadFull(in, buf)
		if first && n >= 2 && buf[0] == 0x1f && buf[1] == 0x8b {
			// The record reader would treat this as gzip. Leave it to it.
			return io.MultiReader(bytes.NewReader(append([]byte(nil), buf[:n]...)), in), failGzipIn, nil
		}
		first = false
		full := n / f.recLen
		if full > 0 {
			if rec, ok := f.plan.DecodeBlock(buf, full, &sc); ok {
				if werr := cur().WriteBatch(rec); werr != nil {
					return nil, failWrite, werr
				}
				if werr := written(full); werr != nil {
					return nil, failDone, werr
				}
			} else {
				for i := 0; i < full; i++ {
					if rerr := replay(buf[i*f.recLen : (i+1)*f.recLen]); rerr != nil {
						return nil, failDone, rerr
					}
				}
				if serr := cur().Sync(); serr != nil {
					return nil, failWrite, serr
				}
				if werr := written(0); werr != nil {
					return nil, failDone, werr
				}
			}
		}
		if err != nil {
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				return bytes.NewReader(append([]byte(nil), buf[full*f.recLen:n]...)), failNone, nil
			}
			return nil, failRead, err
		}
	}
}
