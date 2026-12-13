package convert

import (
	"io"
	"os"
	"testing"

	"github.com/xogtatech/gomainframe/copybook"
	"github.com/xogtatech/gomainframe/encoding"

	"github.com/xogtatech/mainframeconv/config"
	"github.com/xogtatech/mainframeconv/parquetw"
)

// The 5M-record benchmark file and its copybook, named by
// MAINFRAMECONV_BENCH_DATA and MAINFRAMECONV_BENCH_COPYBOOK (artio-etl's
// bench/rivals5m generates both); the benchmarks skip when they are absent.
// They exist to profile the column path on its own halves.
var (
	benchData = os.Getenv("MAINFRAMECONV_BENCH_DATA")
	benchCpy  = os.Getenv("MAINFRAMECONV_BENCH_COPYBOOK")
)

const benchRows = 1 << 16

func benchSetup(b *testing.B) (root *copybook.Node, cfg config.Config, buf []byte, recLen int) {
	cb, err := os.ReadFile(benchCpy)
	if err != nil {
		b.Skip("no benchmark copybook")
	}
	f, err := os.Open(benchData)
	if err != nil {
		b.Skip("no benchmark data")
	}
	defer f.Close()
	root, err = copybook.Parse(string(cb))
	if err != nil {
		b.Fatal(err)
	}
	if err := copybook.Layout(root); err != nil {
		b.Fatal(err)
	}
	cfg = config.Default()
	recLen = root.RecordLength()
	buf = make([]byte, recLen*benchRows)
	if _, err := io.ReadFull(f, buf); err != nil {
		b.Fatal(err)
	}
	copybook.ResolveFillers(root, cfg.DropGroupFillers, cfg.DropValueFillers)
	return
}

func BenchmarkFlatDecodeBlock(b *testing.B) {
	root, cfg, buf, recLen := benchSetup(b)
	rcfg, _ := readerConfig(cfg, root)
	dec, mixed, _ := encoding.BuildDecoders(codePageFor(cfg), trimPolicy(cfg.StringTrimming))
	fp := newFastPath(root, rcfg, dec, mixed, cfg)
	if fp == nil {
		b.Fatal("fast path not eligible")
	}
	var sc parquetw.Scratch
	b.SetBytes(int64(len(buf)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rec, ok := fp.plan.DecodeBlock(buf, len(buf)/recLen, &sc)
		if !ok {
			b.Fatal("block declined")
		}
		rec.Release()
	}
}

func BenchmarkFlatWriteBlock(b *testing.B) {
	root, cfg, buf, recLen := benchSetup(b)
	rcfg, _ := readerConfig(cfg, root)
	dec, mixed, _ := encoding.BuildDecoders(codePageFor(cfg), trimPolicy(cfg.StringTrimming))
	fp := newFastPath(root, rcfg, dec, mixed, cfg)
	if fp == nil {
		b.Fatal("fast path not eligible")
	}
	codec, _ := parseCodec(cfg.Compression)
	w, err := parquetw.NewFlatWriter(io.Discard, root, dec, codec, cfg.BatchSize, behaviourFor(cfg))
	if err != nil {
		b.Fatal(err)
	}
	var sc parquetw.Scratch
	b.SetBytes(int64(len(buf)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rec, ok := fp.plan.DecodeBlock(buf, len(buf)/recLen, &sc)
		if !ok {
			b.Fatal("block declined")
		}
		if err := w.WriteBatch(rec); err != nil {
			b.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		b.Fatal(err)
	}
}

// BenchmarkRecordPathBlock is the record-at-a-time path over the same block, for
// the before/after comparison and its allocation profile.
func BenchmarkRecordPathBlock(b *testing.B) {
	root, cfg, buf, recLen := benchSetup(b)
	dec, _, _ := encoding.BuildDecoders(codePageFor(cfg), trimPolicy(cfg.StringTrimming))
	codec, _ := parseCodec(cfg.Compression)
	w, err := parquetw.NewWriter(io.Discard, root, dec, codec, cfg.BatchSize, behaviourFor(cfg))
	if err != nil {
		b.Fatal(err)
	}
	b.SetBytes(int64(len(buf)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for j := 0; j < len(buf)/recLen; j++ {
			if err := w.WriteRecord(buf[j*recLen : (j+1)*recLen]); err != nil {
				b.Fatal(err)
			}
		}
	}
	if err := w.Close(); err != nil {
		b.Fatal(err)
	}
}
