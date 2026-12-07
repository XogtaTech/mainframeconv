// Package fastsnappy replaces the Snappy codec arrow-go's Parquet writer uses
// with klauspost's fast encoder. Import it for its side effect:
//
//	import _ "github.com/xogtatech/mainframeconv/parquetw/fastsnappy"
//
// The output is ordinary Snappy that every reader decodes — a few percent
// larger than arrow-go's default "better" mode, and about twice as fast to
// write. The registration is process-wide, so it is opt-in: a program that
// imports this package changes the bytes (not the values) of every
// Snappy-compressed Parquet file it writes.
package fastsnappy

import (
	"io"

	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/klauspost/compress/s2"
	"github.com/klauspost/compress/snappy"
)

type codec struct{}

func (codec) Encode(dst, src []byte) []byte { return s2.EncodeSnappy(dst, src) }
func (codec) EncodeLevel(dst, src []byte, _ int) []byte {
	return s2.EncodeSnappy(dst, src)
}
func (codec) Decode(dst, src []byte) []byte {
	out, err := snappy.Decode(dst, src)
	if err != nil {
		panic(err)
	}
	return out
}
func (codec) NewReader(r io.Reader) io.ReadCloser { return io.NopCloser(snappy.NewReader(r)) }
func (codec) CompressBound(n int64) int64         { return int64(s2.MaxEncodedLen(int(n))) }
func (codec) NewWriter(w io.Writer) io.WriteCloser {
	return snappy.NewBufferedWriter(w)
}
func (c codec) NewWriterLevel(w io.Writer, _ int) (io.WriteCloser, error) {
	return c.NewWriter(w), nil
}

func init() { compress.RegisterCodec(compress.Codecs.Snappy, codec{}) }
