package avrow

import (
	"bytes"
	"compress/flate"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"

	"github.com/golang/snappy"
	"github.com/klauspost/compress/zstd"
)

// The Object Container File, written directly.
//
// An OCF is a header — the four magic bytes, a metadata map, and a random
// 16-byte sync marker — followed by blocks. A block is the number of objects
// it holds, the byte length of the (possibly compressed) payload, the payload,
// and the sync marker again, which lets a reader resynchronise after a split.
//
// This replaces goavro's container writer so a record can go from the raw
// EBCDIC bytes to the file without becoming a map on the way.
var ocfMagic = []byte{'O', 'b', 'j', 1}

// blockCodec compresses one block's payload.
type blockCodec struct {
	name     string
	compress func(dst, src []byte) ([]byte, error)
	closer   io.Closer
}

func newBlockCodec(name string) (*blockCodec, error) {
	switch name {
	case "null":
		return &blockCodec{name: name, compress: func(dst, src []byte) ([]byte, error) {
			return append(dst, src...), nil
		}}, nil

	case "deflate":
		// Avro's deflate block is a raw DEFLATE stream, with no zlib wrapper.
		var buf bytes.Buffer
		fw, err := flate.NewWriter(&buf, flate.DefaultCompression)
		if err != nil {
			return nil, err
		}
		return &blockCodec{name: name, compress: func(dst, src []byte) ([]byte, error) {
			buf.Reset()
			fw.Reset(&buf)
			if _, err := fw.Write(src); err != nil {
				return dst, err
			}
			if err := fw.Close(); err != nil {
				return dst, err
			}
			return append(dst, buf.Bytes()...), nil
		}}, nil

	case "snappy":
		// Avro's snappy block is the snappy payload followed by a big-endian
		// CRC-32 of the *uncompressed* data. Omitting the checksum produces a
		// file every other implementation rejects.
		return &blockCodec{name: name, compress: func(dst, src []byte) ([]byte, error) {
			dst = snappy.Encode(dst, src)
			var sum [4]byte
			binary.BigEndian.PutUint32(sum[:], crc32.ChecksumIEEE(src))
			return append(dst, sum[:]...), nil
		}}, nil

	case "zstandard":
		enc, err := zstd.NewWriter(nil)
		if err != nil {
			return nil, err
		}
		return &blockCodec{name: name, closer: enc, compress: func(dst, src []byte) ([]byte, error) {
			return enc.EncodeAll(src, dst), nil
		}}, nil
	}
	return nil, fmt.Errorf("avrow: unsupported OCF codec %q", name)
}

// ocfWriter frames blocks into an Object Container File.
type ocfWriter struct {
	w     io.Writer
	codec *blockCodec
	sync  [16]byte

	hdr  []byte // reusable framing buffer
	comp []byte // reusable compressed-payload buffer
}

func newOCFWriter(w io.Writer, schemaJSON, codecName string) (*ocfWriter, error) {
	codec, err := newBlockCodec(codecName)
	if err != nil {
		return nil, err
	}
	o := &ocfWriter{w: w, codec: codec}
	if _, err := rand.Read(o.sync[:]); err != nil {
		return nil, fmt.Errorf("avrow: generating the sync marker: %w", err)
	}

	// Header: magic, then map<bytes> of metadata, then the sync marker. The
	// metadata map is a block count, the entries, and a zero to close it.
	buf := append([]byte(nil), ocfMagic...)
	buf = appendLong(buf, 2)
	buf = appendString(buf, "avro.schema")
	buf = appendBytes(buf, []byte(schemaJSON))
	buf = appendString(buf, "avro.codec")
	buf = appendBytes(buf, []byte(codec.name))
	buf = appendLong(buf, 0)
	buf = append(buf, o.sync[:]...)
	if _, err := w.Write(buf); err != nil {
		return nil, err
	}
	return o, nil
}

// writeBlock frames count objects whose encoded bytes are payload.
func (o *ocfWriter) writeBlock(count int, payload []byte) error {
	if count == 0 {
		return nil
	}
	body, err := o.codec.compress(o.comp[:0], payload)
	if err != nil {
		return fmt.Errorf("avrow: compressing a block: %w", err)
	}
	o.comp = body

	o.hdr = appendLong(o.hdr[:0], int64(count))
	o.hdr = appendLong(o.hdr, int64(len(body)))
	if _, err := o.w.Write(o.hdr); err != nil {
		return err
	}
	if _, err := o.w.Write(body); err != nil {
		return err
	}
	_, err = o.w.Write(o.sync[:])
	return err
}

func (o *ocfWriter) Close() error {
	if o.codec.closer != nil {
		return o.codec.closer.Close()
	}
	return nil
}
