package convert

import (
	"bytes"
	"errors"
	"runtime"
	"strings"
	"testing"

	"github.com/xogtatech/gomainframe/canon"
)

// The reverse direction reads an Avro file someone else wrote, so its framing
// is input, not a promise. These files are tiny and claim to be enormous: the
// reader must refuse them on what they claim, before allocating it.

func avroZigzag(v int64) []byte {
	u := uint64(v<<1) ^ uint64(v>>63)
	var out []byte
	for u >= 0x80 {
		out = append(out, byte(u)|0x80)
		u >>= 7
	}
	return append(out, byte(u))
}

var hostileSync = bytes.Repeat([]byte{0xA5}, 16)

func hostileOCF(schema string, blocks ...[]byte) []byte {
	var b bytes.Buffer
	b.WriteString("Obj\x01")
	b.Write(avroZigzag(1))
	b.Write(avroZigzag(int64(len("avro.schema"))))
	b.WriteString("avro.schema")
	b.Write(avroZigzag(int64(len(schema))))
	b.WriteString(schema)
	b.Write(avroZigzag(0))
	b.Write(hostileSync)
	for _, blk := range blocks {
		b.Write(blk)
	}
	return b.Bytes()
}

// hostileBlock declares count records and size bytes but carries only body.
func hostileBlock(count, size int64, body []byte) []byte {
	return append(append(avroZigzag(count), avroZigzag(size)...), body...)
}

const hostileSchema = `{"type":"record","name":"r","fields":[` +
	`{"name":"acct_id","type":"long"},{"name":"acct_name","type":"string"},` +
	`{"name":"months","type":{"type":"array","items":"long"}}]}`

func reverseAvroWithin(t *testing.T, data []byte, w WriteOptions, budget uint64) error {
	t.Helper()
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	w.InputFormat = "avro"
	_, err := RunToEBCDIC(reverseCopybook, false, bytes.NewReader(data), &bytes.Buffer{}, baseConfig("avro"), w)
	runtime.ReadMemStats(&after)
	if grew := after.TotalAlloc - before.TotalAlloc; grew > budget {
		t.Fatalf("a %d-byte file made the reader allocate %d MiB (budget %d MiB)",
			len(data), grew>>20, budget>>20)
	}
	return err
}

// wholeBlock is a block whose declared size is the body it carries, so the
// reader gets as far as decoding the datum.
func wholeBlock(count int64, body []byte) []byte {
	return append(hostileBlock(count, int64(len(body)), body), hostileSync...)
}

func TestReverseAvroRefusesHostileFraming(t *testing.T) {
	month := avroZigzag(7)
	for _, tc := range []struct {
		name string
		data []byte
		want string
	}{
		// The pentest file: 108 bytes declaring a 1.5 GB block.
		{"block size", hostileOCF(hostileSchema, hostileBlock(1, 1536<<20, []byte{2})), "block"},
		// One record whose array claims 100 million longs.
		{"array count", hostileOCF(hostileSchema, wholeBlock(1,
			append(append(append(avroZigzag(1), avroZigzag(1)...), 'A'), append(avroZigzag(100_000_000), month...)...))), "items"},
		// One record whose string claims a gigabyte.
		{"string length", hostileOCF(hostileSchema, wholeBlock(1,
			append(avroZigzag(1), avroZigzag(1<<30)...))), "value"},
		{"record count", hostileOCF(hostileSchema, hostileBlock(1<<40, 8, nil)), "records"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := reverseAvroWithin(t, tc.data, WriteOptions{}, 64<<20)
			if err == nil {
				t.Fatal("a hostile Avro file was accepted")
			}
			if !errors.Is(err, ErrAvroLimit) || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("want an Avro feed-limit error mentioning %q, got: %v", tc.want, err)
			}
		})
	}
}

// The file-wide feed limits are the caller's to set, and they hold.
func TestReverseAvroFeedLimits(t *testing.T) {
	opt := baseConfig("avro")
	opt.EBCDICCodePage = "cp1140"
	var mid bytes.Buffer
	src := sourceFile(t, reverseCopybook, reverseRows(), canonEncodeCP1140())
	if _, err := RunWithConfig(reverseCopybook, bytes.NewReader(src), &mid, opt); err != nil {
		t.Fatal(err)
	}
	run := func(lim AvroLimits) error {
		_, err := RunToEBCDIC(reverseCopybook, false, bytes.NewReader(mid.Bytes()), &bytes.Buffer{}, opt,
			WriteOptions{InputFormat: "avro", AvroLimits: lim})
		return err
	}
	if err := run(AvroLimits{}); err != nil {
		t.Fatalf("defaults refused an ordinary file: %v", err)
	}
	for name, lim := range map[string]AvroLimits{
		"records":     {MaxRecords: 1},
		"total bytes": {MaxTotalBytes: 8},
		"items":       {MaxItems: 2},
		"value bytes": {MaxValueBytes: 4},
	} {
		if err := run(lim); !errors.Is(err, ErrAvroLimit) {
			t.Fatalf("%s: want ErrAvroLimit, got %v", name, err)
		}
	}
}

func canonEncodeCP1140() canon.EncodeOptions {
	opt := canon.DefaultEncode()
	opt.CodePage = "cp1140"
	return opt
}
