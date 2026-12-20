package parquetw

import (
	"bufio"
	"encoding/binary"
	"io"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/xogtatech/gomainframe/copybook"
	"github.com/xogtatech/gomainframe/decode"
	"github.com/xogtatech/gomainframe/encoding"
)

// Column-at-a-time decode for flat fixed-width records.
//
// The record-at-a-time Writer decodes each cell through a *big.Int and an
// Arrow builder: a CPU profile of a 5M-record unload put the decode in
// math/big, per-cell string construction, interface-boxed builder appends and
// the garbage collector behind them. This file decodes a block of whole
// records one FIELD at a time, straight into typed storage (int32/int64 slices,
// 16-byte decimals, one shared byte buffer plus offsets per text column) and
// hands those to Arrow without copying.
//
// Every kernel reports "bad" instead of producing an error. A block with a bad
// cell is not patched here: the caller re-runs that block through the
// record-at-a-time Writer, which owns every error, reject and null rule, so
// the exact message and behaviour of the old path is preserved by construction.

// FlatEligible reports whether records of this layout and behaviour may take
// the column-at-a-time path. Anything that carries state between records or
// adds columns beyond the copybook's own stays on the record loop.
func FlatEligible(root *copybook.Node, bhv Behaviour, mixed bool) bool {
	switch {
	case mixed,
		bhv.NestChildren, bhv.SchemaKeepOriginal, bhv.Debug,
		len(bhv.NonTerminals) > 0, bhv.SegmentIdLevel0 != "", bhv.SegmentField != "",
		bhv.GenerateRecordId, bhv.GenerateRecordBytes, len(bhv.AddColumns) > 0,
		len(bhv.FieldCodePages) > 0, bhv.NullDetection:
		return false
	}
	if copybook.HasODO(root) && !bhv.ODOUseMaxSize {
		return false
	}
	return true
}

// ---------------------------------------------------------------------------
// Plan

type outKind uint8

const (
	outInt32 outKind = iota
	outInt64
	outDec128
)

type colKind uint8

const (
	kGeneric colKind = iota
	kText
	kZoned
	kPacked
	kBinary
)

type flatCol struct {
	kind  colKind
	node  *copybook.Node
	dtype arrow.DataType
	off   int
	ln    int
	out   outKind

	signed       bool
	signLeading  bool
	ascii        bool // zoned bytes are ASCII: the sign position reads the ASCII overpunch table
	packedUnsign bool
	littleEndian bool
	unsigned8    bool // unsigned 8-byte binary: value is a uint64, not an int64
}

// littleEndianHost gates the column path. Its kernels write decimals as
// little-endian words and view buffers as native integers, which agree only on
// a little-endian host; on a big-endian one (AIX, linux/ppc64, s390x) every
// block takes the record path instead.
var littleEndianHost = func() bool {
	x := uint16(1)
	return *(*byte)(unsafe.Pointer(&x)) == 1 // #nosec G103 -- reads the host's byte order from a local uint16
}()

// FlatPlan decodes blocks of whole records column by column.
type FlatPlan struct {
	schema *arrow.Schema
	cols   []flatCol
	stride int
	dec    *encoding.Decoder
	bhv    Behaviour
	tt     textTab
}

type textTab struct {
	lut    [256]uint32 // the UTF-8 bytes of byte b's rune, little-endian packed
	nb     [256]uint8  // how many of those bytes are used
	pad    [256]bool   // decodes to ' ' or NUL: what the trim policies strip
	trimL  bool
	trimR  bool
	maxnb  int
	single bool // every byte maps to exactly one UTF-8 byte
}

func buildTextTab(raw *encoding.Decoder, policy encoding.TrimPolicy) textTab {
	var t textTab
	for b := 0; b < 256; b++ {
		s := raw.String([]byte{byte(b)})
		if len(s) == 0 || len(s) > 4 {
			// A decoder that yields nothing (or more than a rune) for a byte
			// is not one this path understands; mark it by an impossible width.
			t.maxnb = 99
			continue
		}
		var w uint32
		for i := 0; i < len(s); i++ {
			w |= uint32(s[i]) << (8 * i)
		}
		t.lut[b], t.nb[b] = w, uint8(len(s)) // #nosec G115 -- a decoded rune is at most 4 bytes
		t.pad[b] = s == " " || s == "\x00"
		if len(s) > t.maxnb {
			t.maxnb = len(s)
		}
	}
	switch policy {
	case encoding.TrimBoth:
		t.trimL, t.trimR = true, true
	case encoding.TrimLeft:
		t.trimL = true
	case encoding.TrimRight:
		t.trimR = true
	}
	t.single = t.maxnb == 1
	return t
}

// NewFlatPlan builds the plan for the writer's schema, or reports false when
// the layout cannot take this path (a record narrower than a column, or a
// decoder this path does not understand). rawDec must be the same code page as
// the writer's decoder with TrimNone; policy is the writer's trim policy.
func NewFlatPlan(root *copybook.Node, dec, rawDec *encoding.Decoder, policy encoding.TrimPolicy,
	bhv Behaviour, recLen int) (*FlatPlan, bool) {
	if !littleEndianHost {
		return nil, false
	}
	fields := BuildSchema(root, bhv.StrictDecimal, bhv.DisplayString).Fields()
	if bhv.IcebergFieldIDs {
		fields = AssignFieldIDs(fields)
	}
	p := &FlatPlan{
		schema: arrow.NewSchema(fields, nil),
		stride: recLen,
		dec:    dec,
		bhv:    bhv,
		tt:     buildTextTab(rawDec, policy),
	}
	if p.tt.maxnb == 99 {
		return nil, false
	}
	bi := 0
	for _, n := range root.Children {
		if n.Drop {
			continue
		}
		c := flatCol{kind: kGeneric, node: n, dtype: fields[bi].Type, off: n.Offset, ln: n.ElemLen}
		bi++
		p.classify(&c)
		p.cols = append(p.cols, c)
	}
	return p, true
}

func (p *FlatPlan) classify(c *flatCol) {
	n := c.node
	if n.IsGroup() || n.Occurs > 1 || n.DependingOn != "" || n.HasNullInd || n.Pic == nil ||
		n.VarLen != 0 || c.off < 0 || c.off+c.ln > p.stride || c.ln <= 0 {
		return
	}
	pic := n.Pic
	switch c.dtype.(type) {
	case *arrow.StringType:
		if pic.Category == copybook.CatAlnum && n.Usage == copybook.Display {
			if _, ok := p.bhv.fieldDecFor(n); !ok {
				c.kind = kText
			}
		}
		return
	case *arrow.Int32Type:
		c.out = outInt32
	case *arrow.Int64Type:
		c.out = outInt64
	case *arrow.Decimal128Type:
		c.out = outDec128
	default:
		return
	}
	if pic.Category != copybook.CatNumeric || pic.ScaleUp != 0 {
		return
	}
	c.signed = pic.Signed
	switch n.Usage {
	case copybook.Display:
		// SIGN SEPARATE always has its sign byte in the cell (the layout
		// counts it whether or not the PICTURE says S), so it is decoded by
		// decodeInteger's separate-sign decoder, never by the zoned kernel.
		if n.SignSeparate {
			return
		}
		if c.ln > 18 {
			return
		}
		// strict_sign_overpunch: the zoned kernel decodes leniently, so a
		// strict zoned column stays generic and each cell goes through the
		// record path's decodeInteger — the same gomainframe primitive canon
		// calls, deciding what is rejected rather than a second copy of it.
		if p.bhv.StrictOverpunch {
			return
		}
		c.signLeading = n.SignLeading
		c.ascii = p.dec.IsASCII()
		c.kind = kZoned
	case copybook.Packed:
		if c.ln > 9 {
			return
		}
		c.packedUnsign = n.PackedUnsigned
		c.kind = kPacked
	case copybook.Binary:
		if c.ln > 8 {
			return
		}
		c.littleEndian = n.BinaryLittleEndian
		c.unsigned8 = !c.signed && c.ln == 8
		c.kind = kBinary
	}
}

// fieldDecFor reports a per-field code page override, which this path leaves to
// the generic column (FlatEligible already refuses such behaviours).
func (b Behaviour) fieldDecFor(n *copybook.Node) (*encoding.Decoder, bool) {
	if b.fieldDec == nil {
		return nil, false
	}
	d, ok := b.fieldDec[Sanitize(n.Name)]
	return d, ok
}

// Schema is the Arrow schema blocks are decoded into.
func (p *FlatPlan) Schema() *arrow.Schema { return p.schema }

// Scratch is per-caller reusable decode memory.
type Scratch struct{ v []int64 }

// DecodeBlock decodes n whole records laid out back to back in buf. ok is
// false when any cell needs the record-at-a-time path (an invalid digit or
// sign, or anything the generic appenders reject); the caller then replays the
// block through WriteRecord so errors and field-error policy behave as before.
func (p *FlatPlan) DecodeBlock(buf []byte, n int, sc *Scratch) (rec arrow.Record, ok bool) {
	if len(buf) < n*p.stride {
		return nil, false
	}
	buf = buf[:n*p.stride]
	arrs := make([]arrow.Array, 0, len(p.cols))
	release := func() {
		for _, a := range arrs {
			a.Release()
		}
	}
	if cap(sc.v) < n {
		sc.v = make([]int64, n)
	}
	for i := range p.cols {
		c := &p.cols[i]
		var a arrow.Array
		var good bool
		switch c.kind {
		case kText:
			// Arrow strings have int32 offsets: a block whose text could
			// pass 2 GiB is left to the general path.
			if good = n*c.ln*p.tt.maxnb <= math.MaxInt32; good {
				a = p.textColumn(c, buf, n)
			}
		case kZoned, kPacked, kBinary:
			a, good = p.numColumn(c, buf, n, sc)
		default:
			a, good = p.genericColumn(c, buf, n)
		}
		if !good {
			release()
			return nil, false
		}
		arrs = append(arrs, a)
	}
	r := array.NewRecord(p.schema, arrs, int64(n))
	release()
	return r, true
}

func (p *FlatPlan) genericColumn(c *flatCol, buf []byte, n int) (arrow.Array, bool) {
	b := array.NewBuilder(memory.NewGoAllocator(), c.dtype)
	defer b.Release()
	b.Reserve(n)
	for i := 0; i < n; i++ {
		rec := buf[i*p.stride : (i+1)*p.stride]
		if err := appendNode(b, c.node, rec, c.node.Offset, p.dec, p.bhv); err != nil {
			return nil, false
		}
	}
	return b.NewArray(), true
}

func bytesOf[T any](s []T) []byte {
	if len(s) == 0 {
		return nil
	}
	var z T
	return unsafe.Slice((*byte)(unsafe.Pointer(&s[0])), len(s)*int(unsafe.Sizeof(z))) // #nosec G103 -- reinterprets a slice of fixed-width numbers as its bytes for Arrow, length scaled by the element size
}

func view[T any](b []byte, n int) []T {
	if n == 0 {
		return nil
	}
	return unsafe.Slice((*T)(unsafe.Pointer(&b[0])), n) // #nosec G103 -- reinterprets a pooled, aligned buffer of n elements as a typed slice for Arrow
}

// colPool recycles the large column buffers of decoded blocks. Allocating
// them fresh made the garbage collector and the page-zeroing the biggest cost
// after the Parquet encoder, and let resident memory grow with the number of
// workers times the block size. A buffer comes back when the last Arrow array
// holding it is released, which is after the encoder has finished with it.
type bufPool struct {
	classes [40]chan []byte
}

var colPool = func() *bufPool {
	p := &bufPool{}
	for i := range p.classes {
		p.classes[i] = make(chan []byte, 256)
	}
	return p
}()

func classOf(n int) int {
	c := 12
	for 1<<c < n {
		c++
	}
	return c
}

// Allocate implements memory.Allocator. The contents are NOT zeroed.
func (p *bufPool) Allocate(n int) []byte {
	if n <= 0 {
		return nil
	}
	c := classOf(n)
	select {
	case b := <-p.classes[c]:
		return b[:n]
	default:
		return make([]byte, n, 1<<c)
	}
}

func (p *bufPool) Reallocate(n int, b []byte) []byte {
	if n <= cap(b) {
		return b[:n]
	}
	nb := p.Allocate(n)
	copy(nb, b)
	p.Free(b)
	return nb
}

func (p *bufPool) Free(b []byte) {
	c := cap(b)
	if c < 1<<12 || c&(c-1) != 0 {
		return
	}
	select {
	case p.classes[classOf(c)] <- b[:c]:
	default:
	}
}

var _ memory.Allocator = (*bufPool)(nil)

// pbuf is a pooled buffer under construction.
func pbuf(n int) []byte { return colPool.Allocate(n) }

// wrap hands the first used bytes of a pooled buffer to Arrow; the pool gets
// the whole allocation back when the last reference is released.
func wrap(b []byte, used int) *memory.Buffer {
	return memory.NewBufferWithAllocator(b[:used], colPool)
}

func makeArray(dt arrow.DataType, n int, bufs ...*memory.Buffer) arrow.Array {
	bs := make([]*memory.Buffer, 0, 3)
	bs = append(bs, nil)
	bs = append(bs, bufs...)
	d := array.NewData(dt, n, bs, nil, 0, 0)
	for _, b := range bufs {
		b.Release()
	}
	a := array.MakeFromData(d)
	d.Release()
	return a
}

// ---------------------------------------------------------------------------
// Text

func (p *FlatPlan) textColumn(c *flatCol, buf []byte, n int) arrow.Array {
	t := &p.tt
	offb := pbuf((n + 1) * 4)
	offs := view[int32](offb, n+1)
	offs[0] = 0
	data := pbuf(n*c.ln*t.maxnb + 4)
	stride, ln := p.stride, c.ln
	pos := 0
	if t.single {
		for i := 0; i < n; i++ {
			base := i*stride + c.off
			cell := buf[base : base+ln]
			lo, hi := 0, ln
			if t.trimL {
				for lo < hi && t.pad[cell[lo]] {
					lo++
				}
			}
			if t.trimR {
				for hi > lo && t.pad[cell[hi-1]] {
					hi--
				}
			}
			dst := data[pos : pos+hi-lo]
			for j, b := range cell[lo:hi] {
				dst[j] = byte(t.lut[b]) // #nosec G115 -- this path is the single-byte table: every entry is below 256
			}
			pos += hi - lo
			offs[i+1] = int32(pos) // #nosec G115 -- DecodeBlock sends a block whose text could pass 2 GiB to the general path
		}
	} else {
		for i := 0; i < n; i++ {
			base := i*stride + c.off
			cell := buf[base : base+ln]
			lo, hi := 0, ln
			if t.trimL {
				for lo < hi && t.pad[cell[lo]] {
					lo++
				}
			}
			if t.trimR {
				for hi > lo && t.pad[cell[hi-1]] {
					hi--
				}
			}
			for _, b := range cell[lo:hi] {
				// Four bytes are always stored; only nb of them count. The
				// 4-byte slack at the end of data makes this safe.
				binary.LittleEndian.PutUint32(data[pos:], t.lut[b])
				pos += int(t.nb[b])
			}
			offs[i+1] = int32(pos)
		}
	}
	return makeArray(arrow.BinaryTypes.String, n, wrap(offb, (n+1)*4), wrap(data, pos))
}

// ---------------------------------------------------------------------------
// Numeric

// pk2 is the value of a packed byte's two digit nibbles, or 0x80 when either is
// not a digit. lastHi/lastSign split the final byte: its high nibble is a digit
// and its low nibble the sign.
var (
	pk2      [256]uint8
	pkHi     [256]uint8 // high-nibble digit, 0x80 if invalid
	pkSign   [256]int8  // +1 / -1 / 0 (invalid) for the low nibble as a sign
	pkAnyLow [256]uint8 // low-nibble digit, 0x80 if invalid (unsigned packed)
)

func init() {
	for b := 0; b < 256; b++ {
		hi, lo := b>>4, b&0x0F
		if hi > 9 || lo > 9 {
			pk2[b] = 0x80
		} else {
			pk2[b] = uint8(hi*10 + lo)
		}
		if hi > 9 {
			pkHi[b] = 0x80
		} else {
			pkHi[b] = uint8(hi)
		}
		switch lo {
		case 0xA, 0xC, 0xE, 0xF:
			pkSign[b] = 1
		case 0xB, 0xD:
			pkSign[b] = -1
		}
		if lo > 9 {
			pkAnyLow[b] = 0x80
		} else {
			pkAnyLow[b] = uint8(lo)
		}
	}
}

func (p *FlatPlan) numColumn(c *flatCol, buf []byte, n int, sc *Scratch) (arrow.Array, bool) {
	var vals []int64
	var raw []byte
	if c.out == outInt64 {
		raw = pbuf(n * 8)
		vals = view[int64](raw, n)
	} else {
		vals = sc.v[:n]
	}
	var bad bool
	switch c.kind {
	case kZoned:
		if c.ascii {
			bad = zonedKernelASCII(buf, p.stride, c.off, c.ln, n, c.signed, c.signLeading, vals)
		} else {
			bad = zonedKernel(buf, p.stride, c.off, c.ln, n, c.signed, c.signLeading, vals)
		}
	case kPacked:
		bad = packedKernel(buf, p.stride, c.off, c.ln, n, c.signed, c.packedUnsign, vals)
	case kBinary:
		binaryKernel(buf, p.stride, c.off, c.ln, n, c.signed, c.littleEndian, vals)
	}
	if !bad {
		bad = !fitsColumn(c, vals)
	}
	if bad {
		if raw != nil {
			colPool.Free(raw)
		}
		return nil, false
	}
	switch c.out {
	case outInt64:
		return makeArray(c.dtype, n, wrap(raw, n*8)), true
	case outInt32:
		ob := pbuf(n * 4)
		o := view[int32](ob, n)
		for i, v := range vals {
			o[i] = int32(v) // #nosec G115 -- fitsColumn checked the range
		}
		return makeArray(c.dtype, n, wrap(ob, n*4)), true
	default:
		o := pbuf(n * 16)
		if c.unsigned8 {
			for i, v := range vals {
				binary.LittleEndian.PutUint64(o[i*16:], uint64(v)) // #nosec G115 -- an unsigned 8-byte value's bits, the low word of its decimal128
				binary.LittleEndian.PutUint64(o[i*16+8:], 0)
			}
		} else {
			for i, v := range vals {
				binary.LittleEndian.PutUint64(o[i*16:], uint64(v))       // #nosec G115 -- the int64's two's-complement bits, the low word of its decimal128
				binary.LittleEndian.PutUint64(o[i*16+8:], uint64(v>>63)) // #nosec G115 -- sign extension into the high word of the decimal128
			}
		}
		return makeArray(c.dtype, n, wrap(o, n*16)), true
	}
}

// zonedKernel mirrors decode.DecodeZoned for fields of 18 bytes or fewer: the
// digit is the low nibble of every byte (a nibble above 9 is invalid), and a
// signed field is negative when the zone of its sign byte is 0xD or 0xB.
func zonedKernel(buf []byte, stride, off, ln, n int, signed, lead bool, dst []int64) (bad bool) {
	var badBits uint8
	si := ln - 1
	if lead {
		si = 0
	}
	for i := 0; i < n; i++ {
		base := i*stride + off
		cell := buf[base : base+ln]
		var acc int64
		for _, b := range cell {
			d := b & 0x0F
			badBits |= (d + 6) >> 4
			acc = acc*10 + int64(d)
		}
		if signed {
			if z := cell[si] >> 4; z == 0x0D || z == 0x0B {
				acc = -acc
			}
		}
		dst[i] = acc
	}
	return badBits != 0
}

// asciiSignTab holds, for each byte of the ASCII overpunch table, 0x80 | digit,
// with 0x40 set when the byte marks a negative value; a byte outside the table
// is zero. It is read off decode.DecodeZonedCharset itself — a byte is in the
// table exactly when strict ASCII accepts it as a signed field's sign — so the
// kernel cannot drift from the primitive canon calls.
var asciiSignTab = func() (t [256]uint8) {
	for b := 0; b < 256; b++ {
		raw := []byte{'1', byte(b)}
		v, err := decode.DecodeZonedCharset(raw, true, false, true, decode.ASCII)
		if err != nil {
			continue
		}
		x := v.Int64()
		var neg uint8
		if x < 0 {
			neg, x = 0x40, -x
		}
		t[b] = 0x80 | neg | uint8(x-10)
	}
	return t
}()

// zonedKernelASCII is zonedKernel for a field in an ASCII-family file, and
// mirrors decode.DecodeZonedCharset with decode.ASCII: a sign-position byte in
// the ASCII overpunch table gives its digit and (when signed) its sign; any
// other byte is read as zonedKernel reads it.
func zonedKernelASCII(buf []byte, stride, off, ln, n int, signed, lead bool, dst []int64) (bad bool) {
	var badBits uint8
	si := ln - 1
	if lead {
		si = 0
	}
	for i := 0; i < n; i++ {
		base := i*stride + off
		cell := buf[base : base+ln]
		var acc int64
		t := asciiSignTab[cell[si]]
		for j, b := range cell {
			d := b & 0x0F
			if j == si && t != 0 {
				d = t & 0x0F
			}
			badBits |= (d + 6) >> 4
			acc = acc*10 + int64(d)
		}
		if signed {
			if t != 0 {
				if t&0x40 != 0 {
					acc = -acc
				}
			} else if z := cell[si] >> 4; z == 0x0D || z == 0x0B {
				acc = -acc
			}
		}
		dst[i] = acc
	}
	return badBits != 0
}

// packedKernel mirrors DecodePacked / DecodePackedUnsigned for fields of nine
// bytes or fewer. Signed COMP-3 needs a sign nibble of A-F (A, C, E, F positive;
// B, D negative); an unsigned PIC still reads 2n-1 digits and ignores the sign
// nibble, as the record-at-a-time decoder does.
func packedKernel(buf []byte, stride, off, ln, n int, signed, unsignedPacked bool, dst []int64) (bad bool) {
	var badBits uint8
	var badSign bool
	for i := 0; i < n; i++ {
		base := i*stride + off
		cell := buf[base : base+ln]
		var acc int64
		for _, b := range cell[:ln-1] {
			v := pk2[b]
			badBits |= v
			acc = acc*100 + int64(v&0x7F)
		}
		last := cell[ln-1]
		if unsignedPacked {
			v := pk2[last]
			badBits |= v
			acc = acc*100 + int64(v&0x7F)
		} else {
			h := pkHi[last]
			badBits |= h
			acc = acc*10 + int64(h&0x7F)
			if signed {
				s := pkSign[last]
				if s == 0 {
					badSign = true
				} else if s < 0 {
					acc = -acc
				}
			}
		}
		dst[i] = acc
	}
	return badBits&0x80 != 0 || badSign
}

// binaryKernel mirrors DecodeBinaryEndian for widths of one to eight bytes.
// fitsColumn says every value fits c's column. A value that does not — an
// unsigned 8-byte binary past int64, or one past int32 in an int32 column —
// sends the batch to the general path, which names the field and refuses it.
func fitsColumn(c *flatCol, vals []int64) bool {
	switch {
	case c.out == outInt32:
		for _, v := range vals {
			if v < math.MinInt32 || v > math.MaxInt32 {
				return false
			}
		}
	case c.out == outInt64 && c.unsigned8:
		for _, v := range vals {
			if v < 0 { // the top bit was set: past int64
				return false
			}
		}
	}
	return true
}

func binaryKernel(buf []byte, stride, off, ln, n int, signed, little bool, dst []int64) {
	shift := uint(64 - 8*ln)
	for i := 0; i < n; i++ {
		base := i*stride + off
		cell := buf[base : base+ln]
		var u uint64
		if little {
			for j := ln - 1; j >= 0; j-- {
				u = u<<8 | uint64(cell[j])
			}
		} else {
			for _, b := range cell {
				u = u<<8 | uint64(b)
			}
		}
		if signed {
			dst[i] = int64(u<<shift) >> shift // #nosec G115 -- sign extension of a big- or little-endian binary field of ln bytes
		} else {
			dst[i] = int64(u)
		}
	}
}

// ---------------------------------------------------------------------------
// Writer

// FlatWriter is a Writer whose row groups arrive as ready-made Arrow records
// and are encoded on a goroutine of their own, so decoding the next block does
// not wait for Parquet encoding or the disk.
type FlatWriter struct {
	*Writer
	sink *asyncSink

	enc      chan flatJob
	encDone  chan struct{}
	inflight sync.WaitGroup
	encMu    sync.Mutex
	encErr   error
	closed   bool
}

type flatJob struct{ out, orig arrow.Record }

// NewFlatWriter is NewWriter for the layouts FlatEligible accepts: the same
// schema, with dictionary encoding off by default (see below), pages handed to the sink
// on a goroutine of their own, and row groups written as whole decoded blocks.
func NewFlatWriter(w io.Writer, root *copybook.Node, dec *encoding.Decoder, codec compress.Compression,
	batch int, bhv Behaviour) (*FlatWriter, error) {
	schema, written, flat, err := outputSchema(BuildSchema(root, bhv.StrictDecimal, bhv.DisplayString).Fields(), bhv)
	if err != nil {
		return nil, err
	}

	sink := newAsyncSink(w)
	cw := &countWriter{w: sink}

	// Dictionary encoding is off. arrow-go's byte-array dictionary encoder
	// boxes every value into an interface to hash it (one allocation a cell),
	// and on the 5M-record txn benchmark that was 55% of the writer's time while
	// making the file BIGGER: the two high-cardinality text columns overflow the
	// dictionary page and fall back to plain after paying for the hashing, and
	// snappy already collapses the repeated values of the low-cardinality ones
	// (txn_type 19 KiB plain against 1.3 KiB dictionary per 64Ki rows).
	//
	// Behaviour.Dictionary "text" restores a dictionary on text columns only,
	// for data whose text is known to repeat heavily.
	//
	// The Parquet writer allocates from the Go heap, not from colPool. It used
	// to share the pool, and under concurrent writers (a sharded run) a page's
	// min/max statistics were sometimes written from a buffer the pool had
	// already handed to another writer and cleared: the same input produced
	// files whose page statistics differed run to run, some of them wrong —
	// which a reader that prunes by statistics turns into missing rows.
	opts := []parquet.WriterProperty{parquet.WithDictionaryDefault(false)}
	if strings.EqualFold(strings.TrimSpace(bhv.Dictionary), "text") {
		for _, f := range written.Fields() {
			if f.Type.ID() == arrow.STRING {
				opts = append(opts, parquet.WithDictionaryFor(f.Name, true))
			}
		}
	}
	fw, err := pqarrow.NewFileWriter(written, cw, writerProperties(codec, opts...), pqarrow.DefaultWriterProps())
	if err != nil {
		_ = sink.Close()
		return nil, err
	}
	if batch <= 0 {
		batch = 8192
	}
	inner := &Writer{
		schema:   schema,
		root:     root,
		fw:       fw,
		flat:     flat,
		count:    cw,
		rb:       array.NewRecordBuilder(memory.NewGoAllocator(), schema),
		dec:      dec,
		batch:    batch,
		bhv:      bhv,
		targets:  redefineTargetsW(root),
		dataCols: dataColSpan(false, root.Children),
	}
	f := &FlatWriter{Writer: inner, sink: sink,
		enc: make(chan flatJob, 1), encDone: make(chan struct{})}
	go func() {
		defer close(f.encDone)
		for j := range f.enc {
			if f.encFailed() == nil {
				if err := inner.fw.Write(j.out); err != nil {
					f.encMu.Lock()
					f.encErr = err
					f.encMu.Unlock()
				}
			}
			j.orig.Release()
			f.inflight.Done()
		}
	}()
	return f, nil
}

func (f *FlatWriter) encFailed() error {
	f.encMu.Lock()
	defer f.encMu.Unlock()
	return f.encErr
}

// Sync waits for every queued row group to be encoded, writes any rows pending
// from WriteRecord (in order, after the queued groups), and returns the first
// error. After Sync the underlying writer is idle.
func (f *FlatWriter) Sync() error {
	f.inflight.Wait()
	if err := f.encFailed(); err != nil {
		return err
	}
	return f.Writer.flush()
}

// WriteBatch writes a decoded block as one row group. Rows still pending from
// WriteRecord go first, so row order is the input order. The record is owned by
// the writer from here on.
func (f *FlatWriter) WriteBatch(rec arrow.Record) error {
	if f.pending > 0 {
		if err := f.Sync(); err != nil {
			rec.Release()
			return err
		}
	} else if err := f.encFailed(); err != nil {
		rec.Release()
		return err
	}
	// The written shape, before Transform: the stages name the columns as
	// the file will. orig owns what out was made from, and is released
	// once out has been encoded.
	orig := rec
	if f.flat != nil {
		orig = f.flat.apply(rec)
		rec.Release()
	}
	out := orig
	if f.bhv.Transform != nil {
		t, err := f.bhv.Transform(orig)
		if err != nil {
			orig.Release()
			return err
		}
		out = t
	}
	f.recordCount += out.NumRows()
	f.inflight.Add(1)
	f.enc <- flatJob{out: out, orig: orig}
	return nil
}

// WriteRecord is the record-at-a-time path, used to replay a block that the
// column kernels declined. Queued row groups are drained first so the rows land
// in input order.
func (f *FlatWriter) WriteRecord(rec []byte) error {
	f.inflight.Wait()
	if err := f.encFailed(); err != nil {
		return err
	}
	return f.Writer.WriteRecord(rec)
}

// BytesWritten counts bytes handed to the destination so far: finished pages of
// row groups already encoded, exact once the queue is drained.
func (f *FlatWriter) BytesWritten() int64 { return f.sink.n.Load() }

// Close finalizes the file: queued row groups, pending rows, the footer, and
// the last buffered bytes reaching the destination.
func (f *FlatWriter) Close() error {
	if f.closed {
		return nil
	}
	f.closed = true
	f.inflight.Wait()
	close(f.enc)
	<-f.encDone
	err := f.encFailed()
	var cerr error
	if err == nil {
		cerr = f.Writer.Close()
	} else {
		_ = f.Writer.fw.Close()
	}
	serr := f.sink.Close()
	switch {
	case err != nil:
		return err
	case cerr != nil:
		return cerr
	}
	return serr
}

// ---------------------------------------------------------------------------
// asyncSink hands each write to a goroutine, so the encoder never waits on the
// disk. Writes are copied because the Parquet writer reuses its page buffers.

type asyncSink struct {
	n     atomic.Int64
	cur   []byte
	ch    chan []byte
	done  chan struct{}
	err   error
	mu    sync.Mutex
	close sync.Once
}

const (
	asyncSinkDepth  = 4
	asyncSinkBuffer = 2 << 20
	asyncChunk      = 1 << 20
)

func newAsyncSink(w io.Writer) *asyncSink {
	s := &asyncSink{ch: make(chan []byte, asyncSinkDepth), done: make(chan struct{})}
	go func() {
		defer close(s.done)
		buf := bufio.NewWriterSize(w, asyncSinkBuffer)
		for p := range s.ch {
			if s.failed() != nil {
				continue
			}
			if _, err := buf.Write(p); err != nil {
				s.fail(err)
			}
		}
		if s.failed() == nil {
			if err := buf.Flush(); err != nil {
				s.fail(err)
			}
		}
	}()
	return s
}

func (s *asyncSink) fail(err error) {
	s.mu.Lock()
	if s.err == nil {
		s.err = err
	}
	s.mu.Unlock()
}

func (s *asyncSink) failed() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}

// Write gathers small writes (a Parquet page is a header and a body, each its
// own Write) into chunks before queueing them: handing every one to the writing
// goroutine cost a goroutine wake-up apiece, which was half the CPU of a
// single-worker run.
func (s *asyncSink) Write(p []byte) (int, error) {
	if err := s.failed(); err != nil {
		return 0, err
	}
	s.n.Add(int64(len(p)))
	if s.cur == nil {
		s.cur = make([]byte, 0, asyncChunk)
	}
	s.cur = append(s.cur, p...)
	if len(s.cur) >= asyncChunk {
		s.ch <- s.cur
		s.cur = nil
	}
	return len(p), nil
}

func (s *asyncSink) Close() error {
	s.close.Do(func() {
		if len(s.cur) > 0 {
			s.ch <- s.cur
			s.cur = nil
		}
		close(s.ch)
	})
	<-s.done
	return s.failed()
}
