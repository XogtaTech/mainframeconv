package avrow

import (
	"fmt"
	"math"
	"math/big"

	"github.com/xogtatech/gomainframe/canon"
	"github.com/xogtatech/gomainframe/copybook"
	"github.com/xogtatech/gomainframe/decode"
	"github.com/xogtatech/gomainframe/encoding"
)

// The direct encoder: raw record bytes to Avro bytes, with no map in between.
//
// The Parquet writer decodes field by field straight into its column builders;
// this does the same, appending to one reusable buffer. What it does not do is
// reimplement every option canon honours. A layout or option combination it
// does not cover is reported at construction, and the writer falls back to the
// canon path for that file — slower, but identical output, which matters more.
//
// Field-type decisions mirror parquetw deliberately: the same decode calls,
// the same signed/scale handling, so the two writers cannot disagree about
// what a record means.

// fieldEnc pairs one schema field with the copybook node it reads from.
type fieldEnc struct {
	f    *encField
	n    *copybook.Node
	kids []fieldEnc // kindRecord
	elem *fieldEnc  // kindArray
}

// buildFieldEncs pairs the derived schema with the layout. It returns false
// when anything in the tree is outside what this encoder covers, so the caller
// can fall back rather than guess.
func buildFieldEncs(fields []encField, children []*copybook.Node) ([]fieldEnc, bool) {
	live := make([]*copybook.Node, 0, len(children))
	for _, c := range children {
		if !c.Drop {
			live = append(live, c)
		}
	}
	if len(live) != len(fields) {
		return nil, false
	}
	out := make([]fieldEnc, len(fields))
	for i := range fields {
		fe, ok := buildFieldEnc(&fields[i], live[i])
		if !ok {
			return nil, false
		}
		out[i] = fe
	}
	return out, true
}

func buildFieldEnc(f *encField, n *copybook.Node) (fieldEnc, bool) {
	fe := fieldEnc{f: f, n: n}

	// OCCURS DEPENDING ON re-lays the record per record; that belongs to the
	// canon path, which already implements it.
	if n.DependingOn != "" {
		return fe, false
	}

	switch f.kind {
	case kindArray:
		if n.Occurs <= 1 || f.elem == nil {
			return fe, false
		}
		elem, ok := buildFieldEnc(f.elem, n)
		if !ok {
			return fe, false
		}
		fe.elem = &elem
		return fe, true

	case kindRecord:
		if !n.IsGroup() {
			return fe, false
		}
		kids, ok := buildFieldEncs(f.children, n.Children)
		if !ok {
			return fe, false
		}
		fe.kids = kids
		return fe, true

	case kindString:
		// Only plain alphanumeric DISPLAY text. Edited pictures, DBCS/National
		// and DECFLOAT all reach the schema as strings but need their own
		// decoding, so they stay on the canon path.
		if n.Usage != copybook.Display || n.Pic == nil || n.Pic.Category != copybook.CatAlnum {
			return fe, false
		}
		return fe, true

	case kindInt, kindLong, kindDecimal:
		switch n.Usage {
		case copybook.Display, copybook.Packed, copybook.Binary:
			return fe, true
		}
		return fe, false
	}
	// float/double come from COMP-1/COMP-2, which carry their own HFP handling.
	return fe, false
}

// encodeRecordDirect appends one record's Avro bytes. base is the record offset
// of the group being written, because Node.Offset is relative to its parent.
func encodeRecordDirect(dst []byte, fes []fieldEnc, rec []byte, base int,
	dec *encoding.Decoder, opt canon.Options, scratch *big.Int) ([]byte, error) {

	for i := range fes {
		fe := &fes[i]
		var err error
		dst, err = encodeFieldDirect(dst, fe, rec, base, dec, opt, scratch)
		if err != nil {
			return dst, fmt.Errorf("field %q: %w", fe.f.name, err)
		}
	}
	return dst, nil
}

func encodeFieldDirect(dst []byte, fe *fieldEnc, rec []byte, base int,
	dec *encoding.Decoder, opt canon.Options, scratch *big.Int) ([]byte, error) {

	n := fe.n
	at := base + n.Offset

	if fe.f.kind == kindArray {
		// An array of Occurs elements, each ElemLen wide, laid end to end.
		if at < 0 || at+n.ElemLen*n.Occurs > len(rec) {
			return appendUnionIndex(dst, branchNull), nil
		}
		dst = appendUnionIndex(dst, branchValue)
		dst = appendArrayHeader(dst, n.Occurs)
		for i := 0; i < n.Occurs; i++ {
			var err error
			dst, err = encodeElemDirect(dst, fe.elem, rec, at+i*n.ElemLen, dec, opt, scratch)
			if err != nil {
				return dst, err
			}
		}
		return appendArrayEnd(dst), nil
	}
	return encodeElemDirect(dst, fe, rec, at, dec, opt, scratch)
}

// encodeElemDirect writes one value that starts at the given record offset.
func encodeElemDirect(dst []byte, fe *fieldEnc, rec []byte, at int,
	dec *encoding.Decoder, opt canon.Options, scratch *big.Int) ([]byte, error) {

	n := fe.n

	if fe.f.kind == kindRecord {
		if at < 0 || at+n.ElemLen > len(rec) {
			return appendUnionIndex(dst, branchNull), nil
		}
		dst = appendUnionIndex(dst, branchValue)
		return encodeRecordDirect(dst, fe.kids, rec, at, dec, opt, scratch)
	}

	// A field the record is too short to contain is null, which is what the
	// canon path does for a truncated tail.
	if at < 0 || at+n.ElemLen > len(rec) {
		return appendUnionIndex(dst, branchNull), nil
	}
	cell := rec[at : at+n.ElemLen]

	if opt.NullDetection && decode.IsNull(cell) {
		return appendUnionIndex(dst, branchNull), nil
	}

	switch fe.f.kind {
	case kindString:
		dst = appendUnionIndex(dst, branchValue)
		return appendString(dst, dec.String(cell)), nil

	case kindInt, kindLong, kindDecimal:
		cs := decode.EBCDIC
		if dec.IsASCII() {
			cs = decode.ASCII
		}
		v, err := decodeIntegerCell(n, cell, cs)
		if err == nil {
			err = fitsKind(n, v, fe.f.kind)
		}
		if err != nil {
			if opt.OnFieldErrorNull {
				return appendUnionIndex(dst, branchNull), nil
			}
			return dst, err
		}
		dst = appendUnionIndex(dst, branchValue)
		switch fe.f.kind {
		case kindInt:
			return appendInt(dst, int32(v.Int64())), nil // #nosec G115 -- fitsKind checked the range
		case kindLong:
			return appendLong(dst, v.Int64()), nil
		default:
			// The decoded integer is already the unscaled value: the picture's
			// implied decimal point is the schema's scale.
			return appendBytes(dst, twosComplement(v, scratch)), nil
		}
	}
	return dst, fmt.Errorf("avrow: unsupported kind %d in the direct encoder", fe.f.kind)
}

// fitsKind refuses a value its Avro int or long cannot hold.
func fitsKind(n *copybook.Node, v *big.Int, kind avroKind) error {
	switch kind {
	case kindInt:
		if !v.IsInt64() || v.Int64() < math.MinInt32 || v.Int64() > math.MaxInt32 {
			return overflowError(n, v, "int")
		}
	case kindLong:
		if !v.IsInt64() {
			return overflowError(n, v, "long")
		}
	}
	return nil
}

// overflowError refuses a value wider than its field's type, which follows
// the PICTURE (a COMP-5 item's, its storage): it is never wrapped into a
// different number.
func overflowError(n *copybook.Node, v *big.Int, typ string) error {
	return fmt.Errorf("avrow: field %q: the value %s does not fit its Avro %s: it has more digits than its PICTURE "+
		"allows (a COMP field written under TRUNC(BIN)? declare it COMP-5, which holds its whole storage)", n.Name, v, typ)
}

// decodeIntegerCell mirrors parquetw.decodeInteger exactly, so the two writers
// cannot disagree about signs, separate signs, endianness or scale-up.
func decodeIntegerCell(n *copybook.Node, cell []byte, cs decode.Charset) (*big.Int, error) {
	signed := n.Pic != nil && n.Pic.Signed
	var v *big.Int
	var err error
	switch n.Usage {
	case copybook.Display:
		if n.SignSeparate {
			v, err = decode.DecodeZonedSeparateCharset(cell, n.SignLeading, false, cs)
		} else {
			v, err = decode.DecodeZonedCharset(cell, signed, n.SignLeading, false, cs)
		}
	case copybook.Packed:
		// COMP-3U has no sign nibble: every nibble is a digit. DecodePacked
		// with signed=false still reads the last nibble as a sign, which
		// dropped the last digit.
		if n.PackedUnsigned {
			v, err = decode.DecodePackedUnsigned(cell)
		} else {
			v, err = decode.DecodePacked(cell, signed)
		}
	case copybook.Binary:
		v, err = decode.DecodeBinaryEndian(cell, signed, !n.BinaryLittleEndian)
	default:
		return nil, fmt.Errorf("avrow: field %q has non-integer usage", n.Name)
	}
	if err != nil {
		return nil, err
	}
	if n.Pic != nil && n.Pic.ScaleUp > 0 {
		mul := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(n.Pic.ScaleUp)), nil)
		v = new(big.Int).Mul(v, mul)
	}
	return v, nil
}

// directSupported reports whether the option set is one the direct encoder
// covers. Anything that adds, removes or reshapes columns relative to the
// plain field-for-field mapping stays on the canon path.
func directSupported(opt canon.Options) bool {
	return !opt.GenerateRecordId &&
		!opt.GenerateRecordBytes &&
		!opt.SchemaKeepOriginal &&
		!opt.NestChildren &&
		!opt.Debug &&
		!opt.CorruptFields &&
		len(opt.NonTerminals) == 0 &&
		len(opt.FieldCodePages) == 0 &&
		len(opt.RedefineSegmentIdMap) == 0 &&
		opt.SegmentField == "" &&
		opt.SegmentIdLevel0 == "" &&
		opt.OnShort == "" &&
		opt.DBCS == nil &&
		!opt.DisplayAlwaysString &&
		// strict_sign_overpunch is canon's to apply: on the canon path a
		// strict reject is the same decision, with the same error, as in
		// every other format, rather than this encoder's lenient zoned decode.
		!opt.StrictOverpunch
}
