package parquetw

import (
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/xogtatech/gomainframe/copybook"
)

// A scale past what int32 holds must not wrap into a small, valid-looking
// scale: it stays out of Parquet's range and checkDecimals refuses it.
func TestDecimalScaleBeyondInt32IsRefused(t *testing.T) {
	n := &copybook.Node{
		Name: "TOO-FINE", Level: 5, Occurs: 1, Usage: copybook.Packed,
		Pic: &copybook.PicInfo{Category: copybook.CatNumeric, Digits: 1, Scale: 1<<32 + 1, Signed: true},
	}
	dt := dataTypeFor(n, false, false)
	if err := checkDecimals([]arrow.Field{{Name: "too_fine", Type: dt}}); err == nil {
		t.Fatalf("scale 2^32+1 became %v and was accepted", dt)
	}
}
