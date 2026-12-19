package parquetw

import (
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

// A group that is null on a row (a short record read with on_short=null, a
// segment the record is not) leaves every one of its flattened leaves null on
// that row, whatever its children's own builders held there.
func TestFlattenedLeafTakesTheGroupsNulls(t *testing.T) {
	inner := arrow.StructOf(arrow.Field{Name: "zip", Type: arrow.PrimitiveTypes.Int32, Nullable: true})
	fields := []arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "addr", Type: arrow.StructOf(
			arrow.Field{Name: "city", Type: arrow.BinaryTypes.String, Nullable: true},
			arrow.Field{Name: "post", Type: inner, Nullable: true},
		), Nullable: true},
	}
	b := array.NewRecordBuilder(memory.DefaultAllocator, arrow.NewSchema(fields, nil))
	defer b.Release()
	addr := b.Field(1).(*array.StructBuilder)
	post := addr.FieldBuilder(1).(*array.StructBuilder)
	// The decoder fills a group's children before it knows whether the group
	// is there, so a null group's children may hold values: appended here as
	// values under a group marked null afterwards, through the bitmap.
	for i := 0; i < 3; i++ {
		b.Field(0).(*array.Int32Builder).Append(int32(i))
		addr.Append(true)
		addr.FieldBuilder(0).(*array.StringBuilder).Append("C")
		post.Append(true)
		post.FieldBuilder(0).(*array.Int32Builder).Append(int32(100 + i))
	}
	built := b.NewRecord()
	defer built.Release()
	ad := built.Column(1).Data()
	bm := memory.NewResizableBuffer(memory.DefaultAllocator)
	bm.Resize(1)
	bm.Bytes()[0] = 0b101 // row 1's group is null
	nd := array.NewData(ad.DataType(), ad.Len(), []*memory.Buffer{bm}, ad.Children(), 1, 0)
	nullGroup := array.MakeFromData(nd)
	nd.Release()
	bm.Release()
	defer nullGroup.Release()
	rec := array.NewRecord(built.Schema(), []arrow.Array{built.Column(0), nullGroup}, 3)
	defer rec.Release()

	fl, out, err := newFlattener(fields, nil)
	if err != nil {
		t.Fatal(err)
	}
	fl.out = arrow.NewSchema(out, nil)
	// A slice, so the offsets of struct and children are exercised too.
	sl := rec.NewSlice(1, 3)
	defer sl.Release()
	got := fl.apply(sl)
	defer got.Release()

	if n := got.Schema().NumFields(); n != 3 {
		t.Fatalf("%d columns, want id, addr_city, addr_post_zip", n)
	}
	city := got.Column(1).(*array.String)
	zip := got.Column(2).(*array.Int32)
	if !city.IsNull(0) || !zip.IsNull(0) {
		t.Errorf("row of a null group: city null=%v zip null=%v, want both null", city.IsNull(0), zip.IsNull(0))
	}
	if city.IsNull(1) || zip.IsNull(1) || city.Value(1) != "C" || zip.Value(1) != 102 {
		t.Errorf("row of a present group: city=%q zip=%d", city.Value(1), zip.Value(1))
	}
}
