package main

import "testing"

// Repeated -O flags for the redefine map describe one map between them. Before
// this accumulated, the last flag won and every other view stayed unselected —
// so a record was decoded through views it does not belong to.
func TestOptionFlagsAccumulateRedefineMap(t *testing.T) {
	o := optionFlags{}
	for _, kv := range []string{
		"redefine_segment_id_map=A-VIEW => A",
		"redefine_segment_id_map=B-VIEW => B",
	} {
		if err := o.Set(kv); err != nil {
			t.Fatal(err)
		}
	}
	want := "A-VIEW => A\nB-VIEW => B"
	if got := o["redefine_segment_id_map"]; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

// Every other option keeps last-wins: a friendly flag seeds the map and an
// explicit -O is meant to override it.
func TestOptionFlagsOverwriteOthers(t *testing.T) {
	o := optionFlags{}
	if err := o.Set("batch=1"); err != nil {
		t.Fatal(err)
	}
	if err := o.Set("batch=2"); err != nil {
		t.Fatal(err)
	}
	if got := o["batch"]; got != "2" {
		t.Errorf("batch = %q, want %q", got, "2")
	}
}

func TestOptionFlagsRejectsMissingEquals(t *testing.T) {
	if err := (optionFlags{}).Set("nope"); err == nil {
		t.Error("a value with no = should be rejected")
	}
}
