package main

import "testing"

func TestRedefineFlags(t *testing.T) {
	r := redefineFlags{}
	for _, v := range []string{"rd-body=RD-NUM", "MS-PERSON"} {
		if err := r.Set(v); err != nil {
			t.Fatal(err)
		}
	}
	if r["RD-BODY"] != "RD-NUM" || r["MS-PERSON"] != "MS-PERSON" {
		t.Fatal(r)
	}
	for _, bad := range []string{"", "=X", "X="} {
		if err := r.Set(bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}
