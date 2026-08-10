package config

import "testing"

// A redefine map needs one entry per view. All three spellings must produce the
// same map, because all three appear in the wild: the per-entry key form (one
// -O per view), the accumulated "NAME => VALUE" form (repeated -O flags arrive
// joined by newlines), and the whole map as JSON.
func TestRedefineSegmentIdMapSyntaxes(t *testing.T) {
	want := map[string]string{
		"DHS-CASH-DEMAND-SUMMARY":       "DHS",
		"TAS-TERM-SUMMARY-REC":          "TAS",
		"CI-CUSTOMER-PLAN-ACCOUNT-INFO": "CI",
	}

	cases := map[string]map[string]string{
		"per-entry key": {
			"redefine_segment_id_map:DHS-CASH-DEMAND-SUMMARY":       "DHS",
			"redefine_segment_id_map:TAS-TERM-SUMMARY-REC":          "TAS",
			"redefine_segment_id_map:CI-CUSTOMER-PLAN-ACCOUNT-INFO": "CI",
		},
		"per-entry key, dotted": {
			"redefine_segment_id_map.DHS-CASH-DEMAND-SUMMARY":       "DHS",
			"redefine_segment_id_map.TAS-TERM-SUMMARY-REC":          "TAS",
			"redefine_segment_id_map.CI-CUSTOMER-PLAN-ACCOUNT-INFO": "CI",
		},
		"accumulated arrow form": {
			"redefine_segment_id_map": "DHS-CASH-DEMAND-SUMMARY => DHS\n" +
				"TAS-TERM-SUMMARY-REC => TAS\n" +
				"CI-CUSTOMER-PLAN-ACCOUNT-INFO => CI",
		},
		"json": {
			"redefine_segment_id_map": `{"DHS-CASH-DEMAND-SUMMARY":"DHS",` +
				`"TAS-TERM-SUMMARY-REC":"TAS","CI-CUSTOMER-PLAN-ACCOUNT-INFO":"CI"}`,
		},
	}

	for name, opts := range cases {
		t.Run(name, func(t *testing.T) {
			c, err := FromOptions(opts)
			if err != nil {
				t.Fatalf("FromOptions: %v", err)
			}
			if len(c.Pending()) != 0 {
				t.Fatalf("options reported as unimplemented: %v", c.Pending())
			}
			if len(c.RedefineSegmentIdMap) != len(want) {
				t.Fatalf("got %d entries (%v), want %d", len(c.RedefineSegmentIdMap), c.RedefineSegmentIdMap, len(want))
			}
			for k, v := range want {
				if got := c.RedefineSegmentIdMap[k]; got != v {
					t.Errorf("%s = %q, want %q", k, got, v)
				}
			}
		})
	}
}

// The COBOL name keeps its hyphens: normalizing them to underscores would match
// no node in the copybook, and the view would silently never be selected.
func TestRedefineSegmentIdMapKeepsHyphens(t *testing.T) {
	c, err := FromOptions(map[string]string{
		"redefine_segment_id_map:DHS-CASH-DEMAND-SUMMARY": "DHS",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := c.RedefineSegmentIdMap["DHS-CASH-DEMAND-SUMMARY"]; !ok {
		t.Errorf("hyphenated name not preserved: %v", c.RedefineSegmentIdMap)
	}
}

func TestRedefineSegmentIdMapRejectsGarbage(t *testing.T) {
	if _, err := FromOptions(map[string]string{
		"redefine_segment_id_map": "DHS-CASH-DEMAND-SUMMARY DHS",
	}); err == nil {
		t.Error("a value that is neither JSON nor \"NAME => VALUE\" should be rejected")
	}
	if _, err := FromOptions(map[string]string{
		"redefine_segment_id_map:": "DHS",
	}); err == nil {
		t.Error("an empty redefine name should be rejected")
	}
}
