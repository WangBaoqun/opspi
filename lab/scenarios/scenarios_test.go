package scenarios

import "testing"

func TestCatalogCompletenessAndValidity(t *testing.T) {
	all := List()
	if len(all) < 15 || len(all) > 20 {
		t.Fatalf("expected 15..20 scenarios, got %d", len(all))
	}

	requiredCategories := map[string]bool{
		CategoryBasic:         false,
		CategoryCascade:       false,
		CategoryArtifactNoise: false,
		CategoryRedHerring:    false,
		CategoryMultiBranch:   false,
		CategorySlowProbe:     false,
		CategoryIntermittent:  false,
	}
	validSvcs := map[string]bool{"gateway": true, "order": true, "inventory": true}
	seenNames := make(map[string]bool)

	var noiseCount int
	for _, sc := range all {
		if sc.Name == "" || sc.Title == "" || sc.AlertName == "" || sc.Summary == "" {
			t.Fatalf("incomplete scenario metadata: %+v", sc)
		}
		if seenNames[sc.Name] {
			t.Fatalf("duplicate scenario name %q", sc.Name)
		}
		seenNames[sc.Name] = true
		if _, ok := requiredCategories[sc.Category]; !ok {
			t.Fatalf("unexpected category %q for scenario %q", sc.Category, sc.Name)
		}
		requiredCategories[sc.Category] = true
		if len(sc.Targets) == 0 {
			t.Fatalf("scenario %q has no target services", sc.Name)
		}
		for _, tgt := range sc.Targets {
			if !validSvcs[tgt] {
				t.Fatalf("scenario %q has invalid target service %q", sc.Name, tgt)
			}
			if !IsValidForService(sc.Name, tgt) {
				t.Fatalf("IsValidForService(%q, %q) returned false", sc.Name, tgt)
			}
		}
		if sc.ExpectNoise {
			noiseCount++
		}
	}

	for cat, present := range requiredCategories {
		if !present {
			t.Fatalf("missing required scenario category %q", cat)
		}
	}
	if noiseCount < 2 {
		t.Fatalf("expected at least 2 artifact_noise scenarios, got %d", noiseCount)
	}
	if _, ok := Lookup("does_not_exist"); ok {
		t.Fatalf("Lookup should return false for unknown scenario")
	}
	if IsValidForService("slow_sql", "inventory") {
		t.Fatalf("slow_sql should not be valid on inventory")
	}
	if !IsValidForService("reset", "gateway") {
		t.Fatalf("reset must be valid on all services")
	}
}
