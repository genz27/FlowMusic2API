package domain

import "testing"

func TestGenerationModelsUseAllowedFlowMusicModes(t *testing.T) {
	allowed := map[string]bool{
		"onboarding": true,
		"standard":   true,
		"tiny":       true,
		"mini":       true,
	}
	for _, model := range GenerationModels() {
		if !allowed[model.FlowMusicMode] {
			t.Fatalf("model %s uses unsupported FlowMusic mode %q", model.ID, model.FlowMusicMode)
		}
		if model.SelectedModel == "" {
			t.Fatalf("model %s missing FlowMusic selected_model", model.ID)
		}
	}
}

func TestResolveGenerationModelLyria35Aliases(t *testing.T) {
	tests := map[string]string{
		"lyria":       "lyria",
		"lyria-3.5":   "lyria",
		"lyria-pro":   "lyria-pro",
		"lyria-3-pro": "lyria-pro",
	}
	for input, wantID := range tests {
		got, ok := ResolveGenerationModel(input)
		if !ok || got.ID != wantID {
			t.Fatalf("ResolveGenerationModel(%q) = %+v ok=%v, want id %q", input, got, ok, wantID)
		}
	}
	standard, _ := ResolveGenerationModel("lyria")
	if standard.SelectedModel != "Lyria 3.5" {
		t.Fatalf("lyria selected_model = %q, want Lyria 3.5", standard.SelectedModel)
	}
	pro, _ := ResolveGenerationModel("lyria-pro")
	if pro.SelectedModel != "Lyria 3 Pro" {
		t.Fatalf("lyria-pro selected_model = %q, want Lyria 3 Pro", pro.SelectedModel)
	}
}

func TestResolveGenerationModelLyria4Aliases(t *testing.T) {
	tests := map[string]struct {
		id       string
		selected string
		upstream string
	}{
		"lyria-4":          {id: "lyria-4", selected: "Lyria 4", upstream: "producer:standard"},
		"lyria4":           {id: "lyria-4", selected: "Lyria 4", upstream: "producer:standard"},
		"lyria-4.0":        {id: "lyria-4", selected: "Lyria 4", upstream: "producer:standard"},
		"lyria-4-standard": {id: "lyria-4", selected: "Lyria 4", upstream: "producer:standard"},
		"lyria-4-fast":     {id: "lyria-4-fast", selected: "Lyria 4", upstream: "producer:fast"},
		"lyria4-fast":      {id: "lyria-4-fast", selected: "Lyria 4", upstream: "producer:fast"},
	}
	for input, want := range tests {
		got, ok := ResolveGenerationModel(input)
		if !ok {
			t.Fatalf("ResolveGenerationModel(%q) = false, want true", input)
		}
		if got.ID != want.id || got.SelectedModel != want.selected || got.FlowMusicModelName != want.upstream {
			t.Fatalf("ResolveGenerationModel(%q) = %+v, want %+v", input, got, want)
		}
	}
}

func TestTierMaxConcurrency(t *testing.T) {
	tests := map[string]int{
		"member":  16,
		"Member":  16,
		"plus":    12,
		"starter": 8,
		"free":    2,
		"":        1,
		"custom":  1,
	}
	for tier, want := range tests {
		if got := TierMaxConcurrency(tier); got != want {
			t.Fatalf("TierMaxConcurrency(%q) = %d, want %d", tier, got, want)
		}
	}
}
