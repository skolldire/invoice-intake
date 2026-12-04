package llm

import (
	"context"
	"encoding/json"
	"strings"
	"unicode"

	engine "github.com/skolldire/go-engine/llm"
)

// RulesProvider is the default local model: a deterministic keyword classifier
// behind the same structured-provider port, so the prompt, schema and
// validation path run exactly as with a real model.
type RulesProvider struct{}

var rules = []struct {
	category string
	words    []string
}{
	{"software", []string{"software", "cloud", "hosting", "hosted", "subscription", "license", "saas", "storage"}},
	{"lodging", []string{"hotel", "hostel", "lodging", "inn", "airbnb", "room"}},
	{"transport", []string{"taxi", "uber", "fuel", "train", "flight", "airline", "parking", "bus"}},
	{"food", []string{"cafe", "café", "restaurant", "menu", "coffee", "lunch", "dinner", "bakery"}},
	{"office", []string{"paper", "printer", "office", "stationery", "desk", "toner"}},
}

// ConverseStructured reads the document data block and answers with a rule match.
func (RulesProvider) ConverseStructured(_ context.Context, in engine.Input, _ engine.GenerationOptions) (json.RawMessage, engine.Summary, error) {
	start, end := strings.Index(in.Prompt, "\n"), strings.LastIndex(in.Prompt, "\n")
	var d promptData
	if start < 0 || end <= start || json.Unmarshal([]byte(in.Prompt[start+1:end]), &d) != nil {
		return nil, engine.Summary{}, engine.ErrInvalidInput
	}
	out := output{Category: "other", VendorNormalized: normalizeVendor(d.Vendor), Anomalies: []string{}}
	// The vendor decides first, so words inside line items cannot override it.
	for _, text := range []string{d.Vendor, strings.Join(d.Items, " ")} {
		if c := match(strings.ToLower(text)); c != "" {
			out.Category = c
			break
		}
	}
	if out.VendorNormalized == "" {
		out.Anomalies = append(out.Anomalies, "vendor_unclear")
	}
	body, err := json.Marshal(out)
	words := len(strings.Fields(in.System + in.Prompt))
	return body, engine.Summary{Model: "local-rules", FinishReason: "stop", Usage: &engine.Usage{InputTokens: words, OutputTokens: 20, TotalTokens: words + 20}}, err
}

func match(text string) string {
	for _, r := range rules {
		for _, w := range r.words {
			if strings.Contains(text, w) {
				return r.category
			}
		}
	}
	return ""
}

func normalizeVendor(v string) string {
	f := strings.Fields(strings.NewReplacer(",", " ", ".", " ").Replace(v))
	for len(f) > 1 {
		switch strings.ToLower(f[len(f)-1]) {
		case "llc", "inc", "ltd", "sa", "s", "a", "sl", "gmbh", "srl", "co", "corp":
			f = f[:len(f)-1]
			continue
		}
		break
	}
	for i, w := range f {
		r := []rune(strings.ToLower(w))
		r[0] = unicode.ToUpper(r[0])
		f[i] = string(r)
	}
	return strings.Join(f, " ")
}
