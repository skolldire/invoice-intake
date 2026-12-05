package config

import "testing"

func TestModuleProfiles(t *testing.T) {
	for _, profile := range []string{"local", "prod"} {
		t.Run(profile, func(t *testing.T) {
			vars := map[string]string{
				"INVOICE_INTAKE_ENV":        profile,
				"INVOICE_INTAKE_CONFIG_DIR": "../../config",
				"INVOICE_INTAKE_TABLE_NAME": "isolated-table",
			}
			cfg, err := Load(t.Context(), func(key string) (string, bool) {
				v, ok := vars[key]
				return v, ok
			})
			if err != nil {
				t.Fatal(err)
			}
			if cfg.Environment != profile || cfg.Table.Name != "isolated-table" {
				t.Fatalf("expected profile and table override, got %s %s", cfg.Environment, cfg.Table.Name)
			}
		})
	}
}
