package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestLoad_DefaultsApplyWhenNothingSet covers the "no flag, no env, no config file"
// path for every field that has a real default. PostgresDSN has no default (see
// TestLoad_MissingPostgresDSNErrors below), so it must be supplied for this test to
// reach the other fields' defaults.
func TestLoad_DefaultsApplyWhenNothingSet(t *testing.T) {
	cfg, err := Load(Flags{PostgresDSN: "postgres://example/db"})
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}

	if cfg.WalletGRPCAddress != DefaultWalletGRPCAddress {
		t.Errorf("WalletGRPCAddress = %q, want %q", cfg.WalletGRPCAddress, DefaultWalletGRPCAddress)
	}
	if cfg.HTTPListenAddr != DefaultHTTPListenAddr {
		t.Errorf("HTTPListenAddr = %q, want %q", cfg.HTTPListenAddr, DefaultHTTPListenAddr)
	}
	if cfg.ConfirmationDepth != DefaultConfirmationDepth {
		t.Errorf("ConfirmationDepth = %d, want %d", cfg.ConfirmationDepth, DefaultConfirmationDepth)
	}
	if cfg.InvoiceTTLMinutes != DefaultInvoiceTTLMinutes {
		t.Errorf("InvoiceTTLMinutes = %d, want %d", cfg.InvoiceTTLMinutes, DefaultInvoiceTTLMinutes)
	}
}

// TestLoad_EnvVarsOverrideDefaults covers every env var overriding its default.
func TestLoad_EnvVarsOverrideDefaults(t *testing.T) {
	t.Setenv(envWalletGRPCAddress, "10.0.0.5:18143")
	t.Setenv(envPostgresDSN, "postgres://env-user:env-pass@env-host:5432/env_db")
	t.Setenv(envHTTPListenAddr, ":9999")
	t.Setenv(envConfirmationDepth, "10")
	t.Setenv(envInvoiceTTLMinutes, "60")

	cfg, err := Load(Flags{})
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}

	if cfg.WalletGRPCAddress != "10.0.0.5:18143" {
		t.Errorf("WalletGRPCAddress = %q, want %q", cfg.WalletGRPCAddress, "10.0.0.5:18143")
	}
	if cfg.PostgresDSN != "postgres://env-user:env-pass@env-host:5432/env_db" {
		t.Errorf("PostgresDSN = %q, want env value", cfg.PostgresDSN)
	}
	if cfg.HTTPListenAddr != ":9999" {
		t.Errorf("HTTPListenAddr = %q, want %q", cfg.HTTPListenAddr, ":9999")
	}
	if cfg.ConfirmationDepth != 10 {
		t.Errorf("ConfirmationDepth = %d, want 10", cfg.ConfirmationDepth)
	}
	if cfg.InvoiceTTLMinutes != 60 {
		t.Errorf("InvoiceTTLMinutes = %d, want 60", cfg.InvoiceTTLMinutes)
	}
}

// TestLoad_MissingPostgresDSNErrors covers the "must error clearly if unset" rule
// (AGENTS.md / brief section 2): no flag, no env, no config file for PostgresDSN must
// produce a clear, actionable error rather than silently defaulting.
func TestLoad_MissingPostgresDSNErrors(t *testing.T) {
	_, err := Load(Flags{})
	if err == nil {
		t.Fatal("Load() error = nil, want an error when PostgresDSN is unset everywhere")
	}
	if !strings.Contains(err.Error(), "postgres DSN is required") {
		t.Errorf("Load() error = %q, want it to mention the missing postgres DSN clearly", err.Error())
	}
}

// TestLoad_PrecedenceFlagOverEnvOverFileOverDefault verifies the full precedence chain
// for a single field (PostgresDSN), one override layer at a time.
func TestLoad_PrecedenceFlagOverEnvOverFileOverDefault(t *testing.T) {
	fileDSN := "postgres://file-user:file-pass@file-host:5432/file_db"
	envDSN := "postgres://env-user:env-pass@env-host:5432/env_db"
	flagDSN := "postgres://flag-user:flag-pass@flag-host:5432/flag_db"

	configFile := writeTempConfig(t, `postgres_dsn = "`+fileDSN+`"`)

	// Step 1: only the config file set -> file value wins (no default to fall back to).
	cfg, err := Load(Flags{ConfigFile: configFile})
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.PostgresDSN != fileDSN {
		t.Fatalf("step 1: PostgresDSN = %q, want file value %q", cfg.PostgresDSN, fileDSN)
	}

	// Step 2: env var set alongside the file -> env wins over file.
	t.Setenv(envPostgresDSN, envDSN)
	cfg, err = Load(Flags{ConfigFile: configFile})
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.PostgresDSN != envDSN {
		t.Fatalf("step 2: PostgresDSN = %q, want env value %q", cfg.PostgresDSN, envDSN)
	}

	// Step 3: flag set alongside both -> flag wins over env (and file).
	cfg, err = Load(Flags{ConfigFile: configFile, PostgresDSN: flagDSN})
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.PostgresDSN != flagDSN {
		t.Fatalf("step 3: PostgresDSN = %q, want flag value %q", cfg.PostgresDSN, flagDSN)
	}
}

// TestLoad_ExplicitZeroIntFlagIsNotIgnored confirms the *int pointer trick for
// ConfirmationDepth/InvoiceTTLMinutes: an explicit 0 override must be honored, not
// treated as "flag not set" and silently replaced by the default.
func TestLoad_ExplicitZeroIntFlagIsNotIgnored(t *testing.T) {
	zero := 0
	cfg, err := Load(Flags{PostgresDSN: "postgres://example/db", ConfirmationDepth: &zero})
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.ConfirmationDepth != 0 {
		t.Errorf("ConfirmationDepth = %d, want 0 (explicit override must not be replaced by default)", cfg.ConfirmationDepth)
	}
}

// TestLoad_InvalidIntEnvVarErrors confirms a malformed integer env var is a hard error,
// not a silent fallback to the default.
func TestLoad_InvalidIntEnvVarErrors(t *testing.T) {
	t.Setenv(envConfirmationDepth, "not-a-number")
	_, err := Load(Flags{PostgresDSN: "postgres://example/db"})
	if err == nil {
		t.Fatal("Load() error = nil, want an error for a malformed TARIPAY_CONFIRMATION_DEPTH")
	}
}

// TestLoad_WebhookFieldsDefaultToEmpty covers Phase 1b's WebhookCallbackURL/
// WebhookHMACSecret fields: absent any flag/env/file override, both must resolve to
// "" (no default) WITHOUT Load() erroring — unlike PostgresDSN, these are allowed to
// be unset; cmd/gateway (not this package) is responsible for warning about it.
func TestLoad_WebhookFieldsDefaultToEmpty(t *testing.T) {
	cfg, err := Load(Flags{PostgresDSN: "postgres://example/db"})
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.WebhookCallbackURL != "" {
		t.Errorf("WebhookCallbackURL = %q, want empty", cfg.WebhookCallbackURL)
	}
	if cfg.WebhookHMACSecret != "" {
		t.Errorf("WebhookHMACSecret = %q, want empty", cfg.WebhookHMACSecret)
	}
}

// TestLoad_WebhookFieldsFromEnv covers TARIPAY_WEBHOOK_CALLBACK_URL/
// TARIPAY_WEBHOOK_HMAC_SECRET overriding the (empty) default.
func TestLoad_WebhookFieldsFromEnv(t *testing.T) {
	t.Setenv(envWebhookCallbackURL, "https://merchant.example/webhooks/taripay")
	t.Setenv(envWebhookHMACSecret, "super-secret-value")

	cfg, err := Load(Flags{PostgresDSN: "postgres://example/db"})
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.WebhookCallbackURL != "https://merchant.example/webhooks/taripay" {
		t.Errorf("WebhookCallbackURL = %q, want env value", cfg.WebhookCallbackURL)
	}
	if cfg.WebhookHMACSecret != "super-secret-value" {
		t.Errorf("WebhookHMACSecret = %q, want env value", cfg.WebhookHMACSecret)
	}
}

// TestLoad_WebhookFieldsFlagOverridesEnv covers the flag > env precedence for these
// two fields specifically (the shared TestLoad_PrecedenceFlagOverEnvOverFileOverDefault
// above only exercises PostgresDSN).
func TestLoad_WebhookFieldsFlagOverridesEnv(t *testing.T) {
	t.Setenv(envWebhookCallbackURL, "https://env.example/webhooks")
	t.Setenv(envWebhookHMACSecret, "env-secret")

	cfg, err := Load(Flags{
		PostgresDSN:        "postgres://example/db",
		WebhookCallbackURL: "https://flag.example/webhooks",
		WebhookHMACSecret:  "flag-secret",
	})
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.WebhookCallbackURL != "https://flag.example/webhooks" {
		t.Errorf("WebhookCallbackURL = %q, want flag value", cfg.WebhookCallbackURL)
	}
	if cfg.WebhookHMACSecret != "flag-secret" {
		t.Errorf("WebhookHMACSecret = %q, want flag value", cfg.WebhookHMACSecret)
	}
}

// ---- Ootle L2 support field tests (task brief "Ootle L2 stablecoin/native-resource
// payment support in taripay-gateway") ----

// TestLoad_OotleFieldsDefaultsAndEmpty covers the two Ootle fields with real defaults
// (OotleIndexerURL/OotleNetwork) applying when unset, and the rest (this specific
// merchant's own on-chain addresses/keys — no sane default exists) resolving to ""
// WITHOUT Load() erroring, mirroring WebhookCallbackURL/WebhookHMACSecret's own
// precedent.
func TestLoad_OotleFieldsDefaultsAndEmpty(t *testing.T) {
	cfg, err := Load(Flags{PostgresDSN: "postgres://example/db"})
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.OotleIndexerURL != DefaultOotleIndexerURL {
		t.Errorf("OotleIndexerURL = %q, want default %q", cfg.OotleIndexerURL, DefaultOotleIndexerURL)
	}
	if cfg.OotleNetwork != DefaultOotleNetwork {
		t.Errorf("OotleNetwork = %q, want default %q", cfg.OotleNetwork, DefaultOotleNetwork)
	}
	for name, got := range map[string]string{
		"OotleMerchantAccount":    cfg.OotleMerchantAccount,
		"OotleOperatorFeeAccount": cfg.OotleOperatorFeeAccount,
		"OotleOperatorSecret":     cfg.OotleOperatorSecret,
		"OotleOperatorPublicKey":  cfg.OotleOperatorPublicKey,
		"OotleRecoveryAccount":    cfg.OotleRecoveryAccount,
	} {
		if got != "" {
			t.Errorf("%s = %q, want empty (no default, not configured)", name, got)
		}
	}
}

// TestLoad_OotleFieldsFromEnv covers every Ootle env var overriding its default/empty
// value.
func TestLoad_OotleFieldsFromEnv(t *testing.T) {
	t.Setenv(envOotleIndexerURL, "http://10.0.0.9:18300")
	t.Setenv(envOotleNetwork, "esmeralda")
	t.Setenv(envOotleMerchantAccount, "component_merchant")
	t.Setenv(envOotleOperatorFeeAccount, "component_fee")
	t.Setenv(envOotleOperatorSecret, "operator-secret-value")
	t.Setenv(envOotleOperatorPublicKey, "aabbcc")
	t.Setenv(envOotleRecoveryAccount, "component_recovery")

	cfg, err := Load(Flags{PostgresDSN: "postgres://example/db"})
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.OotleIndexerURL != "http://10.0.0.9:18300" {
		t.Errorf("OotleIndexerURL = %q, want env value", cfg.OotleIndexerURL)
	}
	if cfg.OotleNetwork != "esmeralda" {
		t.Errorf("OotleNetwork = %q, want env value", cfg.OotleNetwork)
	}
	if cfg.OotleMerchantAccount != "component_merchant" {
		t.Errorf("OotleMerchantAccount = %q, want env value", cfg.OotleMerchantAccount)
	}
	if cfg.OotleOperatorFeeAccount != "component_fee" {
		t.Errorf("OotleOperatorFeeAccount = %q, want env value", cfg.OotleOperatorFeeAccount)
	}
	if cfg.OotleOperatorSecret != "operator-secret-value" {
		t.Errorf("OotleOperatorSecret = %q, want env value", cfg.OotleOperatorSecret)
	}
	if cfg.OotleOperatorPublicKey != "aabbcc" {
		t.Errorf("OotleOperatorPublicKey = %q, want env value", cfg.OotleOperatorPublicKey)
	}
	if cfg.OotleRecoveryAccount != "component_recovery" {
		t.Errorf("OotleRecoveryAccount = %q, want env value", cfg.OotleRecoveryAccount)
	}
}

// writeTempConfig writes contents to a temp TOML file and returns its path.
func writeTempConfig(t *testing.T, contents string) string {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "config.toml")
	if err := os.WriteFile(path, []byte(contents), 0o600); err != nil {
		t.Fatalf("writeTempConfig: %v", err)
	}
	return path
}

func TestLoad_PaymentSettleGraceMinutes(t *testing.T) {
	t.Setenv(envPostgresDSN, "postgres://example/db")

	cfg, err := Load(Flags{})
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.PaymentSettleGraceMinutes != DefaultPaymentSettleGraceMinutes {
		t.Errorf("default PaymentSettleGraceMinutes = %d, want %d", cfg.PaymentSettleGraceMinutes, DefaultPaymentSettleGraceMinutes)
	}

	path := writeTempConfig(t, "payment_settle_grace_minutes = 15\n")
	cfg, err = Load(Flags{ConfigFile: path})
	if err != nil {
		t.Fatalf("Load() with file error = %v", err)
	}
	if cfg.PaymentSettleGraceMinutes != 15 {
		t.Errorf("file PaymentSettleGraceMinutes = %d, want 15", cfg.PaymentSettleGraceMinutes)
	}

	// Env beats file, and an explicit 0 (no grace) is honoured, not defaulted.
	t.Setenv(envSettleGraceMinutes, "0")
	cfg, err = Load(Flags{ConfigFile: path})
	if err != nil {
		t.Fatalf("Load() with env error = %v", err)
	}
	if cfg.PaymentSettleGraceMinutes != 0 {
		t.Errorf("env PaymentSettleGraceMinutes = %d, want 0", cfg.PaymentSettleGraceMinutes)
	}

	t.Setenv(envSettleGraceMinutes, "-5")
	if _, err := Load(Flags{ConfigFile: path}); err == nil {
		t.Error("Load() with a negative grace period: error = nil, want an error")
	}
}

func TestLoad_APIAuthToken(t *testing.T) {
	t.Setenv(envPostgresDSN, "postgres://example/db")

	cfg, err := Load(Flags{})
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.APIAuthToken != "" {
		t.Errorf("default APIAuthToken = %q, want empty (no default)", cfg.APIAuthToken)
	}

	path := writeTempConfig(t, "api_auth_token = \"from-file\"\n")
	cfg, err = Load(Flags{ConfigFile: path})
	if err != nil {
		t.Fatalf("Load() with file error = %v", err)
	}
	if cfg.APIAuthToken != "from-file" {
		t.Errorf("file APIAuthToken = %q, want %q", cfg.APIAuthToken, "from-file")
	}

	t.Setenv(envAPIAuthToken, "from-env")
	cfg, err = Load(Flags{ConfigFile: path})
	if err != nil {
		t.Fatalf("Load() with env error = %v", err)
	}
	if cfg.APIAuthToken != "from-env" {
		t.Errorf("env APIAuthToken = %q, want %q (env beats file)", cfg.APIAuthToken, "from-env")
	}
}
