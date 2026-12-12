package config

import (
	"math"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"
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
	t.Setenv(envConfirmationDepth, "6")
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
	if cfg.ConfirmationDepth != 6 {
		t.Errorf("ConfirmationDepth = %d, want 6", cfg.ConfirmationDepth)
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
	// The error must name only ways that exist: the -postgres-dsn flag was
	// deliberately removed.
	for _, want := range []string{envPostgresDSN, "postgres_dsn"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("Load() error = %q, want it to name %s", err.Error(), want)
		}
	}
	if strings.Contains(err.Error(), "-postgres-dsn") {
		t.Errorf("Load() error = %q names a -postgres-dsn flag, which does not exist", err.Error())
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

// TestLoad_ExplicitZeroConfirmationDepthRejected confirms an explicit 0 is seen as
// an override (not "flag not set", silently replaced by the default) and is
// rejected: a payment needs at least one confirmation.
func TestLoad_ExplicitZeroConfirmationDepthRejected(t *testing.T) {
	zero := 0
	if _, err := Load(Flags{PostgresDSN: "postgres://example/db", ConfirmationDepth: &zero}); err == nil {
		t.Fatal("Load() error = nil, want an error for a confirmation depth of 0")
	}
}

// TestLoad_InvoiceTTLBelowOneRejected: an invoice TTL of 0 or less would create
// every invoice already expired, so it is refused from every source, the same way
// a confirmation depth of 0 is. An explicit 0 must not fall back to the default.
func TestLoad_InvoiceTTLBelowOneRejected(t *testing.T) {
	t.Setenv(envPostgresDSN, "postgres://example/db")

	for _, v := range []int{0, -5} {
		if _, err := Load(Flags{InvoiceTTLMinutes: &v}); err == nil || !strings.Contains(err.Error(), envInvoiceTTLMinutes) {
			t.Errorf("flag %d: error = %v, want an error naming %s", v, err, envInvoiceTTLMinutes)
		}
	}

	for _, v := range []string{"0", "-5"} {
		t.Setenv(envInvoiceTTLMinutes, v)
		if _, err := Load(Flags{}); err == nil || !strings.Contains(err.Error(), "must be at least 1") {
			t.Errorf("env %q: error = %v, want a must-be-at-least-1 error", v, err)
		}
	}
	t.Setenv(envInvoiceTTLMinutes, "")

	path := writeTempConfig(t, "invoice_ttl_minutes = 0\n")
	if _, err := Load(Flags{ConfigFile: path}); err == nil {
		t.Error("config file invoice_ttl_minutes = 0: error = nil, want an error")
	}

	// 1 minute is the smallest accepted value.
	one := 1
	cfg, err := Load(Flags{InvoiceTTLMinutes: &one})
	if err != nil || cfg.InvoiceTTLMinutes != 1 {
		t.Errorf("flag 1: InvoiceTTLMinutes = %v, error = %v; want 1", cfg, err)
	}
}

// TestLoad_DurationsTooLongRejected: the invoice TTL, the settle grace period and
// the Ootle poll interval become a time.Duration, which wraps around to a negative
// value past about 292 years. A wrapped TTL would create every invoice already
// expired and a wrapped grace period would end before the invoice did, so a value
// that does not fit is refused from every source. The largest value that fits is
// accepted and converts to a positive duration.
func TestLoad_DurationsTooLongRejected(t *testing.T) {
	t.Setenv(envPostgresDSN, "postgres://example/db")

	maxMinutes := int(math.MaxInt64 / time.Minute) // 153722867
	maxSeconds := int64(math.MaxInt64 / time.Second)

	for _, v := range []int{maxMinutes + 1, 200000000, math.MaxInt32, math.MaxInt} {
		if _, err := Load(Flags{InvoiceTTLMinutes: &v}); err == nil || !strings.Contains(err.Error(), envInvoiceTTLMinutes) || !strings.Contains(err.Error(), "must be at most") {
			t.Errorf("TTL flag %d: error = %v, want a must-be-at-most error naming %s", v, err, envInvoiceTTLMinutes)
		}
		if _, err := Load(Flags{PaymentSettleGraceMinutes: &v}); err == nil || !strings.Contains(err.Error(), envSettleGraceMinutes) || !strings.Contains(err.Error(), "must be at most") {
			t.Errorf("grace flag %d: error = %v, want a must-be-at-most error naming %s", v, err, envSettleGraceMinutes)
		}
	}

	for _, tc := range []struct{ env, value string }{
		{envInvoiceTTLMinutes, "200000000"},
		{envSettleGraceMinutes, "200000000"},
		{envOotlePollSeconds, strconv.FormatInt(maxSeconds+1, 10)},
	} {
		t.Run(tc.env, func(t *testing.T) {
			t.Setenv(tc.env, tc.value)
			if _, err := Load(Flags{}); err == nil || !strings.Contains(err.Error(), tc.env) || !strings.Contains(err.Error(), "must be at most") {
				t.Errorf("%s=%s: error = %v, want a must-be-at-most error naming it", tc.env, tc.value, err)
			}
		})
	}

	for _, contents := range []string{"invoice_ttl_minutes = 200000000\n", "payment_settle_grace_minutes = 200000000\n"} {
		if _, err := Load(Flags{ConfigFile: writeTempConfig(t, contents)}); err == nil || !strings.Contains(err.Error(), "must be at most") {
			t.Errorf("config file %q: error = %v, want a must-be-at-most error", contents, err)
		}
	}

	// The largest value that fits is accepted, and is still a positive duration,
	// so an invoice created with it expires in the future.
	cfg, err := Load(Flags{InvoiceTTLMinutes: &maxMinutes, PaymentSettleGraceMinutes: &maxMinutes})
	if err != nil {
		t.Fatalf("Load() with TTL and grace %d: error = %v", maxMinutes, err)
	}
	for name, minutes := range map[string]int{"TTL": cfg.InvoiceTTLMinutes, "grace": cfg.PaymentSettleGraceMinutes} {
		if d := time.Duration(minutes) * time.Minute; d <= 0 || !time.Now().Add(d).After(time.Now()) {
			t.Errorf("%s %d minutes converts to %v, want a positive duration", name, minutes, d)
		}
	}
}

// TestLoad_IntFlagsBeatEnvAndFile: -confirmation-depth and -invoice-ttl-minutes,
// when given, override the env var and the config file.
func TestLoad_IntFlagsBeatEnvAndFile(t *testing.T) {
	t.Setenv(envPostgresDSN, "postgres://example/db")
	t.Setenv(envConfirmationDepth, "12")
	t.Setenv(envInvoiceTTLMinutes, "40")
	path := writeTempConfig(t, "confirmation_depth = 15\ninvoice_ttl_minutes = 50\n")

	cfg, err := Load(Flags{ConfigFile: path})
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.ConfirmationDepth != 12 || cfg.InvoiceTTLMinutes != 40 {
		t.Errorf("env over file: depth %d, TTL %d; want 12, 40", cfg.ConfirmationDepth, cfg.InvoiceTTLMinutes)
	}

	depth, ttl := 20, 45
	cfg, err = Load(Flags{ConfigFile: path, ConfirmationDepth: &depth, InvoiceTTLMinutes: &ttl})
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.ConfirmationDepth != 20 || cfg.InvoiceTTLMinutes != 45 {
		t.Errorf("flag over env: depth %d, TTL %d; want 20, 45", cfg.ConfirmationDepth, cfg.InvoiceTTLMinutes)
	}
	if cfg.ConfigFile != path {
		t.Errorf("ConfigFile = %q, want %q", cfg.ConfigFile, path)
	}
}

// TestLoad_UnknownConfigFileKeyRejected: a misspelled key in the config file is an
// error naming the key and its line, not silently ignored. The error must not
// repeat the value, which may be a secret.
func TestLoad_UnknownConfigFileKeyRejected(t *testing.T) {
	t.Setenv(envPostgresDSN, "postgres://example/db")

	path := writeTempConfig(t, "invoice_ttl_minutes = 45\ninvoice_ttl = 60\nwallet_grpc_addr = \"wallet:18143\"\nwebhook_hmac_secrett = \"do-not-log-me\"\n")
	_, err := Load(Flags{ConfigFile: path})
	if err == nil {
		t.Fatal("Load() error = nil, want an error for unknown config file keys")
	}
	for _, want := range []string{`"invoice_ttl" (line 2)`, `"wallet_grpc_addr" (line 3)`, `"webhook_hmac_secrett" (line 4)`, path} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not mention %s", err, want)
		}
	}
	if strings.Contains(err.Error(), "do-not-log-me") {
		t.Errorf("error %q repeats a value from the config file", err)
	}
	if strings.Contains(err.Error(), "invoice_ttl_minutes") {
		t.Errorf("error %q reports a known key as unknown", err)
	}

	// A table the gateway does not have is refused too.
	path = writeTempConfig(t, "[ootle]\naccount = \"shop\"\n")
	if _, err := Load(Flags{ConfigFile: path}); err == nil {
		t.Error("Load() with an [ootle] table: error = nil, want an error")
	}

	// Every documented key is accepted.
	path = writeTempConfig(t, `network = "mainnet"
wallet_grpc_address = "wallet:18143"
postgres_dsn = "postgres://file/db"
http_listen_addr = ":8090"
confirmation_depth = 10
invoice_ttl_minutes = 30
payment_settle_grace_minutes = 60
webhook_callback_url = "https://shop.example/hook"
webhook_hmac_secret = "s"
admin_auth_token = "a"
api_auth_token = "b"
ootle_walletd_url = "http://127.0.0.1:5100"
ootle_walletd_api_key = "k"
ootle_account = "shop"
ootle_resource_address = "resource_ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"
ootle_poll_seconds = 15
`)
	if _, err := Load(Flags{ConfigFile: path}); err != nil {
		t.Errorf("Load() with every documented key: error = %v", err)
	}
}

// TestLoad_DefaultConfirmationDepth pins the default the project owner chose.
func TestLoad_DefaultConfirmationDepth(t *testing.T) {
	cfg, err := Load(Flags{PostgresDSN: "postgres://example/db"})
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.ConfirmationDepth != 10 {
		t.Errorf("ConfirmationDepth = %d, want 10", cfg.ConfirmationDepth)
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

func TestLoad_Ootle(t *testing.T) {
	t.Setenv(envPostgresDSN, "postgres://example/db")

	cfg, err := Load(Flags{})
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	if cfg.OotleWalletdURL != "" || cfg.OotleWalletdAPIKey != "" || cfg.OotleAccount != "" {
		t.Errorf("ootle defaults = %q, %q, %q; want all empty (Ootle off by default)", cfg.OotleWalletdURL, cfg.OotleWalletdAPIKey, cfg.OotleAccount)
	}
	if cfg.OotleResourceAddress != DefaultOotleResourceAddress || cfg.OotlePollSeconds != DefaultOotlePollSeconds {
		t.Errorf("ootle defaults: resource %q, poll %d", cfg.OotleResourceAddress, cfg.OotlePollSeconds)
	}

	path := writeTempConfig(t, "ootle_walletd_url = \"http://file:5100\"\nootle_walletd_api_key = \"file-key\"\nootle_account = \"shop\"\nootle_resource_address = \"resource_ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff\"\nootle_poll_seconds = 5\n")
	cfg, err = Load(Flags{ConfigFile: path})
	if err != nil {
		t.Fatalf("Load() with file error = %v", err)
	}
	if cfg.OotleWalletdURL != "http://file:5100" || cfg.OotleWalletdAPIKey != "file-key" || cfg.OotleAccount != "shop" || cfg.OotleResourceAddress != "resource_ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff" || cfg.OotlePollSeconds != 5 {
		t.Errorf("file values not applied: %+v", cfg)
	}

	t.Setenv(envOotleWalletdURL, "http://env:5100")
	t.Setenv(envOotleWalletdAPIKey, "env-key")
	t.Setenv(envOotlePollSeconds, "30")
	cfg, err = Load(Flags{ConfigFile: path})
	if err != nil {
		t.Fatalf("Load() with env error = %v", err)
	}
	if cfg.OotleWalletdURL != "http://env:5100" || cfg.OotleWalletdAPIKey != "env-key" || cfg.OotlePollSeconds != 30 {
		t.Errorf("env should beat file: url %q, key %q, poll %d", cfg.OotleWalletdURL, cfg.OotleWalletdAPIKey, cfg.OotlePollSeconds)
	}
	cfg, err = Load(Flags{ConfigFile: path, OotleWalletdURL: "http://flag:5100"})
	if err != nil || cfg.OotleWalletdURL != "http://flag:5100" {
		t.Errorf("flag should beat env: url %q, error %v", cfg.OotleWalletdURL, err)
	}

	for _, bad := range []string{"0", "-3", "soon"} {
		t.Setenv(envOotlePollSeconds, bad)
		if _, err := Load(Flags{}); err == nil {
			t.Errorf("%s=%q was accepted", envOotlePollSeconds, bad)
		}
	}
}

// The Ootle resource may be set in any spelling the wallet daemon accepts (without
// the "resource_" prefix, or in upper-case hex); Load returns it in the one the
// daemon lists outputs in, which the poller compares every output's resource with.
// Spelled otherwise, it matched no output and every Ootle payment was recorded as
// not counted. Anything that is not a resource address stops the gateway.
func TestLoad_OotleResourceAddressIsCanonical(t *testing.T) {
	t.Setenv(envPostgresDSN, "postgres://example/db")
	key := strings.Repeat("ab", 32)
	canonical := "resource_" + key
	for _, set := range []string{
		canonical,
		key,
		strings.ToUpper(key),
		"resource_" + strings.ToUpper(key),
		"resource_" + strings.Repeat("aB", 32),
	} {
		t.Setenv(envOotleResourceAddress, set)
		cfg, err := Load(Flags{})
		if err != nil {
			t.Errorf("%s=%q: Load() error = %v", envOotleResourceAddress, set, err)
			continue
		}
		if cfg.OotleResourceAddress != canonical {
			t.Errorf("%s=%q: OotleResourceAddress = %q, want %q", envOotleResourceAddress, set, cfg.OotleResourceAddress, canonical)
		}
	}
	for _, bad := range []string{
		"resource_ff",
		"resource_" + key + "00",
		"resource_" + strings.Repeat("zz", 32),
		"RESOURCE_" + key,
		" " + canonical,
		"component_" + key,
	} {
		t.Setenv(envOotleResourceAddress, bad)
		_, err := Load(Flags{})
		if err == nil {
			t.Errorf("%s=%q was accepted", envOotleResourceAddress, bad)
			continue
		}
		if !strings.Contains(err.Error(), envOotleResourceAddress) || !strings.Contains(err.Error(), "is not an Ootle resource address") {
			t.Errorf("%s=%q: error %q does not name the setting and the problem", envOotleResourceAddress, bad, err)
		}
	}
	t.Setenv(envOotleResourceAddress, "")
	path := writeTempConfig(t, "ootle_resource_address = \""+strings.Repeat("01", 32)+"\"\n")
	cfg, err := Load(Flags{ConfigFile: path})
	if err != nil {
		t.Fatalf("config file without the prefix: Load() error = %v", err)
	}
	if cfg.OotleResourceAddress != DefaultOotleResourceAddress {
		t.Errorf("config file without the prefix: resource %q, want %q", cfg.OotleResourceAddress, DefaultOotleResourceAddress)
	}
}

// A malformed Ootle wallet daemon URL stops the gateway at startup with an error
// that does not repeat the URL. It used to be accepted, and every poll then logged
// net/url's error, which quotes the part of the URL after a password's unencoded
// special character: the password.
func TestLoad_OotleWalletdURLMustBeUsable(t *testing.T) {
	const password = "s3cretPW"
	for raw, want := range map[string]string{
		"http://gw:" + password + "/x@127.0.0.1:5100":   "is not a valid URL",
		"http://gw:" + password + "%@127.0.0.1:5100":    "is not a valid URL",
		"http://127.0.0.1:5100/#" + password:            "contains #",
		"http://gw:1/" + password + "@127.0.0.1:5100":   "contains an @ after the host",
		"http://127.0.0.1:5100/?key=" + password:        "must not have a query",
		"http://127.0.0.1:5100/?":                       "must not have a query",
		"127.0.0.1:5100":                                "is not a valid URL",
		"ws://gw:" + password + "@127.0.0.1:5100":       "must be an absolute URL",
		"http://gw:" + password + "@/json_rpc":          "must include a host name",
		"walletd:5100/json_rpc?" + password + "=secret": "must be an absolute URL",
	} {
		t.Run(want, func(t *testing.T) {
			t.Setenv(envOotleWalletdURL, raw)
			_, err := Load(Flags{PostgresDSN: "postgres://example/db"})
			if err == nil {
				t.Fatalf("Load() with %s=%q error = nil, want a startup error", envOotleWalletdURL, raw)
			}
			msg := err.Error()
			if !strings.Contains(msg, envOotleWalletdURL) || !strings.Contains(msg, want) {
				t.Errorf("Load() error = %q, want it to name %s and contain %q", msg, envOotleWalletdURL, want)
			}
			for _, part := range []string{password, "s3cret", "gw:", "5100/"} {
				if strings.Contains(msg, part) {
					t.Errorf("Load() error = %q repeats %q of the URL", msg, part)
				}
			}
		})
	}

	for _, raw := range []string{"http://127.0.0.1:5100", "http://walletd:5100/", "https://ootle.example/rpc", "http://gw:" + password + "@127.0.0.1:5100"} {
		t.Setenv(envOotleWalletdURL, raw)
		cfg, err := Load(Flags{PostgresDSN: "postgres://example/db"})
		if err != nil || cfg.OotleWalletdURL != raw {
			t.Errorf("Load() with %s=%q = %v; want it accepted as is", envOotleWalletdURL, raw, err)
		}
	}
}

// The gateway speaks plain HTTP and relies on a reverse proxy for TLS and for
// keeping /admin and /health private. Its default listen address used to be
// ":8090", every network interface, so a gateway started outside Docker without the
// setting was reachable around the proxy. The default is loopback only; the Docker
// image, where loopback would cut the gateway off from the published port, sets
// every interface of the container itself.
func TestDefaultHTTPListenAddrIsLoopbackOnly(t *testing.T) {
	host, port, err := net.SplitHostPort(DefaultHTTPListenAddr)
	if err != nil {
		t.Fatalf("DefaultHTTPListenAddr %q does not parse: %v", DefaultHTTPListenAddr, err)
	}
	if ip := net.ParseIP(host); ip == nil || !ip.IsLoopback() || port != "8090" {
		t.Errorf("DefaultHTTPListenAddr = %q, want a loopback address on port 8090", DefaultHTTPListenAddr)
	}

	dockerfile, err := os.ReadFile("../../docker/gateway/Dockerfile")
	if err != nil {
		t.Fatalf("read the gateway's Dockerfile: %v", err)
	}
	if !regexp.MustCompile(`(?m)^ENV TARIPAY_HTTP_LISTEN_ADDR=:8090$`).Match(dockerfile) {
		t.Error("docker/gateway/Dockerfile does not set ENV TARIPAY_HTTP_LISTEN_ADDR=:8090: in a container the loopback default cuts the gateway off from its published port")
	}
}
