package config

import (
	"math"
	"reflect"
	"regexp"
	"strings"
	"testing"
)

func TestUnknownEnvVars(t *testing.T) {
	environ := []string{
		"PATH=/usr/bin",
		"HOME=/home/taripay",
		"TARIPAY_POSTGRES_DSN=postgres://u:p@h/db",
		"TARIPAY_NETWORK=mainnet",
		"TARIPAY_INVOICE_TTL=60",              // misspelled TARIPAY_INVOICE_TTL_MINUTES
		"TARIPAY_WALLET_GRPC_ADDRESS=w:18143", // misspelled TARIPAY_WALLET_GRPC_ADDR
		"TARIPAY_HEALTHCHECK_URL=http://127.0.0.1:8090/health",
		"TARIPAY_TEST_POSTGRES_DSN=postgres://test",
		"TARIPAY_INVOICE_TTL=61", // a repeat is reported once
		"NOT_TARIPAY_THING=1",
	}
	got := UnknownEnvVars(environ)
	want := []string{"TARIPAY_INVOICE_TTL", "TARIPAY_WALLET_GRPC_ADDRESS"}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("UnknownEnvVars() = %v, want %v", got, want)
	}

	// Every variable Load reads is known.
	var all []string
	for name := range knownEnvVars() {
		all = append(all, name+"=x")
	}
	if got := UnknownEnvVars(all); len(got) != 0 {
		t.Errorf("known variables reported as unknown: %v", got)
	}
}

func TestSummary_ShowsSecretsOnlyAsSetOrUnset(t *testing.T) {
	const (
		dsn        = "postgres://taripay:dsn-password@db:5432/taripay"
		hmacSecret = "hmac-secret-value-0123456789abcdef"
		adminToken = "admin-token-value-0123456789abcdef"
		ootleKey   = "ootle-api-key-value"
	)
	cfg := &Config{
		ConfigFile:                "/etc/taripay/config.toml",
		Network:                   "mainnet",
		WalletGRPCAddress:         "wallet:18143",
		PostgresDSN:               dsn,
		HTTPListenAddr:            ":8090",
		ConfirmationDepth:         10,
		InvoiceTTLMinutes:         30,
		PaymentSettleGraceMinutes: 60,
		WebhookCallbackURL:        "https://hook-user:hook-password@shop.example/taripay?wc-api=taripay&key=query-secret#frag-secret",
		WebhookHMACSecret:         hmacSecret,
		AdminAuthToken:            adminToken,
		OotleWalletdURL:           "http://127.0.0.1:5100",
		OotleWalletdAPIKey:        ootleKey,
		OotleResourceAddress:      DefaultOotleResourceAddress,
		OotlePollSeconds:          15,
	}
	got := cfg.Summary()

	for _, secret := range []string{dsn, "dsn-password", hmacSecret, adminToken, ootleKey, "hook-password", "query-secret", "frag-secret"} {
		if strings.Contains(got, secret) {
			t.Errorf("Summary() reveals %q: %s", secret, got)
		}
	}
	for _, want := range []string{
		`config_file="/etc/taripay/config.toml"`,
		"network=mainnet",
		`wallet_grpc_address="wallet:18143"`,
		"postgres_dsn=set",
		"confirmation_depth=10",
		"invoice_ttl_minutes=30",
		"payment_settle_grace_minutes=60",
		`webhook_callback_url="https://hook-user:xxxxx@shop.example/taripay?key=xxxxx&wc-api=xxxxx"`,
		"webhook_hmac_secret=set",
		"admin_auth_token=set",
		"api_auth_token=unset",
		`ootle_walletd_url="http://127.0.0.1:5100"`,
		"ootle_walletd_api_key=set",
		`ootle_account=""`,
		"ootle_poll_seconds=15",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("Summary() lacks %q: %s", want, got)
		}
	}
	if strings.Contains(got, "\n") {
		t.Errorf("Summary() spans several lines: %q", got)
	}
}

func TestWarnings_ShortSecrets(t *testing.T) {
	long := strings.Repeat("k", MinSecretLength)
	cfg := &Config{ConfirmationDepth: 1, PaymentSettleGraceMinutes: 60, AdminAuthToken: long, APIAuthToken: long, WebhookHMACSecret: long}
	if got := cfg.Warnings(); len(got) != 0 {
		t.Errorf("Warnings() with %d-character secrets = %q, want none", MinSecretLength, got)
	}

	// Unset secrets are reported elsewhere (features are disabled), not as weak.
	cfg = &Config{ConfirmationDepth: 1, PaymentSettleGraceMinutes: 60}
	if got := cfg.Warnings(); len(got) != 0 {
		t.Errorf("Warnings() with no secrets = %q, want none", got)
	}

	short := strings.Repeat("s", MinSecretLength-1)
	cfg = &Config{ConfirmationDepth: 1, PaymentSettleGraceMinutes: 60, AdminAuthToken: short, APIAuthToken: short, WebhookHMACSecret: short}
	got := cfg.Warnings()
	if len(got) != 3 {
		t.Fatalf("Warnings() = %q, want one per short secret", got)
	}
	for i, env := range []string{envAdminAuthToken, envAPIAuthToken, envWebhookHMACSecret} {
		if !strings.Contains(got[i], env) || !strings.Contains(got[i], "INSECURE") {
			t.Errorf("warning %d = %q, want it to name %s loudly", i, got[i], env)
		}
		if strings.Contains(got[i], short) {
			t.Errorf("warning %d reveals the secret: %q", i, got[i])
		}
	}
}

func TestWarnings_SettleGraceTooShortForDepth(t *testing.T) {
	for _, tc := range []struct {
		depth, grace int
		warn         bool
	}{
		{DefaultConfirmationDepth, DefaultPaymentSettleGraceMinutes, false}, // 10 blocks need 30 minutes
		{20, 60, false}, // 20 blocks need 60 minutes
		{21, 60, true},
		{30, 60, true}, // about an hour of blocks at the target time
		{1, 0, true},   // no grace at all
		{5, 15, false},
		// A depth whose minutes would overflow saturates instead of wrapping to
		// a negative figure that even the longest grace period would "cover".
		{math.MaxInt, 153722867, true},
		{math.MaxInt / 2, 153722867, true},
	} {
		cfg := &Config{ConfirmationDepth: tc.depth, PaymentSettleGraceMinutes: tc.grace}
		got := cfg.Warnings()
		if (len(got) > 0) != tc.warn {
			t.Errorf("depth %d, grace %d: Warnings() = %q, want a warning: %v", tc.depth, tc.grace, got, tc.warn)
			continue
		}
		if tc.warn && !strings.Contains(got[0], envSettleGraceMinutes) {
			t.Errorf("depth %d, grace %d: warning %q does not say what to change", tc.depth, tc.grace, got[0])
		}
		if tc.warn && regexp.MustCompile(`-[0-9]`).MatchString(got[0]) {
			t.Errorf("depth %d, grace %d: warning %q contains a negative figure", tc.depth, tc.grace, got[0])
		}
	}
}

func TestRedactURL(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		{"", ""},
		{"http://127.0.0.1:5100", "http://127.0.0.1:5100"},
		{"https://u:p@shop.example/hook", "https://u:xxxxx@shop.example/hook"},
		{"https://shop.example/hook?token=abc", "https://shop.example/hook?token=xxxxx"},
		{"https://shop.example/hook#abc", "https://shop.example/hook"},
		// Never echoed when it cannot be parsed.
		{"http://[::1:secret", "(unparseable URL)"},
	} {
		if got := redactURL(tc.in); got != tc.want {
			t.Errorf("redactURL(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}
