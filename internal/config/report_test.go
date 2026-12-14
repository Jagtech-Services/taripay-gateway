package config

import (
	"math"
	"reflect"
	"regexp"
	"strings"
	"testing"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle"

	"github.com/Jagtech-Services/taripay-gateway/internal/safeurl"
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
		WebhookCallbackURL:        "https://hook-user:hook-password@shop.example/taripay/path-secret?wc-api=taripay&key=query-secret",
		WebhookHMACSecret:         hmacSecret,
		AdminAuthToken:            adminToken,
		OotleWalletdURL:           "http://127.0.0.1:5100/proxy-secret",
		OotleWalletdAPIKey:        ootleKey,
		OotleResourceAddress:      DefaultOotleResourceAddress,
		OotlePollSeconds:          15,
	}
	got := cfg.Summary()

	for _, secret := range []string{dsn, "dsn-password", hmacSecret, adminToken, ootleKey, "hook-user", "hook-password", "path-secret", "query-secret", "wc-api", "proxy-secret"} {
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
		`webhook_callback_url="https://shop.example (sha256:` + safeurl.Fingerprint(cfg.WebhookCallbackURL) + `)"`,
		"webhook_hmac_secret=set",
		"admin_auth_token=set",
		"api_auth_token=unset",
		`ootle_walletd_url="http://127.0.0.1:5100 (sha256:` + safeurl.Fingerprint(cfg.OotleWalletdURL) + `)"`,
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

// A plain-http callback URL to another machine sends every webhook in clear. That is
// allowed (a store on a trusted private network) but warned about, loudly when the
// URL carries a user name or password. Neither warning repeats the URL's
// credentials, path or query.
func TestWarnings_PlainHTTPWebhookToAnotherMachine(t *testing.T) {
	base := Config{ConfirmationDepth: 1, PaymentSettleGraceMinutes: 60}
	for _, tc := range []struct {
		url      string
		warnings int
		insecure bool
		host     string
	}{
		{"http://shop.example/webhook?key=query-secret", 1, false, "shop.example"},
		{"http://203.0.113.7:8080/path-secret", 1, false, "203.0.113.7"},
		{"http://wordpress/?wc-api=taripay", 1, false, "wordpress"},
		{"http://hook-user:hook-pass@shop.example/path-secret", 2, true, "shop.example"},
		{"http://hook-user@shop.example/", 2, true, "shop.example"},
		// This machine, https, unset or invalid (refused elsewhere): no warning.
		{"http://127.0.0.1:8080/?wc-api=taripay", 0, false, ""},
		{"http://127.0.0.53/webhook", 0, false, ""},
		{"http://[::1]:8080/webhook", 0, false, ""},
		{"http://LocalHost/webhook", 0, false, ""},
		{"http://hook-user:hook-pass@localhost/webhook", 0, false, ""},
		{"https://shop.example/webhook", 0, false, ""},
		{"https://hook-user:hook-pass@shop.example/webhook", 0, false, ""},
		{"", 0, false, ""},
		{"shop.example/webhook", 0, false, ""},
	} {
		cfg := base
		cfg.WebhookCallbackURL = tc.url
		got := cfg.Warnings()
		if len(got) != tc.warnings {
			t.Errorf("%q: Warnings() = %q, want %d warning(s)", tc.url, got, tc.warnings)
			continue
		}
		if tc.warnings == 0 {
			continue
		}
		if strings.HasPrefix(got[0], "INSECURE: ") != tc.insecure {
			t.Errorf("%q: first warning %q, want INSECURE: %v", tc.url, got[0], tc.insecure)
		}
		for _, w := range got {
			if !strings.Contains(w, envWebhookCallbackURL) || !strings.Contains(w, `"`+tc.host+`"`) || !strings.Contains(w, "https://") {
				t.Errorf("%q: warning %q, want it to name %s, the host %q and https://", tc.url, w, envWebhookCallbackURL, tc.host)
			}
			for _, secret := range []string{"hook-user", "hook-pass", "path-secret", "query-secret", "wc-api", "8080"} {
				if strings.Contains(w, secret) {
					t.Errorf("%q: warning %q repeats %q", tc.url, w, secret)
				}
			}
		}
	}
}

// With Ootle on, a missing API key means the daemon in use must run with
// authentication "none", which gives anyone who can reach it full control of the
// account; and a plain-http URL to another machine sends the key in clear. Both are
// INSECURE. A single-label host (a container on the gateway's Docker network) and
// this machine are not warned about for the transport.
func TestWarnings_OotleWalletd(t *testing.T) {
	base := Config{ConfirmationDepth: 1, PaymentSettleGraceMinutes: 60}
	for _, tc := range []struct {
		url, key  string
		noKey     bool
		transport string // the host the transport warning names, if any
	}{
		{"", "", false, ""}, // Ootle off
		{"http://127.0.0.1:5100", "k", false, ""},
		{"http://localhost:5100", "k", false, ""},
		{"http://[::1]:5100", "k", false, ""},
		{"http://walletd:5100", "k", false, ""},
		{"http://walletd.:5100", "k", false, ""},
		{"https://ootle.example/rpc", "k", false, ""},
		{"http://walletd:5100", "", true, ""},
		{"http://10.0.0.5:5100/proxy-secret", "k", false, "10.0.0.5"},
		{"http://[fd00::5]:5100", "k", false, "fd00::5"},
		{"http://ootle.internal.example:5100", "k", false, "ootle.internal.example"},
		{"http://gw:pw-secret@ootle.example:5100", "", true, "ootle.example"},
	} {
		cfg := base
		cfg.OotleWalletdURL, cfg.OotleWalletdAPIKey = tc.url, tc.key
		got := cfg.Warnings()
		want := 0
		if tc.noKey {
			want++
		}
		if tc.transport != "" {
			want++
		}
		if len(got) != want {
			t.Errorf("%q, key %q: Warnings() = %q, want %d warning(s)", tc.url, tc.key, got, want)
			continue
		}
		for _, w := range got {
			if !strings.HasPrefix(w, "INSECURE: ") {
				t.Errorf("%q: warning %q, want INSECURE", tc.url, w)
			}
			for _, secret := range []string{"proxy-secret", "pw-secret", "gw:"} {
				if strings.Contains(w, secret) {
					t.Errorf("%q: warning %q repeats %q", tc.url, w, secret)
				}
			}
		}
		if tc.noKey && !strings.Contains(got[0], envOotleWalletdAPIKey) {
			t.Errorf("%q: warning %q, want it to name %s", tc.url, got[0], envOotleWalletdAPIKey)
		}
		if tc.transport != "" && !strings.Contains(got[len(got)-1], `"`+tc.transport+`"`) {
			t.Errorf("%q: warning %q, want it to name the host %q", tc.url, got[len(got)-1], tc.transport)
		}
	}
}

// The outputs of a resource other than native Tari can be frozen, and may be
// burnt, by its owner or whoever its rules allow, so the gateway warns once at
// startup that payments in it can be frozen or burnt after they were counted (and
// are then logged as PAYMENT COUNTED BEFORE THIS CHECK), or (with indexer_trust
// "verify") counted when they should not be. A payment cannot be recalled (recall
// reaches vaults only), and the warning does not say a frozen payment goes
// unreported. Native Tari, however spelled, and Ootle turned off draw no warning.
func TestWarnings_OotleResourceAPayerMayFreeze(t *testing.T) {
	other := "resource_" + strings.Repeat("ab", 32)
	for _, tc := range []struct {
		name, url, resource string
		warn                bool
	}{
		{"native Tari", "http://walletd:5100", ootle.NativeTariResourceAddress, false},
		{"native Tari, no prefix, upper case", "http://walletd:5100", strings.Repeat("01", 32), false},
		{"unset (native Tari)", "http://walletd:5100", "", false},
		{"another resource", "http://walletd:5100", other, true},
		{"another resource, Ootle off", "", other, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := Config{ConfirmationDepth: 1, PaymentSettleGraceMinutes: 60, OotleWalletdURL: tc.url, OotleWalletdAPIKey: "k", OotleResourceAddress: tc.resource}
			got := cfg.Warnings()
			if !tc.warn {
				if len(got) != 0 {
					t.Errorf("Warnings() = %q, want none", got)
				}
				return
			}
			if len(got) != 1 {
				t.Fatalf("Warnings() = %q, want one", got)
			}
			for _, want := range []string{other, envOotleResourceAddress, "freeze", "burn", "PAYMENT COUNTED BEFORE THIS CHECK", `indexer_trust "verify"`, "Wallet daemon indexer trust"} {
				if !strings.Contains(got[0], want) {
					t.Errorf("warning %q does not mention %q", got[0], want)
				}
			}
			for _, wrong := range []string{"recall", "not reported"} {
				if strings.Contains(got[0], wrong) {
					t.Errorf("warning %q says %q", got[0], wrong)
				}
			}
		})
	}
}
