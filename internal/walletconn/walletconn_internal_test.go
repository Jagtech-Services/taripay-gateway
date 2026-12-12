package walletconn

import (
	"context"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"google.golang.org/grpc/credentials"

	"github.com/Jagtech-Services/taripay-gateway/internal/config"
)

// TestBasicAuth_PrintsRedacted: the per-call credentials never print, whatever the
// verb and however they are held: neither the password nor the encoded header that
// carries it. They are still sent on calls.
func TestBasicAuth_PrintsRedacted(t *testing.T) {
	const username, password = "taripay", "wallet-grpc-password-0123456789abcdef"
	auth := newBasicAuth(username, password)
	header := base64.StdEncoding.EncodeToString([]byte(username + ":" + password))
	var asCredentials credentials.PerRPCCredentials = auth
	inStruct := struct{ Credentials credentials.PerRPCCredentials }{asCredentials}

	leaks := func(s string) bool {
		for _, secret := range []string{password, header} {
			if strings.Contains(s, secret) || strings.Contains(s, hex.EncodeToString([]byte(secret))) {
				return true
			}
		}
		return false
	}
	for _, verb := range []string{"%v", "%+v", "%#v", "%s", "%q", "%x", "%X", "%d", "%t", "%10.3v"} {
		for name, value := range map[string]any{"value": auth, "pointer": &auth, "PerRPCCredentials": asCredentials, "struct field": inStruct} {
			if got := fmt.Sprintf(verb, value); leaks(got) {
				t.Errorf("%s formatted with %s prints the credentials: %q", name, verb, got)
			}
		}
	}
	for name, got := range map[string]string{"String": auth.String(), "GoString": auth.GoString(), "Sprint": fmt.Sprint(auth)} {
		if leaks(got) || !strings.Contains(got, "redacted") {
			t.Errorf("%s() = %q, want it redacted", name, got)
		}
	}

	md, err := auth.GetRequestMetadata(context.Background())
	if err != nil || md["authorization"] != "Basic "+header {
		t.Error("GetRequestMetadata() does not carry the Basic credentials")
	}
}

// TestSettingNames_AreTheGatewaySettings: each setting the error messages tell the
// operator to check is named "environment variable (config file key)", and both
// halves set the gateway setting it is named for. A misspelled key or variable in
// a message would send the operator to a setting that does not exist.
func TestSettingNames_AreTheGatewaySettings(t *testing.T) {
	settings := []struct {
		name, value string
		got         func(*config.Config) string
	}{
		{usernameSetting, "taripay", func(c *config.Config) string { return c.WalletGRPCUsername }},
		{passwordSetting, "wallet-grpc-password-0123456789abcdef", func(c *config.Config) string { return c.WalletGRPCPassword }},
		{caFileSetting, "/etc/taripay/wallet_ca.pem", func(c *config.Config) string { return c.WalletGRPCTLSCAFile }},
		{serverNameSetting, "localhost", func(c *config.Config) string { return c.WalletGRPCTLSServerName }},
	}
	split := func(t *testing.T, name string) (env, key string) {
		t.Helper()
		env, rest, ok := strings.Cut(name, " (")
		key, closed := strings.CutSuffix(rest, ")")
		if !ok || !closed || env == "" || key == "" || strings.ContainsAny(env+key, " ()") {
			t.Fatalf("setting %q is not in the form \"ENV_VAR (config_file_key)\"", name)
		}
		return env, key
	}
	check := func(t *testing.T, cfg *config.Config, how string) {
		t.Helper()
		for _, s := range settings {
			if s.got(cfg) != s.value {
				t.Errorf("the %s named in %q does not set that setting", how, s.name)
			}
		}
	}

	t.Run("config file keys", func(t *testing.T) {
		var file strings.Builder
		file.WriteString("postgres_dsn = \"postgres://example/db\"\n")
		for _, s := range settings {
			env, key := split(t, s.name)
			t.Setenv(env, "") // so only the file sets it
			fmt.Fprintf(&file, "%s = %q\n", key, s.value)
		}
		path := filepath.Join(t.TempDir(), "config.toml")
		if err := os.WriteFile(path, []byte(file.String()), 0o600); err != nil {
			t.Fatalf("write config file: %v", err)
		}
		cfg, err := config.Load(config.Flags{ConfigFile: path})
		if err != nil {
			t.Fatalf("config.Load() with the keys the messages name: %v", err)
		}
		check(t, cfg, "config file key")
	})

	t.Run("environment variables", func(t *testing.T) {
		t.Setenv("TARIPAY_POSTGRES_DSN", "postgres://example/db")
		for _, s := range settings {
			env, _ := split(t, s.name)
			t.Setenv(env, s.value)
		}
		cfg, err := config.Load(config.Flags{})
		if err != nil {
			t.Fatalf("config.Load() with the environment variables the messages name: %v", err)
		}
		check(t, cfg, "environment variable")
	})
}
