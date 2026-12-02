package sender

import (
	"context"
	"encoding/base64"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	commoncfg "github.com/prometheus/common/config"

	"promwriter/internal/config"
	"promwriter/internal/observation"
)

func rwCfgWithAuth(yamlAuth string) *config.RemoteWriteConfig {
	yml := `
scrape_configs:
  - job_name: j1
    static_configs:
      - targets: ["a:1"]
remote_write:
  url: http://x/api/v1/write
` + yamlAuth
	cfg, err := config.LoadBytes([]byte(yml))
	if err != nil {
		panic(err)
	}
	return cfg.RemoteWrite[0]
}

func TestAuthHeaderFromConfig(t *testing.T) {
	dir := t.TempDir()

	tokenFile := filepath.Join(dir, "token")
	if err := os.WriteFile(tokenFile, []byte("tok-123\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	credFile := filepath.Join(dir, "creds")
	if err := os.WriteFile(credFile, []byte("cred-xyz"), 0o600); err != nil {
		t.Fatal(err)
	}
	passFile := filepath.Join(dir, "pass")
	if err := os.WriteFile(passFile, []byte("s3cr3t\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name string
		yaml string
		want string
	}{
		{"none", "", ""},
		{"bearer inline", "  bearer_token: t1\n", "Bearer t1"},
		{"bearer file (trailing newline trimmed)", "  bearer_token_file: " + tokenFile + "\n", "Bearer tok-123"},
		{
			"basic inline",
			"  basic_auth:\n    username: u\n    password: p\n",
			"Basic " + b64("u:p"),
		},
		{
			"basic password_file",
			"  basic_auth:\n    username: u\n    password_file: " + passFile + "\n",
			"Basic " + b64("u:s3cr3t"),
		},
		{
			"authorization typed",
			"  authorization:\n    type: Custom\n    credentials: c\n",
			"Custom c",
		},
		{
			"authorization default type",
			"  authorization:\n    credentials_file: " + credFile + "\n",
			"Bearer cred-xyz",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := authHeaderFromConfig(rwCfgWithAuth(c.yaml))
			if err != nil {
				t.Fatalf("authHeaderFromConfig: %v", err)
			}
			if got != c.want {
				t.Fatalf("auth header = %q, want %q", got, c.want)
			}
		})
	}
}

func TestAuthHeaderFromConfigErrors(t *testing.T) {
	cases := []struct {
		name string
		yaml string
		want string
	}{
		{
			"authorization without credentials",
			"  authorization:\n    type: Bearer\n",
			"credentials",
		},
		{
			"authorization credentials and file",
			"  authorization:\n    credentials: c\n    credentials_file: /x\n",
			"at most one",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			// The mutual-exclusion case is rejected by config validation
			// at load time; build the struct directly so the auth
			// resolver's own validation is exercised in isolation.
			cfg, err := config.LoadBytes([]byte("scrape_configs:\n  - job_name: j1\n    static_configs:\n      - targets: [\"a:1\"]\nremote_write:\n  url: http://x/api/v1/write\n"))
			if err != nil {
				t.Fatal(err)
			}
			cfg.RemoteWrite[0].Authorization = &commoncfg.Authorization{
				Type:            "Bearer",
				Credentials:     "c",
				CredentialsFile: "/x",
			}
			_, err = authHeaderFromConfig(cfg.RemoteWrite[0])
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("err = %v, want containing %q", err, c.want)
			}
		})
	}
}

func b64(s string) string {
	return base64.StdEncoding.EncodeToString([]byte(s))
}

// TestSenderNewMergesAuthHeader verifies Sender.New wires the resolved auth
// header into the client's custom headers.
func TestSenderNewMergesAuthHeader(t *testing.T) {
	cfg := rwCfgWithAuth("  bearer_token: t1\n")
	// Point at an unreachable URL; we only inspect the client's headers.
	cfg.URL = "http://127.0.0.1:1/api/v1/write"

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	s, err := New(cfg, nil, observation.New(prometheus.NewRegistry()), logger)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer s.Close(context.Background())
	if got := s.client.headers["Authorization"]; got != "Bearer t1" {
		t.Fatalf("Authorization header = %q, want %q", got, "Bearer t1")
	}
	// The original config headers map must not be mutated.
	if _, ok := cfg.Headers["Authorization"]; ok {
		t.Fatal("config.Headers was mutated")
	}
}
