package sender

import (
	"encoding/base64"
	"fmt"
	"os"
	"strings"

	commonconfig "github.com/prometheus/common/config"

	"promwriter/internal/config"
)

// authHeaderFromConfig resolves the configured auth options into a single
// Authorization header value ("Bearer …" / "Basic …" / custom type).
// File-based credentials are read once per pipeline build (start or reload).
// Returns "" when no auth is configured.
func authHeaderFromConfig(cfg *config.RemoteWriteConfig) (string, error) {
	if cfg == nil {
		return "", nil
	}
	noAuth := len(cfg.BearerToken) == 0 && cfg.BearerTokenFile == "" &&
		cfg.BasicAuth == nil && cfg.Authorization == nil
	if noAuth {
		return "", nil
	}

	if len(cfg.BearerToken) > 0 && cfg.BearerTokenFile != "" {
		return "", fmt.Errorf("at most one of bearer_token & bearer_token_file")
	}
	switch {
	case len(cfg.BearerToken) > 0:
		return "Bearer " + string(cfg.BearerToken), nil

	case cfg.BearerTokenFile != "":
		token, err := readCredentialFile(cfg.BearerTokenFile)
		if err != nil {
			return "", fmt.Errorf("bearer_token_file: %w", err)
		}
		return "Bearer " + token, nil

	case cfg.Authorization != nil:
		return authorizationHeader(cfg.Authorization)

	case cfg.BasicAuth != nil:
		username, err := basicAuthComponent(cfg.BasicAuth.Username, cfg.BasicAuth.UsernameFile)
		if err != nil {
			return "", fmt.Errorf("basic_auth username: %w", err)
		}
		password, err := basicAuthComponent(string(cfg.BasicAuth.Password), cfg.BasicAuth.PasswordFile)
		if err != nil {
			return "", fmt.Errorf("basic_auth password: %w", err)
		}
		token := base64.StdEncoding.EncodeToString([]byte(username + ":" + password))
		return "Basic " + token, nil
	}
	return "", nil
}

func authorizationHeader(a *commonconfig.Authorization) (string, error) {
	if len(a.Credentials) > 0 && a.CredentialsFile != "" {
		return "", fmt.Errorf("at most one of authorization credentials & credentials_file")
	}
	typ := strings.TrimSpace(a.Type)
	if typ == "" {
		typ = "Bearer"
	}
	var cred string
	switch {
	case len(a.Credentials) > 0:
		cred = string(a.Credentials)
	case a.CredentialsFile != "":
		var err error
		cred, err = readCredentialFile(a.CredentialsFile)
		if err != nil {
			return "", fmt.Errorf("authorization credentials_file: %w", err)
		}
	default:
		return "", fmt.Errorf("authorization requires credentials or credentials_file")
	}
	return typ + " " + cred, nil
}

// basicAuthComponent resolves a username/password from either the inline
// value or a file (at most one may be set; config validation enforces this).
func basicAuthComponent(inline, file string) (string, error) {
	switch {
	case file != "":
		return readCredentialFile(file)
	case inline != "":
		return inline, nil
	}
	return "", nil
}

// readCredentialFile reads a credential file and trims surrounding
// whitespace (files typically end with a newline).
func readCredentialFile(path string) (string, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(b)), nil
}

// receiverHeaders resolves the per-request header map for the remote write
// receiver: the configured headers plus the resolved Authorization header
// (if any). The sender shards, the clock monitor's probes, and the clock
// lane all derive their requests from it. Credential files are read once
// per call (pipeline build).
func receiverHeaders(cfg *config.RemoteWriteConfig) (map[string]string, error) {
	authHeader, err := authHeaderFromConfig(cfg)
	if err != nil {
		return nil, fmt.Errorf("remote_write auth: %w", err)
	}
	if authHeader == "" {
		return cfg.Headers, nil
	}
	headers := make(map[string]string, len(cfg.Headers)+1)
	for k, v := range cfg.Headers {
		headers[k] = v
	}
	headers["Authorization"] = authHeader
	return headers, nil
}
