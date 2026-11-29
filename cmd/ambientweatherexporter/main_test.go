package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestReadSecretOrEnv(t *testing.T) {
	dir := t.TempDir()
	tokenFile := filepath.Join(dir, "token")
	if err := os.WriteFile(tokenFile, []byte("  my-bearer-token \n"), 0o600); err != nil {
		t.Fatalf("WriteFile token: %v", err)
	}
	passFile := filepath.Join(dir, "password")
	if err := os.WriteFile(passFile, []byte(" p@ss with spaces \r\n"), 0o600); err != nil {
		t.Fatalf("WriteFile password: %v", err)
	}

	t.Setenv("VM_AUTH_TOKEN", "env-token")
	t.Setenv("VM_AUTH_TOKEN_FILE", tokenFile)
	gotToken, err := readSecretOrEnv("VM_AUTH_TOKEN", "VM_AUTH_TOKEN_FILE", true)
	if err != nil {
		t.Fatalf("readSecretOrEnv token file: %v", err)
	}
	if gotToken != "my-bearer-token" {
		t.Errorf("gotToken = %q, want %q", gotToken, "my-bearer-token")
	}

	t.Setenv("VM_PASSWORD", "env-pass")
	t.Setenv("VM_PASSWORD_FILE", passFile)
	gotPass, err := readSecretOrEnv("VM_PASSWORD", "VM_PASSWORD_FILE", false)
	if err != nil {
		t.Fatalf("readSecretOrEnv password file: %v", err)
	}
	if gotPass != " p@ss with spaces " {
		t.Errorf("gotPass = %q, want %q", gotPass, " p@ss with spaces ")
	}

	t.Setenv("VM_AUTH_TOKEN_FILE", "")
	gotEnvToken, err := readSecretOrEnv("VM_AUTH_TOKEN", "VM_AUTH_TOKEN_FILE", true)
	if err != nil {
		t.Fatalf("readSecretOrEnv env fallback: %v", err)
	}
	if gotEnvToken != "env-token" {
		t.Errorf("gotEnvToken = %q, want %q", gotEnvToken, "env-token")
	}

	t.Setenv("VM_AUTH_TOKEN_FILE", filepath.Join(dir, "missing"))
	if _, err := readSecretOrEnv("VM_AUTH_TOKEN", "VM_AUTH_TOKEN_FILE", true); err == nil {
		t.Error("expected error for missing secret file")
	}
}
