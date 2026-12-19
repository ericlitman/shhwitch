//go:build unix

package config

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestValidNewHostName(t *testing.T) {
	for _, tc := range []struct {
		name string
		want bool
	}{
		{"local", true},
		{"studio-2", true},
		{"host_1.prod", true},
		{"-dash", true},
		{"", false},
		{".", false},
		{"..", false},
		{".hidden", false},
		{"a b", false},
		{"a\tb", false},
		{"a\u00a0b", false},
		{"a/b", false},
		{`a\b`, false},
		{"a@b", false},
		{"a:b", false},
		{"a\rb", false},
		{"a\nb", false},
	} {
		if got := ValidNewHostName(tc.name); got != tc.want {
			t.Errorf("ValidNewHostName(%q) = %t, want %t", tc.name, got, tc.want)
		}
	}
}

func TestOmitzeroRoundTrip(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "cfg")
	if err := EnsurePrivateDir(dir); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "config.json")
	input := Config{
		Version: 1,
		Hosts: []Host{
			{
				Name:                  "empty-filters",
				BaseURL:               "http://127.0.0.1:3773",
				TokenFile:             "empty.token",
				Drivers:               []string{},
				IncludeInstances:      []string{},
				ExcludeInstances:      []string{},
				AllowMeteredInstances: []string{},
			},
			{
				Name:      "nil-filters",
				BaseURL:   "http://127.0.0.1:3773",
				TokenFile: "nil.token",
			},
		},
	}
	raw, err := json.MarshalIndent(input, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := CreatePrivate(path, append(raw, '\n')); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if loaded.HealthAddr != "" || loaded.StateDir != "" {
		t.Fatalf("LoadFile filled defaults: %+v", loaded)
	}
	reencoded, err := json.Marshal(loaded)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := WriteAtomic(path, append(reencoded, '\n')); err != nil {
		t.Fatal(err)
	}
	again, err := LoadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	h0 := again.Hosts[0]
	if h0.Drivers == nil || len(h0.Drivers) != 0 || h0.IncludeInstances == nil || len(h0.IncludeInstances) != 0 || h0.ExcludeInstances == nil || len(h0.ExcludeInstances) != 0 || h0.AllowMeteredInstances == nil || len(h0.AllowMeteredInstances) != 0 {
		t.Fatalf("empty slices lost across round-trip: %+v", h0)
	}
	h1 := again.Hosts[1]
	if h1.Drivers != nil || h1.IncludeInstances != nil || h1.ExcludeInstances != nil || h1.AllowMeteredInstances != nil {
		t.Fatalf("nil slices became non-nil across round-trip: %+v", h1)
	}
	text := string(reencoded)
	if !strings.Contains(text, `"drivers":[]`) || !strings.Contains(text, `"includeInstances":[]`) {
		t.Fatalf("missing explicit empty arrays in JSON: %s", text)
	}
}

func TestCreateUniqueTokenCollisionAvoidance(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "cfg")
	if err := EnsurePrivateDir(dir); err != nil {
		t.Fatal(err)
	}
	if err := CreatePrivate(filepath.Join(dir, "default.token"), []byte("local-secret\n")); err != nil {
		t.Fatal(err)
	}
	hosts := []Host{{Name: "local", BaseURL: "http://127.0.0.1:3773", TokenFile: "default.token"}}
	refs := ReferencedTokenNames(dir, hosts)
	got, err := CreateUniqueToken(dir, "default", refs, "new-secret")
	if err != nil {
		t.Fatal(err)
	}
	if got == "default.token" || !strings.HasPrefix(got, "default-") || !strings.HasSuffix(got, ".token") {
		t.Fatalf("unexpected token filename %q", got)
	}
	orig, err := ReadPrivate(filepath.Join(dir, "default.token"))
	if err != nil || string(orig) != "local-secret\n" {
		t.Fatalf("existing default.token modified: %q, %v", orig, err)
	}
	created, err := ReadPrivate(filepath.Join(dir, got))
	if err != nil || string(created) != "new-secret\n" {
		t.Fatalf("created token unexpected: %q, %v", created, err)
	}
}

func TestRemoveManagedTokenSafety(t *testing.T) {
	base := t.TempDir()
	dir := filepath.Join(base, "cfg")
	other := filepath.Join(base, "other")
	if err := EnsurePrivateDir(dir); err != nil {
		t.Fatal(err)
	}
	if err := EnsurePrivateDir(other); err != nil {
		t.Fatal(err)
	}

	write := func(p string) {
		t.Helper()
		if err := CreatePrivate(p, []byte("secret\n")); err != nil {
			t.Fatal(err)
		}
	}
	exists := func(p string) bool {
		_, err := os.Lstat(p)
		return err == nil
	}

	unreferenced := filepath.Join(dir, "drop.token")
	write(unreferenced)

	aliasTarget := filepath.Join(dir, "shared.token")
	write(aliasTarget)

	absTarget := filepath.Join(dir, "abs.token")
	write(absTarget)

	symTarget := filepath.Join(dir, "real.token")
	write(symTarget)
	symLink := filepath.Join(dir, "link.token")
	if err := os.Symlink(symTarget, symLink); err != nil {
		t.Fatal(err)
	}

	external := filepath.Join(other, "ext.token")
	write(external)

	remaining := []Host{
		{Name: "a", TokenFile: "./shared.token"},
		{Name: "b", TokenFile: absTarget},
		{Name: "c", TokenFile: "link.token"},
	}

	for _, tc := range []struct {
		tokenFile  string
		checkPath  string
		wantExists bool
	}{
		{"drop.token", unreferenced, false},
		{"shared.token", aliasTarget, true},
		{"abs.token", absTarget, true},
		{"real.token", symTarget, true},
		{"link.token", symLink, true},
		{external, external, true},
		{"../other/ext.token", external, true},
	} {
		RemoveManagedToken(dir, tc.tokenFile, remaining)
		if got := exists(tc.checkPath); got != tc.wantExists {
			t.Errorf("RemoveManagedToken(%q): exists(%s) = %t, want %t", tc.tokenFile, tc.checkPath, got, tc.wantExists)
		}
	}
}
