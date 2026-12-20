//go:build unix

package config

import (
	"encoding/hex"
	"encoding/json"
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
	if _, err := CreatePrivate(path, append(raw, '\n')); err != nil {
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
	if _, err := CreatePrivate(filepath.Join(dir, "default.token"), []byte("local-secret\n")); err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for range 2 {
		got, err := CreateUniqueToken(dir, "default", "config.json", "new-secret")
		if err != nil {
			t.Fatal(err)
		}
		suffix := strings.TrimSuffix(strings.TrimPrefix(got, "default-"), ".token")
		if _, errHex := hex.DecodeString(suffix); errHex != nil || len(suffix) != 16 || got != "default-"+suffix+".token" || seen[got] {
			t.Fatalf("unexpected token filename %q", got)
		}
		seen[got] = true
		created, err := ReadPrivate(filepath.Join(dir, got))
		if err != nil || string(created) != "new-secret\n" {
			t.Fatalf("created token unexpected: %q, %v", created, err)
		}
	}
	orig, err := ReadPrivate(filepath.Join(dir, "default.token"))
	if err != nil || string(orig) != "local-secret\n" {
		t.Fatalf("existing default.token modified: %q, %v", orig, err)
	}
}
