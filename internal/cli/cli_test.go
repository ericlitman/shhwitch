package cli

import (
	"flag"
	"io"
	"maps"
	"slices"
	"testing"
)

func TestListFlag(t *testing.T) {
	for _, tc := range []struct {
		name    string
		inputs  []string
		want    []string
		wantErr bool
	}{
		{"single", []string{"codex"}, []string{"codex"}, false},
		{"comma", []string{"codex, claudeAgent"}, []string{"codex", "claudeAgent"}, false},
		{"repeated", []string{"codex", "claudeAgent,codex"}, []string{"codex", "claudeAgent"}, false},
		{"empty", []string{""}, nil, true},
		{"whitespace", []string{"   "}, nil, true},
		{"double-comma", []string{"a,,b"}, nil, true},
		{"trailing-comma", []string{"a, "}, nil, true},
		{"leading-comma", []string{",a"}, nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var f listFlag
			var err error
			for _, in := range tc.inputs {
				if err = f.Set(in); err != nil {
					break
				}
			}
			if (err != nil) != tc.wantErr {
				t.Fatalf("err = %v, wantErr = %t", err, tc.wantErr)
			}
			if !tc.wantErr && !slices.Equal(f.values, tc.want) {
				t.Fatalf("values = %v, want %v", f.values, tc.want)
			}
		})
	}
}

func TestEmailPinsFlag(t *testing.T) {
	for _, tc := range []struct {
		name    string
		inputs  []string
		want    map[string]string
		wantErr bool
	}{
		{"single", []string{"Work=a@example.org"}, map[string]string{"Work": "a@example.org"}, false},
		{"trimmed-case-preserved", []string{" Work = a@example.org ", "work=b@example.org"}, map[string]string{"Work": "a@example.org", "work": "b@example.org"}, false},
		{"idempotent-duplicate", []string{"work=a@example.org", "work=A@EXAMPLE.ORG"}, map[string]string{"work": "A@EXAMPLE.ORG"}, false},
		{"conflicting-duplicate", []string{"work=a@example.org", "work=b@example.org"}, nil, true},
		{"missing-equals", []string{"work"}, nil, true},
		{"empty-key", []string{"=a@example.org"}, nil, true},
		{"empty-value", []string{"work="}, nil, true},
		{"whitespace-value", []string{"work=   "}, nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var f emailPinsFlag
			var err error
			for _, in := range tc.inputs {
				if err = f.Set(in); err != nil {
					break
				}
			}
			if (err != nil) != tc.wantErr {
				t.Fatalf("err = %v, wantErr = %t", err, tc.wantErr)
			}
			if !tc.wantErr && !maps.Equal(f.values, tc.want) {
				t.Fatalf("values = %v, want %v", f.values, tc.want)
			}
		})
	}
}

func TestParseFlags(t *testing.T) {
	for _, tc := range []struct {
		name     string
		args     []string
		wantPos  []string
		wantBase string
		wantDry  bool
		wantErr  bool
	}{
		{"name-before-flags", []string{"local", "--base-url", "http://127.0.0.1:3773", "--dry-run"}, []string{"local"}, "http://127.0.0.1:3773", true, false},
		{"flags-before-name", []string{"--base-url=http://127.0.0.1:3773", "--dry-run", "local"}, []string{"local"}, "http://127.0.0.1:3773", true, false},
		{"dash-name-after-terminator", []string{"--base-url", "http://127.0.0.1:3773", "--", "-weird"}, []string{"-weird"}, "http://127.0.0.1:3773", false, false},
		{"terminator-value-as-flag-arg", []string{"--base-url", "--", "local", "--dry-run"}, []string{"local"}, "--", true, false},
		{"unknown-flag", []string{"local", "--unknown", "x"}, nil, "", false, true},
		{"missing-value", []string{"--base-url"}, nil, "", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs := flag.NewFlagSet("test", flag.ContinueOnError)
			fs.SetOutput(io.Discard)
			var base string
			var dry bool
			fs.StringVar(&base, "base-url", "", "")
			fs.BoolVar(&dry, "dry-run", false, "")
			pos, err := parseFlags(fs, tc.args)
			if (err != nil) != tc.wantErr {
				t.Fatalf("err = %v, wantErr = %t", err, tc.wantErr)
			}
			if tc.wantErr {
				return
			}
			if !slices.Equal(pos, tc.wantPos) || base != tc.wantBase || dry != tc.wantDry {
				t.Fatalf("got pos=%v base=%q dry=%t; want pos=%v base=%q dry=%t", pos, base, dry, tc.wantPos, tc.wantBase, tc.wantDry)
			}
		})
	}
}

func TestFormatPercent(t *testing.T) {
	for _, tc := range []struct {
		name string
		in   float64
		want string
	}{
		{"zero", 0, "0%"},
		{"rounded-up", 2.27731466, "2.3%"},
		{"integer", 42, "42%"},
		{"rounded-down", 73.92208278, "73.9%"},
		{"near-hundred-below", 99.94, "99.9%"},
		{"near-hundred-clamped", 99.96, "<100%"},
		{"hundred", 100, "100%"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := formatPercent(tc.in); got != tc.want {
				t.Fatalf("formatPercent(%v) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}
