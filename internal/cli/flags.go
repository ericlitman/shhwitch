package cli

import (
	"flag"
	"fmt"
	"slices"
	"strings"
)

type listFlag struct {
	values []string
}

func (f *listFlag) String() string { return strings.Join(f.values, ",") }

func (f *listFlag) Set(raw string) error {
	var parsed []string
	for part := range strings.SplitSeq(raw, ",") {
		item := strings.TrimSpace(part)
		if item == "" {
			return fmt.Errorf("empty entry in %q", raw)
		}
		parsed = append(parsed, item)
	}
	for _, item := range parsed {
		if !slices.Contains(f.values, item) {
			f.values = append(f.values, item)
		}
	}
	return nil
}

type emailPinsFlag struct {
	values map[string]string
}

func (f *emailPinsFlag) String() string { return "" }

func (f *emailPinsFlag) Set(raw string) error {
	key, email, found := strings.Cut(raw, "=")
	key, email = strings.TrimSpace(key), strings.TrimSpace(email)
	if !found || key == "" || email == "" {
		return fmt.Errorf("expected instanceId=email, got %q", raw)
	}
	if f.values == nil {
		f.values = map[string]string{}
	}
	if prev, exists := f.values[key]; exists && !strings.EqualFold(prev, email) {
		return fmt.Errorf("conflicting expected email for %s", key)
	}
	f.values[key] = email
	return nil
}

type hostFlags struct {
	base         string
	tokenFile    string
	insecure     bool
	drivers      listFlag
	include      listFlag
	exclude      listFlag
	allowMetered listFlag
	expected     emailPinsFlag
	dryRun       bool
}

func (f *hostFlags) register(fs *flag.FlagSet) {
	fs.StringVar(&f.base, "base-url", "", "T3 Code server URL")
	fs.StringVar(&f.tokenFile, "token-file", "", "private file containing a T3 token")
	fs.BoolVar(&f.insecure, "allow-insecure-http", false, "allow plain HTTP to a non-loopback server")
	fs.Var(&f.drivers, "drivers", "comma-separated or repeated drivers to manage")
	fs.Var(&f.include, "include", "comma-separated or repeated provider instance IDs to include")
	fs.Var(&f.exclude, "exclude", "comma-separated or repeated provider instance IDs to exclude")
	fs.Var(&f.allowMetered, "allow-metered", "comma-separated or repeated metered instance IDs to allow")
	fs.Var(&f.expected, "expected-email", "repeatable instanceId=email pin")
	fs.BoolVar(&f.dryRun, "dry-run", false, "verify connection and print accounts without writing files")
}

func parseFlags(fs *flag.FlagSet, args []string) ([]string, error) {
	var pos []string
	for len(args) > 0 {
		arg := args[0]
		if arg == "--" {
			pos = append(pos, args[1:]...)
			return pos, nil
		}
		if len(arg) < 2 || arg[0] != '-' {
			pos = append(pos, arg)
			args = args[1:]
			continue
		}
		spec := strings.TrimPrefix(arg[1:], "-")
		step := 1
		if !strings.Contains(spec, "=") {
			if fl := fs.Lookup(spec); fl != nil {
				if bf, ok := fl.Value.(interface{ IsBoolFlag() bool }); !ok || !bf.IsBoolFlag() {
					if len(args) >= 2 {
						step = 2
					}
				}
			}
		}
		if err := fs.Parse(args[:step]); err != nil {
			return nil, err
		}
		args = args[step:]
	}
	return pos, nil
}
