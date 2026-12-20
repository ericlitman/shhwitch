package cli

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"math"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/ericlitman/shhwitch/internal/config"
	"github.com/ericlitman/shhwitch/internal/controller"
	"github.com/ericlitman/shhwitch/internal/journal"
	"github.com/ericlitman/shhwitch/internal/quota"
	"github.com/ericlitman/shhwitch/internal/service"
	"github.com/ericlitman/shhwitch/internal/t3"
	"golang.org/x/term"
)

const usage = `Usage: shhwitch [--config PATH] COMMAND

  init [flags]                                Verify a server and create config
  host add|list|remove                        Manage configured hosts
  check                                       Verify configured hosts and accounts
  run                                         Watch configured hosts
  status [--json]                             Show daemon health and recent decisions
  service install|uninstall|restart|status|logs
                                              Manage the user service and logs
  version, --version, -v                      Show build information`

const hostUsage = `Usage: shhwitch host COMMAND

  add <name> [flags]                          Verify and add or replace a host
  list                                        List configured hosts
  remove <name>                               Remove a host from configuration`

const serviceUsage = `Usage: shhwitch service COMMAND

  install                                     Install and start the user service
  uninstall                                   Stop and remove the user service
  restart                                     Restart the user service
  status                                      Show user service status
  logs [--lines N] [--follow]                 Show user service logs`

func Run(ctx context.Context, args []string, version string) error {
	cfgPath := os.Getenv("SHHWITCH_CONFIG")
	global := flag.NewFlagSet("shhwitch", flag.ContinueOnError)
	global.SetOutput(io.Discard)
	var showVersion bool
	global.StringVar(&cfgPath, "config", cfgPath, "path to private JSON configuration")
	global.BoolVar(&showVersion, "version", false, "show build information")
	global.BoolVar(&showVersion, "v", false, "show build information")
	if err := global.Parse(args); errors.Is(err, flag.ErrHelp) {
		fmt.Println(usage)
		return nil
	} else if err != nil {
		return err
	}
	if showVersion {
		fmt.Println(version)
		return nil
	}
	rest := global.Args()
	if len(rest) == 0 {
		fmt.Println(usage)
		return nil
	}
	switch rest[0] {
	case "version":
		if len(rest) != 1 {
			return fmt.Errorf("unexpected argument %q", rest[1])
		}
		fmt.Println(version)
		return nil
	case "init":
		return runInit(ctx, cfgPath, rest[1:])
	case "host":
		return runHost(ctx, cfgPath, rest[1:])
	case "check":
		return runCheck(ctx, cfgPath, rest[1:])
	case "run":
		return runDaemon(ctx, cfgPath, rest[1:])
	case "status":
		return runStatus(ctx, cfgPath, rest[1:])
	case "service":
		return runService(ctx, cfgPath, rest[1:])
	default:
		return errors.New("invalid command, see shhwitch --help")
	}
}

func newSubFlagSet(name string, cfgPath *string) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	if cfgPath != nil {
		fs.StringVar(cfgPath, "config", *cfgPath, "path to private JSON configuration")
	}
	return fs
}

func printHelp(header string, fs *flag.FlagSet) {
	fmt.Println(header)
	fmt.Println()
	fs.SetOutput(os.Stdout)
	fs.PrintDefaults()
}

func resolveConfigPath(path string) (string, error) {
	if path == "" {
		dir, err := os.UserConfigDir()
		if err != nil {
			return "", err
		}
		path = filepath.Join(dir, "shhwitch", "config.json")
	}
	return filepath.Abs(path)
}

func runInit(ctx context.Context, cfgPath string, args []string) error {
	fs := newSubFlagSet("shhwitch init", &cfgPath)
	name := "default"
	fs.StringVar(&name, "name", "default", "name for the host entry")
	var hf hostFlags
	hf.register(fs)
	pos, err := parseFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printHelp("Usage: shhwitch init [flags]", fs)
		return nil
	}
	if err != nil {
		return err
	}
	if len(pos) > 0 {
		return fmt.Errorf("unexpected argument %q", pos[0])
	}
	if !config.ValidNewHostName(name) {
		return fmt.Errorf("invalid host name %q", name)
	}
	path, err := resolveConfigPath(cfgPath)
	if err != nil {
		return err
	}
	if !hf.dryRun {
		if _, err := os.Lstat(path); err == nil {
			return errors.New("refusing to replace an existing config; use shhwitch host add")
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		dir := filepath.Dir(path)
		if _, err := os.Lstat(dir); err == nil && !config.PrivateDir(dir) {
			return fmt.Errorf("%s: expected private directory with mode 0700", dir)
		}
	}
	base, token, err := readHostInput(hf.base, hf.tokenFile, hf.insecure)
	if err != nil {
		return err
	}
	h := hostFromFlags(name, base, token, hf)
	snap, res, err := verifyHost(ctx, h)
	if err != nil {
		return err
	}
	printVerified(h.Name, snap, res)
	if hf.dryRun {
		if res.Degraded {
			return fmt.Errorf("host %s is degraded", h.Name)
		}
		return nil
	}
	dir := filepath.Dir(path)
	if err := config.EnsurePrivateDir(dir); err != nil {
		return err
	}
	lock, err := config.LockDir(dir)
	if err != nil {
		return err
	}
	defer func() { _ = lock.Close() }()
	if _, err := os.Lstat(path); err == nil {
		return errors.New("refusing to replace an existing config; use shhwitch host add")
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	tokenName, err := config.CreateUniqueToken(dir, h.Name, filepath.Base(path), token)
	if err != nil {
		return err
	}
	h.TokenFile = tokenName
	data, err := json.MarshalIndent(config.Config{Version: 1, Hosts: []config.Host{h}}, "", "  ")
	if err != nil {
		_ = os.Remove(filepath.Join(dir, tokenName))
		return err
	}
	if published, err := config.CreatePrivate(path, append(data, '\n')); err != nil {
		if !published {
			_ = os.Remove(filepath.Join(dir, tokenName))
		}
		return err
	}
	fmt.Println("Saved", path)
	return nil
}

func runHost(ctx context.Context, cfgPath string, args []string) error {
	if len(args) == 0 {
		return errors.New("expected host add, list or remove")
	}
	switch args[0] {
	case "-h", "--help":
		fmt.Println(hostUsage)
		return nil
	case "add":
		return runHostAdd(ctx, cfgPath, args[1:])
	case "list":
		return runHostList(cfgPath, args[1:])
	case "remove":
		return runHostRemove(cfgPath, args[1:])
	default:
		return errors.New("expected host add, list or remove")
	}
}

func runHostAdd(ctx context.Context, cfgPath string, args []string) error {
	fs := newSubFlagSet("shhwitch host add", &cfgPath)
	var hf hostFlags
	hf.register(fs)
	var replaceHost bool
	fs.BoolVar(&replaceHost, "replace", false, "replace an existing host entry including all filters")
	pos, err := parseFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printHelp("Usage: shhwitch host add <name> [flags]", fs)
		return nil
	}
	if err != nil {
		return err
	}
	if len(pos) != 1 {
		return errors.New("expected a single host name")
	}
	name := pos[0]
	path, err := resolveConfigPath(cfgPath)
	if err != nil {
		return err
	}
	var existing config.Config
	if _, statErr := os.Lstat(path); statErr == nil {
		existing, err = config.LoadFile(path)
		if err != nil {
			return err
		}
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return statErr
	}
	idx := findHostIndex(existing.Hosts, name)
	if idx >= 0 {
		if !replaceHost {
			return fmt.Errorf("host %q already exists; use --replace to overwrite it", name)
		}
		name = existing.Hosts[idx].Name
	} else if !config.ValidNewHostName(name) {
		return fmt.Errorf("invalid host name %q", name)
	}
	base, token, err := readHostInput(hf.base, hf.tokenFile, hf.insecure)
	if err != nil {
		return err
	}
	h := hostFromFlags(name, base, token, hf)
	snap, res, err := verifyHost(ctx, h)
	if err != nil {
		return err
	}
	printVerified(h.Name, snap, res)
	if hf.dryRun {
		if res.Degraded {
			return fmt.Errorf("host %s is degraded", h.Name)
		}
		return nil
	}
	dir := filepath.Dir(path)
	if err := config.EnsurePrivateDir(dir); err != nil {
		return err
	}
	lock, err := config.LockDir(dir)
	if err != nil {
		return err
	}
	defer func() { _ = lock.Close() }()
	cfg := config.Config{Version: 1}
	exists := false
	if _, statErr := os.Lstat(path); statErr == nil {
		exists = true
		cfg, err = config.LoadFile(path)
		if err != nil {
			return err
		}
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return statErr
	}
	idx = findHostIndex(cfg.Hosts, name)
	if idx >= 0 {
		if !replaceHost {
			return fmt.Errorf("host %q already exists; use --replace to overwrite it", name)
		}
		h.Name = cfg.Hosts[idx].Name
	} else if !config.ValidNewHostName(h.Name) {
		return fmt.Errorf("invalid host name %q", h.Name)
	}
	tokenName, err := config.CreateUniqueToken(dir, tokenPrefix(h.Name), filepath.Base(path), token)
	if err != nil {
		return err
	}
	h.TokenFile = tokenName
	if idx >= 0 {
		cfg.Hosts[idx] = h
	} else {
		cfg.Hosts = append(cfg.Hosts, h)
	}
	data, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		_ = os.Remove(filepath.Join(dir, tokenName))
		return err
	}
	publish := config.WriteAtomic
	if !exists {
		publish = config.CreatePrivate
	}
	if published, err := publish(path, append(data, '\n')); err != nil {
		if !published {
			_ = os.Remove(filepath.Join(dir, tokenName))
		}
		return err
	}
	fmt.Println("Saved", path)
	return nil
}

func runHostList(cfgPath string, args []string) error {
	fs := newSubFlagSet("shhwitch host list", &cfgPath)
	pos, err := parseFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printHelp("Usage: shhwitch host list [flags]", fs)
		return nil
	}
	if err != nil {
		return err
	}
	if len(pos) > 0 {
		return fmt.Errorf("unexpected argument %q", pos[0])
	}
	path, err := resolveConfigPath(cfgPath)
	if err != nil {
		return err
	}
	cfg, err := config.LoadFile(path)
	if err != nil {
		return err
	}
	for _, h := range cfg.Hosts {
		fmt.Printf("%s  %s  tokenFile=%s", h.Name, h.BaseURL, h.TokenFile)
		if h.AllowInsecureHTTP {
			fmt.Print("  allowInsecureHttp=true")
		}
		fmt.Println()
		printFilterSlice("drivers", h.Drivers)
		printFilterSlice("include", h.IncludeInstances)
		printFilterSlice("exclude", h.ExcludeInstances)
		printFilterSlice("allowMetered", h.AllowMeteredInstances)
		if len(h.ExpectedEmails) > 0 {
			pairs := make([]string, 0, len(h.ExpectedEmails))
			for _, id := range slices.Sorted(maps.Keys(h.ExpectedEmails)) {
				pairs = append(pairs, id+"="+h.ExpectedEmails[id])
			}
			fmt.Println("  expectedEmails:", strings.Join(pairs, ", "))
		}
	}
	return nil
}

func printFilterSlice(label string, values []string) {
	if values == nil {
		return
	}
	if len(values) == 0 {
		fmt.Printf("  %s: []\n", label)
		return
	}
	fmt.Printf("  %s: %s\n", label, strings.Join(values, ", "))
}

func runHostRemove(cfgPath string, args []string) error {
	fs := newSubFlagSet("shhwitch host remove", &cfgPath)
	pos, err := parseFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printHelp("Usage: shhwitch host remove <name> [flags]", fs)
		return nil
	}
	if err != nil {
		return err
	}
	if len(pos) != 1 {
		return errors.New("expected a single host name")
	}
	name := pos[0]
	path, err := resolveConfigPath(cfgPath)
	if err != nil {
		return err
	}
	if _, err := os.Lstat(path); err != nil {
		return err
	}
	lock, err := config.LockDir(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer func() { _ = lock.Close() }()
	cfg, err := config.LoadFile(path)
	if err != nil {
		return err
	}
	idx := findHostIndex(cfg.Hosts, name)
	if idx < 0 {
		return fmt.Errorf("host %q not found", name)
	}
	if len(cfg.Hosts) == 1 {
		return errors.New("cannot remove the last configured host")
	}
	removed := cfg.Hosts[idx]
	cfg.Hosts = slices.Delete(cfg.Hosts, idx, idx+1)
	data, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return err
	}
	if _, err := config.WriteAtomic(path, append(data, '\n')); err != nil {
		return err
	}
	fmt.Printf("Removed %s from %s\n", removed.Name, path)
	return nil
}

func runCheck(ctx context.Context, cfgPath string, args []string) error {
	fs := newSubFlagSet("shhwitch check", &cfgPath)
	pos, err := parseFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printHelp("Usage: shhwitch check [flags]", fs)
		return nil
	}
	if err != nil {
		return err
	}
	if len(pos) > 0 {
		return fmt.Errorf("unexpected argument %q", pos[0])
	}
	path, err := resolveConfigPath(cfgPath)
	if err != nil {
		return err
	}
	cfg, err := config.LoadFile(path)
	if err != nil {
		return err
	}
	var failed []string
	for _, h := range cfg.Hosts {
		if err := config.LoadHostToken(path, &h); err != nil {
			fmt.Printf("%s  error  %v\n", h.Name, err)
			failed = append(failed, h.Name)
			continue
		}
		var srvCfg quota.ServerConfig
		if err := t3.Verify(ctx, h, &srvCfg); err != nil {
			fmt.Printf("%s  error  %v\n", h.Name, err)
			failed = append(failed, h.Name)
			continue
		}
		if srvCfg.Environment.EnvironmentID == "" || srvCfg.Providers == nil {
			fmt.Printf("%s  error  invalid T3 server configuration\n", h.Name)
			failed = append(failed, h.Name)
			continue
		}
		now := srvCfg.ServerTime
		if now.IsZero() {
			now = time.Now()
		}
		snap := quota.Discover(h, srvCfg, now)
		res := controller.Assess(h, snap)
		state := "ok"
		if res.Degraded {
			state = "degraded"
			failed = append(failed, h.Name)
		}
		fmt.Printf("%s  %s\n", h.Name, state)
		printHostPools(res.MissingAccess, res.Pools)
	}
	if len(failed) > 0 {
		return fmt.Errorf("check failed for hosts: %s", strings.Join(failed, ", "))
	}
	return nil
}

func runDaemon(ctx context.Context, cfgPath string, args []string) error {
	fs := newSubFlagSet("shhwitch run", &cfgPath)
	pos, err := parseFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printHelp("Usage: shhwitch run [flags]", fs)
		return nil
	}
	if err != nil {
		return err
	}
	if len(pos) > 0 {
		return fmt.Errorf("unexpected argument %q", pos[0])
	}
	path, err := resolveConfigPath(cfgPath)
	if err != nil {
		return err
	}
	cfg, err := config.Load(path)
	if err != nil {
		return err
	}
	return run(ctx, cfg)
}

func runStatus(ctx context.Context, cfgPath string, args []string) error {
	fs := newSubFlagSet("shhwitch status", &cfgPath)
	var asJSON bool
	fs.BoolVar(&asJSON, "json", false, "output raw JSON health response")
	pos, err := parseFlags(fs, args)
	if errors.Is(err, flag.ErrHelp) {
		printHelp("Usage: shhwitch status [flags]", fs)
		return nil
	}
	if err != nil {
		return err
	}
	if len(pos) > 0 {
		return fmt.Errorf("unexpected argument %q", pos[0])
	}
	path, err := resolveConfigPath(cfgPath)
	if err != nil {
		return err
	}
	cfg, err := config.LoadFile(path)
	if err != nil {
		return err
	}
	return status(ctx, config.EffectiveHealthAddr(cfg), asJSON)
}

func runService(ctx context.Context, cfgPath string, args []string) error {
	if len(args) == 0 {
		return errors.New("expected service install, uninstall, restart, status or logs")
	}
	action := args[0]
	switch action {
	case "-h", "--help":
		fmt.Println(serviceUsage)
		return nil
	case "install", "uninstall", "restart", "status":
		fs := newSubFlagSet("shhwitch service "+action, &cfgPath)
		pos, err := parseFlags(fs, args[1:])
		if errors.Is(err, flag.ErrHelp) {
			printHelp("Usage: shhwitch service "+action+" [flags]", fs)
			return nil
		}
		if err != nil {
			return err
		}
		if len(pos) > 0 {
			return fmt.Errorf("unexpected argument %q", pos[0])
		}
		path, err := resolveConfigPath(cfgPath)
		if err != nil {
			return err
		}
		if action == "install" {
			if _, err := config.Load(path); err != nil {
				return err
			}
		}
		return service.Manage(ctx, action, path)
	case "logs":
		fs := newSubFlagSet("shhwitch service logs", nil)
		lines := 50
		var follow bool
		fs.IntVar(&lines, "lines", 50, "number of log lines to show")
		fs.IntVar(&lines, "n", 50, "number of log lines to show")
		fs.BoolVar(&follow, "follow", false, "follow log output")
		fs.BoolVar(&follow, "f", false, "follow log output")
		pos, err := parseFlags(fs, args[1:])
		if errors.Is(err, flag.ErrHelp) {
			printHelp("Usage: shhwitch service logs [flags]", fs)
			return nil
		}
		if err != nil {
			return err
		}
		if len(pos) > 0 {
			return fmt.Errorf("unexpected argument %q", pos[0])
		}
		if lines < 0 {
			return errors.New("--lines must be >= 0")
		}
		return service.Logs(ctx, lines, follow)
	default:
		return errors.New("expected service install, uninstall, restart, status or logs")
	}
}

func findHostIndex(hosts []config.Host, name string) int {
	for i, h := range hosts {
		if h.Name == name || strings.TrimSpace(h.Name) == name {
			return i
		}
	}
	return -1
}

func tokenPrefix(name string) string {
	if config.ValidNewHostName(name) {
		return name
	}
	return "host"
}

func hostFromFlags(name, base, token string, hf hostFlags) config.Host {
	return config.Host{
		Name:                  name,
		BaseURL:               base,
		Drivers:               hf.drivers.values,
		IncludeInstances:      hf.include.values,
		ExcludeInstances:      hf.exclude.values,
		ExpectedEmails:        hf.expected.values,
		AllowMeteredInstances: hf.allowMetered.values,
		AllowInsecureHTTP:     hf.insecure,
		Token:                 token,
	}
}

func readHostInput(base, tokenFile string, insecure bool) (string, string, error) {
	terminal := term.IsTerminal(int(os.Stdin.Fd()))
	if base == "" && terminal && tokenFile == "" {
		fmt.Print("T3 Code URL [http://127.0.0.1:3773] ")
		line, err := bufio.NewReader(os.Stdin).ReadString('\n')
		if err != nil {
			return "", "", err
		}
		base = strings.TrimSpace(line)
	}
	if base == "" {
		base = "http://127.0.0.1:3773"
	}
	if !config.ValidURL(base, insecure) {
		if !insecure && config.ValidURL(base, true) {
			return "", "", errors.New("plain http:// to a non-loopback server requires --allow-insecure-http")
		}
		return "", "", errors.New("invalid server URL")
	}
	var raw []byte
	var err error
	switch {
	case tokenFile != "":
		raw, err = config.Read(tokenFile)
	case terminal:
		fmt.Print("T3 Code token (hidden) ")
		raw, err = term.ReadPassword(int(os.Stdin.Fd()))
		fmt.Println()
	default:
		raw, err = io.ReadAll(os.Stdin)
	}
	if err != nil {
		return "", "", err
	}
	token, err := config.ParseToken(raw)
	if err != nil {
		return "", "", err
	}
	return strings.TrimRight(base, "/"), token, nil
}

func verifyHost(ctx context.Context, h config.Host) (quota.Snapshot, controller.SnapshotHealth, error) {
	var srvCfg quota.ServerConfig
	if err := t3.Verify(ctx, h, &srvCfg); err != nil {
		return quota.Snapshot{}, controller.SnapshotHealth{}, fmt.Errorf("T3 verification failed: %w", err)
	}
	if srvCfg.Environment.EnvironmentID == "" || srvCfg.Providers == nil {
		return quota.Snapshot{}, controller.SnapshotHealth{}, errors.New("invalid T3 server configuration")
	}
	now := srvCfg.ServerTime
	if now.IsZero() {
		now = time.Now()
	}
	snap := quota.Discover(h, srvCfg, now)
	return snap, controller.Assess(h, snap), nil
}

func printVerified(name string, snap quota.Snapshot, res controller.SnapshotHealth) {
	state := "ok"
	if res.Degraded {
		state = "degraded"
	}
	fmt.Printf("%s  %s\n", name, state)
	if len(res.MissingAccess) > 0 {
		fmt.Println("  missing usage access", strings.Join(res.MissingAccess, ", "))
	}
	for _, driver := range slices.Sorted(maps.Keys(res.Pools)) {
		for _, a := range res.Pools[driver] {
			var email string
			if acc, ok := snap.Accounts[a.ID]; ok {
				if !acc.Enabled {
					continue
				}
				email = strings.TrimSpace(acc.Auth.Email)
			}
			printAccount(driver, a, email)
		}
	}
}

func printHostPools(missingAccess []string, pools map[string][]controller.AccountHealth) {
	if len(missingAccess) > 0 {
		fmt.Println("  missing usage access", strings.Join(missingAccess, ", "))
	}
	for _, driver := range slices.Sorted(maps.Keys(pools)) {
		for _, a := range pools[driver] {
			printAccount(driver, a, "")
		}
	}
}

func formatPercent(p float64) string {
	rounded := math.Round(p*10) / 10
	if p < 100 && rounded >= 100 {
		return "<100%"
	}
	return fmt.Sprintf("%g%%", rounded)
}

func printAccount(driver string, a controller.AccountHealth, email string) {
	fmt.Printf("  %s  %s  %s", driver, a.ID, a.Reason)
	if email != "" {
		fmt.Printf(" email=%s", email)
	}
	if a.Metered && a.Reason != "excluded" && a.Reason != "metered" {
		fmt.Print(" metered")
	}
	for _, w := range a.Windows {
		if w.UsedPercent != nil {
			fmt.Printf(" %s=%s used", w.ID, formatPercent(*w.UsedPercent))
		}
	}
	fmt.Println()
}

func run(ctx context.Context, cfg config.Config) error {
	j, err := journal.Open(cfg.StateDir)
	if err != nil {
		return err
	}
	defer func() { _ = j.Close() }()
	ctl := controller.New(cfg, j)
	listener, err := net.Listen("tcp", cfg.HealthAddr)
	if err != nil {
		return err
	}
	srv := http.Server{Handler: ctl}
	ctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { ctl.Run(ctx); close(done) }()
	context.AfterFunc(ctx, func() { _ = srv.Close() })
	err = srv.Serve(listener)
	cancel()
	<-done
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

func status(ctx context.Context, addr string, asJSON bool) error {
	req, err := http.NewRequestWithContext(ctx, "GET", "http://"+addr+"/health", nil)
	if err != nil {
		return err
	}
	client := http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusServiceUnavailable {
		return fmt.Errorf("health returned HTTP %d", resp.StatusCode)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	var h controller.Health
	dec := json.NewDecoder(bytes.NewReader(body))
	if err := dec.Decode(&h); err != nil {
		return err
	}
	if err := dec.Decode(new(any)); !errors.Is(err, io.EOF) {
		return errors.New("unexpected trailing data in health response")
	}
	if asJSON {
		if _, err := os.Stdout.Write(append(bytes.TrimRight(body, "\r\n"), '\n')); err != nil {
			return err
		}
	} else {
		fmt.Printf("HTTP %d  journal healthy=%t\n", resp.StatusCode, h.Journal)
		for _, name := range slices.Sorted(maps.Keys(h.Hosts)) {
			host := h.Hosts[name]
			fmt.Printf("%s  %s  %s\n", name, host.State, host.Reason)
			if len(host.Denied) > 0 {
				fmt.Println("  denied", strings.Join(host.Denied, ", "))
			}
			printHostPools(host.MissingAccess, host.Pools)
		}
		for _, d := range h.Decisions {
			fmt.Println(d.At.Format(time.RFC3339), d.Host, d.Reason)
		}
	}
	if resp.StatusCode == http.StatusServiceUnavailable {
		return errors.New("health is degraded (HTTP 503)")
	}
	return nil
}
