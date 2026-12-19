package cli

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"golang.org/x/term"
	"io"
	"maps"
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
)

const usage = `Usage: shhwitch [--config PATH] COMMAND

  init [--base-url URL] [--token-file PATH] [--allow-insecure-http]
                                              Verify a server and save credentials
  run                                         Watch configured hosts
  status                                      Show health and recent decisions
  service install|uninstall|status             Manage the user service
  version, --version, -v                      Show build information`

func Run(ctx context.Context, args []string, version string) error {
	path := os.Getenv("SHHWITCH_CONFIG")
	fs := flag.NewFlagSet("shhwitch", flag.ContinueOnError)
	fs.StringVar(&path, "config", path, "path to private JSON configuration")
	base := fs.String("base-url", "", "T3 Code server URL")
	tokenFile := fs.String("token-file", "", "private file containing a T3 token")
	insecure := fs.Bool("allow-insecure-http", false, "allow plain HTTP to a non-loopback server")
	fs.Usage = func() { fmt.Println(usage) }
	var words []string
	for len(args) > 0 {
		if args[0] == "--version" || args[0] == "-v" {
			fmt.Println(version)
			return nil
		}
		if err := fs.Parse(args); errors.Is(err, flag.ErrHelp) {
			return nil
		} else if err != nil {
			return err
		}
		args = fs.Args()
		if len(args) > 0 {
			words = append(words, args[0])
			args = args[1:]
		}
	}
	if len(words) == 0 {
		fmt.Println(usage)
		return nil
	}
	if len(words) == 1 && words[0] == "version" {
		fmt.Println(version)
		return nil
	}
	if path == "" {
		dir, err := os.UserConfigDir()
		if err != nil {
			return err
		}
		path = filepath.Join(dir, "shhwitch", "config.json")
	}
	path, err := filepath.Abs(path)
	if err != nil {
		return err
	}
	if words[0] == "service" && len(words) == 2 {
		if words[1] == "install" {
			if _, err := config.Load(path); err != nil {
				return err
			}
		}
		return service.Manage(words[1], path)
	}
	if len(words) != 1 {
		return errors.New("invalid command, see shhwitch --help")
	}
	switch words[0] {
	case "init":
		return setup(ctx, path, *base, *tokenFile, *insecure)
	case "run", "status":
		cfg, err := config.Load(path)
		if err != nil {
			return err
		}
		if words[0] == "status" {
			return status(ctx, cfg.HealthAddr)
		}
		return run(ctx, cfg)
	default:
		return errors.New("invalid command, see shhwitch --help")
	}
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

func setup(ctx context.Context, path, base, tokenFile string, insecure bool) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	if !config.PrivateDir(dir) {
		return errors.New("config directory must have mode 0700")
	}
	if _, err := os.Lstat(path); !os.IsNotExist(err) {
		return errors.New("refusing to replace an existing config")
	}
	terminal := term.IsTerminal(int(os.Stdin.Fd()))
	if base == "" && terminal && tokenFile == "" {
		fmt.Print("T3 Code URL [http://127.0.0.1:3773] ")
		line, err := bufio.NewReader(os.Stdin).ReadString('\n')
		if err != nil {
			return err
		}
		base = strings.TrimSpace(line)
	}
	if base == "" {
		base = "http://127.0.0.1:3773"
	}
	if !config.ValidURL(base, insecure) {
		return errors.New("invalid server URL")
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
		return err
	}
	token, err := config.ParseToken(raw)
	if err != nil {
		return err
	}
	h := config.Host{Name: "default", BaseURL: strings.TrimRight(base, "/"), TokenFile: "default.token", AllowInsecureHTTP: insecure, Token: token}
	var cfg quota.ServerConfig
	if err := t3.Verify(ctx, h, &cfg); err != nil {
		return fmt.Errorf("T3 verification failed: %w", err)
	}
	if cfg.Environment.EnvironmentID == "" || cfg.Providers == nil {
		return errors.New("invalid T3 server configuration")
	}
	now := cfg.ServerTime
	if now.IsZero() {
		now = time.Now()
	}
	for id, a := range quota.Discover(h, cfg, now).Accounts {
		if !a.Enabled {
			continue
		}
		fmt.Printf("%s  %s  usageAccess=%s  windows=%d  %s\n", id, a.Driver, cfg.Settings.ProviderInstances[id].UsageAccess, len(a.UsageLimits.Windows), a.Reason)
	}
	data, err := json.MarshalIndent(config.Config{Version: 1, Hosts: []config.Host{h}}, "", "  ")
	if err != nil {
		return err
	}
	dest := filepath.Join(dir, h.TokenFile)
	if err := writeNew(dest, []byte(token+"\n")); err != nil {
		return err
	}
	if err := writeNew(path, append(data, '\n')); err != nil {
		_ = os.Remove(dest)
		return err
	}
	fmt.Println("Saved", path)
	return nil
}

func writeNew(path string, data []byte) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	if err = errors.Join(err, f.Close()); err != nil {
		_ = os.Remove(path)
	}
	return err
}

func status(ctx context.Context, addr string) error {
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
	if resp.StatusCode != 200 && resp.StatusCode != 503 {
		return fmt.Errorf("health returned HTTP %d", resp.StatusCode)
	}
	var h controller.Health
	if err := json.NewDecoder(resp.Body).Decode(&h); err != nil {
		return err
	}
	fmt.Printf("HTTP %d  journal healthy=%t\n", resp.StatusCode, h.Journal)
	for _, name := range slices.Sorted(maps.Keys(h.Hosts)) {
		host := h.Hosts[name]
		fmt.Printf("%s  %s  %s\n", name, host.State, host.Reason)
		if len(host.Denied) > 0 {
			fmt.Println("  denied", strings.Join(host.Denied, ", "))
		}
		if len(host.MissingAccess) > 0 {
			fmt.Println("  missing usage access", strings.Join(host.MissingAccess, ", "))
		}
		for _, driver := range slices.Sorted(maps.Keys(host.Pools)) {
			for _, a := range host.Pools[driver] {
				fmt.Printf("  %s  %s  %s", driver, a.ID, a.Reason)
				if a.Metered {
					fmt.Print(" metered")
				}
				for _, w := range a.Windows {
					if w.UsedPercent != nil {
						fmt.Printf(" %s=%g%% used", w.ID, *w.UsedPercent)
					}
				}
				fmt.Println()
			}
		}
	}
	for _, d := range h.Decisions {
		fmt.Println(d.At.Format(time.RFC3339), d.Host, d.Reason)
	}
	return nil
}
