//go:build unix

package service

import (
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
)

const (
	label = "com.ericlitman.shhwitch"
	unit  = "shhwitch.service"
)

func executable() (string, error) {
	path, err := exec.LookPath(os.Args[0])
	if err != nil {
		return "", err
	}
	path, err = filepath.Abs(path)
	if err != nil {
		return "", err
	}
	if prefix, _, found := strings.Cut(path, "/Cellar/shhwitch/"); found {
		link := filepath.Join(prefix, "bin", "shhwitch")
		if resolved, err := filepath.EvalSymlinks(link); err == nil && resolved == path {
			return link, nil
		}
	}
	return path, nil
}

func command(ctx context.Context, name string, args ...string) error {
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	return cmd.Run()
}

func writeXMLString(b *strings.Builder, s string) error {
	b.WriteString("<string>")
	if err := xml.EscapeText(b, []byte(s)); err != nil {
		return err
	}
	b.WriteString("</string>")
	return nil
}

func prepareLogFile(logPath string) error {
	if err := os.MkdirAll(filepath.Dir(logPath), 0755); err != nil {
		return err
	}
	f, err := os.OpenFile(logPath, os.O_WRONLY|os.O_CREATE|os.O_APPEND|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return err
	}
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() {
		_ = f.Close()
		return fmt.Errorf("%s: expected regular log file", logPath)
	}
	if info.Mode().Perm() != 0600 {
		if err := f.Chmod(0600); err != nil {
			_ = f.Close()
			return err
		}
	}
	return f.Close()
}

func bootout(ctx context.Context, target string) error {
	cmd := exec.CommandContext(ctx, "launchctl", "bootout", target)
	out, err := cmd.CombinedOutput()
	if err == nil {
		return nil
	}
	var exitErr *exec.ExitError
	text := string(out)
	if (errors.As(err, &exitErr) && exitErr.ExitCode() == 3) || strings.Contains(text, "Could not find service") || strings.Contains(text, "No such process") {
		return nil
	}
	if trimmed := strings.TrimSpace(text); trimmed != "" {
		return fmt.Errorf("launchctl bootout: %s: %w", trimmed, err)
	}
	return fmt.Errorf("launchctl bootout: %w", err)
}

func Manage(ctx context.Context, action, config string) error {
	home, err := os.UserHomeDir()
	if err != nil {
		return err
	}
	domain := "gui/" + strconv.Itoa(os.Getuid())
	mac := runtime.GOOS == "darwin"
	dir, err := os.UserConfigDir()
	if err != nil {
		return err
	}
	path := filepath.Join(dir, "systemd", "user", unit)
	if mac {
		path = filepath.Join(home, "Library", "LaunchAgents", label+".plist")
	} else if runtime.GOOS != "linux" {
		return errors.New("service requires Linux or macOS")
	}
	switch action {
	case "status":
		if mac {
			return command(ctx, "launchctl", "print", domain+"/"+label)
		}
		return command(ctx, "systemctl", "--user", "status", unit)
	case "restart":
		if mac {
			return command(ctx, "launchctl", "kickstart", "-k", domain+"/"+label)
		}
		return command(ctx, "systemctl", "--user", "restart", unit)
	case "uninstall":
		if mac {
			_ = command(ctx, "launchctl", "bootout", domain+"/"+label)
		} else if err = command(ctx, "systemctl", "--user", "disable", "--now", unit); err != nil {
			return err
		}
		if err = os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if mac {
			return nil
		}
		return command(ctx, "systemctl", "--user", "daemon-reload")
	case "install":
		exe, err := executable()
		if err != nil {
			return err
		}
		var body strings.Builder
		if mac {
			logPath := filepath.Join(home, "Library", "Logs", "shhwitch.log")
			if err := prepareLogFile(logPath); err != nil {
				return err
			}
			fmt.Fprintf(&body, `<?xml version="1.0" encoding="UTF-8"?>
<plist version="1.0"><dict>
<key>Label</key><string>%s</string>
<key>ProgramArguments</key><array>`, label)
			for _, arg := range []string{exe, "run", "--config", config} {
				if err := writeXMLString(&body, arg); err != nil {
					return err
				}
			}
			body.WriteString("</array>\n<key>StandardOutPath</key>")
			if err := writeXMLString(&body, logPath); err != nil {
				return err
			}
			body.WriteString("\n<key>StandardErrorPath</key>")
			if err := writeXMLString(&body, logPath); err != nil {
				return err
			}
			body.WriteString(`
<key>RunAtLoad</key><true/>
<key>KeepAlive</key><true/>
</dict></plist>
`)
		} else {
			quote := func(s string) string { return strconv.Quote(strings.NewReplacer("%", "%%", "$", "$$").Replace(s)) }
			fmt.Fprintf(&body, `[Unit]
Description=shhwitch T3 account switcher
[Service]
ExecStart=%s run --config %s
Restart=on-failure
[Install]
WantedBy=default.target
`, quote(exe), quote(config))
		}
		if err = os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			return err
		}
		if err = replace(path, body.String()); err != nil {
			return err
		}
		if mac {
			if err = bootout(ctx, domain+"/"+label); err != nil {
				return err
			}
			return command(ctx, "launchctl", "bootstrap", domain, path)
		}
		if err = command(ctx, "systemctl", "--user", "daemon-reload"); err != nil {
			return err
		}
		if err = command(ctx, "systemctl", "--user", "enable", unit); err != nil {
			return err
		}
		return command(ctx, "systemctl", "--user", "restart", unit)
	default:
		return errors.New("expected service install, uninstall, restart or status")
	}
}

func Logs(ctx context.Context, lines int, follow bool) error {
	if lines < 0 {
		return errors.New("lines must be >= 0")
	}
	switch runtime.GOOS {
	case "linux":
		args := []string{"--user", "-u", unit, "--no-pager", "-n", strconv.Itoa(lines)}
		if follow {
			args = append(args, "-f")
		}
		return command(ctx, "journalctl", args...)
	case "darwin":
		home, err := os.UserHomeDir()
		if err != nil {
			return err
		}
		logPath := filepath.Join(home, "Library", "Logs", "shhwitch.log")
		info, err := os.Lstat(logPath)
		if errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("%s does not exist; run shhwitch service install", logPath)
		}
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("%s: expected regular log file", logPath)
		}
		args := []string{"-n", strconv.Itoa(lines)}
		if follow {
			args = append(args, "-f")
		}
		args = append(args, logPath)
		return command(ctx, "tail", args...)
	default:
		return errors.New("service requires Linux or macOS")
	}
}

func replace(path, body string) error {
	f, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".*")
	if err != nil {
		return err
	}
	_, err = f.WriteString(body)
	if err = errors.Join(err, f.Sync(), f.Close()); err == nil {
		err = os.Rename(f.Name(), path)
	}
	if err != nil {
		_ = os.Remove(f.Name())
	}
	return err
}
