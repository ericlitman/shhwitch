package service

import (
	"encoding/xml"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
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

func command(name string, args ...string) error {
	cmd := exec.Command(name, args...)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	return cmd.Run()
}

func Manage(action, config string) error {
	home, err := os.UserHomeDir()
	if err != nil {
		return err
	}
	const label = "com.ericlitman.shhwitch"
	const unit = "shhwitch.service"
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
			return command("launchctl", "print", domain+"/"+label)
		}
		return command("systemctl", "--user", "status", unit)
	case "uninstall":
		if mac {
			_ = command("launchctl", "bootout", domain+"/"+label)
		} else if err = command("systemctl", "--user", "disable", "--now", unit); err != nil {
			return err
		}
		if err = os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if mac {
			return nil
		}
		return command("systemctl", "--user", "daemon-reload")
	case "install":
		exe, err := executable()
		if err != nil {
			return err
		}
		var body strings.Builder
		if mac {
			fmt.Fprintf(&body, `<?xml version="1.0" encoding="UTF-8"?>
<plist version="1.0"><dict>
<key>Label</key><string>%s</string>
<key>ProgramArguments</key><array>`, label)
			for _, arg := range []string{exe, "run", "--config", config} {
				body.WriteString("<string>")
				if err := xml.EscapeText(&body, []byte(arg)); err != nil {
					return err
				}
				body.WriteString("</string>")
			}
			body.WriteString(`</array>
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
			return command("launchctl", "bootstrap", domain, path)
		}
		if err = command("systemctl", "--user", "daemon-reload"); err != nil {
			return err
		}
		return command("systemctl", "--user", "enable", "--now", unit)
	default:
		return errors.New("expected service install, uninstall or status")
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
