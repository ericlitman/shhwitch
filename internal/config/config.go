package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

type Config struct {
	Version    int    `json:"version"`
	HealthAddr string `json:"healthAddr,omitempty"`
	StateDir   string `json:"stateDir,omitempty"`
	Hosts      []Host `json:"hosts"`
}

type Host struct {
	Name                  string            `json:"name"`
	BaseURL               string            `json:"baseUrl"`
	TokenFile             string            `json:"tokenFile"`
	Drivers               []string          `json:"drivers,omitempty"`
	IncludeInstances      []string          `json:"includeInstances,omitempty"`
	ExcludeInstances      []string          `json:"excludeInstances,omitempty"`
	ExpectedEmails        map[string]string `json:"expectedEmails,omitempty"`
	AllowMeteredInstances []string          `json:"allowMeteredInstances,omitempty"`
	AllowInsecureHTTP     bool              `json:"allowInsecureHttp,omitempty"`
	Token                 string            `json:"-"`
}

func ValidURL(raw string, allowInsecureHTTP bool) bool {
	u, err := url.Parse(raw)
	return err == nil && (u.Scheme == "https" || u.Scheme == "http" && (allowInsecureHTTP || loopback(u.Hostname()))) && u.Hostname() != "" && u.User == nil && !strings.ContainsAny(raw, "?#") && !strings.HasSuffix(u.Host, ":") && (u.Port() == "" || validPort(u.Port()))
}

func loopback(host string) bool {
	ip := net.ParseIP(host)
	return host == "localhost" || ip != nil && ip.IsLoopback()
}

func validPort(s string) bool {
	n, err := strconv.ParseUint(s, 10, 16)
	return err == nil && n > 0
}

func ParseToken(raw []byte) (string, error) {
	token := strings.TrimSuffix(strings.TrimSuffix(string(raw), "\n"), "\r")
	if strings.TrimSpace(token) == "" || strings.ContainsAny(token, "\r\n") {
		return "", errors.New("expected a nonempty single-line token")
	}
	return strings.TrimSpace(token), nil
}

func Read(path string) ([]byte, error) {
	if !PrivateDir(filepath.Dir(path)) {
		return nil, errors.New("expected private directory with mode 0700")
	}
	return ReadPrivate(path)
}

func Load(path string) (Config, error) {
	var c Config
	data, err := Read(path)
	if err != nil {
		return c, fmt.Errorf("read config: %w", err)
	}
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	if d.Decode(&c) != nil || d.Decode(new(any)) != io.EOF || c.Version != 1 || len(c.Hosts) == 0 {
		return c, errors.New("expected version 1 configuration with hosts")
	}
	if c.HealthAddr == "" {
		c.HealthAddr = "127.0.0.1:8322"
	}
	host, port, err := net.SplitHostPort(c.HealthAddr)
	if err != nil || !net.ParseIP(host).IsLoopback() || !validPort(port) {
		return c, errors.New("healthAddr must use a loopback IP and valid port")
	}
	resolve := func(p string) string {
		if filepath.IsAbs(p) {
			return p
		}
		return filepath.Join(filepath.Dir(path), p)
	}
	if c.StateDir == "" {
		base := os.Getenv("XDG_STATE_HOME")
		if !filepath.IsAbs(base) {
			home, err := os.UserHomeDir()
			if err != nil {
				return c, err
			}
			base = filepath.Join(home, ".local", "state")
		}
		c.StateDir = filepath.Join(base, "shhwitch")
	}
	c.StateDir = resolve(c.StateDir)
	seen := map[string]bool{}
	for n := range c.Hosts {
		h := &c.Hosts[n]
		h.Name = strings.TrimSpace(h.Name)
		if h.Name == "" || strings.ContainsAny(h.Name, "@/:\r\n") || seen[h.Name] || !ValidURL(h.BaseURL, h.AllowInsecureHTTP) || h.TokenFile == "" {
			return c, errors.New("invalid or duplicate host")
		}
		seen[h.Name] = true
		h.BaseURL = strings.TrimRight(h.BaseURL, "/")
		for id, email := range h.ExpectedEmails {
			if strings.TrimSpace(id) == "" || strings.TrimSpace(email) == "" {
				return c, errors.New("invalid expectedEmails entry")
			}
		}
		raw, err := Read(resolve(h.TokenFile))
		if err != nil {
			return c, fmt.Errorf("read token for %s: %w", h.Name, err)
		}
		h.Token, err = ParseToken(raw)
		if err != nil {
			return c, err
		}
	}
	return c, nil
}
