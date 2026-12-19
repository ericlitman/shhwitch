package quota

import (
	"encoding/json"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/ericlitman/shhwitch/internal/config"
)

type Model struct {
	Slug         string
	IsDefault    bool
	Aliases      []string
	Capabilities struct {
		OptionDescriptors []struct {
			ID, Type string
			Options  []struct{ ID string }
		}
	}
}

func (m Model) compatible(raw json.RawMessage) bool {
	if len(raw) == 0 || len(m.Capabilities.OptionDescriptors) == 0 {
		return true
	}
	var opts []struct {
		ID    string
		Value any
	}
	if json.Unmarshal(raw, &opts) != nil {
		var values map[string]any
		if json.Unmarshal(raw, &values) != nil {
			return false
		}
		for id, v := range values {
			opts = append(opts, struct {
				ID    string
				Value any
			}{id, v})
		}
	}
	for _, o := range opts {
		known := false
		for _, d := range m.Capabilities.OptionDescriptors {
			if o.ID != d.ID {
				continue
			}
			known = true
			if d.Type == "select" && !slices.ContainsFunc(d.Options, func(c struct{ ID string }) bool { return c.ID == o.Value }) {
				return false
			}
			if _, ok := o.Value.(bool); d.Type == "boolean" && !ok {
				return false
			}
		}
		if !known {
			return false
		}
	}
	return true
}

type Provider struct {
	InstanceID, Driver, Status, Availability string
	Enabled, Installed                       bool
	Auth                                     struct{ Status, Email, Type, WorkspaceID string }
	Models                                   []Model
	WorkspaceSnapshots                       []struct {
		Cwd           string
		Models        []Model
		ModelsPending bool
	}
	SupportedRuntimeModes []string
	UsageLimits           Limits
}

type Limits struct {
	CheckedAt             time.Time
	CredentialFingerprint string
	Windows               []Window
	NeedsUsageAccess      bool
	Unavailable           struct{ Reason string }
}

type Instance struct {
	Enabled     *bool
	UsageAccess string
}

type Settings struct {
	ProviderInstances                             map[string]Instance
	ProjectSettingsOverrides                      map[string]struct{ ProviderInstances map[string]Instance }
	DefaultModelSelection, FallbackModelSelection json.RawMessage
	Favorites                                     []json.RawMessage
}

type ServerConfig struct {
	Environment struct{ EnvironmentID string }
	ServerTime  time.Time
	Providers   []Provider
	Settings    Settings
}

type Account struct {
	Provider
	Key, Reason string
	Metered     bool
}

type Snapshot struct {
	Accounts map[string]Account
	Settings Settings
	Now      time.Time
}

func normalize(s string) string { return strings.ToLower(strings.TrimSpace(s)) }
func identity(p Provider, pin string) string {
	email := normalize(p.Auth.Email)
	if email == "" {
		email = pin
	}
	if email != "" {
		return p.Driver + ":" + email
	}
	if fp := p.UsageLimits.CredentialFingerprint; fp != "" {
		return p.Driver + ":credential:" + fp
	}
	return ""
}

func Discover(h config.Host, c ServerConfig, now time.Time) Snapshot {
	workspaces := map[string]map[string]bool{}
	for _, p := range c.Providers {
		key := identity(p, normalize(h.ExpectedEmails[p.InstanceID]))
		if p.Enabled && key != "" && p.Auth.WorkspaceID != "" {
			if workspaces[key] == nil {
				workspaces[key] = map[string]bool{}
			}
			workspaces[key][p.Auth.WorkspaceID] = true
		}
	}
	snap := Snapshot{map[string]Account{}, c.Settings, now}
	newest := map[string]Limits{}
	conflicts := map[string]bool{}
	for _, p := range c.Providers {
		id := p.InstanceID
		pin := normalize(h.ExpectedEmails[id])
		key := identity(p, pin)
		if ws := p.Auth.WorkspaceID; ws != "" && key != "" {
			key += ":" + ws
		} else if len(workspaces[key]) > 1 {
			key = ""
		} else {
			for ws := range workspaces[key] {
				key += ":" + ws
			}
		}
		l := p.UsageLimits
		metered := l.Unavailable.Reason == "unsupported" || slices.Contains([]string{"apiKey", "api-key", "bedrock", "customEndpoint", "gemini-api-key", "agent-platform"}, p.Auth.Type)
		muse := p.Driver == "muse" && p.Auth.Status == "unknown" && (pin != "" || l.CredentialFingerprint != "") && len(l.Windows) > 0 && now.Sub(l.CheckedAt) <= MaxAge
		a := Account{Provider: p, Key: key, Metered: metered}
		switch {
		case id == "" || p.Driver == "" || !p.Enabled || (h.Drivers != nil && !slices.Contains(h.Drivers, p.Driver)) || (h.IncludeInstances != nil && !slices.Contains(h.IncludeInstances, id)) || slices.Contains(h.ExcludeInstances, id):
			a.Reason = "excluded"
		case pin != "" && normalize(p.Auth.Email) != "" && pin != normalize(p.Auth.Email):
			a.Reason = "email_mismatch"
		case metered && !slices.Contains(h.AllowMeteredInstances, id):
			a.Reason = "metered"
		case l.NeedsUsageAccess || c.Settings.ProviderInstances[id].UsageAccess == "denied":
			a.Reason = "needs_usage_access"
		case key == "":
			a.Reason = "unknown_identity"
		case !p.Installed || p.Availability == "unavailable" || (p.Status != "ready" && p.Status != "warning"):
			a.Reason = "unavailable"
		case p.Auth.Status != "authenticated" && !muse:
			a.Reason = "not_authenticated"
		case l.Unavailable.Reason == "probeFailed":
			a.Reason = "probe_failed"
		}
		if _, duplicate := snap.Accounts[id]; duplicate {
			a.Reason = "duplicate_instance"
		}
		snap.Accounts[id] = a
		if a.Reason != "" || metered || len(l.Windows) == 0 {
			continue
		}
		prev, seen := newest[key]
		if !seen || l.CheckedAt.After(prev.CheckedAt) {
			newest[key] = l
			conflicts[key] = false
		} else if l.CheckedAt.Equal(prev.CheckedAt) && !reflect.DeepEqual(l.Windows, prev.Windows) {
			conflicts[key] = true
		}
	}
	for id, a := range snap.Accounts {
		if l, ok := newest[a.Key]; ok && !a.Metered && a.Reason == "" {
			a.UsageLimits = l
			if conflicts[a.Key] {
				a.Reason = "conflicting_quota"
			}
			snap.Accounts[id] = a
		}
	}
	return snap
}

func (a Account) Catalog(cwd string) []Model {
	for _, ws := range a.WorkspaceSnapshots {
		if cwd != "" && ws.Cwd == cwd {
			if ws.ModelsPending {
				return nil
			}
			if ws.Models != nil {
				return ws.Models
			}
		}
	}
	return a.Models
}

func (a Account) Resolve(model, cwd string) string {
	models := a.Catalog(cwd)
	for _, m := range models {
		if slices.Contains(m.Aliases, model) {
			return m.Slug
		}
	}
	if a.Driver == "antigravity" && (model == "default" || model == "antigravity-default") {
		for _, m := range models {
			if m.IsDefault && m.Slug != "default" && m.Slug != "antigravity-default" {
				return m.Slug
			}
		}
		return ""
	}
	return model
}

func (s Snapshot) enabled(id, project string) bool {
	enabled := s.Settings.ProjectSettingsOverrides[project].ProviderInstances[id].Enabled
	if enabled == nil {
		enabled = s.Settings.ProviderInstances[id].Enabled
	}
	return enabled == nil || *enabled
}
