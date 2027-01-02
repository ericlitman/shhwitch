package controller

import (
	"cmp"
	"encoding/json"
	"log/slog"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/ericlitman/shhwitch/internal/config"
	"github.com/ericlitman/shhwitch/internal/quota"
)

type ModelOption struct {
	ID     string `json:"id"`
	Values []any  `json:"values"`
}

type ModelHealth struct {
	ID      string        `json:"id"`
	Options []ModelOption `json:"options,omitempty"`
}

type AccountHealth struct {
	ID           string         `json:"instanceId"`
	Reason       string         `json:"reason,omitempty"`
	CheckedAt    time.Time      `json:"checkedAt,omitzero"`
	Metered      bool           `json:"metered,omitempty"`
	Windows      []quota.Window `json:"windows,omitempty"`
	Enabled      bool           `json:"enabled"`
	Installed    bool           `json:"installed,omitempty"`
	Status       string         `json:"status,omitempty"`
	Availability string         `json:"availability,omitempty"`
	AuthStatus   string         `json:"authStatus,omitempty"`
	Models       []ModelHealth  `json:"models,omitempty"`
}

type SnapshotHealth struct {
	Pools         map[string][]AccountHealth
	MissingAccess []string
	Degraded      bool
}

type hostHealth struct {
	EnvironmentID string                     `json:"environmentId,omitempty"`
	State         string                     `json:"state"`
	Reason        string                     `json:"reason,omitempty"`
	LastFrameAt   time.Time                  `json:"lastFrameAt"`
	Pools         map[string][]AccountHealth `json:"pools"`
	Denied        []string                   `json:"deniedScopes,omitempty"`
	MissingAccess []string                   `json:"missingUsageAccess,omitempty"`
	degraded      bool
}

type decision struct {
	At     time.Time `json:"at"`
	Host   string    `json:"host"`
	Reason string    `json:"reason"`
}

type Health struct {
	Hosts     map[string]hostHealth `json:"hosts"`
	Journal   bool                  `json:"journalHealthy"`
	Decisions []decision            `json:"decisions"`
}

type health struct {
	mu        sync.Mutex
	hosts     map[string]hostHealth
	decisions []decision
}

func (c *Controller) change(name string, fn func(*hostHealth)) {
	c.health.mu.Lock()
	defer c.health.mu.Unlock()
	h := c.health.hosts[name]
	fn(&h)
	c.health.hosts[name] = h
}

func (c *Controller) record(host, reason string) {
	c.health.mu.Lock()
	c.health.decisions = append(c.health.decisions, decision{c.now(), host, reason})
	if len(c.health.decisions) > 100 {
		c.health.decisions = c.health.decisions[1:]
	}
	c.health.mu.Unlock()
	slog.Info("decision", "host", host, "reason", reason)
}

func (s *session) deny(scope string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch scope {
	case "refresh":
		s.refreshDenied = true
	case "threads":
		s.threadSteerDenied = true
	case "settings":
		s.settingsDenied = true
	case "tasks":
		s.tasksDenied = true
	}
	s.change(s.Name, func(h *hostHealth) {
		if !slices.Contains(h.Denied, scope) {
			h.Denied = append(h.Denied, scope)
		}
	})
}

func (s *session) threadsDenied() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.threadSteerDenied
}

func Assess(host config.Host, snap quota.Snapshot) SnapshotHealth {
	pools := map[string][]AccountHealth{}
	var missing []string
	degraded := false
	usable := false
	for id, a := range snap.Accounts {
		l := a.UsageLimits
		reason := a.Reason
		instance := snap.Settings.ProviderInstances[id]
		if reason == "needs_usage_access" || a.Enabled && reason != "excluded" && instance.UsageAccess != "allowed" && a.Driver == "antigravity" && len(l.Windows) == 0 {
			missing = append(missing, id)
		}
		if reason == "" && !a.Metered {
			if len(l.Windows) == 0 {
				reason = "missing_quota"
			} else if snap.Now.Sub(l.CheckedAt) > quota.MaxAge {
				reason = "stale_quota"
			}
		}
		if reason == "" {
			usable = true
		} else if reason != "excluded" && reason != "metered" {
			degraded = true
		}
		pools[a.Driver] = append(pools[a.Driver], AccountHealth{
			ID: id, Reason: reason, CheckedAt: l.CheckedAt, Metered: a.Metered, Windows: l.Windows,
			Enabled: a.Enabled && (instance.Enabled == nil || *instance.Enabled), Installed: a.Installed,
			Status: a.Status, Availability: a.Availability, AuthStatus: a.Auth.Status,
			Models: advertisedModels(a.Models),
		})
	}
	for _, id := range host.IncludeInstances {
		if _, ok := snap.Accounts[id]; !ok && !slices.Contains(host.ExcludeInstances, id) {
			pools["missing"] = append(pools["missing"], AccountHealth{ID: id, Reason: "missing_provider"})
			degraded = true
		}
	}
	slices.Sort(missing)
	for driver := range pools {
		slices.SortFunc(pools[driver], func(a, b AccountHealth) int { return cmp.Compare(a.ID, b.ID) })
	}
	return SnapshotHealth{Pools: pools, MissingAccess: missing, Degraded: degraded || !usable}
}

func (s *session) report(snap quota.Snapshot) {
	res := Assess(s.Host, snap)
	s.change(s.Name, func(h *hostHealth) {
		h.EnvironmentID = s.environment
		h.Pools = res.Pools
		h.MissingAccess = res.MissingAccess
		h.degraded = res.Degraded
	})
}

func (c *Controller) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != "GET" || r.URL.Path != "/health" {
		http.NotFound(w, r)
		return
	}
	result := Health{Hosts: map[string]hostHealth{}, Journal: c.journal.Healthy()}
	ok := result.Journal
	c.health.mu.Lock()
	result.Decisions = slices.Clone(c.health.decisions)
	for name, h := range c.health.hosts {
		h.Denied = slices.Clone(h.Denied)
		if h.State == "watching" {
			if c.now().Sub(h.LastFrameAt) > 40*time.Second {
				h.State = "disconnected"
				h.Reason = "stale_frames"
			} else if h.degraded || len(h.Denied) > 0 {
				h.State = "degraded"
			}
		}
		result.Hosts[name] = h
		ok = ok && h.State == "watching"
	}
	c.health.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	if !ok {
		w.WriteHeader(http.StatusServiceUnavailable)
	}
	_ = json.NewEncoder(w).Encode(result)
}
