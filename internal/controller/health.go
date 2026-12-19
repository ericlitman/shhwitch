package controller

import (
	"encoding/json"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/ericlitman/shhwitch/internal/quota"
)

type AccountHealth struct {
	ID        string         `json:"instanceId"`
	Reason    string         `json:"reason,omitempty"`
	CheckedAt time.Time      `json:"checkedAt,omitzero"`
	Metered   bool           `json:"metered,omitempty"`
	Windows   []quota.Window `json:"windows,omitempty"`
}

type hostHealth struct {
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
	defer c.health.mu.Unlock()
	c.health.decisions = append(c.health.decisions, decision{c.now(), host, reason})
	if len(c.health.decisions) > 100 {
		c.health.decisions = c.health.decisions[1:]
	}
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

func (s *session) report(snap quota.Snapshot) {
	pools := map[string][]AccountHealth{}
	var missing []string
	degraded := false
	usable := false
	for id, a := range snap.Accounts {
		l := a.UsageLimits
		reason := a.Reason
		if reason == "needs_usage_access" || a.Enabled && reason != "excluded" && snap.Settings.ProviderInstances[id].UsageAccess != "allowed" && a.Driver == "antigravity" && len(l.Windows) == 0 {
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
		pools[a.Driver] = append(pools[a.Driver], AccountHealth{id, reason, l.CheckedAt, a.Metered, l.Windows})
	}
	for _, id := range s.IncludeInstances {
		if _, ok := snap.Accounts[id]; !ok && !slices.Contains(s.ExcludeInstances, id) {
			pools["missing"] = append(pools["missing"], AccountHealth{ID: id, Reason: "missing_provider"})
			degraded = true
		}
	}
	s.change(s.Name, func(h *hostHealth) { h.Pools = pools; h.MissingAccess = missing; h.degraded = degraded || !usable })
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
