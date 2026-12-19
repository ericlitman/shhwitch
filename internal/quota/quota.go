package quota

import (
	"cmp"
	"encoding/json"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"time"
)

const MaxAge = 5 * time.Minute

type Window struct {
	ID                 string    `json:"id"`
	Kind               string    `json:"kind"`
	UsedPercent        *float64  `json:"usedPercent"`
	ResetsAt           time.Time `json:"resetsAt,omitzero"`
	WindowDurationMins int       `json:"windowDurationMins,omitempty"`
	ModelIDs           []string  `json:"modelIds"`
	ProviderIDs        []string  `json:"providerIds"`
}

var tokenSeparators = regexp.MustCompile("[^a-z0-9]+")

func (a Account) governing(model string) []Window {
	windows := a.UsageLimits.Windows
	rolling := slices.ContainsFunc(windows, func(w Window) bool { return w.ID == "five_hour" || w.ID == "seven_day" })
	plan := slices.ContainsFunc(windows, func(w Window) bool { return w.ID == "primary" || w.ID == "secondary" })
	provider, _, _ := strings.Cut(model, "/")
	var result []Window
	for _, w := range windows {
		if w.ModelIDs != nil && !slices.Contains(w.ModelIDs, model) || w.ProviderIDs != nil && !slices.Contains(w.ProviderIDs, provider) {
			continue
		}
		switch a.Driver {
		case "codex":
			if plan && w.ID == "individual" {
				continue
			}
		case "claudeAgent":
			token, scoped := strings.CutPrefix(w.ID, "seven_day_")
			if rolling && w.ID == "monthly_spend" || scoped && !strings.Contains(tokenSeparators.ReplaceAllString(strings.ToLower(model), "_"), token) {
				continue
			}
		case "opencode":
			if strings.HasPrefix(w.ID, "go_") && !strings.HasPrefix(model, "opencode-go/") {
				continue
			}
		case "cursor":
			if w.ID != "apiPercentUsed" && (w.ID != "autoPercentUsed" || !parallel(model)) {
				continue
			}
		case "antigravity":
			gemini := strings.HasPrefix(model, "gemini-")
			if !gemini && !strings.HasPrefix(model, "claude-") && !strings.HasPrefix(model, "gpt-") {
				return nil
			}
			if strings.HasPrefix(w.ID, "gemini-") && !gemini || strings.HasPrefix(w.ID, "3p-") && gemini {
				continue
			}
		}
		if w.ID == "" || w.UsedPercent == nil || *w.UsedPercent < 0 || *w.UsedPercent > 100 {
			return nil
		}
		if idx := slices.IndexFunc(result, func(prev Window) bool { return prev.ID == w.ID }); idx >= 0 {
			if !reflect.DeepEqual(result[idx], w) {
				return nil
			}
			continue
		}
		result = append(result, w)
	}
	return result
}

func parallel(model string) bool {
	return strings.HasPrefix(model, "auto") || strings.HasPrefix(model, "default") || strings.HasPrefix(model, "grok") || strings.HasPrefix(model, "composer")
}

type Reading struct {
	Available, Exhausted, Elapsed bool
	Blocked                       []Window
	long, session                 time.Time
	remaining                     float64
}

func earlier(a, b time.Time) bool { return !a.IsZero() && (b.IsZero() || a.Before(b)) }

func (a Account) Read(model string, now time.Time) Reading {
	if a.Reason != "" || now.Sub(a.UsageLimits.CheckedAt) > MaxAge {
		return Reading{}
	}
	windows := a.governing(model)
	if len(windows) == 0 {
		return Reading{}
	}
	dual := a.Driver == "cursor" && parallel(model)
	r := Reading{remaining: 100}
	longest := 0
	for _, w := range windows {
		reset := w.ResetsAt
		if !reset.IsZero() && !reset.After(now) {
			if *w.UsedPercent >= 100 {
				r.Elapsed = true
				continue
			}
			reset = time.Time{}
		}
		if *w.UsedPercent >= 100 {
			r.Blocked = append(r.Blocked, w)
			continue
		}
		r.Available = true
		r.remaining = min(r.remaining, 100-*w.UsedPercent)
		if w.Kind == "session" {
			if earlier(reset, r.session) {
				r.session = reset
			}
			continue
		}
		duration := w.WindowDurationMins
		if duration <= 0 {
			switch w.Kind {
			case "monthly":
				duration = 30 * 24 * 60
			case "weekly":
				duration = 7 * 24 * 60
			default:
				continue
			}
		}
		if duration > longest || duration == longest && earlier(reset, r.long) {
			longest = duration
			r.long = reset
		}
	}
	r.Exhausted = len(r.Blocked) > 0 && (!dual || len(r.Blocked) == 2)
	r.Available = r.Available && !r.Exhausted && (dual || !r.Elapsed)
	return r
}

type Selection struct {
	InstanceID       string          `json:"instanceId"`
	Model            string          `json:"model"`
	Options          json.RawMessage `json:"options,omitempty"`
	RuntimeMode, Cwd string          `json:"-"`
}

type Choice struct {
	ID, Key, Model string
	Exhausted      bool
	metered        bool
	reading        Reading
}

func (c Choice) better(best Choice, current string) bool {
	if best.ID == "" {
		return true
	}
	if c.metered != best.metered {
		return !c.metered
	}
	l, r := c.reading, best.reading
	if !l.long.Equal(r.long) {
		return earlier(l.long, r.long)
	}
	if !l.session.Equal(r.session) {
		return earlier(l.session, r.session)
	}
	if l.remaining != r.remaining {
		return l.remaining < r.remaining
	}
	if c.ID == current || best.ID == current {
		return c.ID == current
	}
	return cmp.Or(cmp.Compare(c.Key, best.Key), cmp.Compare(c.ID, best.ID)) < 0
}

func Plan(sel Selection, project, purpose string, excluded map[string]bool, s Snapshot) Choice {
	source, ok := s.Accounts[sel.InstanceID]
	if !ok || source.Reason != "" || !s.enabled(sel.InstanceID, project) {
		return Choice{}
	}
	model := source.Resolve(sel.Model, sel.Cwd)
	if model == "" || purpose == "idle" && !source.Metered && !source.Read(model, s.Now).Exhausted {
		return Choice{}
	}
	var best Choice
	confirmed, subscriptions := true, false
	exhausted := true
	for id, a := range s.Accounts {
		if a.Driver != source.Driver || a.Reason == "excluded" || !s.enabled(id, project) {
			continue
		}
		catalog := a.Catalog(sel.Cwd)
		if len(catalog) > 0 && !slices.ContainsFunc(catalog, func(m Model) bool { return m.Slug == model && m.compatible(sel.Options) }) || sel.RuntimeMode != "" && a.SupportedRuntimeModes != nil && !slices.Contains(a.SupportedRuntimeModes, sel.RuntimeMode) {
			continue
		}
		r := a.Read(model, s.Now)
		if !a.Metered {
			subscriptions = true
			confirmed = confirmed && r.Exhausted
		}
		if !excluded[a.Key] && a.Reason != "metered" && !r.Exhausted {
			exhausted = false
		}
		if a.Reason != "" || excluded[a.Key] || len(catalog) == 0 {
			continue
		}
		if !r.Available && (!a.Metered || len(a.UsageLimits.Windows) != 0) {
			continue
		}
		c := Choice{ID: id, Key: a.Key, Model: model, metered: a.Metered, reading: r}
		if c.better(best, sel.InstanceID) {
			best = c
		}
	}
	if best.metered && (!confirmed || !subscriptions || purpose == "idle" && source.Metered) {
		return Choice{}
	}
	best.Exhausted = best.ID == "" && exhausted
	return best
}
