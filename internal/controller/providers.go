package controller

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"time"

	"github.com/ericlitman/shhwitch/internal/quota"
	"github.com/ericlitman/shhwitch/internal/t3"
)

func (s *session) serverNow() time.Time { return s.now().Add(time.Duration(s.offset.Load())) }

func (s *session) configItem(raw json.RawMessage) error {
	var event struct {
		Type            string
		Config, Payload quota.ServerConfig
	}
	if json.Unmarshal(raw, &event) != nil {
		return t3.ErrSnapshot
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	first := s.server.Environment.EnvironmentID == ""
	switch event.Type {
	case "snapshot":
		id := event.Config.Environment.EnvironmentID
		if id == "" || event.Config.Providers == nil || s.environment != "" && s.environment != id {
			return t3.ErrProtocolBlocked
		}
		if first {
			s.environment = id
		}
		s.server = event.Config
		if first && !s.server.ServerTime.IsZero() {
			s.offset.Store(int64(s.server.ServerTime.Sub(s.now())))
		}
	case "providerStatuses":
		if first || event.Payload.Providers == nil {
			return t3.ErrSnapshot
		}
		s.server.Providers = event.Payload.Providers
	case "settingsUpdated":
		if first {
			return t3.ErrSnapshot
		}
		s.server.Settings = event.Payload.Settings
	default:
		return nil
	}
	s.publish()
	if first {
		s.start()
	}
	return nil
}

func blockedWindows(a quota.Account, now time.Time) map[string]time.Time {
	if a.Reason != "" || now.Sub(a.UsageLimits.CheckedAt) > quota.MaxAge {
		return nil
	}
	var out map[string]time.Time
	for _, w := range a.UsageLimits.Windows {
		if w.ID != "" && w.UsedPercent != nil && *w.UsedPercent >= 100 && (w.ResetsAt.IsZero() || w.ResetsAt.After(now)) {
			if out == nil {
				out = map[string]time.Time{}
			}
			out[w.ID] = w.ResetsAt
		}
	}
	return out
}

func (s *session) publish() {
	close(s.updated)
	s.updated = make(chan struct{})
	snap := quota.Discover(s.Host, s.server, s.serverNow())
	s.report(snap)
	nextBlocked := map[string]map[string]time.Time{}
	var newlyBlocked map[string]bool
	for id, a := range snap.Accounts {
		windows := blockedWindows(a, snap.Now)
		if len(windows) == 0 {
			continue
		}
		nextBlocked[id] = windows
		prev := s.blocked[id]
		for wid, resetsAt := range windows {
			if prevReset, ok := prev[wid]; !ok || !prevReset.Equal(resetsAt) {
				if newlyBlocked == nil {
					newlyBlocked = map[string]bool{}
				}
				newlyBlocked[id] = true
				break
			}
		}
	}
	s.blocked = nextBlocked
	if !s.ready || len(newlyBlocked) == 0 {
		return
	}
	for tid, r := range s.rows {
		if newlyBlocked[r.ProviderInstanceID] && s.jobs[tid] == nil && s.baseline[tid] != r.LatestRunID && r.eligible(snap.Now) {
			s.schedule(tid)
		}
	}
}

func (s *session) current() (quota.Snapshot, <-chan struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return quota.Discover(s.Host, s.server, s.serverNow()), s.updated
}

func (s *session) reconcileConfig(ctx context.Context) {
	s.mu.Lock()
	before := s.updated
	s.mu.Unlock()
	var cfg quota.ServerConfig
	if s.Call(ctx, "server.getConfig", struct{}{}, &cfg) != nil || cfg.Environment.EnvironmentID != s.environment || cfg.Providers == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !cfg.ServerTime.IsZero() {
		s.offset.Store(int64(cfg.ServerTime.Sub(s.now())))
	}
	if before == s.updated {
		s.server = cfg
		s.publish()
	}
}

func canRefresh(a quota.Account) bool {
	return a.Reason == "" || a.Reason == "probe_failed"
}

type refreshState struct {
	fresh        bool
	pendingFresh bool
	cancelWait   context.CancelFunc
}

func (s *session) refresh(id string, fresh, force bool) {
	s.mu.Lock()
	if s.refreshDenied {
		s.mu.Unlock()
		return
	}
	if st := s.refreshes[id]; st != nil {
		if force {
			st.pendingFresh = true
			if st.cancelWait != nil {
				st.cancelWait()
			}
		} else if fresh && !st.fresh {
			st.pendingFresh = true
		}
		s.mu.Unlock()
		return
	}
	st := &refreshState{fresh: fresh}
	s.refreshes[id] = st
	before := quota.Discover(s.Host, s.server, s.serverNow())
	var updates <-chan struct{} = s.updated
	s.mu.Unlock()
	s.workers.Go(func() {
		defer func() {
			s.mu.Lock()
			st.cancelWait = nil
			rerun := st.pendingFresh
			delete(s.refreshes, id)
			s.mu.Unlock()
			if rerun && s.ctx.Err() == nil {
				s.refresh(id, true, false)
			}
		}()
		previous := before.Accounts[id]
		err := s.Call(s.ctx, "server.refreshProviders", map[string]any{"limitsOnly": true, "instanceId": id, "fresh": fresh}, nil)
		if errors.Is(err, t3.ErrAuthBlocked) {
			s.deny("refresh")
			return
		}
		if err != nil || !fresh {
			return
		}
		s.reconcileConfig(s.ctx)
		waitCtx, cancelWait := context.WithCancel(s.ctx)
		defer cancelWait()
		s.mu.Lock()
		if st.pendingFresh {
			s.mu.Unlock()
			return
		}
		st.cancelWait = cancelWait
		s.mu.Unlock()
		timer := time.NewTimer(time.Minute)
		defer timer.Stop()
		for {
			select {
			case <-waitCtx.Done():
				return
			case <-timer.C:
				return
			case <-updates:
				var snap quota.Snapshot
				snap, updates = s.current()
				a := snap.Accounts[id]
				if a.Key != previous.Key || !reflect.DeepEqual(a.UsageLimits, previous.UsageLimits) {
					return
				}
			}
		}
	})
}

func matchingReset(r quota.Reading, reset *time.Time, now time.Time) bool {
	if reset == nil {
		return true
	}
	if !reset.After(now) {
		return false
	}
	for _, w := range r.Blocked {
		if w.ResetsAt.IsZero() || w.ResetsAt.Sub(*reset).Abs() <= poolInterval {
			return true
		}
	}
	return false
}

func (s *session) confirm(ctx context.Context, source quota.Account, model string, completed time.Time, reset *time.Time) bool {
	snap, updates := s.current()
	a := snap.Accounts[source.InstanceID]
	if a.Key != source.Key || a.Metered != source.Metered {
		return false
	}
	if reset != nil && !reset.After(snap.Now) {
		return false
	}
	if r := a.Read(model, snap.Now); r.Exhausted && !a.UsageLimits.CheckedAt.Before(completed) && matchingReset(r, reset, snap.Now) {
		return true
	}
	deadline := time.NewTimer(time.Minute)
	defer deadline.Stop()
	before := source.Read(model, snap.Now)
	s.refresh(source.InstanceID, true, false)
	delayed := false
	var retryAfter time.Time
	for ctx.Err() == nil {
		a := snap.Accounts[source.InstanceID]
		if a.Key != source.Key || a.Metered != source.Metered {
			return false
		}
		if reset != nil && !reset.After(snap.Now) {
			return false
		}
		r := a.Read(model, snap.Now)
		checked := a.UsageLimits.CheckedAt
		newer := checked.After(source.UsageLimits.CheckedAt) && !checked.Before(completed)
		transition := r.Exhausted && (!before.Exhausted || a.Driver == "muse") && !checked.Before(completed) && !checked.Before(source.UsageLimits.CheckedAt)
		unrelated := !reflect.DeepEqual(a.UsageLimits.Windows, source.UsageLimits.Windows) && reflect.DeepEqual(before.Blocked, r.Blocked)
		if r.Exhausted && matchingReset(r, reset, snap.Now) && (transition || newer && !unrelated) {
			return true
		}
		if newer && (r.Available || r.Elapsed) && (!delayed || checked.After(retryAfter)) {
			if delayed {
				s.record(s.Name, "transient_rate_limit_skipped")
				return false
			}
			delayed = true
			if !s.wait(ctx, poolInterval) {
				return false
			}
			snap, updates = s.current()
			a = snap.Accounts[source.InstanceID]
			if a.Key != source.Key || a.Metered != source.Metered {
				return false
			}
			if reset != nil && !reset.After(snap.Now) {
				return false
			}
			if r = a.Read(model, snap.Now); r.Exhausted && !a.UsageLimits.CheckedAt.Before(completed) && matchingReset(r, reset, snap.Now) {
				return true
			}
			retryAfter = checked
			if a.UsageLimits.CheckedAt.After(retryAfter) {
				retryAfter = a.UsageLimits.CheckedAt
			}
			s.refresh(source.InstanceID, true, true)
			continue
		}
		select {
		case <-ctx.Done():
			return false
		case <-deadline.C:
			s.record(s.Name, "quota_unconfirmed")
			s.workers.Go(func() { s.reconcileConfig(ctx) })
		case <-updates:
		}
		snap, updates = s.current()
	}
	return false
}
