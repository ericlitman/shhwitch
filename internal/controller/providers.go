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

func (s *session) publish() {
	close(s.updated)
	s.updated = make(chan struct{})
	s.report(quota.Discover(s.Host, s.server, s.serverNow()))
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

func (s *session) refresh(id string, fresh bool) {
	s.mu.Lock()
	if s.refreshDenied {
		s.mu.Unlock()
		return
	}
	if _, running := s.refreshes[id]; running {
		s.refreshes[id] = s.refreshes[id] || fresh
		s.mu.Unlock()
		return
	}
	s.refreshes[id] = fresh
	s.mu.Unlock()
	s.workers.Go(func() {
		defer func() {
			s.mu.Lock()
			force := !fresh && s.refreshes[id]
			delete(s.refreshes, id)
			s.mu.Unlock()
			if force && s.ctx.Err() == nil {
				s.refresh(id, true)
			}
		}()
		before, updates := s.current()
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
		timer := time.NewTimer(time.Minute)
		defer timer.Stop()
		for {
			select {
			case <-s.ctx.Done():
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
	deadline := time.NewTimer(time.Minute)
	defer deadline.Stop()
	before := source.Read(model, s.serverNow())
	snap, updates := s.current()
	s.refresh(source.InstanceID, true)
	delayed := false
	for ctx.Err() == nil {
		a := snap.Accounts[source.InstanceID]
		if a.Key != source.Key || a.Metered != source.Metered {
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
		if newer && (r.Available || r.Elapsed) {
			if delayed {
				s.record(s.Name, "transient_rate_limit_skipped")
				return false
			}
			delayed = true
			if !s.wait(ctx, poolInterval) {
				return false
			}
			s.reconcileConfig(ctx)
		} else {
			select {
			case <-ctx.Done():
				return false
			case <-deadline.C:
				s.record(s.Name, "quota_unconfirmed")
				s.workers.Go(func() { s.reconcileConfig(ctx) })
			case <-updates:
			}
		}
		snap, updates = s.current()
	}
	return false
}
