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

func advertisedModels(models []quota.Model) []ModelHealth {
	var result []ModelHealth
	for _, m := range models {
		if m.Slug == "" {
			continue
		}
		model := ModelHealth{ID: m.Slug}
		for _, d := range m.Capabilities.OptionDescriptors {
			if d.ID == "" {
				continue
			}
			var values []any
			switch d.Type {
			case "select":
				for _, o := range d.Options {
					if o.ID != "" {
						values = append(values, o.ID)
					}
				}
			case "boolean":
				values = []any{false, true}
			}
			if len(values) > 0 {
				model.Options = append(model.Options, ModelOption{ID: d.ID, Values: values})
			}
		}
		result = append(result, model)
	}
	return result
}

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
	snap := quota.Discover(s.Host, s.server, s.serverNow())
	s.report(snap)
	if s.ready {
		s.wakeSkipped(snap)
	}
}

type skippedFailure struct {
	runID, instanceID, accountKey, model string
	metered                              bool
	completed                            time.Time
	reset                                *time.Time
}

func (s *session) wakeSkipped(snap quota.Snapshot) {
	for id, f := range s.skipped {
		r, ok := s.rows[id]
		if !ok || r.LatestRunID != f.runID || f.reset != nil && !f.reset.After(snap.Now) {
			delete(s.skipped, id)
			continue
		}
		a := snap.Accounts[f.instanceID]
		if !r.eligible(snap.Now) || a.Key != f.accountKey || a.Metered != f.metered || a.UsageLimits.CheckedAt.Before(f.completed) {
			continue
		}
		if reading := a.Read(f.model, snap.Now); reading.Exhausted && matchingReset(reading, f.reset, snap.Now) {
			delete(s.skipped, id)
			s.schedule(id)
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
	fresh      bool
	previous   quota.Account
	done, next chan struct{}
	stopWait   context.CancelFunc
}

func (s *session) refresh(id string, fresh, force bool) <-chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	st := s.refreshes[id]
	if st == nil {
		done := make(chan struct{})
		s.startRefresh(id, fresh, done)
		return done
	}
	current := quota.Discover(s.Host, s.server, s.serverNow()).Accounts[id]
	updated := current.Key != st.previous.Key || !reflect.DeepEqual(current.UsageLimits, st.previous.UsageLimits)
	if !force && (!fresh || st.fresh && !updated) {
		return st.done
	}
	if st.next == nil {
		st.next = make(chan struct{})
		st.stopWait()
	}
	return st.next
}

func (s *session) startRefresh(id string, fresh bool, done chan struct{}) {
	if s.refreshDenied || s.ctx.Err() != nil {
		close(done)
		return
	}
	waitCtx, stopWait := context.WithCancel(s.ctx)
	st := &refreshState{fresh: fresh, previous: quota.Discover(s.Host, s.server, s.serverNow()).Accounts[id], done: done, stopWait: stopWait}
	s.refreshes[id] = st
	var updates <-chan struct{} = s.updated
	s.workers.Go(func() {
		defer func() {
			stopWait()
			s.mu.Lock()
			defer s.mu.Unlock()
			delete(s.refreshes, id)
			if st.next != nil {
				s.startRefresh(id, true, st.next)
			}
		}()
		err := s.Call(s.ctx, "server.refreshProviders", map[string]any{"limitsOnly": true, "instanceId": id, "fresh": fresh}, nil)
		if errors.Is(err, t3.ErrAuthBlocked) {
			s.deny("refresh")
		}
		if err == nil && fresh {
			s.reconcileConfig(s.ctx)
		}
		close(done)
		if err != nil || !fresh {
			return
		}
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
				if a.Key != st.previous.Key || !reflect.DeepEqual(a.UsageLimits, st.previous.UsageLimits) {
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

func (s *session) confirm(ctx context.Context, source quota.Account, model string, completed time.Time, reset *time.Time) (confirmed, skipped bool) {
	deadline := time.NewTimer(time.Minute)
	defer deadline.Stop()
	snap, updates := s.current()
	before := source.Read(model, snap.Now)
	s.refresh(source.InstanceID, true, false)
	delayed, retryReady := false, false
	var seen time.Time
	var retryDone <-chan struct{}
	for ctx.Err() == nil {
		a := snap.Accounts[source.InstanceID]
		if a.Key != source.Key || a.Metered != source.Metered || reset != nil && !reset.After(snap.Now) {
			return false, false
		}
		r := a.Read(model, snap.Now)
		checked := a.UsageLimits.CheckedAt
		newer := checked.After(source.UsageLimits.CheckedAt) && !checked.Before(completed)
		transition := (!before.Exhausted || a.Driver == "muse") && !checked.Before(completed) && !checked.Before(source.UsageLimits.CheckedAt)
		current := transition || newer
		if delayed {
			current = checked.After(seen)
		}
		if r.Exhausted && current && matchingReset(r, reset, snap.Now) {
			return true, false
		}
		if !delayed && newer && (r.Available || r.Elapsed) {
			delayed, seen = true, checked
			if !s.wait(ctx, poolInterval) {
				return false, false
			}
			snap, updates = s.current()
			continue
		}
		if retryReady && checked.After(seen) && (r.Available || r.Elapsed) {
			s.record(s.Name, "transient_rate_limit_skipped")
			return false, true
		}
		if delayed && !retryReady && retryDone == nil {
			if checked.After(seen) {
				seen = checked
			}
			retryDone = s.refresh(source.InstanceID, true, true)
		}
		select {
		case <-ctx.Done():
			return false, false
		case <-deadline.C:
			s.record(s.Name, "quota_unconfirmed")
			s.workers.Go(func() { s.reconcileConfig(ctx) })
		case <-retryDone:
			retryReady, retryDone = true, nil
		case <-updates:
		}
		snap, updates = s.current()
	}
	return false, false
}
