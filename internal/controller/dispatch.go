//go:build unix

package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"

	"github.com/ericlitman/shhwitch/internal/journal"
	"github.com/ericlitman/shhwitch/internal/quota"
	"github.com/ericlitman/shhwitch/internal/t3"
)

func (s *session) projection(ctx context.Context, id string, fields ...string) (projection, error) {
	var p projection
	err := s.Call(ctx, "orchestration.getThreadProjection", struct {
		ID     string   `json:"threadId"`
		Fields []string `json:"fields"`
	}{id, fields}, &p)
	if errors.Is(err, t3.ErrAuthBlocked) {
		s.deny("threads")
	}
	return p, err
}

func (s *session) checkThread(ctx context.Context, t thread) (run, projection, bool) {
	p, err := s.projection(ctx, t.ID, "runs", "runtimeRequests", "providerThreads", "turnItems")
	if err != nil {
		return run{}, projection{}, false
	}
	var family struct{ Threads []thread }
	if err := s.Call(ctx, "orchestration.getThreadFamily", struct {
		ID string `json:"threadId"`
	}{t.ID}, &family); err != nil {
		if errors.Is(err, t3.ErrAuthBlocked) {
			s.deny("threads")
		}
		return run{}, projection{}, false
	}
	r, ok := eligibleRun(t, family.Threads, p, s.serverNow())
	msgID := "shhwitch-msg:" + journal.Key(s.environment, t.ID, r.ID)
	for _, other := range p.Runs {
		if other.UserMessageID == msgID {
			ok = false
		}
	}
	return r, p, ok
}

func (s *session) reconcile(ctx context.Context, t thread, e journal.Episode) (journal.Episode, bool) {
	p, err := s.projection(ctx, e.ThreadID, "runs")
	if err != nil || p.Runs == nil {
		return e, false
	}
	latest := latestExecutedRun(p.Runs)
	linked := false
	changed := false
	switched := false
	for source, i := range e.Intents {
		match := slices.IndexFunc(p.Runs, func(r run) bool {
			return r.ManualContinuationOfRunID == source || r.UsageLimitContinuationOfRunID == source || r.UserMessageID == i.MessageID
		})
		if match >= 0 {
			r := p.Runs[match]
			if r.UserMessageID == i.MessageID && r.ProviderInstanceID == i.TargetInstanceID && ((r.ID == t.LatestRunID && t.ProviderInstanceID == r.ProviderInstanceID) || (r.ID == latest.ID && t.LatestRunID == source)) {
				linked = true
			}
			switched = switched || (r.UserMessageID == i.MessageID && i.State == "pending")
			if i.State != "confirmed" {
				i.State = "confirmed"
				changed = true
			}
		} else if latest.ID == source && t.LatestRunID == source && latest.ProviderInstanceID == t.ProviderInstanceID {
			linked = true
			if t.retired() && i.State != "superseded" {
				i.State = "superseded"
				changed = true
			}
		} else if i.State != "confirmed" {
			i.State = "superseded"
			changed = true
		}
		e.Intents[source] = i
	}
	if !linked || t.ID == "" || latest.Status == "completed" || (t.Status == "failed" && t.LastErrorClass != "usage_limit") {
		e.State = "resolved"
		changed = true
	}
	if changed && !s.journal.Save(ctx, e) {
		return e, false
	}
	if switched {
		s.record(s.Name, "switched")
		s.requestSteering()
	}
	if e.State == "resolved" {
		return journal.Episode{}, latest.ID == t.LatestRunID && latest.ManualContinuationOfRunID == "" && latest.UsageLimitContinuationOfRunID == "" && latest.ID != e.RootRunID
	}
	return e, e.State == "active" && latest.ID == t.LatestRunID && e.Intents[latest.ID].State != "superseded"
}

func pinTarget(snap quota.Snapshot, excluded map[string]bool, prior journal.Intent) {
	delete(excluded, prior.TargetAccount)
	targetMetered := snap.Accounts[prior.TargetInstanceID].Metered
	for instance, a := range snap.Accounts {
		guardsBilling := targetMetered && !a.Metered
		if instance != prior.TargetInstanceID && a.Key == prior.TargetAccount && !guardsBilling {
			delete(snap.Accounts, instance)
		}
		if a.Key != prior.TargetAccount {
			excluded[a.Key] = true
		}
	}
}

func (s *session) evaluate(ctx context.Context, id string, t thread) {
	if !s.journal.Healthy() || s.threadsDenied() {
		return
	}
	e := s.journal.Lookup(s.environment, id)
	if e.State != "" {
		var ok bool
		e, ok = s.reconcile(ctx, t, e)
		if !ok {
			return
		}
	}
	if now := s.serverNow(); !t.eligible(now) && t.SnoozedUntil != nil && t.eligible(*t.SnoozedUntil) {
		if s.wait(ctx, t.SnoozedUntil.Sub(now)) {
			s.mu.Lock()
			s.schedule(id)
			s.mu.Unlock()
		}
		return
	}
	if !t.eligible(s.serverNow()) {
		return
	}
	snap, _ := s.current()
	source, ok := snap.Accounts[t.ProviderInstanceID]
	if !ok || !canRefresh(source) || e.State != "" && e.Driver != source.Driver {
		return
	}
	r, p, ok := s.checkThread(ctx, t)
	if !ok || r.CompletedAt == nil {
		return
	}
	slug := concreteModel(r, p, source, t.WorktreePath)
	if slug == "" {
		return
	}
	reset := r.resetAt
	s.mu.Lock()
	delete(s.skipped, id)
	s.mu.Unlock()
	confirmed, skipped := s.confirm(ctx, source, slug, *r.CompletedAt, reset)
	if skipped {
		s.mu.Lock()
		s.skipped[id] = skippedFailure{runID: r.ID, instanceID: source.InstanceID, accountKey: source.Key, model: slug, metered: source.Metered, completed: *r.CompletedAt, reset: reset}
		s.wakeSkipped(quota.Discover(s.Host, s.server, s.serverNow()))
		s.mu.Unlock()
	}
	if !confirmed {
		return
	}
	final, projection, ok := s.checkThread(ctx, t)
	if !ok || final.ModelSelection.Model != r.ModelSelection.Model || !bytes.Equal(final.ModelSelection.Options, r.ModelSelection.Options) {
		return
	}
	if e.State == "" {
		e = journal.Episode{EnvironmentID: s.environment, ThreadID: id, RootRunID: r.ID, Driver: source.Driver, Tried: map[string]bool{}, Intents: map[string]journal.Intent{}, State: "active"}
	}
	e.Tried[source.Key] = true
	prior, replay := e.Intents[r.ID]
	if replay && (prior.State != "pending" && prior.State != "dispatched" || prior.SourceAccount != source.Key || prior.TargetAccount == source.Key) {
		return
	}
	sel := r.ModelSelection
	sel.Model, sel.RuntimeMode, sel.Cwd = slug, t.RuntimeMode, t.WorktreePath
	var choice quota.Choice
	recorded := false
	for {
		snap, updates := s.current()
		current := snap.Accounts[source.InstanceID]
		reading := current.Read(slug, snap.Now)
		if current.Key != source.Key || current.Metered != source.Metered || current.UsageLimits.CheckedAt.Before(*r.CompletedAt) || !reading.Exhausted || !matchingReset(reading, reset, snap.Now) || concreteModel(final, projection, current, t.WorktreePath) != slug || s.threadsDenied() {
			return
		}
		excluded := maps.Clone(e.Tried)
		if replay {
			pinTarget(snap, excluded, prior)
		}
		choice = quota.Plan(sel, t.ProjectID, "recovery", excluded, snap)
		if choice.ID != "" {
			break
		}
		if !replay && choice.Exhausted {
			e.State = "exhausted"
			if s.journal.Save(ctx, e) {
				s.record(s.Name, "exhausted")
			}
			return
		}
		if !recorded {
			s.record(s.Name, "no_eligible_target")
			recorded = true
		}
		select {
		case <-ctx.Done():
			return
		case <-updates:
		}
	}
	sel.InstanceID = choice.ID
	raw, err := json.Marshal(sel)
	if err != nil {
		return
	}
	hash := journal.Key(s.environment, id, r.ID)
	i := journal.Intent{SourceAccount: source.Key, CommandID: "shhwitch-cmd:" + hash, MessageID: "shhwitch-msg:" + hash, TargetInstanceID: choice.ID, TargetAccount: choice.Key, ModelSelectionRaw: raw, State: "pending"}
	if replay {
		if prior.TargetInstanceID != choice.ID || prior.TargetAccount != choice.Key || !bytes.Equal(prior.ModelSelectionRaw, raw) {
			return
		}
		i = prior
	}
	e.Tried[choice.Key] = true
	e.Intents[r.ID] = i
	if !s.journal.Save(ctx, e) {
		return
	}
	cmd := struct {
		Type           string          `json:"type"`
		CommandID      string          `json:"commandId"`
		MessageID      string          `json:"messageId"`
		ThreadID       string          `json:"threadId"`
		CreatedBy      string          `json:"createdBy"`
		CreationSource string          `json:"creationSource"`
		Source         string          `json:"manualContinuationOfRunId"`
		Text           string          `json:"text"`
		Attachments    []string        `json:"attachments"`
		Model          json.RawMessage `json:"modelSelection"`
		Mode           struct {
			Type string `json:"type"`
		} `json:"dispatchMode"`
	}{
		Type:           "message.dispatch",
		CommandID:      i.CommandID,
		MessageID:      i.MessageID,
		ThreadID:       t.ID,
		CreatedBy:      "user",
		CreationSource: "web",
		Source:         r.ID,
		Text:           "Continue where you left off.",
		Attachments:    []string{},
		Model:          i.ModelSelectionRaw,
	}
	cmd.Mode.Type = "start_immediately"
	if errDispatch := s.Send(ctx, s.ctx, "orchestration.dispatchCommand", cmd, nil); errDispatch != nil {
		if errors.Is(errDispatch, t3.ErrAuthBlocked) {
			s.deny("threads")
		}
		if ctx.Err() == nil || s.ctx.Err() != nil {
			s.record(s.Name, "dispatch_failed")
		}
		return
	}
	i.State = "dispatched"
	e.Intents[r.ID] = i
	if s.journal.Save(s.ctx, e) {
		s.record(s.Name, "switched")
		s.requestSteering()
	}
}
