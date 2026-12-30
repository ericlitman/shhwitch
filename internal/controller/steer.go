package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/ericlitman/shhwitch/internal/quota"
	"github.com/ericlitman/shhwitch/internal/t3"
)

func (s *session) requestSteering() {
	select {
	case s.steering <- struct{}{}:
	default:
	}
}

func (s *session) steer() {
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-s.steering:
		}
		s.mu.Lock()
		resub := s.tasksResub && !s.tasksDenied
		s.tasksResub = false
		settings := !s.settingsDenied
		s.mu.Unlock()
		if resub && s.StartTaskStream(s.ctx) != nil {
			s.taskExit(false)
		}
		snap, _ := s.current()
		s.report(snap)
		for id, a := range snap.Accounts {
			if canRefresh(a) && !a.Metered && a.Driver != "muse" && snap.Now.Sub(a.UsageLimits.CheckedAt) > quota.MaxAge {
				s.refresh(id, false, false)
			}
		}
		if settings {
			if err := s.updateSettings(); errors.Is(err, t3.ErrAuthBlocked) {
				s.deny("settings")
			} else if err != nil {
				s.record(s.Name, "settings_failed")
			}
		}
		s.steerTasks()
		s.steerThreads()
	}
}

type object map[string]json.RawMessage

func encoded(v any) json.RawMessage { b, _ := json.Marshal(v); return b }

func switched(raw json.RawMessage, field string, choice quota.Choice) json.RawMessage {
	var obj object
	if json.Unmarshal(raw, &obj) != nil || obj == nil {
		return raw
	}
	obj[field] = encoded(choice.ID)
	obj["model"] = encoded(choice.Model)
	return encoded(obj)
}

func settingsPatch(snap quota.Snapshot) object {
	patch := object{}
	settings := snap.Settings
	var primary string
	for _, field := range []string{"defaultModelSelection", "fallbackModelSelection"} {
		raw := settings.DefaultModelSelection
		if field == "fallbackModelSelection" {
			raw = settings.FallbackModelSelection
		}
		var sel quota.Selection
		if json.Unmarshal(raw, &sel) != nil || sel.InstanceID == "" {
			continue
		}
		choice := quota.Plan(sel, "", field, nil, snap)
		if field == "defaultModelSelection" {
			primary = choice.Key
			if primary == "" {
				primary = snap.Accounts[sel.InstanceID].Key
			}
		} else if primary != "" && choice.Key == primary {
			if other := quota.Plan(sel, "", field, map[string]bool{primary: true}, snap); other.ID != "" {
				choice = other
			}
		}
		if choice.ID != "" && choice.ID != sel.InstanceID {
			patch[field] = switched(raw, "instanceId", choice)
		}
	}
	seen := map[string]bool{}
	changed := false
	var favorites []json.RawMessage
	for _, raw := range settings.Favorites {
		var f struct{ Provider, Model string }
		if json.Unmarshal(raw, &f) == nil {
			choice := quota.Plan(quota.Selection{InstanceID: f.Provider, Model: f.Model}, "", "favorite", nil, snap)
			if choice.ID != "" {
				updated := switched(raw, "provider", choice)
				if choice.ID == f.Provider {
					updated = switched(raw, "provider", quota.Choice{ID: f.Provider, Model: f.Model})
				}
				if seen[string(updated)] {
					changed = true
					continue
				}
				seen[string(updated)] = true
				if choice.ID != f.Provider {
					raw = updated
					changed = true
				}
			}
		}
		favorites = append(favorites, raw)
	}
	if changed {
		patch["favorites"] = encoded(favorites)
	}
	return patch
}

func (s *session) updateSettings() error {
	snap, _ := s.current()
	if len(settingsPatch(snap)) == 0 {
		return nil
	}
	var settings quota.Settings
	if err := s.Call(s.ctx, "server.getSettings", struct{}{}, &settings); err != nil {
		return err
	}
	snap, _ = s.current()
	snap.Settings = settings
	patch := settingsPatch(snap)
	if len(patch) == 0 {
		return nil
	}
	return s.Call(s.ctx, "server.updateSettings", map[string]object{"patch": patch}, nil)
}

type task struct {
	ID, ProjectID, ThreadID, ThreadMode, RuntimeMode string
	Enabled                                          bool
	Schedule                                         struct {
		Type    string
		EveryMs int64
	}
	ModelSelection quota.Selection
}

func (t task) canSteer() bool {
	return t.Enabled && t.ID != "" && (t.Schedule.Type != "interval" || t.Schedule.EveryMs >= 60000)
}

func upsert(raw json.RawMessage, choice quota.Choice) object {
	var src, schedule, sig object
	if json.Unmarshal(raw, &src) != nil || json.Unmarshal(src["schedule"], &schedule) != nil || schedule == nil {
		return nil
	}
	out := object{"requireExisting": encoded(true)}
	for _, key := range []string{"id", "title", "prompt", "enabled", "projectId", "threadId", "threadMode", "sendMode", "workspaceStrategy", "runtimeMode", "interactionMode", "gateScript", "createdBy", "creationSource"} {
		if v := src[key]; v != nil && string(v) != "null" {
			out[key] = v
		}
	}
	if json.Unmarshal(schedule["signature"], &sig) == nil && sig != nil {
		for k := range sig {
			if k != "header" && k != "encoding" && k != "prefix" || string(sig[k]) == "null" {
				delete(sig, k)
			}
		}
		schedule["signature"] = encoded(sig)
	} else {
		delete(schedule, "signature")
	}
	out["schedule"] = encoded(schedule)
	out["modelSelection"] = switched(src["modelSelection"], "instanceId", choice)
	return out
}

func (s *session) steerTasks() {
	s.mu.Lock()
	tasks := s.tasks
	s.mu.Unlock()
	for _, raw := range tasks {
		var t task
		if json.Unmarshal(raw, &t) != nil || !t.canSteer() {
			continue
		}
		s.mu.Lock()
		t.ModelSelection.Cwd = s.roots[t.ProjectID]
		s.mu.Unlock()
		t.ModelSelection.RuntimeMode = t.RuntimeMode
		snap, _ := s.current()
		choice := quota.Plan(t.ModelSelection, t.ProjectID, "task", nil, snap)
		if choice.ID == "" || choice.ID == t.ModelSelection.InstanceID {
			continue
		}
		payload := upsert(raw, choice)
		s.mu.Lock()
		current := !s.tasksDenied && slices.ContainsFunc(s.tasks, func(v json.RawMessage) bool { return bytes.Equal(raw, v) })
		s.mu.Unlock()
		if payload == nil || !current {
			continue
		}
		if err := s.Call(s.ctx, "scheduledTasks.upsert", payload, nil); errors.Is(err, t3.ErrAuthBlocked) {
			s.deny("tasks")
			return
		} else if err != nil {
			s.record(s.Name, "task_failed")
		}
	}
}

func (s *session) freshBound(id string, snap quota.Snapshot) bool {
	if s.tasksDenied || !s.tasksSeen {
		return false
	}
	found := false
	for _, raw := range s.tasks {
		var task task
		if json.Unmarshal(raw, &task) != nil || task.ThreadID != id {
			continue
		}
		task.ModelSelection.Cwd = s.roots[task.ProjectID]
		task.ModelSelection.RuntimeMode = task.RuntimeMode
		if !task.canSteer() || task.ThreadMode != "fresh_session" || quota.Plan(task.ModelSelection, task.ProjectID, "task", nil, snap).ID == "" {
			return false
		}
		found = true
	}
	return found
}

func (s *session) steerThreads() {
	s.mu.Lock()
	ids := slices.Sorted(maps.Keys(s.rows))
	s.mu.Unlock()
	for _, id := range ids {
		s.mu.Lock()
		if s.threadSteerDenied || !s.journal.Healthy() {
			s.mu.Unlock()
			return
		}
		r := s.rows[id]
		var sel quota.Selection
		if r.ID == "" || !r.steerable(s.serverNow()) || s.jobs[id] != nil || s.pending[id] || s.journal.Lookup(s.environment, id).State == "active" || json.Unmarshal(r.ModelSelection, &sel) != nil || sel.InstanceID != r.ProviderInstanceID {
			s.mu.Unlock()
			continue
		}
		snap := quota.Discover(s.Host, s.server, s.serverNow())
		purpose := "idle"
		if s.freshBound(id, snap) {
			purpose = "fresh_session"
		}
		sel.RuntimeMode, sel.Cwd = r.RuntimeMode, r.WorktreePath
		if sel.Cwd == "" {
			sel.Cwd = s.roots[r.ProjectID]
		}
		choice := quota.Plan(sel, r.ProjectID, purpose, nil, snap)
		if choice.ID == "" || choice.ID == sel.InstanceID {
			s.mu.Unlock()
			continue
		}
		cmd := map[string]any{
			"type":      "thread.model-selection.set",
			"commandId": fmt.Sprintf("shhwitch-steer:%s:%s:%d:%d", s.Name, id, s.now().UnixNano(), s.steerSeq.Add(1)),
			"threadId":  id, "modelSelection": switched(r.ModelSelection, "instanceId", choice),
		}
		ctx, cancel := context.WithCancel(s.ctx)
		s.steerThreadID, s.steerCancel = id, cancel
		s.mu.Unlock()
		err := s.Send(ctx, s.ctx, "orchestration.dispatchCommand", cmd, nil)
		cancel()
		s.mu.Lock()
		s.steerThreadID, s.steerCancel = "", nil
		s.mu.Unlock()
		if errors.Is(err, t3.ErrAuthBlocked) {
			s.deny("threads")
			return
		}
		if err != nil {
			s.record(s.Name, "thread_steer_failed")
		} else {
			s.record(s.Name, "steered")
		}
	}
}
