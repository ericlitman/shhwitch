//go:build unix

package controller

import (
	"encoding/json"
	"slices"
	"strings"
	"time"

	"github.com/ericlitman/shhwitch/internal/quota"
)

const (
	pullRequestWatchTaskIDPrefix = "pull-request-watch:"
	delegatedTaskIDPrefix        = "node:delegated-task:"
)

type limitRecovery struct {
	RunID   string
	ResetAt *time.Time
	Snooze  bool
}

type thread struct {
	ProjectID, RuntimeMode, WorktreePath string
	ModelSelection                       json.RawMessage

	ID, LatestRunID, ProviderInstanceID, Status, LastErrorClass, SettledOverride string
	ActiveRunID, ArchivedAt                                                      *string
	SnoozedUntil                                                                 *time.Time
	LimitRecovery                                                                *limitRecovery
	HandoffBlocked                                                               bool
	PendingRuntimeRequest, DelegatedFrom                                         *json.RawMessage
	PendingGuestMessageCount, RunningSubagentCount                               int
	PendingBackgroundTasks                                                       []json.RawMessage
	Lineage                                                                      struct {
		RelationshipToParent string
		WorkflowStep         bool
	}
}

func (t thread) retired() bool {
	return t.ArchivedAt != nil || t.SettledOverride == "settled" || t.Lineage.RelationshipToParent == "subagent" || t.Lineage.WorkflowStep || t.DelegatedFrom != nil
}

func (t thread) autoSnoozed() bool {
	return t.LatestRunID != "" && t.SnoozedUntil != nil && t.LimitRecovery != nil && t.LimitRecovery.Snooze &&
		t.LimitRecovery.RunID == t.LatestRunID && t.LimitRecovery.ResetAt != nil &&
		t.SnoozedUntil.Equal(*t.LimitRecovery.ResetAt)
}

func hasPrefixedID(id, prefix string) bool {
	return strings.HasPrefix(id, prefix) && len(id) > len(prefix)
}

func (t thread) hasBlockingBackgroundWork() bool {
	if len(t.PendingBackgroundTasks) == 0 {
		return t.RunningSubagentCount > 0
	}
	seenTasks := map[string]bool{}
	seenChildren := map[string]bool{}
	delegated := 0
	for _, raw := range t.PendingBackgroundTasks {
		var task struct{ TaskID, Kind, ChildThreadID string }
		if json.Unmarshal(raw, &task) != nil {
			return true
		}
		switch {
		case task.Kind == "monitor" && hasPrefixedID(task.TaskID, pullRequestWatchTaskIDPrefix):
		case task.Kind == "subagent" && hasPrefixedID(task.TaskID, delegatedTaskIDPrefix):
			duplicate := seenTasks[task.TaskID] || (task.ChildThreadID != "" && seenChildren[task.ChildThreadID])
			seenTasks[task.TaskID] = true
			if task.ChildThreadID != "" {
				seenChildren[task.ChildThreadID] = true
			}
			if !duplicate {
				delegated++
			}
		default:
			return true
		}
	}
	return t.RunningSubagentCount > delegated
}

func (t thread) eligible(now time.Time) bool {
	return t.ID != "" && t.Status == "failed" && t.LastErrorClass == "usage_limit" && t.LatestRunID != "" &&
		t.ActiveRunID == nil && !t.HandoffBlocked && !t.retired() && (t.SnoozedUntil == nil || !t.SnoozedUntil.After(now) || t.autoSnoozed()) &&
		t.PendingRuntimeRequest == nil && t.PendingGuestMessageCount == 0 && !t.hasBlockingBackgroundWork()
}

func (t thread) steerable(now time.Time) bool {
	if (t.SnoozedUntil != nil && t.SnoozedUntil.After(now)) || t.retired() {
		return false
	}
	if t.ActiveRunID != nil || t.HandoffBlocked {
		return false
	}
	switch t.Status {
	case "running", "queued", "preparing", "starting", "waiting":
		return false
	}
	if t.PendingRuntimeRequest != nil || t.PendingGuestMessageCount != 0 || t.hasBlockingBackgroundWork() {
		return false
	}
	return (t.Status != "failed" || t.LastErrorClass != "usage_limit") && t.LimitRecovery == nil
}

type run struct {
	resetAt                                                                                                                               *time.Time
	ID, Status, ProviderInstanceID, RootNodeID, ProviderThreadID, UserMessageID, ManualContinuationOfRunID, UsageLimitContinuationOfRunID string
	Ordinal                                                                                                                               int
	StartedAt, CompletedAt                                                                                                                *time.Time
	ModelSelection                                                                                                                        quota.Selection
}

type turnItem struct {
	ID, RunID, NodeID, Status, Type, InputIntent string
	UpdatedAt                                    time.Time
	Ordinal                                      int
	Failure                                      struct {
		Class   string
		ResetAt *time.Time
	}
}

type projection struct {
	Thread          thread
	Runs            []run
	RuntimeRequests []struct{ Status string }
	ProviderThreads []struct {
		ID, ProviderInstanceID string
		NativeMetadata         struct{ ModelSelection quota.Selection }
	}
	TurnItems []turnItem
}

func concreteModel(r run, p projection, source quota.Account, cwd string) string {
	for _, pt := range p.ProviderThreads {
		if pt.ID != "" && pt.ID == r.ProviderThreadID && pt.ProviderInstanceID == r.ProviderInstanceID {
			if model := pt.NativeMetadata.ModelSelection.Model; model != "" && model != "default" && model != "antigravity-default" {
				return source.Resolve(model, cwd)
			}
		}
	}
	return source.Resolve(r.ModelSelection.Model, cwd)
}

func latestExecutedRun(runs []run) run {
	var last run
	for _, r := range runs {
		if r.Status == "queued" || (r.Status == "cancelled" && r.StartedAt == nil) {
			continue
		}
		later := r.Ordinal > last.Ordinal
		if r.CompletedAt == nil || last.CompletedAt == nil {
			if r.CompletedAt != last.CompletedAt {
				later = r.CompletedAt == nil
			}
		} else if !r.CompletedAt.Equal(*last.CompletedAt) {
			later = r.CompletedAt.After(*last.CompletedAt)
		}
		if last.ID == "" || later {
			last = r
		}
	}
	return last
}

func (i turnItem) after(other turnItem) bool {
	if !i.UpdatedAt.Equal(other.UpdatedAt) {
		return i.UpdatedAt.After(other.UpdatedAt)
	}
	if i.Ordinal != other.Ordinal {
		return i.Ordinal > other.Ordinal
	}
	return i.ID > other.ID
}

func eligibleRun(shell thread, family []thread, p projection, now time.Time) (run, bool) {
	r := latestExecutedRun(p.Runs)
	if !shell.eligible(now) || r.ID != shell.LatestRunID || r.Status != "failed" || r.RootNodeID == "" ||
		r.ProviderInstanceID != shell.ProviderInstanceID || r.ModelSelection.InstanceID != r.ProviderInstanceID ||
		p.Thread.ID != shell.ID || p.Thread.ProviderInstanceID != r.ProviderInstanceID || p.Thread.DelegatedFrom != nil || p.Thread.Lineage.RelationshipToParent == "subagent" ||
		p.RuntimeRequests == nil || p.TurnItems == nil {
		return run{}, false
	}
	idx := slices.IndexFunc(family, func(t thread) bool { return t.ID == shell.ID })
	if idx < 0 || !family[idx].eligible(now) || family[idx].LatestRunID != r.ID || family[idx].ProviderInstanceID != r.ProviderInstanceID {
		return run{}, false
	}
	for _, other := range p.Runs {
		switch other.Status {
		case "queued", "preparing", "starting", "running", "waiting":
			return run{}, false
		}
		if other.ManualContinuationOfRunID == r.ID || other.UsageLimitContinuationOfRunID == r.ID {
			return run{}, false
		}
	}
	for _, req := range p.RuntimeRequests {
		if req.Status == "pending" {
			return run{}, false
		}
	}
	var root *turnItem
	for _, item := range p.TurnItems {
		if item.Type == "user_message" && item.Status == "pending" {
			switch item.InputIntent {
			case "steer", "promoted_queued_to_steer", "queued_turn":
				return run{}, false
			}
		}
		if item.Type == "error" && item.Status == "failed" && item.RunID == r.ID && item.NodeID == r.RootNodeID && (root == nil || item.after(*root)) {
			root = &item
		}
	}
	if root == nil || root.Failure.Class != "usage_limit" {
		return run{}, false
	}
	r.resetAt = root.Failure.ResetAt
	return r, true
}
