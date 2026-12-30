//go:build unix

package controller

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ericlitman/shhwitch/internal/config"
	"github.com/ericlitman/shhwitch/internal/journal"
	"github.com/ericlitman/shhwitch/internal/quota"
	"github.com/ericlitman/shhwitch/internal/t3"
)

const poolInterval = 30 * time.Second

type Controller struct {
	config  config.Config
	journal *journal.Journal

	health health
	now    func() time.Time
	wait   func(context.Context, time.Duration) bool
	jitter func(time.Duration) time.Duration
}

func New(c config.Config, j *journal.Journal) *Controller {
	ctl := &Controller{config: c, journal: j, now: time.Now,
		wait: func(ctx context.Context, d time.Duration) bool {
			timer := time.NewTimer(d)
			defer timer.Stop()
			select {
			case <-ctx.Done():
				return false
			case <-timer.C:
				return true
			}
		},
		jitter: func(d time.Duration) time.Duration { return min(time.Minute, d+rand.N(d/2)) }}
	ctl.health.hosts = map[string]hostHealth{}
	for _, h := range c.Hosts {
		ctl.health.hosts[h.Name] = hostHealth{State: "disconnected", Reason: "starting"}
	}
	return ctl
}

func (c *Controller) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for _, host := range c.config.Hosts {
		wg.Go(func() {
			w := watcher{Controller: c, Host: host, pending: map[string]bool{}, baseline: map[string]string{}, skipped: map[string]skippedFailure{}}
			w.watch(ctx)
		})
	}
	wg.Wait()
}

type row struct {
	thread
	raw json.RawMessage
}

type watcher struct {
	*Controller
	config.Host
	environment string
	generation  uint64
	sequence    int64
	valid       bool
	mu          sync.Mutex
	rows        map[string]row
	roots       map[string]string
	pending     map[string]bool
	baseline    map[string]string
	skipped     map[string]skippedFailure
}

type job struct {
	cancel context.CancelFunc
	dirty  bool
}

type session struct {
	*watcher
	*t3.Client
	ctx        context.Context
	generation uint64
	workers    sync.WaitGroup
	jobs       map[string]*job

	snapshot          bool
	steering          chan struct{}
	steeringStarted   bool
	shellSynced       bool
	tasks             []json.RawMessage
	tasksSeen         bool
	tasksResub        bool
	settingsDenied    bool
	tasksDenied       bool
	threadSteerDenied bool
	server            quota.ServerConfig
	offset            atomic.Int64
	updated           chan struct{}
	refreshes         map[string]*refreshState
	refreshDenied     bool
	ready             bool

	steerThreadID string
	steerCancel   context.CancelFunc
	steerSeq      atomic.Uint64
}

func (w *watcher) watch(ctx context.Context) {
	backoff := time.Second
	loggedDisconnect := false
	for ctx.Err() == nil {
		client, err := t3.Connect(ctx, w.Host)
		if err == nil {
			w.generation++
			w.change(w.Name, func(h *hostHealth) { h.Denied = nil })
			connCtx, cancel := context.WithCancel(ctx)

			s := session{watcher: w, Client: client, ctx: connCtx, generation: w.generation, jobs: map[string]*job{}, steering: make(chan struct{}, 1), updated: make(chan struct{}), refreshes: map[string]*refreshState{}}
			stop := context.AfterFunc(connCtx, client.Close)
			err = s.subscribe()
			cancel()
			if stop() {
				client.Close()
			}
			s.workers.Wait()
			if s.snapshot {
				backoff = time.Second
			}
			if s.snapshot || s.ready {
				loggedDisconnect = false
			}
			if errors.Is(err, t3.ErrSnapshot) {
				w.valid = false
			}
		}
		if errors.Is(err, t3.ErrAuthBlocked) || errors.Is(err, t3.ErrProtocolBlocked) {
			slog.Error("host halted", "host", w.Name, "reason", err.Error())
			w.change(w.Name, func(h *hostHealth) { h.State = err.Error(); h.Reason = h.State })
			return
		}
		w.change(w.Name, func(h *hostHealth) { h.State = "disconnected"; h.Reason = "connection_lost" })
		if ctx.Err() == nil && !loggedDisconnect {
			slog.Warn("host disconnected", "host", w.Name, "reason", "connection_lost")
			loggedDisconnect = true
		}
		if !w.wait(ctx, w.jitter(backoff)) {
			return
		}
		backoff = min(time.Minute, backoff*2)
	}
}

func (s *session) subscribe() error {
	var payload any = struct{}{}
	if s.valid {
		payload = struct {
			After  int64 `json:"afterSequence"`
			Marker bool  `json:"requestCompletionMarker"`
		}{s.sequence, true}
	}
	if err := s.Subscribe(s.ctx, payload); err != nil {
		return err
	}
	return s.Read(s.ctx, func() { s.change(s.Name, func(h *hostHealth) { h.LastFrameAt = s.now() }) }, s.item, s.configItem, s.taskItem, s.taskExit)
}

func (s *session) taskItem(raw json.RawMessage) {
	var snap struct {
		Tasks []json.RawMessage
	}
	if json.Unmarshal(raw, &snap) != nil || snap.Tasks == nil {
		s.record(s.Name, "invalid_tasks")
		return
	}
	s.mu.Lock()
	s.tasks = snap.Tasks
	first := !s.tasksSeen
	s.tasksSeen = true
	synced := s.ready
	denied := s.tasksDenied
	s.mu.Unlock()
	if first && synced && !denied {
		s.requestSteering()
	}
}

func (s *session) taskExit(authDenied bool) {
	s.mu.Lock()
	s.tasks = nil
	s.tasksSeen = false
	if authDenied {
		s.tasksDenied = true
		s.tasksResub = false
		s.mu.Unlock()
		s.deny("tasks")
		return
	}
	s.tasksResub = true
	s.mu.Unlock()
	s.record(s.Name, "tasks_stream_exited")
}

type project struct{ ID, WorkspaceRoot string }

type shellEvent struct {
	Project                         project
	ProjectID                       string
	ResolvedRepositoryIdentityRoots *json.RawMessage
	Kind, Location, ThreadID        string
	Sequence, ThroughSequence       int64
	Thread                          json.RawMessage
	Patch                           map[string]json.RawMessage
	Snapshot                        struct {
		SnapshotSequence int64
		Projects         []project
		Threads          []json.RawMessage
	}
}

func (s *session) item(raw json.RawMessage) error {
	var e shellEvent
	if json.Unmarshal(raw, &e) != nil {
		return t3.ErrSnapshot
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	switch e.Kind {
	case "snapshot-required":
		return t3.ErrSnapshot
	case "snapshot":
		if e.ResolvedRepositoryIdentityRoots != nil {
			return nil
		}
		s.roots = map[string]string{}
		for _, p := range e.Snapshot.Projects {
			s.roots[p.ID] = p.WorkspaceRoot
		}
		rows := map[string]row{}
		for _, data := range e.Snapshot.Threads {
			var t thread
			if json.Unmarshal(data, &t) != nil || t.ID == "" {
				return t3.ErrSnapshot
			}
			rows[t.ID] = row{t, data}
		}
		old := s.rows
		s.rows = rows
		if s.steerCancel != nil {
			s.steerCancel()
		}
		for id, runID := range s.baseline {
			if r, ok := rows[id]; ok && r.LatestRunID != runID {
				delete(s.baseline, id)
			}
		}
		for id := range s.jobs {
			if _, ok := rows[id]; !ok {
				s.schedule(id)
			}
		}
		s.sequence = e.Snapshot.SnapshotSequence
		s.valid = true
		s.snapshot = true
		for id, r := range rows {
			if old == nil && r.Status == "failed" && r.LatestRunID != "" {
				s.baseline[id] = r.LatestRunID
			} else if old != nil && changed(old[id].thread, r.thread, s.serverNow()) {
				s.schedule(id)
			}
		}
		s.synchronized()
	case "project.updated":
		if s.roots == nil {
			return t3.ErrSnapshot
		}
		s.roots[e.Project.ID] = e.Project.WorkspaceRoot
	case "project.removed":
		delete(s.roots, e.ProjectID)
	case "synchronized":
		if !s.valid {
			return t3.ErrSnapshot
		}
		s.sequence = max(s.sequence, e.ThroughSequence)
		s.synchronized()
	case "thread.updated", "thread.patched", "thread.removed":
		id, data := e.ThreadID, e.Thread
		var t thread
		if e.Kind == "thread.updated" {
			if json.Unmarshal(data, &t) != nil {
				return t3.ErrSnapshot
			}
			id = t.ID
		}
		if id == "" || !s.valid {
			return t3.ErrSnapshot
		}
		if s.steerCancel != nil && id == s.steerThreadID {
			s.steerCancel()
		}
		previous, exists := s.rows[id]
		if e.Kind == "thread.removed" || e.Location != "active" {
			delete(s.rows, id)

			s.schedule(id)
			break
		}
		if e.Kind == "thread.patched" {
			if !exists {
				return t3.ErrSnapshot
			}
			var fields map[string]json.RawMessage
			if json.Unmarshal(previous.raw, &fields) != nil {
				return t3.ErrSnapshot
			}
			for k, v := range e.Patch {
				fields[k] = v
			}
			data, _ = json.Marshal(fields)
			if json.Unmarshal(data, &t) != nil || t.ID != id {
				return t3.ErrSnapshot
			}
		}
		s.rows[id] = row{t, data}
		if s.baseline[id] != t.LatestRunID {
			delete(s.baseline, id)
		}
		if changed(previous.thread, t, s.serverNow()) {
			s.schedule(id)
		}
	}
	s.sequence = max(s.sequence, e.Sequence)
	return nil
}

func changed(prev, next thread, now time.Time) bool {
	return prev.LatestRunID != next.LatestRunID || prev.Status != next.Status || prev.LastErrorClass != next.LastErrorClass || prev.ProviderInstanceID != next.ProviderInstanceID ||
		prev.eligible(now) != next.eligible(now)
}

func (s *session) synchronized() {
	s.shellSynced = true
	s.start()
}

func (s *session) start() {
	if !s.shellSynced || s.server.Environment.EnvironmentID == "" {
		return
	}
	s.ready = true
	s.wakeSkipped(quota.Discover(s.Host, s.server, s.serverNow()))
	recovery := s.journal.Threads(s.environment)
	for _, id := range recovery {
		delete(s.baseline, id)
	}
	for id := range s.pending {
		if !slices.Contains(recovery, id) {
			recovery = append(recovery, id)
		}
	}

	s.change(s.Name, func(h *hostHealth) { h.State = "watching"; h.Reason = "" })
	for _, id := range recovery {
		if s.jobs[id] == nil {
			s.schedule(id)
		}
	}

	if !s.steeringStarted {
		s.steeringStarted = true
		slog.Info("watching host", "host", s.Name)
		s.workers.Go(s.steer)
		s.workers.Go(func() {
			for s.wait(s.ctx, poolInterval) {
				s.requestSteering()
			}
		})
	}
	s.requestSteering()
}

func (s *session) schedule(id string) {
	s.pending[id] = true
	if !s.ready {
		return
	}
	if current := s.jobs[id]; current != nil {
		current.dirty = true
		if current.cancel != nil {
			current.cancel()
		}
		return
	}
	j := &job{}
	s.jobs[id] = j
	s.workers.Go(func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		for s.ctx.Err() == nil && s.generation == s.watcher.generation {
			t := s.rows[id].thread
			if t.WorktreePath == "" {
				t.WorktreePath = s.roots[t.ProjectID]
			}
			ctx, cancel := context.WithCancel(s.ctx)
			j.cancel = cancel
			j.dirty = false
			if runID, historical := s.baseline[id]; !historical || runID != t.LatestRunID {
				s.mu.Unlock()
				s.evaluate(ctx, id, t)
				s.mu.Lock()
			}
			cancel()
			if !j.dirty {
				break
			}
		}
		if s.ctx.Err() == nil && !j.dirty {
			delete(s.pending, id)
		}
		delete(s.jobs, id)
	})
}
