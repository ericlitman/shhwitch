package controller

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ericlitman/shhwitch/internal/config"
	"github.com/ericlitman/shhwitch/internal/journal"
	"github.com/ericlitman/shhwitch/internal/quota"
	"github.com/gorilla/websocket"
)

type fields = map[string]any
type peer struct {
	*testing.T
	*websocket.Conn
	streams map[string]string
}

func start(t *testing.T, dir string) (peer, func()) {
	t.Helper()
	p, _, stop := startWith(t, dir, nil)
	return p, stop
}

func startWith(t *testing.T, dir string, configure func(*Controller)) (peer, *Controller, func()) {
	t.Helper()
	conns := make(chan *websocket.Conn, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/auth/websocket-ticket" && r.Method == "POST" && r.Header.Get("Authorization") == "Bearer test" {
			_, _ = w.Write([]byte(`{"ticket":"a+b"}`))
			return
		}
		if r.URL.Path != "/ws" || r.URL.Query().Get("orchestrationProtocol") != "2" || r.URL.Query().Get("wsTicket") != "a+b" {
			http.Error(w, "bad handshake", 400)
			return
		}
		ws, err := new(websocket.Upgrader).Upgrade(w, r, nil)
		if err == nil {
			conns <- ws
		}
	}))
	j, err := journal.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	cfg := config.Config{Hosts: []config.Host{{Name: "test", BaseURL: srv.URL, Token: "test"}}}
	ctl := New(cfg, j)
	if configure != nil {
		configure(ctl)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { ctl.Run(ctx); close(done) }()
	stop := sync.OnceFunc(func() { cancel(); <-done; srv.Close(); _ = j.Close() })
	t.Cleanup(stop)
	p := peer{T: t, streams: map[string]string{}}
	select {
	case p.Conn = <-conns:
	case <-time.After(5 * time.Second):
		t.Fatal("no connection")
	}
	t.Cleanup(func() { _ = p.Close() })
	if err := p.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		req := p.read()
		p.streams[req["tag"].(string)] = req["id"].(string)
	}
	if p.streams["subscribeServerConfig"] == "" || p.streams["orchestration.subscribeShell"] == "" || p.streams["scheduledTasks.subscribe"] == "" {
		t.Fatal(p.streams)
	}
	return p, ctl, stop
}

type waitGate struct {
	mu      sync.Mutex
	waiters []chan struct{}
	added   chan struct{}
}

func newWaitGate() *waitGate {
	return &waitGate{added: make(chan struct{}, 16)}
}

func (g *waitGate) wait(ctx context.Context, _ time.Duration) bool {
	ch := make(chan struct{})
	g.mu.Lock()
	g.waiters = append(g.waiters, ch)
	g.mu.Unlock()
	select {
	case g.added <- struct{}{}:
	default:
	}
	select {
	case <-ctx.Done():
		return false
	case <-ch:
		return true
	}
}

func (g *waitGate) waitFor(t *testing.T, n int) {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		g.mu.Lock()
		count := len(g.waiters)
		g.mu.Unlock()
		if count >= n {
			return
		}
		select {
		case <-g.added:
		case <-deadline:
			t.Fatalf("timed out waiting for %d waiters (have %d)", n, count)
		}
	}
}

func (g *waitGate) release() {
	g.mu.Lock()
	list := g.waiters
	g.waiters = nil
	g.mu.Unlock()
	for _, ch := range list {
		close(ch)
	}
}

func hasDecision(ctl *Controller, reason string) bool {
	ctl.health.mu.Lock()
	defer ctl.health.mu.Unlock()
	for _, d := range ctl.health.decisions {
		if d.Reason == reason {
			return true
		}
	}
	return false
}

func waitDecision(t *testing.T, ctl *Controller, reason string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if hasDecision(ctl, reason) {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("timed out waiting for decision %q", reason)
}

func antigravityProvider(id string, checked time.Time, geminiUsed, thirdPartyUsed float64, geminiReset *time.Time) fields {
	gemini := fields{"id": "gemini-weekly", "kind": "weekly", "usedPercent": geminiUsed}
	if geminiReset != nil {
		gemini["resetsAt"] = *geminiReset
	}
	return fields{
		"instanceId": id, "driver": "antigravity", "enabled": true, "installed": true, "status": "ready",
		"auth":        fields{"status": "authenticated", "email": id + "@example.org"},
		"models":      []fields{{"slug": "gemini-pro", "isDefault": true}},
		"usageLimits": fields{"checkedAt": checked, "zeroSpendCap": true, "windows": []fields{gemini, {"id": "3p-weekly", "kind": "weekly", "usedPercent": thirdPartyUsed}}},
	}
}

func (p peer) read() fields {
	p.Helper()
	var msg fields
	if err := p.ReadJSON(&msg); err != nil {
		p.Fatal(err)
	}
	return msg
}

func (p peer) send(v fields) {
	p.Helper()
	if err := p.WriteJSON(v); err != nil {
		p.Fatal(err)
	}
}

func (p peer) chunk(stream string, items ...fields) {
	p.Helper()
	p.send(fields{"_tag": "Chunk", "requestId": p.streams[stream], "values": items})
}

func (p peer) reply(req fields, value any) {
	p.Helper()
	p.send(fields{"_tag": "Exit", "requestId": req["id"], "exit": fields{"_tag": "Success", "value": value}})
}

func provider(id, driver, model string, checked time.Time, used int) fields {
	return fields{"instanceId": id, "driver": driver, "enabled": true, "installed": true, "status": "ready",
		"auth":        fields{"status": "authenticated", "email": id + "@example.org"},
		"models":      []fields{{"slug": model, "isDefault": true}},
		"usageLimits": fields{"checkedAt": checked, "zeroSpendCap": true, "windows": []fields{{"id": "gemini-weekly", "kind": "weekly", "usedPercent": used}}},
	}
}

func serverConfig(providers []fields, settings fields) fields {
	return fields{"environment": fields{"environmentId": "env"}, "serverTime": time.Now(), "providers": providers, "settings": settings}
}

func TestRecoveryAcrossRestart(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "state")
	var frozen string
	for pass := range 2 {
		p, stop := start(t, dir)
		now := time.Now().UTC()
		providers := []fields{provider("source", "antigravity", "gemini-pro", now.Add(-time.Minute), 10), provider("target", "antigravity", "gemini-pro", now, 50)}
		if pass == 0 {
			providers[0]["usageLimits"].(fields)["unavailable"] = fields{"reason": "probeFailed"}
		}
		cfg := serverConfig(providers, fields{})
		p.chunk("subscribeServerConfig", fields{"type": "snapshot", "config": cfg})
		p.chunk("scheduledTasks.subscribe", fields{"tasks": []fields{}})
		reset := now.Add(time.Hour)
		failed := fields{"id": "thread", "providerInstanceId": "source", "status": "failed", "lastErrorClass": "usage_limit", "latestRunId": "run", "snoozedUntil": reset,
			"limitRecovery":          fields{"snooze": true, "runId": "run", "resetAt": reset},
			"pendingBackgroundTasks": []fields{{"taskId": "pull-request-watch:123", "kind": "monitor"}}}
		shell := "orchestration.subscribeShell"
		if pass == 0 {
			p.chunk(shell, fields{"kind": "snapshot", "snapshot": fields{"threads": []fields{{"id": "thread", "status": "running"}}}},
				fields{"kind": "snapshot", "resolvedRepositoryIdentityRoots": []string{"repo"}, "snapshot": fields{"threads": []fields{}}},
				fields{"kind": "thread.patched", "location": "active", "threadId": "thread", "patch": failed, "sequence": 1})
		} else {
			p.chunk(shell, fields{"kind": "snapshot", "snapshot": fields{"threads": []fields{failed}}})
		}
		projection := fields{"thread": failed, "runs": []fields{{"id": "run", "status": "failed", "providerInstanceId": "source", "rootNodeId": "node", "completedAt": now.Add(-time.Second), "modelSelection": fields{"instanceId": "source", "model": "default", "options": fields{"effort": "high"}}}},
			"runtimeRequests": []fields{}, "turnItems": []fields{{"type": "error", "status": "failed", "nodeId": "node", "runId": "run", "failure": fields{"class": "usage_limit"}}}}
		refreshed := false
		for {
			req := p.read()
			if req["_tag"] == "Ack" {
				continue
			}
			switch req["tag"] {
			case "orchestration.getThreadProjection":
				p.reply(req, projection)
			case "orchestration.getThreadFamily":
				p.reply(req, fields{"threads": []fields{failed}})
			case "server.refreshProviders":
				payload := req["payload"].(fields)
				if refreshed || payload["instanceId"] != "source" || payload["fresh"] != true || payload["limitsOnly"] != true {
					t.Fatal(payload)
				}
				refreshed = true
				if pass == 0 {
					p.reply(req, fields{"providers": []fields{}})
				}
				providers[0] = provider("source", "antigravity", "gemini-pro", now, 100)
				p.chunk("subscribeServerConfig", fields{"type": "providerStatuses", "payload": fields{"providers": providers}})
				if pass == 1 {
					p.reply(req, fields{"providers": []fields{}})
				}
			case "server.getConfig":
				p.reply(req, cfg)
			case "orchestration.dispatchCommand":
				cmd := req["payload"].(fields)
				model := cmd["modelSelection"].(fields)
				hash := journal.Key("env", "thread", "run")
				if !refreshed || cmd["commandId"] != "shhwitch-cmd:"+hash || cmd["messageId"] != "shhwitch-msg:"+hash || cmd["manualContinuationOfRunId"] != "run" || model["instanceId"] != "target" || model["model"] != "gemini-pro" || model["options"].(fields)["effort"] != "high" {
					t.Fatal(cmd)
				}
				if pass == 0 {
					frozen = string(encoded(cmd))
				} else if string(encoded(cmd)) != frozen {
					t.Fatal("retry changed dispatch")
				}
				stop()
				goto stopped
			default:
				t.Fatal(req)
			}
		}
	stopped:
	}
}

func TestPersistentProbeFailureCannotConfirmExhaustion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := session{
			watcher:   &watcher{Controller: New(config.Config{}, nil)},
			updated:   make(chan struct{}),
			refreshes: map[string]*refreshState{"source": {fresh: true}},
		}
		now := time.Now()
		source := provider("source", "codex", "gpt", now.Add(-time.Minute), 100)
		limits := source["usageLimits"].(fields)
		limits["unavailable"] = fields{"reason": "probeFailed"}
		cfg := serverConfig([]fields{source}, fields{})
		if err := s.configItem(encoded(fields{"type": "snapshot", "config": cfg})); err != nil {
			t.Fatal(err)
		}
		snap, _ := s.current()
		limits["checkedAt"] = now
		if err := s.configItem(encoded(fields{"type": "providerStatuses", "payload": cfg})); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if s.confirm(ctx, snap.Accounts["source"], "gpt", now, nil) {
			t.Fatal("failed probe confirmed exhaustion")
		}
	})
}

func TestSteeringAndCorruptJournal(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "journal.json"), []byte("{"), 0600); err != nil {
		t.Fatal(err)
	}
	p, _ := start(t, dir)
	now := time.Now()
	providers := []fields{provider("a", "codex", "gpt", now, 100), provider("b", "codex", "gpt", now, 80), provider("c", "codex", "gpt", now, 80), provider("d", "codex", "gpt", now, 10), provider("paid", "codex", "gpt", now, 99), provider("x", "claudeAgent", "opus", now, 100), provider("y", "claudeAgent", "opus", now, 30)}
	providers[1]["auth"].(fields)["workspaceId"] = "w"
	providers[2]["auth"].(fields)["email"] = "b@example.org"
	providers[4]["auth"].(fields)["type"] = "apiKey"
	sel := fields{"instanceId": "a", "model": "gpt"}
	settings := fields{"defaultModelSelection": sel, "fallbackModelSelection": sel, "favorites": []fields{{"provider": "x", "model": "opus"}, {"provider": "y", "model": "opus"}}}
	p.send(fields{"_tag": "Ping"})
	if p.read()["_tag"] != "Pong" {
		t.Fatal("missing pong")
	}
	p.chunk("subscribeServerConfig", fields{"type": "snapshot", "config": serverConfig(providers, settings)})
	p.chunk("scheduledTasks.subscribe", fields{"tasks": []fields{{"id": "task", "enabled": true, "schedule": fields{"type": "webhook", "signature": fields{"header": "foo", "secret": "omit"}}, "modelSelection": sel}}})
	p.chunk("orchestration.subscribeShell", fields{"kind": "snapshot", "snapshot": fields{"threads": []fields{{"id": "idle", "status": "completed", "providerInstanceId": "a", "modelSelection": sel}}}})
	updated := false
	for {
		req := p.read()
		if req["_tag"] == "Ack" {
			continue
		}
		switch req["tag"] {
		case "server.getSettings":
			p.reply(req, settings)
		case "server.updateSettings":
			patch := req["payload"].(fields)["patch"].(fields)
			favorites := patch["favorites"].([]any)
			if patch["defaultModelSelection"].(fields)["instanceId"] != "b" || patch["fallbackModelSelection"].(fields)["instanceId"] != "d" || len(favorites) != 1 || favorites[0].(fields)["provider"] != "y" {
				t.Fatal(patch)
			}
			updated = true
			p.send(fields{"_tag": "Exit", "requestId": req["id"], "exit": fields{"_tag": "Failure", "cause": []fields{{"error": fields{"_tag": "EnvironmentAuthorizationError"}}}}})
		case "scheduledTasks.upsert":
			payload := req["payload"].(fields)
			if !updated || payload["requireExisting"] != true || payload["modelSelection"].(fields)["instanceId"] != "b" || strings.Contains(string(encoded(payload)), "omit") {
				t.Fatal(payload)
			}
			p.reply(req, fields{})
			return
		default:
			t.Fatal(req)
		}
	}
}

func TestIdleSteeringRespectsSnoozeAndRefreshesAgingLogin(t *testing.T) {
	p, _ := start(t, filepath.Join(t.TempDir(), "state"))
	now := time.Now()
	accounts := []fields{provider("a", "codex", "gpt", now, 100), provider("b", "codex", "gpt", now, 50), provider("old", "codex", "gpt", now.Add(-6*time.Minute), 99)}
	accounts[2]["usageLimits"].(fields)["unavailable"] = fields{"reason": "probeFailed"}
	p.chunk("subscribeServerConfig", fields{"type": "snapshot", "config": serverConfig(accounts, fields{})})
	p.chunk("scheduledTasks.subscribe", fields{"tasks": []fields{}})
	sel := fields{"instanceId": "a", "model": "gpt"}
	threads := []fields{
		{"id": "admin", "status": "completed", "providerInstanceId": "a", "modelSelection": sel, "snoozedUntil": now.Add(time.Hour)},
		{"id": "idle", "status": "completed", "providerInstanceId": "a", "modelSelection": sel},
		{"id": "history", "status": "failed", "lastErrorClass": "usage_limit", "latestRunId": "historical", "providerInstanceId": "a", "modelSelection": sel},
	}
	p.chunk("orchestration.subscribeShell", fields{"kind": "snapshot", "snapshot": fields{"threads": threads}})
	steered, refresh := false, false
	acked := map[string]bool{}
	for !steered || !refresh || len(acked) < 3 {
		req := p.read()
		if req["_tag"] == "Ack" {
			acked[req["requestId"].(string)] = true
			continue
		}
		payload := req["payload"].(fields)
		switch req["tag"] {
		case "server.refreshProviders":
			if payload["fresh"] != false || payload["instanceId"] != "old" || payload["limitsOnly"] != true {
				t.Fatal(payload)
			}
			refresh = true
		case "orchestration.dispatchCommand":
			if payload["type"] != "thread.model-selection.set" || payload["threadId"] != "idle" || !strings.HasPrefix(payload["commandId"].(string), "shhwitch-steer:test:idle:") || payload["modelSelection"].(fields)["instanceId"] != "b" {
				t.Fatal(payload)
			}
			steered = true
		default:
			t.Fatal(req)
		}
		p.reply(req, fields{})
	}
	for _, id := range p.streams {
		if !acked[id] {
			t.Fatal("unacknowledged stream", id)
		}
	}
}

func TestThreadsOwnedElsewhereAreLeftAlone(t *testing.T) {
	now := time.Now()
	for _, tc := range []struct {
		name    string
		lineage fields
		want    bool
	}{
		{"ordinary", fields{"parentThreadId": nil, "relationshipToParent": nil, "rootThreadId": "thread"}, true},
		{"subagent", fields{"parentThreadId": "parent", "relationshipToParent": "subagent", "rootThreadId": "parent"}, false},
		{"workflow agent", fields{"parentThreadId": nil, "relationshipToParent": nil, "rootThreadId": "thread", "workflowStep": true}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var failed, idle thread
			if err := json.Unmarshal(encoded(fields{"id": "thread", "status": "failed", "lastErrorClass": "usage_limit", "latestRunId": "run", "lineage": tc.lineage}), &failed); err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal(encoded(fields{"id": "thread", "status": "completed", "latestRunId": "run", "lineage": tc.lineage}), &idle); err != nil {
				t.Fatal(err)
			}
			if got := failed.eligible(now); got != tc.want {
				t.Errorf("eligible = %v, want %v", got, tc.want)
			}
			if got := idle.steerable(now); got != tc.want {
				t.Errorf("steerable = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestReplayKeepsSubscriptionSiblingOfMeteredTarget(t *testing.T) {
	now := time.Now()
	providers := []fields{provider("source", "codex", "gpt", now, 100), provider("paid", "codex", "gpt", now, 10), provider("sibling", "codex", "gpt", now, 10)}
	providers[1]["auth"].(fields)["type"] = "apiKey"
	for _, p := range providers[1:] {
		p["auth"].(fields)["email"] = "shared@example.org"
	}
	var cfg quota.ServerConfig
	if err := json.Unmarshal(encoded(serverConfig(providers, fields{})), &cfg); err != nil {
		t.Fatal(err)
	}
	snap := quota.Discover(config.Host{AllowMeteredInstances: []string{"paid"}}, cfg, now)
	excluded := map[string]bool{snap.Accounts["source"].Key: true}
	pinTarget(snap, excluded, journal.Intent{TargetInstanceID: "paid", TargetAccount: snap.Accounts["paid"].Key})
	if got := quota.Plan(quota.Selection{InstanceID: "source", Model: "gpt"}, "", "recovery", excluded, snap); got.ID == "paid" {
		t.Fatal("metered replay hid a recovered subscription sibling")
	}
}

func TestConfirmDelayedRetryRefreshesAndSwitches(t *testing.T) {
	gate := newWaitGate()
	p, _, stop := startWith(t, filepath.Join(t.TempDir(), "state"), func(ctl *Controller) {
		ctl.wait = gate.wait
	})
	now := time.Now().UTC()
	providers := []fields{
		provider("source", "antigravity", "gemini-pro", now.Add(-time.Minute), 10),
		provider("target", "antigravity", "gemini-pro", now, 50),
	}
	p.chunk("subscribeServerConfig", fields{"type": "snapshot", "config": serverConfig(providers, fields{})})
	p.chunk("scheduledTasks.subscribe", fields{"tasks": []fields{}})
	failed1 := fields{"id": "thread1", "providerInstanceId": "source", "status": "failed", "lastErrorClass": "usage_limit", "latestRunId": "run1"}
	failed2 := fields{"id": "thread2", "providerInstanceId": "source", "status": "failed", "lastErrorClass": "usage_limit", "latestRunId": "run2"}
	p.chunk("orchestration.subscribeShell",
		fields{"kind": "snapshot", "snapshot": fields{"threads": []fields{{"id": "thread1", "status": "running"}, {"id": "thread2", "status": "running"}}}},
		fields{"kind": "thread.patched", "location": "active", "threadId": "thread1", "patch": failed1, "sequence": 1},
	)
	projFor := func(id, runID string, row fields) fields {
		return fields{
			"thread": row,
			"runs": []fields{{
				"id": runID, "status": "failed", "providerInstanceId": "source", "rootNodeId": "node",
				"completedAt":    now.Add(-time.Second),
				"modelSelection": fields{"instanceId": "source", "model": "gemini-pro"},
			}},
			"runtimeRequests": []fields{},
			"turnItems":       []fields{{"type": "error", "status": "failed", "nodeId": "node", "runId": runID, "failure": fields{"class": "usage_limit"}}},
		}
	}
	refreshes := 0
	getConfigs := 0
	for {
		req := p.read()
		if req["_tag"] == "Ack" {
			continue
		}
		switch req["tag"] {
		case "orchestration.getThreadProjection":
			if req["payload"].(fields)["threadId"] == "thread1" {
				p.reply(req, projFor("thread1", "run1", failed1))
			} else {
				p.reply(req, projFor("thread2", "run2", failed2))
			}
		case "orchestration.getThreadFamily":
			if req["payload"].(fields)["threadId"] == "thread1" {
				p.reply(req, fields{"threads": []fields{failed1}})
			} else {
				p.reply(req, fields{"threads": []fields{failed2}})
			}
		case "server.refreshProviders":
			payload := req["payload"].(fields)
			if payload["instanceId"] != "source" || payload["fresh"] != true || payload["limitsOnly"] != true {
				t.Fatal(payload)
			}
			refreshes++
			p.reply(req, fields{"providers": []fields{}})
			switch refreshes {
			case 1:
				providers[0] = provider("source", "antigravity", "gemini-pro", now, 10)
				p.chunk("subscribeServerConfig", fields{"type": "providerStatuses", "payload": fields{"providers": providers}})
			case 2:
			case 3:
				providers[0] = provider("source", "antigravity", "gemini-pro", now.Add(time.Second), 100)
				p.chunk("subscribeServerConfig", fields{"type": "providerStatuses", "payload": fields{"providers": providers}})
			default:
				t.Fatalf("unexpected refresh count %d", refreshes)
			}
		case "server.getConfig":
			getConfigs++
			p.reply(req, serverConfig(providers, fields{}))
			switch getConfigs {
			case 1:
				gate.waitFor(t, 2)
				p.chunk("orchestration.subscribeShell", fields{"kind": "thread.patched", "location": "active", "threadId": "thread2", "patch": failed2, "sequence": 2})
			case 2:
				time.Sleep(5 * time.Millisecond)
				gate.release()
			}
		case "orchestration.dispatchCommand":
			cmd := req["payload"].(fields)
			p.reply(req, fields{})
			if refreshes != 3 {
				t.Fatalf("dispatched after %d refreshes, want 3", refreshes)
			}
			if cmd["modelSelection"].(fields)["instanceId"] != "target" {
				t.Fatal(cmd)
			}
			if cmd["threadId"] == "thread1" {
				stop()
				return
			}
		default:
			t.Fatal(req)
		}
	}
}

func TestConfirmDelayedRetrySkipsTransientRateLimit(t *testing.T) {
	gate := newWaitGate()
	p, ctl, stop := startWith(t, filepath.Join(t.TempDir(), "state"), func(ctl *Controller) {
		ctl.wait = gate.wait
	})
	now := time.Now().UTC()
	providers := []fields{
		provider("source", "antigravity", "gemini-pro", now.Add(-time.Minute), 10),
		provider("target", "antigravity", "gemini-pro", now, 50),
	}
	p.chunk("subscribeServerConfig", fields{"type": "snapshot", "config": serverConfig(providers, fields{})})
	p.chunk("scheduledTasks.subscribe", fields{"tasks": []fields{}})
	failed := fields{"id": "thread", "providerInstanceId": "source", "status": "failed", "lastErrorClass": "usage_limit", "latestRunId": "run"}
	p.chunk("orchestration.subscribeShell",
		fields{"kind": "snapshot", "snapshot": fields{"threads": []fields{{"id": "thread", "status": "running"}}}},
		fields{"kind": "thread.patched", "location": "active", "threadId": "thread", "patch": failed, "sequence": 1},
	)
	proj := fields{
		"thread": failed,
		"runs": []fields{{
			"id": "run", "status": "failed", "providerInstanceId": "source", "rootNodeId": "node",
			"completedAt":    now.Add(-time.Second),
			"modelSelection": fields{"instanceId": "source", "model": "gemini-pro"},
		}},
		"runtimeRequests": []fields{},
		"turnItems":       []fields{{"type": "error", "status": "failed", "nodeId": "node", "runId": "run", "failure": fields{"class": "usage_limit"}}},
	}
	refreshes := 0
	for refreshes < 2 {
		req := p.read()
		if req["_tag"] == "Ack" {
			continue
		}
		switch req["tag"] {
		case "orchestration.getThreadProjection":
			p.reply(req, proj)
		case "orchestration.getThreadFamily":
			p.reply(req, fields{"threads": []fields{failed}})
		case "server.refreshProviders":
			payload := req["payload"].(fields)
			if payload["instanceId"] != "source" || payload["fresh"] != true || payload["limitsOnly"] != true {
				t.Fatal(payload)
			}
			refreshes++
			p.reply(req, fields{"providers": []fields{}})
			providers[0] = provider("source", "antigravity", "gemini-pro", now.Add(time.Duration(refreshes-1)*time.Second), 10)
			p.chunk("subscribeServerConfig", fields{"type": "providerStatuses", "payload": fields{"providers": providers}})
			if refreshes == 1 {
				gate.waitFor(t, 2)
				gate.release()
			}
		case "server.getConfig":
			p.reply(req, serverConfig(providers, fields{}))
		default:
			t.Fatal(req)
		}
	}
	waitDecision(t, ctl, "transient_rate_limit_skipped")
	p.send(fields{"_tag": "Ping"})
	for {
		req := p.read()
		if req["_tag"] == "Ack" {
			continue
		}
		if req["_tag"] == "Pong" {
			stop()
			return
		}
		if req["tag"] == "server.getConfig" {
			p.reply(req, serverConfig(providers, fields{}))
			continue
		}
		t.Fatal(req)
	}
}

func TestLateExhaustionReevaluatesAfterTransientSkip(t *testing.T) {
	gate := newWaitGate()
	p, ctl, stop := startWith(t, filepath.Join(t.TempDir(), "state"), func(ctl *Controller) {
		ctl.wait = gate.wait
	})
	now := time.Now().UTC()
	reset := now.Add(time.Hour)
	providers := []fields{
		antigravityProvider("source", now.Add(-time.Minute), 10, 12.3, nil),
		antigravityProvider("target", now, 50, 20, nil),
	}
	p.chunk("subscribeServerConfig", fields{"type": "snapshot", "config": serverConfig(providers, fields{})})
	p.chunk("scheduledTasks.subscribe", fields{"tasks": []fields{}})
	failed := fields{"id": "thread", "providerInstanceId": "source", "status": "failed", "lastErrorClass": "usage_limit", "latestRunId": "run"}
	p.chunk("orchestration.subscribeShell",
		fields{"kind": "snapshot", "snapshot": fields{"threads": []fields{{"id": "thread", "status": "running"}}}},
		fields{"kind": "thread.patched", "location": "active", "threadId": "thread", "patch": failed, "sequence": 1},
	)
	proj := fields{
		"thread": failed,
		"runs": []fields{{
			"id": "run", "status": "failed", "providerInstanceId": "source", "rootNodeId": "node",
			"completedAt":    now.Add(-time.Second),
			"modelSelection": fields{"instanceId": "source", "model": "gemini-pro"},
		}},
		"runtimeRequests": []fields{},
		"turnItems":       []fields{{"type": "error", "status": "failed", "nodeId": "node", "runId": "run", "failure": fields{"class": "usage_limit", "resetAt": reset}}},
	}
	refreshes := 0
	for refreshes < 2 {
		req := p.read()
		if req["_tag"] == "Ack" {
			continue
		}
		switch req["tag"] {
		case "orchestration.getThreadProjection":
			p.reply(req, proj)
		case "orchestration.getThreadFamily":
			p.reply(req, fields{"threads": []fields{failed}})
		case "server.refreshProviders":
			refreshes++
			p.reply(req, fields{"providers": []fields{}})
			providers[0] = antigravityProvider("source", now.Add(time.Duration(refreshes-1)*time.Second), 10, 12.3+0.1*float64(refreshes-1), nil)
			p.chunk("subscribeServerConfig", fields{"type": "providerStatuses", "payload": fields{"providers": providers}})
			if refreshes == 1 {
				gate.waitFor(t, 2)
				gate.release()
			}
		case "server.getConfig":
			p.reply(req, serverConfig(providers, fields{}))
		default:
			t.Fatal(req)
		}
	}
	waitDecision(t, ctl, "transient_rate_limit_skipped")
	drain := func() {
		p.send(fields{"_tag": "Ping"})
		for {
			req := p.read()
			if req["_tag"] == "Ack" {
				continue
			}
			if req["_tag"] == "Pong" {
				return
			}
			if req["tag"] == "server.getConfig" {
				p.reply(req, serverConfig(providers, fields{}))
				continue
			}
			t.Fatal(req)
		}
	}
	drain()

	providers[0] = antigravityProvider("source", now.Add(2*time.Second), 50, 12.5, nil)
	p.chunk("subscribeServerConfig", fields{"type": "providerStatuses", "payload": fields{"providers": providers}})
	drain()

	providers[0] = antigravityProvider("source", now.Add(3*time.Second), 100, 12.6, &reset)
	p.chunk("subscribeServerConfig", fields{"type": "providerStatuses", "payload": fields{"providers": providers}})
	for {
		req := p.read()
		if req["_tag"] == "Ack" {
			continue
		}
		switch req["tag"] {
		case "orchestration.getThreadProjection":
			p.reply(req, proj)
		case "orchestration.getThreadFamily":
			p.reply(req, fields{"threads": []fields{failed}})
		case "orchestration.dispatchCommand":
			cmd := req["payload"].(fields)
			if cmd["threadId"] != "thread" || cmd["modelSelection"].(fields)["instanceId"] != "target" {
				t.Fatal(cmd)
			}
			p.reply(req, fields{})
			stop()
			return
		default:
			t.Fatal(req)
		}
	}
}

func TestLateExhaustionIgnoresMismatchedAndElapsedReset(t *testing.T) {
	t.Run("mismatched_reset", func(t *testing.T) {
		gate := newWaitGate()
		p, ctl, stop := startWith(t, filepath.Join(t.TempDir(), "state"), func(ctl *Controller) {
			ctl.wait = gate.wait
		})
		now := time.Now().UTC()
		reset := now.Add(time.Hour)
		mismatch := now.Add(5 * time.Hour)
		providers := []fields{
			antigravityProvider("source", now.Add(-time.Minute), 10, 12.3, nil),
			antigravityProvider("target", now, 50, 20, nil),
		}
		p.chunk("subscribeServerConfig", fields{"type": "snapshot", "config": serverConfig(providers, fields{})})
		p.chunk("scheduledTasks.subscribe", fields{"tasks": []fields{}})
		failed := fields{"id": "thread", "providerInstanceId": "source", "status": "failed", "lastErrorClass": "usage_limit", "latestRunId": "run"}
		p.chunk("orchestration.subscribeShell",
			fields{"kind": "snapshot", "snapshot": fields{"threads": []fields{{"id": "thread", "status": "running"}}}},
			fields{"kind": "thread.patched", "location": "active", "threadId": "thread", "patch": failed, "sequence": 1},
		)
		proj := fields{
			"thread": failed,
			"runs": []fields{{
				"id": "run", "status": "failed", "providerInstanceId": "source", "rootNodeId": "node",
				"completedAt":    now.Add(-time.Second),
				"modelSelection": fields{"instanceId": "source", "model": "gemini-pro"},
			}},
			"runtimeRequests": []fields{},
			"turnItems":       []fields{{"type": "error", "status": "failed", "nodeId": "node", "runId": "run", "failure": fields{"class": "usage_limit", "resetAt": reset}}},
		}
		refreshes := 0
		for refreshes < 2 {
			req := p.read()
			if req["_tag"] == "Ack" {
				continue
			}
			switch req["tag"] {
			case "orchestration.getThreadProjection":
				p.reply(req, proj)
			case "orchestration.getThreadFamily":
				p.reply(req, fields{"threads": []fields{failed}})
			case "server.refreshProviders":
				refreshes++
				p.reply(req, fields{"providers": []fields{}})
				providers[0] = antigravityProvider("source", now.Add(time.Duration(refreshes-1)*time.Second), 10, 12.3, nil)
				p.chunk("subscribeServerConfig", fields{"type": "providerStatuses", "payload": fields{"providers": providers}})
				if refreshes == 1 {
					gate.waitFor(t, 2)
					gate.release()
				}
			case "server.getConfig":
				p.reply(req, serverConfig(providers, fields{}))
			default:
				t.Fatal(req)
			}
		}
		waitDecision(t, ctl, "transient_rate_limit_skipped")
		p.send(fields{"_tag": "Ping"})
		for {
			req := p.read()
			if req["_tag"] == "Ack" {
				continue
			}
			if req["_tag"] == "Pong" {
				break
			}
			if req["tag"] == "server.getConfig" {
				p.reply(req, serverConfig(providers, fields{}))
				continue
			}
			t.Fatal(req)
		}

		providers[0] = antigravityProvider("source", now.Add(2*time.Second), 100, 12.3, &mismatch)
		p.chunk("subscribeServerConfig", fields{"type": "providerStatuses", "payload": fields{"providers": providers}})
		for refreshes < 3 {
			req := p.read()
			if req["_tag"] == "Ack" {
				continue
			}
			switch req["tag"] {
			case "orchestration.getThreadProjection":
				p.reply(req, proj)
			case "orchestration.getThreadFamily":
				p.reply(req, fields{"threads": []fields{failed}})
			case "server.refreshProviders":
				refreshes++
				p.reply(req, fields{"providers": []fields{}})
				providers[0] = antigravityProvider("source", now.Add(3*time.Second), 100, 12.3, &mismatch)
				p.chunk("subscribeServerConfig", fields{"type": "providerStatuses", "payload": fields{"providers": providers}})
			case "server.getConfig":
				p.reply(req, serverConfig(providers, fields{}))
			default:
				t.Fatal(req)
			}
		}
		p.send(fields{"_tag": "Ping"})
		for {
			req := p.read()
			if req["_tag"] == "Ack" {
				continue
			}
			if req["_tag"] == "Pong" {
				stop()
				return
			}
			if req["tag"] == "server.getConfig" {
				p.reply(req, serverConfig(providers, fields{}))
				continue
			}
			t.Fatal(req)
		}
	})

	t.Run("elapsed_reset", func(t *testing.T) {
		gate := newWaitGate()
		base := time.Now().UTC()
		var clockMu sync.Mutex
		currentNow := base
		nowFn := func() time.Time {
			clockMu.Lock()
			defer clockMu.Unlock()
			return currentNow
		}
		p, ctl, stop := startWith(t, filepath.Join(t.TempDir(), "state"), func(ctl *Controller) {
			ctl.wait = gate.wait
			ctl.now = nowFn
		})
		reset := base.Add(time.Hour)
		future := base.Add(5 * time.Hour)
		providers := []fields{
			antigravityProvider("source", base.Add(-time.Minute), 10, 12.3, nil),
			antigravityProvider("target", base, 50, 20, nil),
		}
		cfg := serverConfig(providers, fields{})
		cfg["serverTime"] = base
		p.chunk("subscribeServerConfig", fields{"type": "snapshot", "config": cfg})
		p.chunk("scheduledTasks.subscribe", fields{"tasks": []fields{}})
		failed := fields{"id": "thread", "providerInstanceId": "source", "status": "failed", "lastErrorClass": "usage_limit", "latestRunId": "run"}
		p.chunk("orchestration.subscribeShell",
			fields{"kind": "snapshot", "snapshot": fields{"threads": []fields{{"id": "thread", "status": "running"}}}},
			fields{"kind": "thread.patched", "location": "active", "threadId": "thread", "patch": failed, "sequence": 1},
		)
		proj := fields{
			"thread": failed,
			"runs": []fields{{
				"id": "run", "status": "failed", "providerInstanceId": "source", "rootNodeId": "node",
				"completedAt":    base.Add(-time.Second),
				"modelSelection": fields{"instanceId": "source", "model": "gemini-pro"},
			}},
			"runtimeRequests": []fields{},
			"turnItems":       []fields{{"type": "error", "status": "failed", "nodeId": "node", "runId": "run", "failure": fields{"class": "usage_limit", "resetAt": reset}}},
		}
		refreshes := 0
		for refreshes < 2 {
			req := p.read()
			if req["_tag"] == "Ack" {
				continue
			}
			switch req["tag"] {
			case "orchestration.getThreadProjection":
				p.reply(req, proj)
			case "orchestration.getThreadFamily":
				p.reply(req, fields{"threads": []fields{failed}})
			case "server.refreshProviders":
				refreshes++
				p.reply(req, fields{"providers": []fields{}})
				providers[0] = antigravityProvider("source", base.Add(time.Duration(refreshes-1)*time.Second), 10, 12.3, nil)
				p.chunk("subscribeServerConfig", fields{"type": "providerStatuses", "payload": fields{"providers": providers}})
				if refreshes == 1 {
					gate.waitFor(t, 2)
					gate.release()
				}
			case "server.getConfig":
				cfg = serverConfig(providers, fields{})
				cfg["serverTime"] = nowFn()
				p.reply(req, cfg)
			default:
				t.Fatal(req)
			}
		}
		waitDecision(t, ctl, "transient_rate_limit_skipped")
		p.send(fields{"_tag": "Ping"})
		for {
			req := p.read()
			if req["_tag"] == "Ack" {
				continue
			}
			if req["_tag"] == "Pong" {
				break
			}
			if req["tag"] == "server.getConfig" {
				cfg = serverConfig(providers, fields{})
				cfg["serverTime"] = nowFn()
				p.reply(req, cfg)
				continue
			}
			t.Fatal(req)
		}

		later := base.Add(2 * time.Hour)
		clockMu.Lock()
		currentNow = later
		clockMu.Unlock()
		providers[0] = antigravityProvider("source", later, 100, 12.3, &future)
		providers[1] = antigravityProvider("target", later, 50, 20, nil)
		p.chunk("subscribeServerConfig", fields{"type": "providerStatuses", "payload": fields{"providers": providers}})
		gotFamily := false
		for !gotFamily {
			req := p.read()
			if req["_tag"] == "Ack" {
				continue
			}
			switch req["tag"] {
			case "orchestration.getThreadProjection":
				p.reply(req, proj)
			case "orchestration.getThreadFamily":
				p.reply(req, fields{"threads": []fields{failed}})
				gotFamily = true
			default:
				t.Fatal(req)
			}
		}
		p.send(fields{"_tag": "Ping"})
		for {
			req := p.read()
			if req["_tag"] == "Ack" {
				continue
			}
			if req["_tag"] == "Pong" {
				stop()
				return
			}
			t.Fatal(req)
		}
	})
}

func TestPreExistingExhaustionStillProbesBeforeConfirm(t *testing.T) {
	p, _, stop := startWith(t, filepath.Join(t.TempDir(), "state"), nil)
	now := time.Now().UTC()
	reset := now.Add(time.Hour)
	providers := []fields{
		antigravityProvider("source", now.Add(-time.Minute), 100, 12.3, &reset),
		antigravityProvider("target", now, 50, 20, nil),
	}
	p.chunk("subscribeServerConfig", fields{"type": "snapshot", "config": serverConfig(providers, fields{})})
	p.chunk("scheduledTasks.subscribe", fields{"tasks": []fields{}})
	failed := fields{"id": "thread", "providerInstanceId": "source", "status": "failed", "lastErrorClass": "usage_limit", "latestRunId": "run"}
	p.chunk("orchestration.subscribeShell",
		fields{"kind": "snapshot", "snapshot": fields{"threads": []fields{{"id": "thread", "status": "running"}}}},
		fields{"kind": "thread.patched", "location": "active", "threadId": "thread", "patch": failed, "sequence": 1},
	)
	proj := fields{
		"thread": failed,
		"runs": []fields{{
			"id": "run", "status": "failed", "providerInstanceId": "source", "rootNodeId": "node",
			"completedAt":    now.Add(-time.Second),
			"modelSelection": fields{"instanceId": "source", "model": "gemini-pro"},
		}},
		"runtimeRequests": []fields{},
		"turnItems":       []fields{{"type": "error", "status": "failed", "nodeId": "node", "runId": "run", "failure": fields{"class": "usage_limit", "resetAt": reset}}},
	}
	refreshed := false
	for {
		req := p.read()
		if req["_tag"] == "Ack" {
			continue
		}
		switch req["tag"] {
		case "orchestration.getThreadProjection":
			p.reply(req, proj)
		case "orchestration.getThreadFamily":
			p.reply(req, fields{"threads": []fields{failed}})
		case "server.refreshProviders":
			payload := req["payload"].(fields)
			if refreshed || payload["instanceId"] != "source" || payload["fresh"] != true || payload["limitsOnly"] != true {
				t.Fatal(payload)
			}
			refreshed = true
			p.reply(req, fields{"providers": []fields{}})
			providers[0] = antigravityProvider("source", now, 100, 12.3, &reset)
			p.chunk("subscribeServerConfig", fields{"type": "providerStatuses", "payload": fields{"providers": providers}})
		case "server.getConfig":
			p.reply(req, serverConfig(providers, fields{}))
		case "orchestration.dispatchCommand":
			if !refreshed {
				t.Fatal("dispatched without probing pre-existing exhaustion")
			}
			cmd := req["payload"].(fields)
			if cmd["threadId"] != "thread" || cmd["modelSelection"].(fields)["instanceId"] != "target" {
				t.Fatal(cmd)
			}
			p.reply(req, fields{})
			stop()
			return
		default:
			t.Fatal(req)
		}
	}
}
