package controller

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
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
	conns   chan *websocket.Conn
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
	p := peer{T: t, conns: conns, streams: map[string]string{}}
	p.connect()
	return p, ctl, stop
}

func (p *peer) connect() {
	p.Helper()
	select {
	case p.Conn = <-p.conns:
	case <-time.After(5 * time.Second):
		p.Fatal("no connection")
	}
	conn := p.Conn
	p.Cleanup(func() { _ = conn.Close() })
	if err := p.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		p.Fatal(err)
	}
	clear(p.streams)
	for range 3 {
		req := p.read()
		p.streams[req["tag"].(string)] = req["id"].(string)
	}
	if p.streams["subscribeServerConfig"] == "" || p.streams["orchestration.subscribeShell"] == "" || p.streams["scheduledTasks.subscribe"] == "" {
		p.Fatal(p.streams)
	}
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

func TestAdvertisedModels(t *testing.T) {
	for _, tc := range []struct {
		input string
		want  []ModelHealth
	}{
		{`[{},{"slug":"plain"}]`, []ModelHealth{{ID: "plain"}}},
		{`[{"slug":"filtered","capabilities":{"optionDescriptors":[
			{"type":"boolean"},{"type":"text","id":"custom"},
			{"type":"select","id":"empty","options":[{}]}
		]}}]`, []ModelHealth{{ID: "filtered"}}},
		{`[{"slug":"full","capabilities":{"optionDescriptors":[
			{"type":"select","id":"effort","options":[{"id":"low"},{},{"id":"high"}]},
			{"type":"boolean","id":"fast"}
		]}}]`, []ModelHealth{{ID: "full", Options: []ModelOption{
			{ID: "effort", Values: []any{"low", "high"}},
			{ID: "fast", Values: []any{false, true}},
		}}}},
	} {
		var models []quota.Model
		if err := json.Unmarshal([]byte(tc.input), &models); err != nil {
			t.Fatal(err)
		}
		if got := advertisedModels(models); !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s: got %v, want %v", tc.input, got, tc.want)
		}
	}
}

func TestAssessProviderHealth(t *testing.T) {
	now := time.Now()
	for _, tc := range []struct {
		name              string
		providerEnabled   bool
		setting           *bool
		excluded, metered bool
		wantEnabled       bool
		wantReason        string
	}{
		{name: "disabled standby", setting: new(true), wantReason: "excluded"},
		{name: "host exclusion", providerEnabled: true, excluded: true, wantEnabled: true, wantReason: "excluded"},
		{name: "metered", providerEnabled: true, metered: true, wantEnabled: true, wantReason: "metered"},
		{name: "settingsUpdated disables provider", providerEnabled: true, setting: new(false)},
		{name: "enabled", providerEnabled: true, setting: new(true), wantEnabled: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			host := config.Host{}
			if tc.excluded {
				host.ExcludeInstances = []string{"a"}
			}
			p := quota.Provider{InstanceID: "a", Driver: "codex", Enabled: tc.providerEnabled, Installed: true,
				Status: "ready", Availability: "available", Models: []quota.Model{{Slug: "gpt"}}}
			p.Auth.Status, p.Auth.Email = "authenticated", "a@example.org"
			if tc.metered {
				p.Auth.Type = "apiKey"
			}
			p.UsageLimits = quota.Limits{CheckedAt: now, Windows: []quota.Window{{ID: "weekly"}}}
			cfg := quota.ServerConfig{Providers: []quota.Provider{p}}
			cfg.Settings.ProviderInstances = map[string]quota.Instance{"a": {Enabled: tc.setting}}
			got := Assess(host, quota.Discover(host, cfg, now)).Pools["codex"]
			want := []AccountHealth{{
				ID: "a", Reason: tc.wantReason, CheckedAt: now, Metered: tc.metered, Windows: p.UsageLimits.Windows,
				Enabled: tc.wantEnabled, Installed: true, Status: "ready", Availability: "available",
				AuthStatus: "authenticated", Models: []ModelHealth{{ID: "gpt"}},
			}}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("got %+v, want %+v", got, want)
			}
		})
	}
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
			refreshes: map[string]*refreshState{"source": {fresh: true, stopWait: func() {}}},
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
		if confirmed, _ := s.confirm(ctx, snap.Accounts["source"], "gpt", now, nil); confirmed {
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

type recovery struct {
	peer
	ctl         *Controller
	gate        *waitGate
	base        time.Time
	providers   []fields
	failed      fields
	projection  fields
	configReads int
}

func startRecovery(t *testing.T, reset *time.Time, configure func(*Controller)) *recovery {
	t.Helper()
	r := &recovery{gate: newWaitGate(), base: time.Now().UTC()}
	r.peer, r.ctl, _ = startWith(t, filepath.Join(t.TempDir(), "state"), func(ctl *Controller) {
		ctl.wait = r.gate.wait
		if configure != nil {
			configure(ctl)
		}
	})
	r.providers = []fields{
		antigravityProvider("source", r.base.Add(-time.Minute), 10, 12.3, nil),
		antigravityProvider("target", r.base, 50, 20, nil),
	}
	failure := fields{"class": "usage_limit"}
	if reset != nil {
		failure["resetAt"] = *reset
	}
	r.failed = fields{"id": "thread", "providerInstanceId": "source", "status": "failed", "lastErrorClass": "usage_limit", "latestRunId": "run"}
	r.projection = fields{
		"thread": r.failed,
		"runs": []fields{{
			"id": "run", "status": "failed", "providerInstanceId": "source", "rootNodeId": "node",
			"completedAt":    r.base.Add(-time.Second),
			"modelSelection": fields{"instanceId": "source", "model": "gemini-pro"},
		}},
		"runtimeRequests": []fields{},
		"turnItems":       []fields{{"type": "error", "status": "failed", "nodeId": "node", "runId": "run", "failure": failure}},
	}
	r.chunk("subscribeServerConfig", fields{"type": "snapshot", "config": r.config()})
	r.chunk("scheduledTasks.subscribe", fields{"tasks": []fields{}})
	r.chunk("orchestration.subscribeShell",
		fields{"kind": "snapshot", "snapshot": fields{"threads": []fields{{"id": "thread", "status": "running"}}}},
		fields{"kind": "thread.patched", "location": "active", "threadId": "thread", "patch": r.failed, "sequence": 1},
	)
	return r
}

func (r *recovery) config() fields {
	cfg := serverConfig(r.providers, fields{})
	cfg["serverTime"] = r.ctl.now()
	return cfg
}

func (r *recovery) push(after time.Duration, geminiUsed, thirdPartyUsed float64, geminiReset *time.Time) {
	r.Helper()
	r.providers[0] = antigravityProvider("source", r.base.Add(after), geminiUsed, thirdPartyUsed, geminiReset)
	r.chunk("subscribeServerConfig", fields{"type": "providerStatuses", "payload": fields{"providers": r.providers}})
}

func (r *recovery) next() fields {
	r.Helper()
	for {
		if req := r.read(); req["_tag"] != "Ack" {
			return req
		}
	}
}

func (r *recovery) serve(req fields) bool {
	r.Helper()
	switch req["tag"] {
	case "orchestration.getThreadProjection":
		r.reply(req, r.projection)
	case "orchestration.getThreadFamily":
		r.reply(req, fields{"threads": []fields{r.failed}})
	case "server.getConfig":
		r.configReads++
		r.reply(req, r.config())
	default:
		return false
	}
	return true
}

func (r *recovery) await(tag string) fields {
	r.Helper()
	for {
		req := r.next()
		if req["tag"] == tag {
			return req["payload"].(fields)
		}
		if !r.serve(req) {
			r.Fatal(req)
		}
	}
}

func (r *recovery) expectRefresh() {
	r.Helper()
	for {
		req := r.next()
		if r.serve(req) {
			continue
		}
		payload, _ := req["payload"].(fields)
		if req["tag"] != "server.refreshProviders" || payload["instanceId"] != "source" || payload["fresh"] != true || payload["limitsOnly"] != true {
			r.Fatal(req)
		}
		r.reply(req, fields{"providers": []fields{}})
		return
	}
}

func (r *recovery) expectSwitch() {
	r.Helper()
	cmd := r.await("orchestration.dispatchCommand")
	if cmd["threadId"] != "thread" || cmd["modelSelection"].(fields)["instanceId"] != "target" {
		r.Fatal(cmd)
	}
}

func (r *recovery) readConfigs(n int) {
	r.Helper()
	for r.configReads < n {
		if req := r.next(); !r.serve(req) {
			r.Fatal(req)
		}
	}
}

func (r *recovery) quiet() {
	r.Helper()
	r.send(fields{"_tag": "Ping"})
	if req := r.next(); req["_tag"] != "Pong" {
		r.Fatal(req)
	}
}

func (r *recovery) skipTransient() {
	r.Helper()
	r.expectRefresh()
	r.push(0, 10, 12.3, nil)
	r.gate.waitFor(r.T, 2)
	r.gate.release()
	r.expectRefresh()
	r.push(time.Second, 10, 12.4, nil)
	r.readConfigs(2)
	waitDecision(r.T, r.ctl, "transient_rate_limit_skipped")
}

func TestConfirmDelayedRetryRefreshesAndSwitches(t *testing.T) {
	r := startRecovery(t, nil, nil)
	req := r.next()
	if req["tag"] != "orchestration.getThreadProjection" {
		t.Fatal(req)
	}
	r.push(0, 10, 12.3, nil)
	r.serve(req)
	r.expectRefresh()
	r.readConfigs(1)
	r.gate.waitFor(t, 2)
	r.gate.release()
	r.expectRefresh()
	r.push(time.Second, 100, 12.3, nil)
	r.expectSwitch()
}

func TestConfirmDelayedRetrySkipsTransientRateLimit(t *testing.T) {
	r := startRecovery(t, nil, nil)
	r.skipTransient()
	r.quiet()
}

func TestConfirmDelayedRetryIgnoresOtherReadings(t *testing.T) {
	for _, tc := range []struct {
		name       string
		duringWait fields
	}{
		{"prior refresh finishes before the forced probe", nil},
		{"older exhaustion returns during the wait", provider("source", "codex", "gpt", time.Time{}, 100)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				prior := &refreshState{fresh: true, stopWait: func() {}}
				ctl := New(config.Config{}, nil)
				s := session{watcher: &watcher{Controller: ctl}, updated: make(chan struct{}), refreshes: map[string]*refreshState{"source": prior}}
				now := time.Now()
				publish := func(kind string, source fields) {
					cfg := serverConfig([]fields{source}, fields{})
					if err := s.configItem(encoded(fields{"type": kind, "config": cfg, "payload": cfg})); err != nil {
						t.Fatal(err)
					}
					synctest.Wait()
				}
				publish("snapshot", provider("source", "codex", "gpt", now.Add(-time.Minute), 10))
				snap, _ := s.current()
				prior.previous = snap.Accounts["source"]
				var confirmed, skipped bool
				done := make(chan struct{})
				go func() {
					confirmed, skipped = s.confirm(t.Context(), snap.Accounts["source"], "gpt", now, nil)
					close(done)
				}()
				synctest.Wait()
				publish("providerStatuses", provider("source", "codex", "gpt", now.Add(2*time.Second), 10))
				if tc.duringWait != nil {
					tc.duringWait["usageLimits"].(fields)["checkedAt"] = now.Add(time.Second)
					publish("providerStatuses", tc.duringWait)
				}
				time.Sleep(poolInterval)
				synctest.Wait()
				if prior.next == nil {
					t.Fatal("no forced probe queued after the wait")
				}
				publish("providerStatuses", provider("source", "codex", "gpt", now.Add(3*time.Second), 10))
				select {
				case <-done:
					t.Fatalf("decided before the forced probe finished: confirmed %v, skipped %v", confirmed, skipped)
				default:
				}
				close(prior.next)
				<-done
				if confirmed || !skipped {
					t.Fatalf("confirmed %v, skipped %v, want a skip", confirmed, skipped)
				}
			})
		})
	}
}

func TestFreshRefreshCoalescesOnlyUntilItsReadingArrives(t *testing.T) {
	now := time.Now()
	s := session{watcher: &watcher{Controller: New(config.Config{}, nil)}, updated: make(chan struct{})}
	publish := func(kind string, checked time.Time, used int) {
		cfg := serverConfig([]fields{provider("source", "codex", "gpt", checked, used)}, fields{})
		if err := s.configItem(encoded(fields{"type": kind, "config": cfg, "payload": cfg})); err != nil {
			t.Fatal(err)
		}
	}
	publish("snapshot", now.Add(-time.Minute), 10)
	snap, _ := s.current()
	waitCtx, stopWait := context.WithCancel(t.Context())
	defer stopWait()
	running := &refreshState{fresh: true, previous: snap.Accounts["source"], done: make(chan struct{}), stopWait: stopWait}
	s.refreshes = map[string]*refreshState{"source": running}

	publish("providerStatuses", now.Add(-time.Minute), 10)
	if got := s.refresh("source", true, false); got != running.done || running.next != nil || waitCtx.Err() != nil {
		t.Fatal("unchanged reading did not coalesce onto the running refresh")
	}
	publish("providerStatuses", now, 100)
	queued := s.refresh("source", true, false)
	if queued == running.done || queued != running.next || waitCtx.Err() == nil {
		t.Fatal("changed reading did not queue a new probe")
	}
	if got := s.refresh("source", true, false); got != queued {
		t.Fatal("second caller did not coalesce onto the queued probe")
	}
}

func TestLateExhaustionReevaluatesAfterTransientSkip(t *testing.T) {
	reset := time.Now().UTC().Add(time.Hour)
	t.Run("same_connection", func(t *testing.T) {
		r := startRecovery(t, &reset, nil)
		r.skipTransient()
		r.quiet()
		r.push(2*time.Second, 50, 12.5, nil)
		r.quiet()
		r.push(3*time.Second, 100, 12.6, &reset)
		r.expectRefresh()
		r.push(4*time.Second, 100, 12.7, &reset)
		r.expectSwitch()
	})
	t.Run("reconnect", func(t *testing.T) {
		r := startRecovery(t, &reset, nil)
		r.skipTransient()
		r.quiet()
		_ = r.Close()
		connected := make(chan struct{})
		go func() {
			for {
				select {
				case <-connected:
					return
				case <-time.After(time.Millisecond):
					r.gate.release()
				}
			}
		}()
		r.connect()
		close(connected)
		r.providers[0] = antigravityProvider("source", r.base.Add(3*time.Second), 100, 12.6, &reset)
		r.chunk("subscribeServerConfig", fields{"type": "snapshot", "config": r.config()})
		r.chunk("scheduledTasks.subscribe", fields{"tasks": []fields{}})
		r.chunk("orchestration.subscribeShell", fields{"kind": "synchronized", "throughSequence": 1})
		r.expectRefresh()
		r.push(4*time.Second, 100, 12.7, &reset)
		r.expectSwitch()
	})
}

func TestLateExhaustionIgnoresMismatchedAndElapsedReset(t *testing.T) {
	t.Run("mismatched_reset", func(t *testing.T) {
		reset := time.Now().UTC().Add(time.Hour)
		mismatch := reset.Add(4 * time.Hour)
		r := startRecovery(t, &reset, nil)
		r.skipTransient()
		r.push(2*time.Second, 100, 12.4, &mismatch)
		r.quiet()
	})
	t.Run("elapsed_reset", func(t *testing.T) {
		var elapsed atomic.Int64
		reset := time.Now().UTC().Add(time.Hour)
		future := reset.Add(4 * time.Hour)
		r := startRecovery(t, &reset, func(ctl *Controller) {
			ctl.now = func() time.Time { return time.Now().Add(time.Duration(elapsed.Load())) }
		})
		r.skipTransient()
		r.providers[1] = antigravityProvider("target", r.base.Add(2*time.Hour), 50, 20, nil)
		r.push(2*time.Hour-time.Second, 10, 12.4, nil)
		r.quiet()
		elapsed.Store(int64(2 * time.Hour))
		r.push(2*time.Hour, 100, 12.4, &future)
		r.quiet()
	})
}

func TestSkippedFailureWakesOnlyOnItsOwnExhaustion(t *testing.T) {
	now := time.Now().UTC()
	reset, other, elapsed := now.Add(time.Hour), now.Add(5*time.Hour), now.Add(-time.Millisecond)
	window := func(id string, used int, resetsAt time.Time) fields {
		return fields{"id": id, "kind": "weekly", "usedPercent": used, "resetsAt": resetsAt}
	}
	for _, tc := range []struct {
		name          string
		reset         *time.Time
		runID, email  string
		checked       time.Time
		windows       []fields
		wake, forgets bool
	}{
		{"exhausted while its job winds down", &reset, "run", "source@example.org", now, []fields{window("primary", 100, reset)}, true, true},
		{"dropped window leaves an exhausted one governing", nil, "run", "source@example.org", now, []fields{window("individual", 100, reset)}, true, true},
		{"exhausted window does not govern", nil, "run", "source@example.org", now, []fields{window("primary", 10, reset), window("individual", 100, reset)}, false, false},
		{"mismatched reset", &reset, "run", "source@example.org", now, []fields{window("primary", 100, other)}, false, false},
		{"different account", nil, "run", "other@example.org", now, []fields{window("primary", 100, reset)}, false, false},
		{"reading predates the failure", nil, "run", "source@example.org", now.Add(-time.Minute), []fields{window("primary", 100, reset)}, false, false},
		{"elapsed reset", &elapsed, "run", "source@example.org", now, []fields{window("primary", 100, other)}, false, true},
		{"newer run", &reset, "run2", "source@example.org", now, []fields{window("primary", 100, reset)}, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := provider("source", "codex", "gpt", tc.checked, 0)
			source["auth"].(fields)["email"] = tc.email
			source["usageLimits"].(fields)["windows"] = tc.windows
			var cfg quota.ServerConfig
			if err := json.Unmarshal(encoded(serverConfig([]fields{source}, fields{})), &cfg); err != nil {
				t.Fatal(err)
			}
			winding := &job{}
			s := session{
				watcher: &watcher{
					rows:    map[string]row{"thread": {thread: thread{ID: "thread", Status: "failed", LastErrorClass: "usage_limit", LatestRunID: tc.runID}}},
					pending: map[string]bool{},
					skipped: map[string]skippedFailure{"thread": {runID: "run", instanceID: "source", accountKey: "codex:source@example.org", model: "gpt", completed: now.Add(-time.Second), reset: tc.reset}},
				},
				jobs:  map[string]*job{"thread": winding},
				ready: true,
			}
			s.wakeSkipped(quota.Discover(config.Host{}, cfg, now))
			if winding.dirty != tc.wake || (len(s.skipped) == 0) != tc.forgets {
				t.Fatalf("wake %v, forgets %v, want %v, %v", winding.dirty, len(s.skipped) == 0, tc.wake, tc.forgets)
			}
		})
	}
}

func TestPreExistingExhaustionStillProbesBeforeConfirm(t *testing.T) {
	for _, tc := range []struct {
		name           string
		initial, fresh func(checked, reset time.Time) fields
	}{
		{
			name: "unchanged windows",
			initial: func(checked, reset time.Time) fields {
				return antigravityProvider("source", checked, 100, 12.3, &reset)
			},
			fresh: func(checked, reset time.Time) fields {
				return antigravityProvider("source", checked, 100, 12.3, &reset)
			},
		},
		{
			name: "drifting non-blocked windows",
			initial: func(checked, reset time.Time) fields {
				p := antigravityProvider("source", checked, 83.9, 12.3, nil)
				limits := p["usageLimits"].(fields)
				limits["windows"] = append([]fields{{"id": "gemini-5h", "kind": "session", "usedPercent": 100, "resetsAt": reset}}, limits["windows"].([]fields)...)
				return p
			},
			fresh: func(checked, reset time.Time) fields {
				p := antigravityProvider("source", checked, 83.7, 12.4, nil)
				limits := p["usageLimits"].(fields)
				limits["windows"] = append([]fields{{"id": "gemini-5h", "kind": "session", "usedPercent": 100, "resetsAt": reset}}, limits["windows"].([]fields)...)
				return p
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, ctl, stop := startWith(t, filepath.Join(t.TempDir(), "state"), nil)
			now := time.Now().UTC()
			reset := now.Add(time.Hour)
			providers := []fields{
				tc.initial(now.Add(-time.Minute), reset),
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
					providers[0] = tc.fresh(now, reset)
					p.chunk("subscribeServerConfig", fields{"type": "providerStatuses", "payload": fields{"providers": providers}})
				case "server.getConfig":
					p.reply(req, serverConfig(providers, fields{}))
				case "orchestration.dispatchCommand":
					if !refreshed {
						t.Fatal("dispatched without probing pre-existing exhaustion")
					}
					if hasDecision(ctl, "quota_unconfirmed") {
						t.Fatal("recorded quota_unconfirmed before dispatch")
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
		})
	}
}

func TestBackgroundWorkEligibility(t *testing.T) {
	now := time.Now()
	for _, tc := range []struct {
		name      string
		subagents int
		tasks     []fields
		want      bool
	}{
		{"none", 0, nil, true},
		{"pull request watch monitor", 0, []fields{{"taskId": "pull-request-watch:123", "kind": "monitor"}}, true},
		{"delegated subagent", 1, []fields{{"taskId": "node:delegated-task:abc", "kind": "subagent", "childThreadId": "child-1"}}, true},
		{"delegated subagent owed delivery", 0, []fields{{"taskId": "node:delegated-task:abc", "kind": "subagent", "childThreadId": "child-1"}}, true},
		{"delegated subagent and pull request watch", 1, []fields{{"taskId": "pull-request-watch:123", "kind": "monitor"}, {"taskId": "node:delegated-task:abc", "kind": "subagent", "childThreadId": "child-1"}}, true},
		{"two distinct delegated subagents without child thread ids", 2, []fields{{"taskId": "node:delegated-task:1", "kind": "subagent"}, {"taskId": "node:delegated-task:2", "kind": "subagent"}}, true},
		{"provider-native subagent alongside delegated subagent", 2, []fields{{"taskId": "node:delegated-task:abc", "kind": "subagent", "childThreadId": "child-1"}}, false},
		{"provider-native subagent without background task", 1, nil, false},
		{"non-delegated subagent task", 1, []fields{{"taskId": "subagent:1", "kind": "subagent"}}, false},
		{"duplicate delegated taskId cannot over-credit", 2, []fields{{"taskId": "node:delegated-task:abc", "kind": "subagent", "childThreadId": "child-1"}, {"taskId": "node:delegated-task:abc", "kind": "subagent", "childThreadId": "child-2"}}, false},
		{"duplicate delegated childThreadId cannot over-credit", 2, []fields{{"taskId": "node:delegated-task:1", "kind": "subagent", "childThreadId": "child-1"}, {"taskId": "node:delegated-task:2", "kind": "subagent", "childThreadId": "child-1"}}, false},
		{"delegated task empty suffix", 1, []fields{{"taskId": "node:delegated-task:", "kind": "subagent"}}, false},
		{"pull request watch empty suffix", 0, []fields{{"taskId": "pull-request-watch:", "kind": "monitor"}}, false},
		{"delegated task wrong kind", 0, []fields{{"taskId": "node:delegated-task:abc", "kind": "monitor"}}, false},
		{"pull request watch wrong kind", 1, []fields{{"taskId": "pull-request-watch:123", "kind": "subagent"}}, false},
		{"non-exempt shell background task", 0, []fields{{"taskId": "shell:1", "kind": "shell"}}, false},
		{"delegated subagent with non-exempt background task", 1, []fields{{"taskId": "node:delegated-task:abc", "kind": "subagent"}, {"taskId": "shell:1", "kind": "shell"}}, false},
		{"pull request watch with provider-native subagent", 1, []fields{{"taskId": "pull-request-watch:123", "kind": "monitor"}}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var failed, idle thread
			failedRow := fields{"id": "thread", "status": "failed", "lastErrorClass": "usage_limit", "latestRunId": "run", "runningSubagentCount": tc.subagents, "pendingBackgroundTasks": tc.tasks}
			idleRow := fields{"id": "thread", "status": "completed", "latestRunId": "run", "runningSubagentCount": tc.subagents, "pendingBackgroundTasks": tc.tasks}
			if err := json.Unmarshal(encoded(failedRow), &failed); err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal(encoded(idleRow), &idle); err != nil {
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
	t.Run("malformed background task json", func(t *testing.T) {
		failed := thread{ID: "thread", Status: "failed", LastErrorClass: "usage_limit", LatestRunID: "run", PendingBackgroundTasks: []json.RawMessage{json.RawMessage("{")}}
		idle := thread{ID: "thread", Status: "completed", LatestRunID: "run", PendingBackgroundTasks: []json.RawMessage{json.RawMessage("{")}}
		if failed.eligible(now) {
			t.Error("eligible = true, want false")
		}
		if idle.steerable(now) {
			t.Error("steerable = true, want false")
		}
	})
	t.Run("changed detects unblock when native subagent finishes", func(t *testing.T) {
		task := encoded(fields{"taskId": "node:delegated-task:abc", "kind": "subagent", "childThreadId": "child-1"})
		prev := thread{ID: "thread", Status: "failed", LastErrorClass: "usage_limit", LatestRunID: "run", RunningSubagentCount: 2, PendingBackgroundTasks: []json.RawMessage{task}}
		next := thread{ID: "thread", Status: "failed", LastErrorClass: "usage_limit", LatestRunID: "run", RunningSubagentCount: 1, PendingBackgroundTasks: []json.RawMessage{task}}
		if !changed(prev, next, now) {
			t.Error("changed = false, want true")
		}
	})
}

func TestFailoverWithDelegatedSubagent(t *testing.T) {
	p, stop := start(t, filepath.Join(t.TempDir(), "state"))
	now := time.Now().UTC()
	providers := []fields{provider("source", "antigravity", "gemini-pro", now.Add(-time.Minute), 10), provider("target", "antigravity", "gemini-pro", now, 20)}
	cfg := serverConfig(providers, fields{})
	p.chunk("subscribeServerConfig", fields{"type": "snapshot", "config": cfg})
	p.chunk("scheduledTasks.subscribe", fields{"tasks": []fields{}})
	parent := fields{
		"id": "parent", "providerInstanceId": "source", "status": "failed", "lastErrorClass": "usage_limit", "latestRunId": "run",
		"runningSubagentCount": 1,
		"pendingBackgroundTasks": []fields{
			{"taskId": "node:delegated-task:child-1", "kind": "subagent", "childThreadId": "child-thread-1"},
			{"taskId": "pull-request-watch:42", "kind": "monitor"},
		},
	}
	blocked := fields{
		"id": "blocked", "providerInstanceId": "source", "status": "failed", "lastErrorClass": "usage_limit", "latestRunId": "run-blocked",
		"runningSubagentCount":   2,
		"pendingBackgroundTasks": []fields{{"taskId": "node:delegated-task:child-2", "kind": "subagent", "childThreadId": "child-thread-2"}},
	}
	p.chunk("orchestration.subscribeShell",
		fields{"kind": "snapshot", "snapshot": fields{"threads": []fields{{"id": "blocked", "status": "running"}, {"id": "parent", "status": "running"}}}},
		fields{"kind": "thread.patched", "location": "active", "threadId": "blocked", "patch": blocked, "sequence": 1},
		fields{"kind": "thread.patched", "location": "active", "threadId": "parent", "patch": parent, "sequence": 2},
	)
	projection := fields{
		"thread": parent,
		"runs": []fields{{
			"id": "run", "status": "failed", "providerInstanceId": "source", "rootNodeId": "node",
			"completedAt": now.Add(-time.Second), "modelSelection": fields{"instanceId": "source", "model": "default"},
		}},
		"runtimeRequests": []fields{},
		"turnItems":       []fields{{"type": "error", "status": "failed", "nodeId": "node", "runId": "run", "failure": fields{"class": "usage_limit"}}},
	}
	refreshed := false
	for {
		req := p.read()
		if req["_tag"] == "Ack" {
			continue
		}
		switch req["tag"] {
		case "orchestration.getThreadProjection":
			if req["payload"].(fields)["threadId"] != "parent" {
				t.Fatal(req)
			}
			p.reply(req, projection)
		case "orchestration.getThreadFamily":
			if req["payload"].(fields)["threadId"] != "parent" {
				t.Fatal(req)
			}
			p.reply(req, fields{"threads": []fields{parent}})
		case "server.refreshProviders":
			refreshed = true
			providers[0] = provider("source", "antigravity", "gemini-pro", now, 100)
			p.chunk("subscribeServerConfig", fields{"type": "providerStatuses", "payload": fields{"providers": providers}})
			p.reply(req, fields{"providers": []fields{}})
		case "server.getConfig":
			p.reply(req, cfg)
		case "orchestration.dispatchCommand":
			cmd := req["payload"].(fields)
			model := cmd["modelSelection"].(fields)
			if !refreshed || cmd["threadId"] != "parent" || cmd["manualContinuationOfRunId"] != "run" || model["instanceId"] != "target" || model["model"] != "gemini-pro" {
				t.Fatal(cmd)
			}
			stop()
			return
		default:
			t.Fatal(req)
		}
	}
}

func TestIdleSteeringWithDelegatedSubagent(t *testing.T) {
	p, _ := start(t, filepath.Join(t.TempDir(), "state"))
	now := time.Now()
	accounts := []fields{provider("a", "codex", "gpt", now, 100), provider("b", "codex", "gpt", now, 40)}
	p.chunk("subscribeServerConfig", fields{"type": "snapshot", "config": serverConfig(accounts, fields{})})
	p.chunk("scheduledTasks.subscribe", fields{"tasks": []fields{}})
	sel := fields{"instanceId": "a", "model": "gpt"}
	threads := []fields{
		{
			"id": "a-native", "status": "completed", "providerInstanceId": "a", "modelSelection": sel,
			"runningSubagentCount":   2,
			"pendingBackgroundTasks": []fields{{"taskId": "node:delegated-task:1", "kind": "subagent", "childThreadId": "c1"}},
		},
		{
			"id": "b-shell", "status": "completed", "providerInstanceId": "a", "modelSelection": sel,
			"runningSubagentCount":   0,
			"pendingBackgroundTasks": []fields{{"taskId": "shell:1", "kind": "shell"}},
		},
		{
			"id": "c-delegated", "status": "completed", "providerInstanceId": "a", "modelSelection": sel,
			"runningSubagentCount": 1,
			"pendingBackgroundTasks": []fields{
				{"taskId": "node:delegated-task:2", "kind": "subagent", "childThreadId": "c2"},
				{"taskId": "pull-request-watch:99", "kind": "monitor"},
			},
		},
	}
	p.chunk("orchestration.subscribeShell", fields{"kind": "snapshot", "snapshot": fields{"threads": threads}})
	for {
		req := p.read()
		if req["_tag"] == "Ack" {
			continue
		}
		if req["tag"] != "orchestration.dispatchCommand" {
			t.Fatal(req)
		}
		payload := req["payload"].(fields)
		if payload["type"] != "thread.model-selection.set" || payload["threadId"] != "c-delegated" || payload["modelSelection"].(fields)["instanceId"] != "b" {
			t.Fatal(payload)
		}
		p.reply(req, fields{})
		return
	}
}
