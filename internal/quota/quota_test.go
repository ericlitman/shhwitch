package quota

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/ericlitman/shhwitch/internal/config"
)

func window(id string, used float64) Window {
	return Window{ID: id, Kind: "weekly", UsedPercent: &used}
}

func TestGoverningWindows(t *testing.T) {
	now := time.Now()
	scoped := window("scoped", 100)
	scoped.ModelIDs = []string{"org/model"}
	scoped.ProviderIDs = []string{"org"}
	empty := scoped
	empty.ProviderIDs = []string{}
	none := scoped
	none.ModelIDs = []string{}
	elapsed := window("expired", 100)
	elapsed.ResetsAt = now
	for _, tc := range []struct {
		driver, model        string
		windows              []Window
		available, exhausted bool
	}{
		{"antigravity", "default", []Window{window("gemini-5h", 100), window("3p-weekly", 40)}, false, true},
		{"antigravity", "third-party", []Window{window("gemini-5h", 100), window("3p-weekly", 40)}, true, false},
		{"antigravity", "unknown", []Window{window("gemini-5h", 100)}, false, false},
		{"claudeAgent", "claude-opus-5", []Window{window("seven_day_opus_5", 100)}, false, true},
		{"claudeAgent", "sonnet", []Window{window("seven_day_opus", 100), window("monthly_spend", 100), window("five_hour", 1)}, true, false},
		{"claudeAgent", "sonnet", []Window{window("monthly_spend", 100)}, false, true},
		{"codex", "gpt", []Window{window("primary", 12), window("individual", 100)}, true, false},
		{"codex", "gpt", []Window{window("individual", 100)}, false, true},
		{"cursor", "auto", []Window{window("autoPercentUsed", 20), window("apiPercentUsed", 100)}, true, false},
		{"cursor", "composer-1", []Window{window("autoPercentUsed", 100), window("apiPercentUsed", 100)}, false, true},
		{"cursor", "claude", []Window{window("autoPercentUsed", 10), window("apiPercentUsed", 100)}, false, true},
		{"cursor", "grok", []Window{window("totalPercentUsed", 100)}, false, false},
		{"opencode", "opencode-go/m", []Window{window("go_week", 100)}, false, true},
		{"opencode", "other/m", []Window{window("go_week", 100), window("plan", 5)}, true, false},
		{"muse", "org/model", []Window{scoped}, false, true},
		{"custom", "org/model", []Window{none}, false, false},
		{"custom", "org/model", []Window{empty}, false, false},
		{"custom", "org/model", []Window{elapsed}, false, false},
		{"custom", "org/model", []Window{window("active", 1)}, true, false},
	} {
		a := Account{Provider: Provider{Driver: tc.driver, Models: []Model{{Slug: "gemini-pro", IsDefault: true}, {Slug: "claude-opus", Aliases: []string{"third-party"}}}, UsageLimits: Limits{CheckedAt: now, Windows: tc.windows}}}
		got := a.Read(a.Resolve(tc.model, ""), now)
		if got.Available != tc.available || got.Exhausted != tc.exhausted {
			t.Errorf("%s %s %v: %+v", tc.driver, tc.model, tc.windows, got)
		}
	}
}

func login(id string, now time.Time, used float64) Provider {
	p := Provider{InstanceID: id, Driver: "codex", Enabled: true, Installed: true, Status: "ready", Models: []Model{{Slug: "gpt"}}, UsageLimits: Limits{CheckedAt: now, Windows: []Window{window("primary", used)}}}
	p.Auth.Email = id + "@example.org"
	p.Auth.Status = "authenticated"
	return p
}

func TestIdentityAndBilling(t *testing.T) {
	now := time.Now()
	a, b, c := login("a", now, 100), login("b", now, 100), login("c", now, 100)
	b.Auth.Email, c.Auth.Email = " A@example.org ", a.Auth.Email
	b.Auth.WorkspaceID = "one"
	c.Auth.WorkspaceID = "two"
	h := config.Host{ExcludeInstances: []string{"c"}}
	for _, tc := range []struct {
		providers []Provider
		want      string
	}{
		{[]Provider{a}, "codex:a@example.org"},
		{[]Provider{a, b}, "codex:a@example.org:one"},
		{[]Provider{a, b, c}, ""},
	} {
		if got := Discover(h, ServerConfig{Providers: tc.providers}, now).Accounts["a"].Key; got != tc.want {
			t.Errorf("identity %q, want %q", got, tc.want)
		}
	}
	h.ExpectedEmails = map[string]string{"a": "elsewhere@example.org"}
	if Discover(h, ServerConfig{Providers: []Provider{a}}, now).Accounts["a"].Reason != "email_mismatch" {
		t.Fatal("pin mismatch accepted")
	}
	a.Auth.Email = ""
	a.UsageLimits.CredentialFingerprint = "opaque"
	if Discover(config.Host{}, ServerConfig{Providers: []Provider{a}}, now).Accounts["a"].Key != "codex:credential:opaque" {
		t.Fatal("fingerprint fallback")
	}
	a.Driver, a.Auth.Status = "muse", "unknown"
	if Discover(config.Host{}, ServerConfig{Providers: []Provider{a}}, now).Accounts["a"].Reason != "" {
		t.Fatal("live Muse login excluded")
	}
	for _, auth := range []string{"apiKey", "api-key", "bedrock", "customEndpoint", "gemini-api-key", "agent-platform", "unsupported"} {
		paid := login("paid", now, 10)
		paid.Auth.Type = auth
		if auth == "unsupported" {
			paid.UsageLimits.Unavailable.Reason = auth
			paid.UsageLimits.Windows = nil
		}
		for _, tc := range []struct {
			allow                 bool
			used                  float64
			age                   time.Duration
			source, purpose, want string
		}{
			{false, 100, 0, "a", "default", ""}, {true, 100, 0, "a", "default", "paid"}, {true, 100, MaxAge + 1, "a", "default", ""}, {true, 50, 0, "a", "default", "a"},
			{true, 50, 0, "paid", "idle", "a"},
		} {
			var host config.Host
			if tc.allow {
				host.AllowMeteredInstances = []string{"paid"}
			}
			snap := Discover(host, ServerConfig{Providers: []Provider{login("a", now.Add(-tc.age), tc.used), paid}}, now)
			if got := Plan(Selection{InstanceID: tc.source, Model: "gpt"}, "", tc.purpose, nil, snap); got.ID != tc.want {
				t.Errorf("%s %+v: got %s", auth, tc, got.ID)
			}
		}
	}
}

func TestDrainOrder(t *testing.T) {
	now := time.Now()
	for _, tc := range []struct {
		a, b int
		used float64
		want string
	}{
		{1, 2, 2, "a"}, {2, 1, 98, "b"}, {0, 2, 95, "b"}, {1, 1, 51, "a"}, {1, 1, 50, "b"},
	} {
		a, b := login("a", now, tc.used), login("b", now, 50)
		a.UsageLimits.Windows[0].ResetsAt = now.Add(time.Duration(tc.a) * time.Hour)
		b.UsageLimits.Windows[0].ResetsAt = now.Add(time.Duration(tc.b) * time.Hour)
		snap := Discover(config.Host{}, ServerConfig{Providers: []Provider{a, b}}, now)
		if got := Plan(Selection{InstanceID: "b", Model: "gpt"}, "", "default", nil, snap); got.ID != tc.want {
			t.Errorf("%+v: got %s", tc, got.ID)
		}
	}
}

func TestModelOptionCompatibility(t *testing.T) {
	var m Model
	if err := json.Unmarshal([]byte(`{"capabilities":{"optionDescriptors":[{"id":"effort","type":"select","options":[{"id":"high"}]}]}}`), &m); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		options string
		want    bool
	}{
		{`{"effort":"high"}`, true},
		{`{"effort":"high","fastMode":true}`, false},
	} {
		if got := m.compatible(json.RawMessage(tc.options)); got != tc.want {
			t.Errorf("%s: got %t", tc.options, got)
		}
	}
}
