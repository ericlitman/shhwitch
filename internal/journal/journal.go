//go:build unix

package journal

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"sync"
	"syscall"

	"github.com/ericlitman/shhwitch/internal/config"
)

type Intent struct {
	SourceAccount     string          `json:"sourceAccount"`
	CommandID         string          `json:"commandId"`
	MessageID         string          `json:"messageId"`
	TargetInstanceID  string          `json:"targetInstanceId"`
	TargetAccount     string          `json:"targetAccount"`
	ModelSelectionRaw json.RawMessage `json:"modelSelectionRaw"`
	State             string          `json:"state"`
}

type Episode struct {
	EnvironmentID string            `json:"environmentId"`
	ThreadID      string            `json:"threadId"`
	RootRunID     string            `json:"rootRunId"`
	Driver        string            `json:"driver"`
	Tried         map[string]bool   `json:"triedAccounts"`
	Intents       map[string]Intent `json:"intents"`
	State         string            `json:"state"`
}

func Key(host, id, runID string) string {
	raw, _ := json.Marshal([3]string{host, id, runID})
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

type data struct {
	Version  int                `json:"version"`
	Episodes map[string]Episode `json:"episodes"`
}

type Journal struct {
	mu     sync.Mutex
	path   string
	data   data
	failed bool
	lock   *os.File
}

func (d data) valid() bool {
	if d.Version != 1 || d.Episodes == nil {
		return false
	}
	seen := map[[2]string]bool{}
	for k, e := range d.Episodes {
		pair := [2]string{e.EnvironmentID, e.ThreadID}
		if seen[pair] || len(e.Tried) == 0 || (e.State == "active" && e.Intents[e.RootRunID].State == "") {
			return false
		}
		seen[pair] = true
		for account, tried := range e.Tried {
			if account == "" || !tried {
				return false
			}
		}
		if k != Key(e.EnvironmentID, e.ThreadID, e.RootRunID) || e.EnvironmentID == "" || e.ThreadID == "" || e.RootRunID == "" || e.Driver == "" || e.Tried == nil || e.Intents == nil || (e.State != "active" && e.State != "exhausted") {
			return false
		}
		for source, i := range e.Intents {
			var s struct{ InstanceID, Model string }
			hash := Key(e.EnvironmentID, e.ThreadID, source)
			if source == "" || i.CommandID != "shhwitch-cmd:"+hash || i.MessageID != "shhwitch-msg:"+hash ||
				i.SourceAccount == "" || !e.Tried[i.SourceAccount] || i.TargetAccount == i.SourceAccount || i.TargetAccount == "" || i.TargetInstanceID == "" || !e.Tried[i.TargetAccount] || json.Unmarshal(i.ModelSelectionRaw, &s) != nil || s.InstanceID != i.TargetInstanceID || s.Model == "" {
				return false
			}
			switch i.State {
			case "pending", "dispatched", "confirmed", "superseded":
			default:
				return false
			}
		}
	}
	return true
}

func Open(dir string) (*Journal, error) {
	if os.MkdirAll(dir, 0700) != nil || !config.PrivateDir(dir) {
		return nil, errors.New("stateDir must be a private directory with mode 0700")
	}
	lock, err := os.OpenFile(filepath.Join(dir, "journal.lock"), os.O_RDWR|os.O_CREATE|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0600)
	if err != nil {
		return nil, err
	}
	info, err := lock.Stat()
	if err != nil || info.Mode() != 0600 || syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB) != nil {
		_ = lock.Close()
		return nil, errors.New("journal lock unsafe or already held")
	}
	j := &Journal{path: filepath.Join(dir, "journal.json"), lock: lock}
	if _, err := os.Lstat(j.path); os.IsNotExist(err) {
		j.data = data{1, map[string]Episode{}}
		j.failed = j.write() != nil
	} else {
		raw, err := config.ReadPrivate(j.path)
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.DisallowUnknownFields()
		j.failed = err != nil || dec.Decode(&j.data) != nil || dec.Decode(new(any)) != io.EOF || !j.data.valid()
		if j.failed {
			j.data = data{}
		}
	}
	return j, nil
}

func (j *Journal) Close() error { return j.lock.Close() }

func (j *Journal) write() error {
	dir := filepath.Dir(j.path)
	f, err := os.CreateTemp(dir, ".journal-*")
	if err != nil {
		return err
	}
	defer func() {
		if errRemove := os.Remove(f.Name()); errRemove != nil && !os.IsNotExist(errRemove) {
			slog.Warn("journal cleanup failed")
		}
	}()
	errWrite := json.NewEncoder(f).Encode(j.data)
	if errWrite == nil {
		errWrite = f.Sync()
	}
	errClose := f.Close()
	if errWrite != nil {
		return errWrite
	}
	if errClose != nil {
		return errClose
	}
	if errRename := os.Rename(f.Name(), j.path); errRename != nil {
		return errRename
	}
	return config.SyncDir(dir)
}

func (j *Journal) Healthy() bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	return !j.failed
}

func (j *Journal) Threads(host string) []string {
	j.mu.Lock()
	defer j.mu.Unlock()
	var ids []string
	for _, e := range j.data.Episodes {
		if e.EnvironmentID == host {
			ids = append(ids, e.ThreadID)
		}
	}
	return ids
}

func (j *Journal) Lookup(host, id string) Episode {
	j.mu.Lock()
	defer j.mu.Unlock()
	for _, e := range j.data.Episodes {
		if e.EnvironmentID == host && e.ThreadID == id {
			e.Intents = maps.Clone(e.Intents)
			e.Tried = maps.Clone(e.Tried)
			return e
		}
	}
	return Episode{}
}

func (j *Journal) Save(ctx context.Context, e Episode) bool {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.failed || ctx.Err() != nil {
		return false
	}
	for k, old := range j.data.Episodes {
		if old.EnvironmentID == e.EnvironmentID && old.ThreadID == e.ThreadID {
			delete(j.data.Episodes, k)
		}
	}
	if e.State != "resolved" {
		e.Intents = maps.Clone(e.Intents)
		e.Tried = maps.Clone(e.Tried)
		j.data.Episodes[Key(e.EnvironmentID, e.ThreadID, e.RootRunID)] = e
	}
	j.failed = !j.data.valid() || j.write() != nil
	return !j.failed
}
