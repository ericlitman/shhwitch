# shhwitch

![shhwitch — T3 Automatic Failover Router](docs/assets/shhwitch-hero.jpg)

`shhwitch` automatically switches your T3 accounts for you, handling the exact same switch you'd normally make by hand whenever a subscription runs low. It reads your usage directly from T3 Code, so the moment a model hits its quota, it moves you over to another provider in the same model family. It runs on both macOS and Linux.

## Install

```sh
brew install ericlitman/tap/shhwitch
```

Or install with Go 1.27.1 or newer:

```sh
go install github.com/ericlitman/shhwitch@latest
```

On Linux, you can download and verify the latest release binary into `~/.local/bin/shhwitch`:

```sh
(
  set -eu
  case "$(uname -m)" in
    x86_64) arch=amd64 ;;
    aarch64|arm64) arch=arm64 ;;
    *) echo "Unsupported architecture: $(uname -m)" >&2; exit 1 ;;
  esac
  url=$(curl -fsSLI -o /dev/null -w '%{url_effective}' https://github.com/ericlitman/shhwitch/releases/latest)
  tag=${url##*/}
  case "$tag" in
    v*) ver=${tag#v} ;;
    *) echo "Could not resolve latest release tag: $url" >&2; exit 1 ;;
  esac
  archive="shhwitch_${ver}_linux_${arch}.tar.gz"
  base="https://github.com/ericlitman/shhwitch/releases/download/${tag}"
  tmp=$(mktemp -d)
  trap 'rm -r "$tmp"' EXIT
  curl -fsSL "$base/$archive" -o "$tmp/$archive"
  curl -fsSL "$base/checksums.txt" -o "$tmp/checksums.txt"
  expected=$(awk -v f="$archive" '$2 == f { print $1; exit }' "$tmp/checksums.txt")
  [ -n "$expected" ] || { echo "Missing checksum for $archive" >&2; exit 1; }
  printf '%s  %s\n' "$expected" "$tmp/$archive" | sha256sum -c -
  tar -xzf "$tmp/$archive" -C "$tmp" shhwitch
  install -Dm755 "$tmp/shhwitch" "$HOME/.local/bin/shhwitch"
)
```

You can also download archives manually for macOS or Linux from [GitHub Releases](https://github.com/ericlitman/shhwitch/releases), verify against `checksums.txt`, extract `shhwitch`, and place it on your `PATH`.

## Where to run it

- **Single machine:** Run `shhwitch` on the same machine as T3 Code.
- **Multiple T3 Code hosts:** Run **one** `shhwitch` daemon on an always-online server that can reach every T3 Code host over HTTPS, Tailscale, or your LAN. Do not install a second daemon on a laptop that sleeps or switches networks; running more than one controller against the same T3 server causes conflicting switches and recovery actions.
- **Monitoring laptops:** Monitoring a laptop from that central daemon is supported. When a configured host sleeps or disconnects, `/health` returns HTTP 503 after disconnect or after more than 40 seconds without frames (and `shhwitch status` exits non-zero), while other configured hosts continue operating normally.

### For AI agents

Before installing or configuring `shhwitch`, confirm three things with the user:

1. Which always-online host should run the single `shhwitch` daemon.
2. Which T3 Code servers to monitor and their URLs (monitoring laptops is supported; when a laptop sleeps or disconnects, `/health` returns HTTP 503 after disconnect or more than 40 seconds without frames and `shhwitch status` exits non-zero while other hosts continue operating normally).
3. Which drivers and provider instances to include or exclude. Remind the user that T3 must have usage access enabled for providers that require it, and that metered or API-key instances stay excluded unless explicitly opted in with `--allow-metered` (`allowMeteredInstances`).

## Quickstart

Issue a T3 session token on each T3 Code server that `shhwitch` will monitor (`t3 auth session issue` defaults to 30 days, so pass `--ttl 365d` for a long-lived daemon token):

```sh
t3 auth session issue --ttl 365d --scope orchestration:read --scope orchestration:operate --scope settings:write --token-only
```

Enable usage access in T3 for providers that require it, then test and save the first host:

```sh
shhwitch init --dry-run --name local --base-url http://127.0.0.1:3773
shhwitch init --name local --base-url http://127.0.0.1:3773 \
  --drivers codex,claudeAgent \
  --exclude personal
shhwitch check
shhwitch service install
shhwitch status
```

`init` prompts for the T3 URL when run interactively without `--base-url` and `--token-file`, and hides the token as you type. The default URL is `http://127.0.0.1:3773`. For remote servers use HTTPS. A plain `http://` URL to a non-loopback server, such as a Tailscale or LAN address, requires `--allow-insecure-http`, which saves `"allowInsecureHttp": true` for that host. Both `init` and `host add` copy the supplied token into a new private `0600` file inside the config directory and leave any `--token-file` untouched on disk. To script setup without keeping duplicate token files, pipe `t3 auth session issue ... --token-only` on stdin instead of passing `--token-file /path/to/private/token`.

Use `--dry-run` to verify connectivity and inspect discovered accounts (including reported emails) and health without creating or modifying files. `--dry-run` exits non-zero if the host is degraded, so an unfiltered discovery run may exit 1 before you rerun with `--drivers`, `--include`, or `--exclude`. Filter flags (`--drivers`, `--include`, `--exclude`, `--allow-metered`) accept comma-separated values or repeated flags. Pin account emails with repeatable `--expected-email instanceId=email`. `init` refuses to overwrite an existing config; use `shhwitch host add` for additional servers.

Inspect or manage the running service:

```sh
shhwitch status --json
shhwitch service status
shhwitch service restart
shhwitch service logs --lines 50
shhwitch service logs --lines 0 --follow
```

`shhwitch status` and `shhwitch status --json` exit non-zero when the daemon returns HTTP 503 (degraded health or damaged journal) while still printing the complete health payload to stdout. In shell scripts piping `shhwitch status --json` into `jq`, enable `set -o pipefail` so a non-zero exit from `shhwitch` is not masked.

Use `shhwitch run` to run in the foreground. `shhwitch service uninstall` stops and removes the service while keeping your config, tokens, and journal.

## Multiple servers

Manage hosts from the CLI:

```sh
shhwitch host add studio2 --base-url https://studio2.example.ts.net \
  --include work,backup \
  --expected-email work=team@example.org \
  --expected-email backup=backup@example.org
shhwitch host list
shhwitch host remove studio2
shhwitch service restart
```

`host add` verifies the server live before writing and refuses duplicate host names unless `--replace` is passed. `--replace` replaces the entire host entry, including all filter and email-pin fields. `shhwitch` loads its configuration at startup, so run `shhwitch service restart` after adding, replacing, or removing hosts. `host remove` refuses to remove the last remaining host. `host add --replace` and `host remove` leave token files on disk.

On Linux the config defaults to `$XDG_CONFIG_HOME/shhwitch/config.json` or `~/.config/shhwitch/config.json`. On macOS it defaults to `~/Library/Application Support/shhwitch/config.json`. Override the path with `SHHWITCH_CONFIG` or `--config PATH`. The flag takes precedence.

```json
{
  "version": 1,
  "healthAddr": "127.0.0.1:8322",
  "hosts": [
    {
      "name": "local",
      "baseUrl": "http://127.0.0.1:3773",
      "tokenFile": "default.token",
      "drivers": ["codex", "claudeAgent"],
      "excludeInstances": ["personal"]
    },
    {
      "name": "remote",
      "baseUrl": "https://t3.example.org",
      "tokenFile": "remote.token",
      "includeInstances": ["work", "backup"],
      "expectedEmails": {
        "work": "team@example.org",
        "backup": "backup@example.org"
      }
    }
  ]
}
```

Keep config and token files at mode `0600` and their directories at `0700`. Relative paths resolve from the config directory. The locked recovery journal lives in `$XDG_STATE_HOME/shhwitch` or `~/.local/state/shhwitch`. Set `stateDir` to change it.

Exclusions win over inclusions. Email pins reject mismatches. Logins for one account share quota within a workspace. `shhwitch` skips ambiguous workspace identities. It excludes API keys and instances reporting unsupported usage by default. Naming an instance in a host's `allowMeteredInstances` permits **billable traffic** when all compatible subscriptions have confirmed exhaustion.

## How switching works

![How shhwitch picks the next account: Account B beats fuller Account C because its limit resets sooner, then updates defaults and resumes stopped work](docs/assets/how-shhwitch-works-dark.svg)

Every 30 seconds `shhwitch` ranks accounts within each driver for the selected model. It favors the earliest reset of the longest allowance, then the earliest session reset, then the least remaining quota. It keeps the current instance on a tie. Defaults, fallbacks, favorites, and enabled scheduled tasks each use their own model. A fallback prefers a different account.

Idle threads move on exhaustion. Threads bound exclusively to managed fresh-session tasks can move earlier. Manual snoozes stay in effect. A failed run can continue through T3's automatic quota snooze. An open pull request monitor alone does not block recovery. Threads that a T3 workflow starts are left alone, because the workflow switches accounts itself.

`shhwitch` requests a fresh reading after a usage-limit failure and checks the thread again before continuing. It saves the intended continuation before sending it and reconciles uncertain sends after restart. A missing confirmation after 60 seconds leaves the failure pending until T3 publishes evidence. Muse relies on live session reports. Unknown Antigravity model families stay on their current account.

`shhwitch check` connects directly to each configured T3 server and checks live reachability and account health (missing usage access, missing or stale quota, probe failures, and missing included providers); it does not inspect the daemon's recovery journal or test write scopes. `shhwitch status` reads the running daemon's loopback endpoint `GET /health` (with `--json` for machine-readable output). HTTP 503 reports degraded hosts, stale data, permission failures, or a damaged journal and causes `shhwitch status` to exit non-zero. A damaged journal stops thread changes while independent settings and task updates can continue.
