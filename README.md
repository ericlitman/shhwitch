# shhwitch

`shhwitch` automatically switches your T3 accounts for you, handling the exact same switch you'd normally make by hand whenever a subscription runs low. It reads your usage directly from T3 Code, so the moment a model hits its quota, it moves you over to another provider in the same model family. It runs on both macOS and Linux.

## Install

```sh
brew install ericlitman/tap/shhwitch
```

Or install with Go 1.27.1 or newer.

```sh
go install github.com/ericlitman/shhwitch@latest
```

You can also download the archive for your OS and CPU from [GitHub Releases](https://github.com/ericlitman/shhwitch/releases). Verify it against `checksums.txt`, extract it and put `shhwitch` on your PATH.

## Quickstart

Give shhwitch a T3 session token with `orchestration:read`, `orchestration:operate` and `settings:write`. Enable usage access in T3 for providers that need it.

```sh
shhwitch init
shhwitch service install
shhwitch status
```

`init` prompts for the T3 URL and hides the token as you type. The default URL is `http://127.0.0.1:3773`. For remote servers use HTTPS. A plain `http://` URL to a server that is not on loopback, such as a Tailscale or LAN address, requires `--allow-insecure-http`, which saves `"allowInsecureHttp": true` for that host. To script setup, use `shhwitch init --base-url https://t3.example.org --token-file /path/to/private/token` or pipe a single token on stdin. Setup verifies the connection and reports usage access and quota windows before saving. It leaves existing files intact.

Review the generated config before starting the service. By default, shhwitch manages eligible logins for every driver. Use `includeInstances` to restrict it to the accounts you choose.

Use `shhwitch run` to run in the foreground. Run only one controller per environment. `shhwitch service status` checks systemd or launchd. `shhwitch service uninstall` removes the service and keeps your config, tokens and journal.

## Multiple servers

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

Exclusions win over inclusions. Email pins reject mismatches. Logins for one account share quota within a workspace. shhwitch skips ambiguous workspace identities. It excludes API keys and instances reporting unsupported usage by default. Naming an instance in a host's `allowMeteredInstances` permits **billable traffic** when all compatible subscriptions have confirmed exhaustion.

## How switching works

Every 30 seconds shhwitch ranks accounts within each driver for the selected model. It favors the earliest reset of the longest allowance, then the earliest session reset, then the least remaining quota. It keeps the current instance on a tie. Defaults, fallbacks, favorites and enabled scheduled tasks each use their own model. A fallback prefers a different account.

Idle threads move on exhaustion. Threads bound exclusively to managed fresh-session tasks can move earlier. Manual snoozes stay in effect. A failed run can continue through T3's automatic quota snooze. An open pull request monitor alone does not block recovery.

shhwitch requests a fresh reading after a usage-limit failure and checks the thread again before continuing. It saves the intended continuation before sending it and reconciles uncertain sends after restart. A missing confirmation after 60 seconds leaves the failure pending until T3 publishes evidence. Muse relies on live session reports. Unknown Antigravity model families stay on their current account.

`shhwitch status` reads the loopback endpoint `GET /health`. HTTP 503 reports degraded hosts, stale data, permission failures or a damaged journal. A damaged journal stops thread changes while independent settings and task updates can continue.
