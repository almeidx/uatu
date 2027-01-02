# uatu

Observe cron jobs without replacing cron.

Uatu is a single-binary wrapper for crontab entries. The job's output still
reaches cron byte-for-byte and its exit code is preserved; every run is
recorded locally, and Discord or email alerts can be sent on failure,
recovery, stale runs, and long runs.

```cron
0 2 * * * /usr/local/bin/uatu run --name nightly-backup -- /usr/local/bin/backup
*/10 * * * * /usr/local/bin/uatu flush
```

**Wrapping a job never makes it behave differently than the bare cron line.**
If uatu's config, disk, database, or network breaks, the job still runs and
uatu degrades.

Uatu only observes runs that start. A crontab typo, a dead cron daemon, or an
offline host produces no alert.

## Install

Linux is the only supported platform, on `x86_64` and `aarch64`. On Arch Linux,
Debian, Ubuntu and the RHEL family, uatu comes from a package repository and
updates with the rest of the system.

### 1. Add the repository

You only need to do this once. [My other apps](https://almeidx.dev/projects)
come from the same repository.

```sh
# Arch
curl -fsSL https://pkgs.almeidx.dev/key.asc | sudo pacman-key --add -
sudo pacman-key --lsign-key E24E5216F8F7623055A806469D332CA71800DFB8
grep -q '^\[almeidx\]' /etc/pacman.conf ||
  printf '\n[almeidx]\nServer = https://pkgs.almeidx.dev/arch/$arch\n' | sudo tee -a /etc/pacman.conf
```

```sh
# Debian, Ubuntu
sudo install -d /etc/apt/keyrings
sudo curl -fsSL https://pkgs.almeidx.dev/key.asc -o /etc/apt/keyrings/almeidx.asc
echo "deb [signed-by=/etc/apt/keyrings/almeidx.asc] https://pkgs.almeidx.dev/apt stable main" |
  sudo tee /etc/apt/sources.list.d/almeidx.list
```

```sh
# RHEL, AlmaLinux, Rocky Linux, Fedora
sudo tee /etc/yum.repos.d/almeidx.repo << 'EOF'
[almeidx]
name=almeidx
baseurl=https://pkgs.almeidx.dev/rpm/$basearch
gpgcheck=1
repo_gpgcheck=1
gpgkey=https://pkgs.almeidx.dev/key.asc
EOF
```

The key's fingerprint is `E24E5216F8F7623055A806469D332CA71800DFB8`.

### 2. Install uatu

```sh
# Arch
sudo pacman -Syu uatu
```

```sh
# Debian, Ubuntu
sudo apt update && sudo apt install uatu
```

```sh
# RHEL, AlmaLinux, Rocky Linux, Fedora
sudo dnf install uatu
```

To build from source instead:

```sh
cargo install --git https://github.com/almeidx/uatu
```

## Quick start

```sh
uatu config wizard         # interactive setup; or `uatu init` for a commented template
uatu config validate       # strict: unknown keys, bad durations, bad regexes
uatu notify test           # test message through each reporter
uatu cron example --name nightly-backup   # crontab lines with absolute paths
```

```sh
uatu history               # recent runs
uatu show <run-id-prefix>  # one run; add --stdout / --stderr for captured output
uatu status                # active and stale runs
```

`history`, `show`, and `status` take `--json`. Without a config file uatu
runs local-only: history and capture, no alerts.

## Wrapping cron lines

Prepend `uatu run --name <id> --` to the command. For lines that need a shell
(`cd`, pipes, redirects, `&&`), pass one quoted string with `--shell`:

```cron
0 1 * * * /usr/local/bin/uatu run --name cleanup --shell -- 'cd /srv/app && ./cleanup.sh | tee cleanup.log'
```

- Use absolute paths: cron's `PATH` is usually `/usr/bin:/bin`.
- Shell mode runs `$SHELL -c '<string>'`, not a login shell. Under cron
  `SHELL` is usually `/bin/sh`.
- Pass `--name` for any job whose arguments vary. Without it the job id is
  derived from the full argument list, so `backup --date $(date +%F)` becomes
  a new job every day.

### Exit codes

`uatu run` returns the child's exit code. Otherwise:

| Code | Meaning |
| --- | --- |
| 124 | `--timeout` fired |
| 125 | uatu failed before starting the command |
| 126 | command not executable |
| 127 | command not found |
| 128+N | child killed by signal N |
| 2 | CLI usage error |

## Configuration

One TOML file: `--config PATH`, else `~/.config/uatu/uatu.toml`, else
`/etc/uatu/uatu.toml`. `uatu init --stdout` prints every key with comments.

Precedence: CLI flag > `[jobs.<name>]` > global > built-in default. At
runtime unknown keys only warn; `uatu config validate` rejects them. It also
quotes the line or value that is wrong. Runtime messages do not, because they
end up in cron mail and in the log.

When the file cannot be read or parsed, `uatu run` warns and runs the job
without alerts. It records the run, but not its output or command line, because
the redaction rules are unknown. `uatu flush` and `uatu prune` do nothing and
fail until it is repaired. The same goes for a default location that uatu cannot
look into, or where `uatu.toml` or its directory `uatu` is a dangling symlink,
unless the other location has a usable file. If you want no config in that case,
pass `--config /dev/null`.

```toml
[notify]
events = ["failure", "recovery"]   # success | failure | recovery | stale | long_run
reporters = ["discord.default", "smtp.ops"]
digest = "daily"                   # off | hourly | daily | weekly | monthly

[reporters.discord.default]
webhook_url = "https://discord.com/api/webhooks/..."

[reporters.smtp.ops]
host = "smtp.example.com"
tls = "starttls"                   # starttls | smtps | none
from = "uatu@example.com"
recipients = ["ops@example.com"]
events = ["failure", "stale"]      # this reporter only gets these

[jobs.nightly-backup]
timeout = "2h"
expected_duration = "30m"
digest = "off"
```

- Default events are `success` and `failure`. A reporter's own `events`
  narrows what that reporter receives.
- `recovery` fires when a run succeeds after a failed one.
- `long_run` fires once, mid-run, when the expected duration passes.
  `--expected-duration` enables it; with `expected_duration` in config, add
  `long_run` to the job's `events`.
- A digest is one summary message per reporter, host, and UTC window,
  covering the runs uatu observed. It is sent by the first `run` or `flush`
  after the window closes and does not replace immediate alerts. A reporter
  with an `events` list gets digests only if the list includes `digest`.

## Delivery

`uatu run` sends alerts when the job ends, capped at 10s per reporter and 30s
overall. Anything unsent is queued, and `uatu flush` retries it with backoff
for up to 7 days. Stale runs are also alerted from `flush`, so keep the
`*/10` flush line in your crontab.

Delivery is at-least-once: a retry after a timeout can produce a duplicate.
Late notifications are marked as delayed.

## Output capture and retention

Passthrough to cron is immediate; capture runs separately and cannot slow it.
By default uatu stores the first 64 KiB and the last 1 MiB of each stream.
`capture_mode = "full"` stores everything and can fill the disk. Capture is
skipped when free space is below `min_free_bytes` (default 100MB).

Runs are kept for 30 days and captured output up to 1 GB, oldest removed
first. Pruning runs from `uatu flush` or `uatu prune [--dry-run]`. While a value
in `[retention]` or `[global]` is invalid, both do nothing and fail, so `flush`
does not send queued alerts either.

## Redaction

`[redaction]` literals and regexes, plus your webhook URLs and SMTP passwords,
are removed from everything uatu stores or sends: captured output, the
recorded command line, the log, and notifications. Environment variable
values are never stored. Passthrough to cron is not redacted.

Rules match within a single line. If the redaction config is invalid or the
config file is unusable, the job still runs, but capture and alerts are disabled
for that run and its command line is not recorded.

## State

`~/.local/state/uatu` per user (`--data-dir` or `global.data_dir` to change):
a SQLite database, captured output, and a JSONL log. Directories are 0700 and
files 0600. The directory must be on a local filesystem, not NFS.

If the state directory or database is unavailable, the job runs as plain
passthrough with no history. A run whose wrapper died (crash, power loss) is
marked `stale` the next time uatu looks.

## JSON output

`--json` is additive-only: fields are never renamed, removed, or re-typed.
Timestamps are RFC 3339 UTC, durations integer milliseconds, enums
snake_case, absent values `null`.

## Development

Rust 1.100 or newer.

```sh
cargo test
cargo clippy --all-targets -- -D warnings
cargo fmt --check
```

License: Apache-2.0.
