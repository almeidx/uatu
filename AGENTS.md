# AGENTS.md

uatu is a single-binary Rust CLI that wraps cron jobs: output passes
through to cron unchanged, the exit code is preserved, runs are recorded in
SQLite, and Discord/SMTP alerts are sent. Linux is the supported platform.

## The one rule that outranks everything

**Wrapping a job must never make it behave differently than the bare cron
line.** No uatu failure — config, disk, database, network, reporter — may
prevent or alter the child's execution, its output bytes, or the exit code
cron sees. When uatu breaks, the job still runs and uatu degrades
(passthrough mode, metadata-only mode, queued deliveries). If a change
trades this property for anything else, the change is wrong.

Practical consequences:
- `uatu run` returns the child's exit code whenever a child started.
  Reserved codes (only when the child did NOT produce them): 124 timeout,
  125 uatu pre-start failure, 126 not executable, 127 not found,
  128+N child killed by signal N, 2 CLI usage.
- Panics anywhere in the post-child path (delivery, capture finalize,
  pruning) are bugs: they replace the child's exit code.
- Inspection commands (`history`, `show`, `status`) must never perform
  network I/O; only `run` and `flush` deliver notifications.
- Raw passthrough is never gated on capture/redaction work.

## Build / test / lint (CI runs exactly these)

    cargo test                                  # unit + integration + reporter
    cargo clippy --all-targets -- -D warnings   # zero warnings policy
    cargo fmt --check

All three must pass before any commit is considered done. Tests are
Linux-only and run real subprocesses; they need no network (reporter tests
use in-process fake Discord/SMTP servers).

## Test harness map

- `tests/common/mod.rs` — `TestEnv` gives each test an isolated temp state
  dir and a built `uatu` binary; `FakeDiscord::start(vec![Behavior::...])`
  scripts webhook responses (Ok/RateLimited/Status/Hang); `FakeSmtp` for
  email. Prefer these over mocks. `TestEnv::sql()` is a raw SQLite connection
  for asserting on stored state (the schema is a stable on-disk contract);
  `Db`'s own connection is private.
- `UATU_TEST_BIN=/abs/path/uatu cargo test --test '*'` runs the integration
  tests against another binary. CI does that with the musl release builds, so do
  not assert on libc error wording that differs there (use `(os error N)`).
- Send-budget timing in tests is controlled with env vars
  `UATU_PER_REPORTER_BUDGET_MS` and `UATU_OVERALL_BUDGET_MS`
  (see `src/report.rs`) — use them instead of long sleeps.
- Unit tests live in `#[cfg(test)] mod tests` inside each source file
  (`src/db/tests.rs` for the state layer).

## Conventions

- Module-level `//!` docs state the module's contract; keep them accurate
  when changing behavior.
- Error policy by command family: the `run` path warns to stderr and
  degrades (never fails the job); every other command returns
  `Err(message)`, which `main` prints as `uatu: error: ...` with exit 1.
  Stderr diagnostics go through `util::warn` / `util::error`. State errors
  use `db::StateError`.
- Command output goes through `util::outln!`, never `println!`, which panics
  when stdout is unwritable. A closed reader is normal and changes nothing;
  any other write error is reported by `main` after the work is done. Only the
  wizard stops: it must not take answers to questions that nobody saw.
- A closed vocabulary (run status, event, digest period, capture mode, ...)
  is declared once with `util::string_enum!`; never match on its string
  names elsewhere.
- The config section structs in `src/config.rs` are the schema: known keys,
  parsing and `Config::to_toml` all derive from their serde fields.
- State writes that must not outlive a deadline go through
  `Db::with_deadline` (or take a `deadline`); nothing outside `src/db/`
  touches the connection or its busy timeout.
- File modes are part of the contract: state dir and per-run output dirs
  0700, db/oplog/lock/output files 0600.
- Redaction applies to everything stored or sent (captured output, argv,
  oplog, notifications) — but never to the raw passthrough. Env var values
  are never stored, names only.
- `--json` output is a stable contract: additive-only — never
  rename, remove, or re-type a field. Timestamps RFC 3339 UTC; durations
  integer milliseconds; enums snake_case.

## Where things live

Dependencies point down this list: `commands` → `report` → `message` /
`digest` → `events` → `db` / `config` → `util`.

- `src/main.rs` — the clap command tree; dispatch only.
- `src/commands/` — one module per command (`run`, `flush`, `inspect`,
  `prune`, `init`, `validate`, `cron`, `notify`, `configure`), each declaring
  its own `clap::Args`. `mod.rs` holds `StateArgs` and the shared
  config + state opening.
- `src/commands/run.rs` — the wrapper itself (spawn, process group,
  passthrough pump, timeout TERM→KILL, capture coordination, delivery).
  The most invariant-critical file in the repo; change with tests.
- `src/db/` — SQLite state: `mod.rs` (open, deadlines, `RunStatus`),
  `migrate.rs` (schema, forward-only via `user_version`), `runs.rs`,
  `deliveries.rs` (immediate delivery state machine), `cohorts.rs` (digest
  cohorts and SQL aggregation).
- `src/retention.rs` — prune by age and by stored bytes.
- `src/events.rs` — event vocabulary and routing (which reporters get which
  event for which job), digest queueing.
- `src/message.rs` — per-run and test notification content, rendered per
  reporter kind; `src/digest.rs` — aggregate digest rendering.
- `src/report.rs` — Discord/SMTP senders, backoff/retry/expiry, the delivery
  drivers.
- `src/config.rs` — schema, lenient parsing, `to_toml`, effective settings.
- `src/capture.rs` / `src/redact.rs` — capped capture and redaction.
- `src/quote.rs` — paths in one-line messages and in suggested shell commands.
- `src/reconcile.rs` + `src/liveness.rs` — stale-run detection
  (pid + /proc start time + boot id; never bare `kill(pid, 0)`).
- `src/prompt.rs` — the `Ui` prompt trait with two backends: `TermUi`
  (`inquire`-backed terminal UI) when stdin/stdout are a TTY, and `LinePrompt`
  (line-at-a-time, generic over `BufRead`/`Write`) for pipes, CI, and tests, so
  the wizard stays scriptable. Esc → `Cancel`, Ctrl-C → `Abort`; input ending
  before a required answer is valid is also `Cancel`.
- `src/commands/configure.rs` — `config wizard` / `init --interactive`: the
  menu-driven wizard. Writes 0600, backs up any existing file, and reuses
  `notify test` for the optional end-of-wizard test send.
