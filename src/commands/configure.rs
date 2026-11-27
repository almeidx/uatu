//! Interactive configuration wizard (`config wizard` / `init --interactive`,
//! SPEC §3).
//!
//! A hub-and-spoke flow: the user repeatedly picks an area to configure
//! (reporters, notification routing, per-job overrides, global/capture,
//! retention/redaction), then saves. Every question offers a default that
//! Enter accepts, so a user can skip straight to a working config. The result
//! is rendered to the `[reporters.*]` / `[jobs.*]` / ... schema (SPEC §4) and
//! written 0600; an optional final step reuses `notify test` (SPEC §3) to
//! verify reporters end to end.
//!
//! This command writes config and (only when the user opts in at the end)
//! sends test notifications. It never opens run state or touches the database.

use std::fmt::Display;
use std::io;
use std::path::{Path, PathBuf};

use crate::commands::notify::send_tests;
use crate::commands::{CmdResult, write_config_file};
use crate::config::{
    self, ByteSize, CaptureMode, Config, DigestPeriod, DiscordCfg, Dur, JobCfg, ReporterKind,
    SmtpCfg, SmtpTls,
};
use crate::events::{DEFAULT_EVENTS, Event};
use crate::identity::{SLUG_PATTERN, valid_slug};
use crate::prompt::{self, LinePrompt, PromptError, PromptResult, TermUi, Ui};
use crate::redact::Redactor;
use crate::state;
use crate::util::{parse_bytes, parse_duration, parse_env_assignment, warn};

#[derive(clap::Args)]
pub struct WizardArgs {
    /// Config file to create or update (default: standard config location)
    #[arg(long, value_name = "PATH")]
    pub config: Option<PathBuf>,
}

/// Events offered in the global / per-job routing menus: the immediate ones.
/// `digest` would be inert there (see [`Event::is_immediate`]).
fn routing_event_names() -> Vec<&'static str> {
    Event::ALL
        .iter()
        .filter(|e| e.is_immediate())
        .map(|e| e.as_str())
        .collect()
}

/// Run the wizard against `target` (`--config` for `config wizard`, `--path`
/// for `init --interactive`), or the standard config location.
pub fn cmd_configure(target: Option<PathBuf>) -> CmdResult {
    let target = target
        .or_else(|| config::resolve_config_path(None))
        .unwrap_or_else(config::default_config_target);

    let mut cfg = Config::default();
    let existed = target.exists();
    if existed {
        let loaded = config::load_runtime(Some(&target));
        if let Some(e) = &loaded.invalid {
            warn(format_args!("existing config is unusable ({e})"));
            warn("a backup is kept; the wizard starts from an empty config");
        } else {
            loaded.warnings.iter().for_each(warn);
            if let Some(e) = &loaded.redaction_invalid {
                warn(e);
                warn(
                    "the wizard starts from an empty [redaction] and rewrites the table from scratch",
                );
            }
            cfg = loaded.config;
        }
        println!("Editing existing config: {}", target.display());
        println!("Comments and formatting are normalized on save; a .bak backup is kept.");
    }

    // Arrow-key TUI when attached to a terminal; line-based reader otherwise
    // (pipes, redirected input, tests) so the wizard stays fully scriptable.
    let outcome_res = if prompt::stdio_is_tty() {
        run_wizard(&mut cfg, &mut TermUi)
    } else {
        let stdin = io::stdin();
        let stdout = io::stdout();
        let mut p = LinePrompt::new(stdin.lock(), stdout.lock());
        run_wizard(&mut cfg, &mut p)
    };

    let outcome = match outcome_res {
        Ok(o) => o,
        // Ctrl-C (Abort) exits the wizard; a stray Cancel that reached the top
        // is treated the same — write nothing.
        Err(PromptError::Abort) | Err(PromptError::Cancel) => {
            println!("\nCancelled — no changes written.");
            return Ok(0);
        }
        Err(PromptError::Io(e)) => return Err(format!("input error: {e}")),
    };

    let send_test = match outcome {
        Outcome::Quit => {
            println!("No changes written.");
            return Ok(0);
        }
        Outcome::Save { send_test } => send_test,
    };

    let rendered = render_config(&cfg);
    if existed {
        let bak = backup_path(&target);
        // Write the backup through write_0600 (not fs::copy, which would
        // inherit the source file's mode) so a previously loose-mode config
        // never leaves its webhook URLs / SMTP passwords world-readable.
        std::fs::read(&target)
            .and_then(|bytes| state::write_0600(&bak, &bytes))
            .map_err(|e| {
                format!(
                    "cannot back up {} to {}: {e}",
                    target.display(),
                    bak.display()
                )
            })?;
        println!("Backed up previous config to {}", bak.display());
    }
    write_config_file(&target, rendered.as_bytes())?;
    println!("Wrote {}", target.display());
    println!("Run `uatu config validate` to double-check.");

    if send_test {
        println!("Sending test notification(s)...");
        return send_tests(Some(target), None);
    }
    Ok(0)
}

enum Outcome {
    Save { send_test: bool },
    Quit,
}

/// Ends on "Review & save" (also the menu's default, so an exhausted input
/// stream saves what was gathered) or "Quit".
fn run_wizard<U: Ui>(cfg: &mut Config, p: &mut U) -> PromptResult<Outcome> {
    p.say("uatu interactive configuration")?;
    p.say("Enter accepts the [default]; Esc goes back; Ctrl-C quits without saving.")?;
    loop {
        p.say("")?;
        p.say(&format!(
            "Current: {} Discord, {} email reporter(s), {} job(s).",
            cfg.discord.len(),
            cfg.smtp.len(),
            cfg.jobs.len()
        ))?;
        let choice = match p.select(
            "What would you like to configure?",
            &[
                "Reporters (Discord / email alerts)",
                "Notification routing (events, failure output)",
                "Job overrides (per-job settings)",
                "Global & capture settings",
                "Retention & redaction",
                "Review & save",
                "Quit without saving",
            ],
            5,
        ) {
            Ok(c) => c,
            // Esc at the top menu has nowhere to go back to: just redisplay it.
            Err(PromptError::Cancel) => continue,
            Err(e) => return Err(e),
        };
        let section = match choice {
            0 => configure_reporters(cfg, p),
            1 => configure_notify(cfg, p),
            2 => configure_job(cfg, p),
            3 => configure_global(cfg, p),
            4 => configure_retention_redaction(cfg, p),
            5 => break,
            _ => return Ok(Outcome::Quit),
        };
        match section {
            Ok(()) => {}
            // Esc inside a section discards its pending edits and returns here.
            Err(PromptError::Cancel) => p.say("  (cancelled — back to menu)")?,
            Err(e) => return Err(e),
        }
    }

    let send_test = if cfg.discord.is_empty() && cfg.smtp.is_empty() {
        false
    } else {
        match p.confirm(
            "Send a test notification through the configured reporters now?",
            true,
        ) {
            Ok(b) => b,
            Err(PromptError::Cancel) => false,
            Err(e) => return Err(e),
        }
    };
    Ok(Outcome::Save { send_test })
}

/// The reporter menu loop; "Done" is its default, so it ends when input does.
fn configure_reporters<U: Ui>(cfg: &mut Config, p: &mut U) -> PromptResult<()> {
    loop {
        let kind = match p.select(
            "Add or edit a reporter:",
            &["Discord webhook", "Email (SMTP)", "Done with reporters"],
            2,
        ) {
            Ok(k) => k,
            // Esc at the reporter menu leaves the section (back to the hub).
            Err(PromptError::Cancel) => return Ok(()),
            Err(e) => return Err(e),
        };
        let added = match kind {
            0 => add_discord(cfg, p),
            1 => add_smtp(cfg, p),
            _ => return Ok(()),
        };
        match added {
            Ok(()) => {}
            // Esc while adding one reporter discards just it; stay in the menu.
            Err(PromptError::Cancel) => p.say("  (cancelled this reporter)")?,
            Err(e) => return Err(e),
        }
    }
}

fn add_discord<U: Ui>(cfg: &mut Config, p: &mut U) -> PromptResult<()> {
    let name = p.text_validated("Reporter name", Some("default"), slug_check)?;
    let existing = cfg.discord.get(&name);
    let webhook_url = p.text_validated(
        "Discord webhook URL",
        existing.map(|d| d.webhook_url.as_str()),
        |a| {
            if config::valid_webhook_url(a) {
                Ok(())
            } else {
                Err("must be an http(s):// URL".into())
            }
        },
    )?;
    let events = ask_event_restriction(p, existing.and_then(|d| d.events.clone()))?;
    let max_message_chars = existing.and_then(|d| d.max_message_chars);
    let full_name = ReporterKind::Discord.full_name(&name);
    cfg.discord.insert(
        name,
        DiscordCfg {
            webhook_url,
            max_message_chars,
            events,
        },
    );
    enable_global_reporter(cfg, &full_name);
    p.say(&format!(
        "  ✓ {full_name} saved and enabled in [notify].reporters"
    ))?;
    Ok(())
}

fn add_smtp<U: Ui>(cfg: &mut Config, p: &mut U) -> PromptResult<()> {
    let name = p.text_validated("Reporter name", Some("ops"), slug_check)?;
    let existing = cfg.smtp.get(&name);

    let host = ask_required(p, "SMTP host", existing.map(|s| s.host.as_str()))?;
    let tls = select_from(
        p,
        "Transport security:",
        SmtpTls::ALL,
        SmtpTls::NAMES,
        existing
            .and_then(|s| s.tls)
            .unwrap_or(config::DEFAULT_SMTP_TLS),
    )?;
    if tls == SmtpTls::None {
        p.say(
            "  ! note: tls = none sends mail and credentials in cleartext (localhost relays only)",
        )?;
    }
    let port_default = existing
        .and_then(|s| s.port)
        .unwrap_or_else(|| tls.default_port())
        .to_string();
    let port = p.text_parsed("SMTP port", Some(&port_default), |a| {
        match a.parse::<u16>() {
            Ok(n) if n >= 1 => Ok(n),
            _ => Err("must be a port number (1-65535)".to_string()),
        }
    })?;
    let username = ask_opt_string(
        p,
        "SMTP username (auth)",
        existing.and_then(|s| s.username.as_deref()),
    )?;
    let password = if username.is_some() {
        ask_opt_secret(
            p,
            "SMTP password",
            existing.and_then(|s| s.password.as_deref()),
        )?
    } else {
        None
    };
    let from = ask_required(p, "From address", existing.map(|s| s.from.as_str()))?;
    let rcpt_default = existing.map(|s| s.recipients.join(", "));
    let recipients = p.text_parsed(
        "Recipients (comma-separated)",
        rcpt_default.as_deref(),
        |a| {
            let list: Vec<String> = a
                .split(',')
                .map(str::trim)
                .filter(|x| !x.is_empty())
                .map(str::to_string)
                .collect();
            if list.is_empty() {
                Err("at least one recipient is required".to_string())
            } else {
                Ok(list)
            }
        },
    )?;
    let events = ask_event_restriction(p, existing.and_then(|s| s.events.clone()))?;
    let max_message_chars = existing.and_then(|s| s.max_message_chars);
    let full_name = ReporterKind::Smtp.full_name(&name);
    cfg.smtp.insert(
        name,
        SmtpCfg {
            host,
            port: Some(port),
            tls: Some(tls),
            username,
            password,
            from,
            recipients,
            max_message_chars,
            events,
        },
    );
    enable_global_reporter(cfg, &full_name);
    p.say(&format!(
        "  ✓ {full_name} saved and enabled in [notify].reporters"
    ))?;
    Ok(())
}

/// Ask whether a reporter should only receive a subset of events; `None` means
/// "all events" (the schema default).
fn ask_event_restriction<U: Ui>(
    p: &mut U,
    current: Option<Vec<String>>,
) -> PromptResult<Option<Vec<String>>> {
    let restrict = p.confirm(
        "Restrict this reporter to specific events? (No = all events)",
        current.is_some(),
    )?;
    if !restrict {
        return Ok(None);
    }
    // Every event: a reporter's own filter is the one place `digest` is a
    // meaningful opt-in / opt-out.
    let names = Event::NAMES;
    let defaults = event_defaults(current.as_deref(), names, names);
    let idx = p.multi_select(
        "Events for this reporter (include digest to receive aggregate summaries):",
        names,
        &defaults,
    )?;
    if idx.is_empty() {
        p.say("  ! note: no events selected — this reporter will stay silent until you add some")?;
    }
    Ok(Some(events_from_indices(&idx, names)))
}

fn enable_global_reporter(cfg: &mut Config, full_name: &str) {
    let list = cfg.notify.reporters.get_or_insert_with(Vec::new);
    if !list.iter().any(|r| r == full_name) {
        list.push(full_name.to_string());
    }
}

fn configure_notify<U: Ui>(cfg: &mut Config, p: &mut U) -> PromptResult<()> {
    let names = routing_event_names();
    let defaults = event_defaults(
        cfg.notify.events.as_deref(),
        &DEFAULT_EVENTS.map(Event::as_str),
        &names,
    );
    let idx = p.multi_select("Alert on which events (global default)?", &names, &defaults)?;
    let events = merge_events(&idx, &names, cfg.notify.events.as_deref());

    let all = cfg.reporter_names();
    let reporters = if all.is_empty() {
        p.say("  (no reporters configured yet — add some from the main menu to route alerts)")?;
        None
    } else {
        let current = cfg.notify.reporters.clone().unwrap_or_default();
        let opts: Vec<&str> = all.iter().map(|s| s.as_str()).collect();
        let defaults: Vec<bool> = all
            .iter()
            .map(|r| current.is_empty() || current.iter().any(|c| c == r))
            .collect();
        let idx = p.multi_select("Which reporters receive alerts globally?", &opts, &defaults)?;
        Some(
            idx.iter()
                .filter_map(|&i| all.get(i).cloned())
                .collect::<Vec<_>>(),
        )
    };

    let fo = p.confirm(
        "Include redacted output tails on failure alerts?",
        cfg.notify
            .failure_output
            .unwrap_or(config::DEFAULT_FAILURE_OUTPUT),
    )?;
    let digest = ask_global_digest(p, cfg.notify.digest)?;

    cfg.notify.events = Some(events);
    if let Some(reporters) = reporters {
        cfg.notify.reporters = Some(reporters);
    }
    cfg.notify.failure_output = Some(fo);
    cfg.notify.digest = digest;
    Ok(())
}

fn configure_job<U: Ui>(cfg: &mut Config, p: &mut U) -> PromptResult<()> {
    // The wizard never reads run history, so only configured jobs are known.
    let existing: Vec<String> = cfg.jobs.keys().cloned().collect();
    let name = if existing.is_empty() {
        match prompt_new_job_name(p)? {
            Some(n) => n,
            None => return Ok(()),
        }
    } else {
        let mut opts: Vec<String> = existing.clone();
        opts.push("+ Add a new job".to_string());
        let labels: Vec<&str> = opts.iter().map(|s| s.as_str()).collect();
        let idx = p.select("Which job?", &labels, labels.len() - 1)?;
        if idx < existing.len() {
            existing[idx].clone()
        } else {
            match prompt_new_job_name(p)? {
                Some(n) => n,
                None => return Ok(()),
            }
        }
    };

    let existed_job = cfg.jobs.contains_key(&name);
    let mut job = cfg.jobs.get(&name).cloned().unwrap_or_default();

    job.schedule_label = ask_opt_string(
        p,
        "Schedule label (display only)",
        job.schedule_label.as_deref(),
    )?;
    job.cwd = ask_opt_string(
        p,
        "Working directory (changes how the job runs)",
        job.cwd.as_deref(),
    )?;
    job.timeout = ask_opt_duration(p, "Timeout (kills the job when exceeded)", job.timeout)?;
    job.expected_duration = ask_opt_duration(
        p,
        "Expected duration (one long_run alert past this)",
        job.expected_duration,
    )?;

    let all = cfg.reporter_names();
    if !all.is_empty()
        && p.confirm(
            "Restrict this job to specific reporters? (No = use global)",
            job.reporters.is_some(),
        )?
    {
        let opts: Vec<&str> = all.iter().map(|s| s.as_str()).collect();
        let current = job.reporters.clone().unwrap_or_default();
        let defaults: Vec<bool> = all.iter().map(|r| current.iter().any(|c| c == r)).collect();
        let idx = p.multi_select("Reporters for this job:", &opts, &defaults)?;
        job.reporters = Some(idx.iter().filter_map(|&i| all.get(i).cloned()).collect());
    }

    if p.confirm(
        "Restrict this job to specific events? (No = use global)",
        job.events.is_some(),
    )? {
        let names = routing_event_names();
        let defaults = event_defaults(job.events.as_deref(), &names, &names);
        let idx = p.multi_select("Events for this job:", &names, &defaults)?;
        let events = merge_events(&idx, &names, job.events.as_deref());
        job.events = Some(events);
    }

    job.digest = ask_job_digest(p, job.digest)?;

    if p.confirm(
        "Set environment variables for this job?",
        !job.env.is_empty(),
    )? {
        // Blank stops, and blank is what an exhausted input stream answers.
        loop {
            let kv = p.text("NAME=value (blank to stop)", None)?;
            if kv.is_empty() {
                break;
            }
            match parse_env_assignment(&kv) {
                Ok((k, v)) => {
                    job.env.insert(k, v);
                }
                Err(_) => p.say("  ! expected NAME=value with a valid variable name")?,
            }
        }
    }

    // A job with no overrides configures nothing, so don't claim it was saved.
    if job != JobCfg::default() {
        cfg.jobs.insert(name.clone(), job);
        p.say(&format!("  ✓ job {name} saved"))?;
    } else if existed_job {
        cfg.jobs.remove(&name);
        p.say(&format!("  (all overrides cleared — removed job {name})"))?;
    } else {
        p.say("  (nothing set — job not recorded)")?;
    }
    Ok(())
}

/// `None` means the user cancelled (blank or an invalid name).
fn prompt_new_job_name<U: Ui>(p: &mut U) -> PromptResult<Option<String>> {
    let name = p.text(
        "New job name (matches `uatu run --name`, blank to cancel)",
        None,
    )?;
    if name.is_empty() {
        return Ok(None);
    }
    if let Err(rule) = slug_check(&name) {
        p.say(&format!("  ! invalid name; {rule}"))?;
        return Ok(None);
    }
    Ok(Some(name))
}

fn configure_global<U: Ui>(cfg: &mut Config, p: &mut U) -> PromptResult<()> {
    let host_default = cfg.host_name();
    let host = p.text("Host name shown in alerts", Some(&host_default))?;
    let mode = select_from(
        p,
        "Capture mode for child output:",
        CaptureMode::ALL,
        CaptureMode::NAMES,
        cfg.global
            .capture_mode
            .unwrap_or(config::DEFAULT_CAPTURE_MODE),
    )?;
    let stdout = p.confirm(
        "Capture stdout?",
        cfg.global
            .capture_stdout
            .unwrap_or(config::DEFAULT_CAPTURE_STDOUT),
    )?;
    let stderr = p.confirm(
        "Capture stderr?",
        cfg.global
            .capture_stderr
            .unwrap_or(config::DEFAULT_CAPTURE_STDERR),
    )?;
    let kill_grace = ask_opt_duration(p, "Kill grace (TERM→KILL window)", cfg.global.kill_grace)?;

    cfg.global.host_name = if host.trim().is_empty() {
        None
    } else {
        Some(host)
    };
    cfg.global.capture_mode = Some(mode);
    cfg.global.capture_stdout = Some(stdout);
    cfg.global.capture_stderr = Some(stderr);
    cfg.global.kill_grace = kill_grace;
    Ok(())
}

fn configure_retention_redaction<U: Ui>(cfg: &mut Config, p: &mut U) -> PromptResult<()> {
    let max_age = ask_opt_duration(p, "Retention: max age (e.g. 30d)", cfg.retention.max_age)?;
    let max_bytes = ask_opt_parsed(
        p,
        "Retention: max bytes (e.g. 1GB)",
        cfg.retention.max_bytes,
        |a| parse_bytes(a).map(ByteSize),
    )?;

    // Both loops stop on a blank answer, which is also what an exhausted input
    // stream gives.
    let mut literals = Vec::new();
    if p.confirm("Add redaction literal strings?", false)? {
        loop {
            let s = p.text("Literal to redact (blank to stop)", None)?;
            if s.is_empty() {
                break;
            }
            literals.push(s);
        }
    }
    let mut regexes = Vec::new();
    if p.confirm("Add redaction regex patterns?", false)? {
        loop {
            let s = p.text_validated("Regex to redact (blank to stop)", None, |a| {
                if a.is_empty() {
                    Ok(())
                } else {
                    Redactor::new(&[], &[a.to_string()], &[]).map(|_| ())
                }
            })?;
            if s.is_empty() {
                break;
            }
            regexes.push(s);
        }
    }

    cfg.retention.max_age = max_age;
    cfg.retention.max_bytes = max_bytes;
    for s in literals {
        if !cfg.redaction.literals.contains(&s) {
            cfg.redaction.literals.push(s);
        }
    }
    for s in regexes {
        if !cfg.redaction.regex.contains(&s) {
            cfg.redaction.regex.push(s);
        }
    }
    Ok(())
}

fn slug_check(a: &str) -> Result<(), String> {
    if valid_slug(a) {
        Ok(())
    } else {
        Err(format!("must match {SLUG_PATTERN}"))
    }
}

fn ask_required<U: Ui>(p: &mut U, label: &str, default: Option<&str>) -> PromptResult<String> {
    p.text_validated(label, default, |a| {
        if a.trim().is_empty() {
            Err("this field is required".into())
        } else {
            Ok(())
        }
    })
}

/// Pick one value of a `string_enum!` vocabulary (`T::ALL` with `T::NAMES`),
/// with the cursor starting on `current`.
fn select_from<U: Ui, T: Copy + PartialEq>(
    p: &mut U,
    question: &str,
    all: &[T],
    names: &[&str],
    current: T,
) -> PromptResult<T> {
    let default = all.iter().position(|v| *v == current).unwrap_or(0);
    Ok(all[p.select(question, names, default)?])
}

fn opt_hint(label: &str, has_current: bool) -> String {
    if has_current {
        format!("{label} (blank = keep, - = clear)")
    } else {
        format!("{label} (blank = none)")
    }
}

fn opt_answer(ans: &str) -> Option<&str> {
    (!ans.is_empty() && ans != "-").then_some(ans)
}

/// Optional field: blank keeps the current value (offered as the default),
/// `-` clears it, anything else must satisfy `parse`.
fn ask_opt_parsed<U: Ui, T>(
    p: &mut U,
    label: &str,
    current: Option<impl Display>,
    parse: impl Fn(&str) -> Result<T, String>,
) -> PromptResult<Option<T>> {
    let current = current.map(|c| c.to_string());
    p.text_parsed(
        &opt_hint(label, current.is_some()),
        current.as_deref(),
        |a| opt_answer(a).map(&parse).transpose(),
    )
}

fn ask_opt_string<U: Ui>(
    p: &mut U,
    label: &str,
    current: Option<&str>,
) -> PromptResult<Option<String>> {
    ask_opt_parsed(p, label, current, |a| Ok(a.to_string()))
}

fn ask_opt_duration<U: Ui>(
    p: &mut U,
    label: &str,
    current: Option<Dur>,
) -> PromptResult<Option<Dur>> {
    ask_opt_parsed(p, label, current, |a| parse_duration(a).map(Dur))
}

/// Like [`ask_opt_string`] but for secret values: the input is masked (via
/// `Ui::secret`) and the current value is never echoed, so it cannot be
/// offered as a default — a blank answer keeps it here.
fn ask_opt_secret<U: Ui>(
    p: &mut U,
    label: &str,
    current: Option<&str>,
) -> PromptResult<Option<String>> {
    let ans = p.secret(&opt_hint(label, current.is_some()))?;
    let kept = if ans.is_empty() {
        current
    } else {
        opt_answer(&ans)
    };
    Ok(kept.map(str::to_string))
}

fn event_defaults(current: Option<&[String]>, fallback: &[&str], names: &[&str]) -> Vec<bool> {
    let active: Vec<&str> = match current {
        Some(list) => list.iter().map(|s| s.as_str()).collect(),
        None => fallback.to_vec(),
    };
    names.iter().map(|name| active.contains(name)).collect()
}

fn events_from_indices(idx: &[usize], names: &[&str]) -> Vec<String> {
    idx.iter()
        .filter_map(|&i| names.get(i))
        .map(|s| s.to_string())
        .collect()
}

/// Build an event list from the multi-select result, then carry through any
/// already-configured *valid* event the menu could not display (e.g. `digest` in
/// `[notify].events`, which the lifecycle menu deliberately omits). Without this,
/// editing a section would silently drop schema-valid events the user never saw —
/// the wizard's round trip must stay value-lossless for what the schema models.
/// Unknown event names (e.g. a typo) are *not* carried through: re-emitting them
/// would produce a config that `config validate` rejects.
fn merge_events(idx: &[usize], names: &[&str], prior: Option<&[String]>) -> Vec<String> {
    let mut out = events_from_indices(idx, names);
    if let Some(prior) = prior {
        for e in prior {
            if Event::parse(e).is_some() && !names.contains(&e.as_str()) && !out.contains(e) {
                out.push(e.clone());
            }
        }
    }
    out
}

/// Global aggregate-digest cadence (`[notify].digest`). Jobs that inherit this
/// cadence share a reporter/host/window cohort. "off" is the schema default, so
/// it is stored as `None` (an absent key) rather than an explicit
/// `digest = "off"`.
fn ask_global_digest<U: Ui>(
    p: &mut U,
    current: Option<DigestPeriod>,
) -> PromptResult<Option<DigestPeriod>> {
    p.say("  One aggregate per eligible reporter, local host, cadence, and UTC window.")?;
    let period = select_from(
        p,
        "Aggregate digest of observed job executions (global default)?",
        DigestPeriod::ALL,
        DigestPeriod::NAMES,
        current.unwrap_or(DigestPeriod::Off),
    )?;
    Ok((period != DigestPeriod::Off).then_some(period))
}

/// Per-job digest override. Option 0 ("use global") clears the override so the
/// job joins the global cadence cohort. "off" excludes it; another cadence
/// creates a separate cohort.
fn ask_job_digest<U: Ui>(
    p: &mut U,
    current: Option<DigestPeriod>,
) -> PromptResult<Option<DigestPeriod>> {
    p.say(
        "  Use global to join its aggregate; off excludes this job; another cadence creates a separate cohort.",
    )?;
    let mut names = vec!["use global"];
    names.extend(DigestPeriod::NAMES);
    let di = current
        .and_then(|cur| DigestPeriod::ALL.iter().position(|d| *d == cur))
        .map_or(0, |i| i + 1);
    let sel = p.select(
        "Aggregate digest cadence for this job? (use global = join global cohort)",
        &names,
        di,
    )?;
    Ok(sel.checked_sub(1).map(|i| DigestPeriod::ALL[i]))
}

fn backup_path(target: &Path) -> PathBuf {
    let mut s = target.as_os_str().to_os_string();
    s.push(".bak");
    PathBuf::from(s)
}

/// Comments and unknown keys of an edited file are not carried over (unknown
/// keys are errors in `config validate` anyway).
fn render_config(cfg: &Config) -> String {
    format!(
        "# uatu configuration — generated by the interactive wizard.\n\
         # Re-run `uatu config wizard` to edit, or hand-edit and run `uatu config validate`.\n\
         \n{}",
        cfg.to_toml()
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn reparse(text: &str) -> config::Parsed {
        config::parse_document(&toml::from_str(text).expect("rendered TOML must parse"))
    }

    fn assert_saves_losslessly(cfg: &Config) {
        let rendered = render_config(cfg);
        let back = reparse(&rendered);
        assert_eq!(back.warnings, Vec::<String>::new(), "rendered:\n{rendered}");
        assert!(back.redaction_invalid.is_none(), "rendered:\n{rendered}");
        assert_eq!(&back.config, cfg, "rendered:\n{rendered}");
    }

    fn drive(script: &str) -> (Config, bool) {
        let mut cfg = Config::default();
        let mut p = LinePrompt::new(script.as_bytes(), Vec::new());
        let Outcome::Save { send_test } = run_wizard(&mut cfg, &mut p).expect("wizard io") else {
            panic!("the script must end in a save, not a quit");
        };
        (cfg, send_test)
    }

    #[test]
    fn wizard_adds_discord_sets_routing_and_job() {
        // 1=reporters; 1=discord, name(default), url, no-restrict, 3=done.
        // 2=notify routing (events default, reporters default, failure_output
        // default, digest default=off). 3=job "nightly" with a schedule label
        // (so it is recorded), remaining fields blank, no restrictions, digest
        // default=use-global, no env. 6=save. test? no.
        let script = "\
1
1
default
https://discord.com/api/webhooks/1/abc
n
3
2




3
nightly
nightly at 2



n
n

n
6
n
";
        let (cfg, send_test) = drive(script);
        assert!(
            cfg.discord.contains_key("default"),
            "discord reporter added"
        );
        assert_eq!(
            cfg.discord["default"].webhook_url,
            "https://discord.com/api/webhooks/1/abc"
        );
        assert!(
            cfg.discord["default"].events.is_none(),
            "no restriction => all events"
        );
        let reporters = cfg.notify.reporters.clone().unwrap_or_default();
        assert!(
            reporters.contains(&"discord.default".to_string()),
            "auto-enabled globally"
        );
        assert!(cfg.notify.events.is_some(), "routing events set");
        assert_eq!(cfg.notify.failure_output, Some(true));
        assert_eq!(
            cfg.jobs
                .get("nightly")
                .and_then(|j| j.schedule_label.as_deref()),
            Some("nightly at 2")
        );
        assert!(!send_test, "declined the test send");

        assert_saves_losslessly(&cfg);
    }

    #[test]
    fn wizard_sets_digest_cadence_and_reporter_digest_event() {
        // 1=reporters; discord "dft"; restrict events to failure(2) + digest(6)
        // so a restricted reporter still receives digests; 3=done.
        // 2=notify: events/reporters/failure_output defaults, then digest=daily
        // (option 3 of off|hourly|daily|weekly|monthly).
        // 3=job "backup": all blank, no restrictions, digest=weekly (option 5 of
        // use-global|off|hourly|daily|weekly|monthly), no env. 6=save; no test.
        let script = "\
1
1
dft
https://discord.com/api/webhooks/1/abc
y
2,6
3
2



3
3
backup




n
n
5
n
6
n
";
        let (cfg, _) = drive(script);
        assert_eq!(
            cfg.discord["dft"].events,
            Some(vec!["failure".to_string(), "digest".to_string()]),
            "a restricted reporter can opt into digest deliveries"
        );
        assert_eq!(
            cfg.notify.digest,
            Some(DigestPeriod::Daily),
            "global digest cadence is set"
        );
        assert_eq!(
            cfg.jobs.get("backup").and_then(|j| j.digest),
            Some(DigestPeriod::Weekly),
            "per-job digest override is set"
        );

        assert_saves_losslessly(&cfg);
    }

    #[test]
    fn wizard_edit_keeps_undisplayable_events_and_drops_unknown_ones() {
        // The routing menu cannot show `digest`, so clearing every menu item
        // must still keep it. 2=notify: events "none"; failure_output and
        // digest-cadence defaults (no reporters, so that question is skipped).
        // 6=save.
        let mut cfg = Config::default();
        cfg.notify.events = Some(vec!["success".into(), "digest".into()]);
        let mut p = LinePrompt::new(&b"2\nnone\n\n\n6\n"[..], Vec::new());
        run_wizard(&mut cfg, &mut p).expect("wizard");
        assert_eq!(cfg.notify.events, Some(vec!["digest".to_string()]));

        // Re-emitting a typo'd event would make the rewritten config fail
        // `config validate`. Same walk, selecting only failure (2).
        let mut cfg = Config::default();
        cfg.notify.events = Some(vec!["failrue".into(), "digest".into()]);
        let mut p = LinePrompt::new(&b"2\n2\n\n\n6\n"[..], Vec::new());
        run_wizard(&mut cfg, &mut p).expect("wizard");
        assert_eq!(
            cfg.notify.events,
            Some(vec!["failure".to_string(), "digest".to_string()])
        );
    }

    #[test]
    fn wizard_preserves_digest_in_event_arrays_on_edit() {
        // A config that already lists `digest` in [notify].events and a job's
        // events (valid but inert there) must not lose it when the user walks
        // those sections accepting defaults.
        let mut cfg = Config::default();
        cfg.notify.events = Some(vec!["success".into(), "failure".into(), "digest".into()]);
        cfg.jobs.insert(
            "web".into(),
            JobCfg {
                events: Some(vec!["failure".into(), "digest".into()]),
                ..Default::default()
            },
        );
        // 2=notify: accept events / failure_output / digest-cadence defaults (no
        // reporters, so the reporter multi-select is skipped). 3=job: select
        // "web"(1); keep schedule/cwd/timeout/expected; accept the (defaulted-on)
        // event restriction and its default selection; use-global digest; no env.
        // 6=save.
        let script = "2\n\n\n\n3\n1\n\n\n\n\n\n\n\n\n6\n";
        let mut p = LinePrompt::new(script.as_bytes(), Vec::new());
        run_wizard(&mut cfg, &mut p).expect("wizard");
        assert_eq!(
            cfg.notify.events,
            Some(vec!["success".into(), "failure".into(), "digest".into()]),
            "digest in [notify].events survives an edit"
        );
        assert_eq!(
            cfg.jobs.get("web").and_then(|j| j.events.clone()),
            Some(vec!["failure".into(), "digest".into()]),
            "digest in a job's events survives an edit"
        );
    }

    #[test]
    fn wizard_does_not_record_an_empty_job() {
        // 3=job, name "emptyjob", every field blank/declined; no reporters
        // exist so the reporter-restriction question is skipped; digest left at
        // the use-global default. 6=save.
        let script = "3\nemptyjob\n\n\n\n\nn\n\nn\n6\n";
        let (cfg, _) = drive(script);
        assert!(
            !cfg.jobs.contains_key("emptyjob"),
            "a job with no fields must not be recorded"
        );
    }

    #[test]
    fn job_section_lists_existing_jobs_for_editing() {
        // A config that already has a [jobs.web] entry: the job section offers
        // it for editing instead of forcing the name to be retyped.
        let mut cfg = Config::default();
        cfg.jobs.insert(
            "web".into(),
            JobCfg {
                schedule_label: Some("hourly".into()),
                ..Default::default()
            },
        );
        // 3=job; select 1 (the existing "web"); keep schedule; blank cwd/timeout/
        // expected; decline event restriction; digest use-global; decline env;
        // 6=save.
        let script = "3\n1\n\n\n\n\nn\n\nn\n6\n";
        let mut p = LinePrompt::new(script.as_bytes(), Vec::new());
        run_wizard(&mut cfg, &mut p).expect("wizard");
        assert_eq!(
            cfg.jobs
                .get("web")
                .and_then(|j| j.schedule_label.as_deref()),
            Some("hourly"),
            "editing the existing job preserves its kept fields"
        );
    }

    #[test]
    fn job_section_offers_new_job_alongside_existing() {
        let mut cfg = Config::default();
        cfg.jobs.insert(
            "web".into(),
            JobCfg {
                schedule_label: Some("hourly".into()),
                ..Default::default()
            },
        );
        // 3=job; select 2 ("+ Add a new job"); name "api"; schedule "nightly";
        // blank cwd/timeout/expected; decline restrictions; digest use-global;
        // decline env; 6=save.
        let script = "3\n2\napi\nnightly\n\n\n\nn\n\nn\n6\n";
        let mut p = LinePrompt::new(script.as_bytes(), Vec::new());
        run_wizard(&mut cfg, &mut p).expect("wizard");
        assert!(cfg.jobs.contains_key("web"), "existing job is preserved");
        assert_eq!(
            cfg.jobs
                .get("api")
                .and_then(|j| j.schedule_label.as_deref()),
            Some("nightly"),
            "a brand-new job can still be added"
        );
    }

    #[test]
    fn quit_choice_returns_the_quit_outcome() {
        let mut cfg = Config::default();
        let mut p = LinePrompt::new(&b"7\n"[..], Vec::new());
        let outcome = run_wizard(&mut cfg, &mut p).unwrap();
        assert!(matches!(outcome, Outcome::Quit));
    }

    #[test]
    fn blank_stream_saves_empty_config() {
        // Immediate EOF: hub defaults to "Review & save", no reporters => no
        // test prompt consumed.
        let (cfg, send_test) = drive("");
        assert!(cfg.discord.is_empty());
        assert!(!send_test);
    }

    #[test]
    fn input_ending_mid_reporter_drops_it_and_still_saves() {
        // Reporters → Discord → name given, then an invalid URL and EOF: no
        // valid URL can arrive, so the half-entered reporter is discarded and
        // the menus fall through to save.
        let (cfg, send_test) = drive("1\n1\ndefault\nnot-a-url\n");
        assert!(cfg.discord.is_empty(), "no reporter without a valid URL");
        assert!(cfg.notify.reporters.is_none());
        assert!(!send_test);
        // Reporters → SMTP → name and host, then EOF before port/from/recipients.
        let (cfg, _) = drive("1\n2\nops\nsmtp.example.com\n");
        assert!(cfg.smtp.is_empty(), "no reporter without from/recipients");
    }

    #[test]
    fn smtp_port_defaults_to_the_chosen_tls_mode() {
        // Reporters → SMTP "ops" → host → smtps (option 2) → port left blank →
        // no username → from → recipients → no event restriction → done → save.
        let (cfg, _) = drive(
            "1\n2\nops\nsmtp.example.com\n2\n\n\nops@example.com\nops@example.com\nn\n3\n6\nn\n",
        );
        assert_eq!(cfg.smtp["ops"].tls, Some(SmtpTls::Smtps));
        assert_eq!(cfg.smtp["ops"].port, Some(465));
    }

    #[test]
    fn input_ending_while_editing_a_reporter_keeps_its_values() {
        let mut cfg = Config::default();
        cfg.discord.insert(
            "default".into(),
            DiscordCfg {
                webhook_url: "https://discord.com/api/webhooks/1/abc".into(),
                max_message_chars: Some(1000),
                events: None,
            },
        );
        let before = cfg.discord.clone();
        let mut p = LinePrompt::new(&b"1\n1\n"[..], Vec::new());
        run_wizard(&mut cfg, &mut p).expect("wizard");
        assert_eq!(cfg.discord, before);
    }

    /// A `Ui` driven by a fixed list of responses, so cancel/abort can be
    /// injected at an exact prompt (the line backend cannot produce them on demand).
    enum Resp {
        Sel(usize),
        Multi(Vec<usize>),
        Text(&'static str),
        Cancel,
        Abort,
    }

    struct ScriptUi {
        steps: std::collections::VecDeque<Resp>,
    }

    impl ScriptUi {
        fn new(steps: Vec<Resp>) -> ScriptUi {
            ScriptUi {
                steps: steps.into(),
            }
        }
        fn next(&mut self, what: &str) -> Resp {
            self.steps
                .pop_front()
                .unwrap_or_else(|| panic!("ran out of scripted steps at a {what} prompt"))
        }
    }

    impl Ui for ScriptUi {
        fn say(&mut self, _line: &str) -> io::Result<()> {
            Ok(())
        }
        fn at_eof(&self) -> bool {
            false
        }
        fn text(&mut self, _q: &str, _d: Option<&str>) -> PromptResult<String> {
            match self.next("text") {
                Resp::Text(s) => Ok(s.to_string()),
                Resp::Cancel => Err(PromptError::Cancel),
                Resp::Abort => Err(PromptError::Abort),
                _ => panic!("expected a text response"),
            }
        }
        fn confirm(&mut self, _q: &str, _d: bool) -> PromptResult<bool> {
            match self.next("confirm") {
                Resp::Cancel => Err(PromptError::Cancel),
                Resp::Abort => Err(PromptError::Abort),
                _ => panic!("expected a cancel/abort at this confirm"),
            }
        }
        fn select(&mut self, _q: &str, _o: &[&str], _d: usize) -> PromptResult<usize> {
            match self.next("select") {
                Resp::Sel(i) => Ok(i),
                Resp::Cancel => Err(PromptError::Cancel),
                Resp::Abort => Err(PromptError::Abort),
                _ => panic!("expected a select response"),
            }
        }
        fn multi_select(&mut self, _q: &str, _o: &[&str], _d: &[bool]) -> PromptResult<Vec<usize>> {
            match self.next("multi_select") {
                Resp::Multi(v) => Ok(v),
                Resp::Cancel => Err(PromptError::Cancel),
                Resp::Abort => Err(PromptError::Abort),
                _ => panic!("expected a multi_select response"),
            }
        }
    }

    #[test]
    fn esc_in_a_section_discards_edits_and_returns_to_menu() {
        let mut cfg = Config::default();
        let mut ui = ScriptUi::new(vec![
            Resp::Sel(3),         // hub: Global & capture settings
            Resp::Text("myhost"), // host name
            Resp::Cancel,         // Esc at capture-mode select
            Resp::Sel(5),         // hub: Review & save
        ]);
        let outcome = run_wizard(&mut cfg, &mut ui).expect("wizard");
        assert!(matches!(outcome, Outcome::Save { .. }));
        assert!(
            cfg.global.host_name.is_none(),
            "partial edit must be discarded"
        );
        assert!(cfg.global.capture_mode.is_none());
    }

    #[test]
    fn esc_discards_a_partial_notify_edit() {
        let mut cfg = Config::default();
        let mut ui = ScriptUi::new(vec![
            Resp::Sel(1),               // hub: Notification routing
            Resp::Multi(vec![0, 1, 2]), // events chosen...
            Resp::Cancel,               // ...but Esc at failure_output confirm
            Resp::Sel(5),               // hub: Review & save
        ]);
        run_wizard(&mut cfg, &mut ui).expect("wizard");
        assert!(
            cfg.notify.events.is_none(),
            "events must not be committed when the section is cancelled"
        );
    }

    #[test]
    fn ctrl_c_aborts_the_whole_wizard() {
        let mut cfg = Config::default();
        let mut ui = ScriptUi::new(vec![Resp::Abort]); // Ctrl-C at the hub
        let res = run_wizard(&mut cfg, &mut ui);
        assert!(matches!(res, Err(PromptError::Abort)));
    }

    #[test]
    fn esc_at_the_hub_redisplays_then_save() {
        let mut cfg = Config::default();
        let mut ui = ScriptUi::new(vec![
            Resp::Cancel, // Esc at the hub is a no-op (redisplay)
            Resp::Sel(5), // then Review & save
        ]);
        let outcome = run_wizard(&mut cfg, &mut ui).expect("wizard");
        assert!(matches!(outcome, Outcome::Save { .. }));
    }
}
