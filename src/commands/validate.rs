//! `uatu config validate`: the strict reading of the config file.
//! Everything the lenient runtime load only warns about is an error here,
//! plus the checks that need the whole config (references, reporter
//! definitions).

use std::os::unix::fs::FileTypeExt;
use std::path::PathBuf;

use crate::commands::CmdResult;
use crate::config::{self, SmtpTls};
use crate::events::Event;
use crate::identity;
use crate::util::{format_duration_ms, outln, stderr_line};

#[derive(clap::Args)]
pub struct ValidateArgs {
    #[arg(long, value_name = "PATH")]
    pub config: Option<PathBuf>,
}

pub fn cmd_validate(args: ValidateArgs) -> CmdResult {
    let found = config::resolve_config_path(args.config.as_deref());
    // Refuse here what reading would wait for or explain badly. What the system
    // reports, reading reports too, and a pipe can be opened only once.
    if let Some(path) = &found
        && !std::fs::metadata(path).is_ok_and(|md| md.file_type().is_fifo())
        && let Err(e) = config::open_config(path)
        && e.raw_os_error().is_none()
    {
        return Err(format!(
            "cannot read config {}: {e}",
            crate::quote::one_line(path)
        ));
    }
    let Some(path) = found else {
        return Err(format!(
            "no config file found (searched {})",
            config::CONFIG_SEARCH_ORDER
        ));
    };
    outln!("validating {}", path.display());
    let text = match std::fs::read_to_string(&path) {
        Ok(t) => t,
        Err(e) => {
            stderr_line(format_args!("error: cannot read {}: {e}", path.display()));
            return Ok(1);
        }
    };
    let doc: toml::Value = match toml::from_str(&text) {
        Ok(v) => v,
        Err(e) => {
            stderr_line(format_args!("error: invalid TOML: {e}"));
            return Ok(1);
        }
    };

    let mut warnings: Vec<String> = Vec::new();
    let mut notes: Vec<String> = Vec::new();

    // Unknown keys (typo protection) and type errors are hard errors here.
    let parsed = config::parse_document_quoting(&doc);
    let cfg = parsed.config;
    let mut errors = parsed.warnings;
    errors.extend(parsed.redaction_invalid);

    // Redaction rules must compile (unsafe config → nonzero).
    if let Err(e) = cfg.redactor() {
        errors.push(e);
    }

    let check_events = |list: &[String], table: &str, errors: &mut Vec<String>| {
        for name in list.iter().filter(|name| Event::parse(name).is_none()) {
            errors.push(format!(
                "{table}: unknown event {name:?} (valid: {})",
                Event::NAMES.join(", ")
            ));
        }
    };
    // `digest` in a routing list is inert: cadence comes from the `digest`
    // keys, and only reporter filters can exclude digest delivery.
    let check_routing_events = |list: &[String],
                                table: &str,
                                errors: &mut Vec<String>,
                                warnings: &mut Vec<String>| {
        check_events(list, table, errors);
        if list
            .iter()
            .any(|name| Event::parse(name).is_some_and(|event| !event.is_immediate()))
        {
            warnings.push(format!(
                    "[{table}].events includes \"digest\", but it has no effect there; cadence comes from [notify].digest/[jobs.*].digest, and only [reporters.*].events can filter digest delivery"
                ));
        }
    };
    let check_reporter_refs = |list: &[String], key: &str, errors: &mut Vec<String>| {
        for r in list {
            if cfg.reporter(r).is_none() {
                errors.push(format!("{key} references undefined reporter {r:?}"));
            }
        }
    };

    for (name, d) in &cfg.discord {
        if d.webhook_url.is_empty() {
            errors.push(format!("reporters.discord.{name}: webhook_url is empty"));
        } else if !config::valid_webhook_url(&d.webhook_url) {
            errors.push(format!(
                "reporters.discord.{name}: webhook_url must be an http(s) URL"
            ));
        }
        if let Some(ev) = &d.events {
            check_events(ev, &format!("reporters.discord.{name}"), &mut errors);
        }
    }
    for (name, s) in &cfg.smtp {
        if s.host.is_empty() {
            errors.push(format!("reporters.smtp.{name}: host is empty"));
        }
        if s.from.is_empty() {
            errors.push(format!("reporters.smtp.{name}: from is empty"));
        }
        if s.recipients.is_empty() {
            errors.push(format!("reporters.smtp.{name}: recipients is empty"));
        }
        if s.tls == Some(SmtpTls::None) {
            warnings.push(format!(
                "reporters.smtp.{name}: tls = \"none\" sends credentials and mail in cleartext; only use for localhost relays"
            ));
        }
        if s.username.is_some() != s.password.is_some() {
            warnings.push(format!(
                "reporters.smtp.{name}: username and password should be set together; auth is skipped unless both are present"
            ));
        }
        if let Some(ev) = &s.events {
            check_events(ev, &format!("reporters.smtp.{name}"), &mut errors);
        }
    }

    if let Some(reporters) = &cfg.notify.reporters {
        check_reporter_refs(reporters, "notify.reporters", &mut errors);
    }
    if let Some(ev) = &cfg.notify.events {
        check_routing_events(ev, "notify", &mut errors, &mut warnings);
    }
    for (job, j) in &cfg.jobs {
        if !identity::valid_slug(job) {
            errors.push(format!(
                "jobs.{job}: job names must match {} to be matchable by --name",
                identity::SLUG_PATTERN
            ));
        }
        if let Some(reporters) = &j.reporters {
            check_reporter_refs(reporters, &format!("jobs.{job}.reporters"), &mut errors);
        }
        if let Some(ev) = &j.events {
            check_routing_events(ev, &format!("jobs.{job}"), &mut errors, &mut warnings);
        }
        // expected_duration > timeout is almost certainly a mistake.
        if let (Some(exp), Some(timeout)) = (j.expected_duration, j.timeout)
            && exp.0 > timeout.0
        {
            warnings.push(format!(
                "jobs.{job}: expected_duration ({}) exceeds timeout ({}); the long_run alert can never fire",
                format_duration_ms(exp.0.as_millis() as u64),
                format_duration_ms(timeout.0.as_millis() as u64),
            ));
        }
        // Execution-affecting keys notice.
        let affecting: Vec<&str> = [
            ("cwd", j.cwd.is_some()),
            ("env", !j.env.is_empty()),
            ("timeout", j.timeout.is_some()),
        ]
        .into_iter()
        .filter_map(|(key, set)| set.then_some(key))
        .collect();
        if !affecting.is_empty() {
            notes.push(format!(
                "jobs.{job} sets {} — these change how the job executes, not just how it is observed",
                affecting.join(", ")
            ));
        }
    }

    for e in &errors {
        outln!("error: {e}");
    }
    for w in &warnings {
        outln!("warning: {w}");
    }
    for n in &notes {
        outln!("note: {n}");
    }
    if errors.is_empty() {
        outln!(
            "config OK ({} reporter(s), {} job(s))",
            cfg.discord.len() + cfg.smtp.len(),
            cfg.jobs.len()
        );
        Ok(0)
    } else {
        outln!("config INVALID: {} error(s)", errors.len());
        Ok(1)
    }
}
