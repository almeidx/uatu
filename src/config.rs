//! Configuration: TOML parsing and rendering, path resolution,
//! unknown-key handling (lenient at runtime, strict in `config validate`), and
//! effective per-run setting resolution (CLI > job > global > built-in default).
//!
//! What the runtime load reports ends up in cron mail and in the log, so it
//! names the position or the key and never quotes a value or a source line.
//! `config validate`, which a user runs by hand, quotes both.
//!
//! The section structs are the schema: their serde field lists are the known
//! keys of each table, and [`Config::to_toml`] renders through the same structs
//! that [`parse_document`] reads.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fmt;
use std::fs::{File, OpenOptions};
use std::io::{self, Read};
use std::os::fd::{AsFd, AsRawFd};
use std::os::unix::fs::{FileTypeExt, MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::quote::one_line;
use crate::redact::Redactor;
use crate::util::{parse_bytes, parse_duration, string_enum};

// Built-in defaults.
pub const DEFAULT_CAPTURE_HEAD: u64 = 64 * 1024;
pub const DEFAULT_CAPTURE_TAIL: u64 = 1 << 20;
pub const DEFAULT_MIN_FREE: u64 = 100_000_000;
pub const DEFAULT_KILL_GRACE: Duration = Duration::from_secs(30);
pub const DEFAULT_RETENTION_AGE: Duration = Duration::from_secs(30 * 86_400);
pub const DEFAULT_RETENTION_BYTES: u64 = 1_000_000_000;
pub const DEFAULT_LOG_MAX: u64 = 50_000_000;
pub const DEFAULT_DISCORD_MAX_CHARS: usize = 3_500;
pub const DEFAULT_SMTP_MAX_CHARS: usize = 20_000;
pub const DEFAULT_CAPTURE_STDOUT: bool = true;
pub const DEFAULT_CAPTURE_STDERR: bool = true;
pub const DEFAULT_CAPTURE_MODE: CaptureMode = CaptureMode::Capped;
pub const DEFAULT_FAILURE_OUTPUT: bool = true;
pub const DEFAULT_SMTP_TLS: SmtpTls = SmtpTls::Starttls;

/// Discord rejects embed descriptions longer than this.
const DISCORD_DESCRIPTION_LIMIT: usize = 4096;

/// Character cap for a Discord embed description, given the reporter's
/// `max_message_chars`.
pub fn discord_message_cap(max_message_chars: Option<usize>) -> usize {
    max_message_chars
        .unwrap_or(DEFAULT_DISCORD_MAX_CHARS)
        .min(DISCORD_DESCRIPTION_LIMIT)
}

/// Character cap for an email body, given the reporter's `max_message_chars`.
pub fn smtp_message_cap(max_message_chars: Option<usize>) -> usize {
    max_message_chars.unwrap_or(DEFAULT_SMTP_MAX_CHARS)
}

/// Duration config value: string like "30s".
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Dur(pub Duration);

/// Single-unit form `parse_duration` reads back: the largest unit that divides
/// the value evenly.
impl fmt::Display for Dur {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let ms = self.0.as_millis();
        for (per, unit) in [
            (86_400_000u128, "d"),
            (3_600_000, "h"),
            (60_000, "m"),
            (1_000, "s"),
        ] {
            if ms != 0 && ms.is_multiple_of(per) {
                return write!(f, "{}{unit}", ms / per);
            }
        }
        write!(f, "{ms}ms")
    }
}

impl Serialize for Dur {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for Dur {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let s = String::deserialize(d)?;
        parse_duration(&s)
            .map(Dur)
            .map_err(serde::de::Error::custom)
    }
}

/// Byte-size config value: string like "64KiB" / "50MB".
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ByteSize(pub u64);

/// Single-unit form `parse_bytes` reads back: a round binary unit, else a
/// round decimal unit, else bare bytes.
impl fmt::Display for ByteSize {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let n = self.0;
        for (per, unit) in [
            (1u64 << 30, "GiB"),
            (1 << 20, "MiB"),
            (1 << 10, "KiB"),
            (1_000_000_000, "GB"),
            (1_000_000, "MB"),
            (1_000, "KB"),
        ] {
            if n >= per && n.is_multiple_of(per) {
                return write!(f, "{}{unit}", n / per);
            }
        }
        write!(f, "{n}")
    }
}

impl Serialize for ByteSize {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for ByteSize {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let s = String::deserialize(d)?;
        parse_bytes(&s)
            .map(ByteSize)
            .map_err(serde::de::Error::custom)
    }
}

string_enum! {
    pub enum CaptureMode ("capture mode") {
        Capped => "capped",
        Full => "full",
        Off => "off",
    }
}

string_enum! {
    pub enum SmtpTls ("smtp tls mode") {
        Starttls => "starttls",
        Smtps => "smtps",
        None => "none",
    }
}

impl SmtpTls {
    /// The port used when a reporter sets none: the registered one for the mode.
    pub fn default_port(self) -> u16 {
        match self {
            SmtpTls::Starttls => 587,
            SmtpTls::Smtps => 465,
            SmtpTls::None => 25,
        }
    }
}

string_enum! {
    pub enum DigestPeriod ("digest period") {
        Off => "off" | "none" | "disabled",
        Hourly => "hourly",
        Daily => "daily",
        Weekly => "weekly",
        Monthly => "monthly",
    }
}

impl DigestPeriod {
    pub fn window_for(self, ms: i64) -> Option<(i64, i64)> {
        const HOUR_MS: i64 = 3_600_000;
        const DAY_MS: i64 = 86_400_000;
        match self {
            DigestPeriod::Off => None,
            DigestPeriod::Hourly => Some(fixed_window(ms, HOUR_MS)),
            DigestPeriod::Daily => Some(fixed_window(ms, DAY_MS)),
            DigestPeriod::Weekly => {
                let days = ms.div_euclid(DAY_MS);
                // 1970-01-01 was Thursday; ISO-style UTC weeks start Monday.
                let start_days = (days + 3).div_euclid(7) * 7 - 3;
                Some((
                    start_days.saturating_mul(DAY_MS),
                    (start_days + 7).saturating_mul(DAY_MS),
                ))
            }
            DigestPeriod::Monthly => {
                let days = ms.div_euclid(DAY_MS);
                let (year, month, _) = civil_from_days(days);
                let start_days = days_from_civil(year, month, 1);
                let (next_year, next_month) = if month == 12 {
                    (year + 1, 1)
                } else {
                    (year, month + 1)
                };
                let end_days = days_from_civil(next_year, next_month, 1);
                Some((
                    start_days.saturating_mul(DAY_MS),
                    end_days.saturating_mul(DAY_MS),
                ))
            }
        }
    }
}

fn fixed_window(ms: i64, width_ms: i64) -> (i64, i64) {
    let start = ms.div_euclid(width_ms).saturating_mul(width_ms);
    (start, start.saturating_add(width_ms))
}

fn civil_from_days(z: i64) -> (i32, u32, u32) {
    // Howard Hinnant's civil calendar algorithms, with z = days since Unix epoch.
    let z = z + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 }.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = mp + if mp < 10 { 3 } else { -9 };
    let year = y + i64::from(month <= 2);
    (year as i32, month as u32, day as u32)
}

fn days_from_civil(year: i32, month: u32, day: u32) -> i64 {
    let mut y = i64::from(year);
    let m = i64::from(month);
    let d = i64::from(day);
    y -= i64::from(m <= 2);
    let era = if y >= 0 { y } else { y - 399 }.div_euclid(400);
    let yoe = y - era * 400;
    let mp = m + if m > 2 { -3 } else { 9 };
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

// Unset `Option` fields are omitted on output by the TOML serializer itself;
// collections that default to empty are skipped explicitly.

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct GlobalCfg {
    pub data_dir: Option<String>,
    pub host_name: Option<String>,
    pub capture_stdout: Option<bool>,
    pub capture_stderr: Option<bool>,
    pub capture_mode: Option<CaptureMode>,
    pub capture_head_bytes: Option<ByteSize>,
    pub capture_tail_bytes: Option<ByteSize>,
    pub min_free_bytes: Option<ByteSize>,
    pub kill_grace: Option<Dur>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct RetentionCfg {
    pub max_age: Option<Dur>,
    pub max_bytes: Option<ByteSize>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct LogCfg {
    pub path: Option<String>,
    pub max_bytes: Option<ByteSize>,
    pub trim: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct RedactionCfg {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub literals: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub regex: Vec<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct NotifyCfg {
    pub events: Option<Vec<String>>,
    pub reporters: Option<Vec<String>>,
    pub failure_output: Option<bool>,
    pub digest: Option<DigestPeriod>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DiscordCfg {
    pub webhook_url: String,
    pub max_message_chars: Option<usize>,
    pub events: Option<Vec<String>>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SmtpCfg {
    pub host: String,
    pub port: Option<u16>,
    pub tls: Option<SmtpTls>,
    pub username: Option<String>,
    pub password: Option<String>,
    pub from: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub recipients: Vec<String>,
    pub max_message_chars: Option<usize>,
    pub events: Option<Vec<String>>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct JobCfg {
    pub cwd: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env: BTreeMap<String, String>,
    pub timeout: Option<Dur>,
    pub expected_duration: Option<Dur>,
    pub schedule_label: Option<String>,
    pub reporters: Option<Vec<String>>,
    pub events: Option<Vec<String>>,
    pub capture_stdout: Option<bool>,
    pub capture_stderr: Option<bool>,
    pub capture_mode: Option<CaptureMode>,
    pub capture_head_bytes: Option<ByteSize>,
    pub capture_tail_bytes: Option<ByteSize>,
    pub kill_grace: Option<Dur>,
    pub failure_output: Option<bool>,
    pub digest: Option<DigestPeriod>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Config {
    pub global: GlobalCfg,
    pub retention: RetentionCfg,
    pub log: LogCfg,
    pub redaction: RedactionCfg,
    pub notify: NotifyCfg,
    pub discord: BTreeMap<String, DiscordCfg>,
    pub smtp: BTreeMap<String, SmtpCfg>,
    pub jobs: BTreeMap<String, JobCfg>,
}

string_enum! {
    pub enum ReporterKind ("reporter kind") {
        Discord => "discord",
        Smtp => "smtp",
    }
}

impl ReporterKind {
    /// The `<kind>.<name>` name by which routing lists and stored deliveries
    /// refer to the reporter `[reporters.<kind>.<name>]`.
    pub fn full_name(self, name: &str) -> String {
        format!("{self}.{name}")
    }

    /// Inverse of [`full_name`](Self::full_name). The name is everything
    /// after the first dot, so it may itself contain dots.
    fn split(full_name: &str) -> Option<(ReporterKind, &str)> {
        let (kind, name) = full_name.split_once('.')?;
        Some((ReporterKind::parse(kind)?, name))
    }
}

#[derive(Clone, Copy)]
pub enum ReporterRef<'a> {
    Discord(&'a DiscordCfg),
    Smtp(&'a SmtpCfg),
}

impl ReporterRef<'_> {
    /// The reporter's own events filter; `None` accepts every event.
    pub fn events(&self) -> Option<&[String]> {
        match self {
            ReporterRef::Discord(d) => d.events.as_deref(),
            ReporterRef::Smtp(s) => s.events.as_deref(),
        }
    }
}

/// The shape of the config document. This is the one description of the root
/// tables: its field names are the known root keys, and
/// [`Config::to_toml`] serializes through it. Sections equal to their default
/// are left out, so no bare `[global]` header is ever written.
#[derive(Serialize, Deserialize)]
struct Doc<'a> {
    #[serde(skip_serializing_if = "is_default")]
    global: Cow<'a, GlobalCfg>,
    #[serde(skip_serializing_if = "is_default")]
    retention: Cow<'a, RetentionCfg>,
    #[serde(skip_serializing_if = "is_default")]
    log: Cow<'a, LogCfg>,
    #[serde(skip_serializing_if = "is_default")]
    redaction: Cow<'a, RedactionCfg>,
    #[serde(skip_serializing_if = "is_default")]
    notify: Cow<'a, NotifyCfg>,
    #[serde(skip_serializing_if = "is_default")]
    reporters: Reporters<'a>,
    #[serde(skip_serializing_if = "is_default")]
    jobs: Cow<'a, BTreeMap<String, JobCfg>>,
}

/// One table per [`ReporterKind`], keyed by that kind's name.
#[derive(Default, PartialEq, Serialize, Deserialize)]
struct Reporters<'a> {
    #[serde(skip_serializing_if = "is_default")]
    discord: Cow<'a, BTreeMap<String, DiscordCfg>>,
    #[serde(skip_serializing_if = "is_default")]
    smtp: Cow<'a, BTreeMap<String, SmtpCfg>>,
}

fn is_default<T: Default + PartialEq>(v: &T) -> bool {
    *v == T::default()
}

/// The field names serde's derive registered for struct `T` — the keys its
/// table may contain. Empty for anything that is not a derived struct.
fn fields_of<'de, T: Deserialize<'de>>() -> &'static [&'static str] {
    struct Capture<'a>(&'a mut &'static [&'static str]);

    impl<'de> serde::Deserializer<'de> for Capture<'_> {
        type Error = serde::de::value::Error;

        fn deserialize_any<V: serde::de::Visitor<'de>>(
            self,
            _visitor: V,
        ) -> Result<V::Value, Self::Error> {
            Err(serde::de::Error::custom("field capture only"))
        }

        fn deserialize_struct<V: serde::de::Visitor<'de>>(
            self,
            _name: &'static str,
            fields: &'static [&'static str],
            visitor: V,
        ) -> Result<V::Value, Self::Error> {
            *self.0 = fields;
            self.deserialize_any(visitor)
        }

        serde::forward_to_deserialize_any! {
            bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string
            bytes byte_buf option unit unit_struct newtype_struct seq tuple
            tuple_struct map enum identifier ignored_any
        }
    }

    let mut fields: &'static [&'static str] = &[];
    // Always an error by construction; only the captured field list matters.
    let _ = T::deserialize(Capture(&mut fields));
    fields
}

pub fn valid_webhook_url(url: &str) -> bool {
    url.starts_with("http://") || url.starts_with("https://")
}

impl Config {
    /// Auto-derived literal redaction secrets: Discord webhook URLs
    /// and SMTP passwords.
    pub fn auto_secrets(&self) -> Vec<String> {
        let mut v = Vec::new();
        for d in self.discord.values() {
            if !d.webhook_url.is_empty() {
                v.push(d.webhook_url.clone());
            }
        }
        for s in self.smtp.values() {
            if let Some(p) = &s.password
                && !p.is_empty()
            {
                v.push(p.clone());
            }
        }
        v
    }

    pub fn host_name(&self) -> String {
        self.global.host_name.clone().unwrap_or_else(hostname)
    }

    pub fn retention_max_age(&self) -> Duration {
        self.retention
            .max_age
            .map(|d| d.0)
            .unwrap_or(DEFAULT_RETENTION_AGE)
    }

    pub fn retention_max_bytes(&self) -> u64 {
        self.retention
            .max_bytes
            .map(|b| b.0)
            .unwrap_or(DEFAULT_RETENTION_BYTES)
    }

    /// Operational log path: log.path or `<state-dir>/uatu.jsonl`.
    pub fn log_path(&self, state_dir: &Path) -> PathBuf {
        match &self.log.path {
            Some(p) => expand_tilde(p),
            None => state_dir.join("uatu.jsonl"),
        }
    }

    pub fn log_max_bytes(&self) -> u64 {
        self.log.max_bytes.map(|b| b.0).unwrap_or(DEFAULT_LOG_MAX)
    }

    /// Digest cadence for a job: job > notify > off.
    pub fn digest_period(&self, job_id: &str) -> DigestPeriod {
        self.jobs
            .get(job_id)
            .and_then(|j| j.digest)
            .or(self.notify.digest)
            .unwrap_or(DigestPeriod::Off)
    }

    /// Whether failure alerts for a job carry output tails: job > notify > true.
    pub fn failure_output(&self, job_id: &str) -> bool {
        self.jobs
            .get(job_id)
            .and_then(|j| j.failure_output)
            .or(self.notify.failure_output)
            .unwrap_or(DEFAULT_FAILURE_OUTPUT)
    }

    /// Every defined reporter by its full `<kind>.<name>` name.
    pub fn reporter_names(&self) -> Vec<String> {
        self.discord
            .keys()
            .map(|n| ReporterKind::Discord.full_name(n))
            .chain(self.smtp.keys().map(|n| ReporterKind::Smtp.full_name(n)))
            .collect()
    }

    /// The reporter a full `<kind>.<name>` name refers to, if it is defined.
    pub fn reporter(&self, full_name: &str) -> Option<ReporterRef<'_>> {
        let (kind, name) = ReporterKind::split(full_name)?;
        match kind {
            ReporterKind::Discord => self.discord.get(name).map(ReporterRef::Discord),
            ReporterKind::Smtp => self.smtp.get(name).map(ReporterRef::Smtp),
        }
    }

    /// The redactor for everything stored or sent: configured literals and
    /// patterns plus the auto-derived secrets. `Err` when a pattern does not
    /// compile; the message quotes it.
    pub fn redactor(&self) -> Result<Redactor, String> {
        Redactor::new(
            &self.redaction.literals,
            &self.redaction.regex,
            &self.auto_secrets(),
        )
    }

    /// What [`Self::redactor`] fails on, without quoting it: a rule often is, or
    /// contains, the secret that it hides.
    fn invalid_rule(&self) -> String {
        let RedactionCfg { literals, regex } = &self.redaction;
        let literal = |rule: &[String]| Redactor::new(rule, &[], &[]).is_err();
        let pattern = |rule: &[String]| Redactor::new(&[], rule, &[]).is_err();
        if let Some(i) = literals.chunks(1).position(literal) {
            format!("rule {} in [redaction].literals does not compile", i + 1)
        } else if let Some(i) = regex.chunks(1).position(pattern) {
            format!("rule {} in [redaction].regex does not compile", i + 1)
        } else {
            "the rule that hides a webhook URL or SMTP password does not compile".to_string()
        }
    }

    /// Render as a TOML document that [`parse_document`] reads back to an
    /// equal `Config` with no warnings. Only set fields are emitted.
    pub fn to_toml(&self) -> String {
        let doc = Doc {
            global: Cow::Borrowed(&self.global),
            retention: Cow::Borrowed(&self.retention),
            log: Cow::Borrowed(&self.log),
            redaction: Cow::Borrowed(&self.redaction),
            notify: Cow::Borrowed(&self.notify),
            reporters: Reporters {
                discord: Cow::Borrowed(&self.discord),
                smtp: Cow::Borrowed(&self.smtp),
            },
            jobs: Cow::Borrowed(&self.jobs),
        };
        // Every value in the schema is a string, bool, small integer, array or
        // string-keyed table, all of which TOML can represent.
        toml::to_string(&doc).expect("a Config is always representable as TOML")
    }
}

/// Outcome of the lenient runtime load: never an error.
pub struct LoadOutcome {
    pub path: Option<PathBuf>,
    pub config: Config,
    /// Non-fatal problems: unknown keys, per-table parse fallbacks, etc.
    pub warnings: Vec<String>,
    /// The whole file is unusable → metadata-only mode with defaults, because
    /// its redaction rules are unknown.
    pub invalid: Option<String>,
    /// The [redaction] table failed to parse → metadata-only mode.
    pub redaction_invalid: Option<String>,
    /// The [global] or the [retention] table failed to parse → nothing may be
    /// flushed or pruned. Also in `warnings`, for the commands that go on with
    /// the defaults.
    pub state_config_invalid: Option<String>,
}

impl LoadOutcome {
    /// The redactor for this config. `Err` for either way redaction can be
    /// unusable: the table did not parse, or a rule does not compile. The
    /// message quotes neither.
    pub fn redactor(&self) -> Result<Redactor, String> {
        match &self.redaction_invalid {
            Some(e) => Err(e.clone()),
            None => self
                .config
                .redactor()
                .map_err(|_| self.config.invalid_rule()),
        }
    }
}

/// What [`resolve_config_path`] searches, as `config validate` reports it
/// (`~/.config` stands in for an unset `$XDG_CONFIG_HOME`).
pub const CONFIG_SEARCH_ORDER: &str =
    "--config, $XDG_CONFIG_HOME/uatu/uatu.toml, ~/.config/uatu/uatu.toml, /etc/uatu/uatu.toml";

const SYSTEM_CONFIG: &str = "/etc/uatu/uatu.toml";

/// `$XDG_CONFIG_HOME/uatu/uatu.toml`, else the same under `~/.config`.
fn user_config_path() -> Option<PathBuf> {
    let base = std::env::var_os("XDG_CONFIG_HOME")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|h| Path::new(&h).join(".config")))?;
    Some(base.join("uatu").join("uatu.toml"))
}

/// The config file to read: `--config`, else the first file in a default
/// location. When there is none, but something in such a location is in the
/// way of one, this is the path of that: reading it then fails, which is
/// different from having no config at all.
pub fn resolve_config_path(cli: Option<&Path>) -> Option<PathBuf> {
    if let Some(p) = cli {
        return Some(p.to_path_buf());
    }
    match search(default_locations()) {
        Ok(file) => Some(file),
        Err(obstacle) => obstacle,
    }
}

/// The config file in a default location, if there is one.
pub fn default_config_file() -> Option<PathBuf> {
    search(default_locations()).ok()
}

fn default_locations() -> impl Iterator<Item = PathBuf> {
    user_config_path()
        .into_iter()
        .chain([PathBuf::from(SYSTEM_CONFIG)])
}

/// The first regular file. `Err` when there is none, with the first path that
/// may be meant as a config file: one that is something else, or that cannot be
/// looked at.
fn search(locations: impl Iterator<Item = PathBuf>) -> Result<PathBuf, Option<PathBuf>> {
    let mut obstacle = None;
    for path in locations {
        let absent = match std::fs::metadata(&path) {
            Ok(md) if md.is_file() => return Ok(path),
            Ok(_) => false,
            Err(e) => match e.kind() {
                io::ErrorKind::NotFound => dangling_symlink(&path).is_none(),
                io::ErrorKind::NotADirectory => true,
                _ => false,
            },
        };
        if !absent {
            obstacle.get_or_insert(path);
        }
    }
    Err(obstacle)
}

/// For a `path` that was not found: the symlink without a target that is to
/// blame, either the file itself or its directory.
fn dangling_symlink(path: &Path) -> Option<&Path> {
    path.ancestors()
        .take(2)
        .find(|p| p.is_symlink() && !p.exists())
}

/// How long a pipe may take to deliver a whole config, and how much it may
/// deliver: a job waits for it.
const PIPE_TIMEOUT: Duration = Duration::from_secs(5);
const PIPE_MAX_BYTES: usize = 1 << 20;

/// Open whatever is at `path` without waiting for the other end of a FIFO, and
/// without making a terminal ours.
fn open_without_waiting(path: &Path) -> io::Result<File> {
    OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NONBLOCK | libc::O_NOCTTY)
        .open(path)
        .map_err(|e| match dangling_symlink(path) {
            Some(link) if e.kind() == io::ErrorKind::NotFound => io::Error::new(
                e.kind(),
                format!("{} is a symlink without a target", one_line(link)),
            ),
            _ => e,
        })
}

/// Only a regular file will do, or `/dev/null` for an empty config. Reading
/// anything else could take forever.
fn require_regular(file: File) -> io::Result<File> {
    let md = file.metadata()?;
    let is_dev_null = md.file_type().is_char_device() && md.rdev() == libc::makedev(1, 3);
    if !md.is_file() && !is_dev_null {
        return Err(io::Error::other("not a regular file"));
    }
    Ok(file)
}

/// Open a config file that is there to stay, unlike what comes from a pipe.
pub fn open_config(path: &Path) -> io::Result<File> {
    open_without_waiting(path).and_then(require_regular)
}

/// The text of a config file, or of a pipe such as `--config <(...)`.
fn read_config(path: &Path) -> io::Result<String> {
    let file = open_without_waiting(path)?;
    if file.metadata()?.file_type().is_fifo() {
        let text = read_pipe(&file, PIPE_TIMEOUT);
        if text.is_err() {
            // A failure leaves the job with the stdin it was given.
            let _ = keep_from_job(&file);
        }
        return text;
    }
    require_regular(file).and_then(io::read_to_string)
}

/// With `--config /dev/stdin`, the job inherits the pipe. After a complete read
/// it finds an empty stdin. After a refusal it must not find the rest of the
/// config there, so it gets `/dev/null`.
fn keep_from_job(pipe: &File) -> io::Result<()> {
    let stdin = File::from(io::stdin().as_fd().try_clone_to_owned()?).metadata()?;
    let pipe = pipe.metadata()?;
    if (stdin.dev(), stdin.ino()) == (pipe.dev(), pipe.ino()) {
        let null = File::open("/dev/null")?;
        if unsafe { libc::dup2(null.as_raw_fd(), libc::STDIN_FILENO) } < 0 {
            return Err(io::Error::last_os_error());
        }
    }
    Ok(())
}

/// Read a pipe to its end, which must come within `timeout`.
fn read_pipe(mut pipe: &File, timeout: Duration) -> io::Result<String> {
    let deadline = Instant::now() + timeout;
    let mut text = Vec::new();
    let mut chunk = [0; 8192];
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                format!("the pipe did not end within {}", Dur(timeout)),
            ));
        }
        // Before the first writer comes, a read would report the end. `poll`
        // does not.
        let mut ready = libc::pollfd {
            fd: pipe.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        let left_ms = left.as_millis() as libc::c_int + 1;
        if unsafe { libc::poll(&mut ready, 1, left_ms) } < 1 {
            continue;
        }
        match pipe.read(&mut chunk) {
            Ok(0) => return io::read_to_string(&text[..]),
            Ok(n) if text.len() + n > PIPE_MAX_BYTES => {
                return Err(io::Error::other(format!(
                    "the pipe has more than {}",
                    ByteSize(PIPE_MAX_BYTES as u64)
                )));
            }
            Ok(n) => text.extend_from_slice(&chunk[..n]),
            Err(e) => return Err(e),
        }
    }
}

/// Where `uatu init` writes: the per-user config path.
pub fn default_config_target() -> PathBuf {
    user_config_path().unwrap_or_else(|| PathBuf::from("./uatu/uatu.toml"))
}

/// Lenient runtime load: no file → configless; a file that cannot be read or is
/// not TOML → metadata-only; per-table type errors → that table falls back to
/// defaults with a warning; unknown keys → warnings.
pub fn load_runtime(cli: Option<&Path>) -> LoadOutcome {
    let mut out = LoadOutcome {
        path: None,
        config: Config::default(),
        warnings: Vec::new(),
        invalid: None,
        redaction_invalid: None,
        state_config_invalid: None,
    };
    let Some(path) = resolve_config_path(cli) else {
        return out;
    };
    out.path = Some(path.clone());
    let text = match read_config(&path) {
        Ok(t) => t,
        Err(e) => {
            out.invalid = Some(format!("cannot read config {}: {e}", one_line(&path)));
            return out;
        }
    };
    let doc: toml::Value = match toml::from_str(&text) {
        Ok(v) => v,
        Err(e) => {
            out.invalid = Some(format!(
                "invalid TOML in {}: {}",
                one_line(&path),
                without_source_line(&text, &e)
            ));
            return out;
        }
    };
    let parsed = parse_document(&doc);
    out.config = parsed.config;
    out.warnings = parsed.warnings;
    out.redaction_invalid = parsed.redaction_invalid;
    out.state_config_invalid = parsed.state_config_invalid;
    out
}

/// Why `text` is not a config, without the source line that `Display` quotes:
/// the position and what is wrong there.
fn without_source_line(text: &str, e: &toml::de::Error) -> String {
    // The parser itself uses only fixed text. What it accepts can still fail to
    // become a `toml::Value`, and that error quotes the value: a number that
    // needs more than 64 bits.
    let what = match toml::de::DeTable::parse(text) {
        Err(_) => e.message().to_string(),
        Ok(_) => without_value(e),
    };
    match e.to_string().lines().next() {
        Some(position) if position.starts_with("TOML parse error at ") => {
            format!("{position}: {what}")
        }
        _ => what,
    }
}

/// A type or value error without the value. serde and the value types of this
/// schema all quote the value, and only fixed text comes before it.
fn without_value(e: &toml::de::Error) -> String {
    let message = e.message();
    let mut out = match message.find(['"', '`']) {
        // This one quotes the name of a field.
        Some(_) if message.starts_with("missing field ") => message.to_string(),
        Some(value) => message[..value].trim_end().to_string(),
        None => message.to_string(),
    };
    // serde ends with the type it wanted. Our own messages do not, and there
    // the same words could come from the value.
    if out.len() < message.len()
        && (message.starts_with("invalid type: ") || message.starts_with("invalid value: "))
        && let Some((_, expected)) = message.rsplit_once(", expected ")
    {
        out.push_str(", expected ");
        out.push_str(expected);
    }
    // `Display` adds only the path of the key.
    if let Some(key) = e.to_string().strip_prefix(message).map(str::trim)
        && !key.is_empty()
    {
        out.push(' ');
        out.push_str(key);
    }
    out
}

/// A TOML document read leniently into a [`Config`].
#[derive(Debug, Default)]
pub struct Parsed {
    pub config: Config,
    /// Unknown keys (naming the key and its table) first, then tables and
    /// entries that were ignored because they failed to parse.
    pub warnings: Vec<String>,
    /// The [redaction] table failed to parse → metadata-only mode.
    pub redaction_invalid: Option<String>,
    /// The [global] or the [retention] table failed to parse; the first one if
    /// both did. Also in `warnings`.
    pub state_config_invalid: Option<String>,
}

/// Collects one document's findings while its tables are read.
#[derive(Default)]
struct Findings {
    /// Quote the refused values, for [`parse_document_quoting`].
    quote_values: bool,
    unknown: Vec<String>,
    problems: Vec<String>,
    /// For [`Parsed::state_config_invalid`].
    state_config_invalid: Option<String>,
}

impl Findings {
    fn explain(&self, e: &toml::de::Error) -> String {
        if self.quote_values {
            e.to_string()
        } else {
            without_value(e)
        }
    }

    /// Deserialize one table as `T`, recording the keys `T` does not declare.
    fn entry<T: DeserializeOwned>(
        &mut self,
        value: &toml::Value,
        at: &str,
    ) -> Result<T, toml::de::Error> {
        if let Some(table) = value.as_table() {
            let known = fields_of::<T>();
            self.unknown.extend(
                table
                    .keys()
                    .filter(|k| !known.contains(&k.as_str()))
                    .map(|k| format!("unknown key `{k}` in [{at}]")),
            );
        }
        value.clone().try_into()
    }

    /// A root table; absent or invalid → defaults (invalid also warns).
    fn section<T: DeserializeOwned + Default>(&mut self, root: &toml::Table, key: &str) -> T {
        match root.get(key).map(|v| self.entry(v, key)) {
            None => T::default(),
            Some(Ok(t)) => t,
            Some(Err(e)) => {
                let e = self.explain(&e);
                self.problems.push(format!(
                    "config table [{key}] is invalid and was ignored: {e}"
                ));
                // The defaults mean another state directory, or a retention
                // that deletes runs the user wants to keep. The commands that
                // change state must be able to tell them from configured ones.
                if matches!(key, "global" | "retention") {
                    self.state_config_invalid
                        .get_or_insert(format!("config table [{key}] is invalid: {e}"));
                }
                T::default()
            }
        }
    }

    /// A table of named entries (`[jobs.<name>]`); invalid entries are dropped
    /// one by one.
    fn named<T: DeserializeOwned>(
        &mut self,
        section: Option<&toml::Value>,
        label: &str,
    ) -> BTreeMap<String, T> {
        let mut out = BTreeMap::new();
        let Some(table) = section.and_then(|v| v.as_table()) else {
            if section.is_some() {
                self.problems.push(format!(
                    "config table [{label}] is not a table and was ignored"
                ));
            }
            return out;
        };
        for (name, val) in table {
            match self.entry(val, &format!("{label}.{name}")) {
                Ok(t) => {
                    out.insert(name.clone(), t);
                }
                Err(e) => self.problems.push(format!(
                    "config entry [{label}.{name}] is invalid and was ignored: {}",
                    self.explain(&e)
                )),
            }
        }
        out
    }
}

/// Read a parsed TOML document into a [`Config`] without failing: unknown keys
/// and per-table type errors become warnings (the table or entry falls back to
/// its default / is dropped). Callers decide how strict to be about them. The
/// messages never contain a value, only names.
pub fn parse_document(doc: &toml::Value) -> Parsed {
    read_document(doc, false)
}

/// [`parse_document`] with the refused values in the messages. Only for output
/// that nobody but the user at the terminal reads.
pub fn parse_document_quoting(doc: &toml::Value) -> Parsed {
    read_document(doc, true)
}

fn read_document(doc: &toml::Value, quote_values: bool) -> Parsed {
    let Some(root) = doc.as_table() else {
        return Parsed::default();
    };
    let mut found = Findings {
        quote_values,
        ..Findings::default()
    };
    let known = fields_of::<Doc>();
    found.unknown.extend(
        root.keys()
            .filter(|k| !known.contains(&k.as_str()))
            .map(|k| format!("unknown top-level table or key `{k}`")),
    );

    let mut config = Config {
        global: found.section(root, "global"),
        retention: found.section(root, "retention"),
        log: found.section(root, "log"),
        ..Config::default()
    };
    // [redaction] is security-relevant: a type error here must not silently
    // fall back to "no redaction" — it forces metadata-only mode instead.
    let mut redaction_invalid = None;
    match root.get("redaction").map(|v| found.entry(v, "redaction")) {
        None => {}
        Some(Ok(r)) => config.redaction = r,
        Some(Err(e)) => {
            redaction_invalid = Some(format!(
                "config table [redaction] is invalid: {}",
                found.explain(&e)
            ));
        }
    }
    config.notify = found.section(root, "notify");
    if let Some(reporters) = root.get("reporters").and_then(|v| v.as_table()) {
        for (kind, entries) in reporters {
            let label = format!("reporters.{kind}");
            match ReporterKind::parse(kind) {
                Some(ReporterKind::Discord) => config.discord = found.named(Some(entries), &label),
                Some(ReporterKind::Smtp) => config.smtp = found.named(Some(entries), &label),
                None => found.unknown.push(format!(
                    "unknown reporter kind `{kind}` in [reporters] (expected {})",
                    ReporterKind::NAMES.join(" or ")
                )),
            }
        }
    }
    config.jobs = found.named(root.get("jobs"), "jobs");
    if let Some(t) = config.log.trim.as_deref()
        && t != "head"
    {
        let value = if quote_values {
            format!("={t:?}")
        } else {
            String::new()
        };
        found.problems.push(format!(
            "config: log.trim{value} is not supported (only \"head\"); using \"head\""
        ));
    }

    let mut warnings = found.unknown;
    warnings.append(&mut found.problems);
    Parsed {
        config,
        warnings,
        redaction_invalid,
        state_config_invalid: found.state_config_invalid,
    }
}

/// State directory resolution: --data-dir > global.data_dir >
/// $XDG_STATE_HOME/uatu > ~/.local/state/uatu.
pub fn resolve_state_dir(cli: Option<&Path>, cfg: &Config) -> PathBuf {
    if let Some(p) = cli {
        return p.to_path_buf();
    }
    if let Some(d) = &cfg.global.data_dir {
        return expand_tilde(d);
    }
    if let Some(x) = std::env::var_os("XDG_STATE_HOME").filter(|v| !v.is_empty()) {
        return Path::new(&x).join("uatu");
    }
    match std::env::var_os("HOME") {
        Some(h) => Path::new(&h).join(".local").join("state").join("uatu"),
        None => PathBuf::from("./.uatu-state"),
    }
}

/// CLI-provided overrides relevant to setting precedence.
#[derive(Clone, Debug, Default)]
pub struct CliOverrides {
    pub cwd: Option<PathBuf>,
    pub env: Vec<(String, String)>,
    pub timeout: Option<Duration>,
    pub kill_grace: Option<Duration>,
    pub expected_duration: Option<Duration>,
}

/// Effective settings for one run after precedence resolution.
#[derive(Clone, Debug)]
pub struct Effective {
    pub cwd: Option<PathBuf>,
    pub env: BTreeMap<String, String>,
    pub timeout: Option<Duration>,
    pub kill_grace: Duration,
    pub expected_duration: Option<Duration>,
    pub capture_stdout: bool,
    pub capture_stderr: bool,
    pub capture_mode: CaptureMode,
    pub capture_head_bytes: u64,
    pub capture_tail_bytes: u64,
    pub min_free_bytes: u64,
    pub schedule_label: Option<String>,
}

pub fn resolve_effective(cfg: &Config, job_id: &str, cli: &CliOverrides) -> Effective {
    let job = cfg.jobs.get(job_id);
    let g = &cfg.global;

    let mut env = job.map(|j| j.env.clone()).unwrap_or_default();
    for (k, v) in &cli.env {
        env.insert(k.clone(), v.clone()); // CLI wins per key
    }

    Effective {
        cwd: cli
            .cwd
            .clone()
            .or_else(|| job.and_then(|j| j.cwd.as_deref().map(expand_tilde))),
        env,
        timeout: cli
            .timeout
            .or_else(|| job.and_then(|j| j.timeout.map(|d| d.0))),
        kill_grace: cli
            .kill_grace
            .or_else(|| job.and_then(|j| j.kill_grace.map(|d| d.0)))
            .or_else(|| g.kill_grace.map(|d| d.0))
            .unwrap_or(DEFAULT_KILL_GRACE),
        expected_duration: cli
            .expected_duration
            .or_else(|| job.and_then(|j| j.expected_duration.map(|d| d.0))),
        capture_stdout: job
            .and_then(|j| j.capture_stdout)
            .or(g.capture_stdout)
            .unwrap_or(DEFAULT_CAPTURE_STDOUT),
        capture_stderr: job
            .and_then(|j| j.capture_stderr)
            .or(g.capture_stderr)
            .unwrap_or(DEFAULT_CAPTURE_STDERR),
        capture_mode: job
            .and_then(|j| j.capture_mode)
            .or(g.capture_mode)
            .unwrap_or(DEFAULT_CAPTURE_MODE),
        capture_head_bytes: job
            .and_then(|j| j.capture_head_bytes)
            .or(g.capture_head_bytes)
            .map(|b| b.0)
            .unwrap_or(DEFAULT_CAPTURE_HEAD),
        capture_tail_bytes: job
            .and_then(|j| j.capture_tail_bytes)
            .or(g.capture_tail_bytes)
            .map(|b| b.0)
            .unwrap_or(DEFAULT_CAPTURE_TAIL),
        min_free_bytes: g.min_free_bytes.map(|b| b.0).unwrap_or(DEFAULT_MIN_FREE),
        schedule_label: job.and_then(|j| j.schedule_label.clone()),
    }
}

fn hostname() -> String {
    let mut buf = [0u8; 256];
    let r = unsafe { libc::gethostname(buf.as_mut_ptr() as *mut libc::c_char, buf.len()) };
    if r == 0 {
        let end = buf.iter().position(|&b| b == 0).unwrap_or(buf.len());
        if let Ok(s) = std::str::from_utf8(&buf[..end])
            && !s.is_empty()
        {
            return s.to_string();
        }
    }
    "unknown-host".to_string()
}

fn expand_tilde(path: &str) -> PathBuf {
    if path == "~" {
        if let Some(home) = std::env::var_os("HOME") {
            return PathBuf::from(home);
        }
    } else if let Some(rest) = path.strip_prefix("~/")
        && let Some(home) = std::env::var_os("HOME")
    {
        return Path::new(&home).join(rest);
    }
    PathBuf::from(path)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(text: &str) -> Parsed {
        parse_document(&toml::from_str(text).unwrap())
    }

    #[test]
    fn unknown_keys_detected_with_table_names() {
        let out = parse(
            r#"
[global]
kil_grace = "30s"
[jobs.x]
timout = "1h"
[reporters.discord.d]
webhook_url = "https://x"
wrong = 1
"#,
        );
        let joined = out.warnings.join("\n");
        assert!(joined.contains("`kil_grace` in [global]"), "{joined}");
        assert!(joined.contains("`timout` in [jobs.x]"), "{joined}");
        assert!(
            joined.contains("`wrong` in [reporters.discord.d]"),
            "{joined}"
        );
    }

    #[test]
    fn bad_table_falls_back_and_warns() {
        let out = parse("[retention]\nmax_age = \"3x\"\n");
        assert!(out.warnings.iter().any(|w| w.contains("[retention]")));
        assert_eq!(out.config.retention_max_age(), DEFAULT_RETENTION_AGE);
    }

    #[test]
    fn invalid_redaction_flagged_not_defaulted() {
        let out = parse("[redaction]\nliterals = [1, 2]\n");
        assert!(out.redaction_invalid.is_some());
    }

    #[test]
    fn precedence_cli_over_job_over_global() {
        let out = parse(
            r#"
[global]
kill_grace = "10s"
capture_stdout = false
[jobs.j]
kill_grace = "20s"
timeout = "1h"
env = { A = "job", B = "job" }
cwd = "/from-job"
"#,
        );
        let cfg = out.config;
        let eff = resolve_effective(&cfg, "j", &CliOverrides::default());
        assert_eq!(eff.kill_grace, Duration::from_secs(20));
        assert_eq!(eff.timeout, Some(Duration::from_secs(3600)));
        assert!(!eff.capture_stdout, "global capture_stdout=false applies");
        assert_eq!(eff.cwd, Some(PathBuf::from("/from-job")));
        let cli = CliOverrides {
            cwd: Some(PathBuf::from("/from-cli")),
            env: vec![("A".into(), "cli".into()), ("C".into(), "cli".into())],
            timeout: Some(Duration::from_secs(5)),
            kill_grace: Some(Duration::from_secs(1)),
            expected_duration: None,
        };
        let eff = resolve_effective(&cfg, "j", &cli);
        assert_eq!(eff.kill_grace, Duration::from_secs(1));
        assert_eq!(eff.timeout, Some(Duration::from_secs(5)));
        assert_eq!(eff.cwd, Some(PathBuf::from("/from-cli")));
        assert_eq!(eff.env.get("A").unwrap(), "cli");
        assert_eq!(eff.env.get("B").unwrap(), "job");
        assert_eq!(eff.env.get("C").unwrap(), "cli");
        let eff = resolve_effective(&cfg, "other", &CliOverrides::default());
        assert_eq!(eff.kill_grace, Duration::from_secs(10));
        assert_eq!(eff.timeout, None);
        assert_eq!(eff.capture_head_bytes, DEFAULT_CAPTURE_HEAD);
    }

    #[test]
    fn auto_secrets_collected() {
        let out = parse(
            r#"
[reporters.discord.d]
webhook_url = "https://discord.com/api/webhooks/1/abc"
[reporters.smtp.s]
host = "h"
from = "f@x"
password = "smtp-pass"
recipients = ["o@x"]
"#,
        );
        let secrets = out.config.auto_secrets();
        assert!(secrets.contains(&"https://discord.com/api/webhooks/1/abc".to_string()));
        assert!(secrets.contains(&"smtp-pass".to_string()));
    }

    #[test]
    fn digest_precedence_and_utc_windows() {
        let out = parse(
            r#"
[notify]
digest = "hourly"
[jobs.fast]
digest = "daily"
[jobs.immediate]
digest = "off"
"#,
        );
        let cfg = out.config;
        assert_eq!(cfg.digest_period("other"), DigestPeriod::Hourly);
        assert_eq!(cfg.digest_period("fast"), DigestPeriod::Daily);
        assert_eq!(cfg.digest_period("immediate"), DigestPeriod::Off);

        let ms = 1_700_000_000_000; // 2023-11-14T22:13:20Z
        let (week_start, week_end) = DigestPeriod::Weekly.window_for(ms).unwrap();
        assert_eq!(crate::util::rfc3339(week_start), "2023-11-13T00:00:00Z");
        assert_eq!(crate::util::rfc3339(week_end), "2023-11-20T00:00:00Z");

        let (month_start, month_end) = DigestPeriod::Monthly.window_for(ms).unwrap();
        assert_eq!(crate::util::rfc3339(month_start), "2023-11-01T00:00:00Z");
        assert_eq!(crate::util::rfc3339(month_end), "2023-12-01T00:00:00Z");
    }

    #[test]
    fn unknown_root_key_and_reporter_kind_are_named() {
        let out = parse("[globl]\n[reporters.slack.s]\nurl = \"x\"\n");
        assert_eq!(
            out.warnings,
            vec![
                "unknown top-level table or key `globl`".to_string(),
                "unknown reporter kind `slack` in [reporters] (expected discord or smtp)"
                    .to_string(),
            ]
        );
    }

    #[test]
    fn invalid_vocabulary_value_names_the_valid_ones() {
        let text = "[global]\ncapture_mode = \"some\"\n";
        let out = parse_document_quoting(&toml::from_str(text).unwrap());
        let joined = out.warnings.join("\n");
        assert!(
            joined.contains("invalid capture mode \"some\" (valid: capped, full, off)"),
            "{joined}"
        );
        let out = parse("[notify]\ndigest = \"disabled\"\n");
        assert_eq!(out.config.notify.digest, Some(DigestPeriod::Off));
    }

    fn assert_round_trips(cfg: &Config) -> String {
        let text = cfg.to_toml();
        let back = parse(&text);
        assert_eq!(back.warnings, Vec::<String>::new(), "rendered:\n{text}");
        assert!(back.redaction_invalid.is_none(), "rendered:\n{text}");
        assert_eq!(&back.config, cfg, "rendered:\n{text}");
        text
    }

    #[test]
    fn duration_and_byte_size_display_parses_back() {
        for ms in [0u64, 1, 999, 1_000, 90_000, 3_600_000, 86_400_000] {
            let s = Dur(Duration::from_millis(ms)).to_string();
            assert_eq!(
                parse_duration(&s).unwrap(),
                Duration::from_millis(ms),
                "{s}"
            );
        }
        for n in [
            0u64,
            512,
            1_024,
            65_536,
            1 << 20,
            100_000_000,
            1_000_000_000,
            123_457,
        ] {
            let s = ByteSize(n).to_string();
            assert_eq!(parse_bytes(&s).unwrap(), n, "{s}");
        }
        assert_eq!(Dur(Duration::from_secs(5400)).to_string(), "90m");
        assert_eq!(ByteSize(65_536).to_string(), "64KiB");
        assert_eq!(ByteSize(50_000_000).to_string(), "50MB");
    }

    #[test]
    fn full_config_round_trips_through_toml() {
        let mut cfg = Config::default();
        cfg.global.data_dir = Some("~/state".into());
        cfg.global.host_name = Some("prod-1".into());
        cfg.global.capture_stdout = Some(false);
        cfg.global.capture_mode = Some(CaptureMode::Capped);
        cfg.global.capture_head_bytes = Some(ByteSize(65_536));
        cfg.global.min_free_bytes = Some(ByteSize(123_457));
        cfg.global.kill_grace = Some(Dur(Duration::from_secs(45)));
        cfg.retention.max_age = Some(Dur(Duration::from_secs(30 * 86_400)));
        cfg.retention.max_bytes = Some(ByteSize(1_000_000_000));
        cfg.log.path = Some("/var/log/uatu.jsonl".into());
        cfg.log.max_bytes = Some(ByteSize(50_000_000));
        cfg.log.trim = Some("head".into());
        cfg.redaction.literals = vec!["s3cret".into()];
        cfg.redaction.regex = vec![r"password=\S+".into()];
        cfg.notify.events = Some(vec!["failure".into(), "recovery".into()]);
        cfg.notify.reporters = Some(vec!["discord.default".into(), "smtp.ops".into()]);
        cfg.notify.failure_output = Some(true);
        cfg.notify.digest = Some(DigestPeriod::Daily);
        cfg.discord.insert(
            "default".into(),
            DiscordCfg {
                webhook_url: "https://discord.com/api/webhooks/1/abc".into(),
                max_message_chars: Some(3500),
                events: Some(vec!["failure".into()]),
            },
        );
        cfg.smtp.insert(
            "ops".into(),
            SmtpCfg {
                host: "smtp.example.com".into(),
                port: Some(587),
                tls: Some(SmtpTls::None),
                username: Some("uatu@example.com".into()),
                password: Some("pw".into()),
                from: "uatu@example.com".into(),
                recipients: vec!["ops@example.com".into(), "oncall@example.com".into()],
                max_message_chars: None,
                events: Some(Vec::new()),
            },
        );
        cfg.jobs.insert(
            "nightly-backup".into(),
            JobCfg {
                cwd: Some("/srv/app".into()),
                env: BTreeMap::from([
                    ("RUST_LOG".to_string(), "info".to_string()),
                    ("EMPTY".to_string(), String::new()),
                ]),
                timeout: Some(Dur(Duration::from_secs(7200))),
                expected_duration: Some(Dur(Duration::from_millis(1500))),
                schedule_label: Some("nightly at 02:00".into()),
                reporters: Some(vec!["discord.default".into()]),
                events: Some(vec!["failure".into(), "recovery".into()]),
                capture_stderr: Some(false),
                capture_mode: Some(CaptureMode::Full),
                capture_tail_bytes: Some(ByteSize(1 << 20)),
                kill_grace: Some(Dur(Duration::from_secs(5))),
                failure_output: Some(false),
                digest: Some(DigestPeriod::Weekly),
                ..Default::default()
            },
        );
        assert_round_trips(&cfg);
    }

    #[test]
    fn dotted_names_round_trip_as_single_keys() {
        let mut cfg = Config::default();
        cfg.discord.insert(
            "team.alpha".into(),
            DiscordCfg {
                webhook_url: "https://discord.com/api/webhooks/1/x".into(),
                max_message_chars: None,
                events: None,
            },
        );
        cfg.jobs.insert(
            "web.api".into(),
            JobCfg {
                schedule_label: Some("hourly".into()),
                ..Default::default()
            },
        );
        assert_round_trips(&cfg);
    }

    #[test]
    fn quotes_backslashes_and_control_chars_round_trip() {
        let mut cfg = Config::default();
        cfg.redaction.literals = vec![
            "secret\u{7f}tail".into(),
            "a\u{1}b".into(),
            "line\nbreak\ttab\r".into(),
            "it's \"quoted\"".into(),
            "'''".into(),
        ];
        cfg.global.host_name = Some("pw\\with\\slashes".into());
        cfg.jobs.insert(
            "j".into(),
            JobCfg {
                env: BTreeMap::from([("A".to_string(), "x = \"y\" # z".to_string())]),
                ..Default::default()
            },
        );
        assert_round_trips(&cfg);
    }

    #[test]
    fn unset_sections_are_not_rendered() {
        assert_eq!(assert_round_trips(&Config::default()), "");
        let mut cfg = Config::default();
        cfg.retention.max_age = Some(Dur(Duration::from_secs(60)));
        let text = assert_round_trips(&cfg);
        assert_eq!(text.matches('[').count(), 1, "only [retention]:\n{text}");
    }

    /// Damages a config in every place and in every value, and searches what the
    /// runtime load says for pieces of the secrets. The messages of the TOML and
    /// regex libraries are part of that text and can change with an upgrade.
    #[test]
    fn no_damage_to_the_config_makes_the_runtime_load_quote_a_secret() {
        const SECRETS: [&str; 6] = [
            "Qx7ZkP2vLm9R",
            "uN8cYd3HsJ5g",
            "Gp5rDn1yCj8S",
            "Hw9sNq4uPc1J",
            "Tb3gVz8aFk6X",
            "773190486215",
        ];
        // Refused at different points: some by the parser, some because they do
        // not fit into 64 or 128 bits, some for their type.
        const NUMBERS: [&str; 12] = [
            "18273645546372819105",
            "-18273645546372819105",
            "+182736455463728191052837",
            "-182736455463728191052837",
            "182736455463728191052837465564738291928374655",
            "-182736455463728191052837465564738291928374655",
            "0x26b1f5a8c3d79e40b6a1",
            "0o7351624073516240735162407351",
            "1827364.5546372",
            "-1827364.5546372e400",
            "1987-06-05T04:03:02Z",
            "1987-06-05T04:03:02.99.1",
        ];
        let decimal = |digits, radix| u128::from_str_radix(digits, radix).unwrap().to_string();
        let shown = [
            decimal("26b1f5a8c3d79e40b6a1", 16),
            decimal("7351624073516240735162407351", 8),
        ];
        let [hook, password, literal, pattern, token, number] = SECRETS;
        let config = format!(
            "[redaction]\n\
             literals = [\"{literal}\"]\n\
             regex = ['{pattern}[0-9]+']\n\
             [retention]\n\
             max_age = \"90d\"\n\
             [reporters.discord.d]\n\
             webhook_url = \"https://x/{hook}\"\n\
             [reporters.smtp.s]\n\
             host = \"h\"\n\
             password = \"{password}\"\n\
             from = \"f@x\"\n\
             [jobs.j]\n\
             timeout = \"1h\"\n\
             env = {{ TOKEN = \"{token}\", PIN = \"{number}\" }}\n"
        );

        let mut damaged = Vec::new();
        for i in 0..config.len() {
            let (before, after) = config.split_at(i);
            damaged.push(before.to_string());
            damaged.push(format!("{before}{}", &after[1..]));
            for c in ["\"", "'", "\n", "[", "]", "{", "=", "\\", "#", ",", "\u{1}"] {
                damaged.push(format!("{before}{c}{after}"));
            }
        }
        let values: Vec<&str> = config
            .lines()
            .filter_map(|line| line.split_once(" = "))
            .map(|(_, value)| value)
            .collect();
        for old in &values {
            let replacements = SECRETS.iter().flat_map(|s| {
                [
                    format!("\"{s}\""),
                    format!("[\"{s}\"]"),
                    format!("[[\"{s}\"]]"),
                    format!("{{ x = \"{s}\" }}"),
                    format!("'{s}('"),
                    format!("\"3x, expected {s}\""),
                    s.to_string(),
                    format!("{number}.5"),
                ]
            });
            let numbers = NUMBERS
                .iter()
                .flat_map(|n| [n.to_string(), format!("[{n}]"), format!("{{ x = {n} }}")]);
            damaged.extend(
                replacements
                    .chain(numbers)
                    .map(|new| config.replacen(old, &new, 1)),
            );
        }

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("uatu.toml");
        let mut explained = 0;
        for text in &damaged {
            std::fs::write(&path, text).unwrap();
            let loaded = load_runtime(Some(&path));
            let mut said = loaded.warnings.join("\n");
            said.extend(loaded.redactor().err());
            said.extend(loaded.state_config_invalid);
            said.extend(loaded.invalid);
            explained += usize::from(!said.is_empty());
            let shown = shown.iter().map(String::as_str);
            for secret in SECRETS.into_iter().chain(NUMBERS).chain(shown) {
                for piece in secret.as_bytes().windows(6) {
                    let piece = std::str::from_utf8(piece).unwrap();
                    assert!(!said.contains(piece), "{said}\nfor:\n{text}");
                }
            }
        }
        assert!(explained > damaged.len() / 2, "{explained} were refused");
    }

    #[test]
    fn a_later_config_file_wins_over_an_obstacle() {
        let dir = tempfile::tempdir().unwrap();
        let at = |name: &str| dir.path().join(name);
        std::fs::create_dir(at("directory")).unwrap();
        std::os::unix::fs::symlink("nowhere", at("dangling")).unwrap();
        std::os::unix::fs::symlink("directory", at("linked")).unwrap();
        let made = std::process::Command::new("mkfifo")
            .arg(at("fifo"))
            .status();
        assert!(made.unwrap().success());
        std::fs::write(at("file"), "").unwrap();
        std::fs::write(at("other file"), "").unwrap();
        let found = |names: &[&str]| search(names.iter().map(|name| at(name)));

        for (names, expected) in [
            (&["file", "other file"][..], Ok("file")),
            (&["absent", "other file"], Ok("other file")),
            (&["directory", "file"], Ok("file")),
            (&["dangling", "file"], Ok("file")),
            (&["fifo", "file"], Ok("file")),
            (&["fifo"], Err(Some("fifo"))),
            (&["directory", "dangling"], Err(Some("directory"))),
            (&["absent", "dangling"], Err(Some("dangling"))),
            (&["dangling/uatu.toml"], Err(Some("dangling/uatu.toml"))),
            (&["linked/uatu.toml"], Err(None)),
            (&["absent", "absent/uatu.toml", "file/uatu.toml"], Err(None)),
        ] {
            let expected = expected.map(at).map_err(|path| path.map(at));
            assert_eq!(found(names), expected, "{names:?}");
        }
    }

    #[test]
    fn a_pipe_must_end_in_time() {
        use std::io::Write;
        const LONG: Duration = Duration::from_secs(60);
        const SHORT: Duration = Duration::from_millis(50);
        let pipe = || {
            let (reader, writer) = io::pipe().unwrap();
            (File::from(std::os::fd::OwnedFd::from(reader)), writer)
        };
        let error = |result: io::Result<String>| result.unwrap_err().to_string();

        let (reader, mut writer) = pipe();
        let slow = std::thread::spawn(move || {
            for part in ["[log]\n", "trim = ", "\"head\"\n"] {
                writer.write_all(part.as_bytes()).unwrap();
                std::thread::sleep(Duration::from_millis(20));
            }
        });
        assert_eq!(
            read_pipe(&reader, LONG).unwrap(),
            "[log]\ntrim = \"head\"\n"
        );
        slow.join().unwrap();

        // The limit is for the whole text, not for each part of it.
        let (reader, mut writer) = pipe();
        let trickle = std::thread::spawn(move || {
            while writer.write_all(b"#").is_ok() {
                std::thread::sleep(Duration::from_millis(5));
            }
        });
        assert_eq!(
            error(read_pipe(&reader, SHORT)),
            "the pipe did not end within 50ms"
        );
        drop(reader);
        trickle.join().unwrap();

        let (reader, mut writer) = pipe();
        let endless = std::thread::spawn(move || while writer.write_all(&[b'#'; 4096]).is_ok() {});
        assert_eq!(
            error(read_pipe(&reader, LONG)),
            "the pipe has more than 1MiB"
        );
        drop(reader);
        endless.join().unwrap();

        for (size, fits) in [(PIPE_MAX_BYTES, true), (PIPE_MAX_BYTES + 1, false)] {
            let (reader, mut writer) = pipe();
            let full = std::thread::spawn(move || drop(writer.write_all(&vec![b'#'; size])));
            assert_eq!(read_pipe(&reader, LONG).is_ok(), fits, "{size}");
            drop(reader);
            full.join().unwrap();
        }

        let dir = tempfile::tempdir().unwrap();
        let fifo = dir.path().join("fifo");
        let made = std::process::Command::new("mkfifo").arg(&fifo).status();
        assert!(made.unwrap().success());
        assert_eq!(
            error(read_pipe(&open_without_waiting(&fifo).unwrap(), SHORT)),
            "the pipe did not end within 50ms"
        );
    }
}
