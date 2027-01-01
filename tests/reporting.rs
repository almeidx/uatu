//! Reporter tests: Discord embeds, SMTP, routing, budgets, retry
//! queue, flush lock, notify test.

mod common;

use common::{Behavior, FakeDiscord, FakeSmtp, TestEnv};
use std::os::unix::fs::PermissionsExt;
use std::time::{Duration, Instant};

fn discord_config(url: &str, events: &str) -> String {
    format!(
        "\n[global]\nhost_name = \"test-host-01\"{}",
        reporter_config(url, events)
    )
}

/// [`discord_config`] without a `[global]` table.
fn reporter_config(url: &str, events: &str) -> String {
    format!(
        r#"
[notify]
events = {events}
reporters = ["discord.d"]
[reporters.discord.d]
webhook_url = "{url}"
"#
    )
}

/// A webhook URL whose connections are refused at once. Port 1 (tcpmux) is
/// privileged and unbound; an ephemeral port that was bound and released
/// could be handed to a parallel test's fake server.
fn refused_webhook_url(token: &str) -> String {
    format!("http://127.0.0.1:1/api/webhooks/1/{token}")
}

fn make_digest_cohorts_due(sql: &rusqlite::Connection) {
    let due = uatu::util::now_ms() - 1_000;
    let updated = sql
        .execute(
            "UPDATE digest_cohorts SET next_attempt_ms=?1 WHERE state='queued'",
            rusqlite::params![due],
        )
        .unwrap();
    assert!(updated > 0, "expected at least one queued digest cohort");
}

fn merge_digest_memberships_into_one_test_cohort(sql: &rusqlite::Connection) {
    let (cohort_id, start, end): (i64, i64, i64) = sql
        .query_row(
            r#"SELECT id, digest_start_ms, digest_end_ms
FROM digest_cohorts ORDER BY id LIMIT 1"#,
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    sql.execute(
        r#"UPDATE deliveries
SET digest_cohort_id=?1, digest_start_ms=?2, digest_end_ms=?3
WHERE event='digest'"#,
        rusqlite::params![cohort_id, start, end],
    )
    .unwrap();
    sql.execute(
        "DELETE FROM digest_cohorts WHERE id != ?1",
        rusqlite::params![cohort_id],
    )
    .unwrap();
}

#[test]
fn discord_receives_expected_embed_payload() {
    let server = FakeDiscord::start(vec![]);
    let env = TestEnv::new();
    env.write_config(&discord_config(&server.url(), r#"["success", "failure"]"#));
    env.run_ok(&["run", "--name", "embed-job", "--", "true"]);

    assert_eq!(server.hit_count(), 1);
    let embed = server.embed(0);
    assert_eq!(embed["title"], "SUCCESS: embed-job");
    assert_eq!(embed["color"], 0x2ECC71, "success is green");
    let desc = embed["description"].as_str().unwrap();
    assert!(desc.contains("host: test-host-01"), "{desc}");
    assert!(desc.contains("run: "), "{desc}");
    assert!(desc.contains("exit code 0"), "{desc}");
    assert!(
        desc.contains("started: <t:"),
        "Discord timestamp markup: {desc}"
    );
    let sql = env.sql();
    let row: String = sql
        .query_row("SELECT state FROM deliveries", [], |r| r.get(0))
        .unwrap();
    assert_eq!(row, "delivered");
}

#[test]
fn success_compact_failure_includes_redacted_tails() {
    let server = FakeDiscord::start(vec![]);
    let env = TestEnv::new();
    env.write_config(&format!(
        "{}\n[redaction]\nliterals = [\"sekrit\"]\n",
        discord_config(&server.url(), r#"["success", "failure"]"#)
    ));

    env.run_ok(&[
        "run",
        "--name",
        "quiet-ok",
        "--",
        "sh",
        "-c",
        "echo all good",
    ]);
    assert_eq!(server.hit_count(), 1);
    let ok_desc = server.embed(0)["description"].as_str().unwrap().to_string();
    assert!(
        !ok_desc.contains("stdout (tail)") && !ok_desc.contains("all good"),
        "success notifications are compact by default: {ok_desc}"
    );

    let (code, _, _) = env.run_code(&[
        "run",
        "--name",
        "loud-fail",
        "--",
        "sh",
        "-c",
        "echo out with sekrit; echo bad stuff >&2; exit 1",
    ]);
    assert_eq!(code, 1);
    assert_eq!(server.hit_count(), 2);
    let fail_embed = server.embed(1);
    assert_eq!(fail_embed["color"], 0xE74C3C, "failure is red");
    let desc = fail_embed["description"].as_str().unwrap();
    assert!(
        desc.contains("stdout (tail)") && desc.contains("stderr (tail)"),
        "{desc}"
    );
    assert!(desc.contains("bad stuff"), "{desc}");
    assert!(
        desc.contains("[REDACTED]") && !desc.contains("sekrit"),
        "snippets come from the redacted capture: {desc}"
    );
    assert!(
        desc.contains("output files:"),
        "local paths included: {desc}"
    );
    assert!(desc.contains("exit code 1"), "{desc}");
}

#[test]
fn failure_output_false_suppresses_snippets() {
    let server = FakeDiscord::start(vec![]);
    let env = TestEnv::new();
    env.write_config(&format!(
        r#"
[notify]
events = ["failure"]
reporters = ["discord.d"]
failure_output = false
[reporters.discord.d]
webhook_url = "{}"
"#,
        server.url()
    ));
    let _ = env.run_code(&[
        "run",
        "--name",
        "hush",
        "--",
        "sh",
        "-c",
        "echo noisy; exit 1",
    ]);
    assert_eq!(server.hit_count(), 1);
    let desc = server.embed(0)["description"].as_str().unwrap().to_string();
    assert!(!desc.contains("noisy"), "{desc}");
}

/// Failure alerts through both reporters, with `global` settings in front.
fn both_reporters_config(global: &str, discord: &FakeDiscord, smtp: &FakeSmtp) -> String {
    format!(
        r#"
[global]
{global}
[notify]
events = ["failure"]
reporters = ["discord.d", "smtp.s"]
[reporters.discord.d]
webhook_url = "{}"
[reporters.smtp.s]
host = "127.0.0.1"
port = {}
tls = "none"
from = "uatu@test.example"
recipients = ["ops@test.example"]
"#,
        discord.url(),
        smtp.addr.port()
    )
}

fn last_description(server: &FakeDiscord) -> String {
    let embed = server.embed(server.hit_count() - 1);
    embed["description"].as_str().unwrap().to_string()
}

fn last_email(server: &FakeSmtp) -> String {
    server.last_message_decoded().replace("\r\n", "\n")
}

/// More than uatu may write to a file in `run_with_failing_stdout_capture`.
const MANY_LINES: &str = "seq 1 100000";

/// Run a job whose stdout, printed by `print`, outgrows the largest file uatu
/// may write, so that capture fails in the middle of it.
fn run_with_failing_stdout_capture(env: &TestEnv, print: &str) {
    use std::os::unix::process::CommandExt;
    let job = &format!("{print}; echo oops >&2; exit 1");
    let mut cmd = env.cmd(&["run", "--name", "cut", "--", "sh", "-c", job]);
    unsafe {
        cmd.pre_exec(|| {
            // Half a MiB leaves room for the database.
            let limit = libc::rlimit {
                rlim_cur: 512 * 1024,
                rlim_max: 512 * 1024,
            };
            libc::signal(libc::SIGXFSZ, libc::SIG_IGN);
            match libc::setrlimit(libc::RLIMIT_FSIZE, &limit) {
                0 => Ok(()),
                _ => Err(std::io::Error::last_os_error()),
            }
        });
    }
    let out = cmd.output().unwrap();
    assert_eq!(out.status.code(), Some(1));
    assert!(out.stdout.len() > 512 * 1024, "passthrough is whole");
}

#[test]
fn failure_alert_says_that_the_tail_is_not_the_end() {
    let (discord, smtp) = (FakeDiscord::start(vec![]), FakeSmtp::start());
    let env = TestEnv::new();
    let config = both_reporters_config("capture_mode = \"full\"", &discord, &smtp);
    env.write_config(&config);
    run_with_failing_stdout_capture(&env, MANY_LINES);

    let gap = "stdout incomplete, its end may be missing: \
               capture write error: File too large (os error 27)";
    let desc = last_description(&discord);
    assert!(
        desc.contains(&format!("\n{gap}\nstdout (tail):\n```\n")),
        "{desc}"
    );
    assert!(
        desc.contains("```\nstderr (tail):\n```\noops\n"),
        "a whole stream has no such line: {desc}"
    );
    assert!(!desc.contains("100000"), "{desc}");
    let mail = last_email(&smtp);
    assert!(
        mail.contains(&format!(
            "\n\n--- {gap} ---\n\n--- stdout (redacted tail) ---\n"
        )),
        "{mail}"
    );
    assert!(!mail.contains("stderr incomplete"), "{mail}");

    // One line, of which a part reaches the file before the write fails: it
    // may count as nothing stored, but there is a tail to warn about.
    run_with_failing_stdout_capture(&env, "head -c 600000 /dev/zero | tr '\\0' x");
    let desc = last_description(&discord);
    assert!(
        desc.contains(&format!("\n{gap}\nstdout (tail):\n```\n")),
        "{desc}"
    );

    // The user's choice to send no output covers what is said about it.
    env.write_config(&config.replace("[notify]", "[notify]\nfailure_output = false"));
    run_with_failing_stdout_capture(&env, MANY_LINES);
    assert_eq!((discord.hit_count(), smtp.message_count()), (3, 3));
    for sent in [last_description(&discord), last_email(&smtp)] {
        assert!(!sent.contains("incomplete"), "{sent}");
    }
}

#[test]
fn failure_alert_says_why_there_is_no_output() {
    let (discord, smtp) = (FakeDiscord::start(vec![]), FakeSmtp::start());
    let env = TestEnv::new();
    let fail = |job| {
        let (code, _, _) =
            env.run_code(&["run", "--name", job, "--", "sh", "-c", "echo x; exit 1"]);
        assert_eq!(code, 1);
    };
    let assert_sent = |reason: &str| {
        let desc = last_description(&discord);
        assert!(
            desc.ends_with(&format!(
                "\nstdout not stored: {reason}\nstderr not stored: {reason}"
            )),
            "{desc}"
        );
        let mail = last_email(&smtp);
        assert!(
            mail.contains(&format!(
                "\n\n--- stdout not stored: {reason} ---\n\n--- stderr not stored: {reason} ---"
            )),
            "{mail}"
        );
    };

    let config = both_reporters_config("min_free_bytes = \"1000000GB\"", &discord, &smtp);
    env.write_config(&config);
    fail("low-space");
    assert_sent("preflight: low free space");

    // A file where the job's output directory belongs stops root as well.
    std::fs::write(env.state_dir().join("output").join("blocked"), "").unwrap();
    let config = both_reporters_config("", &discord, &smtp);
    env.write_config(&format!(
        "{config}\n[redaction]\nliterals = [\"output dir\"]\n"
    ));
    fail("blocked");
    assert_sent("cannot create [REDACTED]: Not a directory (os error 20)");
}

#[test]
fn delayed_alert_after_pruning_still_names_the_gap() {
    let discord = FakeDiscord::start(vec![Behavior::Status(500)]);
    let smtp = FakeSmtp::start();
    let env = TestEnv::new();
    let config = both_reporters_config("capture_mode = \"full\"", &discord, &smtp);
    env.write_config(&format!("{config}\n[retention]\nmax_bytes = \"1KB\"\n"));
    run_with_failing_stdout_capture(&env, MANY_LINES);
    env.run_ok(&["prune"]);
    assert!(!env.latest_run()["output_pruned_at"].is_null());
    env.sql()
        .execute("UPDATE deliveries SET next_attempt_ms = 0", [])
        .unwrap();
    env.run_ok(&["flush"]);

    assert_eq!(discord.hit_count(), 2);
    let desc = last_description(&discord);
    assert!(desc.contains("DELAYED NOTIFICATION"), "{desc}");
    assert!(
        desc.ends_with(
            "\nstdout incomplete, its end may be missing: \
             capture write error: File too large (os error 27)"
        ),
        "{desc}"
    );
}

#[test]
fn timeout_reports_as_failure_event_with_detail_orange() {
    let server = FakeDiscord::start(vec![]);
    let env = TestEnv::new();
    env.write_config(&discord_config(&server.url(), r#"["failure"]"#));
    let (code, _, _) = env.run_code(&[
        "run",
        "--name",
        "slow",
        "--timeout",
        "200ms",
        "--",
        "sleep",
        "5",
    ]);
    assert_eq!(code, 124);
    assert_eq!(server.hit_count(), 1);
    let embed = server.embed(0);
    assert_eq!(
        embed["title"], "FAILURE: slow",
        "timeout maps to the failure event"
    );
    assert_eq!(embed["color"], 0xE67E22, "timeout detail shown via orange");
    assert!(
        embed["description"].as_str().unwrap().contains("timeout"),
        "{embed}"
    );
}

#[test]
fn start_failed_reports_failure_with_start_detail() {
    let server = FakeDiscord::start(vec![]);
    let env = TestEnv::new();
    env.write_config(&discord_config(&server.url(), r#"["failure"]"#));
    let (code, _, _) = env.run_code(&["run", "--name", "ghost", "--", "/no/such/bin"]);
    assert_eq!(code, 127);
    assert_eq!(server.hit_count(), 1);
    let desc = server.embed(0)["description"].as_str().unwrap().to_string();
    assert!(desc.contains("could not start"), "{desc}");
}

#[test]
fn recovery_event_after_failure() {
    let server = FakeDiscord::start(vec![]);
    let env = TestEnv::new();
    // The quiet profile: only failure + recovery (README guidance).
    env.write_config(&discord_config(&server.url(), r#"["failure", "recovery"]"#));

    env.run_ok(&["run", "--name", "flaky", "--", "true"]);
    assert_eq!(server.hit_count(), 0, "success suppressed in quiet profile");

    let _ = env.run_code(&["run", "--name", "flaky", "--", "false"]);
    assert_eq!(server.hit_count(), 1, "failure alert");

    env.run_ok(&["run", "--name", "flaky", "--", "true"]);
    assert_eq!(
        server.hit_count(),
        2,
        "recovery alert (independent of success)"
    );
    let embed = server.embed(1);
    assert_eq!(embed["title"], "RECOVERY: flaky");
    assert_eq!(embed["color"], 0x2ECC71);

    env.run_ok(&["run", "--name", "flaky", "--", "true"]);
    assert_eq!(server.hit_count(), 2, "no recovery after success");
}

#[test]
fn digest_batches_totals_and_keeps_failures_immediate() {
    let server = FakeDiscord::start(vec![]);
    let env = TestEnv::new();
    env.write_config(&format!(
        r#"
[global]
host_name = "test-host-01"
[notify]
events = ["failure"]
reporters = ["discord.d"]
digest = "hourly"
[reporters.discord.d]
webhook_url = "{}"
"#,
        server.url()
    ));

    env.run_ok(&["run", "--name", "digest-alpha", "--", "true"]);
    env.run_ok(&["run", "--name", "digest-beta", "--", "true"]);
    assert_eq!(server.hit_count(), 0, "successes are queued for digest");

    let sql = env.sql();
    let queued_digest_rows: i64 = sql
        .query_row(
            "SELECT COUNT(*) FROM deliveries WHERE event='digest' AND digest_period='hourly' AND state='queued'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(queued_digest_rows, 2);
    drop(sql);

    let (code, _, _) = env.run_code(&["run", "--name", "digest-beta", "--", "false"]);
    assert_eq!(code, 1);
    assert_eq!(server.hit_count(), 1, "failure remains immediate");
    assert_eq!(server.embed(0)["title"], "FAILURE: digest-beta");

    {
        let sql = env.sql();
        merge_digest_memberships_into_one_test_cohort(&sql);
        make_digest_cohorts_due(&sql);
    }

    env.run_ok(&["flush"]);
    assert_eq!(
        server.hit_count(),
        2,
        "one aggregate digest for three runs across two jobs"
    );
    let digest = server.embed(1);
    assert_eq!(digest["title"], "DIGEST: hourly");
    let desc = digest["description"].as_str().unwrap();
    assert!(
        desc.contains("**3 executions** across **2 jobs**"),
        "{desc}"
    );
    assert!(desc.contains("2 success"), "{desc}");
    assert!(desc.contains("1 failure"), "{desc}");
    assert!(desc.contains("hourly"), "{desc}");
    assert!(desc.contains("**digest-alpha**"), "{desc}");
    assert!(desc.contains("**digest-beta**"), "{desc}");
    let beta = desc.find("**digest-beta**").unwrap();
    let alpha = desc.find("**digest-alpha**").unwrap();
    assert!(
        beta < alpha,
        "the job with a problem is listed first: {desc}"
    );

    let sql = env.sql();
    let delivered_digest_rows: i64 = sql
        .query_row(
            "SELECT COUNT(*) FROM deliveries WHERE event='digest' AND digest_period='hourly' AND state='delivered'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(delivered_digest_rows, 3);
}

#[test]
fn immediate_alert_is_sent_before_a_due_digest() {
    let server = FakeDiscord::start(vec![]);
    let env = TestEnv::new();
    env.write_config(&format!(
        r#"
[notify]
events = ["failure"]
reporters = ["discord.d"]
digest = "hourly"

[reporters.discord.d]
webhook_url = "{}"

[jobs.failed]
digest = "off"
"#,
        server.url()
    ));

    env.run_ok(&["run", "--name", "first", "--", "true"]);
    {
        let sql = env.sql();
        make_digest_cohorts_due(&sql);
    }

    let (code, _, _) = env.run_code(&["run", "--name", "failed", "--", "false"]);
    assert_eq!(code, 1);
    assert_eq!(server.hit_count(), 2);
    assert_eq!(server.embed(0)["title"], "FAILURE: failed");
    assert_eq!(server.embed(1)["title"], "DIGEST: hourly");
}

#[test]
fn exhausted_immediate_attempt_still_persists_digest_membership() {
    let server = FakeDiscord::start(vec![Behavior::Hang(Duration::from_secs(8))]);
    let env = TestEnv::new();
    env.write_config(&format!(
        r#"
[notify]
events = ["failure"]
reporters = ["discord.d"]
digest = "hourly"

[reporters.discord.d]
webhook_url = "{}"
"#,
        server.url()
    ));

    let out = env
        .cmd(&["run", "--name", "budgeted-digest", "--", "false"])
        .env("UATU_PER_REPORTER_BUDGET_MS", "800")
        .env("UATU_OVERALL_BUDGET_MS", "1000")
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));

    let sql = env.sql();
    let memberships: i64 = sql
        .query_row(
            "SELECT COUNT(*) FROM deliveries WHERE event='digest' AND job_id='budgeted-digest'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(memberships, 1, "network budget must not omit the digest");
}

#[test]
fn aggregate_digest_retry_transitions_the_whole_cross_job_group() {
    let server = FakeDiscord::start(vec![Behavior::Status(500), Behavior::Ok]);
    let env = TestEnv::new();
    env.write_config(&format!(
        r#"
[global]
host_name = "test-host-01"
[notify]
events = []
reporters = ["discord.d"]
digest = "hourly"
[reporters.discord.d]
webhook_url = "{}"
"#,
        server.url()
    ));

    env.run_ok(&["run", "--name", "aggregate-a", "--", "true"]);
    env.run_ok(&["run", "--name", "aggregate-b", "--", "true"]);
    {
        let sql = env.sql();
        merge_digest_memberships_into_one_test_cohort(&sql);
        make_digest_cohorts_due(&sql);
    }

    env.run_ok(&["flush"]);
    assert_eq!(server.hit_count(), 1, "one failed aggregate attempt");
    {
        let sql = env.sql();
        let (queued, attempts, retry_times): (i64, i64, i64) = sql
            .query_row(
                "SELECT COUNT(*), SUM(attempt_count), COUNT(DISTINCT next_attempt_ms) FROM deliveries WHERE event='digest' AND state='queued'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .unwrap();
        assert_eq!(queued, 2, "both jobs remain queued after one failure");
        assert_eq!(attempts, 2, "each group member records the attempt");
        assert_eq!(retry_times, 1, "the group shares one retry time");
        make_digest_cohorts_due(&sql);
    }

    env.run_ok(&["flush"]);
    assert_eq!(server.hit_count(), 2, "one aggregate retry");
    let retry = server.embed(1);
    let desc = retry["description"].as_str().unwrap();
    assert!(desc.contains("DELAYED DIGEST RETRY"), "{desc}");
    assert!(desc.contains("**aggregate-a**"), "{desc}");
    assert!(desc.contains("**aggregate-b**"), "{desc}");

    let sql = env.sql();
    let delivered: i64 = sql
        .query_row(
            "SELECT COUNT(*) FROM deliveries WHERE event='digest' AND state='delivered'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(delivered, 2);
}

#[test]
fn aggregate_digest_waits_for_cohort_retry_and_claims_mixed_row_times_once() {
    let server = FakeDiscord::start(vec![]);
    let env = TestEnv::new();
    env.write_config(&format!(
        r#"
[notify]
events = []
reporters = ["discord.d"]
digest = "hourly"
[reporters.discord.d]
webhook_url = "{}"
"#,
        server.url()
    ));

    env.run_ok(&["run", "--name", "retry-a", "--", "true"]);
    env.run_ok(&["run", "--name", "retry-b", "--", "true"]);
    {
        let sql = env.sql();
        merge_digest_memberships_into_one_test_cohort(&sql);
        let now = uatu::util::now_ms();
        let due = now - 1_000;
        let later = now + 60_000;
        sql.execute(
            r#"UPDATE deliveries
SET next_attempt_ms=CASE job_id WHEN 'retry-a' THEN ?1 ELSE ?2 END
WHERE event='digest'"#,
            rusqlite::params![due, later],
        )
        .unwrap();
        sql.execute(
            "UPDATE digest_cohorts SET next_attempt_ms=?1 WHERE state='queued'",
            rusqlite::params![later],
        )
        .unwrap();
    }

    env.run_ok(&["flush"]);
    assert_eq!(
        server.hit_count(),
        0,
        "one due membership must not bypass the cohort-wide retry gate"
    );

    {
        let sql = env.sql();
        make_digest_cohorts_due(&sql);
    }
    env.run_ok(&["flush"]);
    assert_eq!(server.hit_count(), 1, "the cohort produces one message");
    let desc = server.embed(0)["description"].as_str().unwrap().to_string();
    assert!(desc.contains("**retry-a**"), "{desc}");
    assert!(desc.contains("**retry-b**"), "{desc}");

    let sql = env.sql();
    let delivered: i64 = sql
        .query_row(
            "SELECT COUNT(*) FROM deliveries WHERE event='digest' AND state='delivered'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(delivered, 2, "all current members share the outcome");
    drop(sql);
    env.run_ok(&["flush"]);
    assert_eq!(server.hit_count(), 1, "the cohort is not delivered twice");
}

#[test]
fn aggregate_digest_uses_recorded_host_as_part_of_cohort_identity() {
    let server = FakeDiscord::start(vec![]);
    let env = TestEnv::new();
    let config = |host: &str| {
        format!(
            r#"
[global]
host_name = "{host}"
[notify]
events = []
reporters = ["discord.d"]
digest = "hourly"
[reporters.discord.d]
webhook_url = "{}"
"#,
            server.url()
        )
    };

    env.write_config(&config("recorded-host-a"));
    env.run_ok(&["run", "--name", "host-a-job", "--", "true"]);
    env.write_config(&config("recorded-host-b"));
    env.run_ok(&["run", "--name", "host-b-job", "--", "true"]);

    {
        let sql = env.sql();
        let (start, end): (i64, i64) = sql
            .query_row(
                "SELECT digest_start_ms, digest_end_ms FROM digest_cohorts ORDER BY id LIMIT 1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        // Pin an identical window even if this test happened to straddle an
        // hour boundary; host must be the only cohort-identity difference.
        sql.execute(
            "UPDATE digest_cohorts SET digest_start_ms=?1, digest_end_ms=?2",
            rusqlite::params![start, end],
        )
        .unwrap();
        sql.execute(
            "UPDATE deliveries SET digest_start_ms=?1, digest_end_ms=?2 WHERE event='digest'",
            rusqlite::params![start, end],
        )
        .unwrap();
        let identities: Vec<(String, i64, i64)> = sql
            .prepare(
                "SELECT host, digest_start_ms, digest_end_ms FROM digest_cohorts ORDER BY host",
            )
            .unwrap()
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(
            identities,
            [
                ("recorded-host-a".to_string(), start, end),
                ("recorded-host-b".to_string(), start, end),
            ]
        );
        make_digest_cohorts_due(&sql);
    }

    env.run_ok(&["flush"]);
    assert_eq!(
        server.hit_count(),
        2,
        "the same reporter/window has one cohort per recorded host"
    );
    let descriptions = [
        server.embed(0)["description"].as_str().unwrap().to_string(),
        server.embed(1)["description"].as_str().unwrap().to_string(),
    ];
    assert!(
        descriptions
            .iter()
            .any(|desc| desc.contains("**recorded-host-a**") && desc.contains("**host-a-job**")),
        "{descriptions:?}"
    );
    assert!(
        descriptions
            .iter()
            .any(|desc| desc.contains("**recorded-host-b**") && desc.contains("**host-b-job**")),
        "{descriptions:?}"
    );
}

#[test]
fn aggregate_digest_late_membership_does_not_resend_delivered_cohort() {
    let server = FakeDiscord::start(vec![]);
    let env = TestEnv::new();
    let config = format!(
        r#"
[global]
host_name = "stable-host"
[notify]
events = []
reporters = ["discord.d"]
digest = "hourly"
[reporters.discord.d]
webhook_url = "{}"
"#,
        server.url()
    );
    env.write_config(&config);

    env.run_ok(&["run", "--name", "on-time", "--", "true"]);
    {
        let sql = env.sql();
        make_digest_cohorts_due(&sql);
    }
    env.run_ok(&["flush"]);
    assert_eq!(server.hit_count(), 1);

    let digest = {
        let sql = env.sql();
        sql.query_row(
            r#"SELECT digest_period, digest_start_ms, digest_end_ms
FROM digest_cohorts WHERE state='delivered'"#,
            [],
            |row| {
                Ok(uatu::db::DeliveryDigest {
                    period: row.get(0)?,
                    start_ms: row.get(1)?,
                    end_ms: row.get(2)?,
                })
            },
        )
        .unwrap()
    };

    // Create another terminal run without automatically assigning its natural
    // current-window membership, then target the delivered identity directly.
    env.write_config(&format!("{config}\n[jobs.late]\ndigest = \"off\"\n"));
    env.run_ok(&["run", "--name", "late", "--", "true"]);
    {
        let sql = env.sql();
        let run_id: String = sql
            .query_row(
                "SELECT run_id FROM runs WHERE job_id='late' ORDER BY start_ms DESC LIMIT 1",
                [],
                |row| row.get(0),
            )
            .unwrap();
        env.db()
            .insert_digest_deliveries(
                &run_id,
                "late",
                "digest",
                &["discord.d".to_string()],
                uatu::util::now_ms(),
                &digest,
                None,
            )
            .unwrap();
    }
    env.run_ok(&["flush"]);
    assert_eq!(
        server.hit_count(),
        1,
        "membership added to a delivered identity must not create a second message"
    );
    let sql = env.sql();
    let state: String = sql
        .query_row(
            "SELECT state FROM deliveries WHERE event='digest' AND job_id='late'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(state, "expired", "late membership is terminally suppressed");
}

#[test]
fn aggregate_digest_keeps_distinct_cadence_cohorts_separate() {
    let server = FakeDiscord::start(vec![]);
    let env = TestEnv::new();
    env.write_config(&format!(
        r#"
[notify]
events = []
reporters = ["discord.d"]
digest = "hourly"
[reporters.discord.d]
webhook_url = "{}"
[jobs.daily-job]
digest = "daily"
"#,
        server.url()
    ));

    env.run_ok(&["run", "--name", "hourly-job", "--", "true"]);
    env.run_ok(&["run", "--name", "daily-job", "--", "true"]);
    {
        let sql = env.sql();
        make_digest_cohorts_due(&sql);
    }

    env.run_ok(&["flush"]);
    assert_eq!(
        server.hit_count(),
        2,
        "different effective cadences produce separate aggregate messages"
    );
    let titles = [
        server.embed(0)["title"].as_str().unwrap().to_string(),
        server.embed(1)["title"].as_str().unwrap().to_string(),
    ];
    assert!(titles.iter().any(|title| title == "DIGEST: hourly"));
    assert!(titles.iter().any(|title| title == "DIGEST: daily"));
}

#[test]
fn aggregate_digest_eligibility_uses_cadence_and_reporter_filter_only() {
    let accepts = FakeDiscord::start(vec![]);
    let rejects = FakeDiscord::start(vec![]);
    let env = TestEnv::new();
    env.write_config(&format!(
        r#"
[notify]
events = ["digest"]
reporters = ["discord.accepts", "discord.rejects"]
digest = "hourly"

[reporters.discord.accepts]
webhook_url = "{}"
events = ["digest"]

[reporters.discord.rejects]
webhook_url = "{}"
events = ["failure"]

[jobs.included]
events = ["digest"]

[jobs.excluded]
events = ["digest"]
digest = "off"
"#,
        accepts.url(),
        rejects.url(),
    ));

    env.run_ok(&["run", "--name", "included", "--", "true"]);
    env.run_ok(&["run", "--name", "excluded", "--", "true"]);
    assert_eq!(
        accepts.hit_count(),
        0,
        "digest in notify/job events must not become an immediate alert"
    );
    assert_eq!(rejects.hit_count(), 0);

    {
        let sql = env.sql();
        let rows: Vec<(String, String)> = sql
            .prepare("SELECT job_id, reporter FROM deliveries WHERE event='digest'")
            .unwrap()
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(
            rows,
            [("included".to_string(), "discord.accepts".to_string())],
            "per-job off excludes membership and only a reporter-level filter controls delivery"
        );

        make_digest_cohorts_due(&sql);
    }

    env.run_ok(&["flush"]);
    assert_eq!(accepts.hit_count(), 1, "eligible reporter gets one digest");
    assert_eq!(rejects.hit_count(), 0, "reporter filter excludes digest");
    let desc = accepts.embed(0)["description"]
        .as_str()
        .unwrap()
        .to_string();
    assert!(desc.contains("**1 execution** across **1 job**"), "{desc}");
    assert!(desc.contains("**included**"), "{desc}");
    assert!(!desc.contains("**excluded**"), "{desc}");
}

#[test]
fn oversized_aggregate_is_deferred_from_run_path_to_explicit_flush() {
    let server = FakeDiscord::start(vec![]);
    let env = TestEnv::new();
    env.write_config(&format!(
        r#"
[notify]
events = []
reporters = ["discord.d"]
digest = "hourly"

[reporters.discord.d]
webhook_url = "{}"

[jobs.trigger]
digest = "off"
"#,
        server.url()
    ));

    env.run_ok(&["run", "--name", "large-cohort-member", "--", "true"]);
    {
        let sql = env.sql();
        make_digest_cohorts_due(&sql);
        // Exercise the durable size gate without spawning thousands of child
        // processes; explicit flush intentionally ignores this guard.
        sql.execute(
            "UPDATE digest_cohorts SET member_count=2049 WHERE state='queued'",
            [],
        )
        .unwrap();
    }

    env.run_ok(&["run", "--name", "trigger", "--", "true"]);
    assert_eq!(
        server.hit_count(),
        0,
        "the bounded child-exit path must leave a large cohort queued"
    );

    env.run_ok(&["flush"]);
    assert_eq!(server.hit_count(), 1, "explicit flush drains the cohort");
    let desc = server.embed(0)["description"].as_str().unwrap().to_string();
    assert!(desc.contains("**large-cohort-member**"), "{desc}");
}

#[test]
fn smtp_email_subject_and_body() {
    let smtp = FakeSmtp::start();
    let env = TestEnv::new();
    env.write_config(&format!(
        r#"
[global]
host_name = "prod-worker-01"
[notify]
events = ["failure"]
reporters = ["smtp.ops"]
[reporters.smtp.ops]
host = "127.0.0.1"
port = {}
tls = "none"
from = "uatu@test.local"
recipients = ["ops@test.local", "oncall@test.local"]
"#,
        smtp.addr.port()
    ));
    let (code, _, err) = env.run_code(&[
        "run",
        "--name",
        "nightly-backup",
        "--",
        "sh",
        "-c",
        "echo disk full >&2; exit 2",
    ]);
    assert_eq!(code, 2, "{err}");
    assert!(
        common::wait_until(Duration::from_secs(3), || smtp.message_count() >= 1),
        "email delivered"
    );
    let msg = smtp.last_message_decoded();
    assert!(
        msg.contains("Subject: [uatu] FAILURE: nightly-backup on prod-worker-01"),
        "subject format, got:\n{msg}"
    );
    assert!(msg.contains("To: ops@test.local"), "{msg}");
    assert!(msg.contains("oncall@test.local"), "{msg}");
    assert!(
        msg.contains("(UTC)") && msg.contains("(host local)"),
        "both timezones: {msg}"
    );
    assert!(msg.contains("disk full"), "failure tail included: {msg}");
    assert!(msg.contains("exit code 2"), "{msg}");
}

#[test]
fn per_reporter_events_filter_intersection() {
    let server = FakeDiscord::start(vec![]);
    let smtp = FakeSmtp::start();
    let env = TestEnv::new();
    // Discord gets everything, email only failures.
    env.write_config(&format!(
        r#"
[notify]
events = ["success", "failure"]
reporters = ["discord.d", "smtp.ops"]
[reporters.discord.d]
webhook_url = "{}"
[reporters.smtp.ops]
host = "127.0.0.1"
port = {}
tls = "none"
from = "uatu@test.local"
recipients = ["ops@test.local"]
events = ["failure"]
"#,
        server.url(),
        smtp.addr.port()
    ));
    env.run_ok(&["run", "--name", "routed", "--", "true"]);
    assert!(common::wait_until(Duration::from_secs(2), || server
        .hit_count()
        == 1));
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(smtp.message_count(), 0, "success filtered out for smtp");

    let _ = env.run_code(&["run", "--name", "routed", "--", "false"]);
    assert!(common::wait_until(Duration::from_secs(3), || smtp
        .message_count()
        == 1));
    assert_eq!(server.hit_count(), 2, "both got the failure");
}

#[test]
fn per_reporter_retry_only_failed_reporter_queued() {
    let good = FakeDiscord::start(vec![]);
    let dead = refused_webhook_url("x");
    let env = TestEnv::new();
    env.write_config(&format!(
        r#"
[notify]
events = ["success"]
reporters = ["discord.good", "discord.dead"]
[reporters.discord.good]
webhook_url = "{}"
[reporters.discord.dead]
webhook_url = "{dead}"
"#,
        good.url()
    ));
    env.run_ok(&["run", "--name", "split", "--", "true"]);
    assert_eq!(good.hit_count(), 1);
    let sql = env.sql();
    let (delivered, queued): (String, String) = sql
        .query_row(
            "SELECT
               (SELECT reporter FROM deliveries WHERE state='delivered'),
               (SELECT reporter FROM deliveries WHERE state='queued')",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(delivered, "discord.good");
    assert_eq!(queued, "discord.dead");
    let next: i64 = sql
        .query_row(
            "SELECT next_attempt_ms FROM deliveries WHERE state='queued'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let delta = next - uatu::util::now_ms();
    assert!(
        (40_000..=80_000).contains(&delta),
        "1m ± 20% backoff, got {delta}ms"
    );
}

#[test]
fn slow_endpoint_respects_budgets_and_queues() {
    let server = FakeDiscord::start(vec![Behavior::Hang(Duration::from_secs(8))]);
    let env = TestEnv::new();
    env.write_config(&discord_config(&server.url(), r#"["success"]"#));
    let started = Instant::now();
    let out = env
        .cmd(&["run", "--name", "budgeted", "--", "true"])
        .env("UATU_PER_REPORTER_BUDGET_MS", "500")
        .env("UATU_OVERALL_BUDGET_MS", "1500")
        .output()
        .unwrap();
    let elapsed = started.elapsed();
    assert_eq!(out.status.code(), Some(0));
    assert!(
        elapsed < Duration::from_secs(5),
        "wrapper exit time bounded by the send budget: {elapsed:?}"
    );
    let sql = env.sql();
    let state: String = sql
        .query_row("SELECT state FROM deliveries", [], |r| r.get(0))
        .unwrap();
    assert_eq!(state, "queued", "unfinished delivery enqueued");
}

#[test]
fn http_429_retry_after_overrides_backoff() {
    let server = FakeDiscord::start(vec![Behavior::RateLimited(3600)]);
    let env = TestEnv::new();
    env.write_config(&discord_config(&server.url(), r#"["success"]"#));
    env.run_ok(&["run", "--name", "limited", "--", "true"]);
    let sql = env.sql();
    let (state, next, err): (String, i64, String) = sql
        .query_row(
            "SELECT state, next_attempt_ms, last_error FROM deliveries",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(state, "queued");
    assert!(err.contains("429"), "{err}");
    let delta = next - uatu::util::now_ms();
    assert!(
        delta > 3_500_000,
        "Retry-After (3600s) exceeds the 1m backoff and wins: {delta}ms"
    );
}

#[test]
fn http_429_pathological_retry_after_neither_panics_nor_wraps() {
    for raw in ["nan", "inf", "-5", "1e300", "soon"] {
        let server = FakeDiscord::start(vec![Behavior::RateLimitedRaw(raw)]);
        let env = TestEnv::new();
        env.write_config(&discord_config(&server.url(), r#"["success"]"#));
        // Invariant: the wrapper must still exit with the child's code (0),
        // never a panic's 101.
        let (code, _out, err) = env.run_code(&["run", "--name", "hostile", "--", "true"]);
        assert_eq!(code, 0, "Retry-After {raw:?} altered the exit code: {err}");
        let sql = env.sql();
        let (state, next): (String, i64) = sql
            .query_row("SELECT state, next_attempt_ms FROM deliveries", [], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })
            .unwrap();
        assert_eq!(state, "queued");
        let now = uatu::util::now_ms();
        assert!(
            next > now - 60_000,
            "{raw:?}: next_attempt_ms wrapped: {next}"
        );
        assert!(
            next <= now + 25 * 3_600_000,
            "{raw:?}: next_attempt_ms beyond the 1d clamp (+backoff): {next}"
        );
    }
}

#[test]
fn delayed_retry_is_marked_with_both_timestamps() {
    let server = FakeDiscord::start(vec![Behavior::Status(500), Behavior::Ok]);
    let env = TestEnv::new();
    env.write_config(&discord_config(&server.url(), r#"["success"]"#));
    env.run_ok(&["run", "--name", "delayed", "--", "true"]);
    assert_eq!(server.hit_count(), 1, "first attempt hit the 500");
    let sql = env.sql();
    let state: String = sql
        .query_row("SELECT state FROM deliveries", [], |r| r.get(0))
        .unwrap();
    assert_eq!(state, "queued");
    // Make the retry due now (avoids waiting out the 1m backoff).
    sql.execute(
        "UPDATE deliveries SET next_attempt_ms = next_attempt_ms - 120000",
        [],
    )
    .unwrap();
    drop(sql);
    env.run_ok(&["flush"]);
    assert_eq!(server.hit_count(), 2);
    let desc = server.embed(1)["description"].as_str().unwrap().to_string();
    assert!(desc.contains("DELAYED NOTIFICATION"), "{desc}");
    assert!(
        desc.contains("occurred at") && desc.contains("delivered at"),
        "{desc}"
    );
}

#[test]
fn flush_waits_for_lock_then_does_the_work() {
    let server = FakeDiscord::start(vec![]);
    let env = TestEnv::new();
    env.write_config(&discord_config(&server.url(), r#"["stale", "failure"]"#));
    env.run_ok(&["run", "--", "true"]);
    {
        let sql = env.sql();
        let now = uatu::util::now_ms();
        common::insert_run_row(
            &env,
            "QUEUED0000RUN0000000000001",
            "locked-job",
            "failure",
            now - 5000,
            1,
            1,
            "dead-boot",
        );
        sql
            .execute(
                &format!(
                    "INSERT INTO deliveries (run_id, job_id, event, reporter, state, attempt_count, created_ms, next_attempt_ms)
                     VALUES ('QUEUED0000RUN0000000000001', 'locked-job', 'failure', 'discord.d', 'queued', 0, {now}, {now})"
                ),
                [],
            )
            .unwrap();
    }
    let lock_path = env.state_dir().join("flush.lock");
    let guard = uatu::lock::try_acquire(&lock_path)
        .unwrap()
        .expect("hold lock");
    let releaser = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_secs(1));
        drop(guard);
    });
    let started = Instant::now();
    let (code, _, _) = env.run_code(&["flush"]);
    releaser.join().unwrap();
    assert_eq!(code, 0);
    assert!(
        started.elapsed() >= Duration::from_millis(900),
        "waited for the lock"
    );
    assert!(
        started.elapsed() < Duration::from_secs(9),
        "did not hit the 10s give-up"
    );
    assert_eq!(
        server.hit_count(),
        1,
        "flush delivered after acquiring the lock"
    );
}

/// Run `check` under each way an existing config file can be unusable, then
/// restore `config`.
fn under_unusable_config(env: &TestEnv, config: &str, check: impl Fn()) {
    let path = env.config_path();
    env.write_config(&format!("{config}\npassword = \"sekrit\n"));
    check();
    env.write_config(config);
    std::fs::set_permissions(&path, PermissionsExt::from_mode(0o000)).unwrap();
    // Root reads the file anyway: there is nothing to check then.
    if std::fs::read(&path).is_err() {
        check();
    }
    std::fs::set_permissions(&path, PermissionsExt::from_mode(0o600)).unwrap();
}

/// `flush` and `prune` refuse: state is left alone (`assert_untouched`), exit
/// code 1 and one stderr line naming the file, which is returned.
fn assert_refused(env: &TestEnv, args: &[&str], assert_untouched: impl Fn()) -> String {
    let (code, out, err) = env.run_code(args);
    assert_untouched();
    assert_eq!(code, 1, "{args:?}: {err}");
    assert_eq!(out, "", "{args:?}");
    assert_eq!(err.lines().count(), 1, "{args:?}: {err}");
    assert!(err.starts_with("uatu: error: "), "{args:?}: {err}");
    assert!(
        err.contains(env.config_path().to_str().unwrap()),
        "{args:?}: {err}"
    );
    assert!(!err.contains("sekrit"), "{args:?} quotes the file: {err}");
    err
}

fn age_all_runs_40_days(env: &TestEnv) {
    env.sql()
        .execute("UPDATE runs SET start_ms = start_ms - 3456000000", [])
        .unwrap();
}

fn insert_dead_active_run(env: &TestEnv, run_id: &str) {
    common::insert_run_row(
        env,
        run_id,
        "dead-job",
        "active",
        uatu::util::now_ms() - 60_000,
        0x3ffff0,
        1,
        "dead-boot",
    );
}

#[test]
fn flush_under_an_unusable_config_keeps_queued_alerts() {
    let server = FakeDiscord::start(vec![Behavior::Status(500)]);
    let env = TestEnv::new();
    let config = format!(
        "typo_key = true\n{}",
        discord_config(&server.url(), r#"["failure"]"#)
    );
    env.write_config(&config);
    env.run_code(&["run", "--name", "j", "--", "false"]);
    assert_eq!(server.hit_count(), 1, "first attempt hit the 500");
    let sql = env.sql();
    sql.execute("UPDATE deliveries SET next_attempt_ms = 1", [])
        .unwrap();
    let delivery = || -> (String, i64, Option<i64>) {
        sql.query_row(
            "SELECT state, attempt_count, next_attempt_ms FROM deliveries",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap()
    };

    under_unusable_config(&env, &config, || {
        assert_refused(&env, &["flush"], || {
            assert_eq!(delivery(), ("queued".to_string(), 1, Some(1)));
        });
    });
    assert_eq!(server.hit_count(), 1);

    let out = env.run_ok(&["flush"]);
    assert!(
        out.stderr.is_empty(),
        "flush does not repeat config warnings"
    );
    assert_eq!(server.hit_count(), 2, "delivered after the repair");
    assert_eq!(delivery().0, "delivered");
}

#[test]
fn inspecting_a_dead_run_under_an_unusable_config_keeps_its_stale_alert() {
    const RUN: &str = "STALE0PID11111111111111111";
    for args in [&["history"][..], &["show", RUN], &["status"]] {
        let server = FakeDiscord::start(vec![]);
        let env = TestEnv::new();
        let config = discord_config(&server.url(), r#"["stale"]"#);
        env.write_config(&config);
        env.run_ok(&["run", "--", "true"]); // create schema
        insert_dead_active_run(&env, RUN);
        let sql = env.sql();
        let stale_alerts = || -> i64 {
            sql.query_row(
                "SELECT COUNT(*) FROM deliveries WHERE event='stale'",
                [],
                |r| r.get(0),
            )
            .unwrap()
        };
        let status = || env.db().get_run(RUN).unwrap().unwrap().status.as_str();

        under_unusable_config(&env, &config, || {
            let human = env.run_ok(args);
            assert!(String::from_utf8_lossy(&human.stdout).contains(RUN));
            let json = env.run_ok(&[args, &["--json"]].concat());
            assert_eq!(status(), "active", "{args:?}");
            let shown: serde_json::Value = serde_json::from_slice(&json.stdout).unwrap();
            assert!(shown.to_string().contains(RUN), "{args:?}: {shown}");
            for out in [human, json] {
                let err = String::from_utf8_lossy(&out.stderr);
                assert!(
                    err.contains("stale-run detection is skipped"),
                    "{args:?}: {err}"
                );
            }
        });

        let out = env.run_ok(args);
        assert!(out.stderr.is_empty(), "{args:?} after the repair");
        assert_eq!(status(), "stale", "{args:?}");
        assert_eq!(stale_alerts(), 1, "{args:?}");
        env.run_ok(&["flush"]);
        env.run_ok(&["flush"]);
        assert_eq!(server.hit_count(), 1, "{args:?}: exactly one alert");
        let title = server.embed(0)["title"].as_str().unwrap().to_string();
        assert!(title.starts_with("STALE:"), "{args:?}: {title}");
    }
}

#[test]
fn unusable_config_at_a_missing_path_or_the_default_location_is_not_ignored() {
    const RUN: &str = "STALE0PID11111111111111111";
    let env = TestEnv::new();
    env.run_ok(&["run", "--", "true"]); // create schema
    insert_dead_active_run(&env, RUN);
    let missing = env.dir.path().join("no such dir/uatu.toml");
    let default = env.xdg_config_target();
    std::fs::create_dir_all(default.parent().unwrap()).unwrap();
    std::fs::write(&default, "oops = [").unwrap();

    for (path, flag) in [(&missing, Some(&missing)), (&default, None)] {
        let run = |args: &[&str]| {
            let mut cmd = env.cmd_raw(args);
            cmd.arg("--data-dir").arg(env.state_dir());
            if let Some(path) = flag {
                cmd.arg("--config").arg(path);
            }
            let out = cmd.output().unwrap();
            let status = env.db().get_run(RUN).unwrap().unwrap().status;
            assert_eq!(status.as_str(), "active", "{args:?} with {path:?}");
            (
                out.status.code(),
                String::from_utf8(out.stderr).expect("utf-8 stderr"),
            )
        };
        for args in [&["flush"][..], &["prune"], &["prune", "--dry-run"]] {
            let (code, err) = run(args);
            assert_eq!(code, Some(1), "{args:?} with {path:?}: {err}");
            // The suggested command checks the file that was refused.
            let hint = err.rsplit('`').nth(1).expect("a suggested command");
            let hint = hint.replacen("uatu", common::uatu_bin(), 1);
            let out = std::process::Command::new("sh")
                .args(["-c", &hint])
                .output()
                .unwrap();
            assert_eq!(
                String::from_utf8_lossy(&out.stdout),
                format!("validating {}\n", path.display())
            );
        }
        for args in [&["history"][..], &["show", RUN], &["status"]] {
            let (code, err) = run(args);
            assert_eq!(code, Some(0), "{args:?} with {path:?}: {err}");
            assert!(err.contains("stale-run detection is skipped"), "{err}");
        }
    }
}

#[test]
fn inspection_marks_dead_runs_stale_without_a_config_file() {
    const RUN: &str = "STALE0PID11111111111111111";
    for args in [&["history"][..], &["show", RUN], &["status"]] {
        let env = TestEnv::new();
        env.run_ok(&["run", "--", "true"]); // create schema
        insert_dead_active_run(&env, RUN);
        let out = env.run_ok(args);
        assert!(out.stderr.is_empty(), "{args:?}");
        let status = env.db().get_run(RUN).unwrap().unwrap().status;
        assert_eq!(status.as_str(), "stale", "{args:?}");
    }
}

#[test]
fn config_warnings_are_printed_and_stop_neither_inspection_nor_maintenance() {
    const RUN: &str = "STALE0PID11111111111111111";
    for (config, warning) in [
        ("typo_key = true\n", "typo_key"),
        ("[redaction]\nliterals = [1]\n", "[redaction] is invalid"),
        ("[global]\nkil_grace = 5\n", "kil_grace"),
        ("[log]\nmax_bytes = \"lots\"\n", "[log] is invalid"),
        ("[notify]\nevents = \"stale\"\n", "[notify] is invalid"),
        ("[retention]\nmax_agee = \"90d\"\n", "max_agee"),
    ] {
        for args in [
            &["history"][..],
            &["show", RUN],
            &["status"],
            &["flush"],
            &["prune"],
        ] {
            let env = TestEnv::new();
            env.run_ok(&["run", "--name", "old-job", "--", "true"]);
            let old = env.latest_run()["run_id"].as_str().unwrap().to_string();
            age_all_runs_40_days(&env);
            insert_dead_active_run(&env, RUN);
            env.write_config(config);

            let out = env.run_ok(args);
            let err = String::from_utf8_lossy(&out.stderr);
            if args == ["flush"] {
                assert_eq!(err, "", "{config}");
            } else {
                assert!(err.contains(warning), "{args:?}: {err}");
            }
            let stale = env.db().get_run(RUN).unwrap().unwrap().status.as_str() == "stale";
            assert_eq!(stale, args != ["prune"], "{args:?} with {config}");
            let pruned = env.db().get_run(&old).unwrap().is_none();
            let prunes = args == ["flush"] || args == ["prune"];
            assert_eq!(pruned, prunes, "{args:?} with {config}");
        }
    }
}

#[test]
fn opportunistic_flush_skips_when_locked_no_double_send() {
    let server = FakeDiscord::start(vec![]);
    let env = TestEnv::new();
    env.write_config(&discord_config(&server.url(), r#"["success", "failure"]"#));
    env.run_ok(&["run", "--", "true"]); // bootstrap schema (also delivers #1)
    assert_eq!(server.hit_count(), 1);
    {
        let sql = env.sql();
        let now = uatu::util::now_ms();
        common::insert_run_row(
            &env,
            "QUEUED0000RUN0000000000002",
            "other-job",
            "failure",
            now - 5000,
            1,
            1,
            "dead-boot",
        );
        sql
            .execute(
                &format!(
                    "INSERT INTO deliveries (run_id, job_id, event, reporter, state, attempt_count, created_ms, next_attempt_ms)
                     VALUES ('QUEUED0000RUN0000000000002', 'other-job', 'failure', 'discord.d', 'queued', 0, {now}, {now})"
                ),
                [],
            )
            .unwrap();
    }
    let lock_path = env.state_dir().join("flush.lock");
    let _guard = uatu::lock::try_acquire(&lock_path)
        .unwrap()
        .expect("hold lock");
    env.run_ok(&["run", "--name", "own-event", "--", "true"]);
    assert_eq!(server.hit_count(), 2, "own delivery does not need the lock");
    let sql = env.sql();
    let state: String = sql
        .query_row(
            "SELECT state FROM deliveries WHERE run_id='QUEUED0000RUN0000000000002'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(state, "queued", "opportunistic flush skipped while locked");
}

#[test]
fn orphaned_sending_rows_are_requeued_and_delivered() {
    let server = FakeDiscord::start(vec![]);
    let env = TestEnv::new();
    env.write_config(&discord_config(&server.url(), r#"["failure"]"#));
    env.run_ok(&["run", "--", "true"]);
    {
        let sql = env.sql();
        let now = uatu::util::now_ms();
        common::insert_run_row(
            &env,
            "ORPHAN0000RUN0000000000001",
            "orphan-job",
            "failure",
            now - 5000,
            1,
            1,
            "dead-boot",
        );
        // A `sending` row owned by a dead wrapper (bogus pid/ticks/boot).
        sql
            .execute(
                &format!(
                    "INSERT INTO deliveries (run_id, job_id, event, reporter, state, attempt_count, created_ms, owner_pid, owner_start_ticks, owner_boot_id)
                     VALUES ('ORPHAN0000RUN0000000000001', 'orphan-job', 'failure', 'discord.d', 'sending', 0, {now}, 4194000, 1, 'dead-boot')"
                ),
                [],
            )
            .unwrap();
    }
    env.run_ok(&["flush"]);
    assert_eq!(server.hit_count(), 1, "orphan requeued and delivered");
    let sql = env.sql();
    let state: String = sql
        .query_row(
            "SELECT state FROM deliveries WHERE run_id='ORPHAN0000RUN0000000000001'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(state, "delivered");
}

/// A process with another view of /proc, as in a container, judges a live
/// sender dead. Simulated by doctoring the owner's boot id during the send.
#[test]
fn alert_released_during_its_send_is_not_sent_again() {
    let server = FakeDiscord::start(vec![Behavior::Hang(Duration::from_secs(2))]);
    let env = TestEnv::new();
    env.write_config(&discord_config(&server.url(), r#"["success"]"#));
    let mut run = env.cmd(&["run", "--", "true"]).spawn().unwrap();
    assert!(
        common::wait_until(Duration::from_secs(10), || server.hit_count() == 1),
        "the alert is being sent"
    );
    let sql = env.sql();
    sql.execute("UPDATE deliveries SET owner_boot_id='dead-boot'", [])
        .unwrap();
    env.run_ok(&["history"]);
    let row = || -> (String, i64) {
        sql.query_row("SELECT state, attempt_count FROM deliveries", [], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .unwrap()
    };
    assert_eq!(row(), ("queued".to_string(), 0), "released during the send");

    // The wrapper ends with an opportunistic flush of its own.
    assert!(run.wait().unwrap().success());
    env.run_ok(&["flush"]);
    assert_eq!(server.hit_count(), 1);
    assert_eq!(row(), ("delivered".to_string(), 1));
}

/// `history` requeues orphans without the flush lock. Here it lists two, then
/// stalls in its operational log (a FIFO nobody reads yet) after requeuing the
/// first, while `flush` requeues and delivers the second.
#[test]
fn stalled_inspection_does_not_requeue_what_flush_delivered() {
    let server = FakeDiscord::start(vec![]);
    let env = TestEnv::new();
    let config = discord_config(&server.url(), r#"["failure"]"#);
    env.write_config(&config);
    env.run_ok(&["run", "--", "true"]);
    let sql = env.sql();
    let now = uatu::util::now_ms();
    for run_id in ["ORPHAN0000RUN0000000000001", "ORPHAN0000RUN0000000000002"] {
        common::insert_run_row(&env, run_id, run_id, "failure", now, 1, 1, "dead-boot");
        sql.execute(
            r#"INSERT INTO deliveries (run_id, job_id, event, reporter, state, created_ms,
  owner_pid, owner_start_ticks, owner_boot_id)
VALUES (?1, ?1, 'failure', 'discord.d', 'sending', ?2, 4194000, 1, 'dead-boot')"#,
            rusqlite::params![run_id, now],
        )
        .unwrap();
    }

    let fifo = env.dir.path().join("log.fifo");
    let made = std::process::Command::new("mkfifo").arg(&fifo).status();
    assert!(made.unwrap().success());
    let stalling = env.dir.path().join("stalling.toml");
    std::fs::write(
        &stalling,
        format!("{config}[log]\npath = \"{}\"\n", fifo.display()),
    )
    .unwrap();
    let mut history = env
        .cmd_raw(&["history", "--data-dir"])
        .arg(env.state_dir())
        .arg("--config")
        .arg(&stalling)
        .stdout(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let in_state = |state: &str| -> i64 {
        sql.query_row(
            "SELECT COUNT(*) FROM deliveries WHERE state=?1",
            [state],
            |r| r.get(0),
        )
        .unwrap()
    };
    assert!(
        common::wait_until(Duration::from_secs(10), || in_state("queued") == 1),
        "history requeued the first orphan"
    );

    env.run_ok(&["flush"]);
    assert_eq!(in_state("delivered"), 2);
    assert_eq!(server.hit_count(), 2, "one alert per run");

    // Opened for reading and writing, a FIFO blocks neither side.
    let mut log = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&fifo)
        .unwrap();
    assert!(history.wait().unwrap().success());
    env.run_ok(&["flush"]);
    assert_eq!(server.hit_count(), 2, "no alert is sent twice");
    assert_eq!(in_state("delivered"), 2);

    let mut logged = [0; 4096];
    let len = std::io::Read::read(&mut log, &mut logged).unwrap();
    let logged = String::from_utf8_lossy(&logged[..len]);
    assert_eq!(
        logged.matches("queue_orphan_requeued").count(),
        1,
        "history requeued only the first: {logged}"
    );
}

#[test]
fn reporter_failure_never_changes_child_exit_code() {
    let env = TestEnv::new();
    env.write_config(&discord_config(
        &refused_webhook_url("x"),
        r#"["success", "failure"]"#,
    ));
    let (code, _, _) = env.run_code(&["run", "--", "sh", "-c", "exit 42"]);
    assert_eq!(
        code, 42,
        "notification failure must not alter the exit code"
    );
    let (code, _, _) = env.run_code(&["run", "--", "true"]);
    assert_eq!(code, 0);
}

#[test]
fn notify_test_command() {
    let server = FakeDiscord::start(vec![]);
    let smtp = FakeSmtp::start();
    let env = TestEnv::new();
    env.write_config(&format!(
        r#"
[reporters.discord.d]
webhook_url = "{}"
[reporters.smtp.ops]
host = "127.0.0.1"
port = {}
tls = "none"
from = "uatu@test.local"
recipients = ["ops@test.local"]
"#,
        server.url(),
        smtp.addr.port()
    ));
    let (code, out, _) = env.run_code(&["notify", "test"]);
    assert_eq!(code, 0, "{out}");
    assert!(
        out.contains("discord.d: OK") && out.contains("smtp.ops: OK"),
        "{out}"
    );
    assert_eq!(server.hit_count(), 1);
    let embed = server.embed(0);
    assert!(embed["title"].as_str().unwrap().contains("TEST"), "{embed}");
    assert_eq!(embed["color"], 0x5865F2, "test is blurple");
    assert!(embed["description"].as_str().unwrap().contains("config:"));
    assert!(common::wait_until(Duration::from_secs(2), || smtp
        .message_count()
        == 1));
    assert!(
        smtp.last_message()
            .contains("Subject: [uatu] TEST: smtp.ops on")
    );
    env.run_ok(&["run", "--", "true"]); // ensure db exists
    let sql = env.sql();
    let n: i64 = sql
        .query_row(
            "SELECT COUNT(*) FROM deliveries WHERE event='test'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(n, 0);

    let (code, out, _) = env.run_code(&["notify", "test", "--reporter", "discord.nope"]);
    assert_eq!(code, 1);
    assert!(out.is_empty(), "error goes to stderr: {out}");
}

#[test]
fn notify_test_failing_reporter_exits_nonzero() {
    let dead = refused_webhook_url("x");
    let good = FakeDiscord::start(vec![]);
    let env = TestEnv::new();
    env.write_config(&format!(
        r#"
[reporters.discord.good]
webhook_url = "{}"
[reporters.discord.bad]
webhook_url = "{dead}"
"#,
        good.url()
    ));
    let (code, out, _) = env.run_code(&["notify", "test"]);
    assert_eq!(code, 1, "any failed reporter → nonzero");
    assert!(out.contains("discord.good: OK"), "{out}");
    assert!(out.contains("discord.bad: FAILED"), "{out}");
}

#[test]
fn oplog_is_jsonl_and_trims_preserving_records() {
    let env = TestEnv::new();
    env.write_config("[log]\nmax_bytes = \"2KB\"\n");
    for _ in 0..15 {
        env.run_ok(&["run", "--name", "logger", "--", "true"]);
    }
    let log_path = env.state_dir().join("uatu.jsonl");
    let text = std::fs::read_to_string(&log_path).unwrap();
    assert!(text.len() <= 2000, "head-trimmed under cap: {}", text.len());
    assert!(!text.is_empty());
    for line in text.lines() {
        let v: serde_json::Value =
            serde_json::from_str(line).expect("whole JSONL records survive trimming");
        for key in ["ts", "level", "event", "message"] {
            assert!(v.get(key).is_some(), "structured fields present: {line}");
        }
    }
    assert!(text.contains("run_started") && text.contains("run_finished"));
}

#[test]
fn prune_dry_run_and_real() {
    let env = TestEnv::new();
    env.write_config("[retention]\nmax_age = \"30d\"\nmax_bytes = \"1GB\"\n");
    env.run_ok(&[
        "run",
        "--name",
        "old-job",
        "--",
        "sh",
        "-c",
        "echo old data",
    ]);
    let run_id = env.latest_run()["run_id"].as_str().unwrap().to_string();
    let output_path = env.latest_run()["stdout"]["path"]
        .as_str()
        .unwrap()
        .to_string();
    {
        // Age the run artificially (40 days).
        let sql = env.sql();
        sql.execute(
            &format!("UPDATE runs SET start_ms = start_ms - 3456000000 WHERE run_id = '{run_id}'"),
            [],
        )
        .unwrap();
    }
    let (code, out, _) = env.run_code(&["prune", "--dry-run"]);
    assert_eq!(code, 0);
    assert!(
        out.contains("would prune") && out.contains(&run_id),
        "{out}"
    );
    assert!(
        std::path::Path::new(&output_path).exists(),
        "dry-run deletes nothing"
    );
    assert!(env.db().get_run(&run_id).unwrap().is_some());

    let (code, out, _) = env.run_code(&["prune"]);
    assert_eq!(code, 0);
    assert!(out.contains("pruned: 1 aged runs"), "{out}");
    assert!(
        !std::path::Path::new(&output_path).exists(),
        "output deleted"
    );
    assert!(env.db().get_run(&run_id).unwrap().is_none(), "row deleted");
}

#[test]
fn flush_and_prune_under_an_unusable_config_keep_runs_inside_the_configured_retention() {
    let env = TestEnv::new();
    let config = "[retention]\nmax_age = \"90d\"\n";
    env.write_config(config);
    env.run_ok(&["run", "--name", "old-job", "--", "echo", "old data"]);
    let run = env.latest_run();
    let output_path = run["stdout"]["path"].as_str().unwrap();
    age_all_runs_40_days(&env);
    let assert_kept = || {
        assert_eq!(env.latest_run()["run_id"], run["run_id"]);
        assert_eq!(std::fs::read(output_path).unwrap(), b"old data\n");
    };

    under_unusable_config(&env, config, || {
        for args in [&["flush"][..], &["prune"], &["prune", "--dry-run"]] {
            assert_refused(&env, args, assert_kept);
        }
    });
    for args in [&["flush"][..], &["prune"]] {
        env.run_ok(args);
        assert_kept();
    }
}

#[test]
fn flush_and_prune_under_an_unusable_config_create_no_state() {
    let env = TestEnv::new();
    let configured = env.dir.path().join("configured");
    let config = format!("[global]\ndata_dir = \"{}\"\n", configured.display());
    let default = env.dir.path().join("xdg-state");
    let assert_no_state = || {
        for dir in [&env.state_dir(), &default, &configured] {
            assert!(!dir.exists(), "created {}", dir.display());
        }
    };
    under_unusable_config(&env, &config, || {
        for args in [&["flush"][..], &["prune"], &["prune", "--dry-run"]] {
            assert_refused(&env, args, assert_no_state);
            // Without --data-dir, falling back to the default directory would
            // also be the wrong one.
            let mut cmd = env.cmd_raw(args);
            let out = cmd.arg("--config").arg(env.config_path()).output().unwrap();
            assert_no_state();
            assert_eq!(out.status.code(), Some(1), "{args:?}");
        }
    });
}

/// Invalid values in `[global]` and `[retention]`, and things that are not a
/// table, with what uatu says about each.
const BAD_STATE_TABLES: [(&str, &str); 11] = [
    (
        "[retention]\nmax_age = \"90d\"\nmax_bytes = \"sekrit\"\n",
        "[retention] is invalid: invalid byte size in `max_bytes`",
    ),
    (
        "[retention]\nmax_age = \"90\"\n",
        "[retention] is invalid: invalid duration in `max_age`",
    ),
    (
        "[retention]\nmax_age = 90\n",
        "[retention] is invalid: invalid type: integer, expected a string in `max_age`",
    ),
    (
        "retention = \"sekrit\"\n",
        "[retention] is invalid: invalid type: string, expected struct RetentionCfg",
    ),
    (
        "[[retention]]\nmax_age = \"90d\"\n",
        "[retention] is invalid: ",
    ),
    (
        "[global]\ndata_dir = [\"sekrit\"]\n",
        "[global] is invalid: invalid type: sequence, expected a string in `data_dir`",
    ),
    (
        "[global]\ndata_dir = \"/sekrit\"\nkill_grace = \"sekrit\"\n",
        "[global] is invalid: invalid duration in `kill_grace`",
    ),
    (
        "[global]\ncapture_mode = \"sekrit\"\n",
        "[global] is invalid: invalid capture mode in `capture_mode`",
    ),
    (
        "global = \"sekrit\"\n",
        "[global] is invalid: invalid type: string, expected struct GlobalCfg",
    ),
    (
        "[[global]]\ndata_dir = \"/sekrit\"\n",
        "[global] is invalid: ",
    ),
    // One line, also for two problems.
    (
        "[retention]\nmax_age = 90\n[global]\nhost_name = 7\n",
        "[global] is invalid: invalid type: integer, expected a string in `host_name`",
    ),
];

#[test]
fn flush_and_prune_under_an_invalid_global_or_retention_touch_nothing() {
    let server = FakeDiscord::start(vec![Behavior::Status(500)]);
    let reporting = reporter_config(&server.url(), r#"["failure"]"#);
    let env = TestEnv::new();
    let repaired = format!("[retention]\nmax_age = \"90d\"\n{reporting}");
    env.write_config(&repaired);
    env.run_code(&["run", "--name", "old-job", "--", "false"]);
    assert_eq!(server.hit_count(), 1, "first attempt hit the 500");
    let run = env.latest_run();
    age_all_runs_40_days(&env);
    let sql = env.sql();
    sql.execute("UPDATE deliveries SET next_attempt_ms = 1", [])
        .unwrap();
    let delivery = || -> String {
        sql.query_row("SELECT state FROM deliveries", [], |r| r.get(0))
            .unwrap()
    };
    let old_run_is_kept = || {
        let run_id = run["run_id"].as_str().unwrap();
        env.db().get_run(run_id).unwrap().is_some()
    };

    for (bad, explained) in BAD_STATE_TABLES {
        let fresh = TestEnv::new();
        for env in [&env, &fresh] {
            env.write_config(&format!("{bad}{reporting}"));
        }
        for args in [&["flush"][..], &["prune"], &["prune", "--dry-run"]] {
            let err = assert_refused(&env, args, || {
                assert!(old_run_is_kept(), "{args:?} with {bad}");
                assert_eq!(delivery(), "queued", "{args:?} with {bad}");
            });
            for part in [explained, "nothing was done"] {
                assert!(err.contains(part), "{args:?} with {bad}: {err}");
            }
            assert_refused(&fresh, args, || {
                assert!(!fresh.state_dir().exists(), "{args:?} with {bad}");
            });
        }
    }
    assert_eq!(server.hit_count(), 1);

    env.write_config(&repaired);
    env.run_ok(&["prune"]);
    env.run_ok(&["flush"]);
    assert!(old_run_is_kept());
    assert_eq!(delivery(), "delivered");
    env.write_config(&reporting);
    env.run_ok(&["prune"]);
    assert!(!old_run_is_kept(), "the default retention is 30 days");
}

/// The invalid value takes `data_dir` with it, so the default directory would
/// be the wrong one.
#[test]
fn flush_and_prune_under_an_invalid_global_leave_the_default_state_alone() {
    for with_flag in [true, false] {
        let env = TestEnv::new();
        let configured = env.dir.path().join("configured");
        let default = env.dir.path().join("xdg-state/uatu");
        let config = if with_flag {
            env.config_path()
        } else {
            env.xdg_config_target()
        };
        std::fs::create_dir_all(config.parent().unwrap()).unwrap();
        let exit_codes_with = |line: &str| {
            let data_dir = configured.display();
            let text = format!("[global]\ndata_dir = \"{data_dir}\"\n{line}\n");
            std::fs::write(&config, text).unwrap();
            [&["flush"][..], &["prune"], &["prune", "--dry-run"]].map(|args| {
                let mut cmd = env.cmd_raw(args);
                if with_flag {
                    cmd.arg("--config").arg(&config);
                }
                cmd.output().unwrap().status.code()
            })
        };

        assert_eq!(exit_codes_with("kill_grace = \"soon\""), [Some(1); 3]);
        assert!(!configured.exists() && !default.exists());
        // A key that uatu does not know is no reason to refuse.
        assert_eq!(exit_codes_with("kil_grace = \"soon\""), [Some(0); 3]);
        assert!(configured.exists() && !default.exists());
    }
}

#[test]
fn run_and_inspection_go_on_under_an_invalid_global_or_retention() {
    const RUN: &str = "STALE0PID11111111111111111";
    const WARNING: &str = "] is invalid and was ignored: ";
    for (bad, _) in BAD_STATE_TABLES {
        let server = FakeDiscord::start(vec![]);
        let env = TestEnv::new();
        env.run_ok(&["run", "--name", "old-job", "--", "true"]);
        age_all_runs_40_days(&env);
        insert_dead_active_run(&env, RUN);
        let reporting = reporter_config(&server.url(), r#"["stale"]"#);
        env.write_config(&format!("{bad}{reporting}"));

        for args in [&["history"][..], &["show", RUN], &["status"]] {
            let out = env.run_ok(args);
            let err = String::from_utf8_lossy(&out.stderr);
            assert!(err.contains(WARNING), "{args:?} with {bad}: {err}");
        }
        assert_eq!(server.hit_count(), 0, "the stale alert is queued");

        let job = ["run", "--", "sh", "-c", "echo out; exit 7"];
        let (code, out, err) = env.run_code(&job);
        assert_eq!((code, out.as_str()), (7, "out\n"), "{bad}");
        assert!(err.contains(WARNING), "{bad}: {err}");
        assert_eq!(server.hit_count(), 1, "`run` delivers what is queued");
        let runs = env.history_json().as_array().unwrap().len();
        assert_eq!(runs, 3, "`run` does not prune");
    }
}

#[test]
fn flush_and_prune_work_without_a_config_file() {
    const DEAD: &str = "STALE0PID11111111111111111";
    let env = TestEnv::new();
    for args in [&["flush"][..], &["prune"]] {
        env.run_ok(&["run", "--name", "old-job", "--", "true"]);
        let old = env.latest_run()["run_id"].as_str().unwrap().to_string();
        age_all_runs_40_days(&env);
        if args == ["flush"] {
            insert_dead_active_run(&env, DEAD);
        }
        let out = env.run_ok(args);
        assert!(out.stderr.is_empty(), "{args:?}");
        assert!(env.db().get_run(&old).unwrap().is_none(), "{args:?}");
        if args == ["flush"] {
            let dead = env.db().get_run(DEAD).unwrap().unwrap();
            assert_eq!(dead.status.as_str(), "stale");
        }
    }
}

#[test]
fn delivery_errors_never_store_the_webhook_secret() {
    // reqwest connect errors embed the URL unless stripped/redacted — the
    // token must never reach the database.
    let url = refused_webhook_url("sekrit-token");
    let env = TestEnv::new();
    env.write_config(&discord_config(&url, r#"["success"]"#));
    let (code, _out, _err) = env.run_code(&["run", "--name", "leaky", "--", "true"]);
    assert_eq!(code, 0);
    let sql = env.sql();
    let err: String = sql
        .query_row("SELECT last_error FROM deliveries", [], |r| r.get(0))
        .unwrap();
    assert!(
        !err.contains("sekrit-token"),
        "webhook token persisted in last_error: {err}"
    );
}
