//! Integration tests: run lifecycle — timeout, interruption, capture modes,
//! degradation, stale recovery, schema mismatch.

mod common;

use common::{FakeDiscord, TestEnv};
use std::io::Read;
use std::os::unix::process::ExitStatusExt;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

fn discord_config(url: &str, events: &str) -> String {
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

#[test]
fn timeout_term_then_kill_exit_124() {
    let env = TestEnv::new();
    // Child ignores TERM: KILL must finish it after the grace period.
    let started = Instant::now();
    let (code, _, _) = env.run_code(&[
        "run",
        "--timeout",
        "300ms",
        "--kill-grace",
        "400ms",
        "--",
        "sh",
        "-c",
        "trap '' TERM; sleep 10",
    ]);
    let elapsed = started.elapsed();
    assert_eq!(code, 124, "GNU timeout(1) parity");
    assert!(
        elapsed < Duration::from_secs(5),
        "TERM→grace→KILL, not 10s: {elapsed:?}"
    );
    assert!(
        elapsed >= Duration::from_millis(600),
        "grace was honored: {elapsed:?}"
    );
    let run = env.latest_run();
    assert_eq!(run["status"], "timeout");
    assert_eq!(run["exit_code"], 124);
    assert_eq!(run["timeout_fired"], true);
}

#[test]
fn timeout_with_cooperative_child_is_fast() {
    let env = TestEnv::new();
    let started = Instant::now();
    let (code, _, _) = env.run_code(&["run", "--timeout", "200ms", "--", "sleep", "10"]);
    assert_eq!(code, 124);
    assert!(started.elapsed() < Duration::from_secs(2));
}

#[test]
fn timeout_signals_whole_process_group() {
    let env = TestEnv::new();
    // The direct child spawns a grandchild; killpg must reach it. If only the
    // direct child were signaled, the grandchild would hold the pipe open and
    // we would sit in the drain window.
    let (code, _, _) = env.run_code(&[
        "run",
        "--timeout",
        "300ms",
        "--kill-grace",
        "200ms",
        "--",
        "sh",
        "-c",
        "sleep 10 & sleep 10",
    ]);
    assert_eq!(code, 124);
    let run = env.latest_run();
    assert_eq!(
        run["detached_children"], false,
        "group kill reaped the pipe holders"
    );
}

#[test]
fn interruption_forwards_term_records_and_enqueues_only() {
    let server = FakeDiscord::start(vec![]);
    let env = TestEnv::new();
    env.write_config(&discord_config(&server.url(), r#"["success", "failure"]"#));

    let mut child = common::spawn_sleeper(&env, "10", &["--name", "interruptee"]);
    assert!(common::wait_until(Duration::from_secs(3), || {
        let (_, out, _) = env.run_code(&["status", "--json"]);
        out.contains("interruptee")
    }));
    let started = Instant::now();
    unsafe {
        libc::kill(child.id() as i32, libc::SIGTERM);
    }
    let status = child.wait().unwrap();
    assert!(started.elapsed() < Duration::from_secs(5), "exits promptly");
    // Child died from TERM → 128+15.
    assert_eq!(status.code(), Some(143));

    let run = env.latest_run();
    assert_eq!(run["interrupted_by"], "SIGTERM");
    assert_eq!(run["status"], "failure");
    assert_eq!(run["signal"], 15);

    // Events were enqueued, not sent.
    assert_eq!(server.hit_count(), 0, "no synchronous sends while dying");
    let sql = env.sql();
    let n: i64 = sql
        .query_row(
            "SELECT COUNT(*) FROM deliveries WHERE state='queued' AND event='failure'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(n, 1, "failure event queued for flush");

    env.run_ok(&["flush"]);
    assert_eq!(server.hit_count(), 1);
}

#[test]
fn capped_capture_head_marker_tail() {
    let env = TestEnv::new();
    env.write_config(
        r#"
[global]
capture_head_bytes = "1KB"
capture_tail_bytes = "1KB"
"#,
    );
    // seq 1..1000 ≈ 3.9 KB of output.
    let (code, _, _) = env.run_code(&["run", "--name", "capped", "--", "seq", "1", "1000"]);
    assert_eq!(code, 0);
    let run = env.latest_run();
    let path = run["stdout"]["path"].as_str().unwrap();
    let content = std::fs::read_to_string(path).unwrap();
    assert!(content.starts_with("1\n2\n3\n"), "head preserved");
    assert!(
        content.contains("bytes omitted (capped capture)"),
        "marker present"
    );
    assert!(content.ends_with("999\n1000\n"), "tail preserved");

    let total = run["stdout"]["bytes_total"].as_u64().unwrap();
    let stored = run["stdout"]["bytes_stored"].as_u64().unwrap();
    let omitted = run["stdout"]["bytes_omitted"].as_u64().unwrap();
    assert_eq!(total, 3893, "seq 1 1000 byte count");
    assert_eq!(stored + omitted, total, "accounting adds up");
    assert!((1900..=2000).contains(&stored), "≈head+tail: {stored}");
}

#[test]
fn capture_off_keeps_no_files_but_counts() {
    let env = TestEnv::new();
    env.write_config("[global]\ncapture_mode = \"off\"\n");
    let out = env.cmd(&["run", "--", "echo", "hello"]).output().unwrap();
    assert_eq!(out.stdout, b"hello\n", "passthrough unaffected");
    let run = env.latest_run();
    assert!(run["stdout"]["path"].is_null());
    assert_eq!(run["stdout"]["bytes_stored"], 0);
}

#[test]
fn full_capture_mode_stores_everything() {
    let env = TestEnv::new();
    env.write_config("[global]\ncapture_mode = \"full\"\ncapture_head_bytes = \"1KB\"\ncapture_tail_bytes = \"1KB\"\n");
    env.run_ok(&["run", "--", "seq", "1", "1000"]);
    let run = env.latest_run();
    assert_eq!(run["stdout"]["bytes_stored"], 3893);
    assert_eq!(run["stdout"]["bytes_omitted"], 0);
}

#[test]
fn preflight_low_space_degrades_to_metadata_only() {
    let env = TestEnv::new();
    // An impossible threshold forces the preflight to trip.
    env.write_config("[global]\nmin_free_bytes = \"1000000GB\"\n");
    let (code, out, err) = env.run_code(&["run", "--", "echo", "still-streams"]);
    assert_eq!(code, 0, "job continuity over observability");
    assert_eq!(out, "still-streams\n", "passthrough unaffected");
    assert!(err.contains("min_free_bytes"), "warning expected: {err}");
    let run = env.latest_run();
    assert_eq!(run["status"], "success");
    assert_eq!(run["stdout"]["bytes_stored"], 0, "no capture");
    assert!(
        run["stdout"]["reason"]
            .as_str()
            .unwrap_or("")
            .contains("low free space"),
        "degradation recorded: {run}"
    );
}

#[test]
fn redaction_applies_to_capture_and_argv_but_not_passthrough() {
    let env = TestEnv::new();
    env.write_config(
        r#"
[redaction]
literals = ["hunter2"]
regex = ['''password=[^ ]+''']
"#,
    );
    let out = env
        .cmd(&[
            "run",
            "--name",
            "redact-me",
            "--",
            "sh",
            "-c",
            "echo token hunter2 password=abc",
        ])
        .output()
        .unwrap();
    // Raw passthrough is NOT redacted.
    assert_eq!(out.stdout, b"token hunter2 password=abc\n");
    let run = env.latest_run();
    let content = std::fs::read_to_string(run["stdout"]["path"].as_str().unwrap()).unwrap();
    assert_eq!(content, "token [REDACTED] [REDACTED]\n");
    // Stored argv passes the redaction pipeline too.
    let argv = serde_json::to_string(&run["argv"]).unwrap();
    assert!(!argv.contains("hunter2"), "argv redacted: {argv}");
    assert!(argv.contains("[REDACTED]"));
}

#[test]
fn invalid_redaction_runs_metadata_only_reporters_disabled() {
    let server = FakeDiscord::start(vec![]);
    let env = TestEnv::new();
    env.write_config(&format!(
        r#"
[redaction]
regex = ["[unclosed"]
{}"#,
        discord_config(&server.url(), r#"["success", "failure"]"#)
    ));
    let (code, out, err) = env.run_code(&["run", "--", "echo", "secret-data"]);
    assert_eq!(code, 0, "the job still runs: {err}");
    assert_eq!(out, "secret-data\n", "raw streaming unchanged");
    assert!(err.contains("metadata-only"), "{err}");

    let run = env.latest_run();
    assert_eq!(run["status"], "success");
    assert!(
        run["argv"].is_null(),
        "argv not stored without working redaction"
    );
    assert_eq!(run["stdout"]["bytes_stored"], 0, "no capture persisted");
    assert_eq!(server.hit_count(), 0, "reporters disabled");
    let sql = env.sql();
    let n: i64 = sql
        .query_row("SELECT COUNT(*) FROM deliveries", [], |r| r.get(0))
        .unwrap();
    assert_eq!(n, 0, "nothing queued either");
}

#[test]
fn invalid_toml_still_runs_local_only() {
    let env = TestEnv::new();
    env.write_config("this is { not toml ===");
    let (code, out, err) = env.run_code(&["run", "--", "echo", "ok"]);
    assert_eq!(code, 0);
    assert_eq!(out, "ok\n");
    assert!(
        err.contains("invalid TOML") || err.contains("local-only"),
        "{err}"
    );
    assert_eq!(env.latest_run()["status"], "success");
}

#[test]
fn unknown_config_key_warns_but_reporters_still_work() {
    let server = FakeDiscord::start(vec![]);
    let env = TestEnv::new();
    env.write_config(&format!(
        "{}\n[global]\ntypo_key = true\n",
        discord_config(&server.url(), r#"["success"]"#)
    ));
    let (code, _, err) = env.run_code(&["run", "--", "true"]);
    assert_eq!(code, 0);
    assert!(
        err.contains("typo_key"),
        "runtime warning lands in cron MAILTO: {err}"
    );
    assert_eq!(
        server.hit_count(),
        1,
        "lenient runtime keeps reporting alive"
    );
}

#[test]
fn state_failure_still_runs_child_passthrough() {
    let env = TestEnv::new();
    // Point --data-dir at a FILE: state cannot be prepared.
    let blocker = env.dir.path().join("blocker");
    std::fs::write(&blocker, "x").unwrap();
    let out = std::process::Command::new(common::uatu_bin())
        .args([
            "run",
            "--data-dir",
            blocker.to_str().unwrap(),
            "--",
            "sh",
            "-c",
            "echo through; exit 9",
        ])
        .env("XDG_CONFIG_HOME", env.dir.path().join("none"))
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(9), "exit preserved");
    assert_eq!(out.stdout, b"through\n", "passthrough works");
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("passthrough"), "{err}");
}

#[test]
fn newer_db_schema_degrades_safely() {
    let env = TestEnv::new();
    env.run_ok(&["run", "--", "true"]);
    {
        let sql = env.sql();
        sql.pragma_update(None, "user_version", 99).unwrap();
    }
    let (code, out, err) = env.run_code(&["run", "--", "sh", "-c", "echo alive; exit 5"]);
    assert_eq!(code, 5);
    assert!(out.contains("alive"));
    assert!(err.contains("older than its database"), "{err}");
    // Inspection commands: clear error.
    let (code, _, err) = env.run_code(&["history"]);
    assert_eq!(code, 1);
    assert!(err.contains("older than its database"), "{err}");
}

#[test]
fn stale_detection_pid_reuse_and_reboot() {
    let server = FakeDiscord::start(vec![]);
    let env = TestEnv::new();
    env.write_config(&discord_config(&server.url(), r#"["failure", "stale"]"#));
    env.run_ok(&["run", "--", "true"]); // create schema
    let me = uatu::liveness::current();
    let now = uatu::util::now_ms();
    {
        // R1: nonexistent pid.
        common::insert_run_row(
            &env,
            "STALE0PID11111111111111111",
            "dead-pid",
            "active",
            now - 60_000,
            0x3ffff0,
            1,
            &me.boot_id,
        );
        // R2: pid reuse — OUR live pid but wrong start ticks.
        common::insert_run_row(
            &env,
            "STALE0TICKS111111111111111",
            "pid-reuse",
            "active",
            now - 60_000,
            me.pid as i64,
            me.start_ticks as i64 + 7,
            &me.boot_id,
        );
        // R3: boot id mismatch (reboot) — our pid+ticks, stale boot.
        common::insert_run_row(
            &env,
            "STALE0BOOT1111111111111111",
            "rebooted",
            "active",
            now - 60_000,
            me.pid as i64,
            me.start_ticks as i64,
            "00000000-0000-0000-0000-000000000000",
        );
        // R4: genuinely alive (this test process's identity).
        common::insert_run_row(
            &env,
            "ALIVE000001111111111111111",
            "alive-job",
            "active",
            now - 60_000,
            me.pid as i64,
            me.start_ticks as i64,
            &me.boot_id,
        );
    }

    // `status` reconciles + enqueues, but never touches the network.
    let (_, out, _) = env.run_code(&["status"]);
    assert!(out.contains("STALE"), "{out}");
    assert!(
        out.contains("alive-job"),
        "live wrapper stays active: {out}"
    );
    assert_eq!(server.hit_count(), 0, "inspection commands never deliver");

    let db = env.db();
    let sql = env.sql();
    for (run, expect) in [
        ("STALE0PID11111111111111111", "stale"),
        ("STALE0TICKS111111111111111", "stale"),
        ("STALE0BOOT1111111111111111", "stale"),
        ("ALIVE000001111111111111111", "active"),
    ] {
        let status = db.get_run(run).unwrap().unwrap().status;
        assert_eq!(status.as_str(), expect, "{run}");
    }
    let queued: i64 = sql
        .query_row(
            "SELECT COUNT(*) FROM deliveries WHERE event='stale' AND state='queued'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(queued, 3);
    let stale = db.get_run("STALE0PID11111111111111111").unwrap().unwrap();
    assert!(stale.end_is_detection);

    env.run_ok(&["flush"]);
    assert_eq!(server.hit_count(), 3);
    let embed = server.embed(0);
    assert!(
        embed["title"].as_str().unwrap().starts_with("STALE:"),
        "{embed}"
    );
    assert_eq!(embed["color"], 0x95A5A6, "stale is grey");
}

#[test]
fn long_run_alert_fires_once_mid_run() {
    let server = FakeDiscord::start(vec![]);
    let env = TestEnv::new();
    // Reporter configured but long_run NOT in config events: the CLI flag
    // --expected-duration implies the alert.
    env.write_config(&discord_config(&server.url(), r#"["failure"]"#));
    let started = Instant::now();
    let (code, _, _) = env.run_code(&[
        "run",
        "--name",
        "slowpoke",
        "--expected-duration",
        "300ms",
        "--",
        "sleep",
        "1",
    ]);
    assert_eq!(code, 0);
    assert!(started.elapsed() >= Duration::from_secs(1));
    let run = env.latest_run();
    assert_eq!(run["long_run_fired"], true);
    assert_eq!(run["status"], "success");
    assert!(
        common::wait_until(Duration::from_secs(2), || server.hit_count() >= 1),
        "long_run alert delivered"
    );
    assert_eq!(server.hit_count(), 1, "fires once, success not in events");
    let embed = server.embed(0);
    assert!(
        embed["title"].as_str().unwrap().starts_with("LONG_RUN:"),
        "{embed}"
    );
    // Delivered mid-run, not after: the run took 1s, the alert came at ~300ms.
    let db = env.db();
    let row = &db
        .deliveries_for_run(run["run_id"].as_str().unwrap())
        .unwrap()[0];
    assert_eq!(row.event, "long_run");
    assert_eq!(row.state, uatu::db::DeliveryState::Delivered);
    let delivered = row.delivered_ms.unwrap();
    assert!(
        delivered - row.created_ms < 700,
        "sent at detection time, not run end"
    );
}

#[test]
fn detached_children_noted_and_do_not_block_exit() {
    let env = TestEnv::new();
    let started = Instant::now();
    // Direct child exits immediately; a background grandchild keeps the pipe.
    let (code, _, _) = env.run_code(&["run", "--", "sh", "-c", "sleep 5 & exit 0"]);
    let elapsed = started.elapsed();
    assert_eq!(code, 0);
    assert!(
        elapsed < Duration::from_secs(4),
        "did not wait for the detached child: {elapsed:?}"
    );
    let run = env.latest_run();
    assert_eq!(run["status"], "success");
    assert_eq!(run["detached_children"], true, "noted in metadata");
}

#[test]
fn detached_child_holding_only_one_stream_is_noted() {
    let runs = [
        "sleep 5 2>/dev/null & exit 0",
        "sleep 5 >/dev/null & exit 0",
    ]
    .map(|script| {
        let env = TestEnv::new();
        let child = env
            .cmd(&["run", "--", "sh", "-c", script])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        (script, env, child)
    });
    for (script, env, mut child) in runs {
        assert_eq!(child.wait().unwrap().code(), Some(0), "{script}");
        assert_eq!(env.latest_run()["detached_children"], true, "{script}");
    }
}

/// A config under which a debug build captures about 1 MB/s of short lines, so
/// that passthrough gets far ahead of capture. A rule with `\b` depends on what
/// surrounds a match, so each line has to be searched on its own, however
/// capture groups its input.
fn slow_capture_config(mode: &str) -> String {
    let rules: Vec<String> = (0..4)
        .map(|i| format!("\"\\\\b[a-z]+{i}=[^ ]+\""))
        .collect();
    format!(
        "[global]\nmin_free_bytes = \"0 B\"\ncapture_mode = \"{mode}\"\ncapture_head_bytes = \"1KB\"\ncapture_tail_bytes = \"1KB\"\n[redaction]\nregex = [{}]\n",
        rules.join(", ")
    )
}

/// Read at most `limit` bytes at up to 16 MB/s, which is slower than `yes`
/// writes and so keeps the job's pipe full. The pause is per 64 KiB and not
/// per read, because pipes are much smaller for a user who has many of them.
fn read_slowly(mut reader: impl Read, limit: usize) -> Vec<u8> {
    let mut output = Vec::new();
    while output.len() < limit
        && let Ok(1..) = (&mut reader).take(64 * 1024).read_to_end(&mut output)
    {
        std::thread::sleep(Duration::from_millis(4));
    }
    output
}

#[test]
fn detached_writer_that_never_pauses_does_not_hold_the_run() {
    let mut runs = [("capped", false), ("full", true)].map(|(mode, on_stderr)| {
        let env = TestEnv::new();
        env.write_config(&slow_capture_config(mode));
        let redirect = if on_stderr { "exec >&2; " } else { "" };
        let script = format!("{redirect}seq 1 20000; timeout 20 yes & exit 3");
        let mut cmd = env.cmd(&["run", "--", "sh", "-c", &script]);
        cmd.stdout(Stdio::null()).stderr(Stdio::null());
        let (reader, writer) = std::io::pipe().unwrap();
        if on_stderr {
            cmd.stderr(writer);
        } else {
            cmd.stdout(writer);
        }
        let child = cmd.spawn().unwrap();
        drop(cmd); // holds the test's copy of the write end
        let output = std::thread::spawn(move || read_slowly(reader, usize::MAX));
        (mode, on_stderr, env, child, output)
    });
    // uatu waits about 2.5s; the writer would go on for 20s.
    let all_ended = common::wait_until(Duration::from_secs(10), || {
        runs.iter_mut()
            .all(|(.., child, _)| child.try_wait().unwrap().is_some())
    });
    for (.., child, _) in &mut runs {
        let _ = child.kill(); // only one that is still running
    }
    assert!(all_ended, "a run waited for the detached writer");
    for (mode, on_stderr, env, mut child, output) in runs {
        assert_eq!(child.wait().unwrap().code(), Some(3), "{mode}");
        let output = output.join().unwrap();
        let job: String = (1..=20_000).map(|i| format!("{i}\n")).collect();
        assert!(output.starts_with(job.as_bytes()), "{mode}: job output cut");

        let run = env.latest_run();
        assert_eq!(run["detached_children"], true, "{mode}");
        let meta = &run[if on_stderr { "stderr" } else { "stdout" }];
        let bytes = |field: &str| meta[field].as_u64().unwrap() as usize;
        let (output, after) = output.split_at(bytes("bytes_total"));
        assert_eq!(after.starts_with(b"uatu: "), on_stderr, "{mode}");
        assert_eq!(after.is_empty(), !on_stderr, "{mode}");
        let (stored, omitted) = (bytes("bytes_stored"), bytes("bytes_omitted"));
        assert_eq!(stored + omitted, output.len(), "{mode}: {meta}");
        let reason = meta["reason"].as_str().unwrap();
        assert!(reason.contains("a detached child"), "{mode}: {reason}");

        // What is stored stops before the end, and the reason says how far.
        let file = std::fs::read(meta["path"].as_str().unwrap()).unwrap();
        if mode == "full" {
            assert_eq!(file.len(), stored);
            assert!(output.starts_with(&file));
            let missing = format!("stops {omitted} bytes before the end");
            assert!(reason.ends_with(&missing), "{reason}");
        } else {
            assert_eq!(stored, 2000, "head and tail");
            assert!(output.starts_with(&file[..1000]));
        }
    }
}

#[test]
fn detached_writer_whose_reader_closes_does_not_hold_the_run() {
    let env = TestEnv::new();
    env.write_config(&slow_capture_config("full"));
    let mut cmd = env.cmd(&["run", "--", "sh", "-c", "timeout 20 yes & exit 3"]);
    let (reader, writer) = std::io::pipe().unwrap();
    let mut child = cmd.stdout(writer).stderr(Stdio::null()).spawn().unwrap();
    drop(cmd); // holds the test's copy of the write end
    // About 0.8s: long after the job's exit, but before uatu stops by itself.
    // Capture needs more than 10s for this much.
    read_slowly(reader, 12_000_000);
    let ended = common::wait_until(Duration::from_secs(6), || {
        child.try_wait().unwrap().is_some()
    });
    let _ = child.kill(); // only if it is still running
    assert!(ended, "the run waited for the whole capture backlog");
    assert_eq!(child.wait().unwrap().code(), Some(3));

    let run = env.latest_run();
    let stdout = &run["stdout"];
    let bytes = |field: &str| stdout[field].as_u64().unwrap();
    // One read that the closed reader refused is only in the total.
    let refused = bytes("bytes_total") - bytes("bytes_stored") - bytes("bytes_omitted");
    assert!(refused <= 64 * 1024, "{stdout}");
    let reason = stdout["reason"].as_str().unwrap();
    assert!(reason.contains("a detached child"), "{reason}");
}

#[test]
fn capture_is_complete_unless_a_detached_writer_still_holds_the_stream() {
    // Capture needs about 1.5s for the first and 5s for the others, which is
    // longer than uatu waits for the backlog of a detached writer.
    let runs = [
        ("yes '' | head -c 1000000", "stdout", false),
        // The job's own output, then a child that holds the stream quietly.
        ("yes '' | head -c 3000000; sleep 15 &", "stdout", true),
        ("yes '' | head -c 3000000 >&2; sleep 15 &", "stderr", true),
        // A detached writer that closes the stream in time, while another
        // child holds the other stream.
        (
            "sleep 15 >/dev/null & (sleep 0.3; yes '' | head -c 3000000) 2>/dev/null &",
            "stdout",
            true,
        ),
        (
            "sleep 15 2>/dev/null & (sleep 0.3; yes '' | head -c 3000000 >&2) >/dev/null &",
            "stderr",
            true,
        ),
    ]
    .map(|(script, stream, detached)| {
        let env = TestEnv::new();
        env.write_config(&slow_capture_config("full"));
        let stderr = std::fs::File::create(env.dir.path().join("stderr")).unwrap();
        let child = env
            .cmd(&["run", "--", "sh", "-c", script])
            .stdout(Stdio::null())
            .stderr(stderr)
            .spawn()
            .unwrap();
        (script, stream, detached, env, child)
    });
    for (script, stream, detached, env, mut child) in runs {
        assert_eq!(child.wait().unwrap().code(), Some(0), "{script}");
        let run = env.latest_run();
        assert_eq!(run["detached_children"], detached, "{script}");
        let meta = &run[stream];
        let written = if detached { 3_000_000 } else { 1_000_000 };
        assert_eq!(meta["bytes_total"], written, "{script}");
        assert_eq!(meta["bytes_stored"], written, "{script}");
        assert_eq!(meta["bytes_omitted"], 0, "{script}");
        assert!(meta["reason"].is_null(), "{script}: {meta}");
        let stderr = std::fs::read_to_string(env.dir.path().join("stderr")).unwrap();
        assert_eq!(stderr.trim(), "", "{script}: no warning");
    }
}

#[test]
fn output_within_the_drain_grace_is_still_passed_through() {
    let env = TestEnv::new();
    let script = "(sleep 1; echo late) & exit 0";
    let (code, out, _) = env.run_code(&["run", "--", "sh", "-c", script]);
    assert_eq!((code, out.as_str()), (0, "late\n"));
    assert_eq!(env.latest_run()["detached_children"], false);
}

/// Run `cmd`, close the reader of its stdout (or stderr) after the first line,
/// and return the exit code as a shell reports it (128+N for signal N).
fn exit_after_reader_closes(mut cmd: Command, stderr: bool) -> i32 {
    cmd.stdout(Stdio::null()).stderr(Stdio::null());
    let (mut reader, writer) = std::io::pipe().unwrap();
    if stderr {
        cmd.stderr(writer);
    } else {
        cmd.stdout(writer);
    }
    let mut child = cmd.spawn().unwrap();
    drop(cmd); // holds the test's copy of the write end
    let mut line = [0; 5];
    reader.read_exact(&mut line).unwrap();
    assert_eq!(&line, b"line\n");
    drop(reader);
    let status = child.wait().unwrap();
    status
        .code()
        .unwrap_or_else(|| 128 + status.signal().unwrap())
}

#[test]
fn closed_output_reader_ends_the_job_like_bare_cron_and_is_not_detached() {
    for (script, expected) in [
        ("while :; do echo line; done", 128 + libc::SIGPIPE),
        // SIGPIPE ignored: the job sees EPIPE and picks its own exit code.
        ("trap '' PIPE; while echo line; do :; done; exit 7", 7),
    ] {
        for stderr in [false, true] {
            let script = format!("{}{script}", if stderr { "exec >&2; " } else { "" });
            let mut bare = Command::new("sh");
            bare.args(["-c", &script]);
            let code = exit_after_reader_closes(bare, stderr);
            assert_eq!(code, expected, "bare: {script}");

            let env = TestEnv::new();
            // The timeout only bounds a job that never sees its pipe close.
            let wrapped = env.cmd(&["run", "--timeout", "10s", "--", "sh", "-c", &script]);
            let code = exit_after_reader_closes(wrapped, stderr);
            assert_eq!(code, expected, "wrapped: {script}");
            assert_eq!(env.latest_run()["detached_children"], false, "{script}");
        }
    }
}

#[test]
fn capture_dir_failure_degrades_but_run_succeeds() {
    let env = TestEnv::new();
    // Run once to create the state tree, then make output/ unwritable.
    env.run_ok(&["run", "--", "true"]);
    let output_dir = env.state_dir().join("output");
    let mut perms = std::fs::metadata(&output_dir).unwrap().permissions();
    use std::os::unix::fs::PermissionsExt;
    perms.set_mode(0o500);
    std::fs::set_permissions(&output_dir, perms).unwrap();

    let (code, out, _) = env.run_code(&["run", "--name", "degraded", "--", "echo", "fine"]);
    let mut perms = std::fs::metadata(&output_dir).unwrap().permissions();
    perms.set_mode(0o700);
    std::fs::set_permissions(&output_dir, perms).unwrap();

    assert_eq!(code, 0, "child unaffected by capture failure");
    assert_eq!(out, "fine\n");
    let run = env.latest_run();
    assert_eq!(run["status"], "success");
    assert!(
        run["stdout"]["reason"]
            .as_str()
            .unwrap_or("")
            .contains("output dir"),
        "degradation reason recorded: {run}"
    );
}

#[test]
fn concurrent_wrappers_on_fresh_state_all_succeed() {
    // Top-of-the-hour bursts are the normal case — including the
    // worst variant, many wrappers racing to create + migrate a fresh db.
    let env = TestEnv::new();
    let children: Vec<_> = (0..10)
        .map(|i| {
            let name = format!("burst-{i}");
            env.cmd(&["run", "--name", &name, "--", "true"])
                .stdout(std::process::Stdio::piped())
                .stderr(std::process::Stdio::piped())
                .spawn()
                .unwrap()
        })
        .collect();
    for child in children {
        let out = child.wait_with_output().unwrap();
        assert_eq!(
            out.status.code(),
            Some(0),
            "stderr: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(
            !err.contains("passthrough") && !err.contains("cannot record"),
            "no wrapper silently degraded: {err}"
        );
    }
    let runs = env.history_json();
    assert_eq!(runs.as_array().unwrap().len(), 10, "all 10 runs recorded");
    // WAL + busy_timeout actually in effect.
    let sql = env.sql();
    let mode: String = sql
        .query_row("PRAGMA journal_mode", [], |r| r.get(0))
        .unwrap();
    assert_eq!(mode.to_lowercase(), "wal");
}

#[test]
fn state_files_have_restrictive_modes() {
    use std::os::unix::fs::PermissionsExt;
    let env = TestEnv::new();
    env.run_ok(&["run", "--name", "modes", "--", "echo", "hi"]);
    let mode = |p: &std::path::Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode(&env.state_dir()), 0o700);
    assert_eq!(mode(&env.state_dir().join("output")), 0o700);
    assert_eq!(mode(&env.state_dir().join("uatu.db")), 0o600);
    let run = env.latest_run();
    let stdout_path = std::path::PathBuf::from(run["stdout"]["path"].as_str().unwrap());
    assert_eq!(mode(&stdout_path), 0o600);
    assert_eq!(mode(stdout_path.parent().unwrap()), 0o700);
}
