//! Integration tests: run lifecycle — timeout, interruption, capture modes,
//! degradation, stale recovery, schema mismatch.

mod common;

use common::{FakeDiscord, TestEnv};
use std::io::{Read, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::process::{CommandExt, ExitStatusExt};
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

/// The signals whose action uatu, or the Rust runtime in it, changes.
const CHANGED_SIGNALS: [libc::c_int; 5] = [
    libc::SIGHUP,
    libc::SIGINT,
    libc::SIGTERM,
    libc::SIGPIPE,
    libc::SIGCHLD,
];

/// Launch `cmd` with only the signals in `ignored` ignored, which survives exec.
fn ignore_only(cmd: &mut Command, ignored: &[libc::c_int]) {
    let actions = CHANGED_SIGNALS.map(|sig| {
        let ignore = ignored.contains(&sig);
        (sig, if ignore { libc::SIG_IGN } else { libc::SIG_DFL })
    });
    unsafe {
        cmd.pre_exec(move || {
            for (sig, action) in actions {
                libc::signal(sig, action);
            }
            Ok(())
        });
    }
}

/// Run `cmd` launched with only the signals in `ignored` ignored. A wrapper
/// that cannot see its child exit never returns, so the wait is bounded.
fn output_with_ignored(
    mut cmd: std::process::Command,
    ignored: &[libc::c_int],
) -> std::process::Output {
    ignore_only(&mut cmd, ignored);
    let mut child = cmd
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let exited = common::wait_until(Duration::from_secs(8), || {
        child.try_wait().unwrap().is_some()
    });
    if !exited {
        child.kill().unwrap();
    }
    let out = child.wait_with_output().unwrap();
    assert!(exited, "{cmd:?} did not return: {out:?}");
    out
}

/// A sandbox with a recorded run and one that can only run in passthrough:
/// its state dir is a file, so state cannot be prepared.
fn recorded_and_passthrough() -> [TestEnv; 2] {
    let no_state = TestEnv::new();
    std::fs::write(no_state.state_dir(), "x").unwrap();
    [TestEnv::new(), no_state]
}

#[test]
fn ignored_sigchld_preserves_exit_codes() {
    for passthrough in [false, true] {
        let env = TestEnv::new();
        if passthrough {
            // A state dir that is a file: state cannot be prepared.
            std::fs::write(env.state_dir(), "x").unwrap();
        }
        for (args, expect) in [
            (&["--", "true"][..], 0),
            (&["--", "sh", "-c", "exit 7"], 7),
            (&["--shell", "--", "exit 7"], 7),
            (&["--", "sh", "-c", "kill -KILL $$"], 137),
            (&["--timeout", "1m", "--", "sh", "-c", "exit 7"], 7),
            // Returns within the bound only if the end of the child is seen:
            // the default grace before KILL is 30s.
            (&["--timeout", "200ms", "--", "sleep", "60"], 124),
            (&["--", "/nonexistent/command"], 127),
            // An overridden PATH makes std fork, and then reap the failed
            // child itself.
            (&["--env", "PATH=/nonexistent", "--", "command"], 127),
        ] {
            let args = [&["run"], args].concat();
            let out = output_with_ignored(env.cmd(&args), &[libc::SIGCHLD]);
            let err = String::from_utf8_lossy(&out.stderr);
            assert_eq!(out.status.code(), Some(expect), "{args:?}: {err}");
            assert_eq!(err.contains("running passthrough"), passthrough, "{err}");
            assert!(!err.contains("waitpid failed"), "{args:?}: {err}");
        }
    }
}

#[test]
fn child_inherits_the_signal_actions_of_the_launcher() {
    const PRINT: &str = "grep -E ^Sig(Blk|Ign|Cgt) /proc/self/status";
    let bare = |ignored: &[libc::c_int]| {
        let mut args = PRINT.split(' ');
        let mut cmd = std::process::Command::new(args.next().unwrap());
        cmd.args(args);
        let out = output_with_ignored(cmd, ignored);
        String::from_utf8(out.stdout).unwrap()
    };
    let direct: Vec<&str> = PRINT.split(' ').collect();
    let path = format!("PATH={}", std::env::var("PATH").unwrap());
    let envs = recorded_and_passthrough();

    let mut cases: Vec<Vec<libc::c_int>> = CHANGED_SIGNALS.iter().map(|&sig| vec![sig]).collect();
    cases.push(vec![]);
    cases.push(CHANGED_SIGNALS.to_vec());
    for ignored in cases {
        let expect = bare(&ignored);
        let line = expect.lines().find(|l| l.starts_with("SigIgn:")).unwrap();
        let mask = u64::from_str_radix(line["SigIgn:".len()..].trim(), 16).unwrap();
        for sig in CHANGED_SIGNALS {
            let bit = mask & (1 << (sig - 1)) != 0;
            assert_eq!(bit, ignored.contains(&sig), "bare: {sig} in {ignored:?}");
        }
        for env in &envs {
            for args in [
                [&["run", "--"], &direct[..]].concat(),
                // An overridden PATH makes std fork, with or without a hook.
                [&["run", "--env", &path, "--"], &direct[..]].concat(),
                // The shell is bash, because dash resets SIGCHLD for its own
                // children.
                vec![
                    "run",
                    "--shell",
                    "--",
                    "grep -E '^Sig(Blk|Ign|Cgt)' /proc/self/status",
                ],
            ] {
                let mut cmd = env.cmd(&args);
                cmd.env("SHELL", "bash");
                let out = output_with_ignored(cmd, &ignored);
                let got = String::from_utf8(out.stdout).unwrap();
                assert_eq!(got, expect, "{args:?}, ignored: {ignored:?}");
            }
        }
    }
}

#[test]
fn signal_ignored_at_start_does_not_end_the_run() {
    use libc::{SIGHUP, SIGINT, SIGTERM};
    for env in recorded_and_passthrough() {
        for sent in [SIGHUP, SIGINT, SIGTERM] {
            // Another ignored signal must not protect the run from this one.
            let other = if sent == SIGHUP { SIGINT } else { SIGHUP };
            for (ignored, sleep, expect) in [(sent, "0.4", 7), (other, "30", 128 + SIGTERM)] {
                // Ends in 7, unless the wrapper reacts and TERMs the job.
                let script = format!("kill -{sent} $PPID; sleep {sleep}; exit 7");
                let args = ["run", "--", "sh", "-c", &script];
                let out = output_with_ignored(env.cmd(&args), &[ignored]);
                let context = format!("sent {sent}, ignored {ignored:?}: {out:?}");
                assert_eq!(out.status.code(), Some(expect), "{context}");
            }
        }
    }
}

/// Make socketpair(2) fail with `errno` in `cmd`, as a sandbox can.
fn deny_socketpair(cmd: &mut std::process::Command, errno: libc::c_int) {
    use std::os::unix::process::CommandExt;
    unsafe {
        // The first word of the filter's input is the system call number.
        let filter = [
            libc::BPF_STMT((libc::BPF_LD | libc::BPF_W | libc::BPF_ABS) as u16, 0),
            libc::BPF_JUMP(
                (libc::BPF_JMP | libc::BPF_JEQ | libc::BPF_K) as u16,
                libc::SYS_socketpair as u32,
                0,
                1,
            ),
            libc::BPF_STMT(
                (libc::BPF_RET | libc::BPF_K) as u16,
                libc::SECCOMP_RET_ERRNO | errno as u32,
            ),
            libc::BPF_STMT(
                (libc::BPF_RET | libc::BPF_K) as u16,
                libc::SECCOMP_RET_ALLOW,
            ),
        ];
        cmd.pre_exec(move || {
            let program = libc::sock_fprog {
                len: filter.len() as u16,
                filter: filter.as_ptr().cast_mut(),
            };
            if libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) != 0
                || libc::prctl(libc::PR_SET_SECCOMP, libc::SECCOMP_MODE_FILTER, &program) != 0
            {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
}

/// Warned after the job was started without the hook that restores the signals.
const LOST: &str = "cannot pass an ignored SIGCHLD or SIGPIPE on to the job";

#[test]
fn job_starts_where_ignored_signals_cannot_be_passed_on() {
    for env in recorded_and_passthrough() {
        let not_executable = env.dir.path().join("not-executable");
        std::fs::write(&not_executable, "").unwrap();
        for (args, expect) in [
            (&["run", "--", "sh", "-c", "echo ran; exit 7"][..], 7),
            (&["run", "--shell", "--", "echo ran; exit 7"], 7),
            (&["run", "--", "/nonexistent/command"], 127),
            (&["run", "--", not_executable.to_str().unwrap()], 126),
        ] {
            let start_error = |err: &str| {
                let line = err.lines().find(|l| l.contains("cannot start command"));
                line.map(str::to_string)
            };
            let normal = output_with_ignored(env.cmd(args), &[]);
            let normal_err = String::from_utf8_lossy(&normal.stderr);
            // An ignored SIGHUP is inherited without a hook, so nothing is lost.
            // EACCES is also what a command that is not executable gives.
            for (sig, errno, lost) in [
                (libc::SIGCHLD, libc::EACCES, true),
                (libc::SIGPIPE, libc::EACCES, true),
                (libc::SIGPIPE, libc::ENOSYS, true),
                (libc::SIGHUP, libc::EACCES, false),
            ] {
                let mut denied = env.cmd(args);
                deny_socketpair(&mut denied, errno);
                let out = output_with_ignored(denied, &[sig]);
                let err = String::from_utf8_lossy(&out.stderr);
                let context = format!("{args:?}, {sig}, errno {errno}: {err}");
                assert_eq!(out.status.code(), Some(expect), "{context}");
                assert_eq!(out.stdout, normal.stdout, "ran once: {context}");
                assert_eq!(start_error(&err), start_error(&normal_err), "{context}");
                assert_eq!(err.contains(LOST), lost && expect == 7, "{context}");
            }
        }
    }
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
fn killed_child_is_logged_without_an_exit_code() {
    let env = TestEnv::new();
    let (code, _, _) = env.run_code(&["run", "--", "sh", "-c", "kill -9 $$"]);
    assert_eq!(code, 137);
    let oplog = std::fs::read_to_string(env.state_dir().join("uatu.jsonl")).unwrap();
    let finished: serde_json::Value = oplog
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .find(|entry: &serde_json::Value| entry["event"] == "run_finished")
        .unwrap();
    assert_eq!(finished["status"], "failure");
    assert_eq!(finished.get("exit_code"), Some(&serde_json::Value::Null));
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
fn a_write_cut_short_counts_exactly_what_reached_the_file() {
    use std::os::unix::process::CommandExt;
    // The limit is in the middle of a line, and the job's pipe is not affected.
    const LIMIT: u64 = 1 << 20;
    let env = TestEnv::new();
    env.write_config("[global]\ncapture_mode = \"full\"\n");
    let mut cmd = env.cmd(&["run", "--", "seq", "1", "200000"]);
    unsafe {
        cmd.pre_exec(|| {
            let limit = libc::rlimit {
                rlim_cur: LIMIT,
                rlim_max: LIMIT,
            };
            libc::signal(libc::SIGXFSZ, libc::SIG_IGN);
            libc::setrlimit(libc::RLIMIT_FSIZE, &limit);
            Ok(())
        });
    }
    let out = cmd.output().unwrap();
    assert_eq!(out.status.code(), Some(0));
    let run = env.latest_run();
    let stdout = &run["stdout"];
    let content = std::fs::read(stdout["path"].as_str().unwrap()).unwrap();
    assert_eq!(content.len() as u64, LIMIT);
    assert!(out.stdout.starts_with(&content));
    assert_eq!(stdout["bytes_stored"], LIMIT);
    assert_eq!(stdout["bytes_omitted"], out.stdout.len() as u64 - LIMIT);
    let reason = stdout["reason"].as_str().unwrap();
    assert!(reason.starts_with("capture write error: "), "{reason}");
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
fn long_run_with_invalid_redaction_is_marked_but_alerts_nothing() {
    let server = FakeDiscord::start(vec![]);
    let env = TestEnv::new();
    env.write_config(&format!(
        "[redaction]\nregex = [\"[unclosed\"]\n{}",
        discord_config(&server.url(), r#"["long_run"]"#)
    ));
    let args = ["run", "--expected-duration", "50ms", "--", "sleep", "0.5"];
    assert_eq!(env.run_code(&args).0, 0);
    assert_eq!(env.latest_run()["long_run_fired"], true);
    let deliveries: i64 = env
        .sql()
        .query_row("SELECT COUNT(*) FROM deliveries", [], |r| r.get(0))
        .unwrap();
    assert_eq!(deliveries, 0);
    assert_eq!(server.hit_count(), 0);
}

#[test]
fn invalid_toml_still_runs_metadata_only() {
    let env = TestEnv::new();
    env.write_config("this is { not toml ===");
    let (code, out, err) = env.run_code(&["run", "--", "echo", "ok"]);
    assert_eq!(code, 0);
    assert_eq!(out, "ok\n");
    assert!(
        err.contains("invalid TOML") && err.contains("metadata-only"),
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

/// Another process can see a live wrapper as dead, for example from a
/// container that shares the state dir but not /proc.
#[test]
fn result_after_a_premature_stale_mark_replaces_it() {
    let env = TestEnv::new();
    let gate = env.dir.path().join("gate");
    let wait_for_gate = format!("while [ ! -e '{}' ]; do sleep 0.05; done", gate.display());
    let mut wrapper = env
        .cmd(&["run", "--name", "shared", "--", "sh", "-c", &wait_for_gate])
        .spawn()
        .unwrap();
    assert!(common::wait_until(Duration::from_secs(5), || {
        env.state_dir().join("uatu.db").exists()
            && env
                .sql()
                .execute(
                    "UPDATE runs SET wrapper_pid=99999999 WHERE child_pid IS NOT NULL",
                    [],
                )
                .is_ok_and(|rows| rows == 1)
    }));
    let stale = env.latest_run();
    assert_eq!(stale["status"], "stale");
    assert_eq!(stale["end_is_detection_time"], true);

    std::fs::write(&gate, "").unwrap();
    assert_eq!(wrapper.wait().unwrap().code(), Some(0));
    let run = env.latest_run();
    assert_eq!(run["status"], "success");
    assert_eq!(run["exit_code"], 0);
    assert_eq!(run["end_is_detection_time"], false);
    let shown = env
        .run_ok(&["show", run["run_id"].as_str().unwrap()])
        .stdout;
    let shown = String::from_utf8(shown).unwrap();
    assert!(!shown.contains("detection time"), "{shown}");
    assert!(!shown.contains("duration:   -"), "{shown}");
}

#[test]
fn run_without_a_recorded_result_keeps_its_exit_code_and_alerts_nothing() {
    for (trigger, warning) in [
        (
            "BEFORE INSERT ON runs BEGIN SELECT RAISE(ABORT, 'refused'); END",
            "cannot record run start: refused",
        ),
        (
            "BEFORE UPDATE OF status ON runs BEGIN SELECT RAISE(ABORT, 'refused'); END",
            "cannot record run result: refused",
        ),
        (
            "AFTER UPDATE OF child_pid ON runs BEGIN DELETE FROM runs; END",
            "cannot record run result: its row is gone",
        ),
    ] {
        let server = FakeDiscord::start(vec![]);
        let env = TestEnv::new();
        env.write_config(&discord_config(&server.url(), r#"["failure"]"#));
        std::fs::create_dir(env.state_dir()).unwrap();
        env.db();
        env.sql()
            .execute_batch(&format!("CREATE TRIGGER fault {trigger}"))
            .unwrap();

        let (code, out, err) = env.run_code(&["run", "--", "sh", "-c", "echo hi; exit 37"]);
        assert_eq!((code, out.as_str()), (37, "hi\n"), "{trigger}");
        assert!(err.contains(warning), "{err}");
        assert_eq!(err.matches("cannot record").count(), 1, "{err}");
        let deliveries: i64 = env
            .sql()
            .query_row("SELECT COUNT(*) FROM deliveries", [], |r| r.get(0))
            .unwrap();
        assert_eq!(deliveries, 0, "{trigger}");
        assert_eq!(server.hit_count(), 0, "{trigger}");
    }
}

#[test]
fn long_run_of_an_unrecorded_run_alerts_nothing() {
    let server = FakeDiscord::start(vec![]);
    let env = TestEnv::new();
    env.write_config(&discord_config(&server.url(), r#"["long_run"]"#));
    std::fs::create_dir(env.state_dir()).unwrap();
    env.db();
    env.sql()
        .execute_batch(
            "CREATE TRIGGER fault BEFORE INSERT ON runs BEGIN SELECT RAISE(ABORT, 'refused'); END",
        )
        .unwrap();
    let args = ["run", "--expected-duration", "50ms", "--", "sleep", "0.5"];
    assert_eq!(env.run_code(&args).0, 0);
    let oplog = std::fs::read_to_string(env.state_dir().join("uatu.jsonl")).unwrap();
    assert!(oplog.contains("long_run_detected"), "{oplog}");
    let deliveries: i64 = env
        .sql()
        .query_row("SELECT COUNT(*) FROM deliveries", [], |r| r.get(0))
        .unwrap();
    assert_eq!(deliveries, 0);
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
    let deliveries = db
        .deliveries_for_run(run["run_id"].as_str().unwrap())
        .unwrap();
    assert_eq!(deliveries.len(), 1, "not queued again after the child");
    let row = &deliveries[0];
    assert_eq!(row.event, "long_run");
    assert_eq!(row.state, uatu::db::DeliveryState::Delivered);
    let delivered = row.delivered_ms.unwrap();
    assert!(
        delivered - row.created_ms < 700,
        "sent at detection time, not run end"
    );
}

#[test]
fn long_run_alert_does_not_fire_before_the_expected_duration() {
    let server = FakeDiscord::start(vec![]);
    let env = TestEnv::new();
    env.write_config(&discord_config(&server.url(), r#"["long_run"]"#));
    let args = ["run", "--expected-duration", "1m", "--", "sleep", "0.2"];
    assert_eq!(env.run_code(&args).0, 0);
    let run = env.latest_run();
    assert_eq!(run["long_run_fired"], false);
    let run_id = run["run_id"].as_str().unwrap();
    assert!(env.db().deliveries_for_run(run_id).unwrap().is_empty());
}

#[test]
fn timeout_wins_over_a_long_run_alert_due_at_the_same_time() {
    let env = TestEnv::new();
    // Both are due by the first poll, 50ms after the start.
    let (code, _, _) = env.run_code(&[
        "run",
        "--timeout",
        "1ms",
        "--expected-duration",
        "1ms",
        "--",
        "sleep",
        "10",
    ]);
    assert_eq!(code, 124);
    let run = env.latest_run();
    assert_eq!(run["status"], "timeout");
    assert_eq!(run["long_run_fired"], false);
}

#[test]
fn long_run_without_a_reporter_marks_the_run_and_still_sends_its_result() {
    let server = FakeDiscord::start(vec![]);
    let env = TestEnv::new();
    let mut config = discord_config(&server.url(), r#"["failure"]"#);
    config.push_str("events = [\"failure\"]\n");
    env.write_config(&config);
    let (code, _, _) = env.run_code(&[
        "run",
        "--expected-duration",
        "50ms",
        "--",
        "sh",
        "-c",
        "sleep 0.4; exit 3",
    ]);
    assert_eq!(code, 3);
    let run = env.latest_run();
    assert_eq!(run["long_run_fired"], true);
    let deliveries = env
        .db()
        .deliveries_for_run(run["run_id"].as_str().unwrap())
        .unwrap();
    assert_eq!(deliveries.len(), 1);
    assert_eq!(deliveries[0].event, "failure");
    assert_eq!(deliveries[0].state, uatu::db::DeliveryState::Delivered);
    let oplog = std::fs::read_to_string(env.state_dir().join("uatu.jsonl")).unwrap();
    assert_eq!(oplog.matches("long_run_detected").count(), 1, "{oplog}");
}

#[test]
fn unfinished_long_run_sender_does_not_delay_the_exit() {
    let server = FakeDiscord::start(vec![common::Behavior::Hang(Duration::from_secs(8))]);
    let env = TestEnv::new();
    env.write_config(&discord_config(&server.url(), r#"["long_run"]"#));
    let started = Instant::now();
    let args = ["run", "--expected-duration", "50ms", "--", "sleep", "0.5"];
    assert_eq!(env.run_code(&args).0, 0);
    let elapsed = started.elapsed();
    assert!(elapsed < Duration::from_secs(4), "{elapsed:?}");
    let run = env.sql().query_row(
        "SELECT r.long_run_fired, d.event, d.state FROM runs r JOIN deliveries d USING (run_id)",
        [],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    );
    let run: (bool, String, String) = run.unwrap();
    assert_eq!(run, (true, "long_run".into(), "sending".into()));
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

/// A config under which uatu captures about 1 MB/s of short lines, so that
/// passthrough gets far ahead of capture. An optimized build needs more rules. A rule with `\b` depends on what
/// surrounds a match, so each line has to be searched on its own, however
/// capture groups its input.
fn slow_capture_config(mode: &str) -> String {
    let count = if common::uatu_is_optimized() { 130 } else { 4 };
    let rules: Vec<String> = (0..count)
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
    assert_eq!(run["detached_children"], true);
    let stdout = &run["stdout"];
    let bytes = |field: &str| stdout[field].as_u64().unwrap();
    let accounted = bytes("bytes_stored") + bytes("bytes_omitted");
    assert_eq!(bytes("bytes_total"), accounted, "{stdout}");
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

/// Run `cmd` with its stdout (or stderr) on a pipe, close the reader after the
/// first line, and return the `shell_code`.
fn exit_after_reader_closes(cmd: Command, stderr: bool) -> i32 {
    let (reader, writer) = std::io::pipe().unwrap();
    exit_after_closing(reader, writer.into(), cmd, stderr)
}

fn exit_after_closing(
    mut reader: impl Read,
    writer: OwnedFd,
    mut cmd: Command,
    stderr: bool,
) -> i32 {
    cmd.stdout(Stdio::null()).stderr(Stdio::null());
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
    shell_code(child.wait().unwrap())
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

/// The exit code as a shell reports it (128+N for signal N).
fn shell_code(status: std::process::ExitStatus) -> i32 {
    status
        .code()
        .unwrap_or_else(|| 128 + status.signal().unwrap())
}

/// Wait until poll reports `event` for `fd`.
fn wait_for_event(fd: &impl AsRawFd, event: i16) {
    let mut poll = libc::pollfd {
        fd: fd.as_raw_fd(),
        events: 0,
        revents: 0,
    };
    while poll.revents & event == 0 {
        assert!(unsafe { libc::poll(&mut poll, 1, 10) } >= 0);
    }
}

/// Two connected sockets. A write to one whose peer is closed only returns an
/// error, without SIGPIPE.
fn seqpacket_pair() -> (std::fs::File, OwnedFd) {
    let mut fds = [0; 2];
    let kind = libc::SOCK_SEQPACKET | libc::SOCK_CLOEXEC;
    let made = unsafe { libc::socketpair(libc::AF_UNIX, kind, 0, fds.as_mut_ptr()) };
    assert_eq!(made, 0);
    let [reader, writer] = fds.map(|fd| unsafe { OwnedFd::from_raw_fd(fd) });
    (reader.into(), writer)
}

fn pipe_without_reader() -> std::io::PipeWriter {
    let (_, writer) = std::io::pipe().unwrap();
    // The fork of another test can hold a copy of the reader until its exec.
    wait_for_event(&writer, libc::POLLERR);
    writer
}

#[test]
fn job_without_an_output_reader_fails_at_its_first_write_like_bare_cron() {
    for (script, expected) in [
        ("echo x; exit 5", 128 + libc::SIGPIPE),
        ("trap '' PIPE; echo x || exit 7; exit 5", 7),
        // Nothing written, nothing noticed.
        ("exit 5", 5),
    ] {
        for stderr in [false, true] {
            let script = format!("{}{script}", if stderr { "exec >&2; " } else { "" });
            let env = TestEnv::new();
            let mut bare = Command::new("sh");
            bare.args(["-c", &script]);
            let wrapped = env.cmd(&["run", "--", "sh", "-c", &script]);
            for mut cmd in [bare, wrapped] {
                cmd.stdout(Stdio::null()).stderr(Stdio::null());
                if stderr {
                    cmd.stderr(pipe_without_reader());
                } else {
                    cmd.stdout(pipe_without_reader());
                }
                assert_eq!(shell_code(cmd.status().unwrap()), expected, "{cmd:?}");
            }
            assert_eq!(env.latest_run()["detached_children"], false, "{script}");
        }
    }
}

#[test]
fn second_attempt_to_start_the_job_sets_up_the_same_output() {
    let env = TestEnv::new();
    let retried = |args: &[&str], stdout: Stdio| {
        let mut cmd = env.cmd(args);
        ignore_only(&mut cmd, &[libc::SIGCHLD]);
        deny_socketpair(&mut cmd, libc::EACCES);
        let out = cmd.stdout(stdout).stderr(Stdio::piped()).output().unwrap();
        let err = String::from_utf8(out.stderr).unwrap();
        assert!(err.contains(LOST), "{err}");
        (shell_code(out.status), out.stdout, err)
    };

    let (code, stdout, _) = retried(&["run", "--shell", "--", "echo x; exit 5"], Stdio::piped());
    assert_eq!((code, &stdout[..]), (5, &b"x\n"[..]));
    assert_eq!(env.latest_run()["stdout"]["bytes_total"], 2, "captured");

    // The exit code alone could be right by chance: uatu ends a pipe of its own
    // soon after the start too. So the job names the pipe that it writes to.
    let writer = pipe_without_reader();
    let link = format!("/proc/self/fd/{}", writer.as_raw_fd());
    let pipe = std::fs::read_link(link).unwrap();
    let script = "pipe=$(readlink /proc/$$/fd/1); echo $pipe >&2; echo x; exit 5";
    let (code, _, err) = retried(&["run", "--shell", "--", script], writer.into());
    assert_eq!(code, 128 + libc::SIGPIPE, "{err}");
    assert!(err.contains(pipe.to_str().unwrap()), "not {pipe:?}: {err}");
    assert_eq!(env.latest_run()["stdout"]["bytes_total"], 0);
}

/// uatu's warning about lost output, as the only line on its stderr.
/// `error` is the end of the message, for errors that each libc words its own way.
fn assert_one_loss(env: &TestEnv, stderr: &[u8], bytes: &str, stream: &str, error: &str) {
    let stderr = String::from_utf8_lossy(stderr);
    let start = format!("uatu: warning: {bytes} bytes of the job's {stream} were lost: ");
    let reported = stderr.strip_prefix(&start).expect(&stderr);
    assert!(reported.ends_with(&format!("{error}\n")), "{stderr}");
    assert_eq!(stderr.lines().count(), 1, "{stderr}");
    let log = std::fs::read_to_string(env.state_dir().join("uatu.jsonl")).unwrap();
    assert_eq!(log.matches("passthrough_degraded").count(), 1, "{log}");
}

#[test]
fn output_lost_on_a_full_disk_is_reported_and_a_job_that_goes_on_is_ended() {
    const FULL: &str = "No space left on device (os error 28)";
    let run = |script: &str| {
        let env = TestEnv::new();
        env.write_config("[global]\nmin_free_bytes = \"0 B\"\ncapture_mode = \"off\"\n");
        let out = env
            .cmd(&["run", "--timeout", "5s", "--", "sh", "-c", script])
            .stdout(std::fs::File::create("/dev/full").unwrap())
            .stderr(Stdio::piped())
            .output()
            .unwrap();
        (env, out)
    };
    // Its last write is lost: only the warning can tell.
    let (env, out) = run("echo x; exit 5");
    assert_eq!(out.status.code(), Some(5));
    assert_one_loss(&env, &out.stderr, "2", "stdout", FULL);
    // It never looks at write errors, or never stops writing.
    for script in ["yes", "while :; do echo x; done"] {
        let (env, out) = run(script);
        assert_eq!(out.status.code(), Some(128 + libc::SIGPIPE), "{script}");
        assert_eq!(env.latest_run()["status"], "failure", "{script}");
        let stderr = String::from_utf8(out.stderr).unwrap();
        assert!(
            stderr.ends_with(&format!("were lost: {FULL}\n")),
            "{stderr}"
        );
    }
}

#[test]
fn output_lost_on_stderr_is_reported() {
    // A datagram socket refuses what does not fit into its buffer, but takes
    // the warning.
    let (receiver, stderr) = std::os::unix::net::UnixDatagram::pair().unwrap();
    let small: libc::c_int = 1;
    let set = unsafe {
        libc::setsockopt(
            stderr.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_SNDBUF,
            (&raw const small).cast(),
            size_of_val(&small) as u32,
        )
    };
    assert_eq!(set, 0);
    let env = TestEnv::new();
    // One write, unlike with head.
    let script = "dd if=/dev/zero bs=5000 count=1 status=none >&2; exit 5";
    let mut cmd = env.cmd(&["run", "--", "sh", "-c", script]);
    let mut child = cmd.stderr(OwnedFd::from(stderr)).spawn().unwrap();
    // Read along: the small buffer would block uatu.
    let limit = Some(Duration::from_secs(10));
    receiver.set_read_timeout(limit).unwrap();
    let mut output = Vec::new();
    let mut buf = [0; 5000];
    while !output.ends_with(b"\n")
        && let Ok(n) = receiver.recv(&mut buf)
    {
        output.extend_from_slice(&buf[..n]);
    }
    let _ = receiver.shutdown(std::net::Shutdown::Both); // never blocks uatu
    assert_eq!(child.wait().unwrap().code(), Some(5));
    assert_one_loss(&env, &output, "5000", "stderr", "(os error 90)");
}

#[test]
fn stream_that_may_come_back_or_only_returns_errors_is_still_captured() {
    let fifo_env = TestEnv::new();
    let path = fifo_env.dir.path().join("fifo");
    assert!(
        Command::new("mkfifo")
            .arg(&path)
            .status()
            .unwrap()
            .success()
    );
    let mut both_ends = std::fs::OpenOptions::new();
    let both_ends = both_ends.read(true).write(true).open(&path).unwrap();
    let named_pipe = std::fs::OpenOptions::new().write(true).open(&path);
    let named_pipe = OwnedFd::from(named_pipe.unwrap());
    drop(both_ends);

    // Not openpty: its descriptors would leak into the children of other tests.
    let mut both_sides = std::fs::OpenOptions::new();
    let both_sides = both_sides.read(true).write(true);
    let master = both_sides.open("/dev/ptmx").unwrap();
    let terminal = unsafe {
        assert_eq!(libc::unlockpt(master.as_raw_fd()), 0);
        let flags = libc::O_RDWR | libc::O_NOCTTY | libc::O_CLOEXEC;
        libc::ioctl(master.as_raw_fd(), libc::TIOCGPTPEER, flags)
    };
    assert!(terminal >= 0);
    let terminal = unsafe { OwnedFd::from_raw_fd(terminal) };
    drop(master);

    let (_, socket) = seqpacket_pair();

    for (stdout, event, warned) in [
        (named_pipe, libc::POLLERR, false),
        (terminal, libc::POLLHUP, true),
        (socket, libc::POLLHUP, false),
    ] {
        wait_for_event(&stdout, event);
        let env = TestEnv::new();
        let mut cmd = env.cmd(&["run", "--", "sh", "-c", "echo x; exit 5"]);
        let out = cmd.stdout(stdout).stderr(Stdio::piped()).output().unwrap();
        assert_eq!(out.status.code(), Some(5));
        let path = env.latest_run()["stdout"]["path"].clone();
        let captured = std::fs::read_to_string(path.as_str().unwrap()).unwrap();
        assert_eq!(captured, "x\n");
        if warned {
            assert_one_loss(&env, &out.stderr, "2", "stdout", "(os error 5)");
        } else {
            assert_eq!(out.stderr, b"");
        }
    }
}

#[test]
fn job_ends_at_its_first_write_after_the_reader_left_while_it_was_idle() {
    let script = "echo line; sleep 0.5; echo more; exit 5";
    let mut bare = Command::new("sh");
    bare.args(["-c", script]);
    let env = TestEnv::new();
    let wrapped = env.cmd(&["run", "--", "sh", "-c", script]);
    for cmd in [bare, wrapped] {
        assert_eq!(exit_after_reader_closes(cmd, false), 128 + libc::SIGPIPE);
    }
}

#[test]
fn job_survives_a_lost_reader_where_bare_cron_would() {
    let script = "echo line; sleep 0.5; echo more; exit 5";
    let mut bare = Command::new("sh");
    bare.args(["-c", script]);
    let env = TestEnv::new();
    let wrapped = env.cmd(&["run", "--", "sh", "-c", script]);
    for cmd in [bare, wrapped] {
        let (reader, writer) = seqpacket_pair();
        assert_eq!(exit_after_closing(reader, writer, cmd, false), 5);
    }
}

#[test]
fn reader_that_never_reads_a_full_non_blocking_pipe_cannot_hold_the_run() {
    // Both ends of the pipe, which is full and stays open.
    let full_pipe = || {
        let (reader, mut writer) = std::io::pipe().unwrap();
        let set = unsafe { libc::fcntl(writer.as_raw_fd(), libc::F_SETFL, libc::O_NONBLOCK) };
        assert_eq!(set, 0);
        while writer.write(&[b'.'; 4096]).is_ok() {}
        (reader, writer)
    };
    let script = "echo > started; while :; do echo line; done";
    let mut runs = [("2s", 124), ("1h", 128 + libc::SIGTERM)].map(|(timeout, code)| {
        let env = TestEnv::new();
        let (reader, writer) = full_pipe();
        let mut cmd = env.cmd(&["run", "--timeout", timeout, "--", "sh", "-c", script]);
        cmd.current_dir(env.dir.path()).stdout(writer);
        let stderr = std::fs::File::create(env.dir.path().join("stderr")).unwrap();
        (env, reader, cmd.stderr(stderr).spawn().unwrap(), code)
    });
    let (env, _, interrupted, _) = &runs[1];
    let started = env.dir.path().join("started");
    let has_started = common::wait_until(Duration::from_secs(10), || started.exists());
    unsafe { libc::kill(interrupted.id() as i32, libc::SIGTERM) };
    let all_ended = common::wait_until(Duration::from_secs(10), || {
        runs.iter_mut()
            .all(|(_, _, child, _)| child.try_wait().unwrap().is_some())
    });
    for (_, _, child, _) in &mut runs {
        let _ = child.kill(); // only one that is still running
    }
    assert!(has_started && all_ended, "a run waited for the reader");
    for (env, _reader, mut child, code) in runs {
        assert_eq!(child.wait().unwrap().code(), Some(code));
        let total = env.latest_run()["stdout"]["bytes_total"].as_u64().unwrap();
        assert!(total > 0);
        let stderr = std::fs::read_to_string(env.dir.path().join("stderr")).unwrap();
        assert!(
            stderr.ends_with("were lost: nobody read them in time\n"),
            "{stderr}"
        );
    }
}

#[test]
fn slow_reader_of_a_non_blocking_pipe_gets_all_output() {
    let env = TestEnv::new();
    let (reader, writer) = std::io::pipe().unwrap();
    let set = unsafe { libc::fcntl(writer.as_raw_fd(), libc::F_SETFL, libc::O_NONBLOCK) };
    assert_eq!(set, 0);
    let mut cmd = env.cmd(&["run", "--", "sh", "-c", "seq 1 50000 && exit 5"]);
    let mut child = cmd.stdout(writer).spawn().unwrap();
    drop(cmd); // holds the test's copy of the write end
    let output = read_slowly(reader, usize::MAX);
    assert_eq!(child.wait().unwrap().code(), Some(5));
    let expected: String = (1..=50_000).map(|i| format!("{i}\n")).collect();
    assert!(output == expected.as_bytes(), "{} bytes", output.len());
}

#[test]
fn output_lost_at_the_file_size_limit_is_reported_and_a_job_that_goes_on_is_ended() {
    const LIMIT: u64 = 8 << 20; // more than the state files need
    for (script, code) in [
        ("echo line; exit 5", 5),
        ("while :; do echo line; done", 128 + libc::SIGPIPE),
    ] {
        let env = TestEnv::new();
        let path = env.dir.path().join("cron.log");
        let mut dest = std::fs::OpenOptions::new();
        let dest = dest.create(true).append(true).open(&path).unwrap();
        dest.set_len(LIMIT - 3).unwrap();
        let mut cmd = env.cmd(&["run", "--timeout", "10s", "--", "sh", "-c", script]);
        unsafe {
            cmd.pre_exec(|| {
                // Without this the signal would hit uatu itself.
                libc::signal(libc::SIGXFSZ, libc::SIG_IGN);
                let limit = libc::rlimit {
                    rlim_cur: LIMIT,
                    rlim_max: LIMIT,
                };
                match libc::setrlimit(libc::RLIMIT_FSIZE, &limit) {
                    0 => Ok(()),
                    _ => Err(std::io::Error::last_os_error()),
                }
            });
        }
        let out = cmd.stdout(dest).stderr(Stdio::piped()).output().unwrap();
        assert_eq!(out.status.code(), Some(code));
        assert!(std::fs::read(&path).unwrap().ends_with(b"\0lin"));
        if code == 5 {
            // Only the part of the line that was not written.
            let error = "File too large (os error 27)";
            assert_one_loss(&env, &out.stderr, "2", "stdout", error);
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
