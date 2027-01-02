//! Integration tests: CLI surface, exit codes, streaming, identity, JSON.

mod common;

use common::{TestEnv, set_limit, wait_until};
use std::io::{BufRead, BufReader, PipeReader, PipeWriter, Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::process::CommandExt;
use std::process::{Command, Stdio};
use std::sync::mpsc::RecvTimeoutError;
use std::time::Duration;

#[test]
fn run_exit_7_preserved() {
    let env = TestEnv::new();
    let (code, _, _) = env.run_code(&["run", "--", "sh", "-c", "exit 7"]);
    assert_eq!(code, 7);
}

#[test]
fn stdout_and_stderr_stream_byte_for_byte_and_are_captured() {
    let env = TestEnv::new();
    let out = env
        .cmd(&[
            "run",
            "--name",
            "stream-test",
            "--",
            "sh",
            "-c",
            "printf 'out-a\\nout-b'; printf 'err-x\\nerr-y' >&2",
        ])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(0));
    assert_eq!(out.stdout, b"out-a\nout-b");
    assert_eq!(out.stderr, b"err-x\nerr-y");
    let run = env.latest_run();
    let stdout_path = run["stdout"]["path"].as_str().expect("stdout path");
    let stderr_path = run["stderr"]["path"].as_str().expect("stderr path");
    assert_eq!(std::fs::read(stdout_path).unwrap(), b"out-a\nout-b");
    assert_eq!(std::fs::read(stderr_path).unwrap(), b"err-x\nerr-y");
    assert_eq!(run["stdout"]["bytes_total"], 11);
    assert_eq!(run["stderr"]["bytes_total"], 11);
}

#[test]
fn shell_mode_uses_sh_dash_c_and_returns_3() {
    let env = TestEnv::new();
    // SHELL is removed by the harness → /bin/sh; `&&` proves a real shell.
    let out = env
        .cmd(&["run", "--shell", "--", "echo hi && exit 3"])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(3));
    assert_eq!(out.stdout, b"hi\n");
    let run = env.latest_run();
    assert_eq!(run["mode"], "shell");
    assert_eq!(run["shell_cmd"], "echo hi && exit 3");
    assert!(run["job_id"].as_str().unwrap().starts_with("shell-"));
}

#[test]
fn shell_mode_respects_shell_env_var() {
    let env = TestEnv::new();
    // Point SHELL at a wrapper that proves it was used (and used with -c).
    let fake_shell = env.dir.path().join("fakeshell.sh");
    std::fs::write(
        &fake_shell,
        "#!/bin/sh\necho fakeshell:$1\nexec /bin/sh \"$@\"\n",
    )
    .unwrap();
    std::fs::set_permissions(&fake_shell, std::fs::Permissions::from_mode(0o755)).unwrap();
    let out = env
        .cmd(&["run", "--shell", "--", "exit 0"])
        .env("SHELL", &fake_shell)
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(0));
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.contains("fakeshell:-c"), "got: {stdout}");
}

#[test]
fn shell_mode_requires_exactly_one_arg() {
    let env = TestEnv::new();
    let (code, _, err) = env.run_code(&["run", "--shell", "--", "echo", "two"]);
    assert_eq!(code, 2);
    assert!(err.contains("exactly one command string"), "{err}");
}

#[test]
fn usage_errors_exit_2() {
    let env = TestEnv::new();
    let (code, _, err) = env.run_code(&["run", "--name", "bad name!", "--", "true"]);
    assert_eq!(code, 2, "{err}");
    let (code, _, _) = env.run_code(&["run", "--env", "1BAD=x", "--", "true"]);
    assert_eq!(code, 2);
    let (code, _, _) = env.run_code(&["run", "--timeout", "5parsecs", "--", "true"]);
    assert_eq!(code, 2);
    let (code, _, _) = env.run_code(&["run"]);
    assert_eq!(code, 2);
    // run-id prefix too short
    let (code, _, _) = env.run_code(&["show", "abc"]);
    assert_eq!(code, 2);
}

#[test]
fn exec_failures_map_to_127_126_125() {
    let env = TestEnv::new();
    let (code, _, _) = env.run_code(&["run", "--", "/definitely/not/a/binary"]);
    assert_eq!(code, 127);
    let not_exec = env.dir.path().join("not-exec.sh");
    std::fs::write(&not_exec, "#!/bin/sh\ntrue\n").unwrap();
    std::fs::set_permissions(&not_exec, std::fs::Permissions::from_mode(0o644)).unwrap();
    let (code, _, _) = env.run_code(&["run", "--", not_exec.to_str().unwrap()]);
    assert_eq!(code, 126);
    let (code, _, err) = env.run_code(&["run", "--cwd", "/no/such/dir", "--", "true"]);
    assert_eq!(code, 125, "{err}");
    let runs = env.history_json();
    let statuses: Vec<&str> = runs
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["status"].as_str().unwrap())
        .collect();
    assert_eq!(statuses, vec!["start_failed"; 3]);
}

/// A pipe that takes only `room` more bytes, and how many bytes it already
/// holds. A longer write waits for the reader.
fn blocking_pipe(room: usize) -> (PipeReader, PipeWriter, usize) {
    let (reader, mut writer) = std::io::pipe().unwrap();
    let fd = writer.as_raw_fd();
    // Rounded up to one page, the smallest pipe.
    let size = unsafe { libc::fcntl(fd, libc::F_SETPIPE_SZ, 1) };
    let held = usize::try_from(size).expect("pipe size") - room;
    writer.write_all(&vec![b'.'; held]).unwrap();
    (reader, writer, held)
}

/// The same, but a write that does not fit fails.
fn nearly_full_pipe(room: usize) -> (PipeReader, PipeWriter, usize) {
    let (reader, writer, held) = blocking_pipe(room);
    let fd = writer.as_raw_fd();
    assert_eq!(
        unsafe { libc::fcntl(fd, libc::F_SETFL, libc::O_NONBLOCK) },
        0
    );
    (reader, writer, held)
}

/// `output()`, for a command that may wait for its stderr forever. The limit is
/// long because uatu gives up after a number of short waits, and each of them
/// can take much longer on a busy machine.
fn output_in_time(cmd: &mut Command) -> std::process::Output {
    let mut child = cmd.stdout(Stdio::piped()).spawn().unwrap();
    let ended = wait_until(Duration::from_secs(60), || {
        child.try_wait().unwrap().is_some()
    });
    if !ended {
        child.kill().unwrap();
        child.wait().unwrap();
        panic!("{cmd:?} hangs");
    }
    child.wait_with_output().unwrap()
}

/// Exit code and stderr, through a file: it is always ready, so nothing here
/// depends on how fast the test reads.
fn run_with_stderr_file(env: &TestEnv, cmd: &mut Command) -> (Option<i32>, String) {
    let path = env.dir.path().join("stderr");
    let file = std::fs::File::create(&path).unwrap();
    let status = cmd.stderr(file).status().unwrap();
    (status.code(), std::fs::read_to_string(&path).unwrap())
}

/// The same through a full pipe, whose reader starts only after `pause`
/// seconds. The reader is a process of its own, so that a stalled test process
/// does not make the pause longer.
fn run_with_slow_reader(env: &TestEnv, cmd: &mut Command, pause: &str) -> (Option<i32>, String) {
    let (reader, writer, held) = blocking_pipe(0);
    let path = env.dir.path().join("read");
    let mut slow = Command::new("sh")
        .args(["-c", "sleep \"$0\"; exec cat", pause])
        .stdin(reader)
        .stdout(std::fs::File::create(&path).unwrap())
        .spawn()
        .unwrap();
    let status = cmd.stderr(writer).status().unwrap();
    cmd.stderr(Stdio::null()); // closes the test's copy of the write end
    assert!(slow.wait().unwrap().success());
    let read = std::fs::read(&path).unwrap();
    (
        status.code(),
        String::from_utf8(read[held..].to_vec()).unwrap(),
    )
}

/// A config with two warnings, the first one longer than the smallest pipe. Not
/// by much: each page that the reader has to take is a chance to stall.
fn long_and_short_typo() -> String {
    format!("[global]\n{} = true\ntypo_key = true\n", "k".repeat(6_000))
}

/// Stderrs that refuse every write: a full disk (ENOSPC), a pipe whose reader
/// is gone (EPIPE), and a full non-blocking pipe (EAGAIN) with the reader that
/// must stay open.
fn unwritable_stderrs() -> [(&'static str, Stdio, Option<PipeReader>); 3] {
    let full = std::fs::OpenOptions::new()
        .write(true)
        .open("/dev/full")
        .unwrap();
    let (_, closed) = std::io::pipe().unwrap();
    let (reader, blocked, _) = nearly_full_pipe(0);
    [
        ("/dev/full", full.into(), None),
        ("closed pipe", closed.into(), None),
        ("full pipe", blocked.into(), Some(reader)),
    ]
}

#[test]
fn every_warning_is_printed() {
    let env = TestEnv::new();
    env.write_config("[global]\ntypo_one = true\ntypo_two = true\n");
    let (code, _, err) = env.run_code(&["run", "--", "true"]);
    assert_eq!(code, 0);
    let lines: Vec<&str> = err.lines().collect();
    assert_eq!(lines.len(), 2, "{err}");
    assert!(
        lines.iter().all(|line| line.starts_with("uatu: warning: ")),
        "{err}"
    );
    assert!(
        err.contains("typo_one") && err.contains("typo_two"),
        "{err}"
    );
}

#[test]
fn a_warning_is_never_cut_on_a_nearly_full_stderr() {
    let env = TestEnv::new();
    env.write_config("[global]\ntypo_key = true\n");
    // Room for the prefix of the warning, but not for all of it.
    let (mut reader, writer, held) = nearly_full_pipe(20);
    let status = env
        .cmd(&["run", "--", "sh", "-c", "echo err >&2; exit 7"])
        .stderr(writer)
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(7));
    let mut bytes = Vec::new();
    reader.read_to_end(&mut bytes).unwrap();
    assert_eq!(String::from_utf8_lossy(&bytes[held..]), "err\n");
}

#[test]
fn many_warnings_hold_the_job_only_once_on_a_stuck_stderr() {
    let env = TestEnv::new();
    let typos: String = (0..500).map(|i| format!("typo_{i} = true\n")).collect();
    env.write_config(&format!("[global]\n{typos}"));
    let (mut reader, writer, held) = blocking_pipe(0);
    // Only the first warning waits, so only one thread is left behind.
    const JOB: &str = "grep -c uatu-message /proc/$PPID/task/*/comm | grep -c ':1$'; exit 7";
    let out = output_in_time(env.cmd(&["run", "--", "sh", "-c", JOB]).stderr(writer));
    assert_eq!(out.status.code(), Some(7));
    assert_eq!(out.stdout, b"1\n");
    let mut bytes = Vec::new();
    reader.read_to_end(&mut bytes).unwrap();
    assert_eq!(bytes.len(), held, "nothing got through");
    let log = std::fs::read_to_string(env.state_dir().join("uatu.jsonl")).unwrap();
    assert_eq!(log.matches("config_warning").count(), 500);
}

#[test]
fn warnings_share_one_limit_on_a_stderr_that_is_read_slowly() {
    const WARNINGS: usize = 100;
    let env = TestEnv::new();
    // Each warning takes a page of the pipe for itself.
    let typos: String = (0..WARNINGS)
        .map(|i| format!("{}{i} = true\n", "k".repeat(3900)))
        .collect();
    env.write_config(&format!("[global]\n{typos}"));
    let (mut reader, writer, _) = blocking_pipe(0);
    let mut child = env
        .cmd(&["run", "--", "true"])
        .stderr(writer)
        .spawn()
        .unwrap();

    // Every warning waits for about 0.1s, much less than the limit. So all of
    // them would arrive if each had a limit of its own.
    let mut got = Vec::new();
    let mut page = vec![0; 64 * 1024];
    loop {
        std::thread::sleep(Duration::from_millis(100));
        let n = reader.read(&mut page).unwrap();
        if n == 0 {
            break;
        }
        got.extend_from_slice(&page[..n]);
    }
    assert_eq!(child.wait().unwrap().code(), Some(0));
    let arrived = String::from_utf8(got)
        .unwrap()
        .matches("uatu: warning: ")
        .count();
    assert!(arrived < WARNINGS, "{arrived} arrived");
}

#[test]
fn messages_come_through_again_once_a_stuck_stderr_is_read() {
    let env = TestEnv::new();
    env.run_ok(&["run", "--", "true"]);
    env.sql()
        .execute_batch(
            "CREATE TRIGGER refuse_result BEFORE UPDATE OF exit_code ON runs \
             BEGIN SELECT RAISE(ABORT, 'refused'); END",
        )
        .unwrap();
    env.write_config("[global]\ntypo_one = true\ntypo_two = true\n");
    let (reader, writer, held) = blocking_pipe(0);
    let mut cmd = env.cmd(&["run", "--", "sh", "-c", "echo ran; read go; exit 7"]);
    let mut child = cmd
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(writer)
        .spawn()
        .unwrap();
    drop(cmd); // holds the test's copy of the write end
    // If uatu hangs, end it, so that the reads below fail.
    let pid = child.id() as i32;
    let (_ended, hangs) = std::sync::mpsc::channel::<()>();
    std::thread::spawn(move || {
        if hangs.recv_timeout(Duration::from_secs(60)) == Err(RecvTimeoutError::Timeout) {
            unsafe { libc::kill(pid, libc::SIGKILL) };
        }
    });

    // The job runs, so uatu has given up on the first warning and dropped the
    // second one.
    let mut ran = [0; 4];
    child.stdout.as_mut().unwrap().read_exact(&mut ran).unwrap();
    let mut reader = BufReader::new(reader);
    reader.read_exact(&mut vec![0; held]).unwrap();
    let mut late = String::new();
    reader.read_line(&mut late).unwrap();
    assert!(late.contains("typo_one"), "{late}");

    drop(child.stdin.take()); // the job ends
    let mut rest = String::new();
    reader.read_to_string(&mut rest).unwrap();
    assert_eq!(child.wait().unwrap().code(), Some(7));
    assert!(
        rest.starts_with("uatu: warning: cannot record run result") && rest.lines().count() == 1,
        "{rest}"
    );
}

#[test]
fn other_commands_wait_for_the_reader_of_their_error() {
    let env = TestEnv::new();
    let show = || env.cmd(&["show", "nope"]);
    let expected = run_with_stderr_file(&env, &mut show());
    assert_eq!(expected.0, Some(1));
    assert!(expected.1.starts_with("uatu: error: no run matches"));
    assert_eq!(run_with_slow_reader(&env, &mut show(), "1"), expected);
}

#[test]
fn a_warning_longer_than_the_room_in_a_stuck_stderr_does_not_hold_the_job() {
    let env = TestEnv::new();
    env.write_config(&long_and_short_typo());
    let (_reader, writer, _) = blocking_pipe(4096);
    let out = output_in_time(
        env.cmd(&["run", "--", "sh", "-c", "echo ran; exit 7"])
            .stderr(writer),
    );
    assert_eq!(out.status.code(), Some(7));
    assert_eq!(out.stdout, b"ran\n");
}

#[test]
fn a_slow_reader_gets_every_byte_of_the_warnings() {
    let env = TestEnv::new();
    env.write_config(&long_and_short_typo());
    let job = || env.cmd(&["run", "--", "sh", "-c", "echo err >&2; exit 7"]);
    let expected = run_with_stderr_file(&env, &mut job());
    assert_eq!(expected.0, Some(7));
    assert_eq!(expected.1.lines().count(), 3);
    assert_eq!(run_with_slow_reader(&env, &mut job(), "0.2"), expected);
}

#[test]
fn warnings_do_not_need_a_thread() {
    let limited = |cmd: &mut Command| unsafe {
        cmd.pre_exec(|| set_limit(1, |max| libc::setrlimit(libc::RLIMIT_NPROC, max)));
    };
    let env = TestEnv::new();
    env.write_config(&long_and_short_typo());
    let (_, expected) = run_with_stderr_file(&env, &mut env.cmd(&["run", "--", "true"]));
    assert_eq!(expected.lines().count(), 2);

    let mut cmd = env.cmd(&["run", "--", "true"]);
    limited(&mut cmd);
    let (_, err) = run_with_stderr_file(&env, &mut cmd);
    // More messages follow: the job cannot start either.
    assert!(err.starts_with(&expected));

    // A pipe with room for everything, however late it is read.
    let short = TestEnv::new();
    short.write_config("[global]\ntypo_key = true\n");
    let mut cmd = short.cmd(&["run", "--", "true"]);
    limited(&mut cmd);
    let err = String::from_utf8(cmd.output().unwrap().stderr).unwrap();
    assert!(err.contains("typo_key"), "{err}");

    let (_reader, writer, _) = blocking_pipe(4096);
    let mut cmd = env.cmd(&["run", "--", "true"]);
    limited(&mut cmd);
    output_in_time(cmd.stderr(writer));
}

#[test]
fn a_file_size_limit_does_not_end_uatu_and_the_job_keeps_its_signals() {
    const JOB: [&str; 3] = [
        "sh",
        "-c",
        "echo ran; grep '^Sig[BIC]' /proc/self/status; exit 7",
    ];
    // More than the state of one run needs.
    const STDERR_SIZE: u64 = 64 << 20;

    let stderr = TestEnv::new();
    stderr.write_config("[global]\ntypo_key = true\n");
    let new_state = TestEnv::new();
    let old_state = TestEnv::new();
    old_state.run_ok(&["run", "--", "true"]);

    for (what, env, limit) in [
        ("stderr", &stderr, STDERR_SIZE),
        ("new state directory", &new_state, 0),
        ("old state directory", &old_state, 0),
    ] {
        for ignored in [false, true] {
            let run = |mut cmd: Command| {
                let path = env.dir.path().join("stderr");
                let file = std::fs::File::create(&path).unwrap();
                file.set_len(STDERR_SIZE).unwrap();
                if limit == STDERR_SIZE {
                    let append = std::fs::OpenOptions::new().append(true).open(&path);
                    cmd.stderr(append.unwrap());
                }
                unsafe {
                    cmd.pre_exec(move || {
                        if ignored {
                            libc::signal(libc::SIGXFSZ, libc::SIG_IGN);
                        }
                        set_limit(limit, |max| libc::setrlimit(libc::RLIMIT_FSIZE, max))
                    });
                }
                cmd.output().unwrap()
            };
            let mut bare = Command::new(JOB[0]);
            bare.args(&JOB[1..]);
            let mut wrapped = env.cmd(&["run", "--name", "job", "--"]);
            wrapped.args(JOB);
            let (bare, wrapped) = (run(bare), run(wrapped));
            assert_eq!(bare.status.code(), Some(7));
            assert_eq!(wrapped.status, bare.status, "{what}, ignored: {ignored}");
            assert_eq!(
                String::from_utf8(wrapped.stdout).unwrap(),
                String::from_utf8(bare.stdout).unwrap(),
                "{what}, ignored: {ignored}"
            );
        }
    }
}

#[test]
fn job_and_exit_code_survive_a_warning_on_an_unwritable_stderr() {
    const JOB: [&str; 3] = ["sh", "-c", "echo ran; exit 7"];

    let config = TestEnv::new();
    config.write_config("[global]\ntypo_key = true\n");

    // The job's output directory cannot be created: a file has its name.
    let capture = TestEnv::new();
    capture.run_ok(&["run", "--", "true"]);
    std::fs::write(capture.state_dir().join("output/job"), "").unwrap();

    // Only the result of a job that already ended cannot be recorded.
    let result = TestEnv::new();
    result.run_ok(&["run", "--", "true"]);
    result
        .sql()
        .execute_batch(
            "CREATE TRIGGER refuse_result BEFORE UPDATE OF exit_code ON runs \
             BEGIN SELECT RAISE(ABORT, 'refused'); END",
        )
        .unwrap();

    // The state directory is a file: passthrough mode.
    let passthrough = TestEnv::new();
    std::fs::write(passthrough.state_dir(), "").unwrap();

    // The alert about the job cannot be queued.
    let delivery = TestEnv::new();
    delivery.write_config(
        "[notify]\nevents = [\"failure\"]\nreporters = [\"discord.d\"]\n\
         [reporters.discord.d]\nwebhook_url = \"http://127.0.0.1:1/x\"\n",
    );
    delivery.run_ok(&["run", "--", "true"]);
    delivery
        .sql()
        .execute_batch(
            "CREATE TRIGGER refuse_delivery BEFORE INSERT ON deliveries \
             BEGIN SELECT RAISE(ABORT, 'refused'); END",
        )
        .unwrap();

    let stderrs = || {
        let (reader, stuck, _) = blocking_pipe(0);
        unwritable_stderrs()
            .into_iter()
            .chain([("stuck pipe", stuck.into(), Some(reader))])
    };

    for (env, warning) in [
        (&config, "typo_key"),
        (&capture, "cannot create output dir"),
        (&result, "cannot record run result"),
        (&passthrough, "running passthrough"),
        (&delivery, "cannot queue immediate alert"),
    ] {
        let run = || {
            let mut cmd = env.cmd(&["run", "--name", "job", "--"]);
            cmd.args(JOB);
            cmd
        };
        // A writable stderr gets the warning, as one whole line.
        let out = run().output().unwrap();
        assert_eq!(out.status.code(), Some(7), "{warning}");
        let err = String::from_utf8(out.stderr).unwrap();
        assert!(
            err.starts_with("uatu: warning: ") && err.contains(warning),
            "{err}"
        );
        assert_eq!(err.find('\n'), Some(err.len() - 1), "{err:?}");

        for ((name, for_uatu, _uatu_reader), (_, for_bare, _bare_reader)) in
            stderrs().zip(stderrs())
        {
            let wrapped = output_in_time(run().stderr(for_uatu));
            let bare = Command::new(JOB[0])
                .args(&JOB[1..])
                .stderr(for_bare)
                .output()
                .unwrap();
            assert_eq!(bare.status.code(), Some(7));
            assert_eq!(wrapped.status, bare.status, "{warning}, {name}");
            assert_eq!(wrapped.stdout, bare.stdout, "{warning}, {name}");
        }
    }
}

#[test]
fn errors_keep_their_exit_code_on_an_unwritable_stderr() {
    let env = TestEnv::new();
    let passthrough = TestEnv::new();
    std::fs::write(passthrough.state_dir(), "").unwrap();
    let broken = TestEnv::new();
    broken.write_config("not toml ===");
    let reporter = TestEnv::new();
    reporter.write_config("[reporters.discord.d]\nwebhook_url = \"http://127.0.0.1:1/x\"\n");
    let ambiguous = TestEnv::new();
    ambiguous.run_ok(&["run", "--", "true"]);
    for id in ["AMBIG00A11111111111111111A", "AMBIG00B11111111111111111B"] {
        common::insert_run_row(&ambiguous, id, "x", "success", 1, 1, 1, "b");
    }

    let missing = ["run", "--", "/definitely/not/a/binary"];
    let no_config = ["config", "validate", "--config", "/no/such/uatu.toml"];
    let unknown_reporter = ["notify", "test", "--reporter", "discord.nope"];
    // The last column is how stderr starts and ends when it is writable.
    for (env, args, code, (first, last)) in [
        (
            &env,
            &missing[..],
            127,
            ("uatu: error: cannot start", ")\n"),
        ),
        (
            &passthrough,
            &missing,
            127,
            ("uatu: warning: ", "(os error 2)\n"),
        ),
        (
            &env,
            &["run", "--shell", "--", "echo", "two"],
            2,
            ("uatu: error: --shell requires", "after --\n"),
        ),
        (
            &env,
            &["run", "--no-such-flag", "--", "true"],
            2,
            ("error: unexpected argument", "'--help'.\n"),
        ),
        (
            &env,
            &["show", "ZZZZZZ"],
            1,
            ("uatu: error: no run matches", "\"ZZZZZZ\"\n"),
        ),
        (
            &ambiguous,
            &["show", "AMBIG"],
            1,
            (
                "uatu: error: ambiguous run id prefix \"AMBIG\"; candidates:\n  AMBIG00",
                "\n",
            ),
        ),
        (
            &env,
            &no_config,
            1,
            ("error: cannot read /no/such/uatu.toml: ", "(os error 2)\n"),
        ),
        (
            &broken,
            &["config", "validate"],
            1,
            ("error: invalid TOML: TOML parse error at line 1", "\n"),
        ),
        (
            &env,
            &unknown_reporter,
            1,
            (
                "uatu: error: reporter \"discord.nope\" is not configured\n",
                "\n  (no reporters are configured at all)\n",
            ),
        ),
        (
            &reporter,
            &unknown_reporter,
            1,
            (
                "uatu: error: reporter \"discord.nope\" is not configured\n",
                "\n  configured reporters: discord.d\n",
            ),
        ),
    ] {
        let (writable_code, _, err) = env.run_code(args);
        assert_eq!(writable_code, code, "{args:?}: {err}");
        assert!(
            err.starts_with(first) && err.ends_with(last),
            "{args:?}: {err:?}"
        );
        for (name, stderr, _reader) in unwritable_stderrs() {
            let out = env.cmd(args).stderr(stderr).output().unwrap();
            assert_eq!(out.status.code(), Some(code), "{args:?}, {name}");
        }
    }
    let runs = env.history_json();
    let runs = runs.as_array().unwrap();
    assert_eq!(runs.len(), 4, "every start failure is recorded");
    assert!(runs.iter().all(|run| run["status"] == "start_failed"));
}

#[test]
fn cwd_and_env_apply_to_child() {
    let env = TestEnv::new();
    let subdir = env.dir.path().join("workdir");
    std::fs::create_dir(&subdir).unwrap();
    let out = env
        .cmd(&[
            "run",
            "--cwd",
            subdir.to_str().unwrap(),
            "--env",
            "UATU_TEST_VAR=hello",
            "--",
            "sh",
            "-c",
            "pwd; printf '%s' \"$UATU_TEST_VAR\"",
        ])
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.contains("workdir"), "{stdout}");
    assert!(stdout.ends_with("hello"), "{stdout}");
    // env stored as names only.
    let run = env.latest_run();
    assert_eq!(run["env_names"], serde_json::json!(["UATU_TEST_VAR"]));
    let dumped = serde_json::to_string(&run).unwrap();
    assert!(!dumped.contains("hello"), "env value must never be stored");
}

#[test]
fn configless_local_only_works() {
    let env = TestEnv::new();
    env.run_ok(&["run", "--", "true"]);
    let runs = env.history_json();
    assert_eq!(runs.as_array().unwrap().len(), 1);
    assert_eq!(runs[0]["status"], "success");
    let sql = env.sql();
    let n: i64 = sql
        .query_row("SELECT COUNT(*) FROM deliveries", [], |r| r.get(0))
        .unwrap();
    assert_eq!(n, 0);
}

#[test]
fn history_filters_and_limit() {
    let env = TestEnv::new();
    env.run_ok(&["run", "--name", "job-a", "--", "true"]);
    let (c, _, _) = env.run_code(&["run", "--name", "job-b", "--", "false"]);
    assert_eq!(c, 1);
    env.run_ok(&["run", "--name", "job-a", "--", "true"]);

    let all = env.history_json();
    assert_eq!(all.as_array().unwrap().len(), 3);

    let out = env.run_ok(&["history", "--job", "job-a", "--json"]);
    let ja: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(ja.as_array().unwrap().len(), 2);

    let out = env.run_ok(&["history", "--status", "failure", "--json"]);
    let jf: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(jf.as_array().unwrap().len(), 1);
    assert_eq!(jf[0]["job_id"], "job-b");

    let out = env.run_ok(&["history", "--limit", "1", "--json"]);
    let j1: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(j1.as_array().unwrap().len(), 1);

    // Human output includes the essentials.
    let out = env.run_ok(&["history"]);
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(text.contains("RUN ID") && text.contains("STATUS") && text.contains("DURATION"));
    assert!(text.contains("job-a") && text.contains("job-b"));
}

#[test]
fn json_contract_fields_pinned() {
    let env = TestEnv::new();
    env.run_ok(&["run", "--name", "contract", "--", "true"]);
    let run = env.latest_run();
    // Timestamps: RFC3339 UTC strings.
    let started = run["started_at"].as_str().unwrap();
    assert!(started.ends_with('Z') && started.contains('T'), "{started}");
    // Durations: integer ms. Byte counts: integers. Statuses: snake_case.
    assert!(run["duration_ms"].is_i64() || run["duration_ms"].is_u64());
    assert!(run["stdout"]["bytes_total"].is_u64() || run["stdout"]["bytes_total"].is_i64());
    assert_eq!(run["status"], "success");
    // Absent values are null, not sentinel strings.
    assert!(run["signal"].is_null());
    assert!(run["interrupted_by"].is_null());
}

#[test]
fn show_resolves_unique_prefix_and_errors_on_ambiguous() {
    let env = TestEnv::new();
    env.run_ok(&[
        "run",
        "--name",
        "showme",
        "--",
        "sh",
        "-c",
        "echo captured-line",
    ]);
    let full_id = env.latest_run()["run_id"].as_str().unwrap().to_string();

    let out = env.run_ok(&["show", &full_id, "--stdout"]);
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(text.contains("showme"), "{text}");
    assert!(text.contains("captured-line"), "{text}");
    let prefix = &full_id[..20];
    env.run_ok(&["show", prefix]);

    let v = env.show_json(&full_id);
    assert!(v.get("stdout_content").is_none());
    let out = env.run_ok(&["show", &full_id, "--json", "--stdout"]);
    let v: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(v["stdout_content"], "captured-line\n");

    // Ambiguous prefix: ULIDs created in the same ms share 4+ chars — force
    // ambiguity via fake rows.
    common::insert_run_row(
        &env,
        "AMBIG00A11111111111111111A",
        "x",
        "success",
        1,
        1,
        1,
        "b",
    );
    common::insert_run_row(
        &env,
        "AMBIG00B11111111111111111B",
        "x",
        "success",
        2,
        1,
        1,
        "b",
    );
    let (code, _, err) = env.run_code(&["show", "AMBIG"]);
    assert_eq!(code, 1);
    assert!(err.contains("ambiguous"), "{err}");
    assert!(err.contains("AMBIG00A") && err.contains("AMBIG00B"));

    let (code, _, err) = env.run_code(&["show", "ZZZZZZ"]);
    assert_eq!(code, 1);
    assert!(err.contains("no run matches"), "{err}");
}

#[test]
fn status_shows_active_run_with_pids() {
    let env = TestEnv::new();
    let mut child = common::spawn_sleeper(&env, "2", &["--name", "sleepy"]);
    // The run is active a little before its child has started.
    if !common::wait_until(std::time::Duration::from_secs(3), || {
        let (_, out, _) = env.run_code(&["status", "--json"]);
        serde_json::from_str::<serde_json::Value>(&out)
            .is_ok_and(|runs| runs[0]["child_pid"].is_i64())
    }) {
        let (_, status, serr) = env.run_code(&["status"]);
        let (_, hist, _) = env.run_code(&["history"]);
        panic!("active run never appeared.\nstatus:\n{status}\n{serr}\nhistory:\n{hist}");
    }
    let (_, out, _) = env.run_code(&["status"]);
    assert!(out.contains("sleepy") && out.contains("active"), "{out}");
    let (_, out, _) = env.run_code(&["status", "--json"]);
    let v: serde_json::Value = serde_json::from_str(&out).unwrap();
    let run = &v[0];
    assert_eq!(run["status"], "active");
    assert!(run["wrapper_pid"].as_i64().unwrap() > 0);
    assert!(run["child_pid"].as_i64().unwrap() > 0);
    assert!(run["ended_at"].is_null());
    child.wait().unwrap();
    let (_, out, _) = env.run_code(&["status"]);
    assert!(out.contains("no active or stale runs"), "{out}");
}

#[test]
fn inferred_identity_is_stable_and_fragmentation_hint_fires() {
    let env = TestEnv::new();
    env.run_ok(&["run", "--", "true"]);
    env.run_ok(&["run", "--", "true"]);
    let runs = env.history_json();
    assert_eq!(runs[0]["job_id"], runs[1]["job_id"], "same line, same id");
    assert_eq!(runs[0]["job_id_inferred"], true);

    // >10 distinct inferred ids on one basename within 30 days → hint.
    for i in 0..11 {
        env.run_ok(&["run", "--", "true", &format!("arg-{i}")]);
    }
    let out = env.run_ok(&["history"]);
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(
        text.contains("distinct inferred job ids") && text.contains("--name"),
        "hint expected, got:\n{text}"
    );
}

#[test]
fn cron_example_emits_absolute_path_and_flush_line() {
    let env = TestEnv::new();
    let out = env.run_ok(&["cron", "example", "--name", "backup"]);
    let text = String::from_utf8_lossy(&out.stdout);
    let bin = common::uatu_bin();
    assert!(
        text.contains(bin),
        "must embed the absolute binary path:\n{text}"
    );
    assert!(!text.contains("\nuatu "), "never a bare `uatu`");
    assert!(text.contains("PATH"), "PATH warning comment");
    assert!(
        text.contains(&format!("*/10 * * * * {bin} flush")),
        "flush line:\n{text}"
    );
    assert!(text.contains("--name backup"));
    let out = env.run_ok(&["cron", "example", "--shell"]);
    let text = String::from_utf8_lossy(&out.stdout);
    assert!(text.contains("--shell -- '"), "{text}");
}

#[test]
fn init_writes_refuses_and_forces() {
    let env = TestEnv::new();
    let target = env.dir.path().join("cfg").join("uatu.toml");
    let t = target.to_str().unwrap();
    let (code, _, _) = env.run_code(&["init", "--path", t]);
    assert_eq!(code, 0);
    assert!(target.exists());
    let (code, _, err) = env.run_code(&["init", "--path", t]);
    assert_eq!(code, 1);
    assert!(err.contains("--force"), "{err}");
    let (code, _, _) = env.run_code(&["init", "--path", t, "--force"]);
    assert_eq!(code, 0);
    let (code, out, _) = env.run_code(&["init", "--stdout"]);
    assert_eq!(code, 0);
    assert!(
        out.contains("uatu config validate"),
        "ends with validate hint"
    );
    assert!(out.contains("uatu notify test"));
    let (code, out, _) = env.run_code(&["config", "validate", "--config", t]);
    assert_eq!(code, 0, "{out}");
}

#[test]
fn init_writes_config_with_restrictive_modes() {
    let env = TestEnv::new();
    let dir = env.state_dir().join("cfg-home"); // any not-yet-existing dir
    let target = dir.join("uatu").join("uatu.toml");
    env.run_ok(&["init", "--path", target.to_str().unwrap()]);
    let mode = |p: &std::path::Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode(&target), 0o600, "config file must be 0600");
    assert_eq!(
        mode(target.parent().unwrap()),
        0o700,
        "created config dir must be 0700"
    );

    std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o644)).unwrap();
    env.run_ok(&["init", "--path", target.to_str().unwrap(), "--force"]);
    assert_eq!(mode(&target), 0o600, "--force must restore 0600");
}

#[test]
fn validate_strictness() {
    let env = TestEnv::new();

    env.write_config("[global]\nkil_grace = \"30s\"\n");
    let (code, out, _) = env.run_code(&["config", "validate"]);
    assert_eq!(code, 1);
    assert!(
        out.contains("kil_grace") && out.contains("[global]"),
        "{out}"
    );

    env.write_config("[retention]\nmax_age = \"3 fortnights\"\n");
    let (code, out, _) = env.run_code(&["config", "validate"]);
    assert_eq!(code, 1);
    assert!(out.contains("retention"), "{out}");

    env.write_config("[redaction]\nregex = [\"[unclosed\"]\n");
    let (code, out, _) = env.run_code(&["config", "validate"]);
    assert_eq!(code, 1);
    assert!(out.contains("redaction"), "{out}");

    env.write_config("[notify]\nreporters = [\"discord.nope\"]\n");
    let (code, out, _) = env.run_code(&["config", "validate"]);
    assert_eq!(code, 1);
    assert!(out.contains("discord.nope"), "{out}");

    env.write_config("[notify]\nevents = [\"sucess\"]\n");
    let (code, out, _) = env.run_code(&["config", "validate"]);
    assert_eq!(code, 1);
    assert!(out.contains("sucess"), "{out}");

    // expected_duration > timeout → warning (exit 0), plus the
    // execution-affecting note.
    env.write_config("[jobs.j]\ncwd = \"/tmp\"\ntimeout = \"10m\"\nexpected_duration = \"1h\"\n");
    let (code, out, _) = env.run_code(&["config", "validate"]);
    assert_eq!(code, 0, "{out}");
    assert!(
        out.contains("warning") && out.contains("expected_duration"),
        "{out}"
    );
    assert!(out.contains("note") && out.contains("cwd"), "{out}");

    env.write_config(
        r#"
[notify]
events = ["failure", "recovery"]
reporters = ["discord.d"]
[reporters.discord.d]
webhook_url = "https://discord.com/api/webhooks/1/x"
"#,
    );
    let (code, out, _) = env.run_code(&["config", "validate"]);
    assert_eq!(code, 0, "{out}");
    assert!(out.contains("config OK"), "{out}");
}

#[test]
fn passthrough_handles_binary_bytes() {
    let env = TestEnv::new();
    let out = env
        .cmd(&["run", "--", "sh", "-c", "printf '\\000\\001\\377\\376ok'"])
        .output()
        .unwrap();
    assert_eq!(out.stdout, b"\x00\x01\xff\xfeok");
}
