//! Integration tests: what commands do when their own output cannot be written.

mod common;

use common::{FakeDiscord, TestEnv};
use std::io::{BufRead, BufReader, PipeReader, PipeWriter, Read, Write};
use std::os::fd::AsRawFd;
use std::process::{Command, Stdio};
use std::time::Duration;

const DISK_FULL: &str =
    "uatu: error: cannot write to stdout: No space left on device (os error 28)\n";

fn full_disk() -> Stdio {
    std::fs::OpenOptions::new()
        .write(true)
        .open("/dev/full")
        .unwrap()
        .into()
}

fn closed_pipe() -> Stdio {
    let (_, writer) = std::io::pipe().unwrap();
    writer.into()
}

/// The smallest pipe there is, and its size.
fn small_pipe() -> (PipeReader, PipeWriter, usize) {
    let (reader, writer) = std::io::pipe().unwrap();
    // Rounded up to one page.
    let size = unsafe { libc::fcntl(writer.as_raw_fd(), libc::F_SETPIPE_SZ, 1) };
    (reader, writer, usize::try_from(size).expect("pipe size"))
}

/// Exit code and stderr of `cmd` with that stdout.
fn run_with(mut cmd: Command, stdout: impl Into<Stdio>) -> (Option<i32>, String) {
    let out = cmd.stdout(stdout).output().unwrap();
    (out.status.code(), String::from_utf8(out.stderr).unwrap())
}

#[test]
fn every_command_reports_a_full_disk_and_ignores_a_closed_reader() {
    let env = TestEnv::new();
    env.run_ok(&["run", "--name", "job", "--", "echo", "captured"]);
    let run_id = env.latest_run()["run_id"].as_str().unwrap().to_string();

    let empty = TestEnv::new();
    let stale = TestEnv::new();
    stale.run_ok(&["history"]); // creates the database
    common::insert_run_row(&stale, "STALERUN", "job", "stale", 1, 1, 1, "boot");
    let valid = TestEnv::new();
    valid.write_config("[jobs.job]\ntimeout = \"1h\"\n");
    let invalid = TestEnv::new();
    invalid.write_config("[global]\ntypo_key = true\n");

    let cases: [(&TestEnv, &[&str], i32); 20] = [
        (&env, &["history"], 0),
        (&env, &["history", "--json"], 0),
        (&empty, &["history"], 0),
        (&empty, &["history", "--json"], 0),
        (&stale, &["status"], 0),
        (&stale, &["status", "--json"], 0),
        (&empty, &["status"], 0),
        (&empty, &["status", "--json"], 0),
        (&env, &["show", &run_id], 0),
        (&env, &["show", &run_id, "--stdout"], 0),
        (&env, &["show", &run_id, "--json"], 0),
        (&env, &["prune"], 0),
        (&env, &["prune", "--dry-run"], 0),
        (&valid, &["config", "validate"], 0),
        (&invalid, &["config", "validate"], 1),
        (&env, &["init", "--stdout"], 0),
        (&env, &["cron", "example"], 0),
        (&env, &["--help"], 0),
        (&env, &["--version"], 0),
        (&env, &["run", "--help"], 0),
    ];
    for (env, args, code) in cases {
        let cmd = || match args {
            // Clap answers these before it looks at any other argument.
            [.., "--help" | "--version"] => env.cmd_raw(args),
            _ => env.cmd(args),
        };
        let out = cmd().output().unwrap();
        assert_eq!(out.status.code(), Some(code), "{args:?}");
        assert!(!out.stdout.is_empty(), "{args:?} prints nothing");
        assert!(out.stderr.is_empty(), "{args:?}");

        assert_eq!(
            run_with(cmd(), full_disk()),
            (Some(1), DISK_FULL.to_string()),
            "{args:?} on a full disk"
        );
        assert_eq!(
            run_with(cmd(), closed_pipe()),
            (Some(code), String::new()),
            "{args:?} without a reader"
        );
    }
}

#[test]
fn a_failed_command_reports_only_its_own_error() {
    let env = TestEnv::new();
    let target = env.dir.path().join("taken");
    // The backup of the existing config cannot be written, after the wizard
    // has printed several lines.
    std::fs::write(&target, "").unwrap();
    std::fs::create_dir(env.dir.path().join("taken.bak")).unwrap();
    let mut cmd = env.cmd_raw(&["config", "wizard", "--config", target.to_str().unwrap()]);
    cmd.stdin(Stdio::null());
    let (code, err) = run_with(cmd, full_disk());
    assert_eq!(code, Some(1));
    assert!(err.starts_with("uatu: error: cannot back up "), "{err}");
    assert_eq!(err.lines().count(), 1, "{err}");
}

#[test]
fn a_reader_that_leaves_half_way_is_no_error() {
    let env = TestEnv::new();
    env.run_ok(&["run", "--name", "job", "--", "true"]);
    let mut sql = env.sql();
    let rows = sql.transaction().unwrap();
    rows.execute_batch("CREATE TEMP TABLE copy AS SELECT * FROM runs")
        .unwrap();
    for i in 0..100 {
        rows.execute("UPDATE copy SET run_id = ?1", [format!("COPY{i:022}")])
            .unwrap();
        rows.execute("INSERT INTO runs SELECT * FROM copy", [])
            .unwrap();
    }
    rows.commit().unwrap();

    for (args, first) in [
        (&["history", "--limit", "100"][..], "RUN ID"),
        (&["history", "--limit", "100", "--json"], "["),
    ] {
        let (reader, writer, size) = small_pipe();
        let whole = env.run_ok(args).stdout;
        assert!(whole.len() > 2 * size, "{args:?} fits into the pipe");

        let mut cmd = env.cmd(args);
        let child = cmd.stdout(writer).stderr(Stdio::piped()).spawn().unwrap();
        drop(cmd);
        let mut line = String::new();
        BufReader::with_capacity(1, reader)
            .read_line(&mut line)
            .unwrap();
        // The reader is gone now, and uatu cannot have written everything.
        let out = child.wait_with_output().unwrap();
        assert!(line.starts_with(first), "{line}");
        assert_eq!(out.status.code(), Some(0), "{args:?}");
        assert_eq!(String::from_utf8(out.stderr).unwrap(), "", "{args:?}");
    }
}

#[test]
fn output_that_stops_fitting_is_cut_once_and_reported() {
    let env = TestEnv::new();
    // Captured output without a final newline: it stays in the buffer of
    // stdout until uatu flushes it.
    env.run_ok(&["run", "--name", "job", "--", "printf", "a\\nlast"]);
    let run_id = env.latest_run()["run_id"].as_str().unwrap().to_string();
    let quit = env.dir.path().join("quit");
    std::fs::write(&quit, "7\n").unwrap();
    let show = || env.cmd(&["show", &run_id, "--stdout"]);
    let wizard = || {
        let mut cmd = env.cmd_raw(&["config", "wizard"]);
        cmd.stdin(std::fs::File::open(&quit).unwrap());
        cmd
    };

    for (cmd, last) in [
        (&show as &dyn Fn() -> Command, "\nlast"),
        (&wizard, "No changes written.\n"),
    ] {
        let whole = String::from_utf8(cmd().output().unwrap().stdout).unwrap();
        assert!(whole.ends_with(last), "{whole}");

        // For each line, a pipe with room for all but its last byte. Many a
        // later line is shorter and would still fit.
        let mut start = 0;
        for line in whole.split_inclusive('\n') {
            let end = start + line.len();
            let (mut reader, mut writer, size) = small_pipe();
            let held = size - (end - 1);
            writer.write_all(&vec![b'.'; held]).unwrap();
            assert_eq!(
                unsafe { libc::fcntl(writer.as_raw_fd(), libc::F_SETFL, libc::O_NONBLOCK) },
                0
            );
            let (code, err) = run_with(cmd(), writer);
            let mut got = Vec::new();
            reader.read_to_end(&mut got).unwrap();
            let got = String::from_utf8_lossy(&got[held..]);

            assert!(
                whole.starts_with(&*got) && (start..end).contains(&got.len()),
                "cut in {line:?}, got {got}"
            );
            assert_eq!(code, Some(1), "cut in {line:?}");
            assert_eq!(
                err,
                "uatu: error: cannot write to stdout: \
                 Resource temporarily unavailable (os error 11)\n"
            );
            start = end;
        }
    }
}

#[test]
fn work_is_finished_on_an_unwritable_stdout() {
    for (stdout, code, err) in [
        (full_disk as fn() -> Stdio, 1, DISK_FULL),
        (closed_pipe, 0, ""),
    ] {
        let expected = (Some(code), err.to_string());

        let env = TestEnv::new();
        let discord = FakeDiscord::start(vec![]);
        env.write_config(&format!(
            "[reporters.discord.one]\nwebhook_url = \"{url}\"\n\
             [reporters.discord.two]\nwebhook_url = \"{url}\"\n",
            url = discord.url()
        ));
        assert_eq!(run_with(env.cmd(&["notify", "test"]), stdout()), expected);
        assert_eq!(discord.hit_count(), 2, "both reporters are tested");

        env.run_ok(&["history"]); // creates the database
        common::insert_run_row(&env, "AGEDRUN1", "job", "success", 1, 1, 1, "boot");
        assert_eq!(run_with(env.cmd(&["prune"]), stdout()), expected);
        assert_eq!(env.history_json().as_array().unwrap().len(), 0);

        let target = env.dir.path().join("new.toml");
        let path = target.to_str().unwrap();
        let init = env.cmd_raw(&["init", "--path", path]);
        assert_eq!(run_with(init, stdout()), expected);
        let template = std::fs::read(&target).unwrap();
        assert_eq!(template, env.run_ok(&["init", "--stdout"]).stdout);

        // Answers every question, saves over the template, and sends a test.
        let script = env.dir.path().join("answers");
        std::fs::write(
            &script,
            format!("1\n1\ndefault\n{}\nn\n3\n6\ny\n", discord.url()),
        )
        .unwrap();
        let mut wizard = env.cmd_raw(&["config", "wizard", "--config", path]);
        wizard.stdin(std::fs::File::open(&script).unwrap());
        assert_eq!(run_with(wizard, stdout()), expected);
        let saved = std::fs::read_to_string(&target).unwrap();
        assert!(saved.contains(&discord.url()), "{saved}");
        let backup = std::fs::read(env.dir.path().join("new.toml.bak")).unwrap();
        assert_eq!(backup, template);
        assert_eq!(discord.hit_count(), 3, "the wizard sends its test");
    }
}

#[test]
fn a_prompt_is_shown_before_its_answer_is_read() {
    const PROMPT: &str = "Choose 1-7 [6]: ";
    let env = TestEnv::new();
    let mut child = env
        .cmd_raw(&["config", "wizard"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdout = child.stdout.take().unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut shown = Vec::new();
        let mut byte = [0];
        while !shown.ends_with(PROMPT.as_bytes()) && stdout.read(&mut byte).unwrap() == 1 {
            shown.push(byte[0]);
        }
        let _ = tx.send(shown);
    });
    let shown = rx.recv_timeout(Duration::from_secs(10));
    child.kill().unwrap();
    child.wait().unwrap();
    let shown = String::from_utf8(shown.expect("no prompt while uatu waits")).unwrap();
    assert!(shown.ends_with(PROMPT), "{shown}");
}
