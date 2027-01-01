//! Integration tests: what commands do when their own output cannot be written.

mod common;

use common::{FakeDiscord, TestEnv, set_limit};
use std::io::{BufRead, BufReader, PipeReader, PipeWriter, Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::process::CommandExt;
use std::process::{Command, Stdio};
use std::time::Duration;

const DISK_FULL: &str =
    "uatu: error: cannot write to stdout: No space left on device (os error 28)\n";

const PIPE_FULL: &str = "uatu: error: cannot write to stdout: \
     Resource temporarily unavailable (os error 11)";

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

/// A non-blocking pipe that takes only `room` more bytes, and how many bytes
/// it already holds.
fn pipe_with_room(room: usize) -> (PipeReader, PipeWriter, usize) {
    let (reader, mut writer, size) = small_pipe();
    let held = size - room;
    writer.write_all(&vec![b'.'; held]).unwrap();
    set_nonblocking(&writer);
    (reader, writer, held)
}

fn set_nonblocking(fd: &impl AsRawFd) {
    let set = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_SETFL, libc::O_NONBLOCK) };
    assert_eq!(set, 0);
}

/// Exit code of a child that must end by itself.
fn ends(child: &mut std::process::Child) -> Option<i32> {
    let mut status = None;
    if !common::wait_until(Duration::from_secs(10), || {
        status = child.try_wait().unwrap();
        status.is_some()
    }) {
        child.kill().unwrap();
        child.wait().unwrap();
        panic!("uatu goes on without a stdout");
    }
    status.unwrap().code()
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
fn a_long_last_line_is_printed_whole() {
    let env = TestEnv::new();
    // More than fits into the buffer that stdout keeps for an open line.
    let line = "x".repeat(5000);
    env.run_ok(&["run", "--", "printf", "a\\n%s", &line]);
    let run_id = env.latest_run()["run_id"].as_str().unwrap().to_string();
    let out = env.run_ok(&["show", &run_id, "--stdout"]).stdout;
    assert!(out.ends_with(format!("--- stdout ---\na\n{line}").as_bytes()));
}

#[test]
fn the_wizard_writes_nothing_once_its_questions_are_not_shown() {
    for config in [None, Some("[jobs.a]\ntimeout = \"1h\"\n"), Some("[broken")] {
        // Answers that would save the config, and answers that never end.
        for (input, stdout, error) in [
            ("", full_disk(), "No space left on device (os error 28)"),
            ("", closed_pipe(), "Broken pipe (os error 32)"),
            ("x", full_disk(), "No space left on device (os error 28)"),
            ("x", closed_pipe(), "Broken pipe (os error 32)"),
        ] {
            let env = TestEnv::new();
            if let Some(config) = config {
                env.write_config(config);
            }
            let (code, err) = wizard_on_endless_input(&env, input, stdout);
            assert_eq!(code, Some(1), "{input:?} {config:?}");
            assert!(
                err.ends_with(&format!(
                    "uatu: error: cannot write to stdout: {error}; no changes written\n"
                )),
                "{err}"
            );
            assert_eq!(err.matches("uatu: error:").count(), 1, "{err}");
            assert_untouched(&env, config);
        }
    }
}

/// `config wizard` for the config of `env`, answered with `line` for ever.
fn wizard_on_endless_input(env: &TestEnv, line: &str, stdout: Stdio) -> (Option<i32>, String) {
    let mut yes = Command::new("yes")
        .arg(line)
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let target = env.config_path();
    let mut child = env
        .cmd_raw(&["config", "wizard", "--config", target.to_str().unwrap()])
        .stdin(yes.stdout.take().unwrap())
        .stdout(stdout)
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let code = ends(&mut child);
    yes.wait().unwrap(); // its reader is gone
    let mut err = String::new();
    child.stderr.unwrap().read_to_string(&mut err).unwrap();
    (code, err)
}

fn assert_untouched(env: &TestEnv, config: Option<&str>) {
    let saved = std::fs::read_to_string(env.config_path()).ok();
    assert_eq!(saved.as_deref(), config);
    let files = std::fs::read_dir(env.dir.path()).unwrap().count();
    assert_eq!(files, usize::from(config.is_some()), "no backup either");
}

#[test]
fn the_wizard_ends_when_its_reader_leaves_half_way() {
    let env = TestEnv::new();
    let (reader, writer, _) = small_pipe();
    let reading = std::thread::spawn(move || {
        let mut line = String::new();
        BufReader::with_capacity(1, reader)
            .read_line(&mut line)
            .unwrap();
        line
    });
    let (code, err) = wizard_on_endless_input(&env, "x", writer.into());
    assert_eq!(reading.join().unwrap(), "uatu interactive configuration\n");
    assert_eq!(code, Some(1));
    assert_eq!(
        err,
        "uatu: error: cannot write to stdout: Broken pipe (os error 32); no changes written\n"
    );
    assert_untouched(&env, None);
}

/// Both ends of a new terminal: what is written to the second can be read from
/// the first.
fn terminal() -> (std::fs::File, std::fs::File) {
    use std::os::fd::FromRawFd;
    let (mut master, mut slave) = (0, 0);
    let opened = unsafe {
        libc::openpty(
            &mut master,
            &mut slave,
            std::ptr::null_mut(),
            std::ptr::null_mut(),
            std::ptr::null_mut(),
        )
    };
    assert_eq!(opened, 0);
    let file = |fd| unsafe { std::fs::File::from_raw_fd(fd) };
    (file(master), file(slave))
}

#[test]
fn the_terminal_wizard_ends_when_stdout_fails() {
    let env = TestEnv::new();
    let config = "[jobs.a]\ntimeout = \"1h\"\n";
    env.write_config(config);
    let (mut screen, tty) = terminal();
    // A terminal that refuses output, like one stopped with Ctrl-S.
    let (_stopped_screen, stopped) = terminal();
    assert_eq!(
        unsafe { libc::tcflow(stopped.as_raw_fd(), libc::TCOOFF) },
        0
    );
    set_nonblocking(&stopped);

    let target = env.config_path();
    let mut child = env
        .cmd_raw(&["config", "wizard", "--config", target.to_str().unwrap()])
        .stdin(tty.try_clone().unwrap())
        .stdout(stopped)
        .stderr(tty)
        .spawn()
        .unwrap();
    let code = ends(&mut child);
    let mut shown = [0; 4096];
    let n = screen.read(&mut shown).unwrap();
    assert_eq!(
        String::from_utf8_lossy(&shown[..n]),
        format!("{PIPE_FULL}; no changes written\r\n")
    );
    assert_eq!(code, Some(1));
    assert_untouched(&env, Some(config));
}

#[test]
fn the_wizard_finishes_saving_when_stdout_fails_after_the_last_question() {
    let env = TestEnv::new();
    let discord = FakeDiscord::start(vec![]);
    let original = format!(
        "# kept in the backup\n[reporters.discord.one]\nwebhook_url = \"{}\"\n",
        discord.url()
    );
    let answers = env.dir.path().join("answers");
    std::fs::write(&answers, "6\ny\n").unwrap();
    let wizard = || {
        env.write_config(&original);
        let target = env.config_path();
        let mut cmd = env.cmd_raw(&["config", "wizard", "--config", target.to_str().unwrap()]);
        cmd.stdin(std::fs::File::open(&answers).unwrap());
        cmd
    };
    let whole = String::from_utf8(wizard().output().unwrap().stdout).unwrap();
    let saved = std::fs::read(env.config_path()).unwrap();
    assert_ne!(saved, original.as_bytes());
    assert_eq!(discord.hit_count(), 1);
    std::fs::remove_file(env.dir.path().join("uatu.toml.bak")).unwrap();

    let questions = whole.find("Backed up").unwrap();
    let (_reader, writer, _) = pipe_with_room(questions);
    let (code, err) = run_with(wizard(), writer);
    assert_eq!((code, err), (Some(1), format!("{PIPE_FULL}\n")));
    assert_eq!(std::fs::read(env.config_path()).unwrap(), saved);
    let backup = std::fs::read_to_string(env.dir.path().join("uatu.toml.bak")).unwrap();
    assert_eq!(backup, original);
    assert_eq!(discord.hit_count(), 2, "the test is sent");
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
    // Adds a fixed line that is longer than the one after it.
    env.sql()
        .execute("UPDATE runs SET timeout_fired = 1", [])
        .unwrap();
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
            let (mut reader, writer, held) = pipe_with_room(end - 1);
            let (code, err) = run_with(cmd(), writer);
            let mut got = Vec::new();
            reader.read_to_end(&mut got).unwrap();
            let got = String::from_utf8_lossy(&got[held..]);

            assert!(
                whole.starts_with(&*got) && (start..end).contains(&got.len()),
                "cut in {line:?}, got {got}"
            );
            assert_eq!(code, Some(1), "cut in {line:?}");
            assert!(err.starts_with(PIPE_FULL), "{err}");
            assert_eq!(err.lines().count(), 1, "{err}");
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
    }
}

#[test]
fn a_file_at_its_size_limit_is_reported_like_a_full_disk() {
    // More than the state directory needs.
    const LIMIT: u64 = 64 << 20;
    let env = TestEnv::new();
    let discord = FakeDiscord::start(vec![]);
    env.write_config(&format!(
        "[reporters.discord.one]\nwebhook_url = \"{url}\"\n\
         [reporters.discord.two]\nwebhook_url = \"{url}\"\n",
        url = discord.url()
    ));
    env.run_ok(&["run", "--name", "job", "--", "true"]);

    let path = env.dir.path().join("stdout");
    for room in [0, 5] {
        for mut cmd in [
            env.cmd(&["history"]),
            env.cmd_raw(&["--help"]),
            env.cmd(&["notify", "test"]),
        ] {
            let what = format!("{cmd:?} with room for {room} bytes");
            std::fs::File::create(&path)
                .unwrap()
                .set_len(LIMIT - room)
                .unwrap();
            let file = std::fs::OpenOptions::new().append(true).open(&path);
            unsafe {
                cmd.pre_exec(|| set_limit(LIMIT, |max| libc::setrlimit(libc::RLIMIT_FSIZE, max)));
            }
            assert_eq!(
                run_with(cmd, file.unwrap()),
                (
                    Some(1),
                    "uatu: error: cannot write to stdout: File too large (os error 27)\n".into()
                ),
                "{what}"
            );
            assert_eq!(std::fs::metadata(&path).unwrap().len(), LIMIT, "{what}");
        }
    }
    assert_eq!(discord.hit_count(), 4, "both reporters are tested");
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
