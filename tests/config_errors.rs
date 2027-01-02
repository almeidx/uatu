//! What uatu says about a config file it cannot use, or can use only in part.

mod common;

use std::ffi::{OsStr, OsString};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::path::Path;
use std::process::{Command, Output, Stdio};
use std::time::Duration;

use common::TestEnv;

/// In every value that a test config must not give away.
const SECRET: &str = "SEKRIT";

/// `run`, then every command that reads the config next to existing state.
const COMMANDS: [&[&str]; 5] = [
    &["run", "--name", "j", "--", "sh", "-c", "echo out; exit 7"],
    &["flush"],
    &["prune"],
    &["history"],
    &["status"],
];

/// Every file below `dir`: the log, the database and its journal, the output.
fn files_containing(dir: &Path, needle: &str) -> Vec<std::path::PathBuf> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            found.extend(files_containing(&path, needle));
        } else if std::fs::read(&path)
            .unwrap()
            .windows(needle.len())
            .any(|w| w == needle.as_bytes())
        {
            found.push(path);
        }
    }
    found
}

#[test]
fn a_refused_config_is_explained_without_quoting_it() {
    let bad_smtp =
        |line: &str| format!("[reporters.smtp.s]\nhost = \"h\"\nfrom = \"f@x\"\n{line}\n");
    for (config, explained) in [
        (
            "[reporters.discord.d]\nwebhook_url = \"https://x/SEKRIT\n".to_string(),
            "line 2, column 32: invalid basic string",
        ),
        (
            bad_smtp("password = SEKRIT"),
            "line 4, column 12: string values must be quoted",
        ),
        (
            bad_smtp("recipients = [\"SEKRIT\""),
            "unclosed array, expected `]`",
        ),
        // Valid TOML, but too long for an integer.
        (
            bad_smtp("password = 123456789012345678901234"),
            "line 4, column 12: invalid type: integer, expected any valid TOML value",
        ),
        // The reporter's name is missing from the table header.
        (
            "[reporters.discord]\nwebhook_url = \"https://x/SEKRIT\"\n".to_string(),
            "[reporters.discord.webhook_url] is invalid and was ignored: \
             invalid type: string, expected struct DiscordCfg",
        ),
        (
            bad_smtp("password = [\"SEKRIT\"]"),
            "[reporters.smtp.s] is invalid and was ignored: \
             invalid type: sequence, expected a string in `password`",
        ),
        (
            bad_smtp("port = \"SEKRIT\""),
            "invalid type: string, expected u16 in `port`",
        ),
        (
            bad_smtp("port = 70000"),
            "invalid value: integer, expected u16 in `port`",
        ),
        (
            bad_smtp("tls = \"SEKRIT\""),
            "invalid smtp tls mode in `tls`",
        ),
        (
            "[reporters.smtp.s]\nhost = \"h\"\npassword = \"SEKRIT\"\n".to_string(),
            "missing field `from`",
        ),
        (
            "[jobs.j]\nenv = \"TOKEN=SEKRIT\"\n".to_string(),
            "[jobs.j] is invalid and was ignored: \
             invalid type: string, expected a map in `env`",
        ),
        (
            "[redaction]\nliterals = \"SEKRIT\"\n".to_string(),
            "[redaction] is invalid: \
             invalid type: string, expected a sequence in `literals`",
        ),
        (
            "[redaction]\nregex = [\"fine\", \"SEKRIT[\"]\n".to_string(),
            "rule 2 in [redaction].regex does not compile",
        ),
        // Too long to compile.
        (
            format!("[redaction]\nliterals = [\"{}\"]\n", SECRET.repeat(100_000)),
            "rule 1 in [redaction].literals does not compile",
        ),
        (
            format!(
                "[reporters.discord.d]\nwebhook_url = \"{}\"\n",
                SECRET.repeat(100_000)
            ),
            "the rule that hides a webhook URL or SMTP password does not compile",
        ),
        (
            "[global]\ndata_dir = [\"SEKRIT\"]\n".to_string(),
            "invalid type: sequence, expected a string in `data_dir`",
        ),
        // Looks like the end of a serde message.
        (
            "[retention]\nmax_age = \"3x, expected SEKRIT\"\n".to_string(),
            ": invalid duration in `max_age`",
        ),
        (
            "retention = \"SEKRIT\"\n".to_string(),
            ": invalid type: string, expected struct RetentionCfg",
        ),
        (
            "[log]\ntrim = \"SEKRIT\"\n".to_string(),
            "log.trim is not supported",
        ),
    ] {
        let env = TestEnv::new();
        env.write_config(&config);
        let config = &config[..config.len().min(120)];
        for args in COMMANDS {
            let (code, out, err) = env.run_code(args);
            assert!(!err.contains(SECRET), "{args:?} with {config}: {err}");
            // `flush` prints no warnings, only errors.
            if args[0] == "flush" && code == 0 {
                assert_eq!(err, "", "{config}");
            } else {
                assert!(err.contains(explained), "{args:?} with {config}: {err}");
                assert_eq!(err.lines().count(), 1, "{args:?} with {config}: {err}");
            }
            if args[0] == "run" {
                assert_eq!((code, out.as_str()), (7, "out\n"), "{config}");
            }
        }
        assert_eq!(
            files_containing(&env.state_dir(), SECRET),
            Vec::<std::path::PathBuf>::new(),
            "{config}"
        );
        let log = std::fs::read_to_string(env.state_dir().join("uatu.jsonl")).unwrap();
        assert!(log.contains(explained), "{config}: {log}");
    }
}

#[test]
fn validate_quotes_what_is_wrong() {
    for config in [
        "[reporters.discord.d]\nwebhook_url = \"https://x/SEKRIT\n",
        "[reporters.discord]\nwebhook_url = \"https://x/SEKRIT\"\n",
        "[redaction]\nliterals = \"SEKRIT\"\n",
        "[redaction]\nregex = [\"SEKRIT[\"]\n",
        "[retention]\nmax_age = \"SEKRIT\"\n",
        "[log]\ntrim = \"SEKRIT\"\n",
    ] {
        let env = TestEnv::new();
        env.write_config(config);
        let (code, out, err) = env.run_code(&["config", "validate"]);
        assert_eq!(code, 1, "{config}");
        assert!((out + &err).contains(SECRET), "{config}");
    }
}

#[test]
fn a_stored_delivery_error_does_not_quote_the_address() {
    for (addresses, explained) in [
        (
            "from = \"SEKRIT\"\nrecipients = [\"a@x\"]",
            "invalid from address: ",
        ),
        (
            "from = \"a@x\"\nrecipients = [\"a@x\", \"SEKRIT\"]",
            "invalid address 2 in recipients: ",
        ),
    ] {
        let env = TestEnv::new();
        env.write_config(&format!(
            "[notify]\nevents = [\"success\"]\nreporters = [\"smtp.s\"]\n\
             [reporters.smtp.s]\nhost = \"127.0.0.1\"\ntls = \"none\"\n{addresses}\n"
        ));
        env.run_ok(&["run", "--", "true"]);
        let error: String = env
            .sql()
            .query_row("SELECT last_error FROM deliveries", [], |r| r.get(0))
            .unwrap();
        assert!(error.starts_with(explained), "{error}");
        assert_eq!(
            files_containing(&env.state_dir(), SECRET),
            Vec::<std::path::PathBuf>::new()
        );
    }
}

/// Like `Command::output`, for a command that must not wait for anything.
fn output_soon(mut cmd: Command) -> Output {
    let mut child = cmd
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let ended = common::wait_until(Duration::from_secs(20), || {
        child.try_wait().unwrap().is_some()
    });
    if !ended {
        child.kill().unwrap();
    }
    let out = child.wait_with_output().unwrap();
    assert!(ended, "{cmd:?} hangs");
    out
}

fn text(bytes: Vec<u8>) -> String {
    String::from_utf8(bytes).unwrap()
}

/// Puts something that is not a config file at `path`.
type Obstruct = fn(path: &Path);

fn directory(path: &Path) {
    std::fs::create_dir_all(path).unwrap();
}

fn fifo(path: &Path) {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let made = Command::new("mkfifo").arg(path).status().unwrap();
    assert!(made.success());
}

/// The ways in which something can be in the way of a config file, and what
/// uatu says about each.
const OBSTACLES: [(Obstruct, &str); 4] = [
    (directory, "not a regular file"),
    (
        |path| {
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            symlink("/no/such/file", path).unwrap();
        },
        "uatu.toml is a symlink without a target",
    ),
    (
        |path| {
            let dir = path.parent().unwrap();
            std::fs::create_dir_all(dir.parent().unwrap()).unwrap();
            symlink("/no/such/dir", dir).unwrap();
        },
        "uatu is a symlink without a target",
    ),
    (
        |path| {
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            symlink(path, path).unwrap();
        },
        "(os error 40)", // ELOOP; the wording depends on the libc
    ),
];

/// `flush` refuses, `run` runs the job and warns, `history` and `validate` say
/// what is wrong. `flags` name the config file, or are empty for the default.
fn assert_unusable(env: &TestEnv, flags: &[&str], reason: &str) {
    let uatu = |args: &[&str], job: &[&str]| {
        let mut cmd = env.cmd_raw(args);
        if args[0] != "config" {
            cmd.arg("--data-dir").arg(env.state_dir());
        }
        let out = output_soon({
            cmd.args(flags).args(job);
            cmd
        });
        (out.status.code(), text(out.stdout), text(out.stderr))
    };
    let queued = || -> i64 {
        env.sql()
            .query_row(
                "SELECT COUNT(*) FROM deliveries WHERE state = 'queued'",
                [],
                |r| r.get(0),
            )
            .unwrap()
    };
    let before = queued();
    assert!(before > 0);

    for args in [&["flush"][..], &["prune"]] {
        let (code, _, err) = uatu(args, &[]);
        assert_eq!(code, Some(1), "{args:?}: {err}");
        assert!(err.contains(reason), "{args:?}: {err}");
    }
    let (code, _, err) = uatu(&["history"], &[]);
    assert_eq!(code, Some(0), "{err}");
    assert!(err.contains(reason), "{err}");
    let (code, out, err) = uatu(&["run"], &["--", "sh", "-c", "echo out; exit 7"]);
    assert_eq!((code, out.as_str()), (Some(7), "out\n"), "{err}");
    assert!(err.contains(reason), "{err}");
    let (code, _, err) = uatu(&["config", "validate"], &[]);
    assert_eq!(code, Some(1));
    assert!(err.contains(reason), "{err}");
    assert_eq!(queued(), before, "the alert waits for the repair");
}

/// A sandbox with one alert that is due.
fn env_with_queued_alert() -> TestEnv {
    let env = TestEnv::new();
    let server = common::FakeDiscord::start(vec![common::Behavior::Status(500)]);
    env.write_config(&format!(
        "[notify]\nevents = [\"failure\"]\nreporters = [\"discord.d\"]\n\
         [reporters.discord.d]\nwebhook_url = \"{}\"\n",
        server.url()
    ));
    env.run_code(&["run", "--", "false"]);
    std::fs::remove_file(env.config_path()).unwrap();
    env.sql()
        .execute("UPDATE deliveries SET next_attempt_ms = 1", [])
        .unwrap();
    env
}

#[test]
fn something_else_at_the_default_location_is_not_the_same_as_no_config() {
    for (obstruct, reason) in OBSTACLES {
        let env = env_with_queued_alert();
        obstruct(&env.xdg_config_target());
        assert_unusable(&env, &[], reason);
    }
}

#[test]
fn a_config_directory_that_cannot_be_searched_is_not_the_same_as_no_config() {
    let env = env_with_queued_alert();
    let config = env.xdg_config_target();
    let dir = config.parent().unwrap();
    std::fs::create_dir_all(dir).unwrap();
    let set_mode = |mode| std::fs::set_permissions(dir, PermissionsExt::from_mode(mode)).unwrap();
    set_mode(0o000);
    // Root can look into the directory anyway: there is nothing to check then.
    if std::fs::read_dir(dir).is_err() {
        assert_unusable(&env, &[], "Permission denied");
    }
    set_mode(0o700);
}

#[test]
fn a_config_flag_that_does_not_name_a_file_holds_nothing_up() {
    for (obstruct, reason) in OBSTACLES {
        let env = env_with_queued_alert();
        let path = env.dir.path().join("elsewhere/uatu/uatu.toml");
        obstruct(&path);
        assert_unusable(&env, &["--config", path.to_str().unwrap()], reason);
    }
    // Never ends.
    assert_unusable(
        &env_with_queued_alert(),
        &["--config", "/dev/zero"],
        "not a regular file",
    );
}

/// Runs a job with the secret in its command line and in its output, directly
/// and with `--shell`. Returns what uatu itself says, and the recorded run.
/// `flags` name the config file, or are empty for the default.
fn run_secret_jobs(env: &TestEnv, flags: &[&str]) -> [(String, serde_json::Value); 2] {
    const SCRIPT: &str = "echo SEKRIT; echo SEKRIT >&2; exit 7";
    [&["--", "sh", "-c", SCRIPT][..], &["--shell", "--", SCRIPT]].map(|job| {
        let mut cmd = env.cmd_raw(&["run", "--name", "j", "--data-dir"]);
        cmd.arg(env.state_dir()).args(flags).args(job);
        let out = output_soon(cmd);
        let err = text(out.stderr);
        assert_eq!(out.status.code(), Some(7), "{job:?}: {err}");
        assert_eq!(text(out.stdout), "SEKRIT\n", "{job:?}: {err}");
        let said = err.strip_suffix("SEKRIT\n").expect("the job's stderr");
        let run = env.latest_run();
        assert_eq!(run["status"], "failure", "{job:?}");
        assert_eq!(run["exit_code"], 7, "{job:?}");
        (said.to_string(), run)
    })
}

#[test]
fn nothing_that_needs_redaction_is_stored_under_an_unusable_config() {
    fn write(path: &Path, text: &[u8]) {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    }
    const RULES: &[u8] = b"[redaction]\nliterals = [\"SEKRIT\"]\n";
    let damaged: [(Obstruct, &str); 5] = [
        (
            |path| write(path, b"[redaction]\nliterals = [\"SEKRIT\"\n"),
            "invalid TOML in ",
        ),
        (|path| write(path, b"# \xff\n"), "valid UTF-8"),
        (
            |path| {
                write(path, RULES);
                std::fs::set_permissions(path, PermissionsExt::from_mode(0o000)).unwrap();
            },
            "Permission denied",
        ),
        (
            |path| {
                write(path, RULES);
                let dir = path.parent().unwrap();
                std::fs::set_permissions(dir, PermissionsExt::from_mode(0o000)).unwrap();
            },
            "Permission denied",
        ),
        (|_| (), "No such file"),
    ];
    for (damage, reason) in damaged.into_iter().chain(OBSTACLES) {
        for with_flag in [true, false] {
            let env = TestEnv::new();
            let path = env.xdg_config_target();
            damage(&path);
            // Root reads the file anyway: there is nothing to check then.
            if reason == "Permission denied" && std::fs::read(&path).is_ok() {
                continue;
            }
            // Nothing at the default location is no config at all.
            if reason == "No such file" && !with_flag {
                continue;
            }
            let flags = ["--config", path.to_str().unwrap()];
            let flags = if with_flag { &flags[..] } else { &[] };
            for (said, run) in run_secret_jobs(&env, flags) {
                let case = format!("{reason}, {flags:?}: {said}{run}");
                assert_eq!(said.lines().count(), 1, "{case}");
                assert!(said.contains(reason), "{case}");
                assert!(
                    said.contains("metadata-only (capture and reporters disabled)"),
                    "{case}"
                );
                for key in ["argv", "shell_cmd"] {
                    assert!(run[key].is_null(), "{case}");
                }
                for stream in ["stdout", "stderr"] {
                    assert_eq!(run[stream]["bytes_stored"], 0, "{case}");
                    assert!(run[stream]["path"].is_null(), "{case}");
                }
            }
            // A command that does not start leaves an error instead of output.
            let mut cmd = env.cmd_raw(&["run", "--name", "j", "--data-dir"]);
            cmd.arg(env.state_dir()).args(flags);
            cmd.args(["--", "/nonexistent/prog", "--pw=SEKRIT"]);
            assert_eq!(output_soon(cmd).status.code(), Some(127));
            let run = env.latest_run();
            let error = run["start_error"].as_str().expect("a start error");
            assert!(error.starts_with("cannot start command: "), "{error}");
            assert!(run["argv"].is_null(), "{run}");
            assert_eq!(
                files_containing(&env.state_dir(), SECRET),
                Vec::<std::path::PathBuf>::new(),
                "{reason}, {flags:?}"
            );
            let log = std::fs::read_to_string(env.state_dir().join("uatu.jsonl")).unwrap();
            assert!(log.contains(reason), "{log}");
            // The temporary directory must be removable again.
            let _ =
                std::fs::set_permissions(path.parent().unwrap(), PermissionsExt::from_mode(0o700));
        }
    }
}

#[test]
fn output_and_command_line_are_stored_without_a_config_and_with_a_usable_one() {
    let env = TestEnv::new();
    let default = env.xdg_config_target();
    let flag = env.config_path();
    let flags = ["--config", flag.to_str().unwrap()];
    let stored = |flags: &[&str], expected: &str| {
        let [(said, direct), (said_shell, shell)] = run_secret_jobs(&env, flags);
        assert_eq!(said + &said_shell, "", "{flags:?}");
        let script = format!("echo {expected}; echo {expected} >&2; exit 7");
        assert_eq!(direct["argv"], serde_json::json!(["sh", "-c", script]));
        assert_eq!(shell["shell_cmd"], script);
        for run in [direct, shell] {
            for stream in ["stdout", "stderr"] {
                let path = run[stream]["path"].as_str().expect("captured");
                let output = std::fs::read_to_string(path).unwrap();
                assert_eq!(output, format!("{expected}\n"), "{flags:?}");
            }
        }
    };

    stored(&[], SECRET);
    stored(&["--config", "/dev/null"], SECRET);
    std::fs::create_dir_all(default.parent().unwrap()).unwrap();
    for path in [&flag, &default] {
        std::fs::write(path, "[redaction]\nliterals = [\"SEKRIT\"]\n").unwrap();
    }
    stored(&flags, "[REDACTED]");
    stored(&[], "[REDACTED]");
}

#[test]
fn dev_null_is_an_empty_config() {
    let env = TestEnv::new();
    env.run_ok(&["run", "--", "true"]);
    for args in [&["flush"][..], &["history"], &["prune"]] {
        let mut cmd = env.cmd(args);
        cmd.args(["--config", "/dev/null"]);
        let out = output_soon(cmd);
        assert!(out.status.success(), "{args:?}");
        assert_eq!(text(out.stderr), "", "{args:?}");
    }
}

#[test]
fn the_wizard_asks_nothing_when_it_cannot_edit_the_file() {
    for obstruct in [directory, fifo] {
        let env = TestEnv::new();
        obstruct(&env.xdg_config_target());
        let out = output_soon(env.cmd_raw(&["config", "wizard"]));
        assert_eq!(out.status.code(), Some(1));
        assert_eq!(text(out.stdout), "");
        assert!(text(out.stderr).contains("not a regular file"));
    }
}

#[test]
fn inspection_without_a_usable_config_says_which_state_it_shows() {
    let env = TestEnv::new();
    let default = env.dir.path().join("xdg-state/uatu");
    env.write_config("[global]\ndata_dir = \"/somewhere/else\"\noops\n");
    let inspect = |args: &[&str]| {
        let mut cmd = env.cmd_raw(args);
        cmd.arg("--config").arg(env.config_path());
        let out = cmd.output().unwrap();
        (out.status.code(), text(out.stdout), text(out.stderr))
    };
    let shows = |err: &str| {
        assert!(err.contains("invalid TOML"), "{err}");
        assert!(err.contains(default.to_str().unwrap()), "{err}");
        assert!(err.contains("--data-dir"), "{err}");
        assert_eq!(err.lines().count(), 1, "{err}");
    };

    for args in [&["history"][..], &["status"], &["show", "ABCD"]] {
        let (code, out, err) = inspect(args);
        assert_eq!((code, out.as_str()), (Some(1), ""), "{args:?}: {err}");
        shows(&err);
        assert!(!default.exists(), "{args:?} created state");
    }
    // A directory without a database is no state either.
    std::fs::create_dir_all(&default).unwrap();
    assert_eq!(inspect(&["history"]).0, Some(1));
    assert_eq!(std::fs::read_dir(&default).unwrap().count(), 0);

    assert!(
        env.cmd_raw(&["run", "--name", "kept", "--", "true"])
            .status()
            .unwrap()
            .success()
    );
    let (code, out, err) = inspect(&["history"]);
    assert_eq!(code, Some(0), "{err}");
    assert!(out.contains("kept"), "{out}");
    shows(&err);

    // With --data-dir there is nothing to guess.
    let (code, _, err) = env.run_code(&["history"]);
    assert_eq!(code, 0, "{err}");
    assert!(!err.contains("--data-dir"), "{err}");
}

#[test]
fn the_suggested_command_works_for_every_file_name() {
    let env = TestEnv::new();
    for name in [
        &b"plain.toml"[..],
        b"with space",
        b"it's",
        b"$HOME `id` \"x\" \\",
        b"line\nbreak",
        b"\x1b[31m%s'",
        b"not \xff utf-8",
        b"-dash",
    ] {
        let path = env.dir.path().join(OsStr::from_bytes(name));
        std::fs::write(&path, "oops = [").unwrap();
        let mut flush = env.cmd(&["flush"]);
        let mut flag = OsString::from("--config=");
        // Relative, so that the name can start with a dash.
        flag.push(OsStr::from_bytes(name));
        let out = flush.arg(flag).current_dir(&env.dir).output().unwrap();
        let err = text(out.stderr);
        assert_eq!(err.lines().count(), 1, "{err}");
        assert!(!err.trim_end().contains(char::is_control), "{err:?}");
        let (_, hint) = err.split_once("see `uatu ").expect("a suggested command");
        let hint = hint.trim_end().strip_suffix('`').unwrap();
        let out = Command::new("sh")
            .args(["-c", &format!("{} {hint}", common::uatu_bin())])
            .current_dir(&env.dir)
            .output()
            .unwrap();
        assert_eq!(
            text(out.stdout),
            format!("validating {}\n", String::from_utf8_lossy(name)),
            "{hint}"
        );
        assert!(text(out.stderr).contains("invalid TOML"), "{hint}");
    }
}

#[test]
fn a_config_can_come_from_a_slow_pipe() {
    let server = common::FakeDiscord::start(vec![]);
    let config = format!(
        "[notify]\nevents = [\"failure\"]\nreporters = [\"discord.d\"]\n\
         [reporters.discord.d]\nwebhook_url = \"{}\"\n",
        server.url()
    );
    let (start, end) = config.split_at(config.len() / 2);
    let env = TestEnv::new();
    let write = "printf %s \"$START\"; sleep 0.3; printf %s \"$END\"";
    let state = env.state_dir();
    let uatu = |script: String| {
        let mut cmd = Command::new("sh");
        cmd.args(["-c", &script])
            .env("START", start)
            .env("END", end)
            .env("UATU", common::uatu_bin())
            .env("STATE", &state)
            .env("FIFO", env.dir.path().join("fifo"));
        let out = output_soon(cmd);
        (out.status.code(), text(out.stdout), text(out.stderr))
    };
    let run = "run --data-dir \"$STATE\"";
    let job = "-- sh -c 'echo out; exit 7'";

    let ran = (Some(7), "out\n".to_string(), String::new());
    assert_eq!(
        uatu(format!(
            "({write}) | \"$UATU\" {run} --config /dev/stdin {job}"
        )),
        ran
    );
    assert_eq!(server.hit_count(), 1, "the alert is sent");
    assert_eq!(
        uatu(format!(
            "mkfifo \"$FIFO\"; ({write}) > \"$FIFO\" & \
             while [ ! -p \"$FIFO\" ]; do sleep 0.01; done; \
             \"$UATU\" {run} --config \"$FIFO\" {job}"
        )),
        ran
    );
    assert_eq!(server.hit_count(), 2, "the alert is sent");

    let (code, out, err) = uatu(format!(
        "({write}) | \"$UATU\" config validate --config /dev/stdin"
    ));
    assert_eq!(code, Some(0), "{err}");
    assert!(out.contains("config OK"), "{out}");
}

#[test]
fn a_config_pipe_that_does_not_end_does_not_keep_the_job_waiting() {
    let env = env_with_queued_alert();
    // First nobody writes, then someone does but never closes.
    let check = |writes: bool, args: &[&str], job: &[&str]| {
        let path = env.dir.path().join(format!("fifo-{writes}-{}", args[0]));
        fifo(&path);
        let _writer = writes.then(|| {
            // Opened for reading too, because opening must not wait here.
            let mut open = std::fs::File::options();
            let mut writer = open.read(true).write(true).open(&path).unwrap();
            std::io::Write::write_all(&mut writer, b"[log]\n").unwrap();
            writer
        });
        let mut cmd = env.cmd(args);
        cmd.arg("--config").arg(&path).args(job);
        let out = output_soon(cmd);
        let err = text(out.stderr);
        assert!(err.contains("the pipe did not end within 5s"), "{err}");
        (out.status.code(), text(out.stdout))
    };
    std::thread::scope(|scope| {
        for writes in [false, true] {
            scope.spawn(move || {
                let job = ["--", "sh", "-c", "echo out; exit 7"];
                let ran = (Some(7), "out\n".to_string());
                assert_eq!(check(writes, &["run"], &job), ran);
            });
            scope.spawn(move || {
                assert_eq!(check(writes, &["flush"], &[]), (Some(1), String::new()));
            });
        }
    });
    let queued: i64 = env
        .sql()
        .query_row(
            "SELECT COUNT(*) FROM deliveries WHERE state = 'queued'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(queued, 1);
}

#[test]
fn the_job_does_not_read_the_rest_of_a_refused_config() {
    let env = TestEnv::new();
    let on_stdin = |write: &str| {
        let mut cmd = Command::new("sh");
        cmd.args([
            "-c",
            &format!("({write}) | \"$UATU\" run --data-dir \"$STATE\" --config /dev/stdin -- cat"),
        ])
        .env("UATU", common::uatu_bin())
        .env("STATE", env.state_dir());
        let out = output_soon(cmd);
        (text(out.stdout), text(out.stderr))
    };
    for (write, reason) in [
        ("echo '[log]'; sleep 6; echo '# rest'", "did not end within"),
        (
            "head -c 3000000 /dev/zero | tr '\\0' '#'; echo rest",
            "more than 1MiB",
        ),
    ] {
        let (job_read, err) = on_stdin(write);
        assert!(err.contains(reason), "{err}");
        assert_eq!(job_read.len(), 0, "{reason}");
    }
}

#[test]
fn the_job_keeps_its_stdin_when_another_pipe_is_refused() {
    let env = TestEnv::new();
    let mut cmd = Command::new("sh");
    // Not UTF-8, so the config is refused at its end, without waiting.
    cmd.args([
        "-c",
        "printf '\\377' | { printf 'for the job' | \
         \"$UATU\" run --data-dir \"$STATE\" --config /dev/fd/3 -- cat; } 3<&0",
    ])
    .env("UATU", common::uatu_bin())
    .env("STATE", env.state_dir());
    let out = output_soon(cmd);
    let err = text(out.stderr);
    assert!(err.contains("cannot read config"), "{err}");
    assert_eq!(text(out.stdout), "for the job", "{err}");
}

#[test]
fn a_path_does_not_break_the_message_about_it() {
    let env = TestEnv::new();
    env.run_ok(&["run", "--", "true"]);
    let not_a_file = env.dir.path().join("no\nfile");
    directory(&not_a_file);
    let dangling = env.dir.path().join("no\nlink");
    symlink("nowhere", &dangling).unwrap();
    for (path, shown) in [(not_a_file, r"/no\nfile"), (dangling, r"/no\nlink")] {
        for args in [&["flush"][..], &["history"], &["config", "validate"]] {
            let mut cmd = env.cmd(args);
            let out = cmd.arg("--config").arg(&path).output().unwrap();
            let err = text(out.stderr);
            assert_eq!(err.lines().count(), 1, "{args:?}: {err}");
            assert!(err.contains("cannot read config"), "{args:?}: {err}");
            assert!(err.contains(shown), "{args:?}: {err}");
        }
    }
}

#[test]
fn validate_reports_a_missing_file_like_any_other_read_error() {
    let env = TestEnv::new();
    let (code, out, err) = env.run_code(&["config", "validate", "--config", "/no/such/uatu.toml"]);
    assert_eq!(code, 1);
    assert_eq!(out, "validating /no/such/uatu.toml\n");
    assert_eq!(
        err,
        "error: cannot read /no/such/uatu.toml: No such file or directory (os error 2)\n"
    );
}
