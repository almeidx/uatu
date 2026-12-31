//! What uatu says about a config file it cannot use, or can use only in part.

mod common;

use std::path::Path;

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
