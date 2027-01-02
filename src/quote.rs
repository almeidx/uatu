//! How paths appear in one-line messages and in the commands these suggest.

use std::fmt::Write;
use std::os::unix::ffi::OsStrExt;
use std::path::Path;

/// `path` as text, unless it has control characters or is not UTF-8.
fn printable(path: &Path) -> Option<&str> {
    path.to_str().filter(|s| !s.contains(char::is_control))
}

/// `path` for a message: as it is, or quoted and escaped when it could break
/// the line.
pub fn one_line(path: &Path) -> String {
    match printable(path) {
        Some(s) => s.to_string(),
        None => format!("{path:?}"),
    }
}

/// `path` as one word of a POSIX shell command, on one line.
pub fn shell_word(path: &Path) -> String {
    if let Some(s) = printable(path) {
        return format!("'{}'", s.replace('\'', r"'\''"));
    }
    // Quotes keep a control character as it is, so `printf` has to write it.
    // Only newlines at the very end get lost this way.
    let mut word = String::from("\"$(printf '");
    for &b in path.as_os_str().as_bytes() {
        if b.is_ascii_alphanumeric() || b"/._".contains(&b) {
            word.push(char::from(b));
        } else {
            let _ = write!(word, "\\{b:03o}");
        }
    }
    word + "')\""
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn paths_for_messages() {
        for (path, shown, word) in [
            ("/etc/uatu.toml", "/etc/uatu.toml", "'/etc/uatu.toml'"),
            ("/a b/हिन्दी", "/a b/हिन्दी", "'/a b/हिन्दी'"),
            ("/it's $HOME", "/it's $HOME", r"'/it'\''s $HOME'"),
            ("/a\\n\nb", r#""/a\\n\nb""#, r#""$(printf '/a\134n\012b')""#),
            ("/a\nb", r#""/a\nb""#, r#""$(printf '/a\012b')""#),
            (
                "/\u{1b}%-'",
                r#""/\u{1b}%-'""#,
                r#""$(printf '/\033\045\055\047')""#,
            ),
        ] {
            assert_eq!(one_line(Path::new(path)), shown);
            assert_eq!(shell_word(Path::new(path)), word);
        }
    }
}
