//! Redaction engine.
//!
//! Rules apply per line on raw bytes (`regex::bytes`); no UTF-8 validity is
//! assumed. Captured output is redacted in blocks of whole lines, with the
//! same result as line by line. An unfinished line is held back until its end
//! arrives, up to 1 MiB; longer newline-less output is processed in fragments
//! of about that size (a secret straddling a fragment boundary can escape
//! redaction — documented limitation). Redaction never touches the raw
//! passthrough.

use std::borrow::Cow;

pub const REPLACEMENT: &[u8] = b"[REDACTED]";
pub const LINE_BUF_CAP: usize = 1 << 20; // 1 MiB

pub struct Redactor {
    rules: Vec<Rule>,
}

struct Rule {
    regex: regex::bytes::Regex,
    /// The rule has no `^`, `$`, `\b` or the like, so whether some text matches
    /// does not depend on what surrounds it.
    context_free: bool,
}

impl Rule {
    fn new(regex: regex::bytes::Regex) -> Rule {
        let mut parser = regex_syntax::ParserBuilder::new().utf8(false).build();
        let context_free = parser
            .parse(regex.as_str())
            .is_ok_and(|hir| hir.properties().look_set().is_empty());
        Rule {
            regex,
            context_free,
        }
    }

    /// `lines` with every match inside a line replaced, or `None` without one.
    fn redact_lines(&self, lines: &[u8]) -> Option<Vec<u8>> {
        // One search instead of one per line. A match may still be one that
        // crosses a line end and does not count.
        if self.context_free && !self.regex.is_match(lines) {
            return None;
        }
        let mut out = Vec::new();
        let mut copied = 0;
        let mut line_start = 0;
        for line in lines.split_inclusive(|&b| b == b'\n') {
            let content = line.strip_suffix(b"\n").unwrap_or(line);
            for m in self.regex.find_iter(content) {
                out.extend_from_slice(&lines[copied..line_start + m.start()]);
                out.extend_from_slice(REPLACEMENT);
                copied = line_start + m.end();
            }
            line_start += line.len();
        }
        if out.is_empty() {
            return None;
        }
        out.extend_from_slice(&lines[copied..]);
        Some(out)
    }
}

impl Redactor {
    /// Build from configured literals, regex patterns, and auto-derived
    /// secrets (webhook URLs, SMTP passwords). Any invalid pattern
    /// is an error: the caller must then run metadata-only.
    pub fn new(
        literals: &[String],
        patterns: &[String],
        auto_secrets: &[String],
    ) -> Result<Redactor, String> {
        let mut rules = Vec::new();
        for lit in literals.iter().chain(auto_secrets.iter()) {
            if lit.is_empty() {
                continue;
            }
            let escaped = regex::escape(lit);
            rules.push(
                regex::bytes::Regex::new(&escaped)
                    .map_err(|e| format!("invalid literal rule {lit:?}: {e}"))?,
            );
        }
        for pat in patterns {
            rules.push(
                regex::bytes::Regex::new(pat)
                    .map_err(|e| format!("invalid redaction regex {pat:?}: {e}"))?,
            );
        }
        let rules = rules.into_iter().map(Rule::new).collect();
        Ok(Redactor { rules })
    }

    /// A redactor with no rules (configless mode, oplog fallback).
    pub fn empty() -> Redactor {
        Redactor { rules: Vec::new() }
    }

    pub fn redact_bytes<'a>(&self, line: &'a [u8]) -> Cow<'a, [u8]> {
        let mut out = Cow::Borrowed(line);
        for Rule { regex, .. } in &self.rules {
            if regex.is_match(&out) {
                out = Cow::Owned(regex.replace_all(&out, REPLACEMENT).into_owned());
            }
        }
        out
    }

    /// Like `redact_bytes` on each line of a block, newlines excluded.
    pub fn redact_lines<'a>(&self, lines: &'a [u8]) -> Cow<'a, [u8]> {
        let mut out = Cow::Borrowed(lines);
        for rule in &self.rules {
            if let Some(redacted) = rule.redact_lines(&out) {
                out = Cow::Owned(redacted);
            }
        }
        out
    }

    pub fn redact_str(&self, s: &str) -> String {
        String::from_utf8_lossy(&self.redact_bytes(s.as_bytes())).into_owned()
    }
}

/// Cuts a byte stream at line ends for redaction, capping the assembly buffer.
/// `emit(bytes, complete)` receives one or more whole lines, newlines included,
/// at most once per pushed chunk; `complete == false` means a part of a line: a
/// cap-sized fragment or final unterminated data.
pub struct LineAssembler {
    buf: Vec<u8>,
    cap: usize,
}

impl LineAssembler {
    pub fn new(cap: usize) -> LineAssembler {
        LineAssembler {
            buf: Vec::new(),
            cap,
        }
    }

    pub fn push(&mut self, mut data: &[u8], emit: &mut dyn FnMut(&[u8], bool)) {
        if let Some(last_nl) = data.iter().rposition(|&b| b == b'\n') {
            let (lines, rest) = data.split_at(last_nl + 1);
            if self.buf.is_empty() {
                emit(lines, true);
            } else {
                self.buf.extend_from_slice(lines);
                emit(&self.buf, true);
                self.buf.clear();
            }
            data = rest;
        }
        self.buf.extend_from_slice(data);
        if self.buf.len() >= self.cap {
            emit(&self.buf, false);
            self.buf.clear();
        }
    }

    pub fn finish(mut self, emit: &mut dyn FnMut(&[u8], bool)) {
        if !self.buf.is_empty() {
            emit(&self.buf, false);
            self.buf.clear();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn collect(r: &Redactor, input: &[u8], cap: usize) -> Vec<u8> {
        let mut out = Vec::new();
        let mut asm = LineAssembler::new(cap);
        let mut emit = |lines: &[u8], _| out.extend_from_slice(&r.redact_lines(lines));
        asm.push(input, &mut emit);
        asm.finish(&mut emit);
        out
    }

    #[test]
    fn literal_redaction() {
        let r = Redactor::new(&["hunter2".into()], &[], &[]).unwrap();
        assert_eq!(
            r.redact_bytes(b"pass is hunter2 ok").as_ref(),
            b"pass is [REDACTED] ok"
        );
    }

    #[test]
    fn regex_redaction() {
        let r = Redactor::new(&[], &[r"password=\S+".into()], &[]).unwrap();
        assert_eq!(
            r.redact_bytes(b"x password=abc123 y").as_ref(),
            b"x [REDACTED] y"
        );
    }

    #[test]
    fn auto_secret_redaction() {
        let r = Redactor::new(
            &[],
            &[],
            &["https://discord.com/api/webhooks/123/tok".into()],
        )
        .unwrap();
        assert_eq!(
            r.redact_str("url is https://discord.com/api/webhooks/123/tok end"),
            "url is [REDACTED] end"
        );
    }

    #[test]
    fn invalid_regex_is_error() {
        assert!(Redactor::new(&[], &["[unclosed".into()], &[]).is_err());
    }

    #[test]
    fn binary_bytes_are_safe() {
        let r = Redactor::new(&["secret".into()], &[], &[]).unwrap();
        let input = b"\xff\xfe secret \x00\x01\nplain\n";
        let out = collect(&r, input, LINE_BUF_CAP);
        assert_eq!(out, b"\xff\xfe [REDACTED] \x00\x01\nplain\n".to_vec());
    }

    #[test]
    fn a_block_is_redacted_like_its_single_lines() {
        // `b` puts text into the output that later rules see.
        let rules = [
            "a+",
            "^a",
            "b$",
            r"\ba",
            r"\Ab",
            r"a\z",
            r"\s+",
            "[^b]+",
            r"(?s)a.b",
            "x*",
            "a\nb",
            r"\[RED",
            "b",
            r"(?mR)\r$",
        ];
        let blocks: [&[u8]; 8] = [
            b"a\nb\n",
            b"ab\nba\nxa b\n",
            b"\n\na \n\n",
            b"b a\n a",
            b"no match here\n",
            b"\xffa\r\nb\xff\n",
            b"\n",
            b"a",
        ];
        for first in rules {
            for second in rules {
                let r = Redactor::new(&[], &[first.into(), second.into()], &[]).unwrap();
                for block in blocks {
                    let mut lines = Vec::new();
                    for line in block.split_inclusive(|&b| b == b'\n') {
                        let content = line.strip_suffix(b"\n");
                        lines.extend_from_slice(&r.redact_bytes(content.unwrap_or(line)));
                        lines.extend(content.map(|_| b'\n'));
                    }
                    assert_eq!(
                        r.redact_lines(block).as_ref(),
                        lines,
                        "{first:?}, {second:?} on {:?}",
                        String::from_utf8_lossy(block)
                    );
                }
            }
        }
    }

    #[test]
    fn a_match_at_the_end_of_a_large_block_is_redacted() {
        let r = Redactor::new(&["hunter2".into()], &[], &[]).unwrap();
        let clean = "nothing to hide\n".repeat(8192);
        let block = format!("{clean}pass hunter2\n");
        let redacted = format!("{clean}pass [REDACTED]\n");
        assert!(r.redact_lines(block.as_bytes()) == redacted.as_bytes());
    }

    #[test]
    fn whole_lines_of_a_chunk_are_emitted_together() {
        let mut asm = LineAssembler::new(10);
        let mut emitted: Vec<Vec<u8>> = Vec::new();
        let mut emit = |lines: &[u8], _| emitted.push(lines.to_vec());
        asm.push(b"a\n\nb\nc", &mut emit);
        asm.push(b"d\ne\n", &mut emit);
        asm.finish(&mut emit);
        assert_eq!(emitted, [b"a\n\nb\n".to_vec(), b"cd\ne\n".to_vec()]);
    }

    #[test]
    fn fragment_cap_splits_long_lines() {
        let mut asm = LineAssembler::new(10);
        let mut emitted: Vec<(Vec<u8>, bool)> = Vec::new();
        let mut emit = |line: &[u8], complete: bool| emitted.push((line.to_vec(), complete));
        asm.push(b"01234", &mut emit);
        asm.push(b"56789", &mut emit);
        asm.push(b"abc\nrest", &mut emit);
        asm.finish(&mut emit);
        assert_eq!(
            emitted,
            vec![
                (b"0123456789".to_vec(), false),
                (b"abc\n".to_vec(), true),
                (b"rest".to_vec(), false),
            ]
        );
    }

    #[test]
    fn empty_literals_skipped() {
        let r = Redactor::new(&[String::new()], &[], &[]).unwrap();
        assert_eq!(r.redact_bytes(b"abc").as_ref(), b"abc");
    }
}
