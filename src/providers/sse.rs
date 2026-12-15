//! Incremental Server-Sent Events parser.
//!
//! Bytes arrive in arbitrary pieces. Lines end with CR, LF or CRLF, as the
//! SSE format allows, and are split on raw bytes (UTF-8 continuation bytes
//! are never CR or LF), so a character split across reads is decoded only
//! once its line is complete. A CR at the end of one read may be followed
//! by the LF of a CRLF in the next; that LF does not start an empty line.

#[derive(Debug, PartialEq)]
pub enum SseItem {
    /// The joined `data` lines of one event.
    Data(String),
    Comment(String),
}

#[derive(Debug, PartialEq)]
pub enum SseError {
    InvalidUtf8,
    /// A line or an event's joined data exceeds `MAX_EVENT` bytes.
    TooLarge,
}

/// Upper bound in bytes for one line and for one event's joined data. The
/// limit counts payload bytes only, so it does not depend on how reads split
/// the stream. Recording splits large deltas further.
pub const MAX_EVENT: usize = 8 << 20;
/// Longest field prefix a line may carry on top of the payload (`data: `).
const FIELD_ALLOWANCE: usize = 16;
const MAX_LINE: usize = MAX_EVENT + FIELD_ALLOWANCE;

#[derive(Default)]
pub struct SseParser {
    buf: Vec<u8>,
    data: Option<String>,
    started: bool,
    /// The previous line ended with CR; a leading LF belongs to it.
    after_cr: bool,
}

impl SseParser {
    pub fn new() -> Self {
        Self::default()
    }

    /// Items completed before an error stay in `out`.
    pub fn push(&mut self, bytes: &[u8], out: &mut Vec<SseItem>) -> Result<(), SseError> {
        self.buf.extend_from_slice(bytes);
        if !self.started {
            // A byte order mark may only open the stream; strip it once.
            const BOM: &[u8] = b"\xef\xbb\xbf";
            if self.buf.len() < BOM.len() && BOM.starts_with(&self.buf) {
                return Ok(());
            }
            if self.buf.starts_with(BOM) {
                self.buf.drain(..BOM.len());
            }
            self.started = true;
        }
        let mut start = 0;
        loop {
            if self.after_cr && start < self.buf.len() {
                if self.buf[start] == b'\n' {
                    start += 1;
                }
                self.after_cr = false;
            }
            let Some(pos) = self.buf[start..]
                .iter()
                .position(|&b| b == b'\n' || b == b'\r')
            else {
                break;
            };
            let end = start + pos;
            let line_len = end - start;
            let line = match std::str::from_utf8(&self.buf[start..end]) {
                Ok(l) => l,
                Err(_) => {
                    self.buf.drain(..end);
                    return Err(SseError::InvalidUtf8);
                }
            };
            if line_len > MAX_LINE {
                self.buf.drain(..end);
                return Err(SseError::TooLarge);
            }
            let parsed = Self::line(&mut self.data, line, out);
            self.after_cr = self.buf[end] == b'\r';
            start = end + 1;
            if parsed.is_err() || self.data.as_ref().map_or(0, String::len) > MAX_EVENT {
                self.buf.drain(..start);
                return Err(SseError::TooLarge);
            }
        }
        self.buf.drain(..start);
        // An unfinished line longer than any acceptable line fails now,
        // whatever the read boundaries were.
        if self.buf.len() > MAX_LINE {
            return Err(SseError::TooLarge);
        }
        Ok(())
    }

    /// True when bytes or an undispatched event remain at end of stream.
    pub fn has_partial(&self) -> bool {
        !self.buf.is_empty() || self.data.is_some()
    }

    fn line(data: &mut Option<String>, line: &str, out: &mut Vec<SseItem>) -> Result<(), SseError> {
        if line.is_empty() {
            if let Some(d) = data.take() {
                out.push(SseItem::Data(d));
            }
            return Ok(());
        }
        if let Some(comment) = line.strip_prefix(':') {
            // Like a field value, a comment loses exactly one leading space,
            // so a comment re-sent as `: ` + its text reads back the same.
            let comment = comment.strip_prefix(' ').unwrap_or(comment);
            if comment.len() > MAX_EVENT {
                return Err(SseError::TooLarge);
            }
            out.push(SseItem::Comment(comment.to_string()));
            return Ok(());
        }
        let (field, value) = match line.find(':') {
            Some(i) => {
                let v = &line[i + 1..];
                (&line[..i], v.strip_prefix(' ').unwrap_or(v))
            }
            None => (line, ""),
        };
        if field == "data" {
            match data {
                Some(d) => {
                    d.push('\n');
                    d.push_str(value);
                }
                None => *data = Some(value.to_string()),
            }
        }
        // `event`, `id` and `retry` carry nothing the Chat Completions routes use.
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse_in_pieces(input: &[u8], piece: usize) -> Vec<SseItem> {
        let mut p = SseParser::new();
        let mut out = Vec::new();
        for c in input.chunks(piece) {
            p.push(c, &mut out).unwrap();
        }
        assert!(!p.has_partial());
        out
    }

    #[test]
    fn multiline_data_and_comments() {
        let input = b": OPENROUTER PROCESSING\n\ndata: {\"a\":\ndata: 1}\n\ndata:[DONE]\n\n";
        let out = parse_in_pieces(input, 3);
        assert_eq!(
            out,
            vec![
                SseItem::Comment("OPENROUTER PROCESSING".into()),
                SseItem::Data("{\"a\":\n1}".into()),
                SseItem::Data("[DONE]".into()),
            ]
        );
    }

    #[test]
    fn a_comment_loses_one_leading_space_only() {
        let input = b":   three spaces\n: one\n:none\n\n";
        assert_eq!(
            parse_in_pieces(input, 1),
            vec![
                SseItem::Comment("  three spaces".into()),
                SseItem::Comment("one".into()),
                SseItem::Comment("none".into()),
            ]
        );
    }

    #[test]
    fn split_utf8_every_byte() {
        let input = "data: h\u{e9}llo \u{1f600}\r\n\r\n".as_bytes();
        let out = parse_in_pieces(input, 1);
        assert_eq!(out, vec![SseItem::Data("h\u{e9}llo \u{1f600}".into())]);
    }

    #[test]
    fn invalid_utf8_fails() {
        let mut p = SseParser::new();
        let mut out = Vec::new();
        assert_eq!(
            p.push(b"data: \xff\n\n", &mut out),
            Err(SseError::InvalidUtf8)
        );
    }

    #[test]
    fn leading_bom_is_stripped_even_when_split() {
        let input = b"\xef\xbb\xbfdata: first\n\ndata: \xef\xbb\xbf kept\n\n";
        for piece in 1..=4 {
            let out = parse_in_pieces(input, piece);
            assert_eq!(
                out,
                vec![
                    SseItem::Data("first".into()),
                    SseItem::Data("\u{feff} kept".into())
                ],
                "piece {piece}"
            );
        }
    }

    #[test]
    fn oversized_events_fail() {
        let mut p = SseParser::new();
        let mut out = Vec::new();
        let line = format!("data: {}\n", "x".repeat(MAX_EVENT / 2));
        p.push(line.as_bytes(), &mut out).unwrap();
        assert_eq!(p.push(line.as_bytes(), &mut out), Err(SseError::TooLarge));
        // An unfinished line longer than any acceptable line.
        let mut p = SseParser::new();
        let big = vec![b'x'; MAX_LINE + 1];
        assert_eq!(p.push(&big, &mut out), Err(SseError::TooLarge));
    }

    #[test]
    fn items_before_an_error_are_kept() {
        let mut p = SseParser::new();
        let mut out = Vec::new();
        assert_eq!(
            p.push(b"data: ok\n\ndata: \xff\n\n", &mut out),
            Err(SseError::InvalidUtf8)
        );
        assert_eq!(out, vec![SseItem::Data("ok".into())]);
    }

    #[test]
    fn cr_lf_and_crlf_line_endings_in_any_split() {
        // A comment ended by a bare CR must not swallow the next line.
        let input = b": keep-alive\rdata: {\"a\":1}\r\n\r\ndata: two\n\ndata: three\r\r";
        for piece in 1..=input.len() {
            let out = parse_in_pieces(input, piece);
            assert_eq!(
                out,
                vec![
                    SseItem::Comment("keep-alive".into()),
                    SseItem::Data("{\"a\":1}".into()),
                    SseItem::Data("two".into()),
                    SseItem::Data("three".into()),
                ],
                "piece {piece}"
            );
        }
    }

    #[test]
    fn the_size_limit_does_not_depend_on_read_boundaries() {
        let payload = "x".repeat(MAX_EVENT);
        let line = format!("data: {payload}\n\n");
        // Exactly at the limit: accepted however the bytes are split.
        for cut in [line.len() - 2, line.len() - 1, 6, 1] {
            let mut p = SseParser::new();
            let mut out = Vec::new();
            p.push(&line.as_bytes()[..cut], &mut out).unwrap();
            p.push(&line.as_bytes()[cut..], &mut out).unwrap();
            assert_eq!(out.len(), 1, "cut {cut}");
        }
        // One byte more fails, also for comments.
        for prefix in ["data: ", ": "] {
            let over = format!("{prefix}{payload}x\n");
            let mut p = SseParser::new();
            let mut out = Vec::new();
            assert_eq!(p.push(over.as_bytes(), &mut out), Err(SseError::TooLarge));
        }
    }

    #[test]
    fn partial_event_is_reported() {
        let mut p = SseParser::new();
        let mut out = Vec::new();
        p.push(b"data: {\"x\":1}\n", &mut out).unwrap();
        assert!(out.is_empty());
        assert!(p.has_partial());
    }
}
