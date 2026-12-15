//! Incremental Server-Sent Events parser.
//!
//! Bytes arrive in arbitrary pieces. Lines are split on raw bytes (a UTF-8
//! continuation byte never equals `\n`), so a character split across reads
//! is only decoded once its line is complete.

#[derive(Debug, PartialEq)]
pub enum SseItem {
    /// The joined `data` lines of one event.
    Data(String),
    Comment(String),
}

#[derive(Debug, PartialEq)]
pub enum SseError {
    InvalidUtf8,
    /// One event (its pending line plus joined data lines) exceeds `MAX_EVENT`.
    TooLarge,
}

/// Upper bound for one event. Larger events fail the stream rather than
/// grow memory without limit; recording splits big deltas further.
pub const MAX_EVENT: usize = 8 << 20;

#[derive(Default)]
pub struct SseParser {
    buf: Vec<u8>,
    data: Option<String>,
    started: bool,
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
        while let Some(pos) = self.buf[start..].iter().position(|&b| b == b'\n') {
            let end = start + pos;
            let mut line = &self.buf[start..end];
            if line.last() == Some(&b'\r') {
                line = &line[..line.len() - 1];
            }
            let line = match std::str::from_utf8(line) {
                Ok(l) => l,
                Err(_) => {
                    self.buf.drain(..start);
                    return Err(SseError::InvalidUtf8);
                }
            };
            Self::line(&mut self.data, line, out);
            start = end + 1;
            if self.data.as_ref().map_or(0, String::len) > MAX_EVENT {
                self.buf.drain(..start);
                return Err(SseError::TooLarge);
            }
        }
        self.buf.drain(..start);
        if self.buf.len() + self.data.as_ref().map_or(0, String::len) > MAX_EVENT {
            return Err(SseError::TooLarge);
        }
        Ok(())
    }

    /// True when bytes or an undispatched event remain at end of stream.
    pub fn has_partial(&self) -> bool {
        !self.buf.is_empty() || self.data.is_some()
    }

    fn line(data: &mut Option<String>, line: &str, out: &mut Vec<SseItem>) {
        if line.is_empty() {
            if let Some(d) = data.take() {
                out.push(SseItem::Data(d));
            }
            return;
        }
        if let Some(comment) = line.strip_prefix(':') {
            out.push(SseItem::Comment(comment.trim_start().to_string()));
            return;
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
        let mut p = SseParser::new();
        let big = vec![b'x'; MAX_EVENT + 1];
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
    fn partial_event_is_reported() {
        let mut p = SseParser::new();
        let mut out = Vec::new();
        p.push(b"data: {\"x\":1}\n", &mut out).unwrap();
        assert!(out.is_empty());
        assert!(p.has_partial());
    }
}
