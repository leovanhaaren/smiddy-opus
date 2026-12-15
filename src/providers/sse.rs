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
    LineTooLong,
}

const MAX_LINE: usize = 8 << 20;

#[derive(Default)]
pub struct SseParser {
    buf: Vec<u8>,
    data: Option<String>,
}

impl SseParser {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn push(&mut self, bytes: &[u8], out: &mut Vec<SseItem>) -> Result<(), SseError> {
        self.buf.extend_from_slice(bytes);
        let mut start = 0;
        while let Some(pos) = self.buf[start..].iter().position(|&b| b == b'\n') {
            let end = start + pos;
            let mut line = &self.buf[start..end];
            if line.last() == Some(&b'\r') {
                line = &line[..line.len() - 1];
            }
            let line = std::str::from_utf8(line).map_err(|_| SseError::InvalidUtf8)?;
            Self::line(&mut self.data, line, out);
            start = end + 1;
        }
        self.buf.drain(..start);
        if self.buf.len() > MAX_LINE {
            return Err(SseError::LineTooLong);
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
    fn partial_event_is_reported() {
        let mut p = SseParser::new();
        let mut out = Vec::new();
        p.push(b"data: {\"x\":1}\n", &mut out).unwrap();
        assert!(out.is_empty());
        assert!(p.has_partial());
    }
}
