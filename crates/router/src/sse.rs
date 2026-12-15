/// Bounded incremental event inspection; original bytes are always forwarded unchanged.
#[derive(Default)]
pub struct Tracker {
    pending: Vec<u8>,
    data: Vec<u8>,
    pub saw_data: bool,
    pub token: bool,
    pub done: bool,
}
impl Tracker {
    pub fn feed(&mut self, chunk: &[u8]) -> Result<(), &'static str> {
        for &b in chunk {
            if b != b'\n' {
                self.pending.push(b);
                if self.pending.len() + self.data.len() > 65536 {
                    return Err("sse_event_too_large");
                }
                continue;
            }
            if self.pending.last() == Some(&b'\r') {
                self.pending.pop();
            }
            if self.pending.is_empty() {
                if !self.data.is_empty() {
                    let data = std::str::from_utf8(&self.data)
                        .map_err(|_| "invalid_sse")?
                        .trim();
                    self.saw_data = true;
                    if data == "[DONE]" {
                        self.done = true;
                    } else {
                        let value: serde_json::Value =
                            serde_json::from_str(data).map_err(|_| "invalid_sse")?;
                        self.token |=
                            value
                                .get("choices")
                                .and_then(|v| v.as_array())
                                .is_some_and(|a| {
                                    a.iter().any(|v| {
                                        v.pointer("/delta/content")
                                            .and_then(|s| s.as_str())
                                            .is_some_and(|s| !s.is_empty())
                                    })
                                });
                    }
                    self.data.clear();
                }
            } else if let Some(data) = self.pending.strip_prefix(b"data:") {
                let data = data.strip_prefix(b" ").unwrap_or(data);
                self.data.extend_from_slice(data);
                self.data.push(b'\n');
            }
            self.pending.clear();
        }
        Ok(())
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn split_events_metadata_tokens_and_done() {
        let mut t = Tracker::default();
        t.feed(b": ping\r\n\r\ndata: {\"choices\":[]}\r\n").unwrap();
        assert!(!t.saw_data);
        t.feed(b"\r\n").unwrap();
        assert!(t.saw_data && !t.token);
        t.feed(b"data: {\"choices\":[{\"delta\":{\"content\":\"x\"}}]}\n\ndata: [DO")
            .unwrap();
        assert!(t.token && !t.done);
        t.feed(b"NE]\n\n").unwrap();
        assert!(t.done);
        assert!(Tracker::default().feed(&vec![b'x'; 65537]).is_err());
    }
}
