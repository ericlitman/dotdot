use serde::Deserialize;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProactiveTag {
    pub device_id: String,
    pub prompt: String,
}

pub fn parse_proactive_tag(text: &str, prefix: &str) -> Option<ProactiveTag> {
    let (tag, body) = text.trim_start().strip_prefix('[')?.split_once(']')?;
    let (tag_prefix, device_id) = tag.split_once(':')?;
    let device_id = device_id.trim();
    let prompt = body.trim();
    if !tag_prefix.eq_ignore_ascii_case(prefix)
        || device_id.is_empty()
        || device_id.contains(|c: char| c.is_whitespace() || c == ':')
        || prompt.is_empty()
    {
        return None;
    }
    Some(ProactiveTag {
        device_id: device_id.to_string(),
        prompt: prompt.to_string(),
    })
}

#[derive(Debug, Clone, Deserialize)]
pub struct ObservedTurn {
    pub id: String,
    pub text: String,
    pub streaming: bool,
}

#[derive(Debug, Clone, Deserialize)]
pub struct PageSnapshot {
    pub page_url: String,
    pub turns: Vec<ObservedTurn>,
}

#[derive(Debug)]
pub struct MessageWatcherCursor {
    prefix: String,
    baseline: Option<(String, String)>,
}

impl MessageWatcherCursor {
    pub fn new(prefix: &str) -> Self {
        Self {
            prefix: prefix.to_string(),
            baseline: None,
        }
    }

    pub fn reset(&mut self) {
        self.baseline = None;
    }

    pub fn new_completed_tags(&mut self, snapshot: &PageSnapshot) -> Vec<ProactiveTag> {
        let previous = self
            .baseline
            .as_ref()
            .filter(|(url, _)| url == &snapshot.page_url)
            .and_then(|(_, id)| snapshot.turns.iter().position(|turn| &turn.id == id));
        let Some(previous) = previous else {
            self.baseline = snapshot
                .turns
                .last()
                .map(|turn| (snapshot.page_url.clone(), turn.id.clone()));
            return Vec::new();
        };
        let mut tags = Vec::new();
        for turn in snapshot.turns[previous + 1..]
            .iter()
            .take_while(|turn| !turn.streaming)
        {
            self.baseline = Some((snapshot.page_url.clone(), turn.id.clone()));
            tags.extend(parse_proactive_tag(&turn.text, &self.prefix));
        }
        tags
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_leading_proactive_tags() {
        let cases: &[(&str, Option<(&str, &str)>)] = &[
            (
                "[voice:office] Laundry is done",
                Some(("office", "Laundry is done")),
            ),
            (
                "  [VOICE:Office]   Laundry is done  ",
                Some(("Office", "Laundry is done")),
            ),
            (
                "[voice: echo-B ]\nDinner is ready",
                Some(("echo-B", "Dinner is ready")),
            ),
            ("[voice:all] Heads up", Some(("all", "Heads up"))),
            ("Laundry is done", None),
            ("[note:office] Laundry is done", None),
            ("[voice:] Laundry is done", None),
            ("[voice:office]   ", None),
            ("[voice:the office] Laundry is done", None),
            ("[voice:office:2] Laundry is done", None),
            ("[voice office] Laundry is done", None),
            ("Reminder: [voice:office] Laundry is done", None),
        ];
        for (text, expected) in cases {
            let expected = expected.map(|(device_id, prompt)| ProactiveTag {
                device_id: device_id.to_string(),
                prompt: prompt.to_string(),
            });
            assert_eq!(parse_proactive_tag(text, "voice"), expected, "{text:?}");
        }
    }

    type Turn = (&'static str, &'static str, bool);
    enum Step {
        Observe(&'static str, &'static [Turn], &'static [&'static str]),
        Reset,
    }
    use Step::{Observe, Reset};

    const A: &str = "https://chatgpt.com/dots/a";
    const B: &str = "https://chatgpt.com/dots/b";
    const P: Turn = ("p", "plain", false);
    const H1: Turn = ("h1", "[voice:x] old", false);
    const H1_EDITED: Turn = ("h1", "[voice:x] edited", false);
    const H2: Turn = ("h2", "[voice:x] old", false);
    const R1: Turn = ("r1", "[voice:x] old", false);
    const R2: Turn = ("r2", "[voice:x] old", false);
    const N1_STREAMING: Turn = ("n1", "[voice:y] ne", true);
    const N1: Turn = ("n1", "[voice:y] new", false);
    const N1_TWIN: Turn = ("n1-twin", "[voice:y] new", false);
    const N2: Turn = ("n2", "[voice:z] new", false);

    #[test]
    fn cursor_fires_only_for_new_completed_turns() {
        let scenarios: &[(&str, &[Step])] = &[
            (
                "first load is baseline",
                &[
                    Observe(A, &[H1], &[]),
                    Observe(A, &[H1, N1], &["y"]),
                    Observe(A, &[H1, N1], &[]),
                ],
            ),
            (
                "history hydrating after an empty first load is baseline",
                &[
                    Observe(A, &[], &[]),
                    Observe(A, &[H1, H2], &[]),
                    Observe(A, &[H1, H2, N1], &["y"]),
                ],
            ),
            (
                "old history returning after multiple empty polls is baseline",
                &[
                    Observe(A, &[H1], &[]),
                    Observe(A, &[], &[]),
                    Observe(A, &[], &[]),
                    Observe(A, &[H1], &[]),
                    Observe(A, &[H1, N1], &["y"]),
                ],
            ),
            (
                "navigation and reload rebaseline",
                &[
                    Observe(A, &[P], &[]),
                    Observe(B, &[H1], &[]),
                    Observe(B, &[H1, N1], &["y"]),
                    Observe(B, &[R1, R2], &[]),
                    Observe(B, &[R1, R2, N2], &["z"]),
                ],
            ),
            (
                "streaming turns wait for completion",
                &[
                    Observe(A, &[P], &[]),
                    Observe(A, &[P, N1_STREAMING], &[]),
                    Observe(A, &[P, N1], &["y"]),
                    Observe(A, &[P, N1], &[]),
                ],
            ),
            (
                "identical text in distinct turns fires once each",
                &[
                    Observe(A, &[P], &[]),
                    Observe(A, &[P, N1, N1_TWIN], &["y", "y"]),
                    Observe(A, &[P, N1, N1_TWIN], &[]),
                ],
            ),
            (
                "prepended history and edited old turns never fire",
                &[
                    Observe(A, &[P], &[]),
                    Observe(A, &[H1, H2, P], &[]),
                    Observe(A, &[H1_EDITED, H2, P], &[]),
                ],
            ),
            (
                "reset after a call rebaselines",
                &[
                    Observe(A, &[P], &[]),
                    Reset,
                    Observe(A, &[P, N1], &[]),
                    Observe(A, &[P, N1, N2], &["z"]),
                ],
            ),
        ];
        for (name, steps) in scenarios {
            let mut cursor = MessageWatcherCursor::new("voice");
            for (i, step) in steps.iter().enumerate() {
                let Observe(page_url, turns, expected) = step else {
                    cursor.reset();
                    continue;
                };
                let snapshot = PageSnapshot {
                    page_url: page_url.to_string(),
                    turns: turns
                        .iter()
                        .map(|(id, text, streaming)| ObservedTurn {
                            id: id.to_string(),
                            text: text.to_string(),
                            streaming: *streaming,
                        })
                        .collect(),
                };
                let fired: Vec<String> = cursor
                    .new_completed_tags(&snapshot)
                    .into_iter()
                    .map(|tag| tag.device_id)
                    .collect();
                assert_eq!(fired, *expected, "{name}, step {i}");
            }
        }
    }
}
