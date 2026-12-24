use serde_json::Value;

use crate::error::Error;
use crate::policy::Effort;

/// How a model family controls thinking/reasoning on the wire.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ThinkingStyle {
    None,
    /// Uses `chat_template_kwargs.enable_thinking` (bool).
    ChatTemplateBool,
    /// Uses top-level `reasoning_effort` string.
    ReasoningEffort,
    /// Anthropic's own control: `output_config.effort` on the Messages API, and nothing elsewhere.
    AnthropicThinking,
}

/// Per-model-family wire normalization rules matched dynamically against the discovered model ID.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelQuirks {
    pub family: &'static str,
    pub thinking_style: ThinkingStyle,
    pub strip_think_tags: bool,
    pub supports_strict_schema: bool,
    pub rejects_chat_template_kwargs: bool,
}

impl ModelQuirks {
    /// Maps a generic `Effort` onto the string accepted by this model family.
    pub fn map_effort(&self, effort: Effort) -> Option<&'static str> {
        match self.family {
            "mistral_nano" => match effort {
                Effort::Off => Some("low"),
                Effort::Low => Some("low"),
                Effort::Medium => Some("high"),
                Effort::High => Some("high"),
                Effort::Max => Some("max"),
            },
            "qwen" => match effort {
                Effort::Off => None,
                Effort::Low => Some("low"),
                Effort::Medium => Some("medium"),
                Effort::High => Some("medium"),
                Effort::Max => Some("xhigh"),
            },
            // Thinking cannot be turned off here, so `Off` asks for the least that the models share.
            "gemini" => match effort {
                Effort::Off | Effort::Low => Some("low"),
                Effort::Medium => Some("medium"),
                Effort::High | Effort::Max => Some("high"),
            },
            "gemini_2_5" => match effort {
                Effort::Off => Some("none"),
                Effort::Low => Some("low"),
                Effort::Medium => Some("medium"),
                Effort::High | Effort::Max => Some("high"),
            },
            _ => match effort {
                Effort::Off => None,
                Effort::Low => Some("low"),
                Effort::Medium => Some("medium"),
                Effort::High => Some("high"),
                Effort::Max => Some("high"),
            },
        }
    }
}

/// Returns wire quirks for a live discovered model ID.
pub fn quirks_for_model(model_id: &str) -> ModelQuirks {
    let lower = model_id.to_lowercase();
    if lower.contains("nemochonk") || lower.contains("mistral") {
        ModelQuirks {
            family: "mistral_nano",
            thinking_style: ThinkingStyle::ReasoningEffort,
            strip_think_tags: true,
            supports_strict_schema: true,
            rejects_chat_template_kwargs: true,
        }
    } else if lower.contains("qwen")
        || lower.contains("flash-next")
        || lower.contains("deepseek-r1")
    {
        ModelQuirks {
            family: "qwen",
            thinking_style: ThinkingStyle::ChatTemplateBool,
            strip_think_tags: true,
            supports_strict_schema: true,
            rejects_chat_template_kwargs: false,
        }
    } else if lower.contains("claude") {
        ModelQuirks {
            family: "anthropic",
            thinking_style: ThinkingStyle::AnthropicThinking,
            strip_think_tags: false,
            supports_strict_schema: true,
            rejects_chat_template_kwargs: true,
        }
    } else if lower.contains("gemini") {
        ModelQuirks {
            family: if lower.contains("gemini-2.5") {
                "gemini_2_5"
            } else {
                "gemini"
            },
            thinking_style: ThinkingStyle::ReasoningEffort,
            strip_think_tags: true,
            supports_strict_schema: true,
            rejects_chat_template_kwargs: true,
        }
    } else {
        ModelQuirks {
            family: "generic",
            thinking_style: ThinkingStyle::ChatTemplateBool,
            strip_think_tags: true,
            supports_strict_schema: true,
            rejects_chat_template_kwargs: false,
        }
    }
}

/// True for the models that take the effort `max` on their maker's own API: Claude 4.6 and later
/// and Claude Mythos Preview, and GPT-5.6 and later.
pub(crate) fn takes_max_effort(model_id: &str) -> bool {
    let lower = model_id.to_lowercase();
    lower.contains("claude-mythos-preview")
        || version_after(&lower, "claude").is_some_and(|v| v >= (4, 6))
        || version_after(&lower, "gpt").is_some_and(|v| v >= (5, 6))
}

/// The version that follows a family name and any plain words: (4, 6) in `claude-opus-4-6` and
/// (3, 5) in `claude-3-5-sonnet-20241022`. A date is not a version.
fn version_after(id: &str, family: &str) -> Option<(u32, u32)> {
    let short = |p: &str| p.parse::<u32>().ok().filter(|_| p.len() <= 2);
    let mut parts = id[id.find(family)? + family.len()..]
        .split(['-', '.', '@', ':'])
        .skip_while(|p| p.chars().all(|c| c.is_ascii_alphabetic()));
    let major = short(parts.next()?)?;
    Some((major, parts.next().and_then(short).unwrap_or(0)))
}

/// What opens and closes a block of thinking in the text of a model.
const THINK_TAGS: [(&str, &str); 2] = [
    (concat!("<", "think", ">"), concat!("</", "think", ">")),
    ("[THINK]", "[/THINK]"),
];

/// Strips inline `<think>...</think>` and `[THINK]...[/THINK]` blocks from model text before JSON
/// extraction.
pub fn strip_think_tags(text: &str) -> &str {
    THINK_TAGS
        .iter()
        .fold(text.trim(), |text, tags| strip_block(text, *tags))
}

/// What comes after the last block of thinking in these tags. Nothing when it never closed.
fn strip_block<'a>(text: &'a str, (open, close): (&str, &str)) -> &'a str {
    match text.rsplit_once(close) {
        Some((_, after_close)) => after_close.trim(),
        None if text.starts_with(open) => "",
        None => text,
    }
}

/// The object that is the whole answer. A tag inside it is in one of its strings, so nothing may
/// be cut there. None when it stands in the thinking: behind a tag that is still open, or ahead
/// of one that closes.
fn whole_object(text: &str) -> Option<Value> {
    let (start, end) = (text.find('{')?, text.rfind('}')?);
    let object = text.get(start..=end)?;
    let (before, after) = (&text[..start], &text[end..]);
    let only_thought = THINK_TAGS.iter().any(|(open, close)| {
        after.contains(close)
            || before
                .rfind(open)
                .is_some_and(|at| !before[at..].contains(close))
    });
    if only_thought {
        return None;
    }
    serde_json::from_str(object).ok()
}

/// Extracts and parses a JSON object from text that may include think tags or markdown fences.
pub fn extract_json(text: &str) -> Result<Value, Error> {
    let mut cleaned = text.trim();
    for tags in THINK_TAGS {
        if let Some(object) = whole_object(cleaned) {
            return Ok(object);
        }
        cleaned = strip_block(cleaned, tags);
    }
    let start = cleaned
        .find('{')
        .ok_or_else(|| Error::InvalidOutput("model did not return a JSON object".into()))?;
    let end = cleaned
        .rfind('}')
        .ok_or_else(|| Error::InvalidOutput("model returned an unclosed JSON object".into()))?;
    if end < start {
        return Err(Error::InvalidOutput("malformed JSON boundaries".into()));
    }
    serde_json::from_str(&cleaned[start..=end])
        .map_err(|e| Error::InvalidOutput(format!("failed to parse JSON: {e}")))
}
