//! T11: rule governance, export/import (no state or grants carried across
//! chats), reorder, revision history/diff, secret-masked trace formatting,
//! and isolated preview/explain helpers.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use serde_json::Value;
use telorite_dptree::declarative::{RuleSpec, TraceEntry, TraceOutcome};

use super::plan::{Grant, RuleAction};

/// Portable rule export envelope: explicitly excludes runtime state and
/// grants so importing into another chat always requires fresh grants and
/// starts disabled until explicitly enabled & published.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuleExportBundle {
    pub schema_version: u32,
    pub rules: Vec<ExportedRule>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExportedRule {
    pub id: String,
    pub source_kind: String,
    pub enabled: bool,
    pub spec_json: Value,
}

pub fn export_rules(rules: &[RuleSpec]) -> RuleExportBundle {
    RuleExportBundle {
        schema_version: 1,
        rules: rules
            .iter()
            .map(|r| ExportedRule {
                id: r.id.clone(),
                source_kind: "declarative".into(),
                enabled: true,
                spec_json: r.to_json_value(),
            })
            .collect(),
    }
}

/// Imports a bundle into a target chat **disabled** and with **zero grants**.
/// Returns `(imported_rules_disabled, required_grants_to_approve)`.
pub fn import_rules_disabled(
    bundle: &RuleExportBundle,
) -> Result<(Vec<ExportedRule>, BTreeSet<Grant>), String> {
    if bundle.schema_version != 1 {
        return Err(format!(
            "unsupported bundle schema_version {}",
            bundle.schema_version
        ));
    }
    let mut imported = Vec::with_capacity(bundle.rules.len());
    let mut needed = BTreeSet::new();
    let mut seen_ids = BTreeSet::new();
    for entry in &bundle.rules {
        if !seen_ids.insert(entry.id.as_str()) {
            return Err(format!("duplicate rule id `{}` in import bundle", entry.id));
        }
        let spec = RuleSpec::from_json_value(&entry.spec_json).map_err(|e| e.to_string())?;
        if entry.id != spec.id || entry.source_kind != "declarative" {
            return Err("invalid source identity".into());
        }
        super::registry::build_registry()
            .compile_rule(&spec)
            .map_err(|e| e.to_string())?;
        fn read_grants(c: &telorite_dptree::declarative::Condition, needed: &mut BTreeSet<Grant>) {
            use telorite_dptree::declarative::Condition;
            match c {
                Condition::All(v) | Condition::Any(v) => {
                    for child in v {
                        read_grants(child, needed)
                    }
                }
                Condition::Not(c) => read_grants(c, needed),
                Condition::Op(call) => match call.op.as_str() {
                    "cooldown.ready" => {
                        needed.insert(Grant::StateRead);
                    }
                    "flood.exceeds" => {
                        needed.insert(Grant::StatsRead);
                    }
                    _ => {}
                },
            }
        }
        read_grants(&spec.when, &mut needed);
        for act in &spec.then {
            if let Some(g) = Grant::parse(&act.op) {
                needed.insert(g);
            } else if act.op == "cooldown.start" {
                needed.insert(Grant::StateWrite);
            }
        }
        imported.push(ExportedRule {
            id: entry.id.clone(),
            source_kind: entry.source_kind.clone(),
            // Always starts disabled until operator grants & publishes.
            enabled: false,
            spec_json: spec.to_json_value(),
        });
    }
    Ok((imported, needed))
}

/// Copy one rule to a new id inside the same or another export list.
pub fn copy_rule(spec: &RuleSpec, new_id: impl Into<String>) -> RuleSpec {
    let mut cloned = spec.clone();
    cloned.id = new_id.into();
    cloned
}

/// Assigns ascending priorities following the provided ordered list of rule ids.
pub fn reorder_rules(rules: &mut [RuleSpec], order: &[&str]) {
    let pos: BTreeMap<&str, usize> = order.iter().enumerate().map(|(i, id)| (*id, i)).collect();
    for rule in rules.iter_mut() {
        if let Some(&idx) = pos.get(rule.id.as_str()) {
            rule.priority = ((idx + 1) * 10) as i64;
        }
    }
    rules.sort_by(|a, b| a.priority.cmp(&b.priority).then_with(|| a.id.cmp(&b.id)));
}

/// Diff between two sets of rules (added, removed, changed ids).
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct RevisionDiff {
    pub added: Vec<String>,
    pub removed: Vec<String>,
    pub changed: Vec<String>,
}

pub fn diff_rule_sets(
    old_rules: &BTreeMap<String, Value>,
    new_rules: &BTreeMap<String, Value>,
) -> RevisionDiff {
    let mut added = Vec::new();
    let mut removed = Vec::new();
    let mut changed = Vec::new();
    for (id, new_v) in new_rules {
        match old_rules.get(id) {
            None => added.push(id.clone()),
            Some(old_v) if old_v != new_v => changed.push(id.clone()),
            Some(_) => {}
        }
    }
    for id in old_rules.keys() {
        if !new_rules.contains_key(id) {
            removed.push(id.clone());
        }
    }
    RevisionDiff {
        added,
        removed,
        changed,
    }
}

/// Masks secret-like substrings (bot tokens, bearer keys, API keys) before
/// writing traces or returning diagnostics. Classification looks through
/// surrounding punctuation/quotes, so `"sk-…"`, `Bearer: …` and
/// `token=…` assignments do not slip past; wrappers are preserved.
pub fn mask_secrets(input: &str) -> String {
    fn redact(word: &str, replacement: &str) -> String {
        let trimmed = word.trim_matches(|c: char| {
            matches!(
                c,
                '"' | '\'' | '`' | '(' | ')' | '<' | '>' | '[' | ']' | '{' | '}' | ',' | ';' | '.'
            )
        });
        match word.find(trimmed) {
            Some(start) if !trimmed.is_empty() => {
                let mut out = String::with_capacity(word.len());
                out.push_str(&word[..start]);
                out.push_str(replacement);
                out.push_str(&word[start + trimmed.len()..]);
                out
            }
            _ => word.to_owned(),
        }
    }
    let mut result = String::with_capacity(input.len());
    let mut after_bearer = false;
    for word in input.split_whitespace() {
        let core = word.trim_matches(|c: char| {
            matches!(
                c,
                '"' | '\'' | '`' | '(' | ')' | '<' | '>' | '[' | ']' | '{' | '}' | ',' | ';' | '.'
            )
        });
        let lower = core.to_lowercase();
        let is_bearer =
            lower == "bearer" || lower.starts_with("bearer:") || lower.starts_with("bearer=");
        let masked = if after_bearer {
            redact(word, "[REDACTED]")
        } else if let Some(rest) = lower
            .strip_prefix("bearer:")
            .or_else(|| lower.strip_prefix("bearer="))
        {
            if rest.is_empty() {
                word.to_owned()
            } else {
                redact(word, "[REDACTED]")
            }
        } else if is_bearer {
            word.to_owned()
        } else if let Some((left, _right)) = core.split_once('=') {
            let key = left.trim_matches(|c: char| matches!(c, '"' | '\'' | '`'));
            if [
                "token",
                "secret",
                "password",
                "passwd",
                "api_key",
                "apikey",
                "key",
                "authorization",
            ]
            .contains(&key)
            {
                // `name=value`: keep the name, redact the value in place.
                match word.find('=') {
                    Some(eq) => format!("{}=[REDACTED]", &word[..eq]),
                    None => word.to_owned(),
                }
            } else {
                word.to_owned()
            }
        } else if let Some((left, right)) = core.split_once(':') {
            if !left.is_empty() && left.bytes().all(|b| b.is_ascii_digit()) && right.len() >= 20 {
                redact(word, &format!("{left}:[REDACTED]"))
            } else {
                word.to_owned()
            }
        } else if lower.starts_with("sk-")
            || lower.starts_with("sk_")
            || core.starts_with("ghp_")
            || core.starts_with("eyJ")
        {
            redact(word, "[REDACTED]")
        } else {
            word.to_owned()
        };
        after_bearer = is_bearer && !lower.starts_with("bearer:") && !lower.starts_with("bearer=");
        if !result.is_empty() {
            result.push(' ');
        }
        result.push_str(&masked);
    }
    result
}

/// Human-readable diagnostic explanation for one rule execution trace (T11).
pub fn format_trace_report(
    rule_id: &str,
    revision_id: i64,
    outcome: &str,
    trace: &[TraceEntry],
    actions: &[RuleAction],
    delivery_status: Option<&str>,
) -> String {
    let mut out = format!("rule `{rule_id}` (rev {revision_id}): {outcome}\n");
    for entry in trace {
        let status = match entry.outcome {
            TraceOutcome::Pass => "pass",
            TraceOutcome::Miss => "miss",
            TraceOutcome::Error => "error",
            TraceOutcome::Skipped => "skipped",
        };
        let op = entry.op.as_deref().unwrap_or("group");
        let reason = entry
            .reason
            .as_deref()
            .map(|r| format!(" ({})", mask_secrets(r)))
            .unwrap_or_default();
        out.push_str(&format!(
            "  - {} [{}]: {}{}\n",
            entry.path, op, status, reason
        ));
    }
    if !actions.is_empty() {
        let kinds: Vec<_> = actions
            .iter()
            .map(|action| action.required_grant().as_str())
            .collect();
        out.push_str(&format!("  actions: {}\n", kinds.join(", ")));
    }
    if let Some(delivery) = delivery_status {
        out.push_str(&format!("  delivery: {}\n", mask_secrets(delivery)));
    }
    out
}

/// Explicit preview warnings for inverted `text.fold_contains` conditions
/// (Section 1 / T07): gives admin a plain-language summary plus both
/// positive and negative counterexamples.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct InvertedConditionWarning {
    pub needle: String,
    pub explanation: String,
    pub matches_example: String,
    pub misses_example: String,
}

pub fn detect_inverted_fold_warnings(spec: &RuleSpec) -> Vec<InvertedConditionWarning> {
    use telorite_dptree::declarative::Condition;
    fn walk(cond: &Condition, out: &mut Vec<InvertedConditionWarning>) {
        match cond {
            Condition::Not(inner) => {
                if let Condition::Op(call) = inner.as_ref()
                    && call.op == "text.fold_contains"
                    && let Some(needle) = call.args.get("needle").and_then(Value::as_str)
                {
                    out.push(InvertedConditionWarning {
                                needle: needle.to_owned(),
                                explanation: format!(
                                    "ответить, если после очистки НЕТ слова «{needle}» — это условие охватывает почти весь обычный текст"
                                ),
                                matches_example: "Добрый вечер".into(),
                                misses_example: format!("сообщение содержит «{needle}»"),
                            });
                }
                walk(inner, out);
            }
            Condition::All(children) | Condition::Any(children) => {
                for c in children {
                    walk(c, out);
                }
            }
            Condition::Op(_) => {}
        }
    }
    let mut warnings = Vec::new();
    walk(&spec.when, &mut warnings);
    warnings
}
