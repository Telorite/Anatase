//! Single canonical operation catalog and `telorite-dptree` declarative
//! registry builder for Anatase rules.
//!
//! Generates:
//! - compiled `telorite_dptree::declarative::Registry<RuleAction, RuleError>`
//! - TypeScript declarations (`.d.ts`) including `register(...)` types (T08)
//! - human-readable help text
//! - machine-readable JSON schema with graph ports, types, and valid edges (T11)

use std::sync::{Arc, Mutex};

use serde::Serialize;
use serde_json::{Map, Value};
pub use telorite::dispatching::event_ops::fold_text;
use telorite::dispatching::event_ops::{fold_needle, validate_command_list};
use telorite_dptree::{
    declarative::{
        ActionFn, FactoryMeta, Predicate, PublishCtx, Ref, RefOrLiteral, Registry, SpecError, args,
    },
    di::DependencyMap,
};

use super::plan::{Grant, NormalizedEvent, RuleAction, RuleError};

/// Read snapshot handed into `dptree` evaluation via DI.
/// Every read records `(state_key, version)` (missing key = version 0)
/// inside `read_set` so `commit_plan` can fence optimistic concurrency
/// without holding a DB transaction during rule/VM execution.
#[derive(Clone, Default)]
pub struct RuleReadContext {
    pub state: Arc<std::collections::BTreeMap<String, (Option<Value>, i64)>>,
    pub read_set: Arc<Mutex<Vec<(String, i64)>>>,
    pub flood_count_24h: i64,
}

impl RuleReadContext {
    pub fn get_versioned(&self, key: &str) -> (Option<Value>, i64) {
        let (val, ver) = self.state.get(key).cloned().unwrap_or((None, 0));
        let mut rs = self.read_set.lock().unwrap_or_else(|e| e.into_inner());
        if !rs.iter().any(|(k, _)| k == key) {
            rs.push((key.to_owned(), ver));
        }
        (val, ver)
    }

    pub fn take_read_set(&self) -> Vec<(String, i64)> {
        self.read_set
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }
}

fn missing_dep(name: &str) -> telorite_dptree::declarative::EvalError<RuleError> {
    telorite_dptree::declarative::EvalError {
        path: String::new(),
        kind: telorite_dptree::declarative::EvalErrorKind::Predicate(RuleError(format!(
            "missing runtime dependency `{name}`"
        ))),
    }
}

fn action_err(
    index: usize,
    msg: impl Into<String>,
) -> telorite_dptree::declarative::EvalError<RuleError> {
    telorite_dptree::declarative::EvalError {
        path: String::new(),
        kind: telorite_dptree::declarative::EvalErrorKind::Action(index, RuleError(msg.into())),
    }
}

fn resolve_ref(event: &NormalizedEvent, r: &Ref) -> Result<String, RuleError> {
    match r {
        Ref::User => event
            .actor
            .clone()
            .ok_or_else(|| RuleError("missing $user".into())),
        Ref::Command => Ok(event.command_text()),
        Ref::ReplyUser => event
            .target
            .clone()
            .ok_or_else(|| RuleError("missing $replyUser".into())),
        Ref::Topic => event
            .topic_id
            .clone()
            .ok_or_else(|| RuleError("missing $topic".into())),
        Ref::Chat => Ok(event.chat_id.to_string()),
    }
}

pub(super) fn resolve_key(
    event: &NormalizedEvent,
    key: &RefOrLiteral,
) -> Result<String, RuleError> {
    let resolved = key.resolve(|r| resolve_ref(event, r))?;
    // Prevent path-like traversal when substituting user-controlled fields into state keys.
    if resolved.contains("..") || resolved.is_empty() || resolved.len() > 256 {
        return Err(RuleError("invalid state key".into()));
    }
    Ok(resolved)
}

fn event_pred<F>(f: F) -> Predicate<RuleError>
where
    F: Fn(&NormalizedEvent) -> Result<bool, RuleError> + Send + Sync + 'static,
{
    Arc::new(move |deps: &DependencyMap| {
        let event = deps
            .try_get::<NormalizedEvent>()
            .ok_or_else(|| missing_dep("NormalizedEvent"))?;
        f(&event).map_err(|e| telorite_dptree::declarative::EvalError {
            path: String::new(),
            kind: telorite_dptree::declarative::EvalErrorKind::Predicate(e),
        })
    })
}

fn event_action<F>(f: F) -> ActionFn<RuleAction, RuleError>
where
    F: Fn(&NormalizedEvent) -> Result<RuleAction, RuleError> + Send + Sync + 'static,
{
    Arc::new(move |deps: &DependencyMap| {
        let event = deps
            .try_get::<NormalizedEvent>()
            .ok_or_else(|| missing_dep("NormalizedEvent"))?;
        f(&event).map_err(|e| action_err(0, e.0))
    })
}

fn spec_err(ctx: &PublishCtx, field: &str, msg: impl Into<String>) -> SpecError {
    SpecError {
        rule_id: Some(ctx.rule_id.clone()),
        path: if field.is_empty() {
            ctx.path.clone()
        } else {
            format!("{}.{}", ctx.path, field)
        },
        message: msg.into(),
    }
}

const MESSAGES: &[&str] = &["message.created", "message.edited"];
const EVENTS: &[&str] = &[
    "message.created",
    "message.edited",
    "member.joined",
    "member.left",
    "reaction.changed",
    "timer.fired",
];
fn contexts(name: &str, kind: &str) -> &'static [&'static str] {
    match (kind, name) {
        ("predicate", "is_admin" | "cooldown.ready") | ("action", "cooldown.start" | "reply") => {
            EVENTS
        }
        ("predicate", "flood.exceeds") => &["message.created"],
        _ => MESSAGES,
    }
}

/// Builds the full Anatase declarative registry used by T07/T09/T10.
pub fn build_registry() -> Registry<RuleAction, RuleError> {
    let mut registry: Registry<RuleAction, RuleError> = Registry::new();

    // --- Predicates ---
    registry
        .predicate_fn(
            "text.present",
            FactoryMeta::new("event carries non-empty text")
                .schema(&[], MESSAGES)
                .requires::<NormalizedEvent>(),
            |a, ctx| {
                args::no_unknown(a, ctx, &[])?;
                Ok(event_pred(|e| {
                    Ok(e.text.as_deref().is_some_and(|t| !t.is_empty()))
                }))
            },
        )
        .expect("register text.present");

    registry
        .predicate_fn(
            "text.non_blank",
            FactoryMeta::new("event carries non-whitespace text")
                .schema(&[], MESSAGES)
                .requires::<NormalizedEvent>(),
            |a, ctx| {
                args::no_unknown(a, ctx, &[])?;
                Ok(event_pred(|e| {
                    Ok(e.text.as_deref().is_some_and(|t| !t.trim().is_empty()))
                }))
            },
        )
        .expect("register text.non_blank");

    registry
        .predicate_fn(
            "text.command",
            FactoryMeta::new("trimmed lowercase text matches one_of")
                .schema(&["one_of"], MESSAGES)
                .requires::<NormalizedEvent>(),
            |a, ctx| {
                args::no_unknown(a, ctx, &["one_of"])?;
                let raw = args::string_array(a, ctx, "one_of")?;
                let normalized = validate_command_list(&raw)
                    .map_err(|e| spec_err(ctx, "one_of", e.to_string()))?;
                Ok(event_pred(move |e| {
                    let cmd = e.command_text();
                    Ok(normalized.iter().any(|c| c == &cmd))
                }))
            },
        )
        .expect("register text.command");

    registry
        .predicate_fn(
            "text.fold_contains",
            FactoryMeta::new("NFKC letter-folded text contains folded needle")
                .schema(&["needle"], MESSAGES)
                .requires::<NormalizedEvent>(),
            |a, ctx| {
                args::no_unknown(a, ctx, &["needle"])?;
                let needle = fold_needle(&args::string(a, ctx, "needle")?)
                    .map_err(|e| spec_err(ctx, "needle", e.to_string()))?;
                Ok(event_pred(move |e| {
                    let Some(text) = e.text.as_deref() else {
                        return Ok(false);
                    };
                    Ok(fold_text(text).contains(&needle))
                }))
            },
        )
        .expect("register text.fold_contains");

    registry
        .predicate_fn(
            "topic.eq",
            FactoryMeta::new("forum topic id equals value")
                .schema(&["value"], MESSAGES)
                .requires::<NormalizedEvent>(),
            |a, ctx| {
                args::no_unknown(a, ctx, &["value"])?;
                let value = args::string(a, ctx, "value")?;
                if value.is_empty() {
                    return Err(spec_err(ctx, "value", "value must not be empty"));
                }
                Ok(event_pred(move |e| {
                    Ok(e.topic_id.as_deref() == Some(value.as_str()))
                }))
            },
        )
        .expect("register topic.eq");

    registry
        .predicate_fn(
            "reply",
            FactoryMeta::new("event is a reply to another message")
                .schema(&[], MESSAGES)
                .requires::<NormalizedEvent>(),
            |a, ctx| {
                args::no_unknown(a, ctx, &[])?;
                Ok(event_pred(|e| Ok(e.reply_message_id.is_some())))
            },
        )
        .expect("register reply");

    registry
        .predicate_fn(
            "reply.other",
            FactoryMeta::new("reply to a different observable user")
                .schema(&[], MESSAGES)
                .requires::<NormalizedEvent>(),
            |a, ctx| {
                args::no_unknown(a, ctx, &[])?;
                Ok(event_pred(|e| match (&e.actor, &e.target) {
                    (Some(a), Some(t)) => Ok(a != t),
                    _ => Ok(false),
                }))
            },
        )
        .expect("register reply.other");

    registry
        .predicate_fn(
            "is_admin",
            FactoryMeta::new("actor is a chat administrator")
                .schema(&[], EVENTS)
                .requires::<NormalizedEvent>(),
            |a, ctx| {
                args::no_unknown(a, ctx, &[])?;
                Ok(event_pred(|e| Ok(e.actor_is_admin == Some(true))))
            },
        )
        .expect("register is_admin");

    registry
        .predicate_fn(
            "cooldown.ready",
            FactoryMeta::new("cooldown deadline has elapsed for key")
                .schema(&["key"], EVENTS)
                .requires::<NormalizedEvent>()
                .requires::<RuleReadContext>()
                .allows_ref("key"),
            |a, ctx| {
                args::no_unknown(a, ctx, &["key"])?;
                let key = args::ref_or_literal(&args::string(a, ctx, "key")?);
                Ok(Arc::new(move |deps: &DependencyMap| {
                    let event = deps
                        .try_get::<NormalizedEvent>()
                        .ok_or_else(|| missing_dep("NormalizedEvent"))?;
                    let reads = deps
                        .try_get::<RuleReadContext>()
                        .ok_or_else(|| missing_dep("RuleReadContext"))?;
                    let resolved = resolve_key(&event, &key).map_err(|e| {
                        telorite_dptree::declarative::EvalError {
                            path: String::new(),
                            kind: telorite_dptree::declarative::EvalErrorKind::Predicate(e),
                        }
                    })?;
                    let (val, _ver) = reads.get_versioned(&resolved);
                    let until = val.and_then(|v| v.as_i64()).unwrap_or(0);
                    Ok(event.occurred_at >= until)
                }))
            },
        )
        .expect("register cooldown.ready");

    registry
        .predicate_fn(
            "flood.exceeds",
            FactoryMeta::new("exact 24h message count strictly exceeds threshold")
                .schema(&["threshold"], contexts("flood.exceeds", "predicate"))
                .requires::<RuleReadContext>(),
            |a, ctx| {
                args::no_unknown(a, ctx, &["threshold"])?;
                let threshold = args::integer(a, ctx, "threshold")?;
                if threshold < 0 {
                    return Err(spec_err(ctx, "threshold", "threshold must be >= 0"));
                }
                Ok(Arc::new(move |deps: &DependencyMap| {
                    let reads = deps
                        .try_get::<RuleReadContext>()
                        .ok_or_else(|| missing_dep("RuleReadContext"))?;
                    Ok(reads.flood_count_24h > threshold)
                }))
            },
        )
        .expect("register flood.exceeds");

    // --- Actions ---
    registry
        .action_fn(
            "reply",
            FactoryMeta::new("reply with literal text")
                .schema(&["text"], EVENTS)
                .requires::<NormalizedEvent>(),
            |a, ctx| {
                args::no_unknown(a, ctx, &["text"])?;
                let text = args::string(a, ctx, "text")?.replace("$$", "$");
                if text.trim().is_empty() || text.encode_utf16().count() > 4096 {
                    return Err(spec_err(
                        ctx,
                        "text",
                        "expected nonempty reply of at most 4096 UTF-16 units",
                    ));
                }
                Ok(event_action(move |_| {
                    Ok(RuleAction::Reply { text: text.clone() })
                }))
            },
        )
        .expect("register reply action");

    registry
        .action_fn(
            "interaction",
            FactoryMeta::new("social interaction between actor and target")
                .schema(&["actor", "verb", "target"], MESSAGES)
                .requires::<NormalizedEvent>()
                .allows_ref("actor")
                .allows_ref("verb")
                .allows_ref("target"),
            |a, ctx| {
                args::no_unknown(a, ctx, &["actor", "verb", "target"])?;
                let actor = args::ref_or_literal(&args::string(a, ctx, "actor")?);
                let verb = args::ref_or_literal(&args::string(a, ctx, "verb")?);
                let target = args::ref_or_literal(&args::string(a, ctx, "target")?);
                if actor != RefOrLiteral::Ref(Ref::User)
                    || target != RefOrLiteral::Ref(Ref::ReplyUser)
                {
                    return Err(spec_err(
                        ctx,
                        "target",
                        "interaction requires $user and $replyUser",
                    ));
                }
                Ok(event_action(move |e| {
                    let actor = actor.resolve(|r| resolve_ref(e, r))?;
                    let verb = verb.resolve(|r| resolve_ref(e, r))?;
                    let target = target.resolve(|r| resolve_ref(e, r))?;
                    if actor == target {
                        return Err(RuleError("interaction actor and target must differ".into()));
                    }
                    Ok(RuleAction::Interaction {
                        actor,
                        verb,
                        target,
                    })
                }))
            },
        )
        .expect("register interaction");

    registry
        .action_fn(
            "cooldown.start",
            FactoryMeta::new("set cooldown deadline at occurred_at + seconds")
                .schema(&["key", "seconds"], EVENTS)
                .requires::<NormalizedEvent>()
                .allows_ref("key"),
            |a, ctx| {
                args::no_unknown(a, ctx, &["key", "seconds"])?;
                let key = args::ref_or_literal(&args::string(a, ctx, "key")?);
                let seconds = args::integer(a, ctx, "seconds")?;
                if seconds <= 0 {
                    return Err(spec_err(ctx, "seconds", "seconds must be positive"));
                }
                Ok(event_action(move |e| {
                    let resolved = resolve_key(e, &key)?;
                    Ok(RuleAction::StatePut {
                        key: resolved,
                        value: Value::from(e.occurred_at.saturating_add(seconds)),
                    })
                }))
            },
        )
        .expect("register cooldown.start");

    registry
        .action_fn(
            "mute",
            FactoryMeta::new("mute acting user for seconds")
                .schema(&["user", "seconds"], MESSAGES)
                .requires::<NormalizedEvent>()
                .allows_ref("user"),
            |a: &Map<String, Value>, ctx| {
                args::no_unknown(a, ctx, &["user", "seconds"])?;
                let user = args::ref_or_literal(&args::string(a, ctx, "user")?);
                if user != RefOrLiteral::Ref(Ref::User) {
                    return Err(spec_err(ctx, "user", "mute requires $user"));
                }
                let seconds = args::integer(a, ctx, "seconds")?;
                if !(1..=86400).contains(&seconds) {
                    return Err(spec_err(ctx, "seconds", "expected 1..86400 seconds"));
                }
                Ok(event_action(move |e| {
                    let user_id = user.resolve(|r| resolve_ref(e, r))?;
                    Ok(RuleAction::Mute { user_id, seconds })
                }))
            },
        )
        .expect("register mute");

    registry
        .action_fn(
            "review",
            FactoryMeta::new("enqueue message for spam review")
                .schema(&[], MESSAGES)
                .requires::<NormalizedEvent>(),
            |a, ctx| {
                args::no_unknown(a, ctx, &[])?;
                Ok(event_action(|e| {
                    let message_id = e
                        .message_id
                        .ok_or_else(|| RuleError("missing message_id for review".into()))?;
                    Ok(RuleAction::Review { message_id })
                }))
            },
        )
        .expect("register review");

    registry
}

/// Static catalog entry used as the single source for `.d.ts`, help, and JSON schema.
#[derive(Clone, Debug, Serialize)]
pub struct CatalogEntry {
    pub name: &'static str,
    pub version: u32,
    pub kind: &'static str,
    pub description: &'static str,
    pub input_ports: &'static [&'static str],
    pub output_port: &'static str,
    pub permission: &'static str,
    pub cost: u32,
    pub example: &'static str,
    pub ts_signature: &'static str,
}

pub const CATALOG: &[CatalogEntry] = &[
    CatalogEntry {
        name: "text.present",
        version: 1,
        kind: "predicate",
        description: "event carries non-empty text",
        input_ports: &["event:NormalizedEvent"],
        output_port: "bool",
        permission: "readable",
        cost: 1,
        example: r#"{"op":"text.present"}"#,
        ts_signature: "export declare function textPresent(e: NormalizedEvent): boolean;",
    },
    CatalogEntry {
        name: "text.non_blank",
        version: 1,
        kind: "predicate",
        description: "event carries non-whitespace text",
        input_ports: &["event:NormalizedEvent"],
        output_port: "bool",
        permission: "readable",
        cost: 1,
        example: r#"{"op":"text.non_blank"}"#,
        ts_signature: "export declare function textNonBlank(e: NormalizedEvent): boolean;",
    },
    CatalogEntry {
        name: "text.command",
        version: 1,
        kind: "predicate",
        description: "trimmed lowercase text is in one_of",
        input_ports: &["event:NormalizedEvent", "one_of:string[]"],
        output_port: "bool",
        permission: "readable",
        cost: 1,
        example: r#"{"op":"text.command","one_of":["пожать руку","похвалить"]}"#,
        ts_signature: "export declare function textCommand(e: NormalizedEvent, oneOf: string[]): boolean;",
    },
    CatalogEntry {
        name: "text.fold_contains",
        version: 1,
        kind: "predicate",
        description: "NFKC letter-folded text contains folded needle",
        input_ports: &["event:NormalizedEvent", "needle:string"],
        output_port: "bool",
        permission: "readable",
        cost: 2,
        example: r#"{"op":"text.fold_contains","needle":"привет"}"#,
        ts_signature: "export declare function textFoldContains(e: NormalizedEvent, needle: string): boolean;",
    },
    CatalogEntry {
        name: "topic.eq",
        version: 1,
        kind: "predicate",
        description: "forum topic id equals value",
        input_ports: &["event:NormalizedEvent", "value:string"],
        output_port: "bool",
        permission: "readable",
        cost: 1,
        example: r#"{"op":"topic.eq","value":"7"}"#,
        ts_signature: "export declare function topicEq(e: NormalizedEvent, value: string): boolean;",
    },
    CatalogEntry {
        name: "reply",
        version: 1,
        kind: "predicate",
        description: "event is a reply to another message",
        input_ports: &["event:NormalizedEvent"],
        output_port: "bool",
        permission: "readable",
        cost: 1,
        example: r#"{"op":"reply"}"#,
        ts_signature: "export declare function replyPresent(e: NormalizedEvent): boolean;",
    },
    CatalogEntry {
        name: "reply.other",
        version: 1,
        kind: "predicate",
        description: "reply to a different observable user",
        input_ports: &["event:NormalizedEvent"],
        output_port: "bool",
        permission: "readable",
        cost: 1,
        example: r#"{"op":"reply.other"}"#,
        ts_signature: "export declare function replyOther(e: NormalizedEvent): boolean;",
    },
    CatalogEntry {
        name: "is_admin",
        version: 1,
        kind: "predicate",
        description: "actor is currently a chat administrator",
        input_ports: &["event:NormalizedEvent"],
        output_port: "bool",
        permission: "readable",
        cost: 1,
        example: r#"{"op":"is_admin"}"#,
        ts_signature: "export declare function isAdmin(e: NormalizedEvent): boolean;",
    },
    CatalogEntry {
        name: "cooldown.ready",
        version: 1,
        kind: "predicate",
        description: "cooldown deadline elapsed for key",
        input_ports: &["event:NormalizedEvent", "key:string|ref"],
        output_port: "bool",
        permission: "state.get",
        cost: 2,
        example: r#"{"op":"cooldown.ready","key":"faq/$topic"}"#,
        ts_signature: "export declare function cooldownReady(key: string): Promise<boolean>;",
    },
    CatalogEntry {
        name: "flood.exceeds",
        version: 1,
        kind: "predicate",
        description: "exact 24h message count strictly exceeds threshold",
        input_ports: &["threshold:number"],
        output_port: "bool",
        permission: "stats.count",
        cost: 3,
        example: r#"{"op":"flood.exceeds","threshold":500}"#,
        ts_signature: "export declare function statsCount(seconds: 86400): Promise<number>;",
    },
    CatalogEntry {
        name: "reply",
        version: 1,
        kind: "action",
        description: "send reply message",
        input_ports: &["text:string"],
        output_port: "action",
        permission: "reply",
        cost: 1,
        example: r#"{"op":"reply","text":"ok"}"#,
        ts_signature: "export type ReplyAction = ['reply', string];",
    },
    CatalogEntry {
        name: "interaction",
        version: 1,
        kind: "action",
        description: "record interaction between actor and target",
        input_ports: &["actor:string|ref", "verb:string|ref", "target:string|ref"],
        output_port: "action",
        permission: "interaction",
        cost: 1,
        example: r#"{"op":"interaction","actor":"$user","verb":"$command","target":"$replyUser"}"#,
        ts_signature: "export type InteractionAction = ['interaction', string, string, string];",
    },
    CatalogEntry {
        name: "cooldown.start",
        version: 1,
        kind: "action",
        description: "set cooldown deadline",
        input_ports: &["key:string|ref", "seconds:number"],
        output_port: "action",
        permission: "state.put",
        cost: 1,
        example: r#"{"op":"cooldown.start","key":"faq/$topic","seconds":60}"#,
        ts_signature: "export type PutAction = ['put', string, unknown];",
    },
    CatalogEntry {
        name: "mute",
        version: 1,
        kind: "action",
        description: "request mute sanction",
        input_ports: &["user:string|ref", "seconds:number"],
        output_port: "action",
        permission: "mute",
        cost: 1,
        example: r#"{"op":"mute","user":"$user","seconds":300}"#,
        ts_signature: "export type MuteAction = ['mute', string, number];",
    },
    CatalogEntry {
        name: "review",
        version: 1,
        kind: "action",
        description: "enqueue message for spam review",
        input_ports: &["event:NormalizedEvent"],
        output_port: "action",
        permission: "review",
        cost: 1,
        example: r#"{"op":"review"}"#,
        ts_signature: "export type ReviewAction = ['review', string];",
    },
];

/// Generates `.d.ts` declarations (including `register(...)` for T08 `.trigger.ts`).
pub fn generate_dts() -> String {
    let mut out = String::from(
        "// Generated from anatase::features::rules::registry::CATALOG. Do not edit by hand.\n\
         export interface RuleMeta {\n\
         \x20 readonly id: string;\n\
         \x20 readonly on: 'message.created' | 'message.edited' | 'member.joined' | 'member.left' | 'reaction.changed' | 'timer.fired';\n\
         \x20 readonly priority?: number;\n\
         \x20 readonly flow?: 'continue' | 'stop';\n\
         \x20 readonly needs: readonly ('state.get'|'state.put'|'stats.count'|'reply'|'interaction'|'review'|'mute')[];\n\
         }\n\
         export interface Message {\n\
         \x20 readonly kind: string;\n\
         \x20 readonly chat: string;\n\
         \x20 readonly user: string | null;\n\
         \x20 readonly id: string | null;\n\
         \x20 readonly at: number;\n\
         \x20 readonly topic: string | null;\n\
         \x20 readonly admin: boolean;\n\
         \x20 readonly text: string | null;\n\
         \x20 readonly replyUser: string | null;\n\
         \x20 readonly replyId: string | null;\n\
         }\n\
         export type Member = Message;\n\
         export interface Reaction extends Message { readonly author: string | null; readonly oldReactions: readonly string[]; readonly newReactions: readonly string[]; }\n\
         export type Timer = Message;\n\
         export type Action = ReplyAction | InteractionAction | PutAction | ReviewAction | MuteAction;\n\
         export declare function register<T extends RuleMeta['on']>(meta: RuleMeta & {on:T}, handler: (e: T extends 'reaction.changed' ? Reaction : Message) => Promise<Action[]>): void;\n\
         export declare const state: { get(key: string): Promise<unknown> };\n\
         export declare const text: { fold(value: string): Promise<string> };\n\
         export declare const stats: { count(seconds: number): Promise<number> };\n",
    );
    for entry in CATALOG.iter().filter(|e| e.kind == "action") {
        out.push_str(&format!(
            "// {} v{} ({}) — {} [grant: {}]\n{}\n",
            entry.name,
            entry.version,
            entry.kind,
            entry.description,
            entry.permission,
            entry.ts_signature
        ));
    }
    out.replace("export ", "")
}

/// Generates human-readable help text from the single catalog.
pub fn generate_help() -> String {
    let mut out = String::from("Anatase rules operation catalog:\n");
    for entry in CATALOG {
        out.push_str(&format!(
            "- {} v{} ({}) — {} [permission: {}; cost: {}]\n  example: {}\n",
            entry.name,
            entry.version,
            entry.kind,
            entry.description,
            entry.permission,
            entry.cost,
            entry.example
        ));
    }
    out
}

/// Generates machine-readable JSON schema describing operations, graph ports,
/// types, and allowed edges for future visual graph editors (T11).
pub fn generate_schema_json() -> Value {
    let valid_edges = serde_json::json!([
        { "from": "bool", "to": "all|any|not" },
        { "from": "all|any|not", "to": "when" },
        { "from": "when", "to": "action" }
    ]);
    let grant_names: Vec<&str> = [
        Grant::StateRead,
        Grant::StatsRead,
        Grant::StateWrite,
        Grant::Reply,
        Grant::Interaction,
        Grant::Points,
        Grant::PointsCompensate,
        Grant::Review,
        Grant::Mute,
        Grant::Delete,
        Grant::After,
        Grant::Cancel,
    ]
    .iter()
    .map(|g| g.as_str())
    .collect();

    let operations: Vec<_> = CATALOG
        .iter()
        .map(|entry| {
            let mut info = serde_json::to_value(entry).expect("static operation");
            info["events"] = serde_json::json!(contexts(entry.name, entry.kind));
            if entry.kind == "predicate" {
                info.as_object_mut().unwrap().remove("ts_signature");
            }
            info
        })
        .collect();
    serde_json::json!({
        "schema_version": 1,
        "grants": grant_names,
        "operations": operations,
        "graph": {
            "node_kinds": ["predicate", "all", "any", "not", "action"],
            "valid_edges": valid_edges
        }
    })
}
