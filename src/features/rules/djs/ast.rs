//! T08: Strict TypeScript AST validator for single-file `*.trigger.ts` rules.
//!
//! Uses `oxc_parser` (pure Rust, zero Node, zero regex, zero execution).
//! Enforces:
//! - Exactly one top-level `register(meta, async (e: ...) => { ... })` call.
//! - No imports, directives, extra statements, or top-level bindings.
//! - `meta` is a plain object literal with literal values only, no spread,
//!   no duplicate keys, no computed keys/values.
//! - Required keys: `id` (non-empty string), `on` (supported subscription),
//!   `needs` (array of valid grant names).
//! - Optional keys: `priority` (number, default 100), `flow` (`"continue"` | `"stop"`, default `"continue"`).
//! - Error positions (`line`, `column`) map directly back to the original file.

use std::collections::BTreeSet;

use oxc_allocator::Allocator;
use oxc_ast::ast::{
    Argument, BindingPattern, Expression, ObjectPropertyKind, PropertyKey, Statement,
};
use oxc_parser::Parser;
use oxc_span::{GetSpan, SourceType};
use telorite_dptree::declarative::Flow;

use crate::features::rules::{loader::LoadError, plan::Grant};

pub const SUPPORTED_EVENTS: &[&str] = &[
    "message.created",
    "message.edited",
    "member.joined",
    "member.left",
    "reaction.changed",
    "timer.fired",
];

pub const MAX_TRIGGER_BYTES: usize = 128 * 1024;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParsedTrigger {
    pub id: String,
    pub on: String,
    pub priority: i64,
    pub flow: Flow,
    pub needs: BTreeSet<Grant>,
    /// Extracted async callback body wrapped for `djs.wasm` execution.
    pub runtime_source: String,
}

fn byte_to_line_col(source: &str, offset: usize) -> (usize, usize) {
    let clamped = source.floor_char_boundary(offset);
    let prefix = &source[..clamped];
    let line = prefix.bytes().filter(|&b| b == b'\n').count() + 1;
    let col = prefix
        .rfind('\n')
        .map(|pos| prefix[pos + 1..].chars().count() + 1)
        .unwrap_or_else(|| prefix.chars().count() + 1);
    (line, col)
}

fn err_at(
    file: &str,
    source: &str,
    offset: usize,
    kind: &str,
    msg: impl Into<String>,
) -> LoadError {
    let (line, column) = byte_to_line_col(source, offset);
    LoadError {
        file: file.to_owned(),
        line: Some(line),
        column: Some(column),
        kind: kind.to_owned(),
        message: msg.into(),
    }
}

/// Parses and validates a single `*.trigger.ts` file without executing it.
pub fn parse_trigger_ts(file: &str, source: &str) -> Result<ParsedTrigger, LoadError> {
    if source.len() > MAX_TRIGGER_BYTES {
        return Err(LoadError {
            file: file.to_owned(),
            line: Some(1),
            column: Some(1),
            kind: "limit".into(),
            message: format!("trigger file exceeds {MAX_TRIGGER_BYTES} bytes"),
        });
    }

    let allocator = Allocator::default();
    let parsed = Parser::new(&allocator, source, SourceType::ts()).parse();
    if let Some(first_err) = parsed.diagnostics.first() {
        let offset = first_err
            .labels
            .first()
            .map(|l| l.offset() as usize)
            .unwrap_or(0);
        return Err(err_at(
            file,
            source,
            offset,
            "syntax",
            first_err.message.to_string(),
        ));
    }

    if !parsed.program.directives.is_empty() {
        return Err(err_at(
            file,
            source,
            parsed.program.directives[0].span.start as usize,
            "structure",
            "directives are not allowed at top level",
        ));
    }
    if parsed.program.body.len() != 1 {
        let off = parsed
            .program
            .body
            .get(1)
            .map(|s| match s {
                Statement::ExpressionStatement(es) => es.span.start as usize,
                _ => 0,
            })
            .unwrap_or(0);
        return Err(err_at(
            file,
            source,
            off,
            "structure",
            "expected exactly one top-level `register(meta, async (e) => ...)` statement",
        ));
    }

    let Statement::ExpressionStatement(stmt) = &parsed.program.body[0] else {
        return Err(err_at(
            file,
            source,
            0,
            "structure",
            "top-level statement must be `register(meta, async (e) => ...)`",
        ));
    };
    let Expression::CallExpression(call) = &stmt.expression else {
        return Err(err_at(
            file,
            source,
            stmt.span.start as usize,
            "structure",
            "top-level expression must be a `register(...)` call",
        ));
    };
    let Expression::Identifier(callee) = &call.callee else {
        return Err(err_at(
            file,
            source,
            call.span.start as usize,
            "structure",
            "callee must be identifier `register`",
        ));
    };
    if callee.name.as_str() != "register" {
        return Err(err_at(
            file,
            source,
            callee.span.start as usize,
            "structure",
            format!("expected `register(...)`, found `{}(...)`", callee.name),
        ));
    }
    if call.arguments.len() != 2 {
        return Err(err_at(
            file,
            source,
            call.span.start as usize,
            "structure",
            "`register` requires exactly 2 arguments: (meta, async handler)",
        ));
    }

    let meta_expr = match &call.arguments[0] {
        Argument::SpreadElement(s) => {
            return Err(err_at(
                file,
                source,
                s.span.start as usize,
                "meta",
                "spread not allowed",
            ));
        }
        arg => arg.to_expression(),
    };
    let Expression::ObjectExpression(meta_obj) = meta_expr else {
        return Err(err_at(
            file,
            source,
            call.span.start as usize,
            "meta",
            "register metadata must be an object literal",
        ));
    };

    let mut seen_keys = BTreeSet::new();
    let mut id: Option<String> = None;
    let mut on: Option<String> = None;
    let mut priority: i64 = 100;
    let mut flow = Flow::Continue;
    let mut needs: Option<BTreeSet<Grant>> = None;

    for prop in &meta_obj.properties {
        let ObjectPropertyKind::ObjectProperty(p) = prop else {
            return Err(err_at(
                file,
                source,
                meta_obj.span.start as usize,
                "meta",
                "spread properties are not allowed in register metadata",
            ));
        };
        if p.key.is_computed() {
            return Err(err_at(
                file,
                source,
                p.span.start as usize,
                "meta",
                "computed keys are not allowed in register metadata",
            ));
        }
        let key_name = match &p.key {
            PropertyKey::StaticIdentifier(id) => id.name.as_str(),
            PropertyKey::StringLiteral(s) => s.value.as_str().ok_or_else(|| {
                err_at(
                    file,
                    source,
                    s.span.start as usize,
                    "meta",
                    "invalid UTF-16",
                )
            })?,
            _ => {
                return Err(err_at(
                    file,
                    source,
                    p.span.start as usize,
                    "meta",
                    "metadata keys must be identifiers or string literals",
                ));
            }
        };
        if !seen_keys.insert(key_name.to_owned()) {
            return Err(err_at(
                file,
                source,
                p.span.start as usize,
                "meta",
                format!("duplicate metadata key `{key_name}`"),
            ));
        }
        match key_name {
            "id" => {
                let Expression::StringLiteral(s) = &p.value else {
                    return Err(err_at(
                        file,
                        source,
                        p.span.start as usize,
                        "meta",
                        "`id` must be a string literal",
                    ));
                };
                if s.value.as_str().unwrap_or_default().trim().is_empty()
                    || s.value.len() > 128
                    || s.value
                        .as_str()
                        .unwrap_or_default()
                        .contains(char::is_control)
                {
                    return Err(err_at(
                        file,
                        source,
                        s.span.start as usize,
                        "meta",
                        "`id` must not be empty",
                    ));
                }
                id = Some(s.value.as_str().unwrap_or_default().to_owned());
            }
            "on" => {
                let Expression::StringLiteral(s) = &p.value else {
                    return Err(err_at(
                        file,
                        source,
                        p.span.start as usize,
                        "meta",
                        "`on` must be a string literal",
                    ));
                };
                if !SUPPORTED_EVENTS.contains(&s.value.as_str().ok_or_else(|| {
                    err_at(
                        file,
                        source,
                        s.span.start as usize,
                        "meta",
                        "invalid UTF-16",
                    )
                })?) {
                    return Err(err_at(
                        file,
                        source,
                        s.span.start as usize,
                        "meta",
                        format!(
                            "unsupported event subscription `{}`",
                            s.value.as_str().unwrap_or_default()
                        ),
                    ));
                }
                on = Some(s.value.as_str().unwrap_or_default().to_owned());
            }
            "priority" => {
                let Expression::NumericLiteral(n) = &p.value else {
                    return Err(err_at(
                        file,
                        source,
                        p.span.start as usize,
                        "meta",
                        "`priority` must be a numeric literal",
                    ));
                };
                if !n.value.is_finite() || n.value.fract() != 0.0 || n.value > i32::MAX as f64 {
                    return Err(err_at(
                        file,
                        source,
                        n.span.start as usize,
                        "meta",
                        "`priority` must be an integer literal",
                    ));
                }
                priority = n.value as i64;
            }
            "flow" => {
                let Expression::StringLiteral(s) = &p.value else {
                    return Err(err_at(
                        file,
                        source,
                        p.span.start as usize,
                        "meta",
                        "`flow` must be a string literal",
                    ));
                };
                flow = match s.value.as_str().ok_or_else(|| {
                    err_at(
                        file,
                        source,
                        s.span.start as usize,
                        "meta",
                        "invalid UTF-16",
                    )
                })? {
                    "continue" => Flow::Continue,
                    "stop" => Flow::Stop,
                    other => {
                        return Err(err_at(
                            file,
                            source,
                            s.span.start as usize,
                            "meta",
                            format!("unknown flow `{other}`, expected `continue` or `stop`"),
                        ));
                    }
                };
            }
            "needs" => {
                let Expression::ArrayExpression(arr) = &p.value else {
                    return Err(err_at(
                        file,
                        source,
                        p.span.start as usize,
                        "meta",
                        "`needs` must be an array literal",
                    ));
                };
                let mut set = BTreeSet::new();
                for elem in &arr.elements {
                    let Some(expr) = elem.as_expression() else {
                        return Err(err_at(
                            file,
                            source,
                            arr.span.start as usize,
                            "meta",
                            "spread or hole not allowed in `needs`",
                        ));
                    };
                    let Expression::StringLiteral(s) = expr else {
                        return Err(err_at(
                            file,
                            source,
                            arr.span.start as usize,
                            "meta",
                            "`needs` entries must be string literals",
                        ));
                    };
                    let grant = Grant::parse(s.value.as_str().ok_or_else(|| {
                        err_at(
                            file,
                            source,
                            s.span.start as usize,
                            "meta",
                            "invalid UTF-16",
                        )
                    })?)
                    .ok_or_else(|| {
                        err_at(
                            file,
                            source,
                            s.span.start as usize,
                            "meta",
                            format!(
                                "unknown grant `{}` in `needs`",
                                s.value.as_str().unwrap_or_default()
                            ),
                        )
                    })?;
                    if !matches!(
                        grant,
                        Grant::StateRead
                            | Grant::StatsRead
                            | Grant::StateWrite
                            | Grant::Reply
                            | Grant::Interaction
                            | Grant::Mute
                            | Grant::Review
                    ) {
                        return Err(err_at(
                            file,
                            source,
                            s.span.start as usize,
                            "meta",
                            "capability is not available in scripts",
                        ));
                    }
                    if !set.insert(grant) {
                        return Err(err_at(
                            file,
                            source,
                            s.span.start as usize,
                            "meta",
                            "duplicate grant",
                        ));
                    }
                }
                needs = Some(set);
            }
            other => {
                return Err(err_at(
                    file,
                    source,
                    p.span.start as usize,
                    "meta",
                    format!("unknown metadata key `{other}`"),
                ));
            }
        }
    }

    let id = id.ok_or_else(|| {
        err_at(
            file,
            source,
            meta_obj.span.start as usize,
            "meta",
            "missing `id`",
        )
    })?;
    let on = on.ok_or_else(|| {
        err_at(
            file,
            source,
            meta_obj.span.start as usize,
            "meta",
            "missing `on`",
        )
    })?;
    let needs = needs.ok_or_else(|| {
        err_at(
            file,
            source,
            meta_obj.span.start as usize,
            "meta",
            "missing `needs`",
        )
    })?;

    let handler_expr = match &call.arguments[1] {
        Argument::SpreadElement(s) => {
            return Err(err_at(
                file,
                source,
                s.span.start as usize,
                "handler",
                "spread not allowed",
            ));
        }
        arg => arg.to_expression(),
    };
    let Expression::ArrowFunctionExpression(arrow) = handler_expr else {
        return Err(err_at(
            file,
            source,
            call.span.start as usize,
            "handler",
            "second argument to `register` must be an async arrow function",
        ));
    };
    if !arrow.r#async {
        return Err(err_at(
            file,
            source,
            arrow.span.start as usize,
            "handler",
            "register callback must be `async`",
        ));
    }
    if arrow.params.items.len() != 1 || arrow.params.rest.is_some() {
        return Err(err_at(
            file,
            source,
            arrow.params.span.start as usize,
            "handler",
            "register callback must take exactly one identifier parameter",
        ));
    }
    if !matches!(
        &arrow.params.items[0].pattern,
        BindingPattern::BindingIdentifier(_)
    ) {
        return Err(err_at(
            file,
            source,
            arrow.params.span.start as usize,
            "handler",
            "register callback parameter must be a plain identifier",
        ));
    }

    let param = &arrow.params.items[0];
    let ty = match on.as_str() {
        "member.joined" | "member.left" => "Member",
        "reaction.changed" => "Reaction",
        "timer.fired" => "Timer",
        _ => "Message",
    };
    if arrow.get_expression().is_some()
        || param.initializer.is_some()
        || param.optional
        || param
            .type_annotation
            .as_ref()
            .is_none_or(|a| a.type_annotation.span().source_text(source).trim() != ty)
    {
        return Err(err_at(
            file,
            source,
            param.span.start as usize,
            "handler",
            format!("expected async (e: {ty}) => {{ ... }}"),
        ));
    }
    let built = oxc_semantic::SemanticBuilder::new()
        .with_check_syntax_error(true)
        .with_build_nodes(true)
        .build(&parsed.program);
    if let Some(err) = built.diagnostics.first() {
        return Err(err_at(
            file,
            source,
            err.labels.first().map_or(0, |l| l.offset() as usize),
            "syntax",
            err.message.to_string(),
        ));
    }
    let sem = built.semantic;
    for node in sem.nodes().iter() {
        if matches!(node.kind(), oxc_ast::AstKind::ImportExpression(_)) {
            return Err(err_at(
                file,
                source,
                node.kind().span().start as usize,
                "handler",
                "imports are unavailable",
            ));
        }
    }
    for (name, refs) in sem.scoping().root_unresolved_references() {
        for id in refs {
            let reference = sem.scoping().get_reference(*id);
            let at = sem.nodes().kind(reference.node_id()).span().start;
            if reference.is_type()
                || at == callee.span.start
                || matches!(
                    name.as_str(),
                    "text"
                        | "undefined"
                        | "String"
                        | "Number"
                        | "Boolean"
                        | "Array"
                        | "JSON"
                        | "Error"
                        | "Object"
                        | "Promise"
                        | "Math"
                )
                || (name.as_str() == "state" && needs.contains(&Grant::StateRead))
                || (name.as_str() == "stats" && needs.contains(&Grant::StatsRead))
            {
                continue;
            }
            return Err(err_at(
                file,
                source,
                at as usize,
                "handler",
                "external binding or undeclared read capability",
            ));
        }
    }
    let fn_slice = &source[arrow.span.start as usize..arrow.span.end as usize];
    let runtime_source = format!("return await ({fn_slice})(e)");

    Ok(ParsedTrigger {
        id,
        on,
        priority,
        flow,
        needs,
        runtime_source,
    })
}
