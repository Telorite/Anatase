//! Commands receive only a scoped capability.
//! ```compile_fail
//! use anatase_engine_api::Statistics;
//! fn bypass(engine: &impl Statistics) { let _ = &engine.pool; }
//! ```
//! ```compile_fail
//! use anatase_engine_api::{Statistics,StatsPeriod};
//! fn other_chat(engine: &impl Statistics) { engine.report(StatsPeriod::Day, 123); }
//! ```
use anatase_engine_api::{Failure, RankingLookback, Statistics, StatsPeriod};

use anatase_engine_api::{Ranking, Rankings, UserStatistics};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StatsRender {
    Html,
    Rich,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UserStatsArgs {
    pub target: Option<String>,
    pub render: StatsRender,
    pub ephemeral: bool,
}

pub fn parse_user_stats_args(args: &str) -> UserStatsArgs {
    let target = strip_output_flags(args);
    UserStatsArgs {
        target: (!target.is_empty()).then_some(target),
        render: render_from_args(args),
        ephemeral: args.split_whitespace().any(is_ephemeral_flag),
    }
}

pub fn render_from_args(args: &str) -> StatsRender {
    if args.split_whitespace().any(is_plain_render_flag) {
        StatsRender::Html
    } else {
        StatsRender::Rich
    }
}

/// Typed `/topword` query. `Phrase` is the historical normalized phrase.
/// `Mask` and `Regex` keep the typed fields joined by single spaces;
/// regex fields stay verbatim (case and metacharacters preserved).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WordQuery {
    Phrase(String),
    Mask(String),
    Regex(String),
}

impl WordQuery {
    pub fn display(&self) -> String {
        match self {
            Self::Phrase(word) | Self::Mask(word) | Self::Regex(word) => word.clone(),
        }
    }

    pub fn engine_query(&self) -> anatase_engine_api::WordQuery<'_> {
        match self {
            Self::Phrase(word) => anatase_engine_api::WordQuery::Phrase(word),
            Self::Mask(word) => anatase_engine_api::WordQuery::Mask(word),
            Self::Regex(word) => anatase_engine_api::WordQuery::Regex(word),
        }
    }

    pub fn phrase(&self) -> Option<&str> {
        match self {
            Self::Phrase(word) => Some(word),
            Self::Mask(_) | Self::Regex(_) => None,
        }
    }
}

/// Why a `/topword` invocation must not search. The adapter renders the
/// exact participant-facing text; the parser only classifies.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WordHint {
    Usage,
    /// Input looks like a regex (character class plus quantifier) but was
    /// given without `-re` or `--re`. Carries the suggested regex argument.
    RegexLike(String),
    /// `-re *` or `--re *` was given; a bare `/topword *` already means every word.
    RegexStar,
}

pub struct TopWordArgs {
    pub query: WordQuery,
    pub render: StatsRender,
}

const TOP_WORD_QUOTES: [(char, char); 3] = [('"', '"'), ('«', '»'), ('“', '”')];

/// Starting template limits from the topword design: at most 64 useful
/// characters and eight fields. Ordinary phrases keep their historical
/// 64-character limit inside `normalized_top_word`.
pub const TOP_WORD_MAX_QUERY_CHARS: usize = 64;
pub const TOP_WORD_MAX_TEMPLATE_FIELDS: usize = 8;

/// Template length is measured on the fields joined by single spaces,
/// exactly as the command scanner does. Use this same boundary for typed
/// queries handed directly to the ranking service.
pub fn top_word_template_within_limits(text: &str) -> bool {
    let mut chars = 0usize;
    let mut count = 0usize;
    for field in text.split_whitespace() {
        count += 1;
        if count > TOP_WORD_MAX_TEMPLATE_FIELDS {
            return false;
        }
        chars = chars.saturating_add(usize::from(count > 1));
        chars = chars.saturating_add(field.chars().count());
        if chars > TOP_WORD_MAX_QUERY_CHARS {
            return false;
        }
    }
    count != 0
}
/// Compiled-size cap shared by the regex hint validation here and the
/// ranking service's template compilation, so a suggestion the bot makes
/// is measured by exactly the rules the search itself applies.
pub const TOP_WORD_TEMPLATE_COMPILED_SIZE_LIMIT: usize = 1 << 20;

/// Build one anchored, case-insensitive template field under the shared
/// compiled-size limits. This is the single construction both the hint
/// path (this crate) and the search (ranking service) validate against.
///
/// The raw field is syntax-checked first, as written: wrapping it in a
/// group must never repair invalid syntax (`к)от(` would otherwise
/// become a valid grouped pattern). Anchoring then compiles the grouped
/// form once; if that fails only because a verbose-mode `#` comment
/// swallows the suffix (`(?x)кот#пример`), a newline-terminated variant
/// is tried, which is ignored under the same verbose mode.
pub fn build_template_field(
    field: &str,
) -> Result<regex::Regex, Box<dyn std::error::Error + Send + Sync + 'static>> {
    build_template_field_with_limit(field, TOP_WORD_TEMPLATE_COMPILED_SIZE_LIMIT)
}

pub fn build_template_field_with_limit(
    field: &str,
    size_limit: usize,
) -> Result<regex::Regex, Box<dyn std::error::Error + Send + Sync + 'static>> {
    regex_syntax::ast::parse::Parser::new().parse(field)?;
    let build = |pattern: &str| {
        regex::RegexBuilder::new(pattern)
            .case_insensitive(true)
            .size_limit(size_limit)
            .dfa_size_limit(size_limit)
            .build()
    };
    match build(&format!(r"\A(?:{field})\z")) {
        Ok(pattern) => Ok(pattern),
        Err(first) => build(&format!("\\A(?:{field}\n)\\z")).map_err(|_| Box::new(first) as _),
    }
}

/// Whether `field`, anchored to a whole token, accepts the empty word.
/// Uncompilable fields report `false` here; callers that must reject
/// them check `build_template_field` directly.
pub fn template_field_accepts_empty(field: &str) -> bool {
    match build_template_field(field) {
        Ok(pattern) => pattern.is_match(""),
        Err(_) => false,
    }
}

pub fn parse_top_word_args(args: &str) -> Option<TopWordArgs> {
    let parsed = parse_word_args(args);
    Some(TopWordArgs {
        query: parsed.query?,
        render: parsed.output.render,
    })
}

fn normalized_top_word(cleaned: &str) -> Option<String> {
    let cleaned = cleaned.trim();
    let phrase = match TOP_WORD_QUOTES
        .iter()
        .find(|(open, _)| cleaned.starts_with(*open))
    {
        Some(&(open, close)) => cleaned.strip_prefix(open)?.strip_suffix(close)?.trim(),
        None => cleaned,
    };
    if phrase.chars().count() > 64
        || phrase.split_whitespace().any(|part| {
            is_plain_render_flag(part) || is_rich_render_flag(part) || is_ephemeral_flag(part)
        })
    {
        return None;
    }

    // The archive splits messages at punctuation. Split the query the same
    // way: a comma separates two words; it never joins them into one.
    // PostgreSQL folds both sides under the same collation.
    let words = phrase
        .split(|c: char| !c.is_alphanumeric())
        .filter(|word| !word.is_empty())
        .collect::<Vec<_>>()
        .join(" ");
    (!words.is_empty()).then_some(words)
}

struct WordScan {
    output: Output,
    phrase_tokens: Vec<String>,
    regex_fields: Option<Vec<String>>,
    invalid: bool,
}

/// Single scan shared by `WordArgs::from_str` and `parse_top_word_args`.
/// Output flags are recognized only outside quotes and before a regex mode
/// marker (`-re` or `--re`); everything after it is a verbatim regex field. The mode
/// is decided here, before any normalization can drop metacharacters.
fn scan_top_word(raw: &str) -> WordScan {
    let mut scan = WordScan {
        output: Output {
            render: StatsRender::Rich,
            ephemeral: false,
        },
        phrase_tokens: Vec::new(),
        regex_fields: None,
        invalid: false,
    };
    let mut closing_quote: Option<char> = None;
    for part in raw.split_whitespace() {
        if let Some(fields) = scan.regex_fields.as_mut() {
            fields.push(part.to_string());
            continue;
        }
        if let Some(close) = closing_quote {
            if part.ends_with(close) {
                closing_quote = None;
            }
            scan.phrase_tokens.push(part.to_string());
            continue;
        }
        if matches!(part, "-re" | "--re") {
            if scan.phrase_tokens.is_empty() {
                scan.regex_fields = Some(Vec::new());
            } else {
                // Output keys belong before the marker; a late marker after
                // phrase tokens is not a mode switch.
                scan.invalid = true;
            }
            continue;
        }
        if is_plain_render_flag(part) {
            scan.output.render = StatsRender::Html;
            continue;
        }
        if is_rich_render_flag(part) {
            continue;
        }
        if is_ephemeral_flag(part) {
            scan.output.ephemeral = true;
            continue;
        }
        if scan.phrase_tokens.is_empty() {
            closing_quote = TOP_WORD_QUOTES.into_iter().find_map(|(open, close)| {
                let rest = part.strip_prefix(open)?;
                (!rest.ends_with(close)).then_some(close)
            });
        }
        scan.phrase_tokens.push(part.to_string());
    }
    scan
}

fn parse_word_args(raw: &str) -> WordArgs {
    let scan = scan_top_word(raw);
    let output = scan.output.clone();
    let (query, hint) = build_word_query(scan);
    WordArgs {
        query,
        hint,
        output,
    }
}

fn build_word_query(scan: WordScan) -> (Option<WordQuery>, Option<WordHint>) {
    if scan.invalid {
        return (None, Some(WordHint::Usage));
    }
    if let Some(fields) = scan.regex_fields {
        if fields.len() == 1 && fields[0] == "*" {
            return (None, Some(WordHint::RegexStar));
        }
        let joined = fields.join(" ");
        if !top_word_template_within_limits(&joined) {
            return (None, Some(WordHint::Usage));
        }
        return (Some(WordQuery::Regex(joined)), None);
    }
    let cleaned = scan.phrase_tokens.join(" ");
    let cleaned = cleaned.trim();
    if cleaned.is_empty() {
        return (None, Some(WordHint::Usage));
    }
    let quoted = TOP_WORD_QUOTES
        .iter()
        .any(|(open, _)| cleaned.starts_with(*open));
    if !quoted {
        // Template limits apply before any hint is formed: the bot must
        // never suggest a command it would itself reject for length or
        // field count.
        let over_template_limits = !top_word_template_within_limits(cleaned);
        if regex_like_trigger(cleaned) {
            if over_template_limits {
                return (None, Some(WordHint::Usage));
            }
            return match regex_like_suggestion(cleaned) {
                Some(suggestion) => (None, Some(WordHint::RegexLike(suggestion))),
                // No valid template can be suggested safely; generic
                // usage still points at `-re` without inventing one.
                None => (None, Some(WordHint::Usage)),
            };
        }
        if is_mask_candidate(cleaned) {
            if over_template_limits {
                return (None, Some(WordHint::Usage));
            }
            return (Some(WordQuery::Mask(cleaned.to_string())), None);
        }
    }
    match normalized_top_word(cleaned) {
        Some(phrase) => (Some(WordQuery::Phrase(phrase)), None),
        None => (None, Some(WordHint::Usage)),
    }
}

/// Outside quotes a query made only of letters, digits, spaces and at
/// least one `*` is a mask. Anything else keeps the historical phrase
/// punctuation splitting.
fn is_mask_candidate(cleaned: &str) -> bool {
    cleaned.contains('*')
        && cleaned
            .chars()
            .all(|c| c.is_alphanumeric() || c == '*' || c.is_whitespace())
}

/// A real bracketed class immediately quantified anywhere in an unquoted
/// field. Do not treat escaped brackets or regex comments as class syntax.
fn contains_quantified_class(ast: &regex_syntax::ast::Ast) -> bool {
    use regex_syntax::ast::Ast;
    match ast {
        Ast::Repetition(rep) => {
            matches!(rep.ast.as_ref(), Ast::ClassBracketed(_))
                || contains_quantified_class(&rep.ast)
        }
        Ast::Group(group) => contains_quantified_class(&group.ast),
        Ast::Alternation(alt) => alt.asts.iter().any(contains_quantified_class),
        Ast::Concat(concat) => concat.asts.iter().any(contains_quantified_class),
        _ => false,
    }
}

fn regex_like_trigger(cleaned: &str) -> bool {
    if !cleaned.contains('[') {
        return false;
    }
    cleaned.split_whitespace().any(|field| {
        if !field.contains('[') {
            return false;
        }
        match regex_syntax::ast::parse::Parser::new().parse(field) {
            Ok(ast) => contains_quantified_class(&ast),
            // Preserve generic usage for malformed lookalikes without
            // treating escaped literal delimiters as a real class.
            Err(_) => malformed_quantified_class(field),
        }
    })
}

/// Diagnostic-only delimiter recovery using parser errors, not a second
/// regex grammar. Newline terminates a possible verbose comment before
/// appending the missing close. Replace an unmatched `)` with a neutral
/// literal rather than deleting it, so no quantifier becomes adjacent to
/// a different original atom. The returned AST is used ONLY to classify
/// an invalid input; never compile or suggest this diagnostic copy.
fn diagnostic_regex_ast(field: &str) -> Option<regex_syntax::ast::WithComments> {
    use regex_syntax::ast::ErrorKind;
    let mut diagnostic = field.to_owned();
    // All callers already enforce the 64-character template boundary.
    // Each repair consumes one of these bounded parser attempts.
    for _ in 0..=field.chars().count() {
        match regex_syntax::ast::parse::Parser::new().parse_with_comments(&diagnostic) {
            Ok(ast) => return Some(ast),
            Err(error) => match error.kind() {
                ErrorKind::GroupUnclosed => diagnostic.push_str("\n)"),
                ErrorKind::ClassUnclosed => diagnostic.push_str("\n]"),
                ErrorKind::GroupUnopened => {
                    let offset = error.span().start.offset;
                    if diagnostic.as_bytes().get(offset) != Some(&b')') {
                        return None;
                    }
                    diagnostic.replace_range(offset..offset + 1, "a");
                }
                _ => return None,
            },
        }
    }
    None
}

/// Fields contain no whitespace/newlines. A parser-confirmed verbose
/// comment therefore consumes the remaining field. For other syntax
/// errors where the prefix itself cannot be recovered, stop at the
/// ambiguous hash rather than guessing whether a class after it is
/// literal/commented. Genuine class lookalikes before it remain visible.
fn diagnostic_noncomment_prefix(field: &str) -> &str {
    for (offset, _) in field.match_indices('#') {
        let Some(ast) = diagnostic_regex_ast(&field[..=offset]) else {
            return &field[..offset];
        };
        if let Some(comment) = ast.comments.first() {
            return &field[..comment.span.start.offset];
        }
    }
    field
}

/// On a failed whole-field parse, only a complete outer bracketed
/// class followed by a quantifier is a lookalike. The inner class of
/// `[[кот]+]` is not repeated: that `+` is a member of its parent class.
/// Use the same AST parser on the complete outer class and retain generic
/// usage for malformed class ranges/escapes. Never suggest a pattern
/// unless the complete original field compiles.
fn malformed_quantified_class(field: &str) -> bool {
    use regex_syntax::ast::{Ast, ErrorKind};
    // This path is unquoted: normalized_top_word rejects raw length
    // above 64 BEFORE punctuation splitting. So returning false here
    // cannot produce a phrase search for an overlong field; both paths
    // still yield Usage. Candidate substrings therefore stay bounded.
    if field.chars().count() > TOP_WORD_MAX_QUERY_CHARS {
        return false;
    }
    // Verbose/scoped flag and comment semantics come from regex-syntax.
    // Avoid diagnostic parsing entirely on the no-comment fallback path.
    let field = if field.contains('#') {
        if let Some(ast) = diagnostic_regex_ast(field) {
            return contains_quantified_class(&ast.ast);
        }
        diagnostic_noncomment_prefix(field)
    } else {
        field
    };
    let mut opens = Vec::new();
    let mut chars = field.char_indices();
    while let Some((offset, ch)) = chars.next() {
        match ch {
            '\\' => {
                // A backslash consumes its next character; odd/even escape
                // parity is correct without treating escaped brackets as
                // a nesting boundary.
                let _ = chars.next();
            }
            '[' => opens.push(offset),
            ']' => {
                let Some(&open) = opens.last() else {
                    continue;
                };
                // regex-syntax treats a leading `]` (also after initial
                // negation) as a literal member, not the closing bracket.
                if matches!(&field[open + 1..offset], "" | "^") {
                    continue;
                }
                let _ = opens.pop();
                // A quantifier-looking character INSIDE an enclosing class
                // is literal class syntax, even if the whole field failed
                // to parse (including an unclosed enclosing class).
                if !opens.is_empty()
                    || !field
                        .as_bytes()
                        .get(offset + 1)
                        .is_some_and(|q| matches!(q, b'*' | b'+' | b'?' | b'{'))
                {
                    continue;
                }
                match regex_syntax::ast::parse::Parser::new().parse(&field[open..=offset]) {
                    Ok(ast) if matches!(&ast, Ast::ClassBracketed(_)) => return true,
                    Err(error)
                        if matches!(
                            error.kind(),
                            ErrorKind::ClassRangeInvalid
                                | ErrorKind::ClassRangeLiteral
                                | ErrorKind::ClassEscapeInvalid
                                | ErrorKind::EscapeUnrecognized
                        ) =>
                    {
                        return true;
                    }
                    _ => {}
                }
            }
            _ => {}
        }
    }
    false
}

/// Build a regex suggestion that is itself a valid template under the
/// shared limits: every field must compile with `build_template_field`
/// and must not accept the empty word. The typed expression is kept
/// unchanged whenever it already satisfies that (`кот[ыа]?` must not
/// become `кот[ыа]+`). Only a field that is exactly one quantified
/// class accepting the empty word is tightened, in a way identical on
/// real (non-empty) tokens: `*`/`{0,}` -> `+`, `?` -> bare class
/// (exactly one character, not a whole word), `{0,N}` -> `{1,N}` for
/// `N >= 1`. Anything else yields `None` (generic usage, no suggestion).
fn regex_like_suggestion(cleaned: &str) -> Option<String> {
    cleaned
        .split_whitespace()
        .map(field_suggestion)
        .collect::<Option<Vec<_>>>()
        .map(|fields| fields.join(" "))
        .filter(|suggestion| top_word_template_within_limits(suggestion))
}

fn field_suggestion(field: &str) -> Option<String> {
    let pattern = build_template_field(field).ok()?;
    if !pattern.is_match("") {
        return Some(field.to_string());
    }
    let rewritten = rewrite_whole_class_quantifier(field)?;
    let check = build_template_field(&rewritten).ok()?;
    if check.is_match("") {
        return None;
    }
    Some(rewritten)
}

fn rewrite_whole_class_quantifier(field: &str) -> Option<String> {
    use regex_syntax::ast::{Ast, RepetitionKind, RepetitionRange};
    let ast = regex_syntax::ast::parse::Parser::new().parse(field).ok()?;
    let Ast::Repetition(rep) = &ast else {
        return None;
    };
    let Ast::ClassBracketed(class) = rep.ast.as_ref() else {
        return None;
    };
    // The span is in UTF-8 bytes and covers the entire outer class,
    // including escaped brackets, POSIX classes and nested set operators.
    let class = field.get(class.span.start.offset..class.span.end.offset)?;
    match &rep.op.kind {
        RepetitionKind::ZeroOrMore | RepetitionKind::Range(RepetitionRange::AtLeast(0)) => {
            Some(format!("{class}+"))
        }
        RepetitionKind::ZeroOrOne => Some(class.to_string()),
        RepetitionKind::Range(RepetitionRange::Bounded(0, upper)) if *upper > 0 => {
            Some(format!("{class}{{1,{upper}}}"))
        }
        _ => None,
    }
}

fn is_rich_render_flag(part: &str) -> bool {
    matches!(part, "-r" | "--rich")
}

fn is_plain_render_flag(part: &str) -> bool {
    matches!(part, "-p" | "--plain" | "--poor")
}

fn is_ephemeral_flag(part: &str) -> bool {
    part == "-e"
}

fn strip_output_flags(args: &str) -> String {
    args.split_whitespace()
        .filter(|part| {
            !is_rich_render_flag(part) && !is_plain_render_flag(part) && !is_ephemeral_flag(part)
        })
        .collect::<Vec<_>>()
        .join(" ")
}

pub fn status_period_from_args(args: &str) -> Option<StatsPeriod> {
    strip_output_flags(args)
        .split_whitespace()
        .next()
        .and_then(|period| match period.to_lowercase().as_str() {
            "day" | "daily" | "день" | "дня" => Some(StatsPeriod::Day),
            "week" | "weekly" | "неделя" | "неделю" => Some(StatsPeriod::Week),
            "month" | "monthly" | "месяц" => Some(StatsPeriod::Month),
            _ => None,
        })
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Output {
    pub render: StatsRender,
    pub ephemeral: bool,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PeriodArgs {
    pub period: StatsPeriod,
    pub output: Output,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TopArgs {
    pub lookback: Option<RankingLookback>,
    pub output: Output,
    pub invalid: bool,
}

impl std::str::FromStr for TopArgs {
    type Err = std::convert::Infallible;
    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        let cleaned = strip_output_flags(raw);
        let lookback = parse_ranking_lookback(&cleaned);
        Ok(Self {
            output: raw.parse()?,
            lookback,
            invalid: !cleaned.is_empty() && lookback.is_none(),
        })
    }
}

fn parse_ranking_lookback(raw: &str) -> Option<RankingLookback> {
    let (&unit, digits) = raw.as_bytes().split_last()?;
    let scale = match unit.to_ascii_lowercase() {
        b'd' => 1,
        b'w' => 7,
        b'm' => 30,
        _ => return None,
    };
    if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let value = std::str::from_utf8(digits).ok()?.parse::<u16>().ok()?;
    RankingLookback::from_days(value.checked_mul(scale)?)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WordArgs {
    /// Exactly one of `query` / `hint` is set for a parsed invocation.
    pub query: Option<WordQuery>,
    pub hint: Option<WordHint>,
    pub output: Output,
}

impl std::str::FromStr for Output {
    type Err = std::convert::Infallible;
    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        Ok(Self {
            render: render_from_args(raw),
            ephemeral: raw.split_whitespace().any(is_ephemeral_flag),
        })
    }
}
impl std::str::FromStr for PeriodArgs {
    type Err = std::convert::Infallible;
    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        Ok(Self {
            period: status_period_from_args(raw).unwrap_or(StatsPeriod::Day),
            output: raw.parse()?,
        })
    }
}
impl std::str::FromStr for WordArgs {
    type Err = std::convert::Infallible;
    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        Ok(parse_word_args(raw))
    }
}
impl std::str::FromStr for UserStatsArgs {
    type Err = std::convert::Infallible;
    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        Ok(parse_user_stats_args(raw))
    }
}

pub enum StatsCommand {
    Day(Output),
    Week(Output),
    Month(Output),
    Status(PeriodArgs),
    Top(TopArgs),
    Bottom(Output),
    Reactions(Output),
    Word(WordArgs),
    User(UserStatsArgs),
    Me(UserStatsArgs),
}
pub enum Report<C, R, U> {
    Chat(C),
    Ranked(R),
    User(U),
    WordUsage(WordHint),
    TopUsage,
}

impl StatsCommand {
    pub fn output(&self) -> Output {
        match self {
            Self::User(a) | Self::Me(a) => Output {
                render: a.render,
                ephemeral: a.ephemeral,
            },
            Self::Status(a) => a.output.clone(),
            Self::Word(a) => a.output.clone(),
            Self::Top(a) => a.output.clone(),
            Self::Day(o)
            | Self::Week(o)
            | Self::Month(o)
            | Self::Bottom(o)
            | Self::Reactions(o) => o.clone(),
        }
    }

    pub fn target(&self) -> Option<&str> {
        match self {
            Self::User(a) | Self::Me(a) => a.target.as_deref(),
            _ => None,
        }
    }

    pub fn fallback(&self, reply: Option<i64>, sender: Option<i64>) -> Option<i64> {
        if matches!(self, Self::Me(_)) {
            sender
        } else {
            reply.or(sender)
        }
    }

    pub async fn handle<C: Statistics, R: Rankings, U: UserStatistics>(
        &self,
        chat: &C,
        ranks: &R,
        users: &U,
    ) -> Result<Report<C::Report, R::Report, U::Report>, Failure> {
        let period = match self {
            Self::Day(_) => StatsPeriod::Day,
            Self::Week(_) => StatsPeriod::Week,
            Self::Month(_) => StatsPeriod::Month,
            Self::Status(a) => a.period,
            Self::User(_) | Self::Me(_) => {
                return users.user_report(self.target()).await.map(Report::User);
            }
            ranking => {
                let query = match ranking {
                    Self::Top(a) if a.invalid => return Ok(Report::TopUsage),
                    Self::Top(a) => a
                        .lookback
                        .map_or(Ranking::TopMessages, Ranking::TopMessagesSince),
                    Self::Bottom(_) => Ranking::BottomMessages,
                    Self::Reactions(_) => Ranking::Reactions,
                    Self::Word(a) => {
                        if let Some(hint) = a.hint.clone() {
                            return Ok(Report::WordUsage(hint));
                        }
                        match a.query.as_ref() {
                            Some(query) => Ranking::Word(query.engine_query()),
                            None => return Ok(Report::WordUsage(WordHint::Usage)),
                        }
                    }
                    _ => unreachable!(),
                };
                return ranks.ranking(query).await.map(Report::Ranked);
            }
        };
        chat.report(period).await.map(Report::Chat)
    }
}

#[cfg(feature = "ask")]
pub async fn forget(api: &impl anatase_engine_api::Conversation) -> Result<&'static str, Failure> {
    use anatase_engine_api::Forgotten;
    Ok(match api.forget().await? {
        Forgotten::UnknownScope => "Не могу проверить область этого диалога.",
        Forgotten::UnknownThread => "Не могу подтвердить цепочку ответа. Память не изменена.",
        Forgotten::Done => "Память этого диалога забыта.",
    })
}
#[cfg(test)]
mod tests {
    use super::*;
    struct Fake;
    impl Statistics for Fake {
        type Report = StatsPeriod;
        async fn report(&self, period: StatsPeriod) -> Result<StatsPeriod, Failure> {
            if period == StatsPeriod::Month {
                Err(Failure::Denied)
            } else {
                Ok(period)
            }
        }
    }
    impl Rankings for Fake {
        type Report = ();
        async fn ranking(&self, _: Ranking<'_>) -> Result<(), Failure> {
            panic!("unexpected ranking")
        }
    }
    impl UserStatistics for Fake {
        type Report = ();
        async fn user_report(&self, _: Option<&str>) -> Result<(), Failure> {
            panic!("unexpected user")
        }
    }
    #[test]
    fn word_phrase_punctuation_is_a_separator_not_an_error() {
        for (typed, expected) in [
            ("бобёр, где твой дом", "бобёр где твой дом"),
            ("слово!", "слово"),
            ("«бобёр, где твой дом?!»", "бобёр где твой дом"),
            ("“раз—два… три”", "раз два три"),
            ("123/456", "123 456"),
            ("один,два", "один два"),
        ] {
            let from_command: WordArgs = typed.parse().unwrap();
            assert_eq!(
                from_command.query.as_ref().and_then(WordQuery::phrase),
                Some(expected)
            );
            assert_eq!(
                parse_top_word_args(typed).unwrap().query.phrase(),
                Some(expected)
            );
        }

        for typed in ["", "…?! 🚀", "«—»", "«без пары", "-p -e"] {
            assert!(parse_top_word_args(typed).is_none(), "{typed:?}");
            let args: WordArgs = typed.parse().unwrap();
            assert!(args.query.is_none(), "{typed:?}");
            assert_eq!(args.hint, Some(WordHint::Usage), "{typed:?}");
        }
        let typed = format!("{}!", "я".repeat(64));
        assert!(parse_top_word_args(&typed).is_none());
    }

    #[test]
    fn word_flags_are_only_options_outside_quotes() {
        for raw in [
            r#""живые -p слова""#,
            "«живые --plain слова»",
            "“живые -e слова”",
        ] {
            let args: WordArgs = raw.parse().unwrap();
            assert!(args.query.is_none());
            assert_eq!(args.output.render, StatsRender::Rich);
            assert!(!args.output.ephemeral);
        }
        let args: WordArgs = r#"-e "живые слова" -p"#.parse().unwrap();
        assert_eq!(
            args.query.as_ref().and_then(WordQuery::phrase),
            Some("живые слова")
        );
        assert_eq!(args.output.render, StatsRender::Html);
        assert!(args.output.ephemeral);
    }

    #[test]
    fn word_mask_mode_needs_only_alphanumerics_spaces_and_stars() {
        for (typed, expected) in [
            ("кот*", "кот*"),
            ("*", "*"),
            ("**кот", "**кот"),
            ("* кот", "* кот"),
            ("к*т *", "к*т *"),
            ("2026*", "2026*"),
        ] {
            let args: WordArgs = typed.parse().unwrap();
            assert_eq!(
                args.query,
                Some(WordQuery::Mask(expected.to_string())),
                "{typed:?}"
            );
            assert_eq!(args.hint, None, "{typed:?}");
            assert_eq!(
                parse_top_word_args(typed).unwrap().query,
                WordQuery::Mask(expected.to_string()),
                "{typed:?}"
            );
        }
        // Quoted text stays a literal phrase: the star is punctuation.
        let args: WordArgs = r#""кот*""#.parse().unwrap();
        assert_eq!(args.query.as_ref().and_then(WordQuery::phrase), Some("кот"));
        // Punctuation outside the mask charset keeps phrase splitting.
        let args: WordArgs = "кот,*".parse().unwrap();
        assert_eq!(args.query.as_ref().and_then(WordQuery::phrase), Some("кот"));
        // Output flags before a mask still apply.
        let args: WordArgs = "-p кот*".parse().unwrap();
        assert_eq!(args.output.render, StatsRender::Html);
        assert_eq!(args.query, Some(WordQuery::Mask("кот*".to_string())));
        // Template limits: 64 useful chars, eight fields.
        assert!(parse_top_word_args(&format!("{}*", "я".repeat(63))).is_some());
        let too_long = format!("{}*", "я".repeat(64));
        let args: WordArgs = too_long.parse().unwrap();
        assert_eq!(args.hint, Some(WordHint::Usage));
        let args: WordArgs = "* * * * * * * * *".parse().unwrap();
        assert_eq!(args.hint, Some(WordHint::Usage), "nine mask fields");
    }

    #[test]
    fn word_regex_mode_keeps_fields_verbatim_after_output_flags() {
        for marker in ["-re", "--re"] {
            let args: WordArgs = format!("-p -e {marker} рыжий кот[а-яё]*").parse().unwrap();
            assert_eq!(args.output.render, StatsRender::Html);
            assert!(args.output.ephemeral);
            assert_eq!(
                args.query,
                Some(WordQuery::Regex("рыжий кот[а-яё]*".to_string()))
            );
            let args: WordArgs = format!("-r {marker} КОт[ЫА]?").parse().unwrap();
            assert_eq!(args.output.render, StatsRender::Rich);
            assert_eq!(args.query, Some(WordQuery::Regex("КОт[ЫА]?".to_string())));
            assert_eq!(
                parse_top_word_args(&format!("{marker} ёж|еж|ёжик|ежик"))
                    .unwrap()
                    .query,
                WordQuery::Regex("ёж|еж|ёжик|ежик".to_string())
            );
            // Keys and additional regex markers after the first marker are
            // pattern fields, not another mode switch or output flags.
            let args: WordArgs = format!("{marker} кот -p -e -r -re --re").parse().unwrap();
            assert_eq!(args.output.render, StatsRender::Rich);
            assert!(!args.output.ephemeral);
            assert_eq!(
                args.query,
                Some(WordQuery::Regex("кот -p -e -r -re --re".to_string()))
            );
            for (open, close) in TOP_WORD_QUOTES {
                let args: WordArgs = format!("{open}{marker} кот{close}").parse().unwrap();
                assert_eq!(
                    args.query.as_ref().and_then(WordQuery::phrase),
                    Some("re кот")
                );
            }
            // A late marker after phrase tokens never starts a search.
            let args: WordArgs = format!("кот {marker} кот").parse().unwrap();
            assert!(args.query.is_none());
            assert_eq!(args.hint, Some(WordHint::Usage));
            let args: WordArgs = marker.parse().unwrap();
            assert_eq!(args.hint, Some(WordHint::Usage));
            let args: WordArgs = format!("{marker} *").parse().unwrap();
            assert_eq!(args.hint, Some(WordHint::RegexStar));
        }
        // Historical rich output flag is still not a regex marker.
        let args: WordArgs = "-r кот*".parse().unwrap();
        assert_eq!(args.output.render, StatsRender::Rich);
        assert_eq!(args.query, Some(WordQuery::Mask("кот*".to_string())));
        // Not a whole token: neither prefix nor suffix is a mode switch.
        for raw in ["-read кот", "кот-re"] {
            assert!(matches!(
                raw.parse::<WordArgs>().unwrap().query,
                Some(WordQuery::Phrase(_))
            ));
        }
    }

    #[test]
    fn word_class_ast_suggestions_keep_nonempty_semantics() {
        // A class appearing only in a verbose comment is historical text,
        // even when an unmatched group makes the entire raw field invalid.
        let commented: WordArgs = "(?x)(кот#[а]+".parse().unwrap();
        assert_eq!(
            commented.query.as_ref().and_then(WordQuery::phrase),
            Some("x кот а")
        );
        assert!(commented.hint.is_none());
        // A quantified-looking inner class is just class syntax. This
        // assertion is deliberately first to expose the old fallback.
        let nested: WordArgs = "[[кот]+])".parse().unwrap();
        assert_eq!(
            nested.query.as_ref().and_then(WordQuery::phrase),
            Some("кот")
        );
        assert!(nested.hint.is_none());
        // This was the remaining false generic-usage path, not regex mode.
        let literal: WordArgs = r"\[кот\]+)".parse().unwrap();
        assert_eq!(
            literal.query.as_ref().and_then(WordQuery::phrase),
            Some("кот")
        );
        assert!(literal.hint.is_none());
        // Raw unquoted length is measured before dropping punctuation.
        // At exactly 64 chars only the genuine malformed class gets Usage;
        // at 65 even escaped historical phrase text is too long.
        for (prefix, real_class) in [("[кот]+)", true), (r"\[кот\]+)", false)] {
            for len in [64, 65] {
                let raw = format!("{prefix}{}", ")".repeat(len - prefix.chars().count()));
                let args: WordArgs = raw.parse().unwrap();
                if real_class || len == 65 {
                    assert!(args.query.is_none(), "{raw}");
                    assert_eq!(args.hint, Some(WordHint::Usage), "{raw}");
                } else {
                    assert_eq!(args.query.as_ref().and_then(WordQuery::phrase), Some("кот"));
                    assert!(args.hint.is_none());
                }
            }
        }
        let phrase = "я".repeat(64);
        let quoted: WordArgs = format!("«{phrase}»").parse().unwrap();
        assert_eq!(
            quoted.query.as_ref().and_then(WordQuery::phrase),
            Some(phrase.as_str())
        );
        for (raw, expected, yes, no) in [
            ("[[:digit:]]*", "[[:digit:]]+", "42", "a"),
            ("[[:digit:]]?", "[[:digit:]]", "4", "42"),
            ("[[:digit:]]{0,3}", "[[:digit:]]{1,3}", "123", "1234"),
            (r"[а\[]+", r"[а\[]+", "а[", "б"),
            (r"[а\]]*", r"[а\]]+", "а]", "б"),
            (r"\\[а]+", r"\\[а]+", r"\а", "а"),
            (r"[а\\]+", r"[а\\]+", r"а\", "б"),
            ("[a-z&&[^aeiou]]*", "[a-z&&[^aeiou]]+", "bc", "ba"),
            ("[[кот]+]*", "[[кот]+]+", "кот+", "б"),
            ("[[:digit:]+]*", "[[:digit:]+]+", "+42", "а"),
            ("[a-z&&[^aeiou]+]*", "[a-z&&[^aeiou]+]+", "bc", "ba"),
            ("[]а]+", "[]а]+", "]а", "б"),
            ("[^]]+", "[^]]+", "кот", "]"),
            ("кот#[а]+", "кот#[а]+", "кот#а", "кот#б"),
            (r"(?x)кот\#[а]+", r"(?x)кот\#[а]+", "кот#а", "кот#б"),
            ("(?x:кот)(#[а]+)", "(?x:кот)(#[а]+)", "кот#а", "кот#б"),
            ("(?x)[а]+#[б]*", "(?x)[а]+#[б]*", "аа", "б"),
            ("[а]0[б]?", "[а]0[б]?", "а0", "а0в"),
            ("([а]?)б", "([а]?)б", "б", "в"),
        ] {
            let args: WordArgs = raw.parse().unwrap();
            assert!(args.query.is_none(), "{raw}");
            assert_eq!(
                args.hint,
                Some(WordHint::RegexLike(expected.into())),
                "{raw}"
            );
            let pattern = build_template_field(expected).unwrap();
            assert!(pattern.is_match(yes), "{raw}");
            assert!(!pattern.is_match(no), "{raw}");
            assert!(!pattern.is_match(""), "{raw}");
        }
        for raw in [
            "[[:digit:]]{0}",
            "[[:digit:]]{0,0}",
            "[а]*(",
            "[[:digit:]]*(",
            "[[кот]+]*(",
            "[[:digit:]+]*(",
            "[a-z&&[^aeiou]+]*(",
            "[]а]+)",
            "[^]]+)",
            "кот#[а]+)",
            r"(?x)(кот\#[а]+",
            "(?x:кот)(#[а]+",
            "(?x)(?-x:кот#[а]+",
            "(?x)([кот]+#[а]+",
            "(?x)[z-a]*#[а]+",
            "кот#[а]{bad}",
            "(?x)кот#[а]+ [б]*(",
            r"[[а\[]+]*(",
            r"[[а\\]+]*(",
            "[z-a]*",
            r"[а\[]*(",
            r"[а\]]*(",
            r"\\[а]+)",
            r"[а\\]+)",
        ] {
            let args: WordArgs = raw.parse().unwrap();
            assert_eq!(args.hint, Some(WordHint::Usage), "{raw}");
            assert!(args.query.is_none(), "{raw}");
        }
        for (raw, phrase) in [
            (r"\[а\]+", "а"),
            (r"\[кот]+)", "кот"),
            (r"[кот\]+)", "кот"),
            (r"\\\[кот\]+)", "кот"),
            (r"[кот\\\]+)", "кот"),
            ("[кот]а]+)", "кот а"),
            ("[[кот]+]", "кот"),
            ("(?x)кот#[а]+", "x кот а"),
            ("(?x)(кот#[а]+)", "x кот а"),
            ("(?x:кот#[а]+", "x кот а"),
            ("(?x:кот#[а]+)", "x кот а"),
            ("(?x)(?-x:кот)#[а]+", "x x кот а"),
            ("(?x)[кот#[а]+]*", "x кот а"),
            ("(?x)кот{bad#[а]+", "x кот bad а"),
            ("(?x)[а])+#[б]+", "x а б"),
            ("[[кот]+", "кот"),
            ("[[кот]+(", "кот"),
            ("[[:digit:]+]", "digit"),
            ("[[:digit:]+])", "digit"),
            ("[[:digit:]+", "digit"),
            ("[a-z&&[^aeiou]+]", "a z aeiou"),
            ("[a-z&&[^aeiou]+])", "a z aeiou"),
            ("[a-z&&[^aeiou]+", "a z aeiou"),
            (r"[[а\[]+])", "а"),
            (r"[[а\\]+])", "а"),
            ("кот+", "кот"),
            ("«[[:digit:]]*»", "digit"),
        ] {
            let args: WordArgs = raw.parse().unwrap();
            assert_eq!(args.query.unwrap().phrase(), Some(phrase), "{raw}");
            assert!(args.hint.is_none(), "{raw}");
        }
    }

    #[test]
    fn word_template_limits_use_normalized_character_count() {
        let prefix = "я".repeat(62);
        assert!(top_word_template_within_limits(&format!("{prefix}  а")));
        assert!(top_word_template_within_limits(&format!("  {prefix}\tа  ")));
        assert!(!top_word_template_within_limits(&format!("{prefix}  аа")));
        assert!(!top_word_template_within_limits(" "));
        assert!(top_word_template_within_limits("а а а а а а а а"));
        assert!(!top_word_template_within_limits("а а а а а а а а а"));
        for (raw, accepted) in [
            (format!("--re {prefix}  а"), true),
            (format!("--re {prefix}  аа"), false),
            (format!("{}*", "я".repeat(63)), true),
            (format!("{}*", "я".repeat(64)), false),
            ("* * * * * * * *".into(), true),
            ("* * * * * * * * *".into(), false),
        ] {
            let args: WordArgs = raw.parse().unwrap();
            assert_eq!(args.query.is_some(), accepted, "{raw}");
        }
        let phrase = "а а а а а а а а а";
        let args: WordArgs = phrase.parse().unwrap();
        assert_eq!(args.query.unwrap().phrase(), Some(phrase));
    }

    #[test]
    fn word_regex_hints_do_not_start_a_search() {
        let args: WordArgs = "--re *".parse().unwrap();
        assert!(args.query.is_none());
        assert_eq!(args.hint, Some(WordHint::RegexStar));
        assert!(parse_top_word_args("--re *").is_none());

        for typed in ["--re", "--re a b c d e f g h i"] {
            let args: WordArgs = typed.parse().unwrap();
            assert!(args.query.is_none(), "{typed:?}");
            assert_eq!(args.hint, Some(WordHint::Usage), "{typed:?}");
        }
        let too_long = format!("--re {}", "а".repeat(65));
        let args: WordArgs = too_long.parse().unwrap();
        assert_eq!(args.hint, Some(WordHint::Usage));

        // Class plus quantifier without --re suggests the template mode.
        // A valid whole expression is suggested unchanged (tightening its
        // quantifier would stop matching e.g. «кот»); only a field that
        // itself accepts the empty word is tightened to `+`/`{1,N}`.
        for (typed, suggestion) in [
            ("[а-яё]*", "[а-яё]+"),
            // `?` means at most one character: dropping the quantifier
            // keeps exactly-one, while `+` would accept a whole word.
            ("[а-яё]?", "[а-яё]"),
            ("[а-яё]+", "[а-яё]+"),
            ("[а-яё]{2,3}", "[а-яё]{2,3}"),
            ("[а-яё]{0,3}", "[а-яё]{1,3}"),
            ("кот[ыа]?", "кот[ыа]?"),
            ("кот[а-яё]*", "кот[а-яё]*"),
            ("[а-яё]* кот[ыа]?", "[а-яё]+ кот[ыа]?"),
        ] {
            let args: WordArgs = typed.parse().unwrap();
            assert!(args.query.is_none(), "{typed:?}");
            assert_eq!(
                args.hint,
                Some(WordHint::RegexLike(suggestion.to_string())),
                "{typed:?}"
            );
        }
        // An empty-only class cannot be tightened into a valid range
        // (`{1,0}` would not even compile), so no suggestion is offered.
        for typed in ["[а]{0,0}", "[а]{0}", "[а]*("] {
            let args: WordArgs = typed.parse().unwrap();
            assert!(args.query.is_none(), "{typed:?}");
            assert_eq!(args.hint, Some(WordHint::Usage), "{typed:?}");
        }
        // Suggestions respect the template limits themselves: over-long
        // or over-wide lookalikes get generic usage, not a hint the
        // parser would reject on the next invocation.
        let long = format!("[а]+{}", "б".repeat(62));
        let args: WordArgs = long.parse().unwrap();
        assert_eq!(args.hint, Some(WordHint::Usage), "66-char lookalike");
        let args: WordArgs = "[а]+ б в г д е ж з и".parse().unwrap();
        assert_eq!(args.hint, Some(WordHint::Usage), "nine-field lookalike");
        // No class, or a quoted literal, is not a regex suggestion.
        let args: WordArgs = "кот+".parse().unwrap();
        assert_eq!(args.query.as_ref().and_then(WordQuery::phrase), Some("кот"));
        let args: WordArgs = r#""[а-яё]*""#.parse().unwrap();
        assert_eq!(
            args.query.as_ref().and_then(WordQuery::phrase),
            Some("а яё")
        );
    }

    #[test]
    fn word_hint_is_reported_without_calling_the_ranking_service() {
        use std::future::Future;
        use std::task::{Context, Poll, Waker};
        let mut cx = Context::from_waker(Waker::noop());
        for (typed, expected) in [
            ("--re *", WordHint::RegexStar),
            ("[а-яё]*", WordHint::RegexLike("[а-яё]+".to_string())),
            ("", WordHint::Usage),
        ] {
            let command = StatsCommand::Word(typed.parse().unwrap());
            assert!(
                matches!(
                    std::pin::pin!(command.handle(&Fake, &Fake, &Fake)).poll(&mut cx),
                    Poll::Ready(Ok(Report::WordUsage(hint))) if hint == expected
                ),
                "{typed:?}"
            );
        }
    }

    #[test]
    fn malformed_rank_lookback_uses_usage_without_querying_services() {
        use std::future::Future;
        use std::task::{Context, Poll, Waker};
        let mut cx = Context::from_waker(Waker::noop());
        let command = StatsCommand::Top("7d 1m".parse().unwrap());
        assert!(matches!(
            std::pin::pin!(command.handle(&Fake, &Fake, &Fake)).poll(&mut cx),
            Poll::Ready(Ok(Report::TopUsage))
        ));
    }

    #[test]
    fn forwards_period_and_denial() {
        use std::future::Future;
        use std::task::{Context, Poll, Waker};
        let mut cx = Context::from_waker(Waker::noop());
        for (period, expected) in [
            (StatsPeriod::Week, Ok(StatsPeriod::Week)),
            (StatsPeriod::Month, Err(Failure::Denied)),
        ] {
            let cmd = StatsCommand::Status(PeriodArgs {
                period,
                output: "".parse().unwrap(),
            });
            assert_eq!(
                std::pin::pin!(cmd.handle(&Fake, &Fake, &Fake))
                    .poll(&mut cx)
                    .map(|result| result.map(|reply| match reply {
                        Report::Chat(period) => period,
                        _ => panic!(),
                    })),
                Poll::Ready(expected)
            );
        }
    }
}
