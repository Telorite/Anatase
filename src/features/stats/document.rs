//! Typed report sections shared by the HTML and Rich renderers.
//!
//! Instead of one `format!` with twenty positional arguments, renderers build
//! `Section`s row by row and let each dialect emit them. Labels come from
//! [`StatsStrings`]; values are pre-formatted fragments owned by the caller.

/// One `label: value` row. Both parts are already final strings; escaping is
/// the caller's job (values) or unnecessary (static labels).
pub struct Kv<'a> {
    pub label: &'a str,
    pub value: String,
}

pub fn membership_summary(
    context: crate::db::membership::MembershipContext,
    strings: &super::strings::StatsStrings,
) -> &'static str {
    use crate::db::membership::MembershipContext;
    match context {
        MembershipContext::CurrentMember => strings.membership_current,
        MembershipContext::FormerMember => strings.membership_former,
        MembershipContext::NonMemberHistoryUnknown => strings.membership_history_unknown,
        MembershipContext::Banned => strings.membership_banned,
        MembershipContext::Unknown => strings.membership_unknown,
    }
}

/// A titled block of rows. `title == None` emits bare rows (used for the
/// report header where the title line is custom).
pub struct Section<'a> {
    pub title: Option<&'a str>,
    pub rows: Vec<Kv<'a>>,
}

impl<'a> Section<'a> {
    /// Telegram HTML dialect: `<b>Title</b>` followed by `label: value` lines.
    pub fn emit_html(&self) -> String {
        let mut output = String::new();
        if let Some(title) = self.title {
            output.push_str(&format!("<b>{title}</b>\n"));
        }
        output.push_str(
            &self
                .rows
                .iter()
                .map(|row| format!("{}: {}", row.label, row.value))
                .collect::<Vec<_>>()
                .join("\n"),
        );
        output
    }

    /// Rich-dialect rows for `table_no_header`: each row becomes
    /// `[label, value]`.
    pub fn emit_rich_rows(&self) -> Vec<Vec<String>> {
        self.rows
            .iter()
            .map(|row| vec![row.label.to_string(), row.value.clone()])
            .collect()
    }
}

pub(super) fn returns(
    data: &super::types::RetentionSummary,
    strings: &super::strings::StatsStrings,
) -> String {
    let part = |sample: Option<super::types::Returns>| match sample {
        Some(s) => format!(
            "{:.0}% ({}/{})",
            100.0 * s.returned as f64 / s.eligible as f64,
            s.returned,
            s.eligible
        ),
        None => strings.not_available.to_owned(),
    };
    format!(
        "D+1 {}, D+7 {}, D+30 {}",
        part(data.d1),
        part(data.d7),
        part(data.d30)
    )
}

/// Client-local Telegram instant with Moscow reporting-time fallback. Never invent an observation.
pub(super) fn observed_at(
    value: Option<chrono::DateTime<chrono::Utc>>,
    strings: &super::strings::StatsStrings,
    zone: &teloxide::utils::time::TimeContext,
) -> String {
    use teloxide::utils::time::{DateTimeFormat, DateTimeToken};
    let Some(value) = value else {
        return teloxide::utils::html::escape(strings.no_timestamp);
    };
    DateTimeToken::instant_in_unix(zone, value.timestamp(), DateTimeFormat::DateTime)
        .map(|instant| instant.to_html())
        .unwrap_or_else(|_| value.to_rfc3339())
}

pub(super) fn append_comment_summary(
    section: &mut Section<'_>,
    data: &super::types::ChatStatsReportData,
    strings: &super::strings::StatsStrings,
    format: impl Fn(i64) -> String,
) {
    if data.attraction.is_some() {
        let summary = &data.summary;
        for (label, count) in [
            (strings.bot_comments, summary.bot_comments),
            (strings.bot_replies, summary.replies_to_bot),
            (strings.bot_comment_reactions, summary.bot_comment_reactions),
        ] {
            let Some(count) = count else { continue };
            section.rows.push(Kv {
                label,
                value: format(count),
            });
        }
    }
}

pub(super) fn linked_message(
    chat: i64,
    at: Option<chrono::DateTime<chrono::Utc>>,
    id: &str,
    days: Option<i64>,
    strings: &super::strings::StatsStrings,
    zone: &teloxide::utils::time::TimeContext,
) -> String {
    let mut label = observed_at(at, strings, zone);
    if let Some(days) = days {
        label.push_str(&format!(" ({days} {})", strings.days_ago));
    }
    if let Ok(id) = id.parse::<i32>() {
        let link = crate::telegram::html::Html::link(
            format!("#{id}"),
            super::render_html::message_url(chat, id),
        );
        label.push_str(&format!(" ({})", link.into_string()));
    }
    label
}
pub(super) fn moderation_summary(
    summary: &crate::features::stats::types::UserModerationSummary,
    strings: &super::strings::StatsStrings,
    zone: &teloxide::utils::time::TimeContext,
) -> String {
    let restriction = if summary.unknown_restriction {
        strings.unknown_measure.to_string()
    } else if let Some(action) = summary.active_restriction.as_deref() {
        let label = if action == "ban" {
            strings.ban_label
        } else {
            strings.mute_label
        };
        match summary.restriction_expires_at {
            Some(expires_at) => format!(
                "{label} {} {}",
                strings.until_utc,
                observed_at(Some(expires_at), strings, zone)
            ),
            None => format!("{label} {}", strings.forever),
        }
    } else {
        strings.no_active_restrictions.to_string()
    };
    format!(
        "{}; {}: {}/3",
        restriction, strings.warnings, summary.active_warnings
    )
}

// Period authors can include former members. Display the two populations
// separately, without implying a bounded engagement share.
pub(super) fn activity_counts(
    active: i64,
    members: Option<i64>,
    strings: &super::strings::StatsStrings,
) -> String {
    let members = members.map_or_else(|| strings.not_available.to_owned(), |v| v.to_string());
    format!("{active} · {members}")
}

#[cfg(test)]
mod tests {
    #[test]
    fn former_members_do_not_create_impossible_shares() {
        let strings = crate::features::stats::strings::StatsStrings::russian();
        assert_eq!(super::activity_counts(21, Some(10), &strings), "21 · 10");
        assert_eq!(super::activity_counts(0, Some(0), &strings), "0 · 0");
        assert_ne!(super::activity_counts(0, None, &strings), "0 · 0");
    }
    use super::*;

    #[test]
    fn sections_emit_both_dialects() {
        let section = Section {
            title: Some("Сводка"),
            rows: vec![Kv {
                label: "Сообщения",
                value: "<b>5</b>".to_string(),
            }],
        };
        assert_eq!(section.emit_html(), "<b>Сводка</b>\nСообщения: <b>5</b>");
        assert_eq!(
            section.emit_rich_rows(),
            vec![vec!["Сообщения".to_string(), "<b>5</b>".to_string()]]
        );
    }
}
