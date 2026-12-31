use super::document::{linked_message, moderation_summary};
use crate::features::stats::document::{Kv, Section};
use crate::features::stats::strings::StatsStrings;
use crate::features::stats::types::{
    ChatStatsReportData, MessageMediaPreview, TopMessagesReportData, TopReactedReportData,
    TopWordReportData, UserStatsReportData,
};
use crate::telegram::html::{Html, truncate_text};
use crate::telegram::render::escape_html;
use crate::text::normalize_ai_markers;
use teloxide::utils::time::{DateTimeFormat, DateTimeToken, TimeContext};

use teloxide_statistics::sentiment::SentimentCounts;

fn bold_num(value: i64) -> String {
    format!("<b>{value}</b>")
}

fn sentiment_value(counts: &SentimentCounts, strings: &StatsStrings) -> String {
    let mut value = format!(
        "👍 {}, 👎 {}, 🤔 {}",
        bold_num(counts.positive as i64),
        bold_num(counts.negative as i64),
        bold_num(counts.undefined as i64),
    );
    if counts.unknown > 0 {
        value.push_str(&format!(
            ", {} {}",
            strings.sentiment_unknown,
            bold_num(counts.unknown as i64)
        ));
    }
    if let Some(positivity) = counts.positivity() {
        value.push_str(&format!(
            ", {} <b>{:.0}%</b>",
            strings.sentiment_positive,
            positivity * 100.0
        ));
    }
    value
}

fn per_active_value(messages: i64, active_users: i64, strings: &StatsStrings) -> String {
    match (messages, active_users) {
        (_, 0) => strings.not_available.to_string(),
        (messages, active) => format!("<b>{:.1}</b>", messages as f64 / active as f64),
    }
}

fn reply_share_value(replies: i64, messages: i64, strings: &StatsStrings) -> String {
    match teloxide_statistics::engagement::reply_share(
        replies.max(0) as u64,
        messages.max(0) as u64,
    ) {
        Some(share) => format!("<b>{:.0}%</b>", share * 100.0),
        None => strings.not_available.to_string(),
    }
}

fn daily_active_value(
    daily: &[crate::features::stats::types::DailyActive],
    summary: Option<crate::features::stats::types::DailyActivitySummary>,
    strings: &StatsStrings,
) -> String {
    let Some(summary) = summary else {
        return strings.not_available.to_string();
    };
    let mut value = format!(
        "{} <b>{:.0}</b>, {} <b>{}</b>",
        strings.avg_word, summary.average_users, strings.max_word, summary.max_users
    );
    let recent: Vec<String> = daily
        .iter()
        .rev()
        .take(7)
        .rev()
        .map(|day| format!("{}:{}", day.day.format("%d.%m"), day.users))
        .collect();
    if !recent.is_empty() {
        value.push_str(&format!(" ({})", recent.join(", ")));
    }
    value
}

pub fn chat_stats(
    data: &ChatStatsReportData,
    time: &TimeContext,
    strings: &StatsStrings,
) -> String {
    let summary = &data.summary;
    let period_start = DateTimeToken::instant_in_unix(
        time,
        summary
            .start_at
            .timestamp()
            .clamp(-377705116800, 253402300799),
        DateTimeFormat::DateTime,
    )
    .map(|t| t.to_html())
    .unwrap_or_else(|_| strings.not_available.into());
    let mut report = format!(
        "<b>{} {}</b>\n{} {}",
        strings.report_title,
        strings.period_title(data.period),
        strings.period_since,
        period_start,
    );
    let mut summary_section = Section {
        title: None,
        rows: vec![
            Kv {
                label: strings.messages,
                value: bold_num(summary.messages),
            },
            Kv {
                label: strings.active_users,
                value: bold_num(summary.active_users),
            },
            Kv {
                label: strings.replies,
                value: format!(
                    "{}, {}: {}, {}: {}",
                    bold_num(summary.replies),
                    strings.links,
                    bold_num(summary.links),
                    strings.media,
                    bold_num(summary.media),
                ),
            },
            Kv {
                label: strings.channel_posts,
                value: bold_num(summary.channel_posts),
            },
            Kv {
                label: strings.reaction_additions,
                value: format!(
                    "{}, {}: {}",
                    bold_num(summary.reaction_additions),
                    strings.messages_with_reaction_count_update,
                    bold_num(summary.messages_with_reaction_count_update),
                ),
            },
            Kv {
                label: strings.joins,
                value: format!(
                    "{}, {}: {}",
                    bold_num(summary.joins),
                    strings.leaves,
                    bold_num(summary.leaves),
                ),
            },
            Kv {
                label: strings.sentiment_mood,
                value: sentiment_value(&data.reaction_sentiment, strings),
            },
            Kv {
                label: strings.per_active,
                value: per_active_value(summary.messages, summary.active_users, strings),
            },
            Kv {
                label: strings.reply_share,
                value: reply_share_value(summary.replies, summary.messages, strings),
            },
            Kv {
                label: strings.active_by_day,
                value: daily_active_value(&data.daily_active, data.daily_activity_summary, strings),
            },
            Kv {
                label: strings.returns,
                value: super::document::returns(&data.retention, strings),
            },
            Kv {
                label: strings.engagement,
                value: super::document::activity_counts(
                    summary.active_users,
                    data.member_count,
                    strings,
                ),
            },
        ],
    };
    super::document::append_comment_summary(&mut summary_section, data, strings, bold_num);
    report.push_str(&format!("\n\n{}", summary_section.emit_html()));
    if let Some(attraction) = &data.attraction {
        report.push_str(&format!(
            "\n\n{}: {} <b>{}</b>, {} <b>{}</b>, {} <b>{}</b>, {} <b>{}</b>",
            strings.attraction,
            strings.window_5m,
            escape_html(
                attraction
                    .messages_5m
                    .as_deref()
                    .unwrap_or(strings.not_available)
            ),
            strings.window_30m,
            escape_html(
                attraction
                    .messages_30m
                    .as_deref()
                    .unwrap_or(strings.not_available)
            ),
            strings.window_24h,
            escape_html(
                attraction
                    .messages_24h
                    .as_deref()
                    .unwrap_or(strings.not_available)
            ),
            strings.people_30m,
            escape_html(
                attraction
                    .users_30m
                    .as_deref()
                    .unwrap_or(strings.not_available)
            ),
        ));
    }
    if !data.top_users.is_empty() {
        report.push_str(&format!("\n\n<b>{}</b>\n", strings.top_users));
        report.push_str(
            &data
                .top_users
                .iter()
                .map(|row| {
                    format!(
                        "{}: <b>{}</b> {}, {} {}, {} {}, {} {}",
                        row.user.linked_with_known_badges(),
                        row.messages,
                        strings.messages_unit_short,
                        row.replies,
                        strings.replies_unit_short,
                        row.links,
                        strings.links_unit_short,
                        row.media,
                        strings.media_unit_short,
                    )
                })
                .collect::<Vec<_>>()
                .join("\n"),
        );
    }
    if data.attraction.is_some() && !data.bot_comments.is_empty() {
        report.push_str(&format!("\n\n<b>{}</b>\n", strings.bot_comments_title));
        report.push_str(
            &data
                .bot_comments
                .iter()
                .map(|row| {
                    format!(
                        "#{id}: {m30} {u30}, {d} {ru}, {r} {rd}{preview}",
                        id = row.source_message_id,
                        m30 = row
                            .messages_30m
                            .map(bold_num)
                            .unwrap_or_else(|| strings.not_available.to_string()),
                        u30 = strings.per_30m_unit,
                        d = row
                            .direct_replies
                            .map(bold_num)
                            .unwrap_or_else(|| strings.not_available.to_string()),
                        ru = strings.replies_unit_short,
                        r = row.reactions,
                        rd = strings.reactions_dash,
                        preview = Html::text(truncate_text(
                            &human_comment_preview(&row.response, strings),
                            110
                        ))
                        .into_string(),
                    )
                })
                .collect::<Vec<_>>()
                .join("\n"),
        );
    }
    report
}

pub fn top_messages(data: &TopMessagesReportData, strings: &StatsStrings) -> String {
    ranked_users(data, strings.top_writers, strings)
}

pub fn bottom_messages(data: &TopMessagesReportData, strings: &StatsStrings) -> String {
    ranked_users(data, strings.quiet_ones, strings)
}

pub fn top_word(data: &TopWordReportData, strings: &StatsStrings) -> String {
    let heading = match data.kind {
        crate::features::stats::types::TopWordKind::Phrase => {
            format!("{} «{}»", strings.top_word_usage, escape_html(&data.word))
        }
        crate::features::stats::types::TopWordKind::Mask => {
            format!("{} «{}»", strings.top_word_mask, escape_html(&data.word))
        }
        crate::features::stats::types::TopWordKind::Regex => format!(
            "{} «{}»",
            strings.top_word_template,
            escape_html(&data.word)
        ),
        crate::features::stats::types::TopWordKind::AllWords => {
            strings.top_word_all_words.to_string()
        }
    };
    let mut report = format!("<b>{heading}</b>");
    if data.users.is_empty() {
        report.push_str(&format!("\n{}", strings.no_data));
        return report;
    }
    for row in &data.users {
        report.push_str(&format!(
            "\n{} · {}",
            row.user.linked_with_known_badges(),
            strings.format_top_word_counts(row.occurrences, row.messages)
        ));
    }
    report
}

fn ranked_users(data: &TopMessagesReportData, title: &str, strings: &StatsStrings) -> String {
    let mut report = format!(
        "<b>{title}</b>\n{}\n",
        strings.ranking_period(data.lookback)
    );
    if data.users.is_empty() {
        report.push_str(&format!("\n{}", strings.no_data));
        return report;
    }
    for (index, row) in data.users.iter().enumerate() {
        report.push_str(&format!(
            "\n{}. {}: <b>{}</b> {}, {} {}, {} {} ({} {}), {} {}, {} {}",
            index + 1,
            row.user.linked_with_known_badges(),
            row.activity.messages,
            strings.messages_unit_short,
            row.activity.replies,
            strings.replies_unit_short,
            row.activity.media,
            strings.media_unit_short,
            row.activity.voices,
            strings.voices,
            row.activity.links,
            strings.links_unit_short,
            row.activity.reactions_received,
            strings.reactions_row,
        ));
    }
    report
}

pub(super) fn user_or_message_link(
    username: &Option<String>,
    display_name: &str,
    chat_id: i64,
    message_id: i32,
) -> String {
    let url = username
        .as_deref()
        .map(str::trim)
        .map(|value| value.trim_start_matches('@'))
        .filter(|value| !value.is_empty())
        .map(|username| format!("https://t.me/{username}"))
        .unwrap_or_else(|| message_url(chat_id, message_id));
    Html::user_link(display_name, url).into_string()
}

fn top_reacted_header(strings: &StatsStrings) -> String {
    format!(
        "<b>{}</b>\n{}\n",
        strings.top_reacted_messages, strings.latest_snapshot
    )
}

fn top_reacted_row(
    index: usize,
    row: &super::types::TopReactedMessage,
    discussion_chat_id: i64,
    strings: &StatsStrings,
) -> String {
    let author_link = user_or_message_link(
        &row.username,
        &row.user.display_name,
        discussion_chat_id,
        row.message_id,
    );
    let message_link = Html::link(
        strings.message_link_label,
        message_url(discussion_chat_id, row.message_id),
    )
    .into_string();
    format!(
        "\n{}. <b>{}</b> - {}: {} ({})",
        index + 1,
        row.total_count,
        author_link,
        Html::text(truncate_text(
            &message_preview(row.text.as_deref(), row.media, strings),
            120
        ))
        .into_string(),
        message_link,
    )
}

pub fn top_reacted(
    data: &TopReactedReportData,
    discussion_chat_id: i64,
    strings: &StatsStrings,
) -> String {
    let mut report = top_reacted_header(strings);
    if data.messages.is_empty() {
        report.push_str(&format!("\n{}", strings.no_data));
    }
    for (index, row) in data.messages.iter().enumerate() {
        report.push_str(&top_reacted_row(index, row, discussion_chat_id, strings));
    }
    report
}

/// Split only between complete ranked rows, preserving rank and both links.
pub fn top_reacted_pages(
    data: &TopReactedReportData,
    discussion_chat_id: i64,
    strings: &StatsStrings,
) -> Vec<String> {
    let header = top_reacted_header(strings);
    let report = top_reacted(data, discussion_chat_id, strings);
    if crate::telegram::html::is_safe_len(&report) {
        return vec![report];
    }

    let mut pages = Vec::new();
    let mut page = header.clone();
    for (index, row) in data.messages.iter().enumerate() {
        let row = top_reacted_row(index, row, discussion_chat_id, strings);
        if page != header
            && page.chars().count() + row.chars().count() > crate::telegram::html::SAFE_TEXT_LIMIT
        {
            pages.push(std::mem::replace(&mut page, header.clone()));
        }
        page.push_str(&row);
    }
    pages.push(page);
    pages
}

pub fn user_stats(
    data: Option<&UserStatsReportData>,
    requested_target: Option<&str>,
    discussion_chat_id: i64,
    time: &TimeContext,
    strings: &StatsStrings,
) -> String {
    let Some(data) = data else {
        return match requested_target
            .map(str::trim)
            .filter(|value| !value.is_empty())
        {
            Some(_) => strings.user_not_found_hint.to_string(),
            None => strings.user_target_hint.to_string(),
        };
    };
    let mut head = Section {
        title: None,
        rows: vec![
            Kv {
                label: strings.status_updated,
                value: super::document::observed_at(data.observed_at, strings, time),
            },
            Kv {
                label: strings.membership_row,
                value: escape_html(super::document::membership_summary(
                    data.membership_context,
                    strings,
                )),
            },
            Kv {
                label: strings.first_message,
                value: linked_message(
                    discussion_chat_id,
                    data.first_seen_at,
                    &data.first_message_id,
                    data.first_seen_days_ago,
                    strings,
                    time,
                ),
            },
            Kv {
                label: strings.last_message,
                value: linked_message(
                    discussion_chat_id,
                    data.last_seen_at,
                    &data.last_message_id,
                    data.last_seen_days_ago,
                    strings,
                    time,
                ),
            },
        ],
    };
    if let Some(m) = &data.moderation {
        head.rows.push(Kv {
            label: strings.moderation_row,
            value: moderation_summary(m, strings, time),
        });
    }
    if let Some(tag) = data
        .written_tag
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        head.rows.push(Kv {
            label: strings.tag_row,
            value: escape_html(tag),
        });
    }
    if let Some(bio) = data
        .bio
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        head.rows.push(Kv {
            label: "Bio",
            value: escape_html(bio),
        });
    }
    let top_words = if data.top_words.is_empty() {
        "0".to_owned()
    } else {
        data.top_words
            .iter()
            .map(|(word, count)| format!("{} ({count})", escape_html(word)))
            .collect::<Vec<_>>()
            .join(", ")
    };
    head.rows.push(Kv {
        label: strings.frequent_words,
        value: top_words,
    });
    let mut activity = Section {
        title: None,
        rows: vec![
            Kv {
                label: strings.messages,
                value: bold_num(data.activity.messages),
            },
            Kv {
                label: strings.replies,
                value: bold_num(data.activity.replies),
            },
            Kv {
                label: strings.comments,
                value: bold_num(data.activity_extras.post_comments),
            },
            Kv {
                label: strings.links,
                value: format!(
                    "{}, {}: {}, {}: {}",
                    bold_num(data.activity.links),
                    strings.media,
                    bold_num(data.activity.media),
                    strings.voices,
                    bold_num(data.activity.voices),
                ),
            },
            Kv {
                label: strings.active_days,
                value: bold_num(data.activity_extras.active_days),
            },
            Kv {
                label: strings.reactions_given,
                value: bold_num(data.activity_extras.reactions_given),
            },
            Kv {
                label: strings.reactions_received,
                value: bold_num(data.activity.reactions_received),
            },
        ],
    };
    let mut report = format!(
        "<b>{}</b>\n{}\n",
        strings.user_stats_title,
        data.user.linked_with_badges()
    );
    if let Some(n) = data.activity_extras.replies_to_bot {
        activity.rows.push(Kv {
            label: strings.bot_replies,
            value: bold_num(n),
        });
    }
    report.push_str(&head.emit_html());
    report.push_str("\n\n");
    report.push_str(&activity.emit_html());
    report
}

pub fn message_preview(
    text: Option<&str>,
    media: MessageMediaPreview,
    strings: &StatsStrings,
) -> String {
    if let Some(text) = text.map(str::trim).filter(|value| !value.is_empty()) {
        return normalize_ai_markers(text);
    }
    let media = [
        (media.has_photo, strings.media_photo),
        (media.has_video, strings.media_video),
        (media.has_document, strings.media_file),
        (media.has_audio, strings.media_audio),
        (media.has_voice, strings.media_voice),
        (media.has_sticker, strings.media_sticker),
        (media.has_animation, strings.media_gif),
    ]
    .into_iter()
    .filter_map(|(enabled, label)| enabled.then_some(label))
    .collect::<Vec<_>>();
    if media.is_empty() {
        strings.message_without_text.to_string()
    } else {
        format!("{}: {}", strings.media_prefix, media.join(", "))
    }
}

pub fn human_comment_preview(text: &str, strings: &StatsStrings) -> String {
    normalize_ai_markers(text)
        .replace("{CHAT_LINK}", strings.chat_fallback_label)
        .replace("  ", " ")
        .trim()
        .to_string()
}

pub fn message_url(chat_id: i64, message_id: i32) -> String {
    let internal_chat_id = chat_id
        .to_string()
        .strip_prefix("-100")
        .map(ToOwned::to_owned)
        .unwrap_or_else(|| chat_id.abs().to_string());
    format!("https://t.me/c/{internal_chat_id}/{message_id}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::features::stats::strings::StatsStrings;
    use crate::features::stats::types::{
        TopMessageUser, TopWordReportData, TopWordUser, UserActivity, UserPresentation,
    };

    fn ranked_fixture() -> TopMessagesReportData {
        TopMessagesReportData {
            lookback: None,
            users: vec![TopMessageUser {
                user: UserPresentation {
                    user_id: 7,
                    display_name: "Тихий".to_string(),
                    is_bot: false,
                    status: None,
                    is_admin: false,
                    is_present: None,
                },
                username: None,
                activity: UserActivity {
                    messages: 1,
                    ..Default::default()
                },
            }],
        }
    }

    #[test]
    fn top_reactions_preserve_links_and_ranks_across_pages() {
        let strings = StatsStrings::russian();
        let chat_id = -1001234567890;
        let data = TopReactedReportData {
            messages: (1..=20)
                .map(|id| super::super::types::TopReactedMessage {
                    message_id: id,
                    user: UserPresentation {
                        user_id: i64::from(id),
                        display_name: format!("<author {id}>"),
                        is_bot: false,
                        status: None,
                        is_admin: false,
                        is_present: None,
                    },
                    username: (id % 2 == 0).then(|| format!("author_{id}")),
                    text: Some("&".repeat(120)),
                    media: MessageMediaPreview::default(),
                    total_count: 21 - i64::from(id),
                })
                .collect(),
        };
        let pages = top_reacted_pages(&data, chat_id, &strings);
        let rich = crate::features::stats::render_rich::top_reacted(&data, chat_id, &strings);
        assert!(pages.len() > 1);
        assert!(
            pages
                .iter()
                .all(|page| crate::telegram::html::is_safe_len(page))
        );
        for row in &data.messages {
            let link = message_url(chat_id, row.message_id);
            let author = user_or_message_link(
                &row.username,
                &row.user.display_name,
                chat_id,
                row.message_id,
            );
            let matching: Vec<_> = pages.iter().filter(|page| page.contains(&author)).collect();
            assert_eq!(matching.len(), 1);
            assert!(matching[0].contains(&format!("href=\"{link}\"")));
            assert!(matching[0].contains(&format!("\n{}. <b>", row.message_id)));
            assert!(rich.contains(&author));
            assert!(rich.contains(&format!("href=\"{link}\"")));
        }
    }

    #[test]
    fn ranking_shows_exact_rolling_period_without_claiming_all_archive() {
        let mut data = ranked_fixture();
        data.lookback = crate::features::stats::types::RankingLookback::from_days(60);
        let strings = StatsStrings::russian();
        let report = top_messages(&data, &strings);
        assert!(report.contains("Последние 60 дн."));
        assert!(!report.contains(strings.all_time));
    }

    #[test]
    fn bottom_ranking_uses_quiet_title() {
        let report = bottom_messages(&ranked_fixture(), &StatsStrings::russian());
        assert!(report.contains("Тихони чата"));
        assert!(!report.contains("Топ пишущих"));
    }

    #[test]
    fn top_ranking_keeps_loud_title() {
        assert!(top_messages(&ranked_fixture(), &StatsStrings::russian()).contains("Топ пишущих"));
    }

    #[test]
    fn ranking_shows_only_the_period_before_the_rows() {
        let data = ranked_fixture();
        let report = top_messages(&data, &StatsStrings::russian());
        assert_eq!(report.lines().nth(1), Some("Сохранённая история"));
        assert!(!report.contains("снимк"));
        assert!(!report.contains("считаются"));
    }

    #[test]
    fn top_word_uses_unranked_lines_and_only_shows_distinct_counts() {
        let mut data = TopWordReportData {
            word: "<слово>".to_string(),
            kind: crate::features::stats::types::TopWordKind::Phrase,
            users: vec![TopWordUser {
                user: UserPresentation {
                    user_id: 7,
                    display_name: "А & Б".to_string(),
                    is_bot: false,
                    status: None,
                    is_admin: false,
                    is_present: None,
                },
                username: None,
                occurrences: 5,
                messages: 2,
            }],
        };

        let mut single = data.users[0].clone();
        single.user.display_name = "Другой".to_string();
        single.occurrences = 1;
        single.messages = 1;
        data.users.push(single);

        let strings = StatsStrings::russian();
        let report = top_word(&data, &strings);
        assert!(report.contains("Кто писал «&lt;слово&gt;»"));
        assert!(report.contains("А &amp; Б"));
        assert!(report.contains(" · 5 раз в 2 сообщениях"));
        assert!(report.contains(" · 1 сообщение"));
        assert!(!report.contains(" · 1 раз"));
        assert!(!report.contains("<table"));
        assert!(!report.contains("1. "));
        assert!(!report.contains("совпаден"));
        assert!(!report.contains("За всё время"));

        let plain = crate::telegram::service_messages::html_to_plain_text(&report);
        assert_eq!(
            plain,
            "Кто писал «<слово>»\n\u{2068}А & Б\u{2069} · 5 раз в 2 сообщениях\n\u{2068}Другой\u{2069} · 1 сообщение"
        );

        // A normally mixed-script display name must remain a separate
        // directional field in both Telegram HTML and rich report text.
        data.users[0].user.display_name = "שלום Alex".to_string();
        let mixed =
            crate::telegram::service_messages::html_to_plain_text(&top_word(&data, &strings));
        assert_eq!(
            mixed.lines().nth(1),
            Some("\u{2068}שלום Alex\u{2069} · 5 раз в 2 сообщениях")
        );

        data.users.clear();
        let empty = top_word(&data, &strings);
        assert!(empty.contains(strings.no_data));
        assert!(!empty.contains(" · "));
    }

    #[test]
    fn top_word_template_and_all_words_headings_escape_the_query() {
        use crate::features::stats::types::TopWordKind;
        let mut data = TopWordReportData {
            word: "<кот>*".to_string(),
            kind: TopWordKind::Mask,
            users: vec![TopWordUser {
                user: UserPresentation {
                    user_id: 7,
                    display_name: "А & Б".to_string(),
                    is_bot: false,
                    status: None,
                    is_admin: false,
                    is_present: None,
                },
                username: None,
                occurrences: 3,
                messages: 2,
            }],
        };
        let strings = StatsStrings::russian();
        let report = top_word(&data, &strings);
        assert!(
            report.contains("Кто писал по маске «&lt;кот&gt;*»"),
            "{report}"
        );
        assert!(report.contains(" · 3 раза в 2 сообщениях"));
        assert!(!report.contains("<кот>"));

        data.kind = TopWordKind::Regex;
        let report = top_word(&data, &strings);
        assert!(report.contains("Кто писал по шаблону «&lt;кот&gt;*»"));

        data.kind = TopWordKind::AllWords;
        data.word = "*".to_string();
        let report = top_word(&data, &strings);
        assert!(
            report.starts_with("<b>Кто написал больше слов</b>"),
            "{report}"
        );
        assert!(!report.contains("«*»"));

        data.kind = TopWordKind::Phrase;
        data.word = "кот".to_string();
        let report = top_word(&data, &strings);
        assert!(report.starts_with("<b>Кто писал «кот»</b>"), "{report}");

        data.kind = TopWordKind::Mask;
        data.word = "<кот>*".to_string();
        let report = top_word(&data, &StatsStrings::english());
        assert!(report.contains("Who wrote by mask «&lt;кот&gt;*»"));
    }
}
