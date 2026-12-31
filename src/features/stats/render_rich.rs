use super::document::{linked_message, moderation_summary};
use crate::features::stats::document::Section;
use crate::features::stats::render_html::{
    human_comment_preview, message_preview, message_url, user_or_message_link,
};
use crate::features::stats::strings::StatsStrings;
use crate::features::stats::types::{
    ChatStatsReportData, TopMessagesReportData, TopReactedReportData, TopWordReportData,
    UserStatsReportData,
};
use crate::telegram::html::{Html, truncate_text};
use crate::telegram::render::escape_html;
use teloxide::utils::time::{DateTimeFormat, DateTimeToken, TimeContext};

use teloxide_statistics::sentiment::SentimentCounts;

fn rich_sentiment_value(counts: &SentimentCounts, strings: &StatsStrings) -> String {
    let mut value = format!(
        "👍 {} / 👎 {} / 🤔 {}",
        counts.positive, counts.negative, counts.undefined,
    );
    if counts.unknown > 0 {
        value.push_str(&format!(" / ? {}", counts.unknown));
    }
    if let Some(positivity) = counts.positivity() {
        value.push_str(&format!(
            " ({} {:.0}%)",
            strings.sentiment_positive,
            positivity * 100.0
        ));
    }
    value
}

pub fn chat_stats(
    data: &ChatStatsReportData,
    discussion_chat_id: i64,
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
    let mut summary_section = Section {
        title: None,
        rows: vec![
            crate::features::stats::document::Kv {
                label: strings.period_since,
                value: period_start,
            },
            crate::features::stats::document::Kv {
                label: strings.messages,
                value: bold_num(summary.messages),
            },
            crate::features::stats::document::Kv {
                label: strings.active_users,
                value: bold_num(summary.active_users),
            },
            crate::features::stats::document::Kv {
                label: strings.replies,
                value: bold_num(summary.replies),
            },
            crate::features::stats::document::Kv {
                label: strings.links,
                value: bold_num(summary.links),
            },
            crate::features::stats::document::Kv {
                label: strings.media,
                value: bold_num(summary.media),
            },
            crate::features::stats::document::Kv {
                label: strings.channel_posts,
                value: bold_num(summary.channel_posts),
            },
            crate::features::stats::document::Kv {
                label: strings.sentiment_mood,
                value: rich_sentiment_value(&data.reaction_sentiment, strings),
            },
            crate::features::stats::document::Kv {
                label: strings.reaction_additions,
                value: bold_num(summary.reaction_additions),
            },
            crate::features::stats::document::Kv {
                label: strings.messages_with_reaction_count_update,
                value: bold_num(summary.messages_with_reaction_count_update),
            },
            crate::features::stats::document::Kv {
                label: strings.joins_leaves,
                value: format!("{} / {}", bold_num(summary.joins), bold_num(summary.leaves)),
            },
            crate::features::stats::document::Kv {
                label: strings.per_active,
                value: match (summary.messages, summary.active_users) {
                    (_, 0) => strings.not_available.to_string(),
                    (messages, active) => {
                        format!("{:.1}", messages as f64 / active as f64)
                    }
                },
            },
            crate::features::stats::document::Kv {
                label: strings.reply_share,
                value: match teloxide_statistics::engagement::reply_share(
                    summary.replies.max(0) as u64,
                    summary.messages.max(0) as u64,
                ) {
                    Some(share) => format!("{:.0}%", share * 100.0),
                    None => strings.not_available.to_string(),
                },
            },
            crate::features::stats::document::Kv {
                label: strings.active_by_day,
                value: data.daily_activity_summary.map_or_else(
                    || strings.not_available.to_string(),
                    |summary| {
                        format!(
                            "{} {:.0}, {} {}",
                            strings.avg_word,
                            summary.average_users,
                            strings.max_word,
                            summary.max_users
                        )
                    },
                ),
            },
            crate::features::stats::document::Kv {
                label: strings.returns,
                value: super::document::returns(&data.retention, strings),
            },
            crate::features::stats::document::Kv {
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
    let summary_table = table_no_header(
        &summary_section
            .emit_rich_rows()
            .into_iter()
            .map(|row| vec![row[0].clone(), row[1].clone()])
            .collect::<Vec<_>>(),
    );
    let attraction = data.attraction.as_ref().map(|a| {
        table(
            &[strings.window_col, strings.average_col],
            &[
                vec![
                    strings.minutes_5.into(),
                    format!(
                        "<strong>{}</strong> {}",
                        escape_html(a.messages_5m.as_deref().unwrap_or(strings.not_available)),
                        strings.messages_unit
                    ),
                ],
                vec![
                    strings.minutes_30.into(),
                    format!(
                        "<strong>{}</strong> {}",
                        escape_html(a.messages_30m.as_deref().unwrap_or(strings.not_available)),
                        strings.messages_unit
                    ),
                ],
                vec![
                    strings.hours_24.into(),
                    format!(
                        "<strong>{}</strong> {}",
                        escape_html(a.messages_24h.as_deref().unwrap_or(strings.not_available)),
                        strings.messages_unit
                    ),
                ],
                vec![
                    strings.people_30m.into(),
                    format!(
                        "<strong>{}</strong>",
                        escape_html(a.users_30m.as_deref().unwrap_or(strings.not_available))
                    ),
                ],
            ],
        )
    });
    let no_data = format!("<p>{}</p>", strings.no_data);
    let top_users = if data.top_users.is_empty() {
        no_data.clone()
    } else {
        data.top_users
            .iter()
            .enumerate()
            .map(|(index, row)| {
                format!(
                    "<details open><summary><strong>{}.</strong> {}</summary>{}</details>",
                    index + 1,
                    user_link(&row.username, row.user.user_id, &row.user.display_name),
                    table_no_header(&[
                        vec![strings.messages.into(), bold_num(row.messages)],
                        vec![strings.row_reply.into(), row.replies.to_string()],
                        vec![strings.links.into(), row.links.to_string()],
                        vec![strings.media.into(), row.media.to_string()],
                    ]),
                )
            })
            .collect::<Vec<_>>()
            .join("")
    };
    let comments = if data.bot_comments.is_empty() {
        no_data.clone()
    } else {
        table(
            &[
                strings.col_post,
                strings.col_window_30m,
                strings.comments_table_reply,
                strings.comments_table_reactions,
                strings.comments_table_comment,
            ],
            &data
                .bot_comments
                .iter()
                .map(|row| {
                    vec![
                        Html::link(
                            format!("#{}", row.source_message_id),
                            message_url(discussion_chat_id, row.source_message_id),
                        )
                        .into_string(),
                        row.messages_30m
                            .map(bold_num)
                            .unwrap_or_else(|| strings.not_available.to_string()),
                        row.direct_replies
                            .map(bold_num)
                            .unwrap_or_else(|| strings.not_available.to_string()),
                        row.reactions.to_string(),
                        escape_html(&truncate_text(
                            &human_comment_preview(&row.response, strings),
                            120,
                        )),
                    ]
                })
                .collect::<Vec<_>>(),
        )
    };
    let mut out = format!(
        "<h1>{} {}</h1><details open><summary>{}</summary>{}</details>",
        strings.report_title,
        escape_html(strings.period_title(data.period)),
        strings.details_summary,
        summary_table
    );
    if let Some(table) = &attraction {
        out.push_str(&format!(
            "<details open><summary>{}</summary>{table}</details>",
            strings.details_attraction
        ));
    }
    out.push_str(&format!(
        "<details open><summary>{}</summary>{top_users}</details>",
        strings.details_top_users
    ));
    if attraction.is_some() {
        out.push_str(&format!(
            "<details><summary>{}</summary>{comments}</details>",
            strings.details_bot_comments
        ));
    }
    out
}

pub fn top_messages(data: &TopMessagesReportData, strings: &StatsStrings) -> String {
    ranked_users(data, strings.top_writers, strings)
}

pub fn bottom_messages(data: &TopMessagesReportData, strings: &StatsStrings) -> String {
    ranked_users(data, strings.quiet_ones, strings)
}

pub fn top_word(data: &TopWordReportData, strings: &StatsStrings) -> String {
    let heading = match data.kind {
        crate::features::stats::types::TopWordKind::Phrase => format!(
            "<h1>{} «{}»</h1>",
            strings.top_word_usage,
            escape_html(&data.word)
        ),
        crate::features::stats::types::TopWordKind::Mask => format!(
            "<h1>{} «{}»</h1>",
            strings.top_word_mask,
            escape_html(&data.word)
        ),
        crate::features::stats::types::TopWordKind::Regex => format!(
            "<h1>{} «{}»</h1>",
            strings.top_word_template,
            escape_html(&data.word)
        ),
        crate::features::stats::types::TopWordKind::AllWords => {
            format!("<h1>{}</h1>", strings.top_word_all_words)
        }
    };
    if data.users.is_empty() {
        return format!("{heading}<p>{}</p>", strings.no_data);
    }
    let rows = data
        .users
        .iter()
        .map(|row| {
            format!(
                "{} · {}",
                user_link(&row.username, row.user.user_id, &row.user.display_name),
                strings.format_top_word_counts(row.occurrences, row.messages)
            )
        })
        .collect::<Vec<_>>()
        .join("<br>");
    format!("{heading}<p>{rows}</p>")
}

fn ranked_users(data: &TopMessagesReportData, title: &str, strings: &StatsStrings) -> String {
    if data.users.is_empty() {
        return format!(
            "<h1>{title}</h1><p>{}</p><p>{}</p>",
            strings.ranking_period(data.lookback),
            strings.no_data
        );
    }
    let mut details = Vec::new();
    let rows = data
        .users
        .iter()
        .enumerate()
        .map(|(index, row)| {
            let link = user_link(&row.username, row.user.user_id, &row.user.display_name);
            details.push(vec![
                link.clone(),
                row.activity.replies.to_string(),
                format!("{} / {}", row.activity.media, row.activity.voices),
                row.activity.links.to_string(),
            ]);
            vec![
                (index + 1).to_string(),
                link,
                bold_num(row.activity.messages),
                row.activity.reactions_received.to_string(),
            ]
        })
        .collect::<Vec<_>>();
    format!(
        "<h1>{title}</h1><p>{}</p>{}<details><summary>{}</summary>{}</details>",
        strings.ranking_period(data.lookback),
        table(
            &[
                strings.col_number,
                strings.col_who,
                strings.col_messages_short,
                strings.col_reactions
            ],
            &rows
        ),
        strings.details_extra,
        table(
            &[
                strings.col_who,
                strings.comments_table_reply,
                strings.col_media_voice,
                strings.col_links
            ],
            &details
        ),
    )
}

pub fn top_reacted(
    data: &TopReactedReportData,
    discussion_chat_id: i64,
    strings: &StatsStrings,
) -> String {
    if data.messages.is_empty() {
        return format!(
            "<h1>{}</h1><p>{}</p><p>{}</p>",
            strings.top_reacted_messages, strings.latest_snapshot, strings.no_data
        );
    }
    let mut previews = Vec::new();
    let rows = data
        .messages
        .iter()
        .enumerate()
        .map(|(index, row)| {
            let message_link = Html::link(
                strings.message_link_label,
                message_url(discussion_chat_id, row.message_id),
            )
            .into_string();
            previews.push(vec![
                (index + 1).to_string(),
                message_link.clone(),
                escape_html(&truncate_text(
                    &message_preview(row.text.as_deref(), row.media, strings),
                    120,
                )),
            ]);
            vec![
                (index + 1).to_string(),
                user_or_message_link(
                    &row.username,
                    &row.user.display_name,
                    discussion_chat_id,
                    row.message_id,
                ),
                bold_num(row.total_count),
                message_link,
            ]
        })
        .collect::<Vec<_>>();
    format!(
        "<h1>{}</h1><p>{}</p>{}<details><summary>{}</summary>{}</details>",
        strings.top_reactions_short,
        strings.latest_snapshot,
        table(
            &[
                strings.col_number,
                strings.col_author,
                strings.col_heart,
                strings.col_open
            ],
            &rows
        ),
        strings.details_previews,
        table(
            &[strings.col_number, strings.col_link, strings.col_text],
            &previews
        ),
    )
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
            Some(_) => format!(
                "<h1>{}</h1><p>{}</p>",
                strings.profile_not_found_title, strings.user_not_found_hint
            ),
            None => format!(
                "<h1>{}</h1><p>{}</p>",
                strings.profile_not_found_title, strings.user_target_hint_short
            ),
        };
    };
    let mut profile_rows = vec![vec![
        strings.name_row.into(),
        user_link(&data.username, data.user.user_id, &data.user.display_name),
    ]];
    if let Some(m) = &data.moderation {
        profile_rows.push(vec![
            strings.moderation_row.into(),
            moderation_summary(m, strings, time),
        ]);
    }
    profile_rows.push(vec![
        strings.membership_row.into(),
        escape_html(super::document::membership_summary(
            data.membership_context,
            strings,
        )),
    ]);
    profile_rows.push(vec![
        strings.status_updated.into(),
        super::document::observed_at(data.observed_at, strings, time),
    ]);
    if let Some(tag) = data
        .written_tag
        .as_deref()
        .map(str::trim)
        .filter(|tag| !tag.is_empty())
    {
        profile_rows.push(vec![strings.tag_row.into(), escape_html(tag)]);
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
    let bio = data
        .bio
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(|value| {
            format!(
                "<section><h3>Bio</h3><p>{}</p></section>",
                escape_html(value)
            )
        })
        .unwrap_or_default();
    format!(
        "<h1>{}</h1><details open><summary>{}</summary>{}</details>{}<details open><summary>{}</summary>{}</details><details><summary>{}</summary>{}</details>",
        Html::user_label(&data.user.display_name).into_string(),
        strings.details_main,
        table_no_header(&profile_rows),
        bio,
        strings.details_activity,
        table_no_header(&[
            vec![strings.messages.into(), bold_num(data.activity.messages)],
            vec![strings.row_reply.into(), bold_num(data.activity.replies)],
            match data.activity_extras.replies_to_bot {
                Some(n) => vec![
                    strings.comments_pair.into(),
                    format!(
                        "{} / {}",
                        bold_num(data.activity_extras.post_comments),
                        bold_num(n)
                    )
                ],
                None => vec![
                    strings.comments.into(),
                    bold_num(data.activity_extras.post_comments)
                ],
            },
            vec![strings.links.into(), bold_num(data.activity.links)],
            vec![
                strings.media_voice_pair.into(),
                format!(
                    "{} / {}",
                    bold_num(data.activity.media),
                    bold_num(data.activity.voices)
                )
            ],
            vec![
                strings.active_days.into(),
                bold_num(data.activity_extras.active_days)
            ],
            vec![
                strings.reactions_row.into(),
                format!(
                    "{} {} / {} {}",
                    strings.reactions_pair,
                    bold_num(data.activity_extras.reactions_given),
                    strings.received_verb,
                    bold_num(data.activity.reactions_received)
                )
            ],
        ]),
        strings.details_extra,
        table_no_header(&[
            vec![
                strings.first_message.into(),
                linked_message(
                    discussion_chat_id,
                    data.first_seen_at,
                    &data.first_message_id,
                    data.first_seen_days_ago,
                    strings,
                    time,
                )
            ],
            vec![
                strings.last_message.into(),
                linked_message(
                    discussion_chat_id,
                    data.last_seen_at,
                    &data.last_message_id,
                    data.last_seen_days_ago,
                    strings,
                    time,
                )
            ],
            vec![strings.frequent_words.into(), top_words],
        ]),
    )
}

fn table(headers: &[&str], rows: &[Vec<String>]) -> String {
    let mut output = String::from("<table bordered striped><tr>");
    for header in headers {
        output.push_str("<th>");
        output.push_str(&escape_html(header));
        output.push_str("</th>");
    }
    output.push_str("</tr>");
    table_rows(&mut output, rows);
    output.push_str("</table>");
    output
}
fn table_no_header(rows: &[Vec<String>]) -> String {
    let mut output = String::from("<table bordered striped>");
    table_rows(&mut output, rows);
    output.push_str("</table>");
    output
}
fn table_rows(output: &mut String, rows: &[Vec<String>]) {
    for row in rows {
        output.push_str("<tr>");
        for cell in row {
            output.push_str("<td>");
            output.push_str(cell);
            output.push_str("</td>");
        }
        output.push_str("</tr>");
    }
}
fn bold_num(value: i64) -> String {
    format!("<strong>{value}</strong>")
}
fn user_link(username: &Option<String>, user_id: i64, display_name: &str) -> String {
    let username = username
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(|value| value.trim_start_matches('@'));
    let url = username
        .map(|username| format!("https://t.me/{username}"))
        .unwrap_or_else(|| format!("tg://user?id={user_id}"));
    Html::user_link(display_name, url).into_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::features::stats::strings::StatsStrings;
    use crate::features::stats::types::{
        TopMessageUser, TopWordReportData, TopWordUser, UserActivity, UserActivityExtras,
        UserModerationSummary, UserPresentation, UserStatsReportData,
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
    fn rankings_keep_period_metrics_and_details_without_meta_copy() {
        for render in [top_messages, bottom_messages] {
            let report = render(&ranked_fixture(), &StatsStrings::russian());
            assert!(report.contains("<p>Сохранённая история</p>"));
            assert!(report.contains("<th>Сообщения</th>"));
            assert!(report.contains("<th>Реакции</th>"));
            assert!(report.contains("<details>"));
            assert!(!report.contains("снимк"));
            assert!(!report.contains("кликабель"));
            assert!(!report.contains("<footer>"));
        }
    }

    #[test]
    fn rich_top_word_uses_unranked_lines_and_only_shows_distinct_counts() {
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
    fn rich_top_word_template_and_all_words_headings_escape_the_query() {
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
            report.contains("<h1>Кто писал по маске «&lt;кот&gt;*»</h1>"),
            "{report}"
        );
        // Rich and HTML carry the same counts for the same rows.
        assert!(report.contains(" · 3 раза в 2 сообщениях"));
        assert!(!report.contains("<кот>"));

        data.kind = TopWordKind::Regex;
        let report = top_word(&data, &strings);
        assert!(report.contains("<h1>Кто писал по шаблону «&lt;кот&gt;*»</h1>"));

        data.kind = TopWordKind::AllWords;
        data.word = "*".to_string();
        let report = top_word(&data, &strings);
        assert!(
            report.starts_with("<h1>Кто написал больше слов</h1>"),
            "{report}"
        );
        assert!(!report.contains("«*»"));

        data.kind = TopWordKind::Mask;
        data.word = "<кот>*".to_string();
        let report = top_word(&data, &StatsStrings::english());
        assert!(report.contains("<h1>Who wrote by mask «&lt;кот&gt;*»</h1>"));
    }

    #[test]
    fn rich_user_stats_omits_unattached_avatar_media() {
        let mut data = UserStatsReportData {
            membership_context: crate::db::membership::MembershipContext::CurrentMember,
            user: UserPresentation {
                user_id: 7,
                display_name: "Артём".to_string(),
                is_bot: false,
                status: None,
                is_admin: false,
                is_present: Some(true),
            },
            username: None,
            bio: None,
            avatar_url: Some("https://example.com/avatar.png".to_string()),
            profile_photo_file_id: None,
            profile_photo_file_unique_id: None,
            observed_at: None,
            moderation: Some(UserModerationSummary::default()),
            written_tag: None,
            first_seen_at: None,
            last_seen_at: None,
            first_message_id: "1".to_string(),
            last_message_id: "1".to_string(),
            first_seen_days_ago: Some(0),
            last_seen_days_ago: Some(0),
            activity: UserActivity::default(),
            activity_extras: UserActivityExtras {
                active_days: 0,
                reactions_given: 0,
                post_comments: 0,
                replies_to_bot: Some(0),
            },
            top_words: Vec::new(),
        };

        let zone = teloxide::utils::time::TimeContext::from_name("Europe/Moscow").unwrap();
        let report = user_stats(
            Some(&data),
            None,
            -1001932061163,
            &zone,
            &StatsStrings::russian(),
        );

        assert!(report.contains("Артём"));
        assert!(!report.contains("<img"));
        assert!(report.contains(&format!(
            "<details><summary>{}</summary><table bordered striped>",
            StatsStrings::russian().details_extra
        )));
        assert!(!report.contains("<summary><table"));

        data.observed_at = chrono::DateTime::from_timestamp(1795523640, 0);
        data.first_seen_at = chrono::DateTime::from_timestamp(1795523601, 0);
        data.last_seen_at = chrono::DateTime::from_timestamp(1795523650, 0);
        data.moderation.as_mut().unwrap().active_restriction = Some("mute".into());
        data.moderation.as_mut().unwrap().restriction_expires_at =
            chrono::DateTime::from_timestamp(1795523701, 0);
        data.written_tag = Some("<tag&>".into());
        data.bio = Some("<bio&>".into());
        data.top_words = vec![("<word&>".into(), 17)];
        let strings = StatsStrings::russian();
        let zone = teloxide::utils::time::TimeContext::from_name("Europe/Moscow").unwrap();
        let rich = user_stats(Some(&data), None, -1001, &zone, &strings);
        let html = crate::features::stats::render_html::user_stats(
            Some(&data),
            None,
            -1001,
            &zone,
            &strings,
        );
        for expected in [
            r#"<tg-time unix="1795523640" format=""#,
            "2026-11-24 15:34",
            r#"<tg-time unix="1795523601""#,
            r#"<tg-time unix="1795523650""#,
            r#"<tg-time unix="1795523701""#,
            "&lt;tag&amp;&gt;",
            "&lt;bio&amp;&gt;",
            "&lt;word&amp;&gt; (17)",
        ] {
            assert!(rich.contains(expected), "Rich lost {expected}");
            assert!(html.contains(expected), "HTML lost {expected}");
        }
        data.user.status = Some("left".into());
        data.user.is_present = Some(false);
        for (context, expected) in [
            (
                crate::db::membership::MembershipContext::FormerMember,
                "Ранее состоял; сейчас не в чате",
            ),
            (
                crate::db::membership::MembershipContext::NonMemberHistoryUnknown,
                "Не в чате; история вступления неизвестна",
            ),
        ] {
            data.membership_context = context;
            let rich = user_stats(Some(&data), None, -1001, &zone, &StatsStrings::russian());
            let html = crate::features::stats::render_html::user_stats(
                Some(&data),
                None,
                -1001,
                &zone,
                &StatsStrings::russian(),
            );
            assert!(rich.contains(expected) && html.contains(expected));
            assert!(!rich.contains("никогда не вступал") && !html.contains("никогда не вступал"));
        }
    }
}
