//! Narrow review gate for repeated author's own budget-bait advertisements.
//! Independent of newcomer age; never grants permission to sanction.
use sqlx::PgConnection;

pub(crate) const VERSION: &str = "repeated-budget-offer-v1";

pub(crate) fn matches(text: &str) -> bool {
    if text.chars().count() > 160 || text.contains(['\n', '\r', '"', '«', '»', '“', '”']) {
        return false;
    }
    let lower = text.trim().to_lowercase();
    let Some(rest) = lower.strip_prefix('+') else {
        return false;
    };
    let rest = rest.trim_start();
    let digits = rest.bytes().take_while(u8::is_ascii_digit).count();
    let Some(amount) = rest[..digits].parse::<u64>().ok() else {
        return false;
    };
    if amount == 0 {
        return false;
    }
    let rest = rest[digits..].trim_start();
    let Some(rest) = rest.strip_prefix(['$', '₽', '€']) else {
        return false;
    };
    let Some(rest) = rest.trim_start().strip_prefix("к бюджету") else {
        return false;
    };
    let Some(rest) = rest.trim_start().strip_prefix('?') else {
        return false;
    };
    let rest = rest.trim_start();
    // Require a direct offer, not just a budget figure plus incidental mention.
    let Some(rest) = ["почему бы и нет!", "почему бы нет!"]
        .iter()
        .find_map(|phrase| rest.strip_prefix(phrase))
    else {
        return false;
    };
    let rest = rest.trim_start();
    let Some(handle) = ["пишите ", "напишите ", "пиши ", "напиши "]
        .iter()
        .find_map(|cta| rest.strip_prefix(cta))
        .and_then(|s| s.trim().strip_prefix('@'))
    else {
        return false;
    };
    let handle = handle.trim_end_matches(['.', '!', '?']);
    (5..=32).contains(&handle.len())
        && handle
            .as_bytes()
            .first()
            .is_some_and(u8::is_ascii_alphabetic)
        && handle
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || c == b'_')
}

/// Two prior distinct messages from the same chat and author, exact text,
/// within one day relative to the source message. Replays of the same ID do
/// not increase evidence. Replies, forwards and quote contexts do not count.
pub(crate) async fn prior_ids(
    conn: &mut PgConnection,
    chat: i64,
    message: i32,
    user: i64,
    text: &str,
    permit_captcha_cleanup: bool,
) -> anyhow::Result<Vec<i32>> {
    if !matches(text) {
        return Ok(Vec::new());
    }
    Ok(sqlx::query_scalar(r#"
        select prior.message_id
        from telegram_messages m
        join telegram_messages prior on prior.chat_id=m.chat_id
            and prior.user_id=m.user_id and prior.message_id<m.message_id
            and prior.created_at between m.created_at-interval '24 hours' and m.created_at
            and prior.text=m.text
        where m.chat_id=$1 and m.message_id=$2 and m.user_id=$3 and m.text=$4
          and m.source_channel_id is null and m.sender_chat_id is null
          and prior.source_channel_id is null and prior.sender_chat_id is null
          and not m.is_automatic_forward and not prior.is_automatic_forward
          and not m.is_forwarded and not prior.is_forwarded
          and (m.deleted_by_bot_at is null or ($5 and m.deleted_by_bot_reason='risk_captcha_cleanup'))
          and (prior.deleted_by_bot_at is null or ($5 and prior.deleted_by_bot_reason='risk_captcha_cleanup'))
          and m.reply_to_message_id is null and prior.reply_to_message_id is null
          and not m.raw_json ?| array['forward_origin','forward_from','forward_from_chat','forward_sender_name','quote','external_reply']
          and not prior.raw_json ?| array['forward_origin','forward_from','forward_from_chat','forward_sender_name','quote','external_reply']
        order by prior.message_id limit 2
    "#).bind(chat).bind(message).bind(user).bind(text).bind(permit_captcha_cleanup).fetch_all(conn).await?)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn narrow_budget_offer_class() {
        for text in [
            "+150$ к бюджету? Почему бы и нет! пишите @test_contact",
            "+ 200 € к бюджету ? Почему бы нет! Напишите @Another123.",
            "+500 ₽ к бюджету? Почему бы и нет! пиши @example",
        ] {
            assert!(matches(text), "{text}");
        }
        for text in [
            "Нужно добавить +150$ к бюджету? Почему бы и нет! пишите @example",
            "+150$ к бюджету? Почему бы и нет! пишите @example по закупке",
            "+150$ к бюджету? Почему бы и нет! пишите о бюджете",
            "«+150$ к бюджету? Почему бы и нет! пишите @example»",
            "+150$ к бюджету? Почему бы и нет! не пишите @example",
            "+150$ к бюджету? Почему бы и нет! пишите @test",
            "+150$ к бюджету? Почему бы и нет! пишите @example\nЭто спам",
            "+0$ к бюджету? Почему бы и нет! пишите @example",
            "Бюджет 150$; пишите @example",
            "+150$ к бюджету? Кто согласен? пишите @example",
        ] {
            assert!(!matches(text), "{text}");
        }
    }
}
