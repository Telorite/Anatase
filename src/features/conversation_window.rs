//! Общая инкрементальная оконная стейт-машинка разговора.
//!
//! Одна на процесс: ingest кормит её каждым сообщением один раз, а
//! потребители (flood-оценка и оконная статистика) читают готовый снимок
//! вместо того чтобы каждый перечитывать и перепроецировать окно из БД.
//! Проекция сообщения считается один раз при feed; правка заменяет
//! проекцию по `message_id`, записи старше окна и сверх капа выпадают.
//! При первом сообщении в треде окно сидируется из канонических строк БД
//! (тот же запрос, что раньше делал flood-shadow на каждое сообщение),
//! дальше состояние живёт только в памяти.
use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::Mutex,
};

use chrono::Utc;
use sqlx::PgPool;
use teloxide::types::{Message, MessageEntityKind};
use teloxide_antispam::{
    flood::{
        ConversationMessage, FloodActor, FloodAssessment, MAX_WINDOW_MESSAGES, analyze_window,
    },
    preprocess::{prepare_text, word_sequence},
};

use crate::features::flood_shadow::seed_window_messages;
use crate::telegram::entities::{custom_emoji_ids, message_text};

pub const WINDOW_MICROS: u64 = 15 * 60 * 1_000_000;

/// Оконные счётчики статистики поверх того же feed, что и flood-оценка.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WindowStats {
    pub logical_messages: usize,
    pub distinct_actors: usize,
    pub media_items: u32,
    pub emoji_count: u32,
    pub mention_count: u32,
}

pub struct WindowSnapshot {
    pub assessment: FloodAssessment,
    pub stats: WindowStats,
}

#[derive(Default)]
struct Window {
    messages: VecDeque<ConversationMessage>,
}

impl Window {
    fn push_or_replace(&mut self, projected: ConversationMessage, horizon: u64) {
        if let Some(existing) = self
            .messages
            .iter_mut()
            .find(|message| message.message_id == projected.message_id)
        {
            *existing = projected;
        } else {
            self.messages.push_back(projected);
        }
        while self
            .messages
            .front()
            .is_some_and(|front| front.event_at < horizon)
        {
            self.messages.pop_front();
        }
        while self.messages.len() > MAX_WINDOW_MESSAGES {
            self.messages.pop_front();
        }
    }

    fn stats(&self) -> WindowStats {
        let mut actors = HashSet::new();
        let mut stats = WindowStats::default();
        for message in &self.messages {
            actors.insert(message.actor);
            stats.media_items = stats.media_items.saturating_add(message.media_items);
            stats.emoji_count = stats.emoji_count.saturating_add(message.emoji_count);
            stats.mention_count = stats.mention_count.saturating_add(message.mention_count);
        }
        stats.logical_messages = self.messages.len();
        stats.distinct_actors = actors.len();
        stats
    }
}

pub struct ConversationWindows {
    windows: Mutex<HashMap<(i64, i32), Window>>,
}

impl ConversationWindows {
    pub fn new() -> Self {
        Self {
            windows: Mutex::new(HashMap::new()),
        }
    }

    /// Чистый feed без БД: проекция уже посчитана вызывающим. Возвращает
    /// снимки окна после вставки; сидирование — забота `observe`.
    fn feed(
        &self,
        key: (i64, i32),
        projected: ConversationMessage,
        now_micros: u64,
    ) -> anyhow::Result<WindowSnapshot> {
        let horizon = now_micros.saturating_sub(WINDOW_MICROS);
        let (messages, stats) = {
            let mut windows = self
                .windows
                .lock()
                .map_err(|_| anyhow::anyhow!("conversation windows lock poisoned"))?;
            let window = windows.entry(key).or_default();
            window.push_or_replace(projected, horizon);
            (
                window.messages.iter().cloned().collect::<Vec<_>>(),
                window.stats(),
            )
        };
        let assessment = analyze_window(&messages, now_micros, WINDOW_MICROS, false)?;
        Ok(WindowSnapshot { assessment, stats })
    }

    /// Feed живого сообщения: проекция один раз, seed окна из БД при
    /// первом сообщении треда, дальше — только память.
    pub async fn observe(
        &self,
        pool: &PgPool,
        message: &Message,
    ) -> anyhow::Result<Option<WindowSnapshot>> {
        let event_at = u64::try_from(
            crate::telegram::entities::timestamp_to_chrono(message.date).timestamp_micros(),
        )
        .map_err(|_| anyhow::anyhow!("message timestamp predates Unix epoch"))?;
        let Some(projected) = project_message(message, message.id.0, event_at) else {
            return Ok(None);
        };
        let key = (
            message.chat.id.0,
            message.thread_id.as_ref().map_or(0, |thread| thread.0.0),
        );
        let seeded = {
            let windows = self
                .windows
                .lock()
                .map_err(|_| anyhow::anyhow!("conversation windows lock poisoned"))?;
            windows.contains_key(&key)
        };
        if !seeded {
            let seed = seed_window_messages(pool, key.0, Some(key.1)).await?;
            let mut windows = self
                .windows
                .lock()
                .map_err(|_| anyhow::anyhow!("conversation windows lock poisoned"))?;
            windows.entry(key).or_insert_with(|| Window {
                messages: seed.into(),
            });
        }
        let now_micros = u64::try_from(Utc::now().timestamp_micros())
            .map_err(|_| anyhow::anyhow!("current timestamp predates Unix epoch"))?;
        let snapshot = self.feed(key, projected, now_micros)?;
        tracing::trace!(
            chat_id = key.0,
            thread_id = key.1,
            logical_messages = snapshot.stats.logical_messages,
            distinct_actors = snapshot.stats.distinct_actors,
            media_items = snapshot.stats.media_items,
            emoji_count = snapshot.stats.emoji_count,
            mention_count = snapshot.stats.mention_count,
            complete = snapshot.assessment.complete,
            "conversation window observation"
        );
        Ok(Some(snapshot))
    }
}

impl Default for ConversationWindows {
    fn default() -> Self {
        Self::new()
    }
}

/// Процессное состояние окон: один инстанс бота = один процесс.
pub static WINDOWS: std::sync::LazyLock<ConversationWindows> =
    std::sync::LazyLock::new(ConversationWindows::new);

/// Проекция сырого сообщения в оконную запись. Боты и сообщения без
/// стабильного автора в окно не попадают.
pub fn project_message(
    message: &Message,
    message_id: i32,
    event_at: u64,
) -> Option<ConversationMessage> {
    let actor = if let Some(chat) = &message.sender_chat {
        FloodActor::SenderChat(chat.id.0)
    } else {
        let user = message.from.as_ref()?;
        if user.is_bot {
            return None;
        }
        FloodActor::User(user.id.0 as i64)
    };
    let text = message_text(message).unwrap_or_default();
    let prepared = prepare_text(&text);
    // Keep source word order here. The flood core independently derives
    // trigrams; classifier `word_tokens` intentionally includes bigrams.
    let tokens = word_sequence(&prepared.canonical)
        .into_iter()
        .take(teloxide_antispam::flood::MAX_TOKENS_PER_MESSAGE)
        .map(|mut token| {
            let max = teloxide_antispam::flood::MAX_TOKEN_BYTES;
            if token.len() > max {
                let mut end = max;
                while !token.is_char_boundary(end) {
                    end -= 1;
                }
                token.truncate(end);
            }
            token
        })
        .collect();
    let entities = message
        .entities()
        .into_iter()
        .flatten()
        .chain(message.caption_entities().into_iter().flatten());
    let mention_count = entities
        .filter(|entity| {
            matches!(
                entity.kind,
                MessageEntityKind::Mention | MessageEntityKind::TextMention { .. }
            )
        })
        .count()
        .min(u32::MAX as usize) as u32;
    let media_items = [
        message.photo().is_some(),
        message.video().is_some(),
        message.document().is_some(),
        message.audio().is_some(),
        message.voice().is_some(),
        message.sticker().is_some(),
        message.animation().is_some(),
        message.video_note().is_some(),
    ]
    .into_iter()
    .filter(|present| *present)
    .count()
    .min(u32::MAX as usize) as u32;

    Some(ConversationMessage {
        message_id: i64::from(message_id),
        event_at,
        actor,
        reply_to: message
            .reply_to_message()
            .map(|reply| i64::from(reply.id.0)),
        album_id: message.media_group_id().map(ToString::to_string),
        tokens,
        media_items,
        // The Telegram adapter currently counts custom emoji entities; native
        // Unicode emoji classification belongs to the shared emoji extraction
        // work and is not approximated here.
        emoji_count: custom_emoji_ids(message)
            .map_or(0, |ids| ids.len().min(u32::MAX as usize) as u32),
        mention_count,
        forwarded: message.forward_origin().is_some(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn projected(message_id: i64, event_at: u64, actor: i64) -> ConversationMessage {
        ConversationMessage {
            message_id,
            event_at,
            actor: FloodActor::User(actor),
            reply_to: None,
            album_id: None,
            tokens: vec!["word".to_string()],
            media_items: 1,
            emoji_count: 2,
            mention_count: 3,
            forwarded: false,
        }
    }

    #[test]
    fn feed_updates_window_stats_and_evicts_old_messages() {
        let windows = ConversationWindows::new();
        let key = (-1, 0);
        windows
            .feed(key, projected(1, 0, 10), WINDOW_MICROS)
            .unwrap();
        let snapshot = windows
            .feed(key, projected(2, WINDOW_MICROS + 1, 11), WINDOW_MICROS + 1)
            .unwrap();
        // Первое сообщение (event_at=0) при now=WINDOW+1 ровно на границе
        // горизонта: horizon=1, оно выпадает.
        assert_eq!(snapshot.stats.logical_messages, 1);
        assert_eq!(snapshot.stats.distinct_actors, 1);
        assert_eq!(snapshot.stats.media_items, 1);
        assert_eq!(snapshot.stats.emoji_count, 2);
        assert_eq!(snapshot.stats.mention_count, 3);
        let snapshot = windows
            .feed(key, projected(3, WINDOW_MICROS + 2, 11), WINDOW_MICROS + 2)
            .unwrap();
        assert_eq!(snapshot.stats.logical_messages, 2);
        assert_eq!(snapshot.stats.distinct_actors, 1);
    }

    #[test]
    fn feed_replaces_edited_projection_by_message_id() {
        let windows = ConversationWindows::new();
        let key = (-1, 0);
        windows.feed(key, projected(7, 100, 10), 100).unwrap();
        let mut edited = projected(7, 100, 10);
        edited.tokens = vec!["edited".to_string()];
        edited.media_items = 0;
        let snapshot = windows.feed(key, edited, 101).unwrap();
        assert_eq!(snapshot.stats.logical_messages, 1);
        assert_eq!(snapshot.stats.media_items, 0);
    }

    #[test]
    fn feed_caps_window_at_max_messages() {
        // Прямой уровень окна: полный feed с анализом на каждое
        // сообщение здесь не нужен и дорог.
        let mut window = Window::default();
        for id in 0..(MAX_WINDOW_MESSAGES as i64 + 5) {
            window.push_or_replace(projected(id, WINDOW_MICROS, 10), 0);
        }
        assert_eq!(window.messages.len(), MAX_WINDOW_MESSAGES);
        assert_eq!(window.stats().logical_messages, MAX_WINDOW_MESSAGES);
    }
}
