//! RMCP server foundation for the reviewed public chat read-model.
//!
//! Transport adapters deliberately do not live here. RMCP-05 and RMCP-08 will
//! attach stdio and Streamable HTTP adapters to this `ServerHandler`.

use std::sync::Arc;

use rmcp::{
    handler::server::wrapper::{Json, Parameters},
    tool, tool_router,
};
use serde_json::Value;

use crate::features::chat_read_api::ChatReadApi;

use super::tools::{
    catalog, chat, db, media, semantic,
    youtube_subtitles::{self, YoutubeSubtitlesConfig},
};

/// A tools-only RMCP server over the reviewed, scoped chat read-model.
///
/// The server has no database handle of its own: every data operation is
/// delegated to `ChatReadApi`, which owns scope enforcement and read policy.
/// Thin RMCP adapter over the canonical [`super::tools::ChatTools`]:
/// this struct owns only tool schemas/descriptions and the
/// `ToolError -> ErrorData` mapping. In-process callers use `ChatTools`
/// directly and never construct this type.
#[derive(Clone)]
pub struct ChatMcpServer {
    tools: super::tools::ChatTools,
}

impl ChatMcpServer {
    pub fn new(api: Arc<ChatReadApi>) -> Self {
        Self {
            tools: super::tools::ChatTools::new(api),
        }
    }

    /// Catalog of tool definitions; constructing a transport is not required.
    #[cfg(any(
        feature = "ask",
        all(
            test,
            feature = "turso-ops",
            feature = "search-turso",
            feature = "public-mcp"
        )
    ))]
    pub(crate) fn advertised_tools() -> Vec<rmcp::model::Tool> {
        Self::tool_router().list_all()
    }

    pub fn with_youtube_subtitles(self, config: Option<YoutubeSubtitlesConfig>) -> Self {
        Self {
            tools: self.tools.with_youtube_subtitles(config),
        }
    }

    pub fn with_telegram_media(self, config: Option<media::TelegramMediaConfig>) -> Self {
        Self {
            tools: self.tools.with_telegram_media(config),
        }
    }

    pub fn api(&self) -> &Arc<ChatReadApi> {
        &self.tools.api
    }

    /// Canonical tools behind this adapter (shared with in-process callers).
    pub fn tools(&self) -> &super::tools::ChatTools {
        &self.tools
    }
}

#[tool_router(server_handler)]
impl ChatMcpServer {
    #[tool(
        name = "db.list_tables",
        description = "Возвращает каталог разрешённых публичных view и их primary key. Не принимает SQL."
    )]
    fn list_tables(
        &self,
        Parameters(_): Parameters<catalog::ListTablesInput>,
    ) -> Json<catalog::ListTablesOutput> {
        Json(catalog::list_tables(&self.tools.api))
    }

    #[tool(
        name = "db.describe_table",
        description = "Показывает колонки, типы и primary key одной разрешённой публичной view."
    )]
    fn describe_table(
        &self,
        Parameters(input): Parameters<catalog::DescribeTableInput>,
    ) -> Result<Json<catalog::DescribeTableOutput>, rmcp::ErrorData> {
        catalog::describe_table(&self.tools.api, input)
            .map(Json)
            .map_err(|e| e.to_error_data())
    }

    #[tool(
        name = "db.select",
        description = "Выполняет read-only выборку из manifest-approved mcp_public view. SQL не принимается."
    )]
    async fn select(
        &self,
        Parameters(input): Parameters<db::SelectInput>,
    ) -> Result<Json<Value>, rmcp::ErrorData> {
        db::select(&self.tools.api, input)
            .await
            .map(Json)
            .map_err(|e| e.to_error_data())
    }

    #[tool(
        name = "db.read_text",
        description = "Читает reviewed text или sanitised JSONB по частям: нужен полный primary key из db.describe_table. Передавайте next_offset и revision для продолжения. JSONB ограничен 1 MiB; чувствительные ключи редактируются. Не принимает SQL и не открывает закрытые таблицы."
    )]
    async fn read_text(
        &self,
        Parameters(input): Parameters<db::ReadTextInput>,
    ) -> Result<Json<Value>, rmcp::ErrorData> {
        db::read_text(&self.tools.api, input)
            .await
            .map(Json)
            .map_err(|e| e.to_error_data())
    }

    #[tool(
        name = "db.fetch_row",
        description = "Возвращает строку разрешённой mcp_public view по полному primary key."
    )]
    async fn fetch_row(
        &self,
        Parameters(input): Parameters<db::FetchRowInput>,
    ) -> Result<Json<Value>, rmcp::ErrorData> {
        db::fetch_row(&self.tools.api, input)
            .await
            .map(Json)
            .map_err(|e| e.to_error_data())
    }

    #[tool(
        name = "db.count",
        description = "Считает строки разрешённой mcp_public view по typed-фильтрам."
    )]
    async fn count(
        &self,
        Parameters(input): Parameters<db::CountInput>,
    ) -> Result<Json<Value>, rmcp::ErrorData> {
        db::count(&self.tools.api, input)
            .await
            .map(Json)
            .map_err(|e| e.to_error_data())
    }

    #[tool(
        name = "db.aggregate",
        description = "Выполняет allowlisted count/min/max/sum/avg агрегацию по mcp_public view."
    )]
    async fn aggregate(
        &self,
        Parameters(input): Parameters<db::AggregateInput>,
    ) -> Result<Json<Value>, rmcp::ErrorData> {
        db::aggregate(&self.tools.api, input)
            .await
            .map(Json)
            .map_err(|e| e.to_error_data())
    }

    #[tool(
        name = "db.search_text",
        description = "Ищет текст в одной manifest-approved text-колонке."
    )]
    async fn search_text(
        &self,
        Parameters(input): Parameters<db::SearchTextInput>,
    ) -> Result<Json<Value>, rmcp::ErrorData> {
        db::search_text(&self.tools.api, input)
            .await
            .map(Json)
            .map_err(|e| e.to_error_data())
    }

    #[tool(
        name = "chat.search_messages",
        description = "Ищет сообщения публичного чата по исходному тексту и успешно доставленной cleaned-транскрипции voice; в ответе транскрипция идёт отдельно от text и ограничена 4096 символами с многоточием при усечении. Полный текст доступен через voice.list_transcripts/db.read_text. В режиме hybrid объединяет русский/simple full-text, fuzzy pg_trgm и semantic similarity по EmbeddingGemma embeddings, если embeddings включены. Semantic ranking не использует затухание по возрасту сообщения; фильтры date_from/date_to применяются только если их явно передать."
    )]
    async fn search_messages(
        &self,
        Parameters(input): Parameters<chat::SearchMessagesInput>,
    ) -> Result<Json<Value>, rmcp::ErrorData> {
        chat::search_messages(&self.tools.api, input)
            .await
            .map(Json)
            .map_err(|e| e.to_error_data())
    }

    #[tool(
        name = "youtube.get_subtitles",
        description = "Читает субтитры длинных YouTube-роликов постранично через yt-dlp. Полный текст кешируется на час. Пока has_more=true, продолжайте с next_offset и transcript_id для того же URL; первая страница не равнозначна целому ролику. offset измеряется в символах Unicode, max_chars ограничивает только страницу. Произвольные URL и плейлисты запрещены."
    )]
    async fn get_youtube_subtitles(
        &self,
        Parameters(input): Parameters<youtube_subtitles::GetSubtitlesInput>,
    ) -> Result<Json<youtube_subtitles::GetSubtitlesOutput>, rmcp::ErrorData> {
        youtube_subtitles::get_subtitles(self.tools.youtube_subtitles.as_deref(), input)
            .await
            .map(Json)
            .map_err(|e| e.to_error_data())
    }

    #[tool(
        name = "chat.get_media",
        description = "Возвращает страницу поддерживаемых медиа из сообщения или его альбома публичного чата как MCP image/resource. Поддерживаются photo, document, video, audio, voice, sticker, animation, video_note и LivePhoto (клип и доступное фото). Передайте offset из next_offset для продолжения; limit от 1 до 4, по умолчанию 2. Каждое вложение ограничено 5 MiB, запрос к Telegram — 15 секундами, весь вызов — 90 секундами."
    )]
    async fn get_media(
        &self,
        Parameters(input): Parameters<media::GetMediaInput>,
    ) -> Result<rmcp::model::CallToolResult, rmcp::ErrorData> {
        media::get_media(&self.tools.api, self.tools.telegram_media.as_ref(), input).await
    }

    #[tool(
        name = "chat.count_messages",
        description = "Точно считает matching-сообщения публичного чата по тем же фильтрам, что и chat.search_messages, но по лексическому совпадению: total_count гибридного поиска может дополнительно включать семантических кандидатов (relevance >= 0.6) и потому быть больше этого счётчика. Используй для вопросов 'сколько сообщений', 'в скольких сообщениях' и явного количества написанных сообщений. Поле query можно опустить для structural count. Для точных типов используй has_photo, has_video, has_document, has_audio, has_voice, has_sticker, has_animation, has_video_note или has_live_photo; has_media означает любой file-bearing тип из этого списка. reply_to_message_id выбирает ответы на конкретное сообщение, has_reply фильтрует, является ли само сообщение reply; он не означает, что на сообщение кто-то ответил. include_forwards добавляет все пересылки к обычным сообщениям, is_forwarded фильтрует любую пересылку, а is_automatic_forward — только автоматическую пересылку. В результатах is_forwarded=true означает, что автор строки не обязательно является автором исходного текста; forwarded_from показывает источник, если он известен. Не используй как число событий, уникальных авторов или вхождений внутри сообщения."
    )]
    async fn count_messages(
        &self,
        Parameters(input): Parameters<chat::CountMessagesInput>,
    ) -> Result<Json<Value>, rmcp::ErrorData> {
        chat::count_messages(&self.tools.api, input)
            .await
            .map(Json)
            .map_err(|e| e.to_error_data())
    }

    #[tool(
        name = "chat.count_word_occurrences",
        description = "Считает все вхождения точного слова или фразы (query обязателен), включая повторы внутри одного сообщения. Регистр игнорируется, границы слова учитываются; match_mode всегда whole_word. Все остальные фильтры совпадают с chat.count_messages. Возвращает count (вхождения), matching_messages (сообщения), unit=word_occurrences. Для вопроса «сколько раз сказал слово» используй этот инструмент после chat.search_messages с match_mode=whole_word и теми же фильтрами."
    )]
    async fn count_word_occurrences(
        &self,
        Parameters(input): Parameters<chat::CountMessagesInput>,
    ) -> Result<Json<Value>, rmcp::ErrorData> {
        chat::count_word_occurrences(&self.tools.api, input)
            .await
            .map(Json)
            .map_err(|e| e.to_error_data())
    }

    #[tool(
        name = "chat.search_messages_batch",
        description = "Выполняет до шести поисков сообщений публичного чата."
    )]
    async fn search_messages_batch(
        &self,
        Parameters(input): Parameters<chat::SearchMessagesBatchInput>,
    ) -> Result<Json<Value>, rmcp::ErrorData> {
        chat::search_messages_batch(&self.tools.api, input)
            .await
            .map(Json)
            .map_err(|e| e.to_error_data())
    }

    #[tool(
        name = "chat.get_recent_messages",
        description = "Возвращает последние сообщения публичного чата с typed-фильтрами. У успешно доставленных voice-сообщений поле transcription содержит cleaned-текст отдельно от исходного text, ограниченный 4096 символами с многоточием при усечении; полный текст доступен через voice.list_transcripts/db.read_text."
    )]
    async fn recent_messages(
        &self,
        Parameters(input): Parameters<chat::RecentMessagesInput>,
    ) -> Result<Json<Value>, rmcp::ErrorData> {
        chat::recent_messages(&self.tools.api, input)
            .await
            .map(Json)
            .map_err(|e| e.to_error_data())
    }

    #[tool(
        name = "chat.get_message",
        description = "Возвращает сообщение по его ID. Для опросов message.poll содержит снимок, время и ограничения видимости. Текущие счётчики открытого опроса неизвестны. Для RichMessage добавляет безопасную typed-проекцию дерева блоков; передавайте rich_message_offset и rich_message_limit для постраничного чтения (по умолчанию первые 20 блоков)."
    )]
    async fn get_message(
        &self,
        Parameters(input): Parameters<chat::GetMessageInput>,
    ) -> Result<Json<Value>, rmcp::ErrorData> {
        chat::get_message(&self.tools.api, input)
            .await
            .map(Json)
            .map_err(|e| e.to_error_data())
    }

    #[tool(
        name = "chat.get_message_context",
        description = "Возвращает сообщение и соседние сообщения публичного чата."
    )]
    async fn message_context(
        &self,
        Parameters(input): Parameters<chat::MessageContextInput>,
    ) -> Result<Json<Value>, rmcp::ErrorData> {
        chat::message_context(&self.tools.api, input)
            .await
            .map(Json)
            .map_err(|e| e.to_error_data())
    }

    #[tool(
        name = "chat.get_reply_thread",
        description = "Возвращает JSON-ветку сообщения: root_message_id и упорядоченный массив thread. Каждый message содержит user_id, via_bot_id, явное author_name, ссылку author_url, reply_to_message_id и message_url; для пересылок также is_forwarded и forwarded_from."
    )]
    async fn reply_thread(
        &self,
        Parameters(input): Parameters<chat::MessageIdInput>,
    ) -> Result<Json<Value>, rmcp::ErrorData> {
        chat::reply_thread(&self.tools.api, input)
            .await
            .map(Json)
            .map_err(|e| e.to_error_data())
    }

    #[tool(
        name = "chat.get_user_interactions",
        description = "Возвращает публичные взаимодействия двух разных участников."
    )]
    async fn user_interactions(
        &self,
        Parameters(input): Parameters<chat::UserInteractionsInput>,
    ) -> Result<Json<Value>, rmcp::ErrorData> {
        chat::user_interactions(&self.tools.api, input)
            .await
            .map(Json)
            .map_err(|e| e.to_error_data())
    }

    #[tool(
        name = "chat.get_user_profile",
        description = "Возвращает безопасную typed-проекцию публичного профиля участника."
    )]
    async fn user_profile(
        &self,
        Parameters(input): Parameters<chat::UserProfileInput>,
    ) -> Result<Json<Value>, rmcp::ErrorData> {
        chat::user_profile(&self.tools.api, input)
            .await
            .map(Json)
            .map_err(|e| e.to_error_data())
    }

    #[tool(
        name = "chat.resolve_user",
        description = "Находит участника публичного чата по ID, username или имени."
    )]
    async fn resolve_user(
        &self,
        Parameters(input): Parameters<semantic::ResolveUserInput>,
    ) -> Result<Json<Value>, rmcp::ErrorData> {
        semantic::resolve_user(&self.tools.api, input)
            .await
            .map(Json)
            .map_err(|e| e.to_error_data())
    }

    #[tool(
        name = "notes.list_chat",
        description = "Постранично возвращает активные общие заметки публичного чата. Передавайте next_cursor для продолжения; по умолчанию страница содержит 20 заметок, максимум 20."
    )]
    async fn list_chat_notes(
        &self,
        Parameters(input): Parameters<semantic::NotesListInput>,
    ) -> Result<Json<Value>, rmcp::ErrorData> {
        semantic::list_chat_notes(&self.tools.api, input)
            .await
            .map(Json)
            .map_err(|e| e.to_error_data())
    }

    #[tool(
        name = "notes.list_user",
        description = "Постранично возвращает активные заметки участника публичного чата. Передавайте next_cursor для продолжения; по умолчанию страница содержит 20 заметок, максимум 20."
    )]
    async fn list_user_notes(
        &self,
        Parameters(input): Parameters<semantic::UserNotesInput>,
    ) -> Result<Json<Value>, rmcp::ErrorData> {
        semantic::list_user_notes(&self.tools.api, input)
            .await
            .map(Json)
            .map_err(|e| e.to_error_data())
    }

    #[tool(
        name = "moderation.list_spammers",
        description = "Возвращает размеченных спамеров публичного чата."
    )]
    async fn list_spammers(
        &self,
        Parameters(_): Parameters<semantic::EmptyInput>,
    ) -> Result<Json<Value>, rmcp::ErrorData> {
        self.tools
            .call("moderation.list_spammers", &serde_json::json!({}))
            .await
            .map(Json)
            .map_err(|e| e.to_error_data())
    }

    #[tool(
        name = "ask.list_runs",
        description = "Возвращает последние публичные запуски /ask."
    )]
    async fn list_ask_runs(
        &self,
        Parameters(_): Parameters<semantic::EmptyInput>,
    ) -> Result<Json<Value>, rmcp::ErrorData> {
        self.tools
            .call("ask.list_runs", &serde_json::json!({}))
            .await
            .map(Json)
            .map_err(|e| e.to_error_data())
    }

    #[tool(
        name = "voice.list_transcripts",
        description = "Ищет расшифровки видимых сообщений публичного чата по подстроке raw_transcript или message_id. Pending/failed статусы возвращаются явно без transcript text; внутренние worker errors redacted. Удалённые, spam-hidden и сообщения без публичного отправителя исключены. limit/cursor листают выдачу; длинные поля целиком доступны через db.read_text."
    )]
    async fn list_voice_transcripts(
        &self,
        Parameters(input): Parameters<semantic::ContentListInput>,
    ) -> Result<Json<Value>, rmcp::ErrorData> {
        semantic::list_content(
            &self.tools.api,
            "voice_transcription_jobs",
            "raw_transcript",
            input,
        )
        .await
        .map(Json)
        .map_err(|e| e.to_error_data())
    }

    #[tool(
        name = "memory.list_notes",
        description = "Ищет публичные RAG-карточки постов по подстроке summary; limit/cursor позволяют листать выдачу. Это память публичных постов, не личных разговоров. Длинные поля доступны через db.read_text."
    )]
    async fn list_memory_notes(
        &self,
        Parameters(input): Parameters<semantic::ContentListInput>,
    ) -> Result<Json<Value>, rmcp::ErrorData> {
        semantic::list_content(&self.tools.api, "post_history_entries", "summary", input)
            .await
            .map(Json)
            .map_err(|e| e.to_error_data())
    }

    #[tool(
        name = "search.list_runs",
        description = "Возвращает публичные запуски поиска для комментариев."
    )]
    async fn list_search_runs(
        &self,
        Parameters(_): Parameters<semantic::EmptyInput>,
    ) -> Result<Json<Value>, rmcp::ErrorData> {
        self.tools
            .call("search.list_runs", &serde_json::json!({}))
            .await
            .map(Json)
            .map_err(|e| e.to_error_data())
    }

    #[tool(
        name = "llm.list_generations",
        description = "Возвращает публичные генерации комментариев."
    )]
    async fn list_generations(
        &self,
        Parameters(_): Parameters<semantic::EmptyInput>,
    ) -> Result<Json<Value>, rmcp::ErrorData> {
        self.tools
            .call("llm.list_generations", &serde_json::json!({}))
            .await
            .map(Json)
            .map_err(|e| e.to_error_data())
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::BTreeMap,
        io::{Read, Write},
        net::TcpListener,
        time::Duration,
    };

    use anyhow::{Context, ensure};
    use rmcp::{ServiceExt, model::CallToolRequestParams};
    use sqlx::postgres::PgPoolOptions;
    use teloxide::Bot;

    use super::*;
    use crate::features::chat_read_api::{
        catalog::{CatalogColumn, CatalogScope, CatalogTable, PublicCatalog},
        types::ChatReadScope,
    };

    fn server_with_catalog() -> ChatMcpServer {
        let catalog = PublicCatalog {
            version: 1,
            source_schema: "public".into(),
            public_schema: "mcp_public".into(),
            scope: CatalogScope {
                instance_id: Some("nedonews".into()),
                discussion_chat_id: -1001932061163,
                source_channel_id: Some(-1001575496091),
            },
            runtime_scope: Some(
                ChatReadScope::new("nedonews", -1001932061163, Some(-1001575496091)).unwrap(),
            ),
            tables: BTreeMap::from([(
                "telegram_messages".into(),
                CatalogTable {
                    description: "Public chat messages".into(),
                    primary_key: vec!["chat_id".into(), "message_id".into()],
                    approximate_rows: Some(1),
                    columns: BTreeMap::from([(
                        "message_id".into(),
                        CatalogColumn {
                            pg_type: "integer".into(),
                            nullable: false,
                        },
                    )]),
                },
            )]),
        };
        let pool = PgPoolOptions::new()
            .connect_lazy("postgres://unused:unused@localhost/unused")
            .unwrap();
        let api = ChatReadApi::new(
            pool,
            ChatReadScope {
                instance_id: "nedonews".into(),
                discussion_chat_id: -1001932061163,
                source_channel_id: Some(-1001575496091),
            },
            catalog,
        )
        .unwrap();
        ChatMcpServer::new(Arc::new(api))
    }

    #[cfg(feature = "search-turso")]
    #[ignore = "requires migrated and scoped disposable loopback PG database anatase_shadow_probe"]
    #[tokio::test]
    async fn scoped_turso_comparison_preserves_pg_response_through_rmcp() -> anyhow::Result<()> {
        use crate::features::search_turso::{
            IndexDoc, TursoSearchReadModel,
            readiness::{ReadyEntry, ShadowPin},
        };
        let database_url = std::env::var("ANATASE_TEST_SHADOW_PG_URL")?;
        let parsed = url::Url::parse(&database_url)?;
        ensure!(
            parsed.scheme() == "postgres"
                && parsed.host_str() == Some("127.0.0.1")
                && parsed.path() == "/anatase_shadow_probe"
                && parsed.port().is_some()
                && parsed.query().is_none(),
            "test requires isolated loopback fixture database"
        );
        let pool = PgPoolOptions::new()
            .max_connections(6)
            .connect(&database_url)
            .await?;
        const CHAT: i64 = -1001932061163;
        const FOREIGN: i64 = -1001999999999;
        let scope = ChatReadScope::new("nedonews", CHAT, Some(-1001575496091))?;
        let catalog_path =
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("config/mcp_db_manifest.toml");
        let catalog =
            || PublicCatalog::load(catalog_path.to_str().context("manifest path")?, &scope);
        let marker = format!("pivots{}", uuid::Uuid::new_v4().simple());
        let body = format!("машины {marker}");
        // Fixed-width date is supported by both backends. IDs are private
        // synthetic rows; choose unique nonnegative fixture keys.
        let id = (uuid::Uuid::new_v4().as_u128() % (i32::MAX as u128 - 20) + 1) as i32;
        for (chat, mid) in [(CHAT, id), (CHAT, id + 1), (FOREIGN, id + 2)] {
            sqlx::query("insert into telegram_messages (chat_id,message_id,user_id,text,created_at) values ($1,$2,424242,$3,'2026-03-01T00:00:00Z'::timestamptz)").bind(chat).bind(mid).bind(&body).execute(&pool).await?;
        }
        let phrase_rows = [
            (id + 4, format!("{marker} ОЛЯ, что ты сделала!")),
            (id + 5, format!("{marker} оля что ты сделала")),
            (id + 6, format!("пре{marker} оля, что ты сделала")),
            (id + 7, format!("{marker} оля, что ты сделала_")),
            (id + 8, format!("{marker} оля, ты что сделала")),
            (id + 9, format!("{marker} ЁЛКА")),
            (id + 10, format!("{marker} елка")),
        ];
        for (mid, text) in &phrase_rows {
            sqlx::query("insert into telegram_messages (chat_id,message_id,user_id,text,created_at) values ($1,$2,424242,$3,'2026-03-01T00:00:00Z'::timestamptz)").bind(CHAT).bind(mid).bind(text).execute(&pool).await?;
        }
        let run = async {
            let tmp = tempfile::tempdir()?;
            let index = tmp.path().join("shadow.db");
            let pin = ShadowPin { instance_id:"nedonews".into(), scope_chat_id:CHAT, snapshot_id:"d".repeat(64), capture_seq:123,public_metadata:false,gemma2_model:None,pg_lexical_profile:None };
            let shadow = TursoSearchReadModel::open(index.to_str().unwrap(), CHAT).await?;
            // Deliberate drift: PG has id/id+1; the shadow has id/id+3.
            let docs = [id,id+3].map(|message_id| IndexDoc { chat_id:CHAT,message_id,user_id:Some(424242),author_name:"fixture".into(),text:body.clone(),created_at:"2026-03-01T00:00:00.000000000Z".into(),reply_to_message_id:None,source_seq:123,embedding:Vec::new(),deleted:false,spam_marked:false,forwarded:false });
            shadow.index_batch(&docs, 2).await?;
            let phrase_docs=phrase_rows.iter().map(|(message_id,text)| IndexDoc {chat_id:CHAT,message_id:*message_id,user_id:Some(424242),author_name:"fixture".into(),text:text.clone(),created_at:"2026-03-01T00:00:00.000000000Z".into(),reply_to_message_id:None,source_seq:123,embedding:Vec::new(),deleted:false,spam_marked:false,forwarded:false}).collect::<Vec<_>>();
            shadow.index_batch(&phrase_docs,100).await?;
            drop(shadow);
            let db = turso::Builder::new_local(index.to_str().unwrap()).experimental_index_method(true).build().await?;
            let conn = db.connect()?;
            conn.execute("INSERT INTO meta(key,value) VALUES ('offline_snapshot_id',?1),('offline_capture_seq','123'),('offline_instance_id','nedonews'),('offline_scope_id',?2)",(pin.snapshot_id.as_str(),CHAT.to_string())).await?;
            drop(conn);drop(db);
            let manifest=tmp.path().join("ready.json");
            std::fs::write(&manifest,serde_json::to_vec(&vec![ReadyEntry { pin,index_file:index }])?)?;
            let query = serde_json::json!({"query":format!("машина {marker}"),"match_mode":"full_text","sort":"oldest","limit":5});
            // Independently compare actual PG result and native shadow page
            // (transport assertions below additionally verify authoritative output).
            use crate::features::chat_read_api::types::{MessageMatch,MessageSort,MessageSearchRequest};
            let request=MessageSearchRequest {
                query:format!("машина {marker}"), user_id:None,date_from:None,date_to:None,reply_to_message_id:None,is_automatic_forward:None,is_forwarded:None,has_reply:None,has_links:None,has_media:None,has_photo:None,has_video:None,has_document:None,has_audio:None,has_voice:None,has_sticker:None,has_animation:None,has_video_note:None,has_live_photo:None,match_mode:MessageMatch::FullText,sort:MessageSort::Oldest,limit:5,offset:0,include_forwards:false,
            };
            let baseline=ChatReadApi::new(pool.clone(),scope.clone(),catalog()?)?;
            baseline.validate().await?;
            let primary=baseline.search_messages(&request).await?;
            let readonly=crate::features::search_turso::readiness::open_manifest(&manifest,"nedonews",CHAT).await?;
            let metric=crate::features::search_turso::compare::compare(&readonly,&request,&primary).await?.context("comparison unavailable")?;
            assert_eq!((metric.primary_count,metric.shadow_count,metric.matching_ids),(2,2,1));
            assert!(!metric.same_order);
            let cases=[
                (MessageMatch::Literal,format!("{marker} оля, что ты сделала"),vec![id+7,id+6,id+4]),
                (MessageMatch::WholeWord,format!("{marker} оля, что ты сделала"),vec![id+4]),
                (MessageMatch::WholeWord,format!("{marker} ёлка"),vec![id+9]),
                (MessageMatch::Literal,format!("{marker} ёлка"),vec![id+9]),
            ];
            for (mode,query,expected) in &cases {
                let mut exact=request.clone();exact.match_mode=mode.clone();exact.query=query.clone();
                let pg=baseline.search_messages(&exact).await?;
                assert_eq!(pg.messages.iter().map(|message|message.message_id).collect::<Vec<_>>(),*expected,"PG exact matcher fixture");
                let comparison=crate::features::search_turso::compare::compare(&readonly,&exact,&pg).await?.context("exact comparison unavailable")?;
                assert_eq!((comparison.primary_count,comparison.shadow_count,comparison.matching_ids),(expected.len() as i64,expected.len() as i64,expected.len()));
                assert!(comparison.same_order && comparison.same_pagination);
            }
            drop(readonly);drop(baseline);
            let mut replies = Vec::new();
            for staged in [false,true] {
                let api=ChatReadApi::new(pool.clone(),scope.clone(),catalog()?)?;
                api.validate().await?;
                let api=if staged { api.with_turso_comparison(&manifest).await? } else { api };
                let server=ChatMcpServer::new(Arc::new(api));
                let (server_io,client_io)=tokio::io::duplex(64*1024);
                let server_task=tokio::spawn(async move { server.serve(server_io).await?.waiting().await?; anyhow::Ok(()) });
                let mut client=().serve(client_io).await?;
                let result=client.call_tool(CallToolRequestParams::new("chat.search_messages").with_arguments(query.as_object().unwrap().clone())).await?;
                ensure!(!result.is_error.unwrap_or(false),"synthetic search failed");
                replies.push(result.structured_content.context("structured search response")?);
                for (mode,query,expected) in &cases {
                    let input=serde_json::json!({"query":query,"match_mode":mode,"sort":"oldest","limit":5});
                    let actual=client.call_tool(CallToolRequestParams::new("chat.search_messages").with_arguments(input.as_object().unwrap().clone())).await?;
                    ensure!(!actual.is_error.unwrap_or(false),"synthetic exact search failed");
                    let actual=actual.structured_content.context("structured exact response")?;
                    assert_eq!(actual["total_count"],expected.len());
                    let ids=actual["messages"].as_array().context("exact messages array")?.iter().map(|message|message["message_id"].as_i64().unwrap() as i32).collect::<Vec<_>>();
                    assert_eq!(ids,*expected);
                }
                // Unsupported filter explicitly fails only when staging
                // comparison is enabled, proving the real request traversed it.
                let mut unsupported=query.clone();
                unsupported["has_photo"]=serde_json::json!(false);
                let unsupported_result=client.call_tool(CallToolRequestParams::new("chat.search_messages").with_arguments(unsupported.as_object().unwrap().clone())).await;
                let failed=match unsupported_result { Ok(value)=>value.is_error.unwrap_or(false), Err(_)=>true };
                assert_eq!(failed,staged);
                client.close().await?;
                server_task.await??;
            }
            assert_eq!(replies[0],replies[1],"staging drift changed authoritative PG transport response");
            assert_eq!(replies[0]["total_count"],2);
            let seen = replies[0]["messages"].as_array().context("messages array")?.iter().map(|message| message["message_id"].as_i64().unwrap() as i32).collect::<std::collections::BTreeSet<_>>();
            assert_eq!(seen,std::collections::BTreeSet::from([id,id+1]));
            anyhow::Ok(())
        }.await;
        let seeded_ids = [id, id + 1, id + 2]
            .into_iter()
            .chain(phrase_rows.iter().map(|(id, _)| *id))
            .collect::<Vec<_>>();
        sqlx::query("delete from telegram_messages where chat_id = any($1) and message_id = any($2) and position($3 in text) > 0").bind(vec![CHAT,FOREIGN]).bind(seeded_ids).bind(&marker).execute(&pool).await?;
        run
    }

    #[cfg(feature = "search-turso")]
    #[ignore = "requires migrated disposable loopback PG and exact local migration CLI"]
    #[tokio::test]
    async fn public_metadata_a_to_c_filters_match_pg_through_rmcp() -> anyhow::Result<()> {
        public_metadata_a_to_c_fixture(false).await
    }

    #[cfg(feature = "search-turso")]
    #[ignore = "requires production-compatible migrated disposable PG16 and exact local migration CLI"]
    #[tokio::test]
    async fn verified_pg16_public_locale_a_to_c_matches_directional_rmcp() -> anyhow::Result<()> {
        public_metadata_a_to_c_fixture(true).await
    }

    #[cfg(feature = "search-turso")]
    async fn public_metadata_a_to_c_fixture(require_verified_locale: bool) -> anyhow::Result<()> {
        use crate::features::{
            chat_read_api::types::{MessageMatch, MessageSearchRequest, MessageSort},
            search_turso::{
                compare,
                readiness::{self, ShadowPin, Source},
            },
        };
        let database_url = std::env::var("ANATASE_TEST_SHADOW_PG_URL")?;
        let parsed = url::Url::parse(&database_url)?;
        ensure!(
            parsed.scheme() == "postgres"
                && parsed.host_str() == Some("127.0.0.1")
                && parsed.path() == "/anatase_shadow_probe"
                && parsed.port().is_some()
                && parsed.query().is_none(),
            "isolated synthetic fixture required"
        );
        let migration_bin = std::env::var("ANATASE_TEST_MIGRATION_BIN")?;
        let pool = PgPoolOptions::new()
            .max_connections(6)
            .connect(&database_url)
            .await?;
        let pg_lexical_profile = if require_verified_locale {
            let observed =
                crate::features::lexical_profile::probe_synthetic_pg_profile(&pool, true).await?;
            Some(readiness::PgSearchLexicalPin::from_synthetic_observation(
                &observed,
            )?)
        } else {
            None
        };
        const CHAT: i64 = -1001932061163;
        const FOREIGN: i64 = -1001999999999;
        let id = (uuid::Uuid::new_v4().as_u128() % (i32::MAX as u128 - 40) + 1) as i32;
        let user = i64::from(id) + 4_294_967_296;
        let marker = format!("metadata{}", uuid::Uuid::new_v4().simple());
        let body = format!("{marker} метка");
        let locale_cases = [
            ("ΟΣ", "ος", false, true, false),
            ("ος", "ΟΣ", false, false, false),
            ("i", "İ", true, true, false),
            ("İ", "i", true, false, false),
            ("ǅ", "ǅ", true, false, false),
            ("word²", "word", true, true, false),
            ("word٣", "word", true, false, false),
            // Preserve a preceding word boundary candidate (not adjacent
            // prefix marker to query). A suffix marker keeps this synthetic
            // substring isolated without changing the boundary under test.
            ("a_word", "word", true, false, true),
        ];
        let locale_marker = format!("lexical{}", uuid::Uuid::new_v4().simple());
        let locale_phrase = |i: usize, value: &str, suffix: bool| {
            if suffix {
                format!("{value} {locale_marker}{i}")
            } else {
                format!("{locale_marker}{i} {value}")
            }
        };
        sqlx::query("insert into telegram_user_profiles(telegram_user_id,first_name,username) values($1,'Синтетический','fixture_meta')").bind(user).execute(&pool).await?;
        let run=async {
            for (chat,mid,uid,text,forwarded,automatic,photo,voice,links,raw) in [
                (CHAT,id,Some(user),Some(body.clone()),false,false,true,false,true,serde_json::json!({"private_key":"SECRET_RAW_SENTINEL"})),
                (CHAT,id+1,Some(user),None,false,false,false,true,false,serde_json::json!({"private_key":"SECRET_RAW_SENTINEL"})),
                (CHAT,id+2,Some(user),Some(body.clone()),true,false,false,false,false,serde_json::json!({"forward_origin":{"sender_user":{"username":"forward_fixture","extra":"SECRET_RAW_SENTINEL"}}})),
                (CHAT,id+3,None,Some(body.clone()),false,true,false,false,false,serde_json::json!({"forward_origin":{"chat":{"title":"Synthetic Channel"}}})),
                (CHAT,id+4,Some(user),Some(format!("{body} SECRET_HIDDEN_SENTINEL")),false,false,false,true,false,serde_json::json!({})),
                (CHAT,id+5,Some(user),Some(format!("{body} SECRET_HIDDEN_SENTINEL")),false,false,false,false,false,serde_json::json!({})),
                (CHAT,id+6,Some(user),None,false,false,false,true,false,serde_json::json!({})),
                (CHAT,id+7,Some(user),Some(body.clone()),false,false,false,false,false,serde_json::json!({"video_note":{},"live_photo":"malformed"})),
                (FOREIGN,id+8,Some(user),Some(format!("{body} SECRET_FOREIGN_SENTINEL")),false,false,true,false,false,serde_json::json!({})),
                (CHAT,id+9,Some(user),Some("synthetic semantic-only".into()),false,false,false,false,false,serde_json::json!({})),
                (CHAT,id+10,Some(user),Some("synthetic weak-only".into()),false,false,false,false,false,serde_json::json!({})),
                (CHAT,id+11,Some(user),Some("synthetic near-threshold-only".into()),false,false,false,false,false,serde_json::json!({})),
            ] {
                let deleted=(mid==id+4).then_some("2026-03-02T00:00:00Z");
                let spam=(mid==id+5).then_some("2026-03-02T00:00:00Z");
                let date=if mid==id+1 {"2026-03-02T00:00:00Z"}else{"2026-03-01T00:00:00Z"};
                sqlx::query("insert into telegram_messages(chat_id,message_id,user_id,text,created_at,is_forwarded,is_automatic_forward,has_photo,has_voice,has_links,raw_json,deleted_by_bot_at,spam_marked_at,via_bot_id) values($1,$2,$3,$4,$5::text::timestamptz,$6,$7,$8,$9,$10,$11,$12::text::timestamptz,$13::text::timestamptz,$14)").bind(chat).bind(mid).bind(uid).bind(&text).bind(date).bind(forwarded).bind(automatic).bind(photo).bind(voice).bind(links).bind(raw).bind(deleted).bind(spam).bind((mid==id).then_some(77i64)).execute(&pool).await?;
            }
            for (mid,status,cleaned) in [(id+1,"sent",body.clone()),(id+4,"sent","SECRET_HIDDEN_SENTINEL".into()),(id+6,"pending",format!("{body} SECRET_PENDING_SENTINEL"))] {
                sqlx::query("insert into voice_transcription_jobs(chat_id,message_id,user_id,file_id,media_kind,status,raw_transcript,cleaned_text) values($1,$2,$3,'SECRET_FILE_SENTINEL','voice',$4,'SECRET_RAW_ASR_SENTINEL',$5)").bind(CHAT).bind(mid).bind(user).bind(status).bind(cleaned).execute(&pool).await?;
            }
            if require_verified_locale {
                for (i,(text,_,_,_,suffix)) in locale_cases.iter().enumerate(){
                    let mid=id+12+i as i32;let content=locale_phrase(i,text,*suffix);
                    for chat in [CHAT,FOREIGN] {sqlx::query("insert into telegram_messages(chat_id,message_id,user_id,text,created_at) values($1,$2,$3,$4,'2026-03-01T00:00:00Z'::timestamptz)").bind(chat).bind(mid).bind(user).bind(&content).execute(&pool).await?;}
                }
            }
            // Ready embeddings are deterministic synthetic f32s, never
            // downloaded or computed by a provider. The voice-only/hidden/
            // foreign vectors deliberately have high similarity and must not
            // leak into the semantic candidate set.
            let model_pin=crate::features::memory::embedding::EMBEDDINGGEMMA2_MODEL_ID;
            for (chat,mid,x) in [(CHAT,id,0.8f32),(CHAT,id+1,1.0),(CHAT,id+2,0.95),(CHAT,id+3,0.85),(CHAT,id+4,1.0),(CHAT,id+5,1.0),(CHAT,id+6,1.0),(CHAT,id+7,0.7),(FOREIGN,id+8,1.0),(CHAT,id+9,0.99),(CHAT,id+10,0.59),(CHAT,id+11,0.61)] {
                let mut vector=vec![0.0f32;512];vector[0]=x;vector[1]=(1.0-x*x).sqrt();
                let literal=crate::features::memory::embedding::pgvector_literal_for_dimensions(&vector,512)?;
                sqlx::query("insert into telegram_message_embeddings_gemma2(chat_id,message_id,embedding,embedding_model,status) values($1,$2,$3::vector,$4,'ready')").bind(chat).bind(mid).bind(literal).bind(model_pin).execute(&pool).await?;
            }
            let mut basis=vec![0.0f32;512];basis[0]=1.0;
            let prepared=crate::features::chat_read_api::service::PreparedSemantic::new(model_pin.into(),basis)?;
            let tmp=tempfile::tempdir()?;
            let snapshot_path=tmp.path().join("snapshot.jsonl");let shadow=tmp.path().join("shadow.db");
            let a=|args:&[&str]| -> anyhow::Result<String> {
                let output=std::process::Command::new(&migration_bin).env_clear().env("DATABASE_URL",&database_url).args(args).output()?;
                ensure!(output.status.success(),"synthetic metadata migration {} failed: {}",args[0],String::from_utf8_lossy(&output.stderr));
                Ok(String::from_utf8(output.stdout)?)
            };
            let tables=["--table","telegram_user_profiles","--table","telegram_messages","--table","voice_transcription_jobs","--table","telegram_message_embeddings_gemma2"];
            a(&[&["install-capture"][..],&tables].concat())?;
            let receipt=a(&[&["export","--out",snapshot_path.to_str().context("snapshot path")?][..],&tables].concat())?;
            let snapshot_id=receipt.split_whitespace().find_map(|s|s.strip_prefix("id=")).context("snapshot identity")?.to_owned();
            let capture_seq=receipt.split_whitespace().find_map(|s|s.strip_prefix("watermark=")).context("snapshot watermark")?.parse::<i64>()?;
            let target=["--snapshot",snapshot_path.to_str().unwrap(),"--turso-path",shadow.to_str().unwrap()];
            a(&[&["import"][..],&target].concat())?;
            ensure!(a(&[&["audit"][..],&target].concat())?.contains("audit ok=true"),"metadata source audit failed");
            let out=tmp.path().join("generation");std::fs::create_dir(&out)?;
            let entries=readiness::prepare(vec![Source { pin:ShadowPin{instance_id:"nedonews".into(),scope_chat_id:CHAT,snapshot_id,capture_seq,public_metadata:true,gemma2_model:Some(model_pin.into()),pg_lexical_profile:pg_lexical_profile.clone()},audited_file:shadow,output_parent:out }]).await?;
            let manifest=tmp.path().join("ready.json");std::fs::write(&manifest,serde_json::to_vec(&entries)?)?;
            let read=readiness::open_manifest(&manifest,"nedonews",CHAT).await?;
            assert_eq!(read.exact_locale_verified(),require_verified_locale);
            // Reuse existing public catalog and API with the real migrated PG.
            let scope=ChatReadScope::new("nedonews",CHAT,Some(-1001575496091))?;
            let catalog_path=std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("config/mcp_db_manifest.toml");
            let catalog=||PublicCatalog::load(catalog_path.to_str().context("manifest path")?,&scope);
            let baseline=ChatReadApi::new(pool.clone(),scope.clone(),catalog()?)?;
            baseline.validate().await?;
            let api=ChatReadApi::new(pool.clone(),scope.clone(),catalog()?)?;api.validate().await?;
            let server=ChatMcpServer::new(Arc::new(api.with_turso_comparison(&manifest).await?.with_test_prepared_semantic(prepared.clone())));
            let (server_io,client_io)=tokio::io::duplex(64*1024);
            let server_task=tokio::spawn(async move {server.serve(server_io).await?.waiting().await?;anyhow::Ok(())});
            let mut client=().serve(client_io).await?;
            let request=MessageSearchRequest {query:marker.clone(),user_id:None,date_from:None,date_to:None,reply_to_message_id:None,is_automatic_forward:None,is_forwarded:None,has_reply:None,has_links:None,has_media:None,has_photo:None,has_video:None,has_document:None,has_audio:None,has_voice:None,has_sticker:None,has_animation:None,has_video_note:None,has_live_photo:None,match_mode:MessageMatch::Literal,sort:MessageSort::Oldest,limit:10,offset:0,include_forwards:false};
            for (input,expected) in [
                (serde_json::json!({}),vec![id+7,id,id+1]),
                (serde_json::json!({"has_photo":true,"has_links":true}),vec![id]),
                (serde_json::json!({"has_voice":true,"date_from":"2026-03-02T00:00:00Z"}),vec![id+1]),
                (serde_json::json!({"include_forwards":true,"is_forwarded":true}),vec![id+2]),
                (serde_json::json!({"include_forwards":true,"is_automatic_forward":true}),vec![id+3]),
                (serde_json::json!({"has_video_note":true,"has_live_photo":false,"has_media":true}),vec![id+7]),
                (serde_json::json!({"has_media":false}),vec![]),
            ] {
                let mut req=request.clone();req.has_photo=input["has_photo"].as_bool();req.has_links=input["has_links"].as_bool();req.has_media=input["has_media"].as_bool();req.has_voice=input["has_voice"].as_bool();req.has_video_note=input["has_video_note"].as_bool();req.has_live_photo=input["has_live_photo"].as_bool();req.include_forwards=input["include_forwards"].as_bool().unwrap_or(false);req.is_forwarded=input["is_forwarded"].as_bool();req.is_automatic_forward=input["is_automatic_forward"].as_bool();req.date_from=input["date_from"].as_str().map(chrono::DateTime::parse_from_rfc3339).transpose()?.map(|date|date.with_timezone(&chrono::Utc));
                let pg=baseline.search_messages(&req).await?;
                assert_eq!(pg.messages.iter().map(|message|message.message_id).collect::<Vec<_>>(),expected,"PG public fixture");
                let shadow=read.search_messages(&req,None).await?;
                assert_eq!(shadow,pg,"reviewed metadata DTO parity");
                let metric=compare::compare(&read,&req,&pg).await?.context("comparison unavailable")?;
                assert_eq!(metric.matching_ids,expected.len());assert!(metric.same_order&&metric.same_pagination);
                let mut input=input.as_object().unwrap().clone();input.insert("query".into(),serde_json::json!(marker));input.insert("match_mode".into(),serde_json::json!("literal"));input.insert("sort".into(),serde_json::json!("oldest"));input.insert("limit".into(),serde_json::json!(10));
                let reply=client.call_tool(CallToolRequestParams::new("chat.search_messages").with_arguments(input)).await?;
                ensure!(!reply.is_error.unwrap_or(false),"staged synthetic metadata RMCP failed");
                assert_eq!(reply.structured_content.context("structured metadata response")?,serde_json::to_value(&pg)?);
            }
            if require_verified_locale {
                for (i,(text,query,literal,whole,suffix)) in locale_cases.iter().enumerate(){
                    for (mode,found) in [(MessageMatch::Literal,*literal),(MessageMatch::WholeWord,*whole)] {
                        let mut req=request.clone();req.query=locale_phrase(i,query,*suffix);req.match_mode=mode.clone();
                        let pg=baseline.search_messages(&req).await?;
                        let expected=if found{vec![id+12+i as i32]}else{vec![]};
                        assert_eq!(pg.messages.iter().map(|message|message.message_id).collect::<Vec<_>>(),expected,"PG directional scoped fixture {i} {text:?}/{query:?} {}",mode.as_str());
                        let actual=read.search_messages(&req,None).await?;assert_eq!(actual,pg,"pinned locale exact DTO parity");
                        let metric=compare::compare(&read,&req,&pg).await?.context("comparison unavailable")?;assert_eq!(metric.exact_locale_verified,Some(true));assert!(metric.same_order&&metric.same_pagination);
                        let input=serde_json::json!({"query":req.query,"match_mode":mode.as_str(),"sort":"oldest","limit":10});
                        let reply=client.call_tool(CallToolRequestParams::new("chat.search_messages").with_arguments(input.as_object().unwrap().clone())).await?;
                        ensure!(!reply.is_error.unwrap_or(false),"pinned directional synthetic RMCP failed");assert_eq!(reply.structured_content.context("structured directional response")?,serde_json::to_value(&pg)?);
                    }
                }
            }
            // Compare actual PG semantic CTE results against native Turso
            // candidates using the *same* exact query vector. Deliberate
            // semantic-only row means native lexical ranking alone is not
            // equivalent to the PG hybrid result; report that difference.
            for (include,photo,voice,expected) in [
                (false,None,None,vec![id+9,id,id+7,id+11]),
                (true,None,None,vec![id+9,id+2,id+3,id,id+7,id+11]),
                (false,Some(true),None,vec![id]),
                (false,None,Some(true),vec![]),
            ] {
                let mut hybrid=request.clone();hybrid.match_mode=MessageMatch::Hybrid;hybrid.include_forwards=include;hybrid.has_photo=photo;hybrid.has_voice=voice;
                let result=crate::features::chat_read_api::service::search_messages_prepared(&pool,CHAT,&hybrid,Some(prepared.clone()),true).await?;
                let unobserved=crate::features::chat_read_api::service::search_messages_prepared(&pool,CHAT,&hybrid,Some(prepared.clone()),false).await?;
                assert_eq!(unobserved.page,result.page,"observing PG candidates must not change its result");assert!(unobserved.semantic.is_none());
                let trace=result.semantic.as_ref().context("missing actual PG semantic trace")?;
                assert_eq!(trace.candidates.iter().map(|candidate|candidate.message_id).collect::<Vec<_>>(),expected,"PG semantic candidates");
                let metric=compare::compare_hybrid(&read,&hybrid,&result.page,trace).await?;
                assert_eq!(metric.pg_vector_candidates,expected.len());assert_eq!(metric.turso_vector_candidates,expected.len());assert_eq!(metric.overlapping_candidates,expected.len());
                assert!(metric.same_candidate_order);if !expected.is_empty(){assert_eq!(metric.recall_against_pg,Some(1.0));assert!(metric.max_score_delta.unwrap()<2e-6);}else{assert_eq!(metric.recall_against_pg,None);}
                if !include && photo.is_none() && voice.is_none(){assert_eq!(metric.pg_hybrid_page_len,5);assert_eq!(metric.pg_hybrid_vs_native_lexical_overlap,3);eprintln!("semantic-only fixture: PG hybrid page=5, native lexical overlap=3, semantic candidate recall=1.0");}
                let input=serde_json::json!({"query":marker,"match_mode":"hybrid","sort":"oldest","limit":10,"include_forwards":include,"has_photo":photo,"has_voice":voice});
                let reply=client.call_tool(CallToolRequestParams::new("chat.search_messages").with_arguments(input.as_object().unwrap().clone())).await?;
                ensure!(!reply.is_error.unwrap_or(false),"staged synthetic hybrid comparison failed");
                assert_eq!(reply.structured_content.context("structured hybrid response")?,serde_json::to_value(&result.page)?);
            }
            client.close().await?;server_task.await??;
            // Scan only the generated safe projection, never raw source rows.
            let db=turso::Builder::new_local(entries[0].index_file.to_str().unwrap()).read_only(true).experimental_index_method(true).build().await?;
            let conn=db.connect()?;
            let mut rows=conn.query("SELECT text FROM docs UNION ALL SELECT public_facts FROM docs",()).await?;
            while let Some(row)=rows.next().await? {assert!(!row.get::<String>(0)?.contains("SECRET_"),"private field copied into public index");}
            anyhow::Ok(())
        }.await;
        let last_id = if require_verified_locale {
            id + 11 + locale_cases.len() as i32
        } else {
            id + 11
        };
        let mids = (id..=last_id).collect::<Vec<_>>();
        sqlx::query("delete from voice_transcription_jobs where chat_id=$1 and message_id=any($2)")
            .bind(CHAT)
            .bind(&mids)
            .execute(&pool)
            .await?;
        sqlx::query("delete from telegram_messages where chat_id=any($1) and message_id=any($2)")
            .bind(vec![CHAT, FOREIGN])
            .bind(&mids)
            .execute(&pool)
            .await?;
        sqlx::query("delete from telegram_user_profiles where telegram_user_id=$1")
            .bind(user)
            .execute(&pool)
            .await?;
        run
    }

    #[tokio::test]
    async fn catalog_tool_call_succeeds_without_a_database_connection() {
        let server = server_with_catalog();
        let Json(result) = server.list_tables(Parameters(catalog::ListTablesInput {}));
        assert_eq!(result.tables[0]["name"], "telegram_messages");
    }

    #[tokio::test]
    async fn catalog_tool_call_returns_invalid_params_for_unknown_table() {
        let server = server_with_catalog();
        let result = server.describe_table(Parameters(catalog::DescribeTableInput {
            table: "not_reviewed".into(),
        }));
        assert!(matches!(result, Err(error) if error.message == "unknown table"));
    }

    #[ignore = "requires a migrated disposable PostgreSQL database"]
    #[tokio::test]
    async fn get_media_tool_keeps_hidden_and_foreign_files_out_of_mcp() -> anyhow::Result<()> {
        let database_url = std::env::var("TEST_DATABASE_URL")
            .context("TEST_DATABASE_URL must point to the disposable local test database")?;
        let pool = PgPoolOptions::new()
            .max_connections(4)
            .connect(&database_url)
            .await?;
        let public_chat = -1001932061163_i64;
        let foreign_chat = -1001999999999_i64;
        let fixture_id = || (uuid::Uuid::new_v4().as_u128() % (i32::MAX as u128 - 1) + 1) as i32;
        let visible_id = fixture_id();
        let hidden_id = fixture_id();
        let foreign_id = fixture_id();
        let visible_file_id = format!("mcp-visible-{}", uuid::Uuid::new_v4().simple());
        let hidden_file_id = format!("mcp-hidden-{}", uuid::Uuid::new_v4().simple());
        let foreign_file_id = format!("mcp-foreign-{}", uuid::Uuid::new_v4().simple());
        const ALBUM_PHOTO_COUNT: usize = 2048;
        let album_group_id = format!("mcp-unbounded-album-{}", uuid::Uuid::new_v4().simple());
        let mut album_message_ids = (0..ALBUM_PHOTO_COUNT)
            .map(|_| fixture_id())
            .collect::<Vec<_>>();
        album_message_ids.sort_unstable();
        let expected_bot_requests = 2 + ALBUM_PHOTO_COUNT * 2;

        let scenario = tokio::time::timeout(Duration::from_secs(300), async {
            sqlx::query(
                "insert into telegram_messages (chat_id, message_id, user_id, has_photo, raw_json) values ($1, $2, 424242, true, jsonb_build_object('photo', jsonb_build_array(jsonb_build_object('file_id', $3, 'file_size', 5))))",
            )
            .bind(public_chat)
            .bind(visible_id)
            .bind(&visible_file_id)
            .execute(&pool)
            .await?;
            sqlx::query(
                "insert into telegram_messages (chat_id, message_id, sender_chat_id, has_photo, raw_json) select $1, album.message_id, $1, true, jsonb_build_object('media_group_id', $3, 'photo', jsonb_build_array(jsonb_build_object('file_id', 'album-photo-file', 'file_size', 5))) from unnest($2::integer[]) as album(message_id)",
            )
            .bind(public_chat)
            .bind(&album_message_ids)
            .bind(&album_group_id)
            .execute(&pool)
            .await?;
            sqlx::query(
                "insert into telegram_messages (chat_id, message_id, has_photo, spam_marked_at, raw_json) values ($1, $2, true, now(), jsonb_build_object('photo', jsonb_build_array(jsonb_build_object('file_id', $3, 'file_size', 5))))",
            )
            .bind(public_chat)
            .bind(hidden_id)
            .bind(&hidden_file_id)
            .execute(&pool)
            .await?;
            sqlx::query(
                "insert into telegram_messages (chat_id, message_id, has_photo, raw_json) values ($1, $2, true, jsonb_build_object('photo', jsonb_build_array(jsonb_build_object('file_id', $3, 'file_size', 5))))",
            )
            .bind(foreign_chat)
            .bind(foreign_id)
            .bind(&foreign_file_id)
            .execute(&pool)
            .await?;

            let scope = ChatReadScope::new("nedonews", public_chat, Some(-1001575496091))?;
            let manifest_path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("config/mcp_db_manifest.toml");
            let catalog = PublicCatalog::load(
                manifest_path
                    .to_str()
                    .context("manifest path must be UTF-8")?,
                &scope,
            )?;
            let api = Arc::new(ChatReadApi::new(pool.clone(), scope, catalog)?);

            let listener = TcpListener::bind("127.0.0.1:0")?;
            listener.set_nonblocking(true)?;
            let address = listener.local_addr()?;
            let fake_bot_api = std::thread::spawn(move || -> std::io::Result<usize> {
                let mut request_count = 0;
                for _ in 0..expected_bot_requests {
                    let deadline = std::time::Instant::now() + Duration::from_secs(300);
                    let mut stream = loop {
                        match listener.accept() {
                            Ok((stream, _)) => break stream,
                            Err(error)
                                if error.kind() == std::io::ErrorKind::WouldBlock
                                    && std::time::Instant::now() < deadline =>
                            {
                                std::thread::sleep(Duration::from_millis(5));
                            }
                            Err(error) => return Err(error),
                        }
                    };
                    let mut request = Vec::with_capacity(1024);
                    let mut chunk = [0_u8; 512];
                    while !request.windows(4).any(|window| window == b"\r\n\r\n") {
                        let read = stream.read(&mut chunk)?;
                        if read == 0 {
                            break;
                        }
                        request.extend_from_slice(&chunk[..read]);
                    }
                    let is_get_file = request
                        .windows(b"/getfile".len())
                        .any(|window| window.eq_ignore_ascii_case(b"/getfile"));
                    let body = if is_get_file {
                        r#"{"ok":true,"result":{"file_id":"visible-file","file_unique_id":"visible-unique","file_size":5,"file_path":"photo.jpg"}}"#
                    } else {
                        "photo"
                    };
                    let content_type = if is_get_file {
                        "application/json"
                    } else {
                        "application/octet-stream"
                    };
                    write!(
                        stream,
                        "HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    )?;
                    request_count += 1;
                }
                Ok(request_count)
            });

            let media_config = media::TelegramMediaConfig::from_bot(
                Bot::new("123:test")
                    .set_api_url(format!("http://{address}/").parse()?),
            );
            let server = ChatMcpServer::new(api).with_telegram_media(Some(media_config));
            let (server_transport, client_transport) = tokio::io::duplex(64 * 1024);
            let server_task = tokio::spawn(async move {
                server.serve(server_transport).await?.waiting().await?;
                anyhow::Ok(())
            });
            let mut client = ().serve(client_transport).await?;

            let visible = client
                .call_tool(
                    CallToolRequestParams::new("chat.get_media")
                        .with_arguments(serde_json::json!({"message_id": visible_id}).as_object().unwrap().clone()),
                )
                .await?;
            anyhow::ensure!(
                !visible.is_error.unwrap_or(false),
                "visible media request failed: {:?}",
                visible.content
            );
            anyhow::ensure!(visible.content.iter().any(|block| matches!(block, rmcp::model::ContentBlock::Image(_))));

            let mut received_album_ids = std::collections::BTreeSet::new();
            let page_size = media::MAX_MEDIA_PAGE_ATTACHMENTS as u64;
            anyhow::ensure!(ALBUM_PHOTO_COUNT % (page_size as usize * 2) == 0);
            for offset in (0..ALBUM_PHOTO_COUNT as u64).step_by(page_size as usize * 2) {
                let next_offset = offset + page_size;
                let page_call = |page_offset| {
                    client.call_tool(
                        CallToolRequestParams::new("chat.get_media").with_arguments(
                            serde_json::json!({"message_id": album_message_ids[0], "offset": page_offset, "limit": media::MAX_MEDIA_PAGE_ATTACHMENTS})
                                .as_object().unwrap().clone(),
                        ),
                    )
                };
                let (first_page, second_page) =
                    tokio::try_join!(page_call(offset), page_call(next_offset))?;
                for (page_offset, album) in [(offset, first_page), (next_offset, second_page)] {
                    anyhow::ensure!(!album.is_error.unwrap_or(false));
                    let album_json = serde_json::to_value(&album)?;
                    let album_blocks = album_json["content"].as_array().context("album tool result must contain MCP content blocks")?;
                    anyhow::ensure!(album_blocks.len() <= 1 + media::MAX_MEDIA_PAGE_ATTACHMENTS * 2, "media page exceeded its response block budget");
                    let summary = album_blocks.first().and_then(|block| block["text"].as_str()).context("media page summary is missing")?;
                    anyhow::ensure!(summary.contains(&format!("offset={page_offset}")));
                    anyhow::ensure!(
                        !album_blocks.is_empty() && (album_blocks.len() - 1) % 2 == 0,
                        "album label/image blocks must pair"
                    );
                    for pair in album_blocks[1..].chunks(2) {
                        anyhow::ensure!(pair.len() == 2, "album label/image blocks must pair");
                        anyhow::ensure!(pair[0]["type"] == "text");
                        let label = pair[0]["text"].as_str().context("media label must be text")?;
                        let id = label
                            .split("сообщения ")
                            .nth(1)
                            .and_then(|value| value.split_whitespace().next())
                            .context("media label must contain its message id")?
                            .parse::<i32>()?;
                        anyhow::ensure!(
                            album_message_ids.binary_search(&id).is_ok(),
                            "page returned an unknown album message"
                        );
                        anyhow::ensure!(
                            received_album_ids.insert(id),
                            "pagination returned a duplicate album message"
                        );
                        anyhow::ensure!(pair[1]["type"] == "image");
                        anyhow::ensure!(pair[1]["mimeType"] == "image/jpeg");
                        anyhow::ensure!(pair[1]["data"].as_str().is_some_and(|data| !data.is_empty()));
                    }
                    if page_offset + page_size < ALBUM_PHOTO_COUNT as u64 {
                        let returned_offset = summary
                            .split("next_offset=")
                            .nth(1)
                            .and_then(|value| value.split([',', ' ']).next())
                            .and_then(|value| value.parse::<u64>().ok())
                            .context("next_offset is missing from non-final media page")?;
                        anyhow::ensure!(returned_offset == page_offset + page_size);
                    } else {
                        anyhow::ensure!(summary.contains("has_more=false"));
                    }
                }
            }
            anyhow::ensure!(received_album_ids.len() == ALBUM_PHOTO_COUNT);
            anyhow::ensure!(
                received_album_ids.into_iter().collect::<Vec<_>>() == album_message_ids
            );

            for inaccessible_id in [hidden_id, foreign_id] {
                let result = client
                    .call_tool(
                        CallToolRequestParams::new("chat.get_media")
                            .with_arguments(serde_json::json!({"message_id": inaccessible_id}).as_object().unwrap().clone()),
                    )
                    .await?;
                anyhow::ensure!(result.is_error == Some(true));
                let text = result.content.iter().filter_map(|block| block.as_text()).map(|text| text.text.as_str()).collect::<String>();
                anyhow::ensure!(!text.contains(&hidden_file_id));
                anyhow::ensure!(!text.contains(&foreign_file_id));
            }

            client.close().await?;
            server_task.await??;
            let bot_requests = fake_bot_api
                .join()
                .map_err(|_| anyhow::anyhow!("fake Bot API thread panicked"))??;
            anyhow::ensure!(bot_requests == expected_bot_requests);
            anyhow::Ok(())
        })
        .await;

        let deleted = sqlx::query(
            "delete from telegram_messages where ((chat_id, message_id) in (($1, $2), ($1, $3), ($4, $5))) or (chat_id = $1 and raw_json ->> 'media_group_id' = $6)",
        )
        .bind(public_chat)
        .bind(visible_id)
        .bind(hidden_id)
        .bind(foreign_chat)
        .bind(foreign_id)
        .bind(&album_group_id)
        .execute(&pool)
        .await?;
        anyhow::ensure!(deleted.rows_affected() == 3 + ALBUM_PHOTO_COUNT as u64);
        pool.close().await;

        scenario.context("MCP media visibility test exceeded 300 seconds")??;
        Ok(())
    }

    #[ignore = "requires the migrated, read-only local production snapshot clone"]
    #[tokio::test]
    async fn public_snapshot_media_download_handles_concurrent_clients() -> anyhow::Result<()> {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::time::Instant;

        const CLIENTS: usize = 4;
        const ITERATIONS: usize = 5;
        const FAKE_API_REQUESTS: usize = CLIENTS * ITERATIONS * 2;
        const PUBLIC_CHAT_ID: i64 = -1001932061163;

        let database_url = std::env::var("TEST_DATABASE_URL")
            .context("TEST_DATABASE_URL must point to the read-only local production clone")?;
        let pool = PgPoolOptions::new()
            .max_connections(8)
            .connect(&database_url)
            .await?;
        let (database, read_only): (String, String) = sqlx::query_as(
            "select current_database(), current_setting('default_transaction_read_only')",
        )
        .fetch_one(&pool)
        .await?;
        ensure!(
            database == "nedobot_prod_mcp_audit_20261130",
            "media load check must use the dedicated local production-data clone, got {database}"
        );
        ensure!(
            read_only == "on",
            "snapshot clone connection must be read-only"
        );

        let message_ids = sqlx::query_scalar::<_, i32>(
            "select message_id from public.telegram_messages where chat_id = $1 and has_photo and raw_json ->> 'media_group_id' is null and jsonb_typeof(raw_json -> 'photo') = 'array' and not (raw_json ?| array['video', 'document', 'audio', 'voice', 'sticker', 'animation', 'video_note', 'live_photo']) and deleted_by_bot_at is null and spam_marked_at is null and (user_id is not null or sender_chat_id is not null) order by message_id desc limit $2",
        )
        .bind(PUBLIC_CHAT_ID)
        .bind(CLIENTS as i64)
        .fetch_all(&pool)
        .await?;
        ensure!(
            message_ids.len() == CLIENTS,
            "snapshot clone must have four visible standalone photo messages"
        );

        let scope = ChatReadScope::new("nedonews", PUBLIC_CHAT_ID, Some(-1001575496091))?;
        let manifest_path =
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("config/mcp_db_manifest.toml");
        let catalog = PublicCatalog::load(
            manifest_path
                .to_str()
                .context("manifest path must be UTF-8")?,
            &scope,
        )?;
        let api = Arc::new(ChatReadApi::new(pool.clone(), scope, catalog)?);
        let attachments = api.message_media(message_ids[0]).await?;
        ensure!(
            attachments.len() == 1 && attachments[0].media_kind == "photo",
            "selected production message must resolve to one private photo attachment"
        );

        let listener = TcpListener::bind("127.0.0.1:0")?;
        listener.set_nonblocking(true)?;
        let address = listener.local_addr()?;
        let active_requests = Arc::new(AtomicUsize::new(0));
        let peak_active_requests = Arc::new(AtomicUsize::new(0));
        let fake_bot_api = std::thread::spawn({
            let active_requests = active_requests.clone();
            let peak_active_requests = peak_active_requests.clone();
            move || -> anyhow::Result<(usize, usize)> {
                let mut handlers = Vec::with_capacity(FAKE_API_REQUESTS);
                let deadline = std::time::Instant::now() + Duration::from_secs(300);
                while handlers.len() < FAKE_API_REQUESTS {
                    match listener.accept() {
                        Ok((stream, _)) => {
                            let active = active_requests.clone();
                            let peak = peak_active_requests.clone();
                            handlers.push(std::thread::spawn(move || -> std::io::Result<()> {
                                let active_now = active.fetch_add(1, Ordering::SeqCst) + 1;
                                peak.fetch_max(active_now, Ordering::SeqCst);
                                let mut stream = stream;
                                stream.set_read_timeout(Some(Duration::from_secs(5)))?;
                                let mut request = Vec::with_capacity(8192);
                                let mut chunk = [0_u8; 4096];
                                loop {
                                    let length = stream.read(&mut chunk)?;
                                    if length == 0 {
                                        break;
                                    }
                                    request.extend_from_slice(&chunk[..length]);
                                    let Some(header_end) = request.windows(4).position(|w| w == b"\r\n\r\n") else {
                                        continue;
                                    };
                                    let headers = String::from_utf8_lossy(&request[..header_end]);
                                    let body_length = headers
                                        .lines()
                                        .find_map(|line| {
                                            line.strip_prefix("content-length: ")
                                                .or_else(|| line.strip_prefix("Content-Length: "))
                                        })
                                        .and_then(|value| value.parse::<usize>().ok())
                                        .unwrap_or_default();
                                    if request.len() >= header_end + 4 + body_length {
                                        break;
                                    }
                                }
                                let request = String::from_utf8_lossy(&request);
                                let request_line = request.lines().next().unwrap_or_default();
                                std::thread::sleep(Duration::from_millis(50));
                                let (content_type, body) = if request_line
                                    .split_whitespace()
                                    .nth(1)
                                    .and_then(|path| path.rsplit('/').next())
                                    .is_some_and(|method| method.eq_ignore_ascii_case("getfile"))
                                {
                                    let requested_file_id = request
                                        .split_once("\r\n\r\n")
                                        .and_then(|(_, body)| serde_json::from_str::<Value>(body).ok())
                                        .and_then(|body| body.get("file_id").and_then(Value::as_str).map(str::to_owned))
                                        .unwrap_or_else(|| "snapshot-photo".to_owned());
                                    (
                                        "application/json",
                                        serde_json::json!({"ok":true,"result":{"file_id":requested_file_id,"file_unique_id":"snapshot-photo-unique","file_size":5,"file_path":"photos/snapshot.jpg"}}).to_string(),
                                    )
                                } else if request_line.starts_with("GET /file/") {
                                    ("image/jpeg", "photo".to_owned())
                                } else {
                                    active.fetch_sub(1, Ordering::SeqCst);
                                    return Err(std::io::Error::new(
                                        std::io::ErrorKind::InvalidData,
                                        "unexpected fake Bot API request",
                                    ));
                                };
                                write!(
                                    stream,
                                    "HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                                    body.len()
                                )?;
                                active.fetch_sub(1, Ordering::SeqCst);
                                Ok(())
                            }));
                        }
                        Err(error)
                            if error.kind() == std::io::ErrorKind::WouldBlock
                                && std::time::Instant::now() < deadline =>
                        {
                            std::thread::sleep(Duration::from_millis(5));
                        }
                        Err(error) => return Err(error.into()),
                    }
                }
                for handler in handlers {
                    handler
                        .join()
                        .map_err(|_| anyhow::anyhow!("fake Bot API handler panicked"))??;
                }
                Ok((
                    FAKE_API_REQUESTS,
                    peak_active_requests.load(Ordering::SeqCst),
                ))
            }
        });

        let media_config = media::TelegramMediaConfig::from_bot(
            Bot::new("123:test").set_api_url(format!("http://{address}/").parse()?),
        );
        let server = ChatMcpServer::new(api).with_telegram_media(Some(media_config));
        let mut clients = Vec::with_capacity(CLIENTS);
        let mut server_tasks = Vec::with_capacity(CLIENTS);
        for _ in 0..CLIENTS {
            let (server_transport, client_transport) = tokio::io::duplex(64 * 1024);
            let server = server.clone();
            server_tasks.push(tokio::spawn(async move {
                server.serve(server_transport).await?.waiting().await?;
                anyhow::Ok(())
            }));
            clients.push(().serve(client_transport).await?);
        }

        async fn download_photo(
            client: &rmcp::service::RunningService<rmcp::RoleClient, ()>,
            message_id: i32,
        ) -> anyhow::Result<std::time::Duration> {
            let started = Instant::now();
            let result = client
                .call_tool(
                    CallToolRequestParams::new("chat.get_media").with_arguments(
                        serde_json::json!({"message_id": message_id})
                            .as_object()
                            .unwrap()
                            .clone(),
                    ),
                )
                .await?;
            ensure!(
                !result.is_error.unwrap_or(false),
                "snapshot media download returned MCP error: {:?}",
                result.content
            );
            ensure!(
                result
                    .content
                    .iter()
                    .any(|block| matches!(block, rmcp::model::ContentBlock::Image(_))),
                "snapshot photo must return an image block"
            );
            Ok(started.elapsed())
        }

        let workload_started = Instant::now();
        let mut latencies = Vec::with_capacity(CLIENTS * ITERATIONS);
        for _ in 0..ITERATIONS {
            let (a, b, c, d) = tokio::join!(
                download_photo(&clients[0], message_ids[0]),
                download_photo(&clients[1], message_ids[1]),
                download_photo(&clients[2], message_ids[2]),
                download_photo(&clients[3], message_ids[3]),
            );
            latencies.extend([a?, b?, c?, d?]);
        }
        for client in &mut clients {
            client.close().await?;
        }
        for task in server_tasks {
            task.await??;
        }
        let (request_count, peak_concurrency) = fake_bot_api
            .join()
            .map_err(|_| anyhow::anyhow!("fake Bot API thread panicked"))??;
        ensure!(request_count == FAKE_API_REQUESTS);
        ensure!(
            peak_concurrency >= 2,
            "concurrent media clients must overlap at the Bot API"
        );
        ensure!(
            peak_concurrency <= media::MAX_CONCURRENT_MEDIA_REQUESTS,
            "global media semaphore must cap concurrent media calls"
        );
        latencies.sort_unstable();
        let percentile_ms = |percentile: usize| {
            let index = latencies
                .len()
                .saturating_mul(percentile)
                .div_ceil(100)
                .saturating_sub(1);
            latencies[index.min(latencies.len() - 1)].as_millis()
        };
        let elapsed = workload_started.elapsed();
        println!(
            "read-only snapshot media mixed load: clients={CLIENTS} iterations={ITERATIONS} downloads={} bot_api_requests={request_count} peak_bot_api_concurrency={peak_concurrency} elapsed_ms={} downloads_per_sec={:.1} p50_ms={} p95_ms={} p99_ms={} per_file_limit_bytes={}",
            latencies.len(),
            elapsed.as_millis(),
            latencies.len() as f64 / elapsed.as_secs_f64(),
            percentile_ms(50),
            percentile_ms(95),
            percentile_ms(99),
            5 * 1024 * 1024
        );
        println!(
            "read-only snapshot media request latencies (microseconds, sorted): {}",
            latencies
                .iter()
                .map(|elapsed| elapsed.as_micros().to_string())
                .collect::<Vec<_>>()
                .join(",")
        );
        pool.close().await;
        Ok(())
    }

    #[test]
    fn public_rmcp_tool_set_is_exact() {
        let mut actual = ChatMcpServer::tool_router()
            .list_all()
            .into_iter()
            .map(|tool| tool.name.to_string())
            .collect::<Vec<_>>();
        actual.sort_unstable();
        assert_eq!(
            actual,
            [
                "ask.list_runs",
                "chat.count_messages",
                "chat.count_word_occurrences",
                "chat.get_media",
                "chat.get_message",
                "chat.get_message_context",
                "chat.get_recent_messages",
                "chat.get_reply_thread",
                "chat.get_user_interactions",
                "chat.get_user_profile",
                "chat.resolve_user",
                "chat.search_messages",
                "chat.search_messages_batch",
                "db.aggregate",
                "db.count",
                "db.describe_table",
                "db.fetch_row",
                "db.list_tables",
                "db.read_text",
                "db.search_text",
                "db.select",
                "llm.list_generations",
                "memory.list_notes",
                "moderation.list_spammers",
                "notes.list_chat",
                "notes.list_user",
                "search.list_runs",
                "voice.list_transcripts",
                "youtube.get_subtitles",
            ]
        );
        // Canonical in-process dispatch covers the same set minus the
        // transport-only media assembly tool.
        let mut canonical = super::super::tools::CHAT_TOOL_NAMES.to_vec();
        canonical.sort_unstable();
        let expected: Vec<&str> = actual
            .iter()
            .map(String::as_str)
            .filter(|name| *name != "chat.get_media")
            .collect();
        assert_eq!(canonical, expected);
    }
}
