//! Test-only native public MCP read surface. Never used by production
//! bootstrap, never exposes generic DB, agent/notes, media or writes.
use super::{ToolResult, chat, deserialize, internal_error, invalid_params, serialize};
use crate::features::{
    chat_read_api::{
        catalog::PublicCatalog,
        types::{ChatReadScope, MessageMatch, MessageSearchPage, MessageSearchRequest},
    },
    search_turso::readiness::RevisionBoundNativeReader,
};
use rmcp::{
    ErrorData, RoleServer, ServerHandler,
    model::{
        CallToolRequestParams, CallToolResponse, CallToolResult, ListToolsResult,
        PaginatedRequestParams, ServerCapabilities, ServerConfig, Tool,
    },
    service::RequestContext,
};
use serde_json::{Value, json};
use std::sync::Arc;
use tokio::sync::Mutex;

pub(crate) mod semantic_fixture;
pub(crate) mod threads_fixture;

pub(crate) mod history_fixture;

const ALLOWED: &[&str] = &[
    "chat.search_messages",
    "chat.count_messages",
    "chat.search_messages_batch",
    "chat.count_word_occurrences",
    "chat.get_recent_messages",
    "chat.get_message_context",
    "chat.get_message",
    "chat.get_reply_thread",
    "chat.get_user_interactions",
    "moderation.list_spammers",
];

// Pinned negative inventory. A new canonical tool must be explicitly
// classified; never accidentally advertise the entire PG router.
const UNSUPPORTED: &[&str] = &[
    "ask.list_runs",
    "chat.get_media",
    "chat.get_user_profile",
    "chat.resolve_user",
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
    "notes.list_chat",
    "notes.list_user",
    "search.list_runs",
    "voice.list_transcripts",
    "youtube.get_subtitles",
];

#[test]
fn public_native_tool_inventory_is_explicit_and_complete() {
    use std::collections::BTreeSet;
    let canonical: BTreeSet<_> = crate::mcp::server::ChatMcpServer::advertised_tools()
        .into_iter()
        .map(|t| t.name.into_owned())
        .collect();
    let classified: BTreeSet<_> = ALLOWED
        .iter()
        .chain(UNSUPPORTED)
        .map(|name| name.to_string())
        .collect();
    assert_eq!(classified.len(), ALLOWED.len() + UNSUPPORTED.len());
    assert_eq!(canonical, classified);
}
#[derive(Clone)]
pub(crate) struct NativePublicMcpServer {
    scope: ChatReadScope,
    reader: Arc<Mutex<RevisionBoundNativeReader>>,
    catalog: Arc<PublicCatalog>,
    // Keep exact canonical input schemas; stage-only descriptions do not
    // promise omitted hybrid, rich/poll payloads or full transcript tools.
    tools: Arc<Vec<Tool>>,
}
impl NativePublicMcpServer {
    pub(crate) async fn new(
        scope: ChatReadScope,
        catalog: PublicCatalog,
        reader: RevisionBoundNativeReader,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            catalog.runtime_scope.as_ref() == Some(&scope),
            "native public catalog scope mismatch"
        );
        for (table, columns) in [
            (
                "telegram_messages",
                &[
                    "chat_id",
                    "message_id",
                    "user_id",
                    "text",
                    "sender_chat_id",
                    "via_bot_id",
                    "created_at",
                    "reply_to_message_id",
                    "reply_to_user_id",
                    "deleted_by_bot_at",
                    "spam_marked_at",
                    "is_forwarded",
                    "is_automatic_forward",
                    "forwarded_from",
                    "has_links",
                    "has_photo",
                    "has_video",
                    "has_document",
                    "has_audio",
                    "has_voice",
                    "has_sticker",
                    "has_animation",
                    "has_video_note",
                    "has_live_photo",
                    "telegram_poll_question",
                    "telegram_poll_question_entities",
                    "telegram_poll_description",
                    "telegram_poll_description_entities",
                    "telegram_poll_type",
                    "telegram_poll_is_closed",
                    "telegram_poll_is_anonymous",
                    "telegram_poll_allows_multiple_answers",
                    "telegram_poll_allows_revoting",
                    "telegram_poll_members_only",
                    "telegram_poll_has_media",
                    "telegram_poll_total_voter_count",
                ][..],
            ),
            (
                "telegram_poll_options",
                &[
                    "chat_id",
                    "message_id",
                    "option_index",
                    "option_text",
                    "option_text_entities",
                    "voter_count",
                ][..],
            ),
            (
                "telegram_user_profiles",
                &["telegram_user_id", "first_name", "last_name", "username"][..],
            ),
            (
                "voice_transcription_jobs",
                &["chat_id", "message_id", "status", "cleaned_text"][..],
            ),
        ] {
            let reviewed = catalog
                .tables
                .get(table)
                .ok_or_else(|| anyhow::anyhow!("missing reviewed public table"))?;
            anyhow::ensure!(
                columns
                    .iter()
                    .all(|column| reviewed.columns.contains_key(*column)),
                "missing reviewed native public column"
            );
        }
        reader.qualify_public_scope(&scope).await?;
        RevisionBoundNativeReader::qualify_membership_catalog(&catalog)?;
        let mut tools = crate::mcp::server::ChatMcpServer::advertised_tools()
            .into_iter()
            .filter(|t| ALLOWED.contains(&t.name.as_ref()))
            .collect::<Vec<_>>();
        anyhow::ensure!(
            tools.len() == ALLOWED.len(),
            "canonical native public tool definitions missing"
        );
        for tool in &mut tools {
            tool.description=Some(match tool.name.as_ref(){
                "chat.search_messages"=>"Staged native scoped public search. Requires explicit lexical match_mode (literal, whole_word, full_text or any_terms); hybrid and semantic ranking unsupported. Text/delivered transcript and reviewed flags only; rich/poll payloads not qualified.",
                "chat.search_messages_batch"=>"Same staged lexical projection for a canonical bounded batch; explicit non-hybrid lexical match_mode required, no rich/poll payloads.",
                "chat.count_word_occurrences"=>"Exact scoped non-overlapping WholeWord count over message text and delivered transcript. Canonical boundary/match semantics, not /topword token counts.",
                "chat.count_messages"=>"Staged scoped count: empty query counts all visible structurally matched rows (including textless); nonempty query requires explicit lexical match_mode. Hybrid text ranking unsupported.",
                "chat.get_recent_messages"=>"Staged audited scoped archive recent rows, with reviewed metadata, delivered transcript and sanitized rich/poll projections.",
                "chat.get_message_context"=>"Staged audited scoped archive message context with canonical bounded window and sanitized projections.",
                "chat.get_message"=>"Staged audited scoped message lookup and sanitized typed RichMessage page, not raw payloads or media bytes.",
                "chat.get_reply_thread"=>"Staged audited public archive thread, canonical bounded ancestor/descendant traversal with exact truncation and sanitized projections.",
                "chat.get_user_interactions"=>"Staged audited scoped interactions for two users, bounded current page; hidden/missing replied-to message omitted, sanitized metadata only.",
                "moderation.list_spammers"=>"Staged audited current scoped membership snapshot, canonical reviewed historical list/page. Membership labels are current data, not frozen search-index facts.",
                _=>unreachable!("explicit native tool inventory"),
            }.into());
        }
        Ok(Self {
            scope,
            reader: Arc::new(Mutex::new(reader)),
            catalog: Arc::new(catalog),
            tools: Arc::new(tools),
        })
    }
    /// Internal same-owner transport seam: no public tool dispatch,
    /// caller-supplied scope, SQL, file path, database handle or vector.
    /// The trusted embedding configuration is supplied by the owner.
    /// The reader lock is released during slow inference, and the same
    /// immutable generation is rechecked on success *and* fallback.
    pub(crate) async fn prepare_semantic_candidates(
        &self,
        config: &crate::features::chat_read_api::types::SemanticSearchConfig,
        request: &MessageSearchRequest,
    ) -> anyhow::Result<Option<crate::features::chat_read_api::service::SemanticTrace>> {
        use crate::features::chat_read_api::service::{SemanticTrace, prepare_search_semantic};
        anyhow::ensure!(
            request.match_mode == MessageMatch::Hybrid,
            "semantic candidate stage requires hybrid"
        );
        anyhow::ensure!(
            config.embedding_model == crate::features::memory::embedding::EMBEDDINGGEMMA2_MODEL_ID,
            "unqualified semantic provider model"
        );
        {
            let reader = self.reader.lock().await;
            reader
                .qualify_public_semantic(&self.scope, &config.embedding_model)
                .await?;
        }
        let query = prepare_search_semantic(Some(config), request).await?;
        let reader = self.reader.lock().await;
        let candidates = reader
            .public_semantic_candidates(
                &self.scope,
                &config.embedding_model,
                request,
                query.as_ref(),
            )
            .await?;
        Ok(match (query, candidates) {
            (Some(query), Some(candidates)) => Some(SemanticTrace { query, candidates }),
            (None, None) => None,
            _ => anyhow::bail!("native semantic provider/candidate outcome mismatch"),
        })
    }

    async fn search(&self, request: &MessageSearchRequest) -> ToolResult<MessageSearchPage> {
        if request.query.trim().is_empty()
            || !matches!(
                request.match_mode,
                MessageMatch::Literal
                    | MessageMatch::WholeWord
                    | MessageMatch::FullText
                    | MessageMatch::AnyTerms
            )
        {
            return Err(invalid_params(
                "native public search requires nonempty query and explicit lexical match_mode",
            ));
        }
        let reader = self.reader.lock().await;
        reader
            .qualify_public_scope(&self.scope)
            .await
            .map_err(|_| {
                internal_error("native public generation unavailable; retry after refresh")
            })?;
        reader.search_messages(request).await.map_err(|_| {
            internal_error("native public generation unavailable; retry after refresh")
        })
    }
    async fn exact_count(
        &self,
        request: &MessageSearchRequest,
        words: bool,
    ) -> ToolResult<(i64, i64)> {
        let reader = self.reader.lock().await;
        reader
            .qualify_public_scope(&self.scope)
            .await
            .map_err(|_| {
                internal_error("native public generation unavailable; retry after refresh")
            })?;
        reader
            .exact_public_count(request, words)
            .await
            .map_err(|_| internal_error("native public count unavailable; retry after refresh"))
    }

    async fn call(&self, name: &str, args: &Value) -> ToolResult<Value> {
        match name {
            "chat.search_messages" => serialize(
                self.search(&chat::search_request(deserialize(args)?)?)
                    .await?,
            ),
            "chat.count_messages" => {
                let request = chat::count_request(deserialize(args)?)?;
                let count = if request.query.trim().is_empty() {
                    self.exact_count(&request, false).await?.0
                } else {
                    let page = self.search(&request).await?;
                    if page.scan_limit_reached {
                        return Err(internal_error(
                            "native public count cannot be certified exact",
                        ));
                    }
                    page.total_count
                };
                Ok(json!({"count":count,"unit":"messages"}))
            }
            "chat.count_word_occurrences" => {
                let request = chat::word_count_request(deserialize(args)?)?;
                let (messages, count) = self.exact_count(&request, true).await?;
                Ok(json!({"count":count,"matching_messages":messages,"unit":"word_occurrences"}))
            }
            "chat.get_recent_messages" => {
                let request = chat::recent_request(deserialize(args)?)?;
                let reader = self.reader.lock().await;
                reader
                    .qualify_public_scope(&self.scope)
                    .await
                    .map_err(|_| {
                        internal_error("native archive generation unavailable; retry after refresh")
                    })?;
                chat::messages_output(
                    "messages",
                    reader
                        .public_recent_messages(&request)
                        .await
                        .map_err(|_| internal_error("recent message lookup failed"))?,
                )
            }
            "chat.get_message_context" => {
                let input: chat::MessageContextInput = deserialize(args)?;
                let reader = self.reader.lock().await;
                reader
                    .qualify_public_scope(&self.scope)
                    .await
                    .map_err(|_| {
                        internal_error("native archive generation unavailable; retry after refresh")
                    })?;
                let context = reader
                    .public_message_context(
                        input.message_id,
                        input.before.unwrap_or(chat::DEFAULT_CONTEXT_WINDOW),
                        input.after.unwrap_or(chat::DEFAULT_CONTEXT_WINDOW),
                        None,
                    )
                    .await
                    .map_err(|_| internal_error("message context lookup failed"))?;
                Ok(json!({"context":context}))
            }
            "chat.get_message" => {
                let input: chat::GetMessageInput = deserialize(args)?;
                let page = chat::rich_message_page(&input)?;
                let reader = self.reader.lock().await;
                reader
                    .qualify_public_scope(&self.scope)
                    .await
                    .map_err(|_| {
                        internal_error("native archive generation unavailable; retry after refresh")
                    })?;
                let mut message = reader
                    .public_message_context(input.message_id, 0, 0, Some(page))
                    .await
                    .map_err(|_| internal_error("message lookup failed"))?
                    .into_iter()
                    .next();
                let rich_message = message.as_mut().and_then(|m| m.rich_message.take());
                Ok(json!({"found":message.is_some(),"message":message,"rich_message":rich_message}))
            }
            "chat.get_reply_thread" => {
                let input: chat::MessageIdInput = deserialize(args)?;
                let reader = self.reader.lock().await;
                reader
                    .qualify_public_scope(&self.scope)
                    .await
                    .map_err(|_| {
                        internal_error("native archive generation unavailable; retry after refresh")
                    })?;
                let (messages, truncated) = reader
                    .public_reply_thread(input.message_id)
                    .await
                    .map_err(|_| internal_error("reply thread lookup failed"))?;
                Ok(
                    json!({"root_message_id":input.message_id,"thread":messages,"truncated":truncated}),
                )
            }
            "chat.get_user_interactions" => {
                let input: chat::UserInteractionsInput = deserialize(args)?;
                let limit = chat::interaction_limit(
                    input.first_user_id,
                    input.second_user_id,
                    input.limit,
                )?;
                let reader = self.reader.lock().await;
                reader
                    .qualify_public_scope(&self.scope)
                    .await
                    .map_err(|_| {
                        internal_error("native archive generation unavailable; retry after refresh")
                    })?;
                let interactions = reader
                    .public_user_interactions(input.first_user_id, input.second_user_id, limit)
                    .await
                    .map_err(|_| internal_error("user interaction lookup failed"))?;
                chat::messages_output("interactions", interactions)
            }
            "moderation.list_spammers" => {
                let _: super::semantic::EmptyInput = deserialize(args)?;
                let request = super::semantic::spammers_request(&self.catalog)?;
                let reader = self.reader.lock().await;
                reader
                    .qualify_public_scope(&self.scope)
                    .await
                    .map_err(|_| {
                        internal_error(
                            "native membership generation unavailable; retry after refresh",
                        )
                    })?;
                let page = reader
                    .public_current_spammers(&self.catalog, &request)
                    .await
                    .map_err(|_| internal_error("public list failed"))?;
                Ok(crate::features::chat_read_api::query::page_json(page))
            }
            "chat.search_messages_batch" => {
                let requests = chat::batch_requests(deserialize(args)?)?;
                let mut results = Vec::with_capacity(requests.len());
                for request in requests {
                    let page = self.search(&request).await?;
                    results.push(chat::batch_result(request.query, page)?);
                }
                // No partial result when a concurrent mutation stales the
                // owner during the batch. All pages come from one reader.
                let reader = self.reader.lock().await;
                reader
                    .qualify_public_scope(&self.scope)
                    .await
                    .map_err(|_| {
                        internal_error("native public generation unavailable; retry after refresh")
                    })?;
                Ok(json!({"results":results}))
            }
            _ => Err(invalid_params("unavailable staged native public tool")),
        }
    }
}

impl ServerHandler for NativePublicMcpServer {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build()).with_instructions(
            "Synthetic staging: reviewed scoped lexical search/batch, structural and lexical counts, exact WholeWord occurrences, audited archive recent/context/message/thread/interactions projections",
        )
    }
    fn get_tool(&self, name: &str) -> Option<Tool> {
        self.tools.iter().find(|t| t.name.as_ref() == name).cloned()
    }
    async fn list_tools(
        &self,
        _: Option<PaginatedRequestParams>,
        _: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, ErrorData> {
        Ok(ListToolsResult::with_all_items(self.tools.as_ref().clone()))
    }
    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        _: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, ErrorData> {
        let args = Value::Object(request.arguments.unwrap_or_default());
        self.call(request.name.as_ref(), &args)
            .await
            .map(|value| CallToolResult::structured(value).into())
            .map_err(|error| error.to_error_data())
    }
}

pub(crate) const PUBLIC_READ_ACTOR: i64 = 900000090;
pub(crate) type PublicCountOracle = Vec<(&'static str, Value, Value)>;

/// Execute the real canonical PG count SQL on independent disposable fixed
/// public-row views. This is a query-semantic comparator, not a credentialed
/// production-view or catalog verification. The enclosing existing fixture
/// uses a real scoped archive/source projection for the corresponding
/// native side; no synthetic native search rows are injected.
pub(crate) async fn pg_count_oracle(chat_id: i64) -> anyhow::Result<PublicCountOracle> {
    use crate::features::chat_read_api::service;
    use anyhow::ensure;
    ensure!(
        chat_id == -1004242,
        "fixed synthetic public read fixture scope"
    );
    let url = std::env::var("ANATASE_TEST_SHADOW_PG_URL")?;
    let parsed = url::Url::parse(&url)?;
    ensure!(
        parsed.scheme() == "postgres"
            && parsed.host_str() == Some("127.0.0.1")
            && parsed.path() == "/anatase_shadow_probe"
            && parsed.port().is_some()
            && parsed.query().is_none()
            && parsed.username() == "shadow_probe",
        "fresh isolated synthetic PG lexical fixture required"
    );
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .connect(&url)
        .await?;
    // Refuse rather than alter any existing mcp_public namespace.
    sqlx::query("CREATE SCHEMA mcp_public")
        .execute(&pool)
        .await?;
    let result = async {
        sqlx::raw_sql(r#"
            CREATE VIEW mcp_public.telegram_messages AS
            SELECT chat_id::bigint, message_id::integer, user_id::bigint, text,
                   NULL::bigint AS sender_chat_id, NULL::bigint AS via_bot_id, NULL::text AS forwarded_from,
                   '2023-11-14 22:13:20+00'::timestamptz AS created_at,
                   NULL::integer AS reply_to_message_id,
                   CASE WHEN deleted THEN '2023-11-15 00:00:00+00'::timestamptz END AS deleted_by_bot_at,
                   CASE WHEN spam THEN '2023-11-15 00:00:00+00'::timestamptz END AS spam_marked_at,
                   forwarded AS is_forwarded, false AS is_automatic_forward,
                   false AS has_links, false AS has_photo, false AS has_video,
                   false AS has_document, false AS has_audio, voice AS has_voice,
                   false AS has_sticker, false AS has_animation, false AS has_video_note, false AS has_live_photo
              FROM (VALUES
                (-1004242,851001,900000090,'repeat, repeat! repeat² repeat_ _repeat repeat. a a a',false,false,false,false),
                (-1004242,851002,900000090,NULL,false,false,false,true),
                (-1004242,851003,900000090,'repeat hidden deleted',true,false,false,false),
                (-1004242,851004,900000090,'repeat hidden spam',false,true,false,false),
                (-1004242,851005,900000090,'repeat forwarded',false,false,true,false),
                (-1004243,851006,900000090,'repeat foreign',false,false,false,false),
                (-1004242,850003,900000001,NULL,false,false,false,true)
              ) f(chat_id,message_id,user_id,text,deleted,spam,forwarded,voice);
            CREATE VIEW mcp_public.telegram_user_profiles AS SELECT 900000090::bigint AS telegram_user_id, 'Revision Fixture'::text AS first_name, NULL::text AS last_name, 'native_public_count_fixture'::text AS username;
            CREATE VIEW mcp_public.voice_transcription_jobs AS
            SELECT -1004242::bigint AS chat_id,850003::integer AS message_id,
                   'sent'::text AS status,'revision voice synthetic'::text AS cleaned_text;
        "#).execute(&pool).await?;
        let mut results = Vec::new();
        // Expected scalar results are deliberately independent of either DB;
        // PG service then supplies exact canonical named JSON responses.
        for (args, expected) in [
            (json!({"user_id":PUBLIC_READ_ACTOR}),2),
            (json!({"user_id":PUBLIC_READ_ACTOR,"query":"  "}),2),
            (json!({"user_id":PUBLIC_READ_ACTOR,"include_forwards":true}),3),
            (json!({"user_id":PUBLIC_READ_ACTOR,"has_voice":true}),1),
            (json!({"user_id":PUBLIC_READ_ACTOR,"has_voice":false}),1),
            (json!({"user_id":PUBLIC_READ_ACTOR,"has_media":true}),1),
            (json!({"user_id":PUBLIC_READ_ACTOR,"is_forwarded":true}),0),
            (json!({"user_id":PUBLIC_READ_ACTOR,"is_forwarded":true,"include_forwards":true}),1),
            (json!({"user_id":PUBLIC_READ_ACTOR,"date_from":"2023-11-15"}),0),
            (json!({"user_id":PUBLIC_READ_ACTOR,"date_from":"2023-11-14","date_to":"2023-11-14"}),2),
            (json!({"user_id":PUBLIC_READ_ACTOR,"query":"repeat","match_mode":"literal"}),1),
            (json!({"user_id":PUBLIC_READ_ACTOR,"query":"repeat","match_mode":"literal","include_forwards":true}),2),
        ] {
            let req = chat::count_request(deserialize(&args)?)?;
            let actual = service::count_messages(&pool, chat_id, &req).await?;
            ensure!(actual == expected, "independent canonical PG message-count oracle mismatch");
            results.push(("chat.count_messages", args, json!({"count":actual,"unit":"messages"})));
        }
        for (args, expected) in [
            (json!({"user_id":PUBLIC_READ_ACTOR,"query":"repeat"}),(1,4)),
            (json!({"user_id":PUBLIC_READ_ACTOR,"query":"repeat","include_forwards":true}),(2,5)),
            (json!({"user_id":PUBLIC_READ_ACTOR,"query":"a a"}),(1,1)),
            (json!({"user_id":PUBLIC_READ_ACTOR,"query":"repeat_"}),(1,1)),
            (json!({"user_id":PUBLIC_READ_ACTOR,"query":"repeat","has_voice":true}),(0,0)),
            (json!({"user_id":900000001,"query":"revision voice synthetic","has_voice":true}),(1,1)),
        ] {
            let req = chat::word_count_request(deserialize(&args)?)?;
            let actual = service::count_word_occurrences(&pool, chat_id, &req).await?;
            ensure!(actual == expected, "independent canonical PG word occurrence oracle mismatch: {args}");
            results.push(("chat.count_word_occurrences", args, json!({"count":actual.1,"matching_messages":actual.0,"unit":"word_occurrences"})));
        }
        for args in [
            json!({"user_id":PUBLIC_READ_ACTOR,"sort":"oldest"}),
            json!({"user_id":PUBLIC_READ_ACTOR,"sort":"newest","include_forwards":true}),
            json!({"user_id":PUBLIC_READ_ACTOR,"has_voice":true}),
            json!({"user_id":PUBLIC_READ_ACTOR,"has_media":false}),
            json!({"user_id":PUBLIC_READ_ACTOR,"date_from":"2023-11-15"}),
            json!({"user_id":PUBLIC_READ_ACTOR,"include_forwards":true,"is_forwarded":true}),
        ] {
            let req = chat::recent_request(deserialize(&args)?)?;
            let actual = service::recent_messages(&pool,chat_id,&req).await?;
            results.push(("chat.get_recent_messages", args, json!({"messages":actual})));
        }
        for (mid,before,after,ids) in [(851002,1,3,vec![851001,851002,851005]),(851003,0,0,vec![]),(851006,0,0,vec![])] {
            let actual = service::message_context(&pool,chat_id,mid,before,after).await?;
            ensure!(actual.iter().map(|m|m.message_id).collect::<Vec<_>>()==ids,"independent archive context mismatch");
            results.push(("chat.get_message_context",json!({"message_id":mid,"before":before,"after":after}),json!({"context":actual})));
        }
        for mid in [851001,851002,851003,851004,851006] {
            let actual = service::message_context(&pool,chat_id,mid,0,0).await?.into_iter().next();
            results.push(("chat.get_message",json!({"message_id":mid}),json!({"found":actual.is_some(),"message":actual,"rich_message":null})));
        }
        Ok(results)
    }.await;
    // We created this schema on the verified fresh test database. Cleanup
    // touches only these two exact fixture views, not arbitrary schemas.
    let cleanup = sqlx::raw_sql("DROP VIEW IF EXISTS mcp_public.voice_transcription_jobs; DROP VIEW IF EXISTS mcp_public.telegram_messages; DROP VIEW IF EXISTS mcp_public.telegram_user_profiles; DROP SCHEMA mcp_public;").execute(&pool).await;
    pool.close().await;
    cleanup?;
    result
}

/// Actual existing Streamable HTTP router and official RMCP client, on
/// isolated loopback only; reqwest proxy/redirects disabled explicitly.
pub(crate) async fn verify_http_fixture(
    server: NativePublicMcpServer,
    oracle: PublicCountOracle,
    mutate: impl std::future::Future<Output = anyhow::Result<()>>,
) -> anyhow::Result<()> {
    use anyhow::ensure;
    use rmcp::{
        ServiceExt,
        transport::{
            StreamableHttpClientTransport,
            streamable_http_client::StreamableHttpClientTransportConfig,
        },
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = format!("http://{}/mcp", listener.local_addr()?);
    let app = crate::mcp::rmcp_http::staged_native_public_router(server);
    let (shutdown, signal) = tokio::sync::oneshot::channel::<()>();
    let http = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                let _ = signal.await;
            })
            .await
    });
    let wire_client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .build()?;
    let transport = StreamableHttpClientTransport::with_client(
        wire_client,
        StreamableHttpClientTransportConfig::with_uri(endpoint),
    );
    let mut client = ().serve(transport).await?;
    let result=async{
        let tools=client.list_tools(None).await?;
        let actual=tools.tools.iter().map(|t|t.name.as_ref()).collect::<std::collections::BTreeSet<_>>();
        ensure!(actual==ALLOWED.iter().copied().collect(),"stage advertised unsupported tool");
        let canonical=crate::mcp::server::ChatMcpServer::advertised_tools();
        for tool in &tools.tools {
            let original=canonical.iter().find(|t|t.name==tool.name).ok_or_else(||anyhow::anyhow!("unknown canonical schema"))?;
            ensure!(original.input_schema==tool.input_schema,"staged input schema diverged");
        }
        let query=json!({"query":"revision voice synthetic","match_mode":"literal","user_id":900000001,"has_voice":true});
        let search=client.call_tool(CallToolRequestParams::new("chat.search_messages").with_arguments(query.as_object().unwrap().clone())).await?;
        let page=search.structured_content.ok_or_else(||anyhow::anyhow!("missing reviewed public page"))?;
        ensure!(page["total_count"]==1 && page["messages"][0]["message_id"]==850003
            && page["messages"][0]["transcription"]=="revision voice synthetic","actual native public lexical page mismatch");
        let wire=serde_json::to_string(&page)?;
        for forbidden in ["raw_asr_json","raw_transcript","file_id","raw_json","SECRET"]{
            ensure!(!wire.contains(forbidden),"unreviewed data field escaped");
        }
        let count=client.call_tool(CallToolRequestParams::new("chat.count_messages").with_arguments(query.as_object().unwrap().clone())).await?;
        ensure!(count.structured_content==Some(json!({"count":1,"unit":"messages"})),"actual lexical count mismatch");
        for (name, args, expected) in oracle {
            let actual = client.call_tool(CallToolRequestParams::new(name).with_arguments(args.as_object().unwrap().clone())).await?;
            ensure!(actual.structured_content == Some(expected), "PG/native public count mismatch: {name} {args}");
        }
        for (name,args,field) in [
            ("chat.get_recent_messages",json!({"user_id":900000091,"sort":"oldest"}),"messages"),
            ("chat.get_message_context",json!({"message_id":852001,"before":0,"after":1}),"context"),
        ] {
            let reply=client.call_tool(CallToolRequestParams::new(name).with_arguments(args.as_object().unwrap().clone())).await?;
            let payload=reply.structured_content.ok_or_else(||anyhow::anyhow!("missing reviewed rich/poll page"))?;
            let items=payload[field].as_array().ok_or_else(||anyhow::anyhow!("missing archive rows"))?;
            let rich=items.iter().find(|r|r["message_id"]==852001).ok_or_else(||anyhow::anyhow!("rich missing"))?;
            let poll=items.iter().find(|r|r["message_id"]==852002).ok_or_else(||anyhow::anyhow!("poll missing"))?;
            ensure!(rich["rich_message"]["total_blocks"]==2 && rich["rich_message"]["blocks"][1]["has_attachment"]==true && poll["poll"]["question"]=="Synthetic poll","canonical archive enrichment mismatch");
            ensure!(!payload.to_string().contains("fixture-private"),"unreviewed raw rich/poll data escaped");
        }
        let reply=client.call_tool(CallToolRequestParams::new("chat.get_message").with_arguments(json!({"message_id":852001,"rich_message_offset":1,"rich_message_limit":1}).as_object().unwrap().clone())).await?;
        let payload=reply.structured_content.ok_or_else(||anyhow::anyhow!("missing direct rich page"))?;
        ensure!(payload["found"]==true && payload["message"].get("rich_message").is_none() && payload["rich_message"]["blocks"][0]["has_attachment"]==true && !payload.to_string().contains("fixture-private"),"direct rich page mismatch");
        for (mid,field) in [(852001,"rich_message"),(852002,"poll")] {
            let reply=client.call_tool(CallToolRequestParams::new("chat.get_reply_thread").with_arguments(json!({"message_id":mid}).as_object().unwrap().clone())).await?;
            let payload=reply.structured_content.ok_or_else(||anyhow::anyhow!("missing reviewed thread root"))?;
            ensure!(payload["root_message_id"]==mid && payload["truncated"]==false && payload["thread"][0][field].is_object() && !payload.to_string().contains("fixture-private"),"thread safe enrichment mismatch");
        }
        let batch = client.call_tool(CallToolRequestParams::new("chat.search_messages_batch").with_arguments(json!({
            "queries":["repeat","  a   a "],"match_mode":"literal","user_id":PUBLIC_READ_ACTOR,"limit_per_query":1
        }).as_object().unwrap().clone())).await?;
        let value = batch.structured_content.ok_or_else(||anyhow::anyhow!("missing public batch output"))?;
        let results = value["results"].as_array().ok_or_else(||anyhow::anyhow!("missing public batch pages"))?;
        ensure!(results.len()==2,"canonical batch result cardinality");
        for (row,q) in results.iter().zip(["repeat","a a"]) {
            let single = client.call_tool(CallToolRequestParams::new("chat.search_messages").with_arguments(json!({
                "query":q,"match_mode":"literal","user_id":PUBLIC_READ_ACTOR,"limit":1
            }).as_object().unwrap().clone())).await?;
            let single = single.structured_content.ok_or_else(||anyhow::anyhow!("missing individual page"))?;
            ensure!(row["query"]==q && row["total_count"]==1,"canonical batch normalization/count");
            for field in ["messages","total_count","has_more","next_offset","scan_limit_reached"] {
                ensure!(row[field]==single[field],"native batch differs from individual canonical page");
            }
        }
        for (name,args) in [
            ("chat.search_messages",json!({"query":"revision voice synthetic"})), // defaults hybrid: refuse
            ("chat.search_messages",json!({"query":"revision voice synthetic","match_mode":"hybrid"})),
            ("chat.count_messages",json!({"query":"revision voice synthetic","match_mode":"hybrid"})),
            ("chat.count_word_occurrences",json!({"query":"  "})),
            ("chat.count_word_occurrences",json!({"query":"repeat","chat_id":-1004243})),
            ("chat.search_messages_batch",json!({"queries":["repeat"]})),
            ("chat.search_messages_batch",json!({"queries":["repeat","REPEAT"],"match_mode":"literal"})),
            ("chat.search_messages_batch",json!({"queries":["repeat"," "],"match_mode":"literal"})),
            ("chat.count_messages",json!({"date_from":"not a date"})),
            ("chat.search_messages",json!({"query":"revision voice synthetic","match_mode":"literal","chat_id":-1004243})),
            ("chat.get_recent_messages",json!({"chat_id":-1004243})),
            ("chat.get_message_context",json!({"message_id":851001,"chat_id":-1004243})),
            ("chat.get_message",json!({"message_id":851001,"rich_message_limit":0})),
            ("chat.get_reply_thread",json!({"message_id":861001,"chat_id":-1004243})),
            ("chat.get_user_interactions",json!({"first_user_id":900000094,"second_user_id":900000095,"chat_id":-1004243})),
            ("chat.get_user_interactions",json!({"first_user_id":900000094,"second_user_id":900000094})),

            ("moderation.list_spammers",json!({"chat_id":-1004243})),
            ("db.select",json!({})),("notes.list_chat",json!({})),("voice.list_transcripts",json!({})),("chat.get_media",json!({})),
        ] {
            let denied=client.call_tool(CallToolRequestParams::new(name).with_arguments(args.as_object().unwrap().clone())).await;
            ensure!(denied.is_err() || denied.as_ref().is_ok_and(|r|r.is_error==Some(true)),"unsupported or unscoped public tool succeeded: {name}");
        }
        mutate.await?;
        for (name,args) in [
            ("chat.search_messages",query),
            ("chat.count_messages",json!({"user_id":PUBLIC_READ_ACTOR})),
            ("chat.count_word_occurrences",json!({"query":"repeat","user_id":PUBLIC_READ_ACTOR})),
            ("chat.search_messages_batch",json!({"queries":["repeat"],"match_mode":"literal"})),
            ("chat.get_recent_messages",json!({"user_id":PUBLIC_READ_ACTOR})),
            ("chat.get_message_context",json!({"message_id":851001})),
            ("chat.get_message",json!({"message_id":851001})),
            ("chat.get_reply_thread",json!({"message_id":861001})),
            ("chat.get_user_interactions",json!({"first_user_id":900000094,"second_user_id":900000095})),

            ("moderation.list_spammers",json!({})),
        ] {
            let stale=client.call_tool(CallToolRequestParams::new(name).with_arguments(args.as_object().unwrap().clone())).await;
            ensure!(stale.is_err() || stale.as_ref().is_ok_and(|r|r.is_error==Some(true)),"stale public session returned data from {name}");
        }
        anyhow::Ok(())
    }.await;
    client.close().await?;
    let _ = shutdown.send(());
    http.await??;
    result
}

/// The exact same local-only staged router, after the combined dispatcher
/// has served stats/ASR. Exercise all staged reads, then an actual dispatcher
/// mutation while the existing generation is bound. No configured public
/// listener/auth session, provider or additional RPC surface is started.
#[cfg(all(test, feature = "voice", feature = "ask"))]
pub(crate) async fn verify_composed_http_fixture(
    server: NativePublicMcpServer,
    actor: i64,
    mutate: impl std::future::Future<Output = ()>,
) -> anyhow::Result<()> {
    use anyhow::ensure;
    use rmcp::{
        ServiceExt,
        transport::{
            StreamableHttpClientTransport,
            streamable_http_client::StreamableHttpClientTransportConfig,
        },
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let endpoint = format!("http://{}/mcp", listener.local_addr()?);
    let app = crate::mcp::rmcp_http::staged_native_public_router(server);
    let (shutdown, signal) = tokio::sync::oneshot::channel::<()>();
    let http = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                let _ = signal.await;
            })
            .await
    });
    let wire_client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .build()?;
    let transport = StreamableHttpClientTransport::with_client(
        wire_client,
        StreamableHttpClientTransportConfig::with_uri(endpoint),
    );
    let mut client = ().serve(transport).await?;
    let result = async {
        let tools = client.list_tools(None).await?;
        let actual = tools
            .tools
            .iter()
            .map(|t| t.name.as_ref())
            .collect::<std::collections::BTreeSet<_>>();
        ensure!(
            actual == ALLOWED.iter().copied().collect(),
            "combined stage advertised unsupported tool"
        );
        let term = "combineddispatchersource";
        let query = json!({"query":term,"user_id":actor,"match_mode":"literal"});
        let calls = [
            ("chat.search_messages", query.clone()),
            ("chat.count_messages", query),
            (
                "chat.count_word_occurrences",
                json!({"query":term,"user_id":actor}),
            ),
            (
                "chat.search_messages_batch",
                json!({"queries":[term],"user_id":actor,"match_mode":"literal"}),
            ),
            (
                "chat.get_recent_messages",
                json!({"user_id":actor,"limit":100}),
            ),
            (
                "chat.get_message_context",
                json!({"message_id":999110,"before":0,"after":0}),
            ),
            ("chat.get_message", json!({"message_id":999110})),
            ("chat.get_reply_thread", json!({"message_id":999110})),
            (
                "chat.get_user_interactions",
                json!({"first_user_id":actor,"second_user_id":900000096}),
            ),
            ("moderation.list_spammers", json!({})),
        ];
        for (name, args) in &calls {
            let response = client
                .call_tool(
                    CallToolRequestParams::new(*name)
                        .with_arguments(args.as_object().unwrap().clone()),
                )
                .await?;
            let value = response
                .structured_content
                .ok_or_else(|| anyhow::anyhow!("missing combined read result"))?;
            match *name {
                "chat.search_messages" => ensure!(
                    value["total_count"] == 1 && value["messages"][0]["message_id"] == 999110,
                    "combined page mismatch"
                ),
                "chat.count_messages" => ensure!(
                    value == json!({"count":1,"unit":"messages"}),
                    "combined count mismatch"
                ),
                "chat.count_word_occurrences" => ensure!(
                    value == json!({"count":1,"matching_messages":1,"unit":"word_occurrences"}),
                    "combined word count mismatch"
                ),
                "chat.get_recent_messages" => ensure!(
                    value["messages"]
                        .as_array()
                        .is_some_and(|rows| rows.iter().any(|m| m["message_id"] == 999110)),
                    "combined recent mismatch"
                ),
                "chat.get_message_context" => ensure!(
                    value["context"][0]["message_id"] == 999110,
                    "combined context mismatch"
                ),
                "chat.get_message" => ensure!(
                    value["found"] == true && value["message"]["message_id"] == 999110,
                    "combined getter mismatch"
                ),
                "chat.get_reply_thread" => ensure!(
                    value["root_message_id"] == 999110
                        && value["thread"]
                            .as_array()
                            .is_some_and(|rows| rows.iter().any(|m| m["message_id"] == 999110)),
                    "combined bounded thread mismatch"
                ),
                "chat.get_user_interactions" => ensure!(
                    value["interactions"] == json!([]),
                    "combined empty interaction mismatch"
                ),
                "moderation.list_spammers" => ensure!(
                    value["rows"]
                        .as_array()
                        .is_some_and(|rows| rows.iter().all(|row| row["is_spammer"] == true)),
                    "combined current membership scope mismatch"
                ),
                _ => ensure!(
                    value["results"][0]["total_count"] == 1
                        && value["results"][0]["messages"][0]["message_id"] == 999110,
                    "combined batch mismatch"
                ),
            }
        }
        mutate.await;
        for (name, args) in calls {
            let stale = client
                .call_tool(
                    CallToolRequestParams::new(name)
                        .with_arguments(args.as_object().unwrap().clone()),
                )
                .await;
            ensure!(
                stale.is_err() || stale.as_ref().is_ok_and(|r| r.is_error == Some(true)),
                "combined stale public read returned data from {name}"
            );
        }
        anyhow::Ok(())
    }
    .await;
    client.close().await?;
    let _ = shutdown.send(());
    http.await??;
    result
}
