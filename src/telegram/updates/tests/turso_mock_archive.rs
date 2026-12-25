//! Local HTTP mock + exact production graph for PG and explicit native
//! archive selection. No providers, workers, external Telegram or production.
use super::*;
use crate::{
    db::{
        inbox::{InboxStore, TursoInbox},
        telegram::{
            self, NATIVE_CHAT_USERS_DDL, NATIVE_EDITS_DDL, NATIVE_MEMBER_EVENTS_DDL,
            NATIVE_MEMBER_SNAPSHOTS_DDL, NATIVE_MESSAGES_DDL, NATIVE_PROFILE_REFRESH_INTENTS_DDL,
            NATIVE_REACTION_COUNTS_DDL, NATIVE_REACTION_EVENT_INDEX_DDL, NATIVE_REACTIONS_DDL,
            NATIVE_USER_PROFILES_DDL, NATIVE_USERNAME_ALIASES_DDL, NativeArchiveFloors,
            TursoArchiveRepository,
        },
    },
    telegram::router::Handler,
};
use serde_json::{Value as Json, json};
use sqlx::PgPool;
use std::{
    ops::ControlFlow,
    path::{Path, PathBuf},
};
use teloxide::{
    dptree,
    types::{Me, ParseMode},
};
use turso::Value;

const CHAT: i64 = -1002;
const BOT_ID: i64 = 123456;

#[cfg(feature = "moderation")]
#[tokio::test]
async fn native_qr_and_callback_need_qualified_backend_before_registration_or_wire() {
    use crate::features::jobs::worker::{WorkerId, WorkerSupervisor};
    let tmp = tempfile::tempdir().unwrap();
    let stage = Staged::prepare(&tmp.path().join("qr-callback-unqualified.db")).await;
    let state = stage.state().await;
    let bot =
        Bot::new("123456:fixture").set_api_url(url::Url::parse("http://127.0.0.1:1/").unwrap());
    let mut workers = WorkerSupervisor::new();
    let error = crate::features::qr_url::spawn_worker(&mut workers, bot.clone(), state.clone())
        .expect_err("native QR registration cannot fall back to PG");
    assert!(
        error
            .to_string()
            .contains("PostgreSQL operation requires selected PostgreSQL backend")
    );
    assert_eq!(workers.registered_count(WorkerId::QrEvidence), 0);
    assert_eq!(workers.registered_count(WorkerId::QrShadowRefresh), 0);
    let mut enabled = state.clone();
    std::sync::Arc::make_mut(&mut enabled.config)
        .community
        .moderation
        .qr_evidence_enabled = true;
    let command = serde_json::from_value(json!({
        "message_id":17,"date":1700000000,"chat":{"id":CHAT,"type":"supergroup"},
        "from":{"id":42,"is_bot":false,"first_name":"fixture"},"text":"/qr"
    }))
    .unwrap();
    let error = crate::features::qr_url::handle_qr_command(
        &bot.clone().parse_mode(ParseMode::Html),
        &command,
        &enabled,
        Some(crate::telegram::service_messages::MessageAudience::Public),
    )
    .await
    .expect_err("native manual QR requires qualified receipt owner");
    assert!(error.to_string().contains("QR backend not qualified"));
    for data in [
        "spam_review:1:spam",
        "report:1:accept",
        "rc:fixture",
        "fixture-unknown-callback",
    ] {
        let query = serde_json::from_value(json!({
            "id":"fixture-query","chat_instance":"fixture","from":{"id":42,"is_bot":false,"first_name":"fixture"},
            "message":{"message_id":17,"date":1700000000,"chat":{"id":CHAT,"type":"supergroup"},"text":"fixture"},
            "data":data
        })).unwrap();
        let error = crate::telegram::callbacks::handle_callback_query(
            bot.clone().parse_mode(ParseMode::Html),
            query,
            state.clone(),
        )
        .await
        .expect_err("native callback requires qualified receipt owner");
        assert!(
            error
                .to_string()
                .contains("unsupported staged archive route")
        );
    }
    workers.shutdown_and_drain().await;
}

#[cfg(any(
    feature = "auto-comment",
    feature = "moderation",
    feature = "manual-moderation"
))]
#[tokio::test]
async fn remaining_postgres_only_workers_and_moderation_refuse_native_fallback() {
    #[cfg(any(feature = "auto-comment", feature = "moderation"))]
    use crate::features::jobs::worker::WorkerId;
    use crate::features::jobs::worker::WorkerSupervisor;
    let tmp = tempfile::tempdir().unwrap();
    let stage = Staged::prepare(&tmp.path().join("remaining-pg-lanes-unqualified.db")).await;
    let state = stage.state().await;
    let bot = Bot::new("123456:fixture")
        .set_api_url(url::Url::parse("http://127.0.0.1:1/").unwrap())
        .parse_mode(ParseMode::Html);
    let mut workers = WorkerSupervisor::new();
    #[cfg(any(feature = "auto-comment", feature = "manual-moderation"))]
    let msg: Message = serde_json::from_value(json!({
        "message_id":17,"date":1700000000,"chat":{"id":CHAT,"type":"supergroup"},
        "from":{"id":42,"is_bot":false,"first_name":"fixture"},"text":"fixture"
    }))
    .unwrap();
    #[cfg(feature = "auto-comment")]
    {
        let mut selected = state.clone();
        std::sync::Arc::make_mut(&mut selected.config)
            .community
            .first_comment
            .enabled = false;
        crate::features::first_comment::pipeline::maybe_comment_post(&msg, &selected)
            .await
            .unwrap();
        std::sync::Arc::make_mut(&mut selected.config)
            .community
            .first_comment
            .enabled = true;
        assert!(
            crate::features::first_comment::pipeline::maybe_comment_post(&msg, &selected)
                .await
                .unwrap_err()
                .to_string()
                .contains("PostgreSQL operation requires selected PostgreSQL backend")
        );
        assert!(
            crate::features::first_comment::pipeline::spawn_worker(
                &mut workers,
                bot.clone(),
                selected
            )
            .unwrap_err()
            .to_string()
            .contains("PostgreSQL operation requires selected PostgreSQL backend")
        );
        assert_eq!(workers.registered_count(WorkerId::FirstComment), 0);
    }
    #[cfg(feature = "moderation")]
    {
        assert!(
            crate::features::spam_review::spawn_delivery_worker(
                &mut workers,
                bot.inner().clone(),
                state.clone()
            )
            .unwrap_err()
            .to_string()
            .contains("PostgreSQL operation requires selected PostgreSQL backend")
        );
        assert_eq!(workers.registered_count(WorkerId::SpamReviewDelivery), 0);
    }
    #[cfg(feature = "manual-moderation")]
    {
        use crate::features::manual_moderation::types::CommandKind;
        assert!(
            crate::telegram::manual_moderation::handle(
                &bot,
                &msg,
                &state,
                CommandKind::Warns,
                "42"
            )
            .await
            .unwrap_err()
            .to_string()
            .contains("unsupported staged archive route")
        );
        assert!(
            crate::telegram::manual_sender_chat::handle_reconcile(&bot, &msg, &state, "list")
                .await
                .unwrap_err()
                .to_string()
                .contains("unsupported staged archive route")
        );
    }
    workers.shutdown_and_drain().await;
}

#[tokio::test]
async fn staged_archive_preadmission_commits_exact_text_without_claim_or_effect() {
    use crate::db::inbox::Preadmission;
    fn update(id: u32, chat: i64, text: &str) -> teloxide::types::Update {
        serde_json::from_value(json!({"update_id":id,"message":{
            "message_id":17,"date":1700000000,
            "chat":{"id":chat,"type":"supergroup","title":"fixture"},
            "from":{"id":42,"is_bot":false,"first_name":"fixture"},"text":text
        }}))
        .unwrap()
    }
    async fn admit(
        state: &AppState,
        update: &teloxide::types::Update,
    ) -> anyhow::Result<Preadmission> {
        state
            .archive_ingress
            .preadmit_archive_text(&state.inbox, state.archive_bot_id, &state.config, update)
            .await
    }
    async fn row(state: &AppState, id: i64) -> (String, i64, String, String) {
        let conn = state.native_archive_database().unwrap().connect().unwrap();
        let mut rows = conn.query("SELECT status,attempts,payload,received_at FROM telegram_update_inbox WHERE bot_id=? AND update_id=?",(BOT_ID,id)).await.unwrap();
        let r = rows.next().await.unwrap().unwrap();
        let value = (
            r.get(0).unwrap(),
            r.get(1).unwrap(),
            r.get(2).unwrap(),
            r.get(3).unwrap(),
        );
        assert!(rows.next().await.unwrap().is_none());
        value
    }
    let tmp = tempfile::tempdir().unwrap();
    let staged = Staged::prepare(&tmp.path().join("preadmission.db")).await;
    let state = staged.state().await;
    let first = update(101, CHAT, "canonical fixture");
    assert_eq!(
        admit(&state, &first).await.unwrap(),
        Preadmission::InsertedPending
    );
    let stored = row(&state, 101).await;
    assert_eq!((stored.0.as_str(), stored.1), ("pending", 0));
    assert_eq!(
        serde_json::from_str::<Json>(&stored.2).unwrap(),
        serde_json::to_value(&first).unwrap()
    );
    assert_eq!(
        admit(&state, &first).await.unwrap(),
        Preadmission::ExistingPending
    );
    assert!(
        admit(&state, &update(101, CHAT, "different fixture"))
            .await
            .is_err()
    );
    assert_eq!(row(&state, 101).await, stored);
    assert!(
        admit(&state, &update(102, CHAT - 1, "wrong chat"))
            .await
            .is_err()
    );
    assert!(
        admit(&state, &update(103, CHAT, " /unknowncommand"))
            .await
            .is_err()
    );
    let foreign = InboxStore::Turso(
        TursoInbox::open(&tmp.path().join("foreign.db"))
            .await
            .unwrap(),
    );
    assert!(
        state
            .archive_ingress
            .preadmit_archive_text(&foreign, Some(BOT_ID), &state.config, &first)
            .await
            .is_err()
    );
    assert!(
        state
            .archive_ingress
            .preadmit_archive_text(&state.inbox, Some(BOT_ID + 1), &state.config, &first)
            .await
            .is_err()
    );
    // Existing legacy pending row can be observed without consuming attempts.
    let legacy = update(104, CHAT, "legacy fixture");
    state
        .inbox
        .record_update(
            BOT_ID,
            104,
            "message",
            serde_json::to_value(&legacy).unwrap(),
        )
        .await
        .unwrap();
    state
        .inbox
        .record_update(
            BOT_ID,
            104,
            "message",
            serde_json::to_value(&legacy).unwrap(),
        )
        .await
        .unwrap();
    let legacy_row = row(&state, 104).await;
    assert_eq!(legacy_row.1, 1);
    assert_eq!(
        admit(&state, &legacy).await.unwrap(),
        Preadmission::ExistingPending
    );
    assert_eq!(row(&state, 104).await, legacy_row);
    // Reopen after confirmed commit whose result is intentionally not used as
    // a claim. This simulates lost confirmation to the caller, not power loss.
    drop(state);
    let reopened = staged.state().await;
    assert_eq!(
        admit(&reopened, &first).await.unwrap(),
        Preadmission::ExistingPending
    );
    assert_eq!(row(&reopened, 101).await, stored);
    reopened.inbox.mark_done(BOT_ID, 101).await.unwrap();
    let done = row(&reopened, 101).await;
    assert_eq!(
        admit(&reopened, &first).await.unwrap(),
        Preadmission::ExistingTerminal
    );
    assert!(
        admit(&reopened, &update(101, CHAT, "terminal conflict"))
            .await
            .is_err()
    );
    assert_eq!(row(&reopened, 101).await, done);
    for _ in legacy_row.1..i64::from(crate::db::inbox::MAX_INBOX_ATTEMPTS) {
        reopened
            .inbox
            .record_failure(BOT_ID, 104, "fixture")
            .await
            .unwrap();
    }
    let dead = row(&reopened, 104).await;
    assert_eq!(dead.0, "dead");
    assert_eq!(
        admit(&reopened, &legacy).await.unwrap(),
        Preadmission::ExistingTerminal
    );
    assert_eq!(row(&reopened, 104).await, dead);
    let conn = reopened
        .native_archive_database()
        .unwrap()
        .connect()
        .unwrap();
    let mut rows = conn.query("SELECT (SELECT count(*) FROM telegram_update_inbox),(SELECT count(*) FROM telegram_messages)",()).await.unwrap();
    let r = rows.next().await.unwrap().unwrap();
    assert_eq!((r.get::<i64>(0).unwrap(), r.get::<i64>(1).unwrap()), (2, 0));
    // Neither pending0 nor terminal status authorizes ACK or dispatch here.
}

#[tokio::test]
async fn staged_archive_claim_fixture_distinguishes_pending_zero_after_reopen() {
    use crate::db::inbox::Preadmission;
    fn update(id: u32, text: &str) -> teloxide::types::Update {
        serde_json::from_value(json!({"update_id":id,"message":{"message_id":17,"date":1700000000,"chat":{"id":CHAT,"type":"supergroup","title":"fixture"},"from":{"id":42,"is_bot":false,"first_name":"fixture"},"text":text}})).unwrap()
    }
    let tmp = tempfile::tempdir().unwrap();
    let staged = Staged::prepare(&tmp.path().join("claim-stage.db")).await;
    let state = staged.state().await;
    let a = update(211, "preadmitted only");
    let b = update(212, "claimed once");
    let stage = state
        .archive_ingress
        .open_text_claim_fixture(
            &state.inbox,
            state.archive_bot_id,
            &state.config,
            [7; 32],
            None,
        )
        .await
        .unwrap();
    for u in [&a, &b] {
        assert_eq!(
            state
                .archive_ingress
                .preadmit_text_claim_fixture(
                    &state.inbox,
                    state.archive_bot_id,
                    &state.config,
                    &stage,
                    u
                )
                .await
                .unwrap(),
            Preadmission::InsertedPending
        );
    }
    assert!(
        stage
            .claim(&update(212, "different payload"))
            .await
            .is_err()
    );
    let stale = stage.claim(&b).await.unwrap().unwrap();
    assert_eq!(stale.attempts, 0);
    assert!(stage.claim(&b).await.unwrap().is_none());
    // Same epoch, different owners only after synthetic quiescence. Close
    // both actual repository and claim wrapper; no physical fence claim.
    drop(stage);
    drop(state);
    let reopened = staged.state().await;
    assert!(
        reopened
            .archive_ingress
            .open_text_claim_fixture(
                &reopened.inbox,
                reopened.archive_bot_id,
                &reopened.config,
                [8; 32],
                Some(1)
            )
            .await
            .is_err()
    );
    let stage = reopened
        .archive_ingress
        .open_text_claim_fixture(
            &reopened.inbox,
            reopened.archive_bot_id,
            &reopened.config,
            [7; 32],
            Some(1),
        )
        .await
        .unwrap();
    assert!(stage.complete_fixture(&stale).await.is_err());
    for u in [&a, &b] {
        assert_eq!(
            reopened
                .archive_ingress
                .preadmit_text_claim_fixture(
                    &reopened.inbox,
                    reopened.archive_bot_id,
                    &reopened.config,
                    &stage,
                    u
                )
                .await
                .unwrap(),
            Preadmission::ExistingPending
        );
    }
    let first = stage.claim(&a).await.unwrap().unwrap();
    let reclaimed = stage.claim(&b).await.unwrap().unwrap();
    assert_eq!((first.attempts, reclaimed.attempts), (0, 1));
    assert!(stage.claim(&b).await.unwrap().is_none());
    stage.complete_fixture(&first).await.unwrap();
    stage.complete_fixture(&reclaimed).await.unwrap();
    assert!(stage.complete_fixture(&reclaimed).await.is_err());
    assert!(stage.claim(&a).await.unwrap().is_none());
    assert!(
        stage
            .preadmit(&update(211, "terminal conflict"))
            .await
            .is_err()
    );
    assert_eq!(
        stage.preadmit(&a).await.unwrap(),
        Preadmission::ExistingTerminal
    );
    drop(stage);
    drop(reopened);
    let reopened = staged.state().await;
    assert!(
        reopened
            .archive_ingress
            .open_text_claim_fixture(
                &reopened.inbox,
                reopened.archive_bot_id,
                &reopened.config,
                [7; 32],
                Some(1)
            )
            .await
            .is_err()
    );
    let stage = reopened
        .archive_ingress
        .open_text_claim_fixture(
            &reopened.inbox,
            reopened.archive_bot_id,
            &reopened.config,
            [7; 32],
            Some(2),
        )
        .await
        .unwrap();
    assert_eq!(
        stage.preadmit(&a).await.unwrap(),
        Preadmission::ExistingTerminal
    );
    assert!(stage.claim(&b).await.unwrap().is_none());
    let conn = reopened
        .native_archive_database()
        .unwrap()
        .connect()
        .unwrap();
    let mut rows=conn.query("SELECT (SELECT count(*) FROM telegram_update_inbox WHERE status='done'),(SELECT sum(attempts) FROM telegram_update_inbox),(SELECT count(*) FROM telegram_messages)",()).await.unwrap();
    let row = rows.next().await.unwrap().unwrap();
    assert_eq!(
        (
            row.get::<i64>(0).unwrap(),
            row.get::<i64>(1).unwrap(),
            row.get::<i64>(2).unwrap()
        ),
        (2, 1, 0)
    );
    drop(rows);
    drop(conn);
    drop(stage);
    drop(reopened);
    let legacy = Staged::prepare(&tmp.path().join("unmarked.db"))
        .await
        .state()
        .await;
    legacy
        .inbox
        .record_update(BOT_ID, 211, "message", serde_json::to_value(&a).unwrap())
        .await
        .unwrap();
    assert!(
        legacy
            .archive_ingress
            .open_text_claim_fixture(
                &legacy.inbox,
                legacy.archive_bot_id,
                &legacy.config,
                [7; 32],
                None
            )
            .await
            .is_err()
    );
    let conn = legacy.native_archive_database().unwrap().connect().unwrap();
    let mut rows=conn.query("SELECT count(*) FROM sqlite_schema WHERE name IN ('telegram_ingress_owner','telegram_ingress_receipt')",()).await.unwrap();
    assert_eq!(
        rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
        0
    );
}

#[tokio::test]
async fn staged_archive_event_preadmission_preserves_exact_scoped_canonical_receipts() {
    use crate::db::inbox::{MAX_INBOX_ATTEMPTS, Preadmission};
    fn wire(id: u32, kind: &str, chat_id: i64) -> Json {
        let chat = json!({"id":chat_id,"type":"supergroup","title":"event fixture"});
        let user = json!({"id":42,"is_bot":false,"first_name":"fixture"});
        let payload = match kind {
            "edited_message" | "message" => {
                json!({"message_id":17,"date":1700000000,"edit_date":1700000010,"chat":chat,"from":user,"text":"edited fixture"})
            }
            "message_reaction" => {
                json!({"chat":chat,"message_id":17,"user":user,"date":1700000000,"old_reaction":[],"new_reaction":[{"type":"emoji","emoji":"👍"}]})
            }
            "message_reaction_count" => {
                json!({"chat":chat,"message_id":17,"date":1700000000,"reactions":[{"type":{"type":"emoji","emoji":"👍"},"total_count":2}]})
            }
            "chat_member" | "my_chat_member" => {
                json!({"chat":chat,"from":user,"date":1700000000,"old_chat_member":{"status":"member","user":user},"new_chat_member":{"status":"left","user":user}})
            }
            _ => json!({}),
        };
        let mut row = json!({"update_id":id});
        row[kind] = payload;
        row
    }
    fn typed(value: Json) -> teloxide::types::Update {
        serde_json::from_value(value).unwrap()
    }
    async fn admit(
        state: &AppState,
        update: &teloxide::types::Update,
    ) -> anyhow::Result<Preadmission> {
        state
            .archive_ingress
            .preadmit_archive_event(&state.inbox, state.archive_bot_id, &state.config, update)
            .await
    }
    async fn row(state: &AppState, id: i64) -> (String, String, i64, String, String) {
        let conn = state.native_archive_database().unwrap().connect().unwrap();
        let mut rs=conn.query("SELECT kind,status,attempts,payload,received_at FROM telegram_update_inbox WHERE bot_id=? AND update_id=?",(BOT_ID,id)).await.unwrap();
        let r = rs.next().await.unwrap().unwrap();
        let value = (
            r.get(0).unwrap(),
            r.get(1).unwrap(),
            r.get(2).unwrap(),
            r.get(3).unwrap(),
            r.get(4).unwrap(),
        );
        assert!(rs.next().await.unwrap().is_none());
        value
    }
    let tmp = tempfile::tempdir().unwrap();
    let staged = Staged::prepare(&tmp.path().join("event-preadmission.db")).await;
    let state = staged.state().await;
    let kinds = [
        "edited_message",
        "message_reaction",
        "message_reaction_count",
        "chat_member",
    ];
    let mut stored = Vec::new();
    for (i, kind) in kinds.into_iter().enumerate() {
        let id = 301 + i as u32;
        let event = typed(wire(id, kind, CHAT));
        assert_eq!(
            admit(&state, &event).await.unwrap(),
            Preadmission::InsertedPending
        );
        let saved = row(&state, i64::from(id)).await;
        assert_eq!(
            (saved.0.as_str(), saved.1.as_str(), saved.2),
            (kind, "pending", 0)
        );
        assert_eq!(
            serde_json::from_str::<Json>(&saved.3).unwrap(),
            serde_json::to_value(&event).unwrap()
        );
        assert_eq!(
            admit(&state, &event).await.unwrap(),
            Preadmission::ExistingPending
        );
        let mut conflict = wire(id, kind, CHAT);
        conflict[kind]["date"] = json!(1700000001);
        assert!(admit(&state, &typed(conflict)).await.is_err());
        assert!(
            admit(&state, &typed(wire(id + 100, kind, CHAT - 1)))
                .await
                .is_err()
        );
        assert_eq!(row(&state, i64::from(id)).await, saved);
        stored.push((event, saved));
    }
    assert!(
        admit(&state, &typed(wire(301, "chat_member", CHAT)))
            .await
            .is_err()
    );
    for unsupported in ["my_chat_member", "message", "fixture_no_route"] {
        let mut u = wire(399, unsupported, CHAT);
        if unsupported == "message" {
            u[unsupported]["text"] = json!("/ping");
        }
        assert!(admit(&state, &typed(u)).await.is_err());
    }
    let mut bad = wire(398, "message_reaction", CHAT);
    bad["message_reaction"]["user"]["id"] = json!(u64::MAX);
    assert!(admit(&state, &typed(bad)).await.is_err());
    assert!(
        state
            .archive_ingress
            .preadmit_archive_event(&state.inbox, Some(BOT_ID + 1), &state.config, &stored[0].0)
            .await
            .is_err()
    );
    let foreign = InboxStore::Turso(
        TursoInbox::open(&tmp.path().join("foreign.db"))
            .await
            .unwrap(),
    );
    assert!(
        state
            .archive_ingress
            .preadmit_archive_event(&foreign, Some(BOT_ID), &state.config, &stored[0].0)
            .await
            .is_err()
    );
    drop(state);
    let state = staged.state().await;
    for (i, (event, saved)) in stored.iter().enumerate() {
        assert_eq!(
            admit(&state, event).await.unwrap(),
            Preadmission::ExistingPending
        );
        assert_eq!(&row(&state, 301 + i as i64).await, saved);
    }
    state.inbox.mark_done(BOT_ID, 301).await.unwrap();
    for _ in 0..MAX_INBOX_ATTEMPTS {
        state
            .inbox
            .record_failure(BOT_ID, 302, "synthetic fixture")
            .await
            .unwrap();
    }
    state
        .inbox
        .record_failure(BOT_ID, 303, "synthetic fixture")
        .await
        .unwrap();
    let before: Vec<_> = {
        let mut rows = Vec::new();
        for id in 301..=304 {
            rows.push(row(&state, id).await);
        }
        rows
    };
    assert_eq!(
        (before[0].1.as_str(), before[1].1.as_str(), before[2].2),
        ("done", "dead", 1)
    );
    drop(state);
    let state = staged.state().await;
    for (i, (event, _)) in stored.iter().enumerate() {
        let expected = if i < 2 {
            Preadmission::ExistingTerminal
        } else {
            Preadmission::ExistingPending
        };
        assert_eq!(admit(&state, event).await.unwrap(), expected);
        let mut conflict = wire(301 + i as u32, kinds[i], CHAT);
        conflict[kinds[i]]["date"] = json!(1700000002);
        assert!(admit(&state, &typed(conflict)).await.is_err());
        assert_eq!(row(&state, 301 + i as i64).await, before[i]);
    }
    // Canonical storage only: no archive, reaction, membership or profile
    // effects were created; only the four exact scoped wire inputs remain.
    let conn = state.native_archive_database().unwrap().connect().unwrap();
    let mut rows=conn.query("SELECT (SELECT count(*) FROM telegram_update_inbox),(SELECT count(*) FROM telegram_messages),(SELECT count(*) FROM telegram_message_edits),(SELECT count(*) FROM telegram_message_reactions),(SELECT count(*) FROM telegram_message_reaction_counts),(SELECT count(*) FROM telegram_chat_member_events),(SELECT count(*) FROM telegram_chat_member_snapshots),(SELECT count(*) FROM telegram_user_profiles)",()).await.unwrap();
    let r = rows.next().await.unwrap().unwrap();
    assert_eq!(r.get::<i64>(0).unwrap(), 4);
    for col in 1..8 {
        assert_eq!(r.get::<i64>(col).unwrap(), 0);
    }
}

#[tokio::test]
async fn staged_archive_event_claim_v2_preserves_typed_claims_and_refuses_v1_reinterpretation() {
    use crate::db::inbox::{Preadmission, TextClaimStage};
    const EPOCH: [u8; 32] = [9; 32];
    fn event(id: u32, kind: &str, chat_id: i64, date: i64) -> teloxide::types::Update {
        let chat = json!({"id":chat_id,"type":"supergroup","title":"claim fixture"});
        let user = json!({"id":42,"is_bot":false,"first_name":"fixture"});
        let payload = match kind {
            "message" | "edited_message" => {
                json!({"message_id":17,"date":date,"edit_date":1700000010,"chat":chat,"from":user,"text":"claim fixture"})
            }
            "message_reaction" => {
                json!({"chat":chat,"message_id":17,"user":user,"date":date,"old_reaction":[],"new_reaction":[{"type":"emoji","emoji":"👍"}]})
            }
            "message_reaction_count" => {
                json!({"chat":chat,"message_id":17,"date":date,"reactions":[{"type":{"type":"emoji","emoji":"👍"},"total_count":2}]})
            }
            "chat_member" | "my_chat_member" => {
                json!({"chat":chat,"from":user,"date":date,"old_chat_member":{"status":"member","user":user},"new_chat_member":{"status":"left","user":user}})
            }
            _ => json!({}),
        };
        let mut row = json!({"update_id":id});
        row[kind] = payload;
        serde_json::from_value(row).unwrap()
    }
    async fn open(
        state: &AppState,
        epoch: [u8; 32],
        previous: Option<i64>,
    ) -> anyhow::Result<TextClaimStage> {
        state
            .archive_ingress
            .open_archive_claim_v2_fixture(
                &state.inbox,
                state.archive_bot_id,
                &state.config,
                epoch,
                previous,
            )
            .await
    }
    async fn admit(
        state: &AppState,
        stage: &TextClaimStage,
        update: &teloxide::types::Update,
        probe: bool,
    ) -> anyhow::Result<Preadmission> {
        state
            .archive_ingress
            .preadmit_archive_claim_v2_fixture(
                &state.inbox,
                state.archive_bot_id,
                &state.config,
                stage,
                update,
                probe,
            )
            .await
    }
    async fn counts(state: &AppState) -> (i64, i64, i64, i64) {
        let conn = state.native_archive_database().unwrap().connect().unwrap();
        let mut rows=conn.query("SELECT (SELECT count(*) FROM telegram_update_inbox),(SELECT count(*) FROM telegram_ingress_receipt),(SELECT coalesce(sum(attempts),0) FROM telegram_update_inbox),(SELECT admission_version FROM telegram_ingress_owner)",()).await.unwrap();
        let r = rows.next().await.unwrap().unwrap();
        (
            r.get(0).unwrap(),
            r.get(1).unwrap(),
            r.get(2).unwrap(),
            r.get(3).unwrap(),
        )
    }
    let tmp = tempfile::tempdir().unwrap();
    let legacy = Staged::prepare(&tmp.path().join("claim-v1.db")).await;
    let state = legacy.state().await;
    let v1 = state
        .archive_ingress
        .open_text_claim_fixture(
            &state.inbox,
            state.archive_bot_id,
            &state.config,
            EPOCH,
            None,
        )
        .await
        .unwrap();
    let text = event(401, "message", CHAT, 1700000000);
    assert_eq!(
        state
            .archive_ingress
            .preadmit_text_claim_fixture(
                &state.inbox,
                state.archive_bot_id,
                &state.config,
                &v1,
                &text
            )
            .await
            .unwrap(),
        Preadmission::InsertedPending
    );
    let old = v1.claim(&text).await.unwrap().unwrap();
    assert_eq!(old.attempts, 0);
    assert!(admit(&state, &v1, &text, false).await.is_err());
    drop(v1);
    drop(state);
    let state = legacy.state().await;
    assert!(open(&state, EPOCH, Some(1)).await.is_err());
    assert!(open(&state, EPOCH, None).await.is_err());
    assert_eq!(counts(&state).await, (1, 1, 0, 1));
    let v1 = state
        .archive_ingress
        .open_text_claim_fixture(
            &state.inbox,
            state.archive_bot_id,
            &state.config,
            EPOCH,
            Some(1),
        )
        .await
        .unwrap();
    let reclaimed = v1.claim(&text).await.unwrap().unwrap();
    assert_eq!(reclaimed.attempts, 1);
    assert!(v1.complete_fixture(&old).await.is_err());
    v1.complete_fixture(&reclaimed).await.unwrap();
    drop(v1);
    drop(state);
    let staged = Staged::prepare(&tmp.path().join("claim-v2.db")).await;
    let state = staged.state().await;
    let v2 = open(&state, EPOCH, None).await.unwrap();
    // Even an empty v2 marker layout cannot be reopened as v1 or initialized over it.
    for previous in [None, Some(1)] {
        assert!(
            state
                .archive_ingress
                .open_text_claim_fixture(
                    &state.inbox,
                    state.archive_bot_id,
                    &state.config,
                    EPOCH,
                    previous
                )
                .await
                .is_err()
        );
    }
    assert_eq!(counts(&state).await, (0, 0, 0, 2));
    let kinds = [
        "edited_message",
        "message_reaction",
        "message_reaction_count",
        "chat_member",
        "message",
    ];
    let events: Vec<_> = kinds
        .iter()
        .enumerate()
        .map(|(i, k)| event(501 + i as u32, k, CHAT, 1700000000))
        .collect();
    let err = admit(&state, &v2, &events[0], true).await.unwrap_err();
    assert_eq!(
        err.to_string(),
        "synthetic canonical-before-marker rollback"
    );
    assert_eq!(counts(&state).await, (0, 0, 0, 2));
    for (i, u) in events.iter().enumerate() {
        assert_eq!(
            admit(&state, &v2, u, false).await.unwrap(),
            Preadmission::InsertedPending
        );
        assert_eq!(
            admit(&state, &v2, u, false).await.unwrap(),
            Preadmission::ExistingPending
        );
        assert!(
            admit(
                &state,
                &v2,
                &event(501 + i as u32, kinds[i], CHAT, 1700000001),
                false
            )
            .await
            .is_err()
        );
        assert!(
            admit(
                &state,
                &v2,
                &event(601 + i as u32, kinds[i], CHAT - 1, 1700000000),
                false
            )
            .await
            .is_err()
        );
    }
    assert!(
        admit(
            &state,
            &v2,
            &event(501, "chat_member", CHAT, 1700000000),
            false
        )
        .await
        .is_err()
    );
    assert!(
        admit(
            &state,
            &v2,
            &event(700, "my_chat_member", CHAT, 1700000000),
            false
        )
        .await
        .is_err()
    );
    assert!(
        state
            .archive_ingress
            .preadmit_text_claim_fixture(
                &state.inbox,
                state.archive_bot_id,
                &state.config,
                &v2,
                &events[4]
            )
            .await
            .is_err()
    );
    assert!(
        state
            .archive_ingress
            .preadmit_archive_claim_v2_fixture(
                &state.inbox,
                Some(BOT_ID + 1),
                &state.config,
                &v2,
                &events[0],
                false
            )
            .await
            .is_err()
    );
    let (a, b) = (
        v2.claim(&events[0]).await.unwrap().unwrap(),
        v2.claim(&events[1]).await.unwrap().unwrap(),
    );
    assert_eq!((a.attempts, b.attempts), (0, 0));
    assert!(v2.claim(&events[0]).await.unwrap().is_none());
    assert!(
        v2.claim(&event(501, "chat_member", CHAT, 1700000000))
            .await
            .is_err()
    );
    assert_eq!(counts(&state).await, (5, 5, 0, 2));
    drop(v2);
    drop(state);
    let state = staged.state().await;
    assert!(open(&state, [8; 32], Some(1)).await.is_err());
    assert!(
        state
            .archive_ingress
            .open_text_claim_fixture(
                &state.inbox,
                state.archive_bot_id,
                &state.config,
                EPOCH,
                Some(1)
            )
            .await
            .is_err()
    );
    let v2 = open(&state, EPOCH, Some(1)).await.unwrap();
    assert!(
        v2.complete_fixture(&a).await.is_err()
            && v2.complete_fixture(&b).await.is_err()
            && v2.complete_fixture(&old).await.is_err()
    );
    for (i, u) in events.iter().enumerate() {
        assert_eq!(
            admit(&state, &v2, u, false).await.unwrap(),
            Preadmission::ExistingPending
        );
        let claim = v2.claim(u).await.unwrap().unwrap();
        assert_eq!(claim.attempts, if i < 2 { 1 } else { 0 });
        assert!(v2.claim(u).await.unwrap().is_none());
        v2.complete_fixture(&claim).await.unwrap();
        assert!(v2.complete_fixture(&claim).await.is_err());
        assert_eq!(
            admit(&state, &v2, u, false).await.unwrap(),
            Preadmission::ExistingTerminal
        );
    }
    assert_eq!(counts(&state).await, (5, 5, 2, 2));
    drop(v2);
    drop(state);
    let state = staged.state().await;
    assert!(open(&state, EPOCH, Some(1)).await.is_err());
    let v2 = open(&state, EPOCH, Some(2)).await.unwrap();
    for (i, u) in events.iter().enumerate() {
        assert_eq!(
            admit(&state, &v2, u, false).await.unwrap(),
            Preadmission::ExistingTerminal
        );
        assert!(v2.claim(u).await.unwrap().is_none());
        assert!(
            admit(
                &state,
                &v2,
                &event(501 + i as u32, kinds[i], CHAT, 1700000002),
                false
            )
            .await
            .is_err()
        );
    }
    assert_eq!(counts(&state).await, (5, 5, 2, 2));
    let conn = state.native_archive_database().unwrap().connect().unwrap();
    let mut rows=conn.query("SELECT (SELECT count(*) FROM telegram_update_inbox WHERE status='done'),(SELECT count(*) FROM telegram_ingress_receipt WHERE phase='applied'),(SELECT count(*) FROM telegram_messages),(SELECT count(*) FROM telegram_message_edits),(SELECT count(*) FROM telegram_message_reactions),(SELECT count(*) FROM telegram_message_reaction_counts),(SELECT count(*) FROM telegram_chat_member_events),(SELECT count(*) FROM telegram_user_profiles)",()).await.unwrap();
    let r = rows.next().await.unwrap().unwrap();
    assert_eq!((r.get::<i64>(0).unwrap(), r.get::<i64>(1).unwrap()), (5, 5));
    for col in 2..8 {
        assert_eq!(r.get::<i64>(col).unwrap(), 0);
    }
}

#[tokio::test]
async fn staged_count_effect_v3_rolls_back_effect_and_preserves_arrival_order() {
    use crate::db::inbox::{Claim, Preadmission, TextClaimStage};
    use teloxide::types::{Update, UpdateKind};
    const EPOCH: [u8; 32] = [3; 32];
    fn count(id: u32, date: i64, n: i64) -> Update {
        serde_json::from_value(json!({"update_id":id,"message_reaction_count":{"chat":{"id":CHAT,"type":"supergroup","title":"fixture"},"message_id":17,"date":date,"reactions":[{"type":{"type":"emoji","emoji":"👍"},"total_count":n}]}})).unwrap()
    }
    async fn open(state: &AppState, previous: Option<i64>) -> anyhow::Result<TextClaimStage> {
        state
            .archive_ingress
            .open_count_effect_v3_fixture(
                &state.inbox,
                state.archive_bot_id,
                &state.config,
                EPOCH,
                previous,
            )
            .await
    }
    async fn admit(
        state: &AppState,
        stage: &TextClaimStage,
        update: &Update,
    ) -> anyhow::Result<Preadmission> {
        state
            .archive_ingress
            .preadmit_count_effect_v3_fixture(
                &state.inbox,
                state.archive_bot_id,
                &state.config,
                stage,
                update,
            )
            .await
    }
    async fn complete(
        state: &AppState,
        stage: &TextClaimStage,
        claim: &Claim,
        update: &Update,
        probe: bool,
    ) -> anyhow::Result<()> {
        state
            .archive_ingress
            .complete_count_effect_v3_fixture(
                &state.inbox,
                state.archive_bot_id,
                &state.config,
                stage,
                claim,
                update,
                probe,
            )
            .await
    }
    async fn snapshot(state: &AppState) -> Option<(i64, String, String, String, String)> {
        let conn = state.native_archive_database().unwrap().connect().unwrap();
        let mut rows=conn.query("SELECT total_count,reactions,raw_json,event_at,updated_at FROM telegram_message_reaction_counts WHERE chat_id=? AND message_id=17",(CHAT,)).await.unwrap();
        let result = rows.next().await.unwrap().map(|r| {
            (
                r.get(0).unwrap(),
                r.get(1).unwrap(),
                r.get(2).unwrap(),
                r.get(3).unwrap(),
                r.get(4).unwrap(),
            )
        });
        assert!(rows.next().await.unwrap().is_none());
        result
    }
    async fn marker(state: &AppState, id: i64) -> (String, String, i64, i64) {
        let conn = state.native_archive_database().unwrap().connect().unwrap();
        let mut rows=conn.query("SELECT i.status,r.phase,i.attempts,r.claim_open FROM telegram_update_inbox i JOIN telegram_ingress_receipt r USING(bot_id,update_id) WHERE i.update_id=?",(id,)).await.unwrap();
        let r = rows.next().await.unwrap().unwrap();
        (
            r.get(0).unwrap(),
            r.get(1).unwrap(),
            r.get(2).unwrap(),
            r.get(3).unwrap(),
        )
    }
    // Existing ordinary native handler comparator, with the same two arrival events.
    let tmp = tempfile::tempdir().unwrap();
    let reference = Staged::prepare(&tmp.path().join("ordinary.db")).await;
    let reference = reference.state().await;
    let newer = count(801, 1700000020, 2);
    let older = count(802, 1700000010, 7);
    for event in [&newer, &older] {
        let UpdateKind::MessageReactionCount(event) = &event.kind else {
            panic!("count fixture")
        };
        reference
            .archive_ingress
            .reaction_count(event, &reference.config)
            .await
            .unwrap();
    }
    let normal = snapshot(&reference).await.unwrap();
    assert_eq!(normal.0, 7); // older event timestamp wins on later arrival, exactly as PG.
    drop(reference);
    // Existing v1/v2 layout must never become v3, even empty.
    for v in [1, 2] {
        let stage = Staged::prepare(&tmp.path().join(format!("old-{v}.db"))).await;
        let state = stage.state().await;
        let old = if v == 1 {
            state
                .archive_ingress
                .open_text_claim_fixture(
                    &state.inbox,
                    state.archive_bot_id,
                    &state.config,
                    EPOCH,
                    None,
                )
                .await
                .unwrap()
        } else {
            state
                .archive_ingress
                .open_archive_claim_v2_fixture(
                    &state.inbox,
                    state.archive_bot_id,
                    &state.config,
                    EPOCH,
                    None,
                )
                .await
                .unwrap()
        };
        assert!(open(&state, None).await.is_err());
        assert!(open(&state, Some(1)).await.is_err());
        assert!(admit(&state, &old, &newer).await.is_err());
    }
    let staged = Staged::prepare(&tmp.path().join("effect-v3.db")).await;
    let state = staged.state().await;
    let v3 = open(&state, None).await.unwrap();
    for previous in [None, Some(1)] {
        assert!(
            state
                .archive_ingress
                .open_text_claim_fixture(
                    &state.inbox,
                    state.archive_bot_id,
                    &state.config,
                    EPOCH,
                    previous
                )
                .await
                .is_err()
        );
        assert!(
            state
                .archive_ingress
                .open_archive_claim_v2_fixture(
                    &state.inbox,
                    state.archive_bot_id,
                    &state.config,
                    EPOCH,
                    previous
                )
                .await
                .is_err()
        );
    }
    let other = Staged::prepare(&tmp.path().join("foreign-owner.db")).await;
    let other_state = other.state().await;
    assert!(admit(&other_state, &v3, &newer).await.is_err());
    let unsupported: Update=serde_json::from_value(json!({"update_id":803,"message":{"message_id":17,"date":1700000000,"chat":{"id":CHAT,"type":"supergroup","title":"fixture"},"from":{"id":42,"is_bot":false,"first_name":"fixture"},"text":"fixture"}})).unwrap();
    assert!(admit(&state, &v3, &unsupported).await.is_err());
    assert!(v3.preadmit(&unsupported).await.is_err());
    assert_eq!(
        admit(&state, &v3, &newer).await.unwrap(),
        Preadmission::InsertedPending
    );
    let first = v3.claim(&newer).await.unwrap().unwrap();
    assert_eq!(first.attempts, 0);
    assert!(v3.complete_fixture(&first).await.is_err());
    assert!(snapshot(&state).await.is_none());
    assert_eq!(
        complete(&state, &v3, &first, &newer, true)
            .await
            .unwrap_err()
            .to_string(),
        "synthetic effect-before-terminal rollback"
    );
    assert!(snapshot(&state).await.is_none());
    assert_eq!(
        marker(&state, 801).await,
        ("pending".into(), "claimed".into(), 0, 1)
    );
    assert!(
        complete(&state, &v3, &first, &count(801, 1700000020, 99), false)
            .await
            .is_err()
    );
    complete(&state, &v3, &first, &newer, false).await.unwrap();
    let initial = snapshot(&state).await.unwrap();
    assert_eq!(initial.0, 2);
    assert_eq!(
        marker(&state, 801).await,
        ("done".into(), "applied".into(), 0, 0)
    );
    assert_eq!(
        admit(&state, &v3, &older).await.unwrap(),
        Preadmission::InsertedPending
    );
    let old = v3.claim(&older).await.unwrap().unwrap();
    assert!(complete(&state, &v3, &old, &older, true).await.is_err());
    assert_eq!(snapshot(&state).await.unwrap(), initial);
    assert_eq!(
        marker(&state, 802).await,
        ("pending".into(), "claimed".into(), 0, 1)
    );
    drop(v3);
    drop(state);
    let state = staged.state().await;
    let v3 = open(&state, Some(1)).await.unwrap();
    assert_eq!(
        admit(&state, &v3, &newer).await.unwrap(),
        Preadmission::ExistingTerminal
    );
    assert!(v3.claim(&newer).await.unwrap().is_none());
    assert!(complete(&state, &v3, &first, &newer, false).await.is_err());
    assert!(complete(&state, &v3, &old, &older, false).await.is_err());
    assert_eq!(snapshot(&state).await.unwrap(), initial);
    let reclaimed = v3.claim(&older).await.unwrap().unwrap();
    assert_eq!(reclaimed.attempts, 1);
    complete(&state, &v3, &reclaimed, &older, false)
        .await
        .unwrap();
    let final_row = snapshot(&state).await.unwrap();
    assert_eq!(
        (&final_row.0, &final_row.1, &final_row.2, &final_row.3),
        (&normal.0, &normal.1, &normal.2, &normal.3)
    );
    assert_eq!(
        marker(&state, 802).await,
        ("done".into(), "applied".into(), 1, 0)
    );
    // Terminal duplicate must not rewrite either count or timestamp.
    assert!(
        complete(&state, &v3, &reclaimed, &older, false)
            .await
            .is_err()
    );
    assert_eq!(snapshot(&state).await.unwrap(), final_row);
    drop(v3);
    drop(state);
    let state = staged.state().await;
    let v3 = open(&state, Some(2)).await.unwrap();
    for event in [&newer, &older] {
        assert_eq!(
            admit(&state, &v3, event).await.unwrap(),
            Preadmission::ExistingTerminal
        );
        assert!(v3.claim(event).await.unwrap().is_none());
    }
    assert_eq!(snapshot(&state).await.unwrap(), final_row);
}

#[tokio::test]
async fn staged_reaction_effect_v4_preserves_identity_dedup_and_atomic_receipts() {
    use crate::db::inbox::{Claim, Preadmission, TextClaimStage};
    use teloxide::types::{Update, UpdateKind};
    const EPOCH: [u8; 32] = [4; 32];
    fn reaction(id: u32, username: Option<&str>, old: Json) -> Update {
        let mut event = json!({"chat":{"id":CHAT,"type":"supergroup","title":"fixture"},"message_id":17,"date":1700000010,"old_reaction":old,"new_reaction":[{"type":"emoji","emoji":"👍"}]});
        if let Some(username) = username {
            event["user"] =
                json!({"id":42,"is_bot":false,"first_name":"fixture","username":username});
        } else {
            event["actor_chat"] = json!({"id":-1007777,"type":"channel","title":"fixture"});
        }
        serde_json::from_value(json!({"update_id":id,"message_reaction":event})).unwrap()
    }
    fn count(id: u32, date: i64, n: u64) -> Update {
        serde_json::from_value(json!({"update_id":id,"message_reaction_count":{"chat":{"id":CHAT,"type":"supergroup","title":"fixture"},"message_id":17,"date":date,"reactions":[{"type":{"type":"emoji","emoji":"👍"},"total_count":n}]}})).unwrap()
    }
    async fn open(state: &AppState, previous: Option<i64>) -> anyhow::Result<TextClaimStage> {
        state
            .archive_ingress
            .open_reaction_effect_v4_fixture(
                &state.inbox,
                state.archive_bot_id,
                &state.config,
                EPOCH,
                previous,
            )
            .await
    }
    async fn admit(
        state: &AppState,
        stage: &TextClaimStage,
        update: &Update,
    ) -> anyhow::Result<Preadmission> {
        state
            .archive_ingress
            .preadmit_reaction_effect_v4_fixture(
                &state.inbox,
                state.archive_bot_id,
                &state.config,
                stage,
                update,
            )
            .await
    }
    async fn complete(
        state: &AppState,
        stage: &TextClaimStage,
        claim: &Claim,
        update: &Update,
        probe: bool,
    ) -> anyhow::Result<()> {
        state
            .archive_ingress
            .complete_reaction_effect_v4_fixture(
                &state.inbox,
                state.archive_bot_id,
                &state.config,
                stage,
                claim,
                update,
                probe,
            )
            .await
    }
    // Capture exact persisted identities, events/snapshots and allocator, including
    // timestamps for rollback/duplicate checks; omit only runtime clock fields for
    // ordinary independent owner comparison.
    async fn effects(state: &AppState, clock: bool) -> Vec<Vec<Vec<Value>>> {
        let conn = state.native_archive_database().unwrap().connect().unwrap();
        let mut result = Vec::new();
        for (sql, cols) in [
            (
                if clock {
                    "SELECT id,chat_id,message_id,user_id,actor_chat_id,old_reactions,new_reactions,raw_json,event_at,created_at FROM telegram_message_reactions ORDER BY id"
                } else {
                    "SELECT id,chat_id,message_id,user_id,actor_chat_id,old_reactions,new_reactions,raw_json,event_at FROM telegram_message_reactions ORDER BY id"
                },
                if clock { 10 } else { 9 },
            ),
            (
                if clock {
                    "SELECT telegram_user_id,username,first_name,last_seen_at,updated_at FROM telegram_user_profiles ORDER BY telegram_user_id"
                } else {
                    "SELECT telegram_user_id,username,first_name FROM telegram_user_profiles ORDER BY telegram_user_id"
                },
                if clock { 5 } else { 3 },
            ),
            (
                if clock {
                    "SELECT username_normalized,telegram_peer_id,peer_type,source,is_active,observed_at FROM telegram_username_aliases ORDER BY username_normalized,telegram_peer_id,peer_type,source"
                } else {
                    "SELECT username_normalized,telegram_peer_id,peer_type,source,is_active FROM telegram_username_aliases ORDER BY username_normalized,telegram_peer_id,peer_type,source"
                },
                if clock { 6 } else { 5 },
            ),
            (
                if clock {
                    "SELECT chat_id,message_id,reactions,total_count,raw_json,event_at,updated_at FROM telegram_message_reaction_counts ORDER BY chat_id,message_id"
                } else {
                    "SELECT chat_id,message_id,reactions,total_count,raw_json,event_at FROM telegram_message_reaction_counts ORDER BY chat_id,message_id"
                },
                if clock { 7 } else { 6 },
            ),
            (
                "SELECT seq FROM sqlite_sequence WHERE name='telegram_message_reactions'",
                1,
            ),
        ] {
            let mut rows = conn.query(sql, ()).await.unwrap();
            let mut saved = Vec::new();
            while let Some(row) = rows.next().await.unwrap() {
                saved.push((0..cols).map(|i| row.get_value(i).unwrap()).collect());
            }
            result.push(saved);
        }
        result
    }
    async fn marker(state: &AppState, id: i64) -> (String, String, i64, i64) {
        let conn = state.native_archive_database().unwrap().connect().unwrap();
        let mut rows=conn.query("SELECT i.status,r.phase,i.attempts,r.claim_open FROM telegram_update_inbox i JOIN telegram_ingress_receipt r USING(bot_id,update_id) WHERE i.update_id=?",(id,)).await.unwrap();
        let r = rows.next().await.unwrap().unwrap();
        (
            r.get(0).unwrap(),
            r.get(1).unwrap(),
            r.get(2).unwrap(),
            r.get(3).unwrap(),
        )
    }
    let tmp = tempfile::tempdir().unwrap();
    let first = reaction(901, Some("Old_alias"), json!([]));
    let duplicate = reaction(
        902,
        Some("New_alias"),
        json!([{"type":"custom_emoji","custom_emoji_id":"123456789012345"}]),
    );
    let actor_chat = reaction(903, None, json!([]));
    let newer = count(904, 1700000020, 2);
    let older = count(905, 1700000015, 9);
    let ordinary = Staged::prepare(&tmp.path().join("ordinary.db")).await;
    let reference = ordinary.state().await;
    for event in [&first, &duplicate, &actor_chat, &newer, &older] {
        match &event.kind {
            UpdateKind::MessageReaction(event) => reference
                .archive_ingress
                .reaction(event, &reference.config)
                .await
                .unwrap(),
            UpdateKind::MessageReactionCount(event) => reference
                .archive_ingress
                .reaction_count(event, &reference.config)
                .await
                .unwrap(),
            _ => panic!("fixture kind"),
        }
    }
    let expected = effects(&reference, false).await;
    assert_eq!(expected[0].len(), 2);
    assert_eq!(expected[1][0][1], Value::Text("New_alias".into()));
    assert_eq!(expected[2].len(), 2);
    assert_eq!(expected[3][0][3], Value::Integer(9));
    drop(reference);
    // Existing v1-v3 cannot be reinterpreted, even when empty.
    for version in [1, 2, 3] {
        let staged = Staged::prepare(&tmp.path().join(format!("v{version}.db"))).await;
        let state = staged.state().await;
        let old = match version {
            1 => state
                .archive_ingress
                .open_text_claim_fixture(
                    &state.inbox,
                    state.archive_bot_id,
                    &state.config,
                    EPOCH,
                    None,
                )
                .await
                .unwrap(),
            2 => state
                .archive_ingress
                .open_archive_claim_v2_fixture(
                    &state.inbox,
                    state.archive_bot_id,
                    &state.config,
                    EPOCH,
                    None,
                )
                .await
                .unwrap(),
            _ => state
                .archive_ingress
                .open_count_effect_v3_fixture(
                    &state.inbox,
                    state.archive_bot_id,
                    &state.config,
                    EPOCH,
                    None,
                )
                .await
                .unwrap(),
        };
        assert!(open(&state, None).await.is_err());
        assert!(open(&state, Some(1)).await.is_err());
        assert!(admit(&state, &old, &first).await.is_err());
    }
    let staged = Staged::prepare(&tmp.path().join("reaction-effect-v4.db")).await;
    let state = staged.state().await;
    let v4 = open(&state, None).await.unwrap();
    for previous in [None, Some(1)] {
        assert!(
            state
                .archive_ingress
                .open_text_claim_fixture(
                    &state.inbox,
                    state.archive_bot_id,
                    &state.config,
                    EPOCH,
                    previous
                )
                .await
                .is_err()
        );
        assert!(
            state
                .archive_ingress
                .open_archive_claim_v2_fixture(
                    &state.inbox,
                    state.archive_bot_id,
                    &state.config,
                    EPOCH,
                    previous
                )
                .await
                .is_err()
        );
        assert!(
            state
                .archive_ingress
                .open_count_effect_v3_fixture(
                    &state.inbox,
                    state.archive_bot_id,
                    &state.config,
                    EPOCH,
                    previous
                )
                .await
                .is_err()
        );
    }
    let unsupported:Update=serde_json::from_value(json!({"update_id":906,"message":{"message_id":17,"date":1700000000,"chat":{"id":CHAT,"type":"supergroup","title":"fixture"},"from":{"id":42,"is_bot":false,"first_name":"fixture"},"text":"fixture"}})).unwrap();
    assert!(admit(&state, &v4, &unsupported).await.is_err());
    assert!(v4.preadmit(&unsupported).await.is_err());
    assert!(
        state
            .archive_ingress
            .preadmit_count_effect_v3_fixture(
                &state.inbox,
                state.archive_bot_id,
                &state.config,
                &v4,
                &newer
            )
            .await
            .is_err()
    );
    let empty = effects(&state, true).await;
    assert_eq!(
        admit(&state, &v4, &first).await.unwrap(),
        Preadmission::InsertedPending
    );
    let c1 = v4.claim(&first).await.unwrap().unwrap();
    assert!(v4.complete_fixture(&c1).await.is_err());
    assert_eq!(
        complete(&state, &v4, &c1, &first, true)
            .await
            .unwrap_err()
            .to_string(),
        "synthetic effect-before-terminal rollback"
    );
    assert_eq!(effects(&state, true).await, empty);
    assert_eq!(
        marker(&state, 901).await,
        ("pending".into(), "claimed".into(), 0, 1)
    );
    complete(&state, &v4, &c1, &first, false).await.unwrap();
    let initial = effects(&state, true).await;
    assert_eq!(initial[0].len(), 1);
    assert_eq!(initial[1][0][1], Value::Text("Old_alias".into()));
    assert_eq!(initial[2].len(), 1);
    assert_eq!(
        admit(&state, &v4, &duplicate).await.unwrap(),
        Preadmission::InsertedPending
    );
    let c2 = v4.claim(&duplicate).await.unwrap().unwrap();
    assert!(
        complete(
            &state,
            &v4,
            &c2,
            &reaction(902, Some("Other_alias"), json!([])),
            false
        )
        .await
        .is_err()
    );
    assert_eq!(
        complete(&state, &v4, &c2, &duplicate, true)
            .await
            .unwrap_err()
            .to_string(),
        "synthetic effect-before-terminal rollback"
    );
    assert_eq!(effects(&state, true).await, initial);
    assert_eq!(
        marker(&state, 902).await,
        ("pending".into(), "claimed".into(), 0, 1)
    );
    drop(v4);
    drop(state);
    let state = staged.state().await;
    let v4 = open(&state, Some(1)).await.unwrap();
    assert!(complete(&state, &v4, &c1, &first, false).await.is_err());
    assert!(complete(&state, &v4, &c2, &duplicate, false).await.is_err());
    assert_eq!(effects(&state, true).await, initial);
    let reclaimed = v4.claim(&duplicate).await.unwrap().unwrap();
    assert_eq!(reclaimed.attempts, 1);
    complete(&state, &v4, &reclaimed, &duplicate, false)
        .await
        .unwrap();
    let observed = effects(&state, true).await;
    assert_eq!(observed[0], initial[0]); // same key wins; profile/alias observation still commits exactly once.
    assert_eq!(observed[1][0][1], Value::Text("New_alias".into()));
    assert_eq!(observed[2].len(), 2);
    assert_eq!(
        marker(&state, 902).await,
        ("done".into(), "applied".into(), 1, 0)
    );
    assert!(
        complete(&state, &v4, &reclaimed, &duplicate, false)
            .await
            .is_err()
    );
    assert_eq!(effects(&state, true).await, observed);
    for event in [&actor_chat, &newer, &older] {
        assert_eq!(
            admit(&state, &v4, event).await.unwrap(),
            Preadmission::InsertedPending
        );
        let claim = v4.claim(event).await.unwrap().unwrap();
        assert_eq!(claim.attempts, 0);
        complete(&state, &v4, &claim, event, false).await.unwrap();
    }
    let final_effects = effects(&state, true).await;
    assert_eq!(effects(&state, false).await, expected);
    drop(v4);
    drop(state);
    let state = staged.state().await;
    let v4 = open(&state, Some(2)).await.unwrap();
    for event in [&first, &duplicate, &actor_chat, &newer, &older] {
        assert_eq!(
            admit(&state, &v4, event).await.unwrap(),
            Preadmission::ExistingTerminal
        );
        assert!(v4.claim(event).await.unwrap().is_none());
    }
    assert_eq!(effects(&state, true).await, final_effects);
}

#[tokio::test]
async fn staged_archive_effects_v5_preserves_member_history_and_mixed_receipts() {
    use crate::db::inbox::{Claim, Preadmission, TextClaimStage};
    use teloxide::types::{Update, UpdateKind};
    const EPOCH: [u8; 32] = [5; 32];
    fn member(
        id: u32,
        date: i64,
        actor: &str,
        user: &str,
        old: &str,
        new: &str,
        folder: bool,
    ) -> Update {
        fn status(name: &str, status: &str) -> Json {
            let mut raw = json!({"user":{"id":42,"is_bot":false,"first_name":"fixture","username":name},"status":status});
            if status == "creator" {
                raw["is_anonymous"] = json!(false);
            }
            raw
        }
        serde_json::from_value(json!({"update_id":id,"chat_member":{"chat":{"id":CHAT,"type":"supergroup","title":"fixture"},"from":{"id":43,"is_bot":false,"first_name":"fixture actor","username":actor},"date":date,"old_chat_member":status(user,old),"new_chat_member":status(user,new),"via_chat_folder_invite_link":folder}})).unwrap()
    }
    let reaction:Update=serde_json::from_value(json!({"update_id":1011,"message_reaction":{"chat":{"id":CHAT,"type":"supergroup","title":"fixture"},"message_id":17,"user":{"id":42,"is_bot":false,"first_name":"fixture","username":"member_new"},"date":1700000040,"old_reaction":[],"new_reaction":[{"type":"emoji","emoji":"👍"}]}})).unwrap();
    let count:Update=serde_json::from_value(json!({"update_id":1012,"message_reaction_count":{"chat":{"id":CHAT,"type":"supergroup","title":"fixture"},"message_id":17,"date":1700000050,"reactions":[{"type":{"type":"emoji","emoji":"👍"},"total_count":9}]}})).unwrap();
    async fn open(state: &AppState, previous: Option<i64>) -> anyhow::Result<TextClaimStage> {
        state
            .archive_ingress
            .open_archive_effects_v5_fixture(
                &state.inbox,
                state.archive_bot_id,
                &state.config,
                EPOCH,
                previous,
            )
            .await
    }
    async fn admit(
        state: &AppState,
        stage: &TextClaimStage,
        update: &Update,
    ) -> anyhow::Result<Preadmission> {
        state
            .archive_ingress
            .preadmit_archive_effects_v5_fixture(
                &state.inbox,
                state.archive_bot_id,
                &state.config,
                stage,
                update,
            )
            .await
    }
    async fn complete(
        state: &AppState,
        stage: &TextClaimStage,
        claim: &Claim,
        update: &Update,
        probe: bool,
    ) -> anyhow::Result<()> {
        state
            .archive_ingress
            .complete_archive_effects_v5_fixture(
                &state.inbox,
                state.archive_bot_id,
                &state.config,
                stage,
                claim,
                update,
                probe,
            )
            .await
    }
    async fn effects(state: &AppState, clock: bool) -> Vec<Vec<Vec<Value>>> {
        let conn = state.native_archive_database().unwrap().connect().unwrap();
        let mut result = Vec::new();
        for (sql, cols) in [
            (
                if clock {
                    "SELECT id,chat_id,telegram_user_id,actor_user_id,old_status,new_status,invite_link,via_chat_folder_invite_link,raw_json,event_at,created_at FROM telegram_chat_member_events ORDER BY id"
                } else {
                    "SELECT id,chat_id,telegram_user_id,actor_user_id,old_status,new_status,invite_link,via_chat_folder_invite_link,raw_json,event_at FROM telegram_chat_member_events ORDER BY id"
                },
                if clock { 11 } else { 10 },
            ),
            (
                "SELECT chat_id,telegram_user_id,status,is_admin,is_present,raw_json,observed_at FROM telegram_chat_member_snapshots ORDER BY chat_id,telegram_user_id",
                7,
            ),
            (
                if clock {
                    "SELECT chat_id,telegram_user_id,member_status,is_admin,is_present,member_observed_at,first_joined_at,last_joined_at,last_left_at,last_invite_link,via_chat_folder_invite_link,membership_first_confirmed_at,membership_last_confirmed_at,message_count,created_at,updated_at FROM telegram_chat_users ORDER BY chat_id,telegram_user_id"
                } else {
                    "SELECT chat_id,telegram_user_id,member_status,is_admin,is_present,member_observed_at,first_joined_at,last_joined_at,last_left_at,last_invite_link,via_chat_folder_invite_link,membership_first_confirmed_at,membership_last_confirmed_at,message_count FROM telegram_chat_users ORDER BY chat_id,telegram_user_id"
                },
                if clock { 16 } else { 14 },
            ),
            (
                if clock {
                    "SELECT telegram_user_id,username,first_name,last_seen_at,updated_at FROM telegram_user_profiles ORDER BY telegram_user_id"
                } else {
                    "SELECT telegram_user_id,username,first_name FROM telegram_user_profiles ORDER BY telegram_user_id"
                },
                if clock { 5 } else { 3 },
            ),
            (
                if clock {
                    "SELECT username_normalized,telegram_peer_id,peer_type,source,is_active,observed_at FROM telegram_username_aliases ORDER BY username_normalized,telegram_peer_id,peer_type,source"
                } else {
                    "SELECT username_normalized,telegram_peer_id,peer_type,source,is_active FROM telegram_username_aliases ORDER BY username_normalized,telegram_peer_id,peer_type,source"
                },
                if clock { 6 } else { 5 },
            ),
            (
                if clock {
                    "SELECT id,chat_id,message_id,user_id,actor_chat_id,old_reactions,new_reactions,raw_json,event_at,created_at FROM telegram_message_reactions ORDER BY id"
                } else {
                    "SELECT id,chat_id,message_id,user_id,actor_chat_id,old_reactions,new_reactions,raw_json,event_at FROM telegram_message_reactions ORDER BY id"
                },
                if clock { 10 } else { 9 },
            ),
            (
                if clock {
                    "SELECT chat_id,message_id,reactions,total_count,raw_json,event_at,updated_at FROM telegram_message_reaction_counts ORDER BY chat_id,message_id"
                } else {
                    "SELECT chat_id,message_id,reactions,total_count,raw_json,event_at FROM telegram_message_reaction_counts ORDER BY chat_id,message_id"
                },
                if clock { 7 } else { 6 },
            ),
            (
                "SELECT name,seq FROM sqlite_sequence WHERE name IN ('telegram_chat_member_events','telegram_message_reactions') ORDER BY name",
                2,
            ),
        ] {
            let mut rows = conn.query(sql, ()).await.unwrap();
            let mut saved = Vec::new();
            while let Some(row) = rows.next().await.unwrap() {
                saved.push((0..cols).map(|i| row.get_value(i).unwrap()).collect());
            }
            result.push(saved);
        }
        result
    }
    async fn marker(state: &AppState, id: i64) -> (String, String, i64, i64) {
        let conn = state.native_archive_database().unwrap().connect().unwrap();
        let mut rows=conn.query("SELECT i.status,r.phase,i.attempts,r.claim_open FROM telegram_update_inbox i JOIN telegram_ingress_receipt r USING(bot_id,update_id) WHERE i.update_id=?",(id,)).await.unwrap();
        let r = rows.next().await.unwrap().unwrap();
        (
            r.get(0).unwrap(),
            r.get(1).unwrap(),
            r.get(2).unwrap(),
            r.get(3).unwrap(),
        )
    }
    let tmp = tempfile::tempdir().unwrap();
    let join = member(
        1001,
        1700000100,
        "actor_old",
        "member_old",
        "left",
        "member",
        false,
    );
    let duplicate = member(
        1002,
        1700000100,
        "actor_new",
        "member_new",
        "left",
        "member",
        true,
    );
    let admin = member(
        1003,
        1700000200,
        "actor_new",
        "member_new",
        "member",
        "creator",
        false,
    );
    let leave = member(
        1004,
        1700000300,
        "actor_new",
        "member_new",
        "creator",
        "left",
        false,
    );
    let stale = member(
        1005,
        1700000050,
        "actor_new",
        "member_new",
        "left",
        "member",
        true,
    );
    let events = [&join, &duplicate, &reaction, &admin, &count, &leave, &stale];
    let ordinary = Staged::prepare(&tmp.path().join("ordinary.db")).await;
    let reference = ordinary.state().await;
    for event in events {
        match &event.kind {
            UpdateKind::ChatMember(e) => reference
                .archive_ingress
                .member(e, &reference.config)
                .await
                .unwrap(),
            UpdateKind::MessageReaction(e) => reference
                .archive_ingress
                .reaction(e, &reference.config)
                .await
                .unwrap(),
            UpdateKind::MessageReactionCount(e) => reference
                .archive_ingress
                .reaction_count(e, &reference.config)
                .await
                .unwrap(),
            _ => panic!("fixture kind"),
        }
    }
    let expected = effects(&reference, false).await;
    assert_eq!(expected[0].len(), 4);
    assert_eq!(expected[1][0][2], Value::Text("left".into()));
    assert_eq!(expected[2][0][3], Value::Integer(0));
    assert_eq!(expected[3].len(), 2);
    assert_eq!(expected[4].len(), 4);
    assert_eq!(expected[5].len(), 1);
    assert_eq!(expected[6][0][3], Value::Integer(9));
    drop(reference);
    for version in [1, 2, 3, 4] {
        let staged = Staged::prepare(&tmp.path().join(format!("v{version}.db"))).await;
        let state = staged.state().await;
        let old = match version {
            1 => state
                .archive_ingress
                .open_text_claim_fixture(
                    &state.inbox,
                    state.archive_bot_id,
                    &state.config,
                    EPOCH,
                    None,
                )
                .await
                .unwrap(),
            2 => state
                .archive_ingress
                .open_archive_claim_v2_fixture(
                    &state.inbox,
                    state.archive_bot_id,
                    &state.config,
                    EPOCH,
                    None,
                )
                .await
                .unwrap(),
            3 => state
                .archive_ingress
                .open_count_effect_v3_fixture(
                    &state.inbox,
                    state.archive_bot_id,
                    &state.config,
                    EPOCH,
                    None,
                )
                .await
                .unwrap(),
            _ => state
                .archive_ingress
                .open_reaction_effect_v4_fixture(
                    &state.inbox,
                    state.archive_bot_id,
                    &state.config,
                    EPOCH,
                    None,
                )
                .await
                .unwrap(),
        };
        assert!(open(&state, None).await.is_err());
        assert!(open(&state, Some(1)).await.is_err());
        assert!(admit(&state, &old, &join).await.is_err());
    }
    let staged = Staged::prepare(&tmp.path().join("effects-v5.db")).await;
    let state = staged.state().await;
    let v5 = open(&state, None).await.unwrap();
    for previous in [None, Some(1)] {
        assert!(
            state
                .archive_ingress
                .open_text_claim_fixture(
                    &state.inbox,
                    state.archive_bot_id,
                    &state.config,
                    EPOCH,
                    previous
                )
                .await
                .is_err()
        );
        assert!(
            state
                .archive_ingress
                .open_archive_claim_v2_fixture(
                    &state.inbox,
                    state.archive_bot_id,
                    &state.config,
                    EPOCH,
                    previous
                )
                .await
                .is_err()
        );
        assert!(
            state
                .archive_ingress
                .open_count_effect_v3_fixture(
                    &state.inbox,
                    state.archive_bot_id,
                    &state.config,
                    EPOCH,
                    previous
                )
                .await
                .is_err()
        );
        assert!(
            state
                .archive_ingress
                .open_reaction_effect_v4_fixture(
                    &state.inbox,
                    state.archive_bot_id,
                    &state.config,
                    EPOCH,
                    previous
                )
                .await
                .is_err()
        );
    }
    for kind in ["message", "edited_message"] {
        let mut raw = json!({"update_id":1013});
        raw[kind] = json!({"message_id":17,"date":1700000000,"edit_date":1700000001,"chat":{"id":CHAT,"type":"supergroup","title":"fixture"},"from":{"id":42,"is_bot":false,"first_name":"fixture"},"text":"fixture"});
        let unsupported: Update = serde_json::from_value(raw).unwrap();
        assert!(admit(&state, &v5, &unsupported).await.is_err());
        assert!(v5.preadmit(&unsupported).await.is_err());
    }
    let empty = effects(&state, true).await;
    assert_eq!(
        admit(&state, &v5, &join).await.unwrap(),
        Preadmission::InsertedPending
    );
    let c1 = v5.claim(&join).await.unwrap().unwrap();
    assert!(v5.complete_fixture(&c1).await.is_err());
    assert_eq!(
        complete(&state, &v5, &c1, &join, true)
            .await
            .unwrap_err()
            .to_string(),
        "synthetic effect-before-terminal rollback"
    );
    assert_eq!(effects(&state, true).await, empty);
    assert_eq!(
        marker(&state, 1001).await,
        ("pending".into(), "claimed".into(), 0, 1)
    );
    complete(&state, &v5, &c1, &join, false).await.unwrap();
    let initial = effects(&state, true).await;
    assert_eq!(initial[0].len(), 1);
    assert_eq!(initial[3][0][1], Value::Text("member_old".into()));
    assert_eq!(initial[3][1][1], Value::Text("actor_old".into()));
    assert_eq!(
        admit(&state, &v5, &duplicate).await.unwrap(),
        Preadmission::InsertedPending
    );
    let c2 = v5.claim(&duplicate).await.unwrap().unwrap();
    assert!(
        complete(
            &state,
            &v5,
            &c2,
            &member(
                1002,
                1700000100,
                "different",
                "member_new",
                "left",
                "member",
                true
            ),
            false
        )
        .await
        .is_err()
    );
    assert_eq!(
        complete(&state, &v5, &c2, &duplicate, true)
            .await
            .unwrap_err()
            .to_string(),
        "synthetic effect-before-terminal rollback"
    );
    assert_eq!(effects(&state, true).await, initial);
    assert_eq!(
        marker(&state, 1002).await,
        ("pending".into(), "claimed".into(), 0, 1)
    );
    drop(v5);
    drop(state);
    let state = staged.state().await;
    let v5 = open(&state, Some(1)).await.unwrap();
    assert!(complete(&state, &v5, &c1, &join, false).await.is_err());
    assert!(complete(&state, &v5, &c2, &duplicate, false).await.is_err());
    assert_eq!(effects(&state, true).await, initial);
    let reclaimed = v5.claim(&duplicate).await.unwrap().unwrap();
    assert_eq!(reclaimed.attempts, 1);
    complete(&state, &v5, &reclaimed, &duplicate, false)
        .await
        .unwrap();
    let observed = effects(&state, true).await;
    assert_eq!(observed[0], initial[0]);
    assert_eq!(observed[3][0][1], Value::Text("member_new".into()));
    assert_eq!(observed[3][1][1], Value::Text("actor_new".into()));
    assert_eq!(observed[4].len(), 4);
    assert_eq!(observed[2][0][10], Value::Integer(1));
    assert_eq!(
        marker(&state, 1002).await,
        ("done".into(), "applied".into(), 1, 0)
    );
    assert!(
        complete(&state, &v5, &reclaimed, &duplicate, false)
            .await
            .is_err()
    );
    assert_eq!(effects(&state, true).await, observed);
    for event in [&reaction, &admin, &count, &leave, &stale] {
        assert_eq!(
            admit(&state, &v5, event).await.unwrap(),
            Preadmission::InsertedPending
        );
        let claim = v5.claim(event).await.unwrap().unwrap();
        assert_eq!(claim.attempts, 0);
        complete(&state, &v5, &claim, event, false).await.unwrap();
        if event.id == admin.id {
            let snapshot = effects(&state, true).await;
            assert_eq!(snapshot[1][0][3], Value::Integer(1));
            assert_eq!(snapshot[2][0][3], Value::Integer(1));
        }
    }
    let final_effects = effects(&state, true).await;
    assert_eq!(effects(&state, false).await, expected);
    assert_eq!(final_effects[1][0][2], Value::Text("left".into()));
    assert_ne!(final_effects[2][0][6], initial[2][0][6]); // stale join updates historical lower bound, not latest status.
    drop(v5);
    drop(state);
    let state = staged.state().await;
    let v5 = open(&state, Some(2)).await.unwrap();
    for event in events {
        assert_eq!(
            admit(&state, &v5, event).await.unwrap(),
            Preadmission::ExistingTerminal
        );
        assert!(v5.claim(event).await.unwrap().is_none());
    }
    assert_eq!(effects(&state, true).await, final_effects);
}

fn first_text_effect_update(
    id: u32,
    message: i32,
    date: i64,
    username: &str,
    text: &str,
) -> teloxide::types::Update {
    serde_json::from_value(json!({"update_id":id,"message":{"message_id":message,"date":date,"chat":{"id":CHAT,"type":"supergroup","title":"fixture"},"from":{"id":42,"is_bot":false,"first_name":"fixture","username":username},"text":text}})).unwrap()
}
async fn first_text_effect_open(
    state: &AppState,
    previous: Option<i64>,
) -> anyhow::Result<crate::db::inbox::TextClaimStage> {
    state
        .archive_ingress
        .open_archive_effects_v6_fixture(
            &state.inbox,
            state.archive_bot_id,
            &state.config,
            [6; 32],
            previous,
        )
        .await
}
async fn first_text_effect_admit(
    state: &AppState,
    stage: &crate::db::inbox::TextClaimStage,
    update: &teloxide::types::Update,
) -> anyhow::Result<crate::db::inbox::Preadmission> {
    state
        .archive_ingress
        .preadmit_archive_effects_v6_fixture(
            &state.inbox,
            state.archive_bot_id,
            &state.config,
            stage,
            update,
        )
        .await
}
async fn first_text_effect_complete(
    state: &AppState,
    stage: &crate::db::inbox::TextClaimStage,
    claim: &crate::db::inbox::Claim,
    update: &teloxide::types::Update,
    probe: bool,
) -> anyhow::Result<()> {
    state
        .archive_ingress
        .complete_archive_effects_v6_fixture(
            &state.inbox,
            state.archive_bot_id,
            &state.config,
            stage,
            claim,
            update,
            probe,
        )
        .await
}
#[tokio::test]
async fn staged_archive_effects_v6_first_text_atomic_activity_and_identity() {
    use crate::db::inbox::Preadmission;
    use teloxide::types::{Update, UpdateKind};
    async fn effects(state: &AppState, clock: bool) -> Vec<Vec<Vec<Value>>> {
        let conn = state.native_archive_database().unwrap().connect().unwrap();
        let mut result = Vec::new();
        for (sql, cols) in [
            (
                if clock {
                    "SELECT id,chat_id,message_id,user_id,text,raw_json,edited_at,edit_count,created_at,updated_at FROM telegram_messages ORDER BY id"
                } else {
                    "SELECT id,chat_id,message_id,user_id,text,raw_json,edited_at,edit_count FROM telegram_messages ORDER BY id"
                },
                if clock { 10 } else { 8 },
            ),
            (
                if clock {
                    "SELECT chat_id,telegram_user_id,first_seen_at,last_seen_at,first_message_id,last_message_id,message_count,reply_count,link_count,media_count,reply_to_channel_post_count,reply_to_bot_count,created_at,updated_at FROM telegram_chat_users ORDER BY chat_id,telegram_user_id"
                } else {
                    "SELECT chat_id,telegram_user_id,first_seen_at,last_seen_at,first_message_id,last_message_id,message_count,reply_count,link_count,media_count,reply_to_channel_post_count,reply_to_bot_count FROM telegram_chat_users ORDER BY chat_id,telegram_user_id"
                },
                if clock { 14 } else { 12 },
            ),
            (
                if clock {
                    "SELECT telegram_user_id,username,first_name,last_seen_at,updated_at FROM telegram_user_profiles ORDER BY telegram_user_id"
                } else {
                    "SELECT telegram_user_id,username,first_name FROM telegram_user_profiles ORDER BY telegram_user_id"
                },
                if clock { 5 } else { 3 },
            ),
            (
                if clock {
                    "SELECT username_normalized,telegram_peer_id,peer_type,source,is_active,observed_at FROM telegram_username_aliases ORDER BY username_normalized,telegram_peer_id,peer_type,source"
                } else {
                    "SELECT username_normalized,telegram_peer_id,peer_type,source,is_active FROM telegram_username_aliases ORDER BY username_normalized,telegram_peer_id,peer_type,source"
                },
                if clock { 6 } else { 5 },
            ),
            (
                "SELECT name,seq FROM sqlite_sequence WHERE name IN ('telegram_messages','telegram_message_edits') ORDER BY name",
                2,
            ),
            (
                "SELECT (SELECT count(*) FROM telegram_profile_refresh_intents),(SELECT count(*) FROM telegram_message_edits),(SELECT count(*) FROM telegram_poll_inbox),(SELECT count(*) FROM post_comment_jobs)",
                4,
            ),
            (
                if clock {
                    "SELECT chat_id,message_id,reactions,total_count,raw_json,event_at,updated_at FROM telegram_message_reaction_counts ORDER BY chat_id,message_id"
                } else {
                    "SELECT chat_id,message_id,reactions,total_count,raw_json,event_at FROM telegram_message_reaction_counts ORDER BY chat_id,message_id"
                },
                if clock { 7 } else { 6 },
            ),
        ] {
            let mut rows = conn.query(sql, ()).await.unwrap();
            let mut saved = Vec::new();
            while let Some(row) = rows.next().await.unwrap() {
                saved.push((0..cols).map(|i| row.get_value(i).unwrap()).collect());
            }
            result.push(saved);
        }
        result
    }
    async fn markers(state: &AppState) -> Vec<Vec<Value>> {
        let conn = state.native_archive_database().unwrap().connect().unwrap();
        let mut rows=conn.query("SELECT i.update_id,i.status,r.phase,i.attempts,r.claim_open FROM telegram_update_inbox i JOIN telegram_ingress_receipt r USING(bot_id,update_id) ORDER BY i.update_id",()).await.unwrap();
        let mut result = Vec::new();
        while let Some(r) = rows.next().await.unwrap() {
            result.push((0..5).map(|i| r.get_value(i).unwrap()).collect());
        }
        result
    }
    let tmp = tempfile::tempdir().unwrap();
    let old = first_text_effect_update(1100, 16, 1700000000, "old_alias", "existing archive");
    let first = first_text_effect_update(1101, 17, 1700000010, "old_alias", "first plain text");
    let second = first_text_effect_update(1102, 18, 1700000020, "new_alias", "второй текст");
    let same_pending =
        first_text_effect_update(1103, 17, 1700000010, "old_alias", "first plain text");
    let count:Update=serde_json::from_value(json!({"update_id":1104,"message_reaction_count":{"chat":{"id":CHAT,"type":"supergroup","title":"fixture"},"message_id":17,"date":1700000030,"reactions":[{"type":{"type":"emoji","emoji":"👍"},"total_count":2}]}})).unwrap();
    let ordinary = Staged::prepare(&tmp.path().join("ordinary.db")).await;
    let reference = ordinary.state().await;
    for event in [&old, &first, &second, &count] {
        match &event.kind {
            UpdateKind::Message(msg) => {
                assert!(
                    reference
                        .archive_ingress
                        .ingest_message(msg, &reference.config, Some(i64::from(event.id.0)))
                        .await
                        .unwrap()
                        .was_persisted()
                );
            }
            UpdateKind::MessageReactionCount(e) => reference
                .archive_ingress
                .reaction_count(e, &reference.config)
                .await
                .unwrap(),
            _ => panic!("fixture kind"),
        }
    }
    let expected = effects(&reference, false).await;
    assert_eq!(expected[0].len(), 3);
    assert_eq!(expected[1][0][6], Value::Integer(3));
    assert_eq!(expected[2][0][1], Value::Text("new_alias".into()));
    assert_eq!(expected[3].len(), 2);
    assert_eq!(expected[5][0], vec![Value::Integer(0); 4]);
    drop(reference);
    // Existing adjacent layouts never reinterpreted, even when empty.
    for version in [1, 2, 3, 4, 5] {
        let staged = Staged::prepare(&tmp.path().join(format!("v{version}.db"))).await;
        let state = staged.state().await;
        let old_stage = match version {
            1 => state
                .archive_ingress
                .open_text_claim_fixture(
                    &state.inbox,
                    state.archive_bot_id,
                    &state.config,
                    [6; 32],
                    None,
                )
                .await
                .unwrap(),
            2 => state
                .archive_ingress
                .open_archive_claim_v2_fixture(
                    &state.inbox,
                    state.archive_bot_id,
                    &state.config,
                    [6; 32],
                    None,
                )
                .await
                .unwrap(),
            3 => state
                .archive_ingress
                .open_count_effect_v3_fixture(
                    &state.inbox,
                    state.archive_bot_id,
                    &state.config,
                    [6; 32],
                    None,
                )
                .await
                .unwrap(),
            4 => state
                .archive_ingress
                .open_reaction_effect_v4_fixture(
                    &state.inbox,
                    state.archive_bot_id,
                    &state.config,
                    [6; 32],
                    None,
                )
                .await
                .unwrap(),
            _ => state
                .archive_ingress
                .open_archive_effects_v5_fixture(
                    &state.inbox,
                    state.archive_bot_id,
                    &state.config,
                    [6; 32],
                    None,
                )
                .await
                .unwrap(),
        };
        assert!(first_text_effect_open(&state, None).await.is_err());
        assert!(first_text_effect_open(&state, Some(1)).await.is_err());
        assert!(
            first_text_effect_admit(&state, &old_stage, &first)
                .await
                .is_err()
        );
    }
    let staged = Staged::prepare(&tmp.path().join("first-text-v6.db")).await;
    let state = staged.state().await;
    let UpdateKind::Message(msg) = &old.kind else {
        panic!("fixture kind")
    };
    state
        .archive_ingress
        .ingest_message(msg, &state.config, Some(i64::from(old.id.0)))
        .await
        .unwrap();
    let v6 = first_text_effect_open(&state, None).await.unwrap();
    #[cfg(feature = "search-turso")]
    {
        let (queue, _) = ProfileRefreshQueue::new(1);
        assert!(
            !crate::features::user_profiles::enrichment::require_selected_profile_queue(
                &state, &queue
            )
            .unwrap()
        );
    }
    for previous in [None, Some(1)] {
        assert!(
            state
                .archive_ingress
                .open_text_claim_fixture(
                    &state.inbox,
                    state.archive_bot_id,
                    &state.config,
                    [6; 32],
                    previous
                )
                .await
                .is_err()
        );
        assert!(
            state
                .archive_ingress
                .open_archive_claim_v2_fixture(
                    &state.inbox,
                    state.archive_bot_id,
                    &state.config,
                    [6; 32],
                    previous
                )
                .await
                .is_err()
        );
        assert!(
            state
                .archive_ingress
                .open_count_effect_v3_fixture(
                    &state.inbox,
                    state.archive_bot_id,
                    &state.config,
                    [6; 32],
                    previous
                )
                .await
                .is_err()
        );
        assert!(
            state
                .archive_ingress
                .open_reaction_effect_v4_fixture(
                    &state.inbox,
                    state.archive_bot_id,
                    &state.config,
                    [6; 32],
                    previous
                )
                .await
                .is_err()
        );
        assert!(
            state
                .archive_ingress
                .open_archive_effects_v5_fixture(
                    &state.inbox,
                    state.archive_bot_id,
                    &state.config,
                    [6; 32],
                    previous
                )
                .await
                .is_err()
        );
    }
    assert!(first_text_effect_admit(&state, &v6, &old).await.is_err());
    assert!(markers(&state).await.is_empty());
    assert!(v6.preadmit(&first).await.is_err());
    for kind in ["edited_message", "message"] {
        let mut raw = serde_json::to_value(&first).unwrap();
        let mut message = raw.as_object_mut().unwrap().remove("message").unwrap();
        if kind == "edited_message" {
            message["edit_date"] = json!(1700000040);
        } else {
            message["text"] = json!("/ping");
        }
        raw[kind] = message;
        let unsupported: Update = serde_json::from_value(raw).unwrap();
        assert!(
            first_text_effect_admit(&state, &v6, &unsupported)
                .await
                .is_err()
        );
    }
    assert!(markers(&state).await.is_empty());
    let initial = effects(&state, true).await;
    assert_eq!(
        first_text_effect_admit(&state, &v6, &first).await.unwrap(),
        Preadmission::InsertedPending
    );
    assert!(
        first_text_effect_admit(&state, &v6, &same_pending)
            .await
            .is_err()
    );
    let pending = markers(&state).await;
    assert_eq!(pending.len(), 1);
    let c1 = v6.claim(&first).await.unwrap().unwrap();
    assert!(v6.complete_fixture(&c1).await.is_err());
    let claimed = markers(&state).await;
    assert_eq!(
        first_text_effect_complete(&state, &v6, &c1, &first, true)
            .await
            .unwrap_err()
            .to_string(),
        "synthetic effect-before-terminal rollback"
    );
    assert_eq!(effects(&state, true).await, initial);
    assert_eq!(markers(&state).await, claimed);
    drop(v6);
    drop(state);
    let state = staged.state().await;
    let v6 = first_text_effect_open(&state, Some(1)).await.unwrap();
    assert!(
        first_text_effect_complete(&state, &v6, &c1, &first, false)
            .await
            .is_err()
    );
    assert_eq!(effects(&state, true).await, initial);
    let reclaimed = v6.claim(&first).await.unwrap().unwrap();
    assert_eq!(reclaimed.attempts, 1);
    first_text_effect_complete(&state, &v6, &reclaimed, &first, false)
        .await
        .unwrap();
    let first_effect = effects(&state, true).await;
    assert_eq!(first_effect[0].len(), 2);
    assert_eq!(first_effect[1][0][6], Value::Integer(2));
    assert!(
        first_text_effect_admit(&state, &v6, &same_pending)
            .await
            .is_err()
    );
    assert_eq!(
        first_text_effect_admit(&state, &v6, &first).await.unwrap(),
        Preadmission::ExistingTerminal
    );
    assert!(
        first_text_effect_complete(&state, &v6, &reclaimed, &first, false)
            .await
            .is_err()
    );
    assert_eq!(effects(&state, true).await, first_effect);
    assert_eq!(
        first_text_effect_admit(&state, &v6, &second).await.unwrap(),
        Preadmission::InsertedPending
    );
    let c2 = v6.claim(&second).await.unwrap().unwrap();
    assert_eq!(
        first_text_effect_complete(&state, &v6, &c2, &second, true)
            .await
            .unwrap_err()
            .to_string(),
        "synthetic effect-before-terminal rollback"
    );
    assert_eq!(effects(&state, true).await, first_effect);
    first_text_effect_complete(&state, &v6, &c2, &second, false)
        .await
        .unwrap();
    assert_eq!(
        first_text_effect_admit(&state, &v6, &count).await.unwrap(),
        Preadmission::InsertedPending
    );
    let c3 = v6.claim(&count).await.unwrap().unwrap();
    first_text_effect_complete(&state, &v6, &c3, &count, false)
        .await
        .unwrap();
    assert_eq!(effects(&state, false).await, expected);
    let final_effect = effects(&state, true).await;
    drop(v6);
    drop(state);
    let state = staged.state().await;
    let v6 = first_text_effect_open(&state, Some(2)).await.unwrap();
    for event in [&first, &second, &count] {
        assert_eq!(
            first_text_effect_admit(&state, &v6, event).await.unwrap(),
            Preadmission::ExistingTerminal
        );
        assert!(v6.claim(event).await.unwrap().is_none());
    }
    assert_eq!(effects(&state, true).await, final_effect);
    assert_eq!(markers(&state).await.len(), 3);
}

#[tokio::test]
#[ignore = "requires fresh dedicated local PG fixture"]
async fn staged_first_text_effect_v6_actual_pg_differential() {
    use crate::db::inbox::Preadmission;
    use teloxide::types::UpdateKind;
    let ds = std::env::var("TEST_DATABASE_URL").unwrap();
    let url: url::Url = ds.parse().unwrap();
    assert_eq!(url.host_str(), Some("localhost"));
    assert_eq!(url.path(), "/first_text_fixture");
    assert!(
        url.query_pairs()
            .any(|(k, v)| k == "host" && v.starts_with("/srv/cache/tmp/"))
    );
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .connect(&ds)
        .await
        .unwrap();
    crate::db::migrate(&pool).await.unwrap();
    let tmp = tempfile::tempdir().unwrap();
    let staged = Staged::prepare(&tmp.path().join("first-text-pg.db")).await;
    let state = staged.state().await;
    let v6 = first_text_effect_open(&state, None).await.unwrap();
    let first = first_text_effect_update(1201, 21, 1700000010, "first_alias", "first plain text");
    let second = first_text_effect_update(1202, 22, 1700000020, "second_alias", "второй текст");
    for event in [&first, &second] {
        let UpdateKind::Message(msg) = &event.kind else {
            panic!("fixture kind")
        };
        let id = i64::from(event.id.0);
        crate::db::inbox::record_update(
            &pool,
            BOT_ID,
            id,
            "message",
            serde_json::to_value(event).unwrap(),
        )
        .await
        .unwrap();
        let saved = crate::db::telegram::save_update_message(&pool, msg, &state.config, Some(id))
            .await
            .unwrap();
        assert!(saved.inserted && saved.applied);
        crate::db::inbox::mark_done(&pool, BOT_ID, id)
            .await
            .unwrap();
        assert_eq!(
            first_text_effect_admit(&state, &v6, event).await.unwrap(),
            Preadmission::InsertedPending
        );
        let claim = v6.claim(event).await.unwrap().unwrap();
        first_text_effect_complete(&state, &v6, &claim, event, false)
            .await
            .unwrap();
    }
    drop(v6);
    drop(state);
    let parity = assert_parity(&pool, &staged).await;
    assert_eq!(parity["messages"].as_array().unwrap().len(), 2);
    assert_eq!(parity["profiles"].as_array().unwrap().len(), 1);
    assert_eq!(parity["profile_intents"], json!([]));
    assert_eq!(parity["inbox"].as_array().unwrap().len(), 2);
}

fn config() -> crate::config::Config {
    let mut c = crate::config::test_config();
    c.new_user_audit_enabled = false;
    c.chat_retrieval_embeddings_enabled = false;
    c.ask_enabled = false;
    c.community.voice.enabled = false;
    c.voice.asr_shadow_enabled = false;
    c.community.first_comment.enabled = false;
    let chat = c.community.chats.get_mut("main").unwrap();
    chat.ingest = true;
    chat.moderation = false;
    chat.ask = false;
    chat.voice = false;
    chat.stats = false;
    chat.review_destination = false;
    c
}
fn closed_pool() -> PgPool {
    sqlx::postgres::PgPoolOptions::new()
        .acquire_timeout(std::time::Duration::from_millis(100))
        .connect_lazy("postgres://fixture:fixture@127.0.0.1:1/archive_mock_fixture")
        .unwrap()
}
fn pg_state(pool: &PgPool) -> AppState {
    let mut state = AppState::new(pool.clone(), config());
    state.archive_bot_id = Some(BOT_ID);
    state
}
#[derive(Clone)]
struct Staged {
    path: PathBuf,
}
impl Staged {
    async fn prepare(path: &Path) -> Self {
        let db = turso::Builder::new_local(path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        let conn = db.connect().unwrap();
        for ddl in [
            NATIVE_MESSAGES_DDL,
            NATIVE_EDITS_DDL,
            NATIVE_CHAT_USERS_DDL,
            NATIVE_USER_PROFILES_DDL,
            NATIVE_USERNAME_ALIASES_DDL,
            NATIVE_PROFILE_REFRESH_INTENTS_DDL,
            NATIVE_REACTIONS_DDL,
            NATIVE_REACTION_COUNTS_DDL,
            NATIVE_REACTION_EVENT_INDEX_DDL,
            NATIVE_MEMBER_EVENTS_DDL,
            NATIVE_MEMBER_SNAPSHOTS_DDL,
        ] {
            conn.execute(ddl, ()).await.unwrap();
        }
        conn.execute_batch(include_str!(
            "../../../../tools/turso-migration/real-schema/post_comment_jobs_read_dependency.sql"
        ))
        .await
        .unwrap();
        drop(conn);
        drop(db);
        // Initial native archive validates its parent schema and creates
        // actual poll-owned tables/FKs; no duplicate implementation.
        drop(
            TursoArchiveRepository::open(path, CHAT, 0, 0)
                .await
                .unwrap(),
        );
        drop(TursoInbox::open(path).await.unwrap());
        Self {
            path: path.to_owned(),
        }
    }
    async fn state(&self) -> AppState {
        let mut state = AppState::new(closed_pool(), config());
        state.archive_bot_id = Some(BOT_ID);
        state
            .with_staged_archive(
                &self.path,
                CHAT,
                NativeArchiveFloors {
                    message: 0,
                    edit: 0,
                    reaction: 0,
                    member: 0,
                },
            )
            .await
            .expect("verified synthetic native selector")
    }
    async fn inbox_only_state(&self) -> AppState {
        let mut state = AppState::new(closed_pool(), config());
        state.archive_bot_id = Some(BOT_ID);
        state.inbox = InboxStore::Turso(TursoInbox::open(&self.path).await.unwrap());
        state
    }
}
async fn run_handler(
    handler: &Handler,
    update: Update,
    bot: &teloxide::adaptors::DefaultParseMode<Bot>,
    me: &Me,
    state: AppState,
    queue: &ProfileRefreshQueue,
) -> ResponseResult<()> {
    match handler
        .dispatch(dptree::deps![
            update,
            bot.clone(),
            me.clone(),
            state,
            queue.clone()
        ])
        .await
    {
        ControlFlow::Break(result) => result,
        ControlFlow::Continue(_) => panic!("PG production router failed to match"),
    }
}

struct Comparison {
    label: &'static str,
    pg: &'static str,
    turso: &'static str,
    json_columns: &'static [usize],
    timestamp_columns: &'static [usize],
}
// PG is actual independent production writes, never calling a staged
// projection. Compare persisted raw data and deterministic semantic fields;
// exclude wall-clock created/updated/expiry, generated surrogate IDs.
const COMPARISONS: &[Comparison] = &[
    Comparison {
        label: "messages",
        pg: "SELECT coalesce(jsonb_agg(jsonb_build_array(chat_id,message_id,user_id,text,raw_json,(extract(epoch from edited_at)*1000000)::bigint,edit_count,poll_update_id,poll_origin,poll_options,source_channel_id,sender_chat_id,is_automatic_forward::int,has_photo::int,has_video::int,has_document::int,has_audio::int,has_voice::int,has_sticker::int,has_animation::int) ORDER BY chat_id,message_id),'[]') FROM telegram_messages",
        turso: "SELECT chat_id,message_id,user_id,text,raw_json,edited_at,edit_count,poll_update_id,poll_origin,poll_options,source_channel_id,sender_chat_id,is_automatic_forward,has_photo,has_video,has_document,has_audio,has_voice,has_sticker,has_animation FROM telegram_messages ORDER BY chat_id,message_id",
        json_columns: &[4, 9],
        timestamp_columns: &[5],
    },
    Comparison {
        label: "edits",
        pg: "SELECT coalesce(jsonb_agg(jsonb_build_array(chat_id,message_id,old_text,new_text,old_raw_json,new_raw_json,(extract(epoch from edited_at)*1000000)::bigint) ORDER BY chat_id,message_id,edited_at,id),'[]') FROM telegram_message_edits",
        turso: "SELECT chat_id,message_id,old_text,new_text,old_raw_json,new_raw_json,edited_at FROM telegram_message_edits ORDER BY chat_id,message_id,edited_at,id",
        json_columns: &[4, 5],
        timestamp_columns: &[6],
    },
    Comparison {
        label: "reactions",
        pg: "SELECT coalesce(jsonb_agg(jsonb_build_array(chat_id,message_id,user_id,actor_chat_id,old_reactions,new_reactions,raw_json,(extract(epoch from event_at)*1000000)::bigint) ORDER BY id),'[]') FROM telegram_message_reactions",
        turso: "SELECT chat_id,message_id,user_id,actor_chat_id,old_reactions,new_reactions,raw_json,event_at FROM telegram_message_reactions ORDER BY id",
        json_columns: &[4, 5, 6],
        timestamp_columns: &[7],
    },
    Comparison {
        label: "counts",
        pg: "SELECT coalesce(jsonb_agg(jsonb_build_array(chat_id,message_id,reactions,total_count,raw_json,(extract(epoch from event_at)*1000000)::bigint) ORDER BY chat_id,message_id),'[]') FROM telegram_message_reaction_counts",
        turso: "SELECT chat_id,message_id,reactions,total_count,raw_json,event_at FROM telegram_message_reaction_counts ORDER BY chat_id,message_id",
        json_columns: &[2, 4],
        timestamp_columns: &[5],
    },
    Comparison {
        label: "membership",
        pg: "SELECT coalesce(jsonb_agg(jsonb_build_array(chat_id,telegram_user_id,actor_user_id,old_status,new_status,raw_json,(extract(epoch from event_at)*1000000)::bigint) ORDER BY id),'[]') FROM telegram_chat_member_events",
        turso: "SELECT chat_id,telegram_user_id,actor_user_id,old_status,new_status,raw_json,event_at FROM telegram_chat_member_events ORDER BY id",
        json_columns: &[5],
        timestamp_columns: &[6],
    },
    Comparison {
        label: "members_latest",
        pg: "SELECT coalesce(jsonb_agg(jsonb_build_array(chat_id,telegram_user_id,status,is_admin::int,is_present::int,raw_json,(extract(epoch from observed_at)*1000000)::bigint) ORDER BY chat_id,telegram_user_id),'[]') FROM telegram_chat_member_snapshots",
        turso: "SELECT chat_id,telegram_user_id,status,is_admin,is_present,raw_json,observed_at FROM telegram_chat_member_snapshots ORDER BY chat_id,telegram_user_id",
        json_columns: &[5],
        timestamp_columns: &[6],
    },
    Comparison {
        label: "chat_users",
        pg: "SELECT coalesce(jsonb_agg(jsonb_build_array(chat_id,telegram_user_id,message_count,member_status,is_admin::int,is_present::int,(extract(epoch from first_seen_at)*1000000)::bigint,(extract(epoch from last_seen_at)*1000000)::bigint,(extract(epoch from membership_first_confirmed_at)*1000000)::bigint,(extract(epoch from membership_last_confirmed_at)*1000000)::bigint) ORDER BY chat_id,telegram_user_id),'[]') FROM telegram_chat_users",
        turso: "SELECT chat_id,telegram_user_id,message_count,member_status,is_admin,is_present,first_seen_at,last_seen_at,membership_first_confirmed_at,membership_last_confirmed_at FROM telegram_chat_users ORDER BY chat_id,telegram_user_id",
        json_columns: &[],
        timestamp_columns: &[6, 7, 8, 9],
    },
    Comparison {
        label: "profiles",
        pg: "SELECT coalesce(jsonb_agg(jsonb_build_array(telegram_user_id,username,first_name,is_bot::int) ORDER BY telegram_user_id),'[]') FROM telegram_user_profiles",
        turso: "SELECT telegram_user_id,username,first_name,is_bot FROM telegram_user_profiles ORDER BY telegram_user_id",
        json_columns: &[],
        timestamp_columns: &[],
    },
    Comparison {
        label: "poll_answers",
        pg: "SELECT coalesce(jsonb_agg(jsonb_build_array(chat_id,message_id,actor_kind,actor_id,update_id,option_ids,persistent_ids) ORDER BY chat_id,message_id,actor_kind,actor_id),'[]') FROM telegram_poll_answers",
        turso: "SELECT chat_id,message_id,actor_kind,actor_id,update_id,option_ids,persistent_ids FROM telegram_poll_answers ORDER BY chat_id,message_id,actor_kind,actor_id",
        json_columns: &[5, 6],
        timestamp_columns: &[],
    },
    Comparison {
        label: "poll_pending",
        pg: "SELECT coalesce(jsonb_agg(jsonb_build_array(target,seq,event,(rejected_at IS NOT NULL)::int) ORDER BY target,seq),'[]') FROM telegram_poll_inbox",
        turso: "SELECT target,seq,event,rejected_at IS NOT NULL FROM telegram_poll_inbox ORDER BY target,seq",
        json_columns: &[2],
        timestamp_columns: &[],
    },
    Comparison {
        label: "aliases",
        pg: "SELECT coalesce(jsonb_agg(jsonb_build_array(username_normalized,telegram_peer_id,peer_type,source,is_active::int) ORDER BY username_normalized,telegram_peer_id,peer_type,source),'[]') FROM telegram_username_aliases",
        turso: "SELECT username_normalized,telegram_peer_id,peer_type,source,is_active FROM telegram_username_aliases ORDER BY username_normalized,telegram_peer_id,peer_type,source",
        json_columns: &[],
        timestamp_columns: &[],
    },
    Comparison {
        label: "profile_intents",
        pg: "SELECT coalesce(jsonb_agg(jsonb_build_array(instance_id,chat_id,telegram_user_id,revision,attempts,(extract(epoch from next_attempt_at)*1000000)::bigint,completed_revision,(failed_at IS NOT NULL)::int,last_error) ORDER BY instance_id,chat_id,telegram_user_id),'[]') FROM telegram_profile_refresh_intents",
        turso: "SELECT instance_id,chat_id,telegram_user_id,revision,attempts,next_attempt_at,completed_revision,failed_at IS NOT NULL,last_error FROM telegram_profile_refresh_intents ORDER BY instance_id,chat_id,telegram_user_id",
        json_columns: &[],
        timestamp_columns: &[5],
    },
    Comparison {
        label: "post_comments",
        pg: "SELECT coalesce(jsonb_agg(jsonb_build_array(id,discussion_chat_id,discussion_message_id,source_channel_id,source_message_id,cleaned_post_text,status,bot_comment_message_id,(sent_at IS NOT NULL)::int) ORDER BY id),'[]') FROM post_comment_jobs",
        turso: "SELECT id,discussion_chat_id,discussion_message_id,source_channel_id,source_message_id,cleaned_post_text,status,bot_comment_message_id,sent_at IS NOT NULL FROM post_comment_jobs ORDER BY id",
        json_columns: &[],
        timestamp_columns: &[],
    },
    Comparison {
        label: "poll_options",
        pg: "SELECT coalesce(jsonb_agg(jsonb_build_array(chat_id,message_id,persistent_id,service_id,update_id,option_data) ORDER BY chat_id,message_id,persistent_id),'[]') FROM telegram_poll_option_events",
        turso: "SELECT chat_id,message_id,persistent_id,service_id,update_id,option_data FROM telegram_poll_option_events ORDER BY chat_id,message_id,persistent_id",
        json_columns: &[5],
        timestamp_columns: &[],
    },
    Comparison {
        label: "inbox",
        pg: "SELECT coalesce(jsonb_agg(jsonb_build_array(bot_id,update_id,kind,payload,status,attempts,last_error) ORDER BY bot_id,update_id),'[]') FROM telegram_update_inbox",
        turso: "SELECT bot_id,update_id,kind,payload,status,attempts,last_error FROM telegram_update_inbox ORDER BY bot_id,update_id",
        json_columns: &[3],
        timestamp_columns: &[],
    },
];
async fn assert_parity(pool: &PgPool, stage: &Staged) -> Json {
    let db = turso::Builder::new_local(stage.path.to_str().unwrap())
        .build()
        .await
        .unwrap();
    let conn = db.connect().unwrap();
    let mut result = serde_json::Map::new();
    for spec in COMPARISONS {
        let pg: Json = sqlx::query_scalar(spec.pg).fetch_one(pool).await.unwrap();
        let mut rows = conn.query(spec.turso, ()).await.unwrap();
        let mut native = vec![];
        while let Some(row) = rows.next().await.unwrap() {
            let mut cells = vec![];
            for i in 0..row.column_count() {
                cells.push(match row.get_value(i).unwrap() {
                    Value::Null => Json::Null,
                    Value::Integer(n) => json!(n),
                    Value::Text(s) if spec.json_columns.contains(&i) => {
                        serde_json::from_str(&s).unwrap()
                    }
                    Value::Text(s) if spec.timestamp_columns.contains(&i) => {
                        let time = crate::db::turso_time::parse_canonical_timestamp(&s)
                            .expect("canonical imported/native UTC timestamp");
                        json!(time.timestamp_micros())
                    }
                    Value::Text(s) => json!(s),
                    other => panic!("unexpected native field {other:?} for {}", spec.label),
                });
            }
            native.push(Json::Array(cells));
        }
        let native = Json::Array(native);
        assert_eq!(native, pg, "backend mismatch for {}", spec.label);
        result.insert(spec.label.into(), native);
    }
    Json::Object(result)
}

#[tokio::test]
#[ignore = "requires local existing e2e_mock_gate.py mock + disposable PostgreSQL; run scripts/e2e_turso_archive_mock.py"]
async fn mock_archive_pg_and_staged_turso() {
    let url: url::Url = std::env::var("TEST_TELEGRAM_MOCK_URL")
        .unwrap()
        .parse()
        .unwrap();
    assert_eq!(url.scheme(), "http");
    assert_eq!(url.host_str(), Some("127.0.0.1"));
    let ds = std::env::var("TEST_DATABASE_URL").unwrap();
    let pgurl: url::Url = ds.parse().unwrap();
    assert!(matches!(
        pgurl.host_str(),
        Some("127.0.0.1" | "localhost" | "[::1]")
    ));
    assert_eq!(pgurl.path(), "/archive_mock_fixture");
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .connect(&ds)
        .await
        .unwrap();
    crate::db::migrate(&pool).await.unwrap();
    let temp = tempfile::tempdir().unwrap();
    let staged = Staged::prepare(&temp.path().join("archive.db")).await;
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(std::time::Duration::from_secs(8))
        .build()
        .unwrap();
    let bot = Bot::with_client("123456:fixture", client).set_api_url(url.clone());
    let me = bot.get_me().await.unwrap();
    assert_eq!(me.id.0 as i64, BOT_ID);
    let parsed = bot.clone().parse_mode(ParseMode::Html);
    let updates = bot.get_updates().await.unwrap();
    let expected: usize = std::env::var("TEST_TELEGRAM_MOCK_EXPECTED_UPDATES")
        .unwrap()
        .parse()
        .unwrap();
    assert_eq!(updates.len(), expected);
    assert_eq!(updates.len(), 18);
    let supported = &updates[..17];
    let pg_router = crate::app::production_update_router();
    let native_state = staged.state().await;
    let (queue, receiver) = ProfileRefreshQueue::new(32);
    let state = pg_state(&pool);
    for update in &supported[..supported.len() - 2] {
        run_handler(
            &pg_router,
            update.clone(),
            &parsed,
            &me,
            state.clone(),
            &queue,
        )
        .await
        .unwrap();
        run_handler(
            &pg_router,
            update.clone(),
            &parsed,
            &me,
            native_state.clone(),
            &queue,
        )
        .await
        .unwrap();
    }

    // Crash windows: persist durable record only, then record + committed
    // archive but no inbox finish. Reopen PostgreSQL pool and all staged
    // handles. Actual PG startup replay must process both rows.
    let pending = &supported[supported.len() - 2..];
    for update in pending {
        let pg_gate = inbox_gate(&state, update, "message").await.unwrap();
        assert!(matches!(pg_gate, InboxGate::Tracked(BOT_ID)));
        assert!(matches!(
            inbox_gate(&native_state, update, "message").await.unwrap(),
            InboxGate::Tracked(BOT_ID)
        ));
    }
    let teloxide::types::UpdateKind::Message(msg) = &pending[1].kind else {
        panic!("expected after-commit message")
    };
    telegram::save_update_message(&pool, msg, &config(), Some(i64::from(pending[1].id.0)))
        .await
        .unwrap();
    native_state
        .archive_ingress
        .ingest_message(msg, &native_state.config, Some(i64::from(pending[1].id.0)))
        .await
        .unwrap();
    drop(native_state);
    drop(state);
    drop(queue);
    drop(receiver);
    pool.close().await;
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .connect(&ds)
        .await
        .unwrap();
    let state = pg_state(&pool);
    let (queue, _receiver) = ProfileRefreshQueue::new(32);
    let me2 = bot.get_me().await.unwrap();
    assert_eq!(
        replay_pending_inbox(
            parsed.clone(),
            state.clone(),
            queue.clone(),
            #[cfg(feature = "ask")]
            me2.clone()
        )
        .await
        .unwrap(),
        2
    );
    let native_state = staged.state().await;
    assert_eq!(
        native_state
            .inbox
            .pending_updates(BOT_ID, 1000)
            .await
            .unwrap()
            .len(),
        2
    );
    assert_eq!(
        replay_pending_inbox(
            parsed.clone(),
            native_state.clone(),
            queue.clone(),
            #[cfg(feature = "ask")]
            me2.clone()
        )
        .await
        .unwrap(),
        2
    );
    assert!(
        native_state
            .inbox
            .pending_updates(BOT_ID, 1000)
            .await
            .unwrap()
            .is_empty()
    );
    drop(native_state);

    let before = assert_parity(&pool, &staged).await;
    assert_eq!(before["messages"].as_array().unwrap().len(), 4);
    assert_eq!(before["edits"].as_array().unwrap().len(), 1);
    assert_eq!(before["reactions"].as_array().unwrap().len(), 1);
    assert_eq!(before["counts"].as_array().unwrap().len(), 1);
    assert_eq!(before["membership"].as_array().unwrap().len(), 2);
    assert_eq!(before["poll_answers"].as_array().unwrap().len(), 1);
    assert_eq!(before["poll_pending"].as_array().unwrap().len(), 0);
    assert_eq!(before["messages"][0][3], "after edit");
    assert_eq!(before["messages"][1][4]["poll"]["total_voter_count"], 5);
    assert_eq!(before["poll_answers"][0][5], json!([1]));
    assert_eq!(before["members_latest"][0][2], "left");
    assert_eq!(before["inbox"].as_array().unwrap().len(), 11);
    assert_eq!(before["inbox"][9][5], 1);
    assert_eq!(before["inbox"][10][5], 1);

    assert!(
        before["inbox"]
            .as_array()
            .unwrap()
            .iter()
            .all(|r| r[4] == "done")
    );

    // A restart before offset confirmation re-fetches from offset zero.
    // Both lanes use real local Bot API getUpdates, not a local fake Update
    // serializer. Poll inbox and general inbox independently deduplicate.
    let rounds: usize = std::env::var("TEST_TELEGRAM_MOCK_REDELIVERY_ROUNDS")
        .unwrap()
        .parse()
        .unwrap();
    assert!((1..=100).contains(&rounds));
    for _ in 0..rounds {
        let native_state = staged.state().await;
        let redo = bot.get_updates().await.unwrap();
        assert_eq!(redo, updates);
        for update in redo.into_iter().take(supported.len()) {
            run_handler(
                &pg_router,
                update.clone(),
                &parsed,
                &me2,
                state.clone(),
                &queue,
            )
            .await
            .unwrap();
            run_handler(
                &pg_router,
                update,
                &parsed,
                &me2,
                native_state.clone(),
                &queue,
            )
            .await
            .unwrap();
        }
        drop(native_state);
        let after = assert_parity(&pool, &staged).await;
        assert_eq!(before, after);
    }

    // A real mock URL-bearing update hits a native-only unsupported input
    // and must retain pending state instead of claiming archive success.
    let rejected = Staged::prepare(&temp.path().join("unsupported.db")).await;
    let rejected_state = rejected.state().await;
    assert!(
        run_handler(
            &pg_router,
            updates[17].clone(),
            &parsed,
            &me2,
            rejected_state.clone(),
            &queue
        )
        .await
        .is_err()
    );
    let pending = rejected_state
        .inbox
        .pending_updates(BOT_ID, 10)
        .await
        .unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].update_id, i64::from(updates[17].id.0));
    // Explicit command branch must never reach actual PG command/send.
    let mut command = serde_json::to_value(&updates[0]).unwrap();
    command["update_id"] = json!(990123);
    command["message"]["text"] = json!("/me");
    let command = serde_json::from_value(command).unwrap();
    assert!(
        run_handler(
            &pg_router,
            command,
            &parsed,
            &me2,
            rejected_state.clone(),
            &queue
        )
        .await
        .is_err()
    );
    // The state installation and newly derived inbox are the exact same
    // selected Arc, not a separately opened handle or merely the same file.
    let derived = rejected_state.archive_ingress.bound_inbox();
    let (InboxStore::Turso(bound), InboxStore::Turso(derived)) = (&rejected_state.inbox, &derived)
    else {
        panic!("expected selected native inbox pair");
    };
    assert!(std::sync::Arc::ptr_eq(bound, derived));
    assert!(
        rejected_state
            .archive_ingress
            .check_binding(&rejected_state.inbox, rejected_state.archive_bot_id)
            .is_ok()
    );
    // Native archive/inbox identities cannot be changed independently.
    let mut mismatch = rejected_state.clone();
    mismatch.inbox = InboxStore::Postgres(closed_pool());
    assert!(
        run_handler(
            &pg_router,
            updates[0].clone(),
            &parsed,
            &me2,
            mismatch,
            &queue
        )
        .await
        .is_err()
    );
    let mut mismatch_bot = rejected_state.clone();
    mismatch_bot.archive_bot_id = Some(BOT_ID + 1);
    assert!(
        run_handler(
            &pg_router,
            updates[0].clone(),
            &parsed,
            &me2,
            mismatch_bot,
            &queue
        )
        .await
        .is_err()
    );
    drop(rejected_state);
    {
        let db = turso::Builder::new_local(rejected.path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        let conn = db.connect().unwrap();
        let mut rows = conn
            .query("SELECT count(*) FROM telegram_messages", ())
            .await
            .unwrap();
        assert_eq!(
            rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
            0
        );
    }

    // Two concurrent calls to the actual handler graph with the same
    // mock-delivered update share one native state/DB and delivery guard.
    // This qualifies the single-process duplicate case, not scheduler or
    // multiple-process semantics.
    let concurrent = Staged::prepare(&temp.path().join("concurrent.db")).await;
    let concurrent_state = concurrent.state().await;
    let (a, b) = tokio::join!(
        run_handler(
            &pg_router,
            updates[0].clone(),
            &parsed,
            &me2,
            concurrent_state.clone(),
            &queue
        ),
        run_handler(
            &pg_router,
            updates[0].clone(),
            &parsed,
            &me2,
            concurrent_state.clone(),
            &queue
        )
    );
    a.unwrap();
    b.unwrap();
    assert!(
        concurrent_state
            .inbox
            .pending_updates(BOT_ID, 10)
            .await
            .unwrap()
            .is_empty()
    );
    drop(concurrent_state);
    {
        let db = turso::Builder::new_local(concurrent.path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        let conn = db.connect().unwrap();
        let mut rows = conn
            .query("SELECT count(*) FROM telegram_messages", ())
            .await
            .unwrap();
        assert_eq!(
            rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
            1
        );
        drop(rows);
        let mut rows = conn
            .query(
                "SELECT count(*) FROM telegram_update_inbox WHERE status='done'",
                (),
            )
            .await
            .unwrap();
        assert_eq!(
            rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
            1
        );
    }

    // Explicit known production wiring gate: selecting only the Turso
    // inbox does NOT switch real reaction persistence. Prove the current
    // production route fails closed with no PG available and retains a
    // pending retry row instead of claiming native runtime success.
    let blocked = Staged::prepare(&temp.path().join("blocked-config.db")).await;
    let mut cfg = config();
    cfg.chat_retrieval_embeddings_enabled = true;
    let mut bad = AppState::new(closed_pool(), cfg);
    bad.archive_bot_id = Some(BOT_ID);
    assert!(
        bad.with_staged_archive(
            &blocked.path,
            CHAT,
            NativeArchiveFloors {
                message: 0,
                edit: 0,
                reaction: 0,
                member: 0,
            }
        )
        .await
        .is_err()
    );
    {
        let db = turso::Builder::new_local(blocked.path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        let conn = db.connect().unwrap();
        conn.execute(
            "CREATE TABLE telegram_message_embeddings_gemma2 (id INTEGER PRIMARY KEY)",
            (),
        )
        .await
        .unwrap();
    }
    let mut bad = AppState::new(closed_pool(), config());
    bad.archive_bot_id = Some(BOT_ID);
    assert!(
        bad.with_staged_archive(
            &blocked.path,
            CHAT,
            NativeArchiveFloors {
                message: 0,
                edit: 0,
                reaction: 0,
                member: 0,
            }
        )
        .await
        .is_err()
    );

    let unwired = Staged::prepare(&temp.path().join("unwired.db")).await;
    let state = unwired.inbox_only_state().await;
    let reaction = updates
        .iter()
        .find(|u| matches!(u.kind, teloxide::types::UpdateKind::MessageReaction(_)))
        .unwrap()
        .clone();
    assert!(
        run_handler(
            &pg_router,
            reaction.clone(),
            &parsed,
            &me2,
            state.clone(),
            &queue
        )
        .await
        .is_err()
    );
    let pending = state.inbox.pending_updates(BOT_ID, 10).await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].update_id, i64::from(reaction.id.0));
    eprintln!(
        "PASS actual production archive graph with explicit native selector; PG default and inbox-only rejection preserved"
    );
}

fn disposable_pg_url() -> String {
    let ds = std::env::var("TEST_DATABASE_URL").unwrap();
    let pgurl: url::Url = ds.parse().unwrap();
    assert!(matches!(
        pgurl.host_str(),
        Some("127.0.0.1" | "localhost" | "[::1]")
    ));
    assert_eq!(pgurl.path(), "/archive_mock_fixture");
    ds
}

#[tokio::test]
#[ignore = "requires fresh dedicated local PG, called by combined mock runner before actual source SQL fixtures"]
async fn mock_archive_combined_seed_pg() {
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .connect(&disposable_pg_url())
        .await
        .unwrap();
    crate::db::migrate(&pool).await.unwrap();
    let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM telegram_messages")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(
        rows, 0,
        "combined oracle must be a fresh synthetic database"
    );
}

fn import_config() -> crate::config::Config {
    let mut cfg = config();
    cfg.discussion_chat_id = -1004242;
    cfg.community.chats.get_mut("main").unwrap().id = -1004242;
    cfg.chat_registry = crate::community::ChatRegistry::new(&cfg.community).unwrap();
    cfg
}
const IMPORT_CHAT: i64 = -1004242;
fn imported_floors(with_url: bool, with_derived: bool) -> NativeArchiveFloors {
    NativeArchiveFloors {
        message: if with_derived {
            7
        } else if with_url {
            6
        } else {
            4
        },
        edit: 3,
        reaction: 8,
        member: 6,
    }
}
async fn imported_state(
    stage: &Staged,
    bot_id: i64,
    with_url: bool,
    with_derived: bool,
) -> AppState {
    let mut state = AppState::new(closed_pool(), import_config());
    state.archive_bot_id = Some(bot_id);
    if with_derived {
        state
            .with_staged_archive_derived(
                &stage.path,
                IMPORT_CHAT,
                imported_floors(with_url, true),
                5,
            )
            .await
            .unwrap()
    } else {
        state
            .with_staged_archive(&stage.path, IMPORT_CHAT, imported_floors(with_url, false))
            .await
            .unwrap()
    }
}
fn imported_pg_state(pool: &PgPool, bot_id: i64) -> AppState {
    let mut state = AppState::new(pool.clone(), import_config());
    state.archive_bot_id = Some(bot_id);
    state
}

// Physical historical rows which should not be touched by new typed
// archive events. Keep exact native column values including raw serialized
// JSON/timestamps and surrogate identities, not just summary counts.
// Imported profiles/chat_users can legitimately change through real
// observations, and inbox terminal rows can be pruned per PG retention.
async fn historical_archive_snapshot(path: &Path, with_url: bool, with_derived: bool) -> Json {
    let db = turso::Builder::new_local(path.to_str().unwrap())
        .build()
        .await
        .unwrap();
    let conn = db.connect().unwrap();
    let mut result = serde_json::Map::new();
    let mut queries = vec![
        (
            "messages",
            if with_url {
                "SELECT * FROM telegram_messages WHERE id<=6 ORDER BY id"
            } else {
                "SELECT * FROM telegram_messages WHERE id<=4 ORDER BY id"
            },
        ),
        (
            "edits",
            "SELECT * FROM telegram_message_edits WHERE id<=3 ORDER BY id",
        ),
        (
            "reactions",
            "SELECT * FROM telegram_message_reactions WHERE id<=8 ORDER BY id",
        ),
        (
            "members",
            "SELECT * FROM telegram_chat_member_events WHERE id<=6 ORDER BY id",
        ),
        (
            "poll_answers",
            "SELECT * FROM telegram_poll_answers WHERE message_id=101 ORDER BY actor_kind,actor_id",
        ),
        (
            "poll_options",
            "SELECT * FROM telegram_poll_option_events WHERE message_id=101 ORDER BY persistent_id",
        ),
        (
            "legacy_poll_inbox",
            "SELECT * FROM telegram_poll_inbox WHERE seq IN(31,32) ORDER BY target,seq",
        ),
        (
            "comment_read_dependency",
            "SELECT * FROM post_comment_jobs ORDER BY id",
        ),
    ];
    if with_url {
        queries.extend([("historical_url_evidence","SELECT * FROM telegram_message_url_evidence WHERE message_id IN(201,202) ORDER BY message_id,parser_version,source,item_index"),
            ("historical_url_runs","SELECT * FROM telegram_message_url_evidence_runs WHERE message_id IN(201,202) ORDER BY message_id,parser_version")]);
    }
    if with_derived {
        queries.extend([
            (
                "historical_qr_jobs",
                "SELECT * FROM telegram_qr_scan_jobs WHERE message_id IN(201,202) ORDER BY id",
            ),
            (
                "historical_ready_vector",
                "SELECT * FROM telegram_message_embeddings_gemma2 WHERE message_id=201",
            ),
        ]);
    }
    for (name, sql) in queries {
        let mut rows = conn.query(sql, ()).await.unwrap();
        let mut table = vec![];
        while let Some(row) = rows.next().await.unwrap() {
            let mut cells = vec![];
            for i in 0..row.column_count() {
                cells.push(match row.get_value(i).unwrap() {
                    Value::Null => Json::Null,
                    Value::Integer(n) => json!(n),
                    Value::Text(s) => json!(s),
                    value => panic!("unsupported fixture historical column: {value:?}"),
                });
            }
            table.push(Json::Array(cells));
        }
        result.insert(name.into(), Json::Array(table));
    }
    Json::Object(result)
}

async fn compare_url_projection(
    pool: &PgPool,
    conn: &turso::Connection,
    chat_id: i64,
) -> (Vec<Json>, Vec<Json>) {
    let pg_urls:Vec<Json>=sqlx::query_scalar("SELECT jsonb_build_array(message_id,parser_version,item_index,kind,source,target_sha256,host,display_hint,privacy_sensitive::int,qr_relation) FROM telegram_message_url_evidence WHERE chat_id=$1 ORDER BY message_id,parser_version,source,item_index").bind(chat_id).fetch_all(pool).await.unwrap();
    let pg_runs:Vec<Json>=sqlx::query_scalar("SELECT jsonb_build_array(message_id,parser_version,source_fingerprint,target_count) FROM telegram_message_url_evidence_runs WHERE chat_id=$1 ORDER BY message_id,parser_version").bind(chat_id).fetch_all(pool).await.unwrap();
    let mut evidence = Vec::new();
    let mut runs = Vec::new();
    for (query, out) in [
        (
            "SELECT message_id,parser_version,item_index,kind,source,target_sha256,host,display_hint,privacy_sensitive,qr_relation FROM telegram_message_url_evidence WHERE chat_id=? ORDER BY message_id,parser_version,source,item_index",
            &mut evidence,
        ),
        (
            "SELECT message_id,parser_version,source_fingerprint,target_count FROM telegram_message_url_evidence_runs WHERE chat_id=? ORDER BY message_id,parser_version",
            &mut runs,
        ),
    ] {
        let mut rows = conn.query(query, (chat_id,)).await.unwrap();
        while let Some(row) = rows.next().await.unwrap() {
            let mut cells = Vec::new();
            for i in 0..row.column_count() {
                cells.push(match row.get_value(i).unwrap() {
                    Value::Null => Json::Null,
                    Value::Integer(v) => json!(v),
                    Value::Text(v) => json!(v),
                    other => panic!("unexpected imported URL field {other:?}"),
                });
            }
            out.push(Json::Array(cells));
        }
    }
    assert_eq!(evidence, pg_urls);
    assert_eq!(runs, pg_runs);
    (evidence, runs)
}
async fn compare_imported_url_closed(pool: &PgPool, stage: &Staged) -> (Vec<Json>, Vec<Json>) {
    let db = turso::Builder::new_local(stage.path.to_str().unwrap())
        .build()
        .await
        .unwrap();
    let conn = db.connect().unwrap();
    compare_url_projection(pool, &conn, IMPORT_CHAT).await
}

async fn compare_imported_derived_closed(pool: &PgPool, stage: &Staged) -> (Vec<Json>, Vec<Json>) {
    let pg_qr:Vec<Json>=sqlx::query_scalar("SELECT jsonb_build_array(id,message_id,file_id,file_unique_id,status,attempts,lease_generation,(lease_expires_at IS NOT NULL)::int,reference_count,error_kind) FROM telegram_qr_scan_jobs WHERE chat_id=$1 ORDER BY id").bind(IMPORT_CHAT).fetch_all(pool).await.unwrap();
    let pg_vectors:Vec<Json>=sqlx::query_scalar("SELECT jsonb_build_array(message_id,embedding::text,embedding_model,status,attempts,lease_reclaim_count,(processing_started_at IS NOT NULL)::int,(lease_expires_at IS NOT NULL)::int,error_kind) FROM telegram_message_embeddings_gemma2 WHERE chat_id=$1 ORDER BY message_id").bind(IMPORT_CHAT).fetch_all(pool).await.unwrap();
    let db = turso::Builder::new_local(stage.path.to_str().unwrap())
        .build()
        .await
        .unwrap();
    let conn = db.connect().unwrap();
    let mut qr = Vec::new();
    let mut vectors = Vec::new();
    for (query, out) in [
        (
            "SELECT id,message_id,file_id,file_unique_id,status,attempts,lease_generation,lease_expires_at IS NOT NULL,reference_count,error_kind FROM telegram_qr_scan_jobs WHERE chat_id=? ORDER BY id",
            &mut qr,
        ),
        (
            "SELECT message_id,embedding,embedding_model,status,attempts,lease_reclaim_count,processing_started_at IS NOT NULL,lease_expires_at IS NOT NULL,error_kind FROM telegram_message_embeddings_gemma2 WHERE chat_id=? ORDER BY message_id",
            &mut vectors,
        ),
    ] {
        let mut rows = conn.query(query, (IMPORT_CHAT,)).await.unwrap();
        while let Some(row) = rows.next().await.unwrap() {
            let mut cells = Vec::new();
            for i in 0..row.column_count() {
                cells.push(match row.get_value(i).unwrap() {
                    Value::Null => Json::Null,
                    Value::Integer(v) => json!(v),
                    Value::Text(v) => json!(v),
                    other => panic!("unexpected QR/Gemma2 fixture cell {other:?}"),
                });
            }
            out.push(Json::Array(cells));
        }
    }
    let mut floor = conn
        .query(
            "SELECT seq FROM sqlite_sequence WHERE name='telegram_qr_scan_jobs'",
            (),
        )
        .await
        .unwrap();
    assert_eq!(
        floor.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
        5,
        "disabled worker stage must preserve QR source allocator floor"
    );
    assert_eq!(qr, pg_qr);
    assert_eq!(vectors, pg_vectors);
    (qr, vectors)
}

#[tokio::test]
#[ignore = "requires actual combined native artifact, seeded disposable PG oracle and existing local Bot API mock"]
async fn mock_archive_combined_import_runtime() {
    let with_url = std::env::var("TEST_TURSO_COMBINED_URL").as_deref() == Ok("1");
    let with_derived = std::env::var("TEST_TURSO_COMBINED_DERIVED").as_deref() == Ok("1");
    assert!(!with_derived || with_url);
    let ds = disposable_pg_url();
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .connect(&ds)
        .await
        .unwrap();
    let source = PathBuf::from(
        std::env::var_os("TEST_TURSO_COMBINED_ARCHIVE_PATH").expect("closed combined fixture path"),
    );
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("combined-import.db");
    std::fs::copy(&source, &path).unwrap();
    for suffix in ["-wal", "-shm"] {
        let sidecar = |p: &Path| {
            let mut name = p.as_os_str().to_os_string();
            name.push(suffix);
            PathBuf::from(name)
        };
        let side = sidecar(&source);
        if side.is_file() {
            std::fs::copy(side, sidecar(&path)).unwrap();
        }
    }
    let stage = Staged { path };
    let historical = historical_archive_snapshot(&stage.path, with_url, with_derived).await;
    assert_eq!(
        historical["messages"].as_array().unwrap().len(),
        if with_url { 4 } else { 2 }
    );
    if with_url {
        let (urls, runs) = compare_imported_url_closed(&pool, &stage).await;
        assert_eq!(urls.len(), 2);
        assert_eq!(runs.len(), 2);
    }
    assert_eq!(historical["edits"].as_array().unwrap().len(), 1);
    assert_eq!(historical["reactions"].as_array().unwrap().len(), 4);
    assert_eq!(historical["members"].as_array().unwrap().len(), 4);

    if with_derived {
        let (qr, vectors) = compare_imported_derived_closed(&pool, &stage).await;
        assert_eq!(qr.len(), 3);
        assert_eq!(vectors.len(), 2);
        assert!(
            qr.iter()
                .any(|r| r[1] == 203 && r[4] == "pending" && r[6] == 0)
        );
        assert!(
            vectors
                .iter()
                .any(|r| r[0] == 203 && r[3] == "retry_wait" && r[4] == 2)
        );
        let mut ordinary = AppState::new(closed_pool(), import_config());
        ordinary.archive_bot_id = Some(BOT_ID);
        assert!(
            ordinary
                .with_staged_archive(&stage.path, IMPORT_CHAT, imported_floors(true, true))
                .await
                .is_err(),
            "ordinary selector cannot accept derived tables"
        );
        let mut unsafe_cfg = import_config();
        unsafe_cfg.chat_retrieval_embeddings_enabled = true;
        let mut unsupported = AppState::new(closed_pool(), unsafe_cfg);
        unsupported.archive_bot_id = Some(BOT_ID);
        assert!(
            unsupported
                .with_staged_archive_derived(
                    &stage.path,
                    IMPORT_CHAT,
                    imported_floors(true, true),
                    5
                )
                .await
                .is_err(),
            "staged revision selector cannot enable an embedding worker"
        );
    }
    // Independent PG oracle has been migrated then seeded from the exact
    // authoritative source fixtures (not native projection or import code).
    let before = assert_parity(&pool, &stage).await;
    assert_eq!(before["inbox"].as_array().unwrap().len(), 4);
    let legacy_pending = &before["inbox"][0];
    assert_eq!(legacy_pending[0], 7001);
    assert_eq!(legacy_pending[1], 21);
    assert_eq!(legacy_pending[3]["id"].as_u64(), Some(9007199254740993));
    assert_eq!(legacy_pending[4], "pending");
    assert_eq!(legacy_pending[5], 2);
    // Exact deployed PVO authored-content predicate sees ordinary archive
    // content only, not membership history. Native moderation consumer is
    // intentionally still blocked, but its source row/flags compare exactly.
    // The only SQL fragment is the pinned internal PVO predicate; values remain bound.
    let pvo_sql = format!(
        "SELECT count(*) FROM public.telegram_messages WHERE chat_id=$1 AND user_id=$2 AND ({})",
        telegram::AUTHORED_CONTENT_SQL
    );
    let authored_before: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(pvo_sql.as_str()))
        .bind(IMPORT_CHAT)
        .bind(7002i64)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(
        authored_before,
        if with_derived {
            3
        } else if with_url {
            2
        } else {
            1
        }
    );

    let url: url::Url = std::env::var("TEST_TELEGRAM_MOCK_URL")
        .unwrap()
        .parse()
        .unwrap();
    assert_eq!(url.scheme(), "http");
    assert_eq!(url.host_str(), Some("127.0.0.1"));
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(std::time::Duration::from_secs(8))
        .build()
        .unwrap();
    let bot = Bot::with_client("123456:fixture", client).set_api_url(url);
    let me = bot.get_me().await.unwrap();
    let bot_id = AppState::verified_bot_id(me.id.0).unwrap();
    assert_eq!(bot_id, BOT_ID);
    let parsed = bot.clone().parse_mode(ParseMode::Html);
    let native = imported_state(&stage, bot_id, with_url, with_derived).await;
    let pg = imported_pg_state(&pool, bot_id);
    let (queue, receiver) = ProfileRefreshQueue::new(32);
    assert_eq!(
        native
            .inbox
            .pending_updates(bot_id, 100)
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        pg.inbox.pending_updates(bot_id, 100).await.unwrap().len(),
        1
    );
    assert_eq!(
        replay_pending_inbox(
            parsed.clone(),
            native.clone(),
            queue.clone(),
            #[cfg(feature = "ask")]
            me.clone()
        )
        .await
        .unwrap(),
        1
    );
    assert_eq!(
        replay_pending_inbox(
            parsed.clone(),
            pg.clone(),
            queue.clone(),
            #[cfg(feature = "ask")]
            me.clone()
        )
        .await
        .unwrap(),
        1
    );
    assert!(
        native
            .inbox
            .pending_updates(bot_id, 100)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        native.inbox.pending_updates(7001, 10).await.unwrap()[0].payload["id"].as_u64(),
        Some(9007199254740993)
    );
    drop(native);
    let replayed = assert_parity(&pool, &stage).await;
    // Existing retention contract prunes expired terminal legacy rows,
    // globally for this dedicated DB, matching PG. Legacy pending remains.
    assert_eq!(replayed["inbox"].as_array().unwrap().len(), 2);
    assert_eq!(&replayed["inbox"][0], legacy_pending);
    assert_eq!(replayed["inbox"][1][0], BOT_ID);
    assert_eq!(replayed["inbox"][1][1], 990001);
    assert_eq!(replayed["inbox"][1][4], "done");
    assert_eq!(replayed["inbox"][1][5], 1);
    {
        let db = turso::Builder::new_local(stage.path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        let conn = db.connect().unwrap();
        let mut rows = conn
            .query(
                "SELECT id FROM telegram_messages WHERE chat_id=? AND message_id=9901",
                (IMPORT_CHAT,),
            )
            .await
            .unwrap();
        assert_eq!(
            rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
            if with_derived {
                8
            } else if with_url {
                7
            } else {
                5
            }
        );
    }
    let pg_id: i64 =
        sqlx::query_scalar("SELECT id FROM telegram_messages WHERE chat_id=$1 AND message_id=9901")
            .bind(IMPORT_CHAT)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(
        pg_id,
        if with_derived {
            8
        } else if with_url {
            7
        } else {
            5
        }
    );
    assert_eq!(
        historical_archive_snapshot(&stage.path, with_url, with_derived).await,
        historical
    );

    let router = crate::app::production_update_router();
    let updates = bot.get_updates().await.unwrap();
    let expected: usize = std::env::var("TEST_TELEGRAM_MOCK_EXPECTED_UPDATES")
        .unwrap()
        .parse()
        .unwrap();
    assert_eq!(updates.len(), expected);
    assert_eq!(expected, if with_derived { 15 } else { 12 });
    let supported = if with_derived {
        expected - 2
    } else {
        expected - 1
    };
    let native = imported_state(&stage, bot_id, with_url, with_derived).await;
    for (index, update) in updates[..supported].iter().enumerate() {
        run_handler(&router, update.clone(), &parsed, &me, pg.clone(), &queue)
            .await
            .unwrap();
        run_handler(
            &router,
            update.clone(),
            &parsed,
            &me,
            native.clone(),
            &queue,
        )
        .await
        .unwrap();
        if with_url && index == 0 {
            let db = native.native_archive_database().unwrap();
            let conn = db.connect().unwrap();
            let (urls, _) = compare_url_projection(&pool, &conn, IMPORT_CHAT).await;
            assert!(
                urls.iter()
                    .any(|r| r[0] == 9902 && r[4] == "telegram_entity")
            );
        }
    }
    if with_url {
        // Actual native selected archive scope: synthetic successful Telegram
        // acknowledgment (transport already qualified independently), same
        // source import and persisted text_link then ordered edit to plain.
        use crate::telegram::archive::{committed, public, scope};
        use teloxide::types::ChatId;
        let ack:Message=serde_json::from_value(json!({"message_id":9905,"date":1767225710,"chat":{"id":IMPORT_CHAT,"type":"supergroup","title":"Synthetic"},"from":{"id":BOT_ID,"first_name":"Mock","is_bot":true},"text":"community link","entities":[{"type":"text_link","offset":10,"length":4,"url":"https://t.me/+SyntheticFixtureInvite"}]})).unwrap();
        let mut wire = serde_json::to_value(&ack).unwrap();
        wire["text"] = json!("plain outgoing revision");
        wire["entities"] = json!([]);
        wire["edit_date"] = json!(1767225711);
        let edit: Message = serde_json::from_value(wire).unwrap();
        for state in [&pg, &native] {
            scope(state, async {
                public(ChatId(IMPORT_CHAT), async { Ok::<_, ()>(ack.clone()) })
                    .await
                    .unwrap();
                assert!(committed().await);
                public(ChatId(IMPORT_CHAT), async { Ok::<_, ()>(edit.clone()) })
                    .await
                    .unwrap();
                assert!(committed().await);
                public(ChatId(IMPORT_CHAT), async { Ok::<_, ()>(edit.clone()) })
                    .await
                    .unwrap();
                assert!(committed().await);
            })
            .await;
        }
        scope(&native, async {
            public(ChatId(IMPORT_CHAT), async { Ok::<_, ()>(ack.clone()) })
                .await
                .unwrap();
            assert!(
                !committed().await,
                "stale outgoing original cannot certify newer edit"
            );
        })
        .await;
    }
    drop(native);
    let live = assert_parity(&pool, &stage).await;
    assert_eq!(
        live["messages"].as_array().unwrap().len(),
        if with_derived {
            10
        } else if with_url {
            8
        } else {
            5
        }
    );
    assert_eq!(
        live["edits"].as_array().unwrap().len(),
        if with_derived {
            4
        } else if with_url {
            3
        } else {
            2
        }
    );
    let live_urls = if with_url {
        let (urls, runs) = compare_imported_url_closed(&pool, &stage).await;
        assert_eq!(urls.len(), if with_derived { 4 } else { 2 });
        if with_derived {
            assert!(runs.iter().any(|r| r[0] == 203 && r[3] == 1));
            assert!(runs.iter().any(|r| r[0] == 9906 && r[3] == 1));
        }
        assert!(runs.iter().any(|r| r[0] == 9902 && r[3] == 0));
        assert!(runs.iter().any(|r| r[0] == 9905 && r[3] == 0));
        Some((urls, runs))
    } else {
        None
    };
    let live_derived = if with_derived {
        let (qr, vectors) = compare_imported_derived_closed(&pool, &stage).await;
        assert_eq!(qr.len(), 3, "disabled workers cannot create new QR jobs");
        assert_eq!(
            vectors.len(),
            1,
            "edited imported retry vector invalidated, old ready vector preserved"
        );
        assert!(qr.iter().any(|r| r[1] == 203
            && r[4] == "failed"
            && r[6] == 1
            && r[9] == "message_media_superseded"));
        assert!(vectors.iter().any(|r| r[0] == 201 && r[3] == "ready"));
        Some((qr, vectors))
    } else {
        None
    };
    assert_eq!(live["reactions"].as_array().unwrap().len(), 5);
    assert_eq!(live["membership"].as_array().unwrap().len(), 5);
    let user7002 = live["chat_users"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row[1] == 7002)
        .unwrap();
    assert_eq!(
        user7002[2], 2,
        "membership events must not manufacture message activity"
    );
    assert_eq!(
        user7002[3], "left",
        "stale whole-second member event must preserve precise latest snapshot"
    );
    let authored_after: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(pvo_sql.as_str()))
        .bind(IMPORT_CHAT)
        .bind(7002i64)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(authored_after, authored_before);
    assert_eq!(
        historical_archive_snapshot(&stage.path, with_url, with_derived).await,
        historical
    );

    // Reopen both lanes and restart before offset confirmation. Production
    // replay now finds no native/PG pending rows for mock bot. All previously
    // handled supported events re-delivered by actual HTTP remain idempotent.
    drop(pg);
    drop(queue);
    drop(receiver);
    pool.close().await;
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .connect(&ds)
        .await
        .unwrap();
    let pg = imported_pg_state(&pool, bot_id);
    let (queue, _receiver) = ProfileRefreshQueue::new(32);
    let me2 = bot.get_me().await.unwrap();
    let native = imported_state(&stage, bot_id, with_url, with_derived).await;
    assert_eq!(
        replay_pending_inbox(
            parsed.clone(),
            native.clone(),
            queue.clone(),
            #[cfg(feature = "ask")]
            me2.clone()
        )
        .await
        .unwrap(),
        0
    );
    assert_eq!(
        replay_pending_inbox(
            parsed.clone(),
            pg.clone(),
            queue.clone(),
            #[cfg(feature = "ask")]
            me2.clone()
        )
        .await
        .unwrap(),
        0
    );
    drop(native);
    let rounds: usize = std::env::var("TEST_TELEGRAM_MOCK_REDELIVERY_ROUNDS")
        .unwrap()
        .parse()
        .unwrap();
    assert!((1..=100).contains(&rounds));
    for _ in 0..rounds {
        let native = imported_state(&stage, bot_id, with_url, with_derived).await;
        let redo = bot.get_updates().await.unwrap();
        assert_eq!(redo, updates);
        for update in redo.into_iter().take(supported) {
            run_handler(&router, update.clone(), &parsed, &me2, pg.clone(), &queue)
                .await
                .unwrap();
            run_handler(&router, update, &parsed, &me2, native.clone(), &queue)
                .await
                .unwrap();
        }
        drop(native);
        assert_eq!(assert_parity(&pool, &stage).await, live);
        if let Some(ref expected) = live_urls {
            assert_eq!(&compare_imported_url_closed(&pool, &stage).await, expected);
        }
        if let Some(ref expected) = live_derived {
            assert_eq!(
                &compare_imported_derived_closed(&pool, &stage).await,
                expected
            );
        }
    }
    // Archive-only native selector must not accept unsupported membership
    // service messages until their additional evidence effects are ported.
    // This is a separate negative, not part of successful parity claims.
    let native = imported_state(&stage, bot_id, with_url, with_derived).await;
    for unsupported in &updates[supported..] {
        assert!(
            run_handler(
                &router,
                unsupported.clone(),
                &parsed,
                &me2,
                native.clone(),
                &queue
            )
            .await
            .is_err()
        );
    }
    let pending = native.inbox.pending_updates(bot_id, 10).await.unwrap();
    assert_eq!(pending.len(), expected - supported);
    for (row, update) in pending.iter().zip(&updates[supported..]) {
        assert_eq!(row.update_id, i64::from(update.id.0));
    }
    drop(native);
    let db = turso::Builder::new_local(stage.path.to_str().unwrap())
        .build()
        .await
        .unwrap();
    let conn = db.connect().unwrap();
    let mut rows = conn
        .query(
            "SELECT count(*) FROM telegram_messages WHERE chat_id=? AND message_id=9904",
            (IMPORT_CHAT,),
        )
        .await
        .unwrap();
    assert_eq!(
        rows.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
        0
    );
    drop(rows);
    drop(conn);
    drop(db);
    if let Some(ref expected) = live_derived {
        assert_eq!(
            &compare_imported_derived_closed(&pool, &stage).await,
            expected
        );
    }
    assert_eq!(
        historical_archive_snapshot(&stage.path, with_url, with_derived).await,
        historical
    );
    eprintln!(
        "PASS actual combined PG-source native selector runtime; legacy pending isolated, expected retention, PVO archive inputs preserved; URL-enabled={with_url}, derived-enabled={with_derived}; unsupported events pending"
    );
}

#[tokio::test]
async fn staged_confirmed_text_fence_requires_exact_public_archive_row() {
    use crate::telegram::archive::{committed, public, scope};
    use teloxide::types::ChatId;
    let tmp = tempfile::tempdir().unwrap();
    let staged = Staged::prepare(&tmp.path().join("confirmed.db")).await;
    let state = staged.state().await;
    let reply = json!({"message_id": 199, "date": 1700000000, "chat": {"id":CHAT,"type":"supergroup","title":"fixture"},
        "from":{"id":7002,"is_bot":false,"first_name":"fixture user"},"text":"source"});
    let wire = json!({"message_id":200,"date":1700000001,"chat":{"id":CHAT,"type":"supergroup","title":"fixture"},
        "from":{"id":BOT_ID,"is_bot":true,"first_name":"fixture bot"},"text":"confirmed reply", "reply_to_message":reply});
    let sent: Message = serde_json::from_value(wire.clone()).unwrap();
    scope(&state, async {
        assert!(!committed().await, "empty native scope is not a receipt");
        public(ChatId(CHAT), async { Ok::<_, ()>(sent.clone()) })
            .await
            .unwrap();
        assert!(committed().await);
        assert!(!committed().await, "receipt consumed by prior fence");
        public(ChatId(CHAT), async { Ok::<_, ()>(sent.clone()) })
            .await
            .unwrap();
        assert!(committed().await, "exact replay must verify existing row");
    })
    .await;
    for (field, value) in [
        ("text", json!("different text")),
        ("text", json!("https://example.com")),
        ("edit_date", json!(1700000002)),
        ("message_id", json!(0)),
        (
            "from",
            json!({"id":555,"is_bot":true,"first_name":"other bot"}),
        ),
    ] {
        let mut bad = wire.clone();
        bad[field] = value;
        let bad: Message = serde_json::from_value(bad).unwrap();
        scope(&state, async {
            public(ChatId(CHAT), async { Ok::<_, ()>(bad) })
                .await
                .unwrap();
            assert!(
                !committed().await,
                "wrong or unported confirmation accepted: {field}"
            );
        })
        .await;
    }
    scope(&state, async {
        public(ChatId(CHAT + 1), async { Ok::<_, ()>(sent.clone()) })
            .await
            .unwrap();
        assert!(!committed().await);
    })
    .await;
    drop(state);
    let reopened = staged.state().await;
    let db = reopened.native_archive_database().unwrap();
    let conn = db.connect().unwrap();
    let mut rows=conn.query("SELECT user_id,text,reply_to_message_id,reply_to_user_id,edit_count,raw_json FROM telegram_messages",()).await.unwrap();
    let row = rows.next().await.unwrap().unwrap();
    assert_eq!(row.get::<i64>(0).unwrap(), BOT_ID);
    assert_eq!(row.get::<String>(1).unwrap(), "confirmed reply");
    assert_eq!(row.get::<i64>(2).unwrap(), 199);
    assert_eq!(row.get::<i64>(3).unwrap(), 7002);
    assert_eq!(row.get::<i64>(4).unwrap(), 0);
    assert_eq!(
        serde_json::from_str::<Json>(&row.get::<String>(5).unwrap()).unwrap(),
        crate::telegram::entities::TelegramMessageProjection::from_message(&sent)
            .unwrap()
            .raw_json
    );
    assert!(rows.next().await.unwrap().is_none());
}

#[tokio::test]
#[ignore = "requires fresh dedicated local PG fixture"]
async fn staged_url_evidence_actual_pg_revision_and_confirmed_receipt() {
    use crate::{
        db::url_evidence::embedded::{NATIVE_URL_EVIDENCE_DDL, NATIVE_URL_EVIDENCE_RUNS_DDL},
        telegram::archive::{committed, public, scope},
    };
    use teloxide::types::ChatId;
    let ds = disposable_pg_url();
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .connect(&ds)
        .await
        .unwrap();
    crate::db::migrate(&pool).await.unwrap();
    let existing: i64 = sqlx::query_scalar("SELECT count(*) FROM telegram_messages")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(existing, 0, "fresh test DB only");
    let tmp = tempfile::tempdir().unwrap();
    let staged = Staged::prepare(&tmp.path().join("url.db")).await;
    {
        let db = turso::Builder::new_local(staged.path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        let conn = db.connect().unwrap();
        conn.execute(NATIVE_URL_EVIDENCE_DDL, ()).await.unwrap();
        conn.execute(NATIVE_URL_EVIDENCE_RUNS_DDL, ())
            .await
            .unwrap();
    }
    let native = staged.state().await;
    let postgres = pg_state(&pool);
    let wire = json!({"message_id":501,"date":1700000000,"chat":{"id":CHAT,"type":"supergroup","title":"fixture"},
        "from":{"id":7002,"is_bot":false,"first_name":"fixture user"},"text":"example https://example.com/product?q=sample"});
    let orig: Message = serde_json::from_value(wire.clone()).unwrap();
    let confirmed: Message=serde_json::from_value(json!({"message_id":502,"date":1700000001,"chat":{"id":CHAT,"type":"supergroup","title":"fixture"},
        "from":{"id":BOT_ID,"is_bot":true,"first_name":"fixture bot"},"text":"discussion link","entities":[{"type":"text_link","offset":0,"length":10,"url":"https://t.me/+SyntheticFixtureInvite"}],"reply_to_message":wire})).unwrap();
    let mut second = serde_json::to_value(&confirmed).unwrap();
    second["message_id"] = json!(503);
    let persistent_link: Message = serde_json::from_value(second).unwrap();
    let mut bot_edit_wire = serde_json::to_value(&confirmed).unwrap();
    bot_edit_wire["text"] = json!("plain bot edited text");
    bot_edit_wire["entities"] = json!([]);
    bot_edit_wire["edit_date"] = json!(1700000003);
    let bot_edit: Message = serde_json::from_value(bot_edit_wire).unwrap();
    for state in [&postgres, &native] {
        state
            .archive_ingress
            .ingest_message(&orig, &state.config, Some(3001))
            .await
            .unwrap();
        scope(state, async {
            public(ChatId(CHAT), async { Ok::<_, ()>(confirmed.clone()) })
                .await
                .unwrap();
            assert!(committed().await, "actual confirmed link must be archived");
        })
        .await;
        let mut edited_wire = serde_json::to_value(&orig).unwrap();
        edited_wire["text"] = json!("plain edited text");
        edited_wire["edit_date"] = json!(1700000002);
        let edit: Message = serde_json::from_value(edited_wire).unwrap();
        state
            .archive_ingress
            .edited_message(&edit, &state.config, Some(3002))
            .await
            .unwrap();
        scope(state, async {
            public(ChatId(CHAT), async { Ok::<_, ()>(confirmed.clone()) })
                .await
                .unwrap();
            assert!(
                committed().await,
                "exact confirmed link replay must be accepted"
            );
        })
        .await;
        scope(state, async {
            public(ChatId(CHAT), async { Ok::<_, ()>(persistent_link.clone()) })
                .await
                .unwrap();
            assert!(committed().await, "second real URL confirmation");
            public(ChatId(CHAT), async { Ok::<_, ()>(bot_edit.clone()) })
                .await
                .unwrap();
            assert!(
                committed().await,
                "confirmed edit must materialize empty URL run"
            );
            public(ChatId(CHAT), async { Ok::<_, ()>(bot_edit.clone()) })
                .await
                .unwrap();
            assert!(committed().await, "exact edited confirmation replay");
        })
        .await;
    }
    scope(&native, async {
        public(ChatId(CHAT), async { Ok::<_, ()>(confirmed.clone()) })
            .await
            .unwrap();
        assert!(
            !committed().await,
            "stale original cannot certify newer edited row"
        );
    })
    .await;
    // Canonical source parser redaction/identity hash and fingerprint must
    // match actual PG. Remove wall-clock processing fields from comparison.
    let pg_evidence:Vec<Json>=sqlx::query_scalar("SELECT jsonb_build_array(message_id,parser_version,item_index,kind,source,target_sha256,host,display_hint,privacy_sensitive::int,qr_relation) FROM telegram_message_url_evidence ORDER BY message_id,source,item_index").fetch_all(&pool).await.unwrap();
    let pg_runs:Vec<Json>=sqlx::query_scalar("SELECT jsonb_build_array(message_id,parser_version,source_fingerprint,target_count) FROM telegram_message_url_evidence_runs ORDER BY message_id,parser_version").fetch_all(&pool).await.unwrap();
    assert_eq!(pg_evidence.len(), 1);
    assert_eq!(pg_evidence[0][0], 503);
    assert_eq!(pg_evidence[0][4], "telegram_entity");
    assert_eq!(pg_evidence[0][8], 1, "invite link redacted as sensitive");
    assert_eq!(pg_runs.len(), 3);
    assert_eq!(
        pg_runs[0][3], 0,
        "old link removed, empty revision run retained"
    );
    assert_eq!(pg_runs[1][0], 502);
    assert_eq!(
        pg_runs[1][3], 0,
        "confirmed edit removed old hyperlink and retained empty run"
    );
    assert_eq!(pg_runs[2][3], 1);
    drop(native);
    let persistent = assert_parity(&pool, &staged).await;
    assert_eq!(
        persistent["edits"].as_array().unwrap().len(),
        2,
        "one incoming and one bot edit; exact replays did not duplicate history"
    );
    let reopened = staged.state().await;
    let db = reopened.native_archive_database().unwrap();
    let conn = db.connect().unwrap();
    let mut native_evidence = Vec::new();
    let mut native_runs = Vec::new();
    for (query, rows) in [
        (
            "SELECT message_id,parser_version,item_index,kind,source,target_sha256,host,display_hint,privacy_sensitive,qr_relation FROM telegram_message_url_evidence ORDER BY message_id,source,item_index",
            &mut native_evidence,
        ),
        (
            "SELECT message_id,parser_version,source_fingerprint,target_count FROM telegram_message_url_evidence_runs ORDER BY message_id,parser_version",
            &mut native_runs,
        ),
    ] {
        let mut cursor = conn.query(query, ()).await.unwrap();
        while let Some(row) = cursor.next().await.unwrap() {
            let mut cells = Vec::new();
            for i in 0..row.column_count() {
                cells.push(match row.get_value(i).unwrap() {
                    Value::Null => Json::Null,
                    Value::Integer(v) => json!(v),
                    Value::Text(v) => json!(v),
                    other => panic!("unexpected evidence value {other:?}"),
                });
            }
            rows.push(Json::Array(cells));
        }
    }
    assert_eq!(native_evidence, pg_evidence);
    assert_eq!(native_runs, pg_runs);
    // Synthetic corruption in this disposable copy only. Exact native replay
    // must not certify missing/incorrect URL evidence or repair history by
    // silently writing a new supposedly original run.
    conn.execute(
        "DELETE FROM telegram_message_url_evidence_runs WHERE chat_id=? AND message_id=502",
        (CHAT,),
    )
    .await
    .unwrap();
    conn.execute("UPDATE telegram_message_url_evidence SET privacy_sensitive=0 WHERE chat_id=? AND message_id=503",(CHAT,)).await.unwrap();
    for ack in [bot_edit, persistent_link] {
        scope(&reopened, async {
            public(ChatId(CHAT), async { Ok::<_, ()>(ack) })
                .await
                .unwrap();
            assert!(
                !committed().await,
                "corrupt evidence must fail exact replay fence"
            );
        })
        .await;
    }
    let mut missing = conn
        .query(
            "SELECT 1 FROM telegram_message_url_evidence_runs WHERE chat_id=? AND message_id=502",
            (CHAT,),
        )
        .await
        .unwrap();
    assert!(missing.next().await.unwrap().is_none());
}

#[tokio::test]
async fn staged_url_schema_requires_exact_pair_before_writes() {
    use crate::db::url_evidence::embedded::{
        NATIVE_URL_EVIDENCE_DDL, NATIVE_URL_EVIDENCE_RUNS_DDL,
    };
    let tmp = tempfile::tempdir().unwrap();
    let stage = Staged::prepare(&tmp.path().join("half-url.db")).await;
    {
        let db = turso::Builder::new_local(stage.path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        let conn = db.connect().unwrap();
        conn.execute(NATIVE_URL_EVIDENCE_DDL, ()).await.unwrap();
    }
    let open = || async {
        let mut state = AppState::new(closed_pool(), config());
        state.archive_bot_id = Some(BOT_ID);
        state
            .with_staged_archive(
                &stage.path,
                CHAT,
                NativeArchiveFloors {
                    message: 0,
                    edit: 0,
                    reaction: 0,
                    member: 0,
                },
            )
            .await
    };
    assert!(
        open().await.is_err(),
        "half-present URL schema must be rejected"
    );
    {
        let db = turso::Builder::new_local(stage.path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        let conn = db.connect().unwrap();
        let mut absent = conn
            .query(
                "SELECT 1 FROM sqlite_schema WHERE name='telegram_message_url_evidence_runs'",
                (),
            )
            .await
            .unwrap();
        assert!(absent.next().await.unwrap().is_none());
        drop(absent);
        conn.execute(NATIVE_URL_EVIDENCE_RUNS_DDL, ())
            .await
            .unwrap();
    }
    assert!(open().await.is_ok(), "exact empty pair accepted");
}

/// Characterization of an existing PG edge, not the desired contract.
/// Bot API `Message.edit_date` is optional and `Update.edited_message`
/// identifies a known-message revision independently of that timestamp:
/// https://core.telegram.org/bots/api#message
/// https://core.telegram.org/bots/api#update
/// Do not silently change this behavior solely in the migration backend.
#[tokio::test]
#[ignore = "disposable PG only; characterizes known absent edit_date URL evidence gap"]
async fn characterize_pg_edited_message_without_edit_date_url_evidence() {
    let ds = disposable_pg_url();
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .connect(&ds)
        .await
        .unwrap();
    crate::db::migrate(&pool).await.unwrap();
    let pg = pg_state(&pool);
    let mut wire = json!({"message_id":590,"date":1700000000,"chat":{"id":CHAT,"type":"supergroup","title":"fixture"},
        "from":{"id":7002,"is_bot":false,"first_name":"fixture user"},"text":"https://example.com/fixture"});
    let original: Message = serde_json::from_value(wire.clone()).unwrap();
    pg.archive_ingress
        .ingest_message(&original, &pg.config, Some(3090))
        .await
        .unwrap();
    let initial: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM telegram_message_url_evidence WHERE chat_id=$1 AND message_id=590",
    )
    .bind(CHAT)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(initial > 0);
    wire["text"] = json!("plain replacement");
    let edited: Message = serde_json::from_value(wire).unwrap();
    assert!(edited.edit_date().is_none());
    let outcome = pg
        .archive_ingress
        .edited_message(&edited, &pg.config, Some(3091))
        .await
        .unwrap();
    assert!(outcome.applied);
    let stored: (String, Option<chrono::DateTime<chrono::Utc>>) = sqlx::query_as(
        "SELECT text,edited_at FROM telegram_messages WHERE chat_id=$1 AND message_id=590",
    )
    .bind(CHAT)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(stored.0, "plain replacement");
    assert!(stored.1.is_none());
    let remaining: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM telegram_message_url_evidence WHERE chat_id=$1 AND message_id=590",
    )
    .bind(CHAT)
    .fetch_one(&pool)
    .await
    .unwrap();
    // Existing behavior: actual edit handler accepts the row but its missing
    // revision timestamp routes through initial-write URL evidence logic.
    // Replace this assertion with a zero-count/new-fingerprint invariant when
    // the explicit edit-intent contract is fixed independently.
    assert_eq!(
        remaining, initial,
        "known PG stale URL evidence characterization changed"
    );
    println!(
        "CHARACTERIZED known PG edge: archive text changed, {remaining} prior URL evidence rows retained without edit_date"
    );
}

/// The ASR preview path deliberately bypasses public outgoing archive.
/// A confirmed final edit is often the first durable bot message. Compare
/// actual PG save_confirmed, not an invented preview or timestamp/run.
#[tokio::test]
#[ignore = "requires fresh dedicated local PG fixture"]
async fn staged_first_seen_confirmed_bot_edit_actual_pg_differential() {
    use crate::{
        db::url_evidence::embedded::{NATIVE_URL_EVIDENCE_DDL, NATIVE_URL_EVIDENCE_RUNS_DDL},
        telegram::archive::{committed, public, scope},
    };
    use teloxide::types::ChatId;
    let ds = disposable_pg_url();
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .connect(&ds)
        .await
        .unwrap();
    crate::db::migrate(&pool).await.unwrap();
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM telegram_messages")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count, 0, "fresh test DB only");
    let tmp = tempfile::tempdir().unwrap();
    let stage = Staged::prepare(&tmp.path().join("first-seen.db")).await;
    {
        let db = turso::Builder::new_local(stage.path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        let conn = db.connect().unwrap();
        conn.execute(NATIVE_URL_EVIDENCE_DDL, ()).await.unwrap();
        conn.execute(NATIVE_URL_EVIDENCE_RUNS_DDL, ())
            .await
            .unwrap();
    }
    let native = stage.state().await;
    let pg = pg_state(&pool);
    let plain_wire = json!({"message_id":801,"date":1700000000,"edit_date":1700000002,"chat":{"id":CHAT,"type":"supergroup","title":"fixture"},
        "from":{"id":BOT_ID,"first_name":"fixture bot","is_bot":true},"text":"transcribed final text",
        "reply_to_message":{"message_id":790,"date":1699999999,"chat":{"id":CHAT,"type":"supergroup","title":"fixture"},"from":{"id":7002,"first_name":"fixture user","is_bot":false},"text":"source"}});
    let plain: Message = serde_json::from_value(plain_wire.clone()).unwrap();
    let mut link_wire = plain_wire.clone();
    link_wire["message_id"] = json!(802);
    link_wire["text"] = json!("invite link");
    link_wire["entities"] = json!([{"type":"text_link","offset":7,"length":4,"url":"https://t.me/+SyntheticFixtureInvite"}]);
    let link: Message = serde_json::from_value(link_wire).unwrap();
    let db = native.native_archive_database().unwrap();
    let conn = db.connect().unwrap();
    let mut initial = conn
        .query("SELECT count(*) FROM telegram_messages", ())
        .await
        .unwrap();
    assert_eq!(
        initial
            .next()
            .await
            .unwrap()
            .unwrap()
            .get::<i64>(0)
            .unwrap(),
        0
    );
    drop(initial);
    for state in [&pg, &native] {
        for ack in [&plain, &link] {
            // Deliberately no initial preview archive or fake initial send.
            scope(state, async {
                public(ChatId(CHAT), async { Ok::<_, ()>(ack.clone()) })
                    .await
                    .unwrap();
                assert!(
                    committed().await,
                    "first-seen edited public receipt persisted"
                );
            })
            .await;
            scope(state, async {
                public(ChatId(CHAT), async { Ok::<_, ()>(ack.clone()) })
                    .await
                    .unwrap();
                assert!(committed().await, "exact receipt replay");
            })
            .await;
        }
    }
    let (urls, runs) = compare_url_projection(&pool, &conn, CHAT).await;
    assert_eq!(urls.len(), 1);
    assert_eq!(urls[0][0], 802);
    assert_eq!(runs.len(), 1);
    assert_eq!(
        runs[0][0], 802,
        "first-seen plain edit has no invented empty run"
    );
    let pg_rows:Vec<Json>=sqlx::query_scalar("SELECT jsonb_build_array(message_id,user_id,text,reply_to_message_id,reply_to_user_id,extract(epoch from created_at)::bigint,extract(epoch from edited_at)::bigint,edit_count,raw_json) FROM telegram_messages ORDER BY message_id").fetch_all(&pool).await.unwrap();
    let mut native_rows = Vec::new();
    let mut rows=conn.query("SELECT message_id,user_id,text,reply_to_message_id,reply_to_user_id,created_at,edited_at,edit_count,raw_json FROM telegram_messages ORDER BY message_id",()).await.unwrap();
    while let Some(row) = rows.next().await.unwrap() {
        native_rows.push(json!([
            row.get::<i64>(0).unwrap(),
            row.get::<i64>(1).unwrap(),
            row.get::<String>(2).unwrap(),
            row.get::<i64>(3).unwrap(),
            row.get::<i64>(4).unwrap(),
            crate::db::turso_time::parse_canonical_timestamp(&row.get::<String>(5).unwrap())
                .unwrap()
                .timestamp(),
            crate::db::turso_time::parse_canonical_timestamp(&row.get::<String>(6).unwrap())
                .unwrap()
                .timestamp(),
            row.get::<i64>(7).unwrap(),
            serde_json::from_str::<Json>(&row.get::<String>(8).unwrap()).unwrap()
        ]));
    }
    drop(rows);
    assert_eq!(native_rows, pg_rows);
    assert_eq!(pg_rows.len(), 2);
    for row in &pg_rows {
        assert_eq!(row[1], BOT_ID);
        assert_eq!(row[3], 790);
        assert_eq!(row[4], 7002);
        assert_eq!(row[5], 1700000000);
        assert_eq!(row[6], 1700000002);
        assert_eq!(row[7], 0, "no synthetic old preview/history");
    }
    let pg_edits: i64 = sqlx::query_scalar("SELECT count(*) FROM telegram_message_edits")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(pg_edits, 0);
    let mut edits = conn
        .query("SELECT count(*) FROM telegram_message_edits", ())
        .await
        .unwrap();
    assert_eq!(
        edits.next().await.unwrap().unwrap().get::<i64>(0).unwrap(),
        0
    );
    drop(edits);
    let mut second = plain_wire;
    second["text"] = json!("revised final text");
    second["edit_date"] = json!(1700000003);
    let second: Message = serde_json::from_value(second).unwrap();
    for state in [&pg, &native] {
        for _ in 0..2 {
            scope(state, async {
                public(ChatId(CHAT), async { Ok::<_, ()>(second.clone()) })
                    .await
                    .unwrap();
                assert!(
                    committed().await,
                    "existing-row edit requires actual persisted empty run"
                );
            })
            .await;
        }
    }
    let (_, runs) = compare_url_projection(&pool, &conn, CHAT).await;
    assert_eq!(runs.len(), 2);
    assert_eq!(runs[0][0], 801);
    assert_eq!(runs[0][3], 0);
    drop(conn);
    drop(db);
    drop(native);
    let parity = assert_parity(&pool, &stage).await;
    assert_eq!(parity["edits"].as_array().unwrap().len(), 1);
    let reopened = stage.state().await;
    let db = reopened.native_archive_database().unwrap();
    let conn = db.connect().unwrap();
    conn.execute(
        "DELETE FROM telegram_message_url_evidence_runs WHERE chat_id=? AND message_id=801",
        (CHAT,),
    )
    .await
    .unwrap();
    scope(&reopened, async {
        public(ChatId(CHAT), async { Ok::<_, ()>(second.clone()) })
            .await
            .unwrap();
        assert!(
            !committed().await,
            "existing edit replay must not accept missing empty run"
        );
    })
    .await;
    // Ordinary archive-only selection has no URL revision contract, so an
    // otherwise valid first-seen edit cannot be silently archived there.
    let legacy = Staged::prepare(&tmp.path().join("no-url.db")).await;
    let legacy_state = legacy.state().await;
    scope(&legacy_state, async {
        public(ChatId(CHAT), async { Ok::<_, ()>(plain.clone()) })
            .await
            .unwrap();
        assert!(!committed().await);
    })
    .await;
}

#[cfg(feature = "voice")]
#[tokio::test]
async fn staged_native_voice_media_archive_requires_explicit_route_and_valid_identity() {
    // This qualifies only the archive entry; actual bound queue+dispatcher
    // and worker behavior belong to the separate native voice runtime gate.
    let tmp = tempfile::tempdir().unwrap();
    let stage = Staged::prepare(&tmp.path().join("voice-admission.db")).await;
    let state = stage.state().await;
    assert!(state.archive_ingress.postgres_pool().is_none());
    assert!(state.require_postgres_pool().is_err());
    let mut cfg = config();
    cfg.community.chats.get_mut("main").unwrap().voice = true;
    let base = json!({"message_id":810,"date":1700000000,"chat":{"id":CHAT,"type":"supergroup","title":"fixture"},"from":{"id":7002,"first_name":"fixture user","is_bot":false}});
    for (offset, kind) in [(0, "voice"), (1, "audio"), (2, "video_note")] {
        let mut wire = base.clone();
        wire["message_id"] = json!(810 + offset);
        wire[kind] = json!({"file_id":format!("fixture-{kind}"),"file_unique_id":format!("unique-{kind}"),"duration":2});
        if kind == "video_note" {
            wire[kind]["length"] = json!(64);
        }
        let msg: Message = serde_json::from_value(wire).unwrap();
        assert!(
            state
                .archive_ingress
                .ingest_message(&msg, &cfg, Some(4000 + offset))
                .await
                .is_err(),
            "default stage cannot accept {kind}"
        );
        assert!(
            state
                .archive_ingress
                .ingest_message_for_native_voice(&msg, &cfg, Some(4000 + offset))
                .await
                .is_ok(),
            "explicit qualified {kind}"
        );
    }
    let mut voice_wire = base;
    voice_wire["message_id"] = json!(819);
    voice_wire["voice"] =
        json!({"file_id":"fixture-voice","file_unique_id":"fixture-unique","duration":2});
    for (field, value) in [
        ("message_id", json!(0)),
        ("edit_date", json!(1700000002)),
        ("ephemeral_message_id", json!(1)),
        ("is_automatic_forward", json!(true)),
        (
            "from",
            json!({"id":7002,"first_name":"fixture bot","is_bot":true}),
        ),
        (
            "from",
            json!({"id":u64::MAX,"first_name":"invalid user","is_bot":false}),
        ),
        ("from", json!(null)),
    ] {
        let mut invalid = voice_wire.clone();
        if value.is_null() {
            invalid.as_object_mut().unwrap().remove(field);
        } else {
            invalid[field] = value;
        }
        let msg: Message = serde_json::from_value(invalid).unwrap();
        assert!(
            state
                .archive_ingress
                .ingest_message_for_native_voice(&msg, &cfg, Some(4010))
                .await
                .is_err(),
            "invalid native voice {field} accepted"
        );
    }
    let db = state.native_archive_database().unwrap();
    let conn = db.connect().unwrap();
    let mut rows=conn.query("SELECT message_id,has_voice,has_audio,raw_json FROM telegram_messages ORDER BY message_id",()).await.unwrap();
    for (offset, kind) in [(0, "voice"), (1, "audio"), (2, "video_note")] {
        let row = rows.next().await.unwrap().unwrap();
        assert_eq!(row.get::<i64>(0).unwrap(), 810 + offset);
        assert_eq!(row.get::<i64>(1).unwrap(), i64::from(kind == "voice"));
        assert_eq!(row.get::<i64>(2).unwrap(), i64::from(kind == "audio"));
        let raw: Json = serde_json::from_str(&row.get::<String>(3).unwrap()).unwrap();
        assert_eq!(raw[kind]["file_unique_id"], format!("unique-{kind}"));
    }
    assert!(rows.next().await.unwrap().is_none());
}

#[cfg(feature = "ask")]
#[tokio::test]
#[ignore = "requires fresh dedicated local PG fixture"]
async fn staged_confirmed_rich_archive_actual_pg_reply_revision_differential() {
    use crate::{
        db::url_evidence::embedded::{NATIVE_URL_EVIDENCE_DDL, NATIVE_URL_EVIDENCE_RUNS_DDL},
        telegram::archive::{committed, public, reply, scope},
    };
    use teloxide::types::ChatId;
    let ds = disposable_pg_url();
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .connect(&ds)
        .await
        .unwrap();
    crate::db::migrate(&pool).await.unwrap();
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM telegram_messages")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count, 0, "fresh test DB only");
    let tmp = tempfile::tempdir().unwrap();
    let stage = Staged::prepare(&tmp.path().join("rich.db")).await;
    {
        let db = turso::Builder::new_local(stage.path.to_str().unwrap())
            .build()
            .await
            .unwrap();
        let conn = db.connect().unwrap();
        conn.execute(NATIVE_URL_EVIDENCE_DDL, ()).await.unwrap();
        conn.execute(NATIVE_URL_EVIDENCE_RUNS_DDL, ())
            .await
            .unwrap();
    }
    let native = stage.state().await;
    let pg = pg_state(&pool);
    let command:Message=serde_json::from_value(json!({"message_id":950,"date":1699999999,"chat":{"id":CHAT,"type":"supergroup","title":"fixture"},"from":{"id":7002,"first_name":"fixture user","is_bot":false},"text":"question"})).unwrap();
    let first_wire = json!({"message_id":951,"date":1700000000,"edit_date":1700000002,"chat":{"id":CHAT,"type":"supergroup","title":"fixture"},"from":{"id":BOT_ID,"first_name":"fixture bot","is_bot":true},
        "rich_message":{"blocks":[{"type":"paragraph","text":["Fixture answer ",{"type":"bold","text":"bold"}]},{"type":"expandable_blockquote","blocks":[{"type":"paragraph","text":"quote"},{"type":"paragraph","text":{"type":"url","url":"https://example.com/synthetic-rich-link","text":"source"}}],"credit":"fixture"}]}});
    let first: Message = serde_json::from_value(first_wire.clone()).unwrap();
    assert!(first.text().is_none());
    assert!(crate::telegram::rich_content::rich_message(&first).is_some());
    let first_projection =
        crate::telegram::entities::TelegramMessageProjection::from_message(&first).unwrap();
    assert!(
        first_projection
            .text
            .as_deref()
            .unwrap()
            .contains("Fixture answer")
    );
    assert!(first_projection.has_links);
    assert!(
        first_projection
            .raw_json
            .pointer("/rich_message/blocks/1/text")
            .is_some(),
        "actual shared stored expandable quote projector, including legacy quote form"
    );
    for state in [&pg, &native] {
        state
            .archive_ingress
            .ingest_message(&command, &state.config, Some(5001))
            .await
            .unwrap();
        for _ in 0..2 {
            // Actual Ask wraps the final edited acknowledgment in this reply
            // context; the preview is deliberately absent from the archive.
            scope(state, async {
                reply(&command, None, async {
                    public(ChatId(CHAT), async { Ok::<_, ()>(first.clone()) })
                        .await
                        .unwrap();
                })
                .await;
                assert!(
                    committed().await,
                    "first-seen rich edit must persist actual receipt"
                );
            })
            .await;
        }
    }
    let db = native.native_archive_database().unwrap();
    let conn = db.connect().unwrap();
    let (urls, runs) = compare_url_projection(&pool, &conn, CHAT).await;
    assert_eq!(urls.len(), 1);
    assert_eq!(urls[0][0], 951);
    assert_eq!(urls[0][4], "rich_message");
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0][3], 1);
    let pg_row:Json=sqlx::query_scalar("SELECT jsonb_build_array(user_id,text,raw_json,reply_to_message_id,reply_to_user_id,extract(epoch from created_at)::bigint,extract(epoch from edited_at)::bigint,edit_count,has_links::int) FROM telegram_messages WHERE chat_id=$1 AND message_id=951").bind(CHAT).fetch_one(&pool).await.unwrap();
    assert_eq!(
        pg_row,
        json!([
            BOT_ID,
            first_projection.text,
            first_projection.raw_json,
            950,
            7002,
            1700000000,
            1700000002,
            0,
            1
        ])
    );
    let mut rows=conn.query("SELECT user_id,text,raw_json,reply_to_message_id,reply_to_user_id,created_at,edited_at,edit_count,has_links FROM telegram_messages WHERE chat_id=? AND message_id=951",(CHAT,)).await.unwrap();
    let row = rows.next().await.unwrap().unwrap();
    let native_row = json!([
        row.get::<i64>(0).unwrap(),
        row.get::<String>(1).unwrap(),
        serde_json::from_str::<Json>(&row.get::<String>(2).unwrap()).unwrap(),
        row.get::<i64>(3).unwrap(),
        row.get::<i64>(4).unwrap(),
        crate::db::turso_time::parse_canonical_timestamp(&row.get::<String>(5).unwrap())
            .unwrap()
            .timestamp(),
        crate::db::turso_time::parse_canonical_timestamp(&row.get::<String>(6).unwrap())
            .unwrap()
            .timestamp(),
        row.get::<i64>(7).unwrap(),
        row.get::<i64>(8).unwrap()
    ]);
    assert_eq!(native_row, pg_row);
    assert!(rows.next().await.unwrap().is_none());
    drop(rows);
    let mut second_wire = first_wire;
    second_wire["rich_message"] =
        json!({"blocks":[{"type":"paragraph","text":"Revised rich answer"}]});
    second_wire["edit_date"] = json!(1700000003);
    let second: Message = serde_json::from_value(second_wire.clone()).unwrap();
    assert!(second.text().is_none());
    for state in [&pg, &native] {
        for _ in 0..2 {
            scope(state, async {
                reply(&command, None, async {
                    public(ChatId(CHAT), async { Ok::<_, ()>(second.clone()) })
                        .await
                        .unwrap();
                })
                .await;
                assert!(committed().await, "actual archived rich-to-rich edit");
            })
            .await;
        }
    }
    let (urls, runs) = compare_url_projection(&pool, &conn, CHAT).await;
    assert!(urls.is_empty());
    assert_eq!(runs.len(), 1);
    assert_eq!(
        runs[0][3], 0,
        "rich edit removed link but retained empty evidence run"
    );
    scope(&native, async {
        reply(&command, None, async {
            public(ChatId(CHAT), async { Ok::<_, ()>(first.clone()) })
                .await
                .unwrap();
        })
        .await;
        assert!(!committed().await, "stale rich receipt rejected");
    })
    .await;
    drop(conn);
    drop(db);
    drop(native);
    let parity = assert_parity(&pool, &stage).await;
    assert_eq!(
        parity["edits"].as_array().unwrap().len(),
        1,
        "no preview or replay history invented"
    );
    let legacy = Staged::prepare(&tmp.path().join("no-url-rich.db")).await;
    let old_stage = legacy.state().await;
    second_wire.as_object_mut().unwrap().remove("edit_date");
    let initial_rich: Message = serde_json::from_value(second_wire).unwrap();
    scope(&old_stage,async{public(ChatId(CHAT),async{Ok::<_, ()>(initial_rich)}).await.unwrap();assert!(!committed().await,"legacy archive-only stage cannot silently certify rich output without paired projection");}).await;
}
