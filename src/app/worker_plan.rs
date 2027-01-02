//! The ordinary application worker requirements, in registration order.
//! This is the actual plan consumed by PG startup, not native owner admission.
use crate::config::Config;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OrdinaryLane {
    PollMaintenance,
    #[cfg(feature = "moderation")]
    UrlFeed,
    #[cfg(feature = "ask")]
    AskMemoryExpiry,
    #[cfg(feature = "spam-sync")]
    SpamReputationSync,
    #[cfg(feature = "moderation")]
    QrEvidenceAndShadow,
    #[cfg(feature = "moderation")]
    DecisionAudit,
    ProfileRefresh,
    #[cfg(feature = "moderation")]
    ProfileRefreshReconciler,
    AvatarEmbedding,
    StickerEmbedding,
    #[cfg(feature = "moderation")]
    NewUserAudit,
    #[cfg(feature = "moderation")]
    RiskCaptchaLifecycle,
    #[cfg(feature = "moderation")]
    SpamReviewDelivery,
    #[cfg(feature = "moderation")]
    ReportDelivery,
    #[cfg(feature = "auto-comment")]
    FirstComment,
    PostHistory,
    ChatRetrievalEmbedding,
    #[cfg(feature = "voice")]
    VoiceTranscription,
}

/// The previously unconditional worker wrappers still defensively check
/// their configuration. Only their actual enabled lanes are required here.
/// Poll maintenance and profile refresh are always included (their existing
/// registries own the counts).
pub(crate) fn ordinary_worker_plan(
    config: &Config,
    #[cfg(feature = "spam-sync")] has_spam_reputation: bool,
) -> Vec<OrdinaryLane> {
    use OrdinaryLane::*;
    let mut lanes = vec![PollMaintenance];
    #[cfg(feature = "moderation")]
    if config.community.moderation.url_feed_enabled {
        lanes.push(UrlFeed);
    }
    #[cfg(feature = "ask")]
    lanes.push(AskMemoryExpiry);
    #[cfg(feature = "spam-sync")]
    if has_spam_reputation {
        lanes.push(SpamReputationSync);
    }
    #[cfg(feature = "moderation")]
    if config.community.moderation.qr_evidence_enabled {
        lanes.push(QrEvidenceAndShadow);
    }
    #[cfg(feature = "moderation")]
    if config.community.moderation.enabled && config.community.moderation.decision.enabled {
        lanes.push(DecisionAudit);
    }
    lanes.push(ProfileRefresh);
    #[cfg(feature = "moderation")]
    if config.new_user_audit_enabled {
        lanes.push(ProfileRefreshReconciler);
    }
    if config.avatar_embeddings_enabled {
        lanes.push(AvatarEmbedding);
    }
    if config
        .community
        .moderation
        .decision
        .sticker_embeddings_enabled
    {
        lanes.push(StickerEmbedding);
    }
    #[cfg(feature = "moderation")]
    {
        if config.new_user_audit_enabled {
            lanes.push(NewUserAudit);
        }
        if config.community.moderation.captcha_enabled
            && !config.community.moderation.captcha_dry_run
        {
            lanes.push(RiskCaptchaLifecycle);
        }
        if config.new_user_audit_enabled
            || crate::features::spam_review::review_delivery_enabled(&config.community.moderation)
        {
            lanes.push(SpamReviewDelivery);
        }
        if config.community.chats.values().any(|chat| chat.reports) {
            lanes.push(ReportDelivery);
        }
    }
    #[cfg(feature = "auto-comment")]
    if config.community.first_comment.enabled {
        lanes.push(FirstComment);
    }
    if config.rag_enabled {
        lanes.push(PostHistory);
    }
    if config.chat_retrieval_embeddings_enabled {
        lanes.push(ChatRetrievalEmbedding);
    }
    #[cfg(feature = "voice")]
    if config.voice.enabled {
        lanes.push(VoiceTranscription);
    }
    lanes
}

#[cfg(test)]
mod tests {
    use super::*;

    fn disabled_config() -> Config {
        let mut cfg = crate::config::test_config();
        cfg.community.moderation.url_feed_enabled = false;
        cfg.community.moderation.qr_evidence_enabled = false;
        cfg.community.moderation.enabled = false;
        cfg.community.moderation.decision.enabled = false;
        cfg.community.moderation.decision.sticker_embeddings_enabled = false;
        cfg.avatar_embeddings_enabled = false;
        cfg.new_user_audit_enabled = false;
        cfg.community.moderation.captcha_enabled = false;
        cfg.community.first_comment.enabled = false;
        cfg.rag_enabled = false;
        cfg.chat_retrieval_embeddings_enabled = false;
        cfg.voice.enabled = false;
        for chat in cfg.community.chats.values_mut() {
            chat.reports = false;
        }
        cfg
    }

    #[test]
    fn disabled_optional_lanes_do_not_require_worker_stores() {
        let cfg = disabled_config();
        let lanes = ordinary_worker_plan(
            &cfg,
            #[cfg(feature = "spam-sync")]
            false,
        );
        assert_eq!(lanes.first(), Some(&OrdinaryLane::PollMaintenance));
        assert_eq!(
            lanes
                .iter()
                .filter(|x| **x == OrdinaryLane::PollMaintenance)
                .count(),
            1
        );
        assert!(!lanes.contains(&OrdinaryLane::AvatarEmbedding));
        assert!(!lanes.contains(&OrdinaryLane::StickerEmbedding));
        assert!(!lanes.contains(&OrdinaryLane::PostHistory));
        assert!(!lanes.contains(&OrdinaryLane::ChatRetrievalEmbedding));
        assert_eq!(
            lanes
                .iter()
                .filter(|x| **x == OrdinaryLane::ProfileRefresh)
                .count(),
            1
        );
        #[cfg(feature = "moderation")]
        {
            assert!(!lanes.contains(&OrdinaryLane::QrEvidenceAndShadow));
            assert!(!lanes.contains(&OrdinaryLane::ReportDelivery));
            assert!(!lanes.contains(&OrdinaryLane::DecisionAudit));
        }
    }

    #[test]
    fn ordinary_plan_stable_order_and_feature_gates() {
        use OrdinaryLane::*;
        let mut cfg = disabled_config();
        cfg.community.moderation.url_feed_enabled = true;
        cfg.community.moderation.qr_evidence_enabled = true;
        cfg.community.moderation.enabled = true;
        cfg.community.moderation.decision.enabled = true;
        cfg.avatar_embeddings_enabled = true;
        cfg.community.moderation.decision.sticker_embeddings_enabled = true;
        cfg.new_user_audit_enabled = true;
        cfg.community.moderation.captcha_enabled = true;
        cfg.community.moderation.captcha_dry_run = false;
        cfg.community.chats.get_mut("main").unwrap().reports = true;
        cfg.community.first_comment.enabled = true;
        cfg.rag_enabled = true;
        cfg.chat_retrieval_embeddings_enabled = true;
        cfg.voice.enabled = true;
        let actual = ordinary_worker_plan(
            &cfg,
            #[cfg(feature = "spam-sync")]
            true,
        );
        let expected = vec![
            PollMaintenance,
            #[cfg(feature = "moderation")]
            UrlFeed,
            #[cfg(feature = "ask")]
            AskMemoryExpiry,
            #[cfg(feature = "spam-sync")]
            SpamReputationSync,
            #[cfg(feature = "moderation")]
            QrEvidenceAndShadow,
            #[cfg(feature = "moderation")]
            DecisionAudit,
            ProfileRefresh,
            #[cfg(feature = "moderation")]
            ProfileRefreshReconciler,
            AvatarEmbedding,
            StickerEmbedding,
            #[cfg(feature = "moderation")]
            NewUserAudit,
            #[cfg(feature = "moderation")]
            RiskCaptchaLifecycle,
            #[cfg(feature = "moderation")]
            SpamReviewDelivery,
            #[cfg(feature = "moderation")]
            ReportDelivery,
            #[cfg(feature = "auto-comment")]
            FirstComment,
            PostHistory,
            ChatRetrievalEmbedding,
            #[cfg(feature = "voice")]
            VoiceTranscription,
        ];
        assert_eq!(actual, expected);
        #[cfg(feature = "moderation")]
        {
            cfg.community.moderation.captcha_dry_run = true;
            let dry = ordinary_worker_plan(
                &cfg,
                #[cfg(feature = "spam-sync")]
                true,
            );
            assert!(!dry.contains(&RiskCaptchaLifecycle));
        }
    }

    #[cfg(feature = "turso-ops")]
    #[tokio::test]
    #[ignore = "requires fresh local disposable PostgreSQL archive_mock_fixture"]
    async fn ordinary_pg_registry_matches_enabled_plan_without_external_io() {
        use crate::{
            features::jobs::worker::{WorkerId, WorkerSupervisor},
            state::AppState,
        };
        use std::time::Duration;
        use teloxide::{
            prelude::{Bot, RequesterExt},
            types::ParseMode,
        };
        let dsn = std::env::var("TEST_DATABASE_URL").unwrap();
        let url: url::Url = dsn.parse().unwrap();
        assert!(matches!(
            url.host_str(),
            Some("127.0.0.1" | "localhost" | "[::1]")
        ));
        assert_eq!(url.path(), "/archive_mock_fixture");
        let pool = sqlx::PgPool::connect(&dsn).await.unwrap();
        assert_eq!(
            sqlx::query_scalar::<_, String>("SHOW server_version_num")
                .fetch_one(&pool)
                .await
                .unwrap(),
            "160014"
        );
        crate::db::migrate(&pool).await.unwrap();
        for sql in [
            "SELECT count(*) FROM telegram_messages",
            "SELECT count(*) FROM telegram_chat_users",
        ] {
            assert_eq!(
                sqlx::query_scalar::<_, i64>(sql)
                    .fetch_one(&pool)
                    .await
                    .unwrap(),
                0
            );
        }
        // No real Telegram endpoint is reachable from this fixture.
        let bot = Bot::new("123456:fixture")
            .set_api_url("http://127.0.0.1:1/".parse().unwrap())
            .parse_mode(ParseMode::Html);
        for enabled in [false, true] {
            let mut cfg = disabled_config();
            cfg.profile_refresh_concurrency = 2;
            // No jobs exist; these lanes use the normal repository claim and
            // have no provider request to make on an empty synthetic database.
            cfg.rag_enabled = enabled;
            cfg.chat_retrieval_embeddings_enabled = enabled;
            let mut workers = WorkerSupervisor::new();
            let (state, _queue) = super::super::prepare_postgres_workers(
                &mut workers,
                &bot,
                AppState::new(pool.clone(), cfg),
                #[cfg(feature = "ask")]
                None,
            )
            .await
            .unwrap();
            assert!(state.health_archive.is_some());
            assert_eq!(workers.registered_count(WorkerId::HealthArchive), 1);
            assert_eq!(workers.registered_count(WorkerId::PollInbox), 1);
            assert_eq!(workers.registered_count(WorkerId::ProfileRefresh), 2);
            assert_eq!(
                workers.registered_count(WorkerId::AskMemoryExpiry),
                usize::from(cfg!(feature = "ask"))
            );
            assert_eq!(
                workers.registered_count(WorkerId::PostHistory),
                usize::from(enabled)
            );
            assert_eq!(
                workers.registered_count(WorkerId::ChatRetrievalEmbedding),
                usize::from(enabled)
            );
            for id in [
                WorkerId::SpammerAvatarEmbedding,
                WorkerId::StickerEmbedding,
                WorkerId::QrEvidence,
                WorkerId::QrShadowRefresh,
                WorkerId::DecisionAudit,
                WorkerId::RiskCaptchaLifecycle,
                WorkerId::ReportDelivery,
                WorkerId::FirstComment,
                WorkerId::VoiceTranscription,
            ] {
                assert_eq!(
                    workers.registered_count(id),
                    0,
                    "disabled lane {id:?} unexpectedly registered"
                );
            }
            tokio::time::timeout(Duration::from_secs(8), workers.shutdown_and_drain())
                .await
                .expect("ordinary workers must drain");
        }
        // Exercise the real complete PG preparation seam, not a copy of
        // its error handler. Both failures occur after the early linked
        // worker was registered; the second occurs after poll registration.
        #[cfg(all(feature = "spam-sync", feature = "moderation"))]
        {
            let tmp = tempfile::tempdir().unwrap();
            let blocked_parent = tmp.path().join("not-a-directory");
            std::fs::write(&blocked_parent, b"synthetic fixture").unwrap();
            for storage_failure in [true, false] {
                let mut cfg = disabled_config();
                cfg.community.moderation.enabled = true;
                // Empty original fixture and empty route set: no external
                // Telegram or provider request is needed to reach either fault.
                cfg.community.first_comment.routes.clear();
                let expected = if storage_failure {
                    cfg.community.spam_reputation.enabled = true;
                    cfg.community.spam_reputation.sqlite_path = Some(
                        blocked_parent
                            .join("reputation.db")
                            .to_str()
                            .unwrap()
                            .to_owned(),
                    );
                    "create spam reputation directory"
                } else {
                    cfg.community.spam_reputation.enabled = false;
                    cfg.community.moderation.decision.enabled = true;
                    cfg.community
                        .moderation
                        .decision
                        .external_processing_allowed = false;
                    "decision requires explicit external_processing_allowed"
                };
                let mut workers = WorkerSupervisor::new();
                // Observe cooperative shutdown instead of merely letting
                // JoinSet drop/abort the task. This also witnesses that the
                // supervisor is drained before the original error returns.
                let (tx, mut rx) = tokio::sync::oneshot::channel();
                workers.spawn(WorkerId::Unknown, move |mut shutdown| async move {
                    if !*shutdown.borrow() {
                        shutdown.changed().await.unwrap();
                    }
                    tx.send(*shutdown.borrow()).unwrap();
                });
                let result = super::super::prepare_postgres_workers(
                    &mut workers,
                    &bot,
                    AppState::new(pool.clone(), cfg),
                    #[cfg(feature = "ask")]
                    None,
                )
                .await;
                let err = result.err().expect("startup fixture must fail");
                assert!(err.to_string().contains(expected), "{err:#}");
                assert!(
                    rx.try_recv().unwrap(),
                    "worker must observe shutdown before return"
                );
                assert_eq!(workers.registered_count(WorkerId::LinkedChatRefresh), 0);
                assert_eq!(workers.registered_count(WorkerId::PollInbox), 0);
                assert_eq!(workers.registered_count(WorkerId::Unknown), 0);
                #[cfg(feature = "search-turso")]
                assert!(workers.selected_drained_cleanly());
            }
        }
        pool.close().await;
    }
}
