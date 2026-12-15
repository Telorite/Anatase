use anyhow::Context;
use std::future::Future;
use teloxide::{Bot, prelude::RequesterExt, types::ParseMode};
use tg_ai_bot_teloxide::{
    config::Config,
    db::build_pool,
    features::first_comment::{
        pipeline::process_claimed_post_comment_job,
        repo::{
            OperatorAuditParams, claim_delivery_unknown_post_comment_for_operator_retry,
            inspect_post_comment_job, list_delivery_unknown_post_comment_jobs,
            mark_delivery_unknown_post_comment_delivered,
            mark_delivery_unknown_post_comment_failed,
        },
    },
    state::AppState,
};

const MAX_LIST_LIMIT: i64 = 100;

#[derive(Debug)]
enum Command {
    List {
        limit: i64,
    },
    Inspect {
        job_id: i64,
    },
    MarkDelivered {
        job_id: i64,
        bot_comment_message_id: i32,
        actor: String,
        reason: String,
    },
    MarkFailed {
        job_id: i64,
        actor: String,
        reason: String,
    },
    Retry {
        job_id: i64,
        actor: String,
        reason: String,
    },
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tg_ai_bot_teloxide::app::load_env_file()?;
    let command = parse_args()?;
    let pool = build_pool().await?;

    match command {
        Command::List { limit } => {
            for job in list_delivery_unknown_post_comment_jobs(&pool, limit).await? {
                print_job(&job);
            }
        }
        Command::Inspect { job_id } => match inspect_post_comment_job(&pool, job_id).await? {
            Some(job) => print_job(&job),
            None => anyhow::bail!("post comment job {job_id} does not exist"),
        },
        Command::MarkDelivered {
            job_id,
            bot_comment_message_id,
            actor,
            reason,
        } => {
            let result = mark_delivery_unknown_post_comment_delivered(
                &pool,
                job_id,
                bot_comment_message_id,
                OperatorAuditParams {
                    actor: &actor,
                    reason: &reason,
                },
            )
            .await?;
            print_transition(result, job_id, "sent");
        }
        Command::MarkFailed {
            job_id,
            actor,
            reason,
        } => {
            let result = mark_delivery_unknown_post_comment_failed(
                &pool,
                job_id,
                OperatorAuditParams {
                    actor: &actor,
                    reason: &reason,
                },
            )
            .await?;
            print_transition(result, job_id, "failed");
        }
        Command::Retry {
            job_id,
            actor,
            reason,
        } => {
            let ((bot, state), job) = claim_after_preflight(
                async {
                    let config = Config::from_env()?;
                    config.validate_runtime_secrets()?;
                    let token = std::env::var("TELOXIDE_TOKEN")
                        .ok()
                        .filter(|token| !token.trim().is_empty())
                        .context("TELOXIDE_TOKEN is missing")?;
                    let bot = Bot::new(token).parse_mode(ParseMode::Html);
                    let state = AppState::new(pool.clone(), config)
                        .bind_archive_identity(bot.inner())
                        .await
                        .map_err(safe_identity_error)?;
                    Ok((bot, state))
                },
                || {
                    claim_delivery_unknown_post_comment_for_operator_retry(
                        &pool,
                        job_id,
                        OperatorAuditParams {
                            actor: &actor,
                            reason: &reason,
                        },
                    )
                },
            )
            .await?;
            let Some(job) = job else {
                anyhow::bail!(
                    "post comment job {job_id} is not delivery_unknown or was claimed by another operator"
                );
            };
            process_claimed_post_comment_job(&bot, &state, &job).await?;
            println!("operator retry processed post comment job {}", job.id);
        }
    }
    Ok(())
}

// The CLI can expose a safe category rather than an API body, request URL
// or raw diagnostic chain. A new preflight attempt is a manual decision.
fn safe_identity_error(error: anyhow::Error) -> anyhow::Error {
    use teloxide::RequestError;
    let category = match error.downcast_ref::<RequestError>() {
        Some(RequestError::RetryAfter(seconds)) => {
            return anyhow::anyhow!(
                "operator retry could not verify bot identity (rate limited; retry after {seconds})"
            );
        }
        Some(RequestError::Network(error)) if error.is_timeout() => "timeout",
        Some(RequestError::Network(_)) => "network error",
        Some(RequestError::Api(_)) => "Telegram rejected getMe",
        Some(RequestError::InvalidJson { .. }) => "invalid Telegram response",
        _ => "invalid bot identity",
    };
    anyhow::anyhow!("operator retry could not verify bot identity ({category})")
}

// Config and getMe are read-only preflight. In particular a timeout or
// rate limit is not a failed delivery attempt and must never mutate the job.
async fn claim_after_preflight<P, J, Claim>(
    preflight: impl Future<Output = anyhow::Result<P>>,
    claim: impl FnOnce() -> Claim,
) -> anyhow::Result<(P, J)>
where
    Claim: Future<Output = anyhow::Result<J>>,
{
    let prepared = preflight.await?;
    Ok((prepared, claim().await?))
}

fn print_job(
    job: &tg_ai_bot_teloxide::features::first_comment::repo::PostCommentJobReconciliationView,
) {
    println!(
        "id={} discussion_message_id={} source_message_id={} status={} error_kind={} attempts={} operator_retry_only={} bot_comment_message_id={} created_at={} updated_at={}",
        job.id,
        job.discussion_message_id,
        job.source_message_id,
        job.status,
        job.error_kind.as_deref().unwrap_or("-"),
        job.attempts,
        job.operator_retry_only,
        job.bot_comment_message_id
            .map_or_else(|| "-".to_string(), |id| id.to_string()),
        job.created_at,
        job.updated_at,
    );
}

fn print_transition(
    result: tg_ai_bot_teloxide::features::jobs::claim::CasResult,
    job_id: i64,
    status: &str,
) {
    match result {
        tg_ai_bot_teloxide::features::jobs::claim::CasResult::Applied => {
            println!("post comment job {job_id} marked {status}")
        }
        tg_ai_bot_teloxide::features::jobs::claim::CasResult::LeaseLost => {
            println!("post comment job {job_id} was not delivery_unknown; no change made")
        }
        tg_ai_bot_teloxide::features::jobs::claim::CasResult::Stale => {
            println!("post comment job {job_id} reconciliation result was stale")
        }
    }
}

fn parse_args() -> anyhow::Result<Command> {
    let mut args = std::env::args().skip(1);
    let Some(command) = args.next() else {
        print_usage();
        anyhow::bail!("command is required");
    };
    if matches!(command.as_str(), "-h" | "--help") {
        print_usage();
        std::process::exit(0);
    }

    let mut job_id = None;
    let mut bot_comment_message_id = None;
    let mut actor = None;
    let mut reason = None;
    let mut limit = 20;
    let mut acknowledged = false;
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--job-id" => job_id = Some(next_i64(&mut args, "--job-id")?),
            "--bot-comment-message-id" => {
                bot_comment_message_id = Some(next_i32(&mut args, "--bot-comment-message-id")?)
            }
            "--actor" => actor = Some(next_string(&mut args, "--actor")?),
            "--reason" => reason = Some(next_string(&mut args, "--reason")?),
            "--limit" => limit = next_i64(&mut args, "--limit")?,
            "--acknowledge-duplicate-risk" => acknowledged = true,
            _ => anyhow::bail!("unknown option: {arg}"),
        }
    }
    match command.as_str() {
        "list" => {
            if !(1..=MAX_LIST_LIMIT).contains(&limit) {
                anyhow::bail!("--limit must be 1..={MAX_LIST_LIMIT}");
            }
            Ok(Command::List { limit })
        }
        "inspect" => Ok(Command::Inspect {
            job_id: required(job_id, "--job-id")?,
        }),
        "mark-delivered" => Ok(Command::MarkDelivered {
            job_id: required(job_id, "--job-id")?,
            bot_comment_message_id: required(bot_comment_message_id, "--bot-comment-message-id")?,
            actor: bounded(required(actor, "--actor")?, "--actor", 128)?,
            reason: bounded(required(reason, "--reason")?, "--reason", 1000)?,
        }),
        "mark-failed" => Ok(Command::MarkFailed {
            job_id: required(job_id, "--job-id")?,
            actor: bounded(required(actor, "--actor")?, "--actor", 128)?,
            reason: bounded(required(reason, "--reason")?, "--reason", 1000)?,
        }),
        "retry" => {
            if !acknowledged {
                anyhow::bail!("retry requires --acknowledge-duplicate-risk");
            }
            Ok(Command::Retry {
                job_id: required(job_id, "--job-id")?,
                actor: bounded(required(actor, "--actor")?, "--actor", 128)?,
                reason: bounded(required(reason, "--reason")?, "--reason", 1000)?,
            })
        }
        _ => anyhow::bail!("unknown command: {command}"),
    }
}

fn next_string(args: &mut impl Iterator<Item = String>, option: &str) -> anyhow::Result<String> {
    args.next()
        .with_context(|| format!("{option} requires value"))
}
fn next_i64(args: &mut impl Iterator<Item = String>, option: &str) -> anyhow::Result<i64> {
    next_string(args, option)?
        .parse()
        .with_context(|| format!("invalid {option}"))
}
fn next_i32(args: &mut impl Iterator<Item = String>, option: &str) -> anyhow::Result<i32> {
    next_string(args, option)?
        .parse()
        .with_context(|| format!("invalid {option}"))
}
fn required<T>(value: Option<T>, option: &str) -> anyhow::Result<T> {
    value.with_context(|| format!("{option} is required"))
}
fn bounded(value: String, option: &str, max: usize) -> anyhow::Result<String> {
    if value.is_empty() || value.chars().count() > max {
        anyhow::bail!("{option} must contain 1..={max} characters");
    }
    Ok(value)
}
fn print_usage() {
    println!(
        "Usage:\n  reconcile_comment_delivery list [--limit 20]\n  reconcile_comment_delivery inspect --job-id ID\n  reconcile_comment_delivery mark-delivered --job-id ID --bot-comment-message-id ID --actor ACTOR --reason REASON\n  reconcile_comment_delivery mark-failed --job-id ID --actor ACTOR --reason REASON\n  reconcile_comment_delivery retry --job-id ID --actor ACTOR --reason REASON --acknowledge-duplicate-risk"
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{cell::Cell, future::ready};
    use teloxide::prelude::Requester;

    #[tokio::test]
    async fn get_me_rate_limit_does_not_claim_operator_retry() -> anyhow::Result<()> {
        use axum::{Json, Router, routing::post};

        let app = Router::new().fallback(post(|| async {
            Json(serde_json::json!({
                "ok": false,
                "error_code": 429,
                "description": "Too Many Requests: retry after 10",
                "parameters": { "retry_after": 10 },
            }))
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}/", listener.local_addr()?).parse()?;
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let bot = Bot::new("777001:fixture").set_api_url(url);
        let claims = Cell::new(0);
        let result = claim_after_preflight(
            async {
                bot.get_me()
                    .await
                    .map_err(anyhow::Error::from)
                    .map_err(safe_identity_error)
            },
            || {
                claims.set(claims.get() + 1);
                ready(Ok(()))
            },
        )
        .await;
        server.abort();
        let error = result.unwrap_err();
        assert!(error.to_string().contains("rate limited"));
        assert!(!format!("{error:?}").contains("777001:fixture"));
        assert_eq!(claims.get(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn valid_operator_preflight_claims_once_after_success() -> anyhow::Result<()> {
        let prepared = Cell::new(false);
        let claims = Cell::new(0);
        let (identity, job) = claim_after_preflight(
            async {
                prepared.set(true);
                Ok(777001)
            },
            || {
                assert!(prepared.get());
                claims.set(claims.get() + 1);
                ready(Ok(Some(37)))
            },
        )
        .await?;
        assert_eq!((identity, job, claims.get()), (777001, Some(37), 1));
        Ok(())
    }
}
