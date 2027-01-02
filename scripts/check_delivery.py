"""Audit direct Telegram writes by Rust function, including fallback arms."""
from collections import Counter
from pathlib import Path
import re

ROOT = Path(__file__).resolve().parents[1] / "src"
# Count the raw Telegram calls per function. Require a delivery boundary
# in the same function unless the path has a narrower policy listed here.
SITES = {
    "telegram/archive.rs": {"send_fixture": (1, "authored health fixture")},
    "bin/dev_bot_smoke_send.rs": {"main": (1, "dev only")},
    "telegram/service_messages.rs": {
        "html_transport": (1, "private transport"),
        "send_html_reply": (3, "deliver"),
        "send_entities": (1, "deliver"),
        "send_rich_html": (3, "deliver"),
        "send_plain_fallback": (1, "private transport"),
        "send_preview": (1, "progress"),
    },
    "telegram/render.rs": {"send_rich_message": (1, "public"), "send_rich_message_reply": (1, "public")},
    "telegram/delivery.rs": {"send_document_reply": (1, "public")},
    "telegram/command_handler.rs": {"run_ask_command": (2, "public"), "send_ask_fallback_message": (1, "public")},
    "telegram/callbacks.rs": {"handle_report_callback": (2, "public")},
    "telegram/ping.rs": {"handle_inner": (1, "health"), "drive_ping": (2, "health")},
    "features/spam_review.rs": {"send_review_message_receipt": (4, "temporary review")},
    "features/voice/pipeline.rs": {"edit_transcription_message": (1, "public")},
    "features/risk_captcha.rs": {"deliver_challenge": (1, "ephemeral")},
    "features/reports/mod.rs": {"send_report_notification": (3, "admin DM")},
}
DELETES = {
    "telegram/callbacks.rs": {"handle_spam_review_callback": 1},
    "telegram/manual_moderation.rs": {"delete_configured_messages": 2},
    "features/service_message_cleanup.rs": {"maybe_delete_join_leave_message": 1},
    "features/risk_captcha.rs": {"delete_audited_messages": 1, "remove_captcha_card": 1, "finish_captcha_card": 1},
    "features/auto_moderation.rs": {"delete_first_message_for_user": 1, "ban_spammer": 1},
}
SCOPES = {
    "telegram/command_handler.rs": ["handle_command"],
    "telegram/updates.rs": ["handle_message", "handle_chat_member"],
    "telegram/callbacks.rs": ["handle_callback_query"],
    "features/spam_review.rs": ["spawn_delivery_worker"],
    "features/first_comment/pipeline.rs": ["process_claimed_comment_with_repo"],
    "features/voice/pipeline.rs": ["process_next_voice_job_with_execution"],
}
RAW = re.compile(r"(?:\.|::)\s*(?:send_(?:message|rich_message|document|photo|audio|video|animation|voice|video_note|media_group|location|venue|contact|poll|dice|sticker|invoice|game|paid_media|checklist)|edit_message_\w+|(?:forward|copy)_messages?)\s*\(|\bdrafter\s*\.\s*finish\s*\(")
FN = re.compile(r"\bfn\s+(\w+)\b")


HEALTH_FIXTURE_START = '#[cfg(all(feature = "turso-origin-audit", unix))]\npub(crate) struct ActualSyntheticHealthArchive {'
HEALTH_FIXTURE_END = "\nasync fn store_health("

def audit_authored_health_fixture(src):
    """Classify only this single audit-only synthetic loopback send."""
    if src.count(HEALTH_FIXTURE_START) != 1 or src.count(HEALTH_FIXTURE_END) != 1:
        raise ValueError("unexpected health fixture boundary")
    start = src.index(HEALTH_FIXTURE_START)
    end = src.index(HEALTH_FIXTURE_END, start)
    compact = re.sub(r"\s+", "", src[start:end])
    required = [
        '#[cfg(all(feature="turso-origin-audit",unix))]pub(crate)structActualSyntheticHealthArchive{lane:HealthArchive,owner:Arc<crate::db::ActualSyntheticRuntimeOwner>,}',
        '#[cfg(all(feature="turso-origin-audit",unix))]implActualSyntheticHealthArchive{',
        'letowner=state.actual_receipt_owner()?.clone();',
        'letidentity=owner.verify_state_binding(&state.config)?;',
        'identity==(123456,-1004242)&&state.health_archive.is_none()&&workers.registered_count(WorkerId::HealthArchive)==0',
        'lane:HealthArchive::spawn_sink(workers,HealthSink::ActualSynthetic(Box::new(state.clone())),),',
        'pub(crate)asyncfnsend_fixture(&self,state:&AppState,port:u16,wire_date:i64,)->anyhow::Result<()>{',
        'Arc::ptr_eq(state.actual_receipt_owner()?,&self.owner)&&port>0&&!self.lane.tx.is_closed()',
        'letrequest=self.owner.prepare_actual_health_archive(&state.config,wire_date).await?;',
        'letclient=reqwest::Client::builder().no_proxy().redirect(reqwest::redirect::Policy::none()).connect_timeout(Duration::from_secs(3)).timeout(Duration::from_secs(5)).build()?;',
        'letbot=teloxide::Bot::with_client("123456:offline",client).set_api_url(format!("http://127.0.0.1:{port}/").parse()?);',
        'letsent=bot.send_message("synthetichealtharchiveconfirmation").chat_id(ChatId(-1004242)).await?;',
        'request.require_matching_confirmation(&sent)?;',
        'letmutpending=capture_public_health(state,ChatId(-1004242),&sent).ok_or_else(',
        'pending.reply.is_none()',
        'pending.report_outgoing=false;',
        'let(completed,wait)=tokio::sync::oneshot::channel();',
        'self.lane.tx.try_send(HealthWrite::ActualConfirmation{confirmation:ActualHealthConfirmation{request,pending},completed,})',
        'wait.await.map_err(',
    ]
    pos = 0
    for marker in required:
        found = compact.find(marker, pos)
        if found < 0:
            raise ValueError(f"health fixture missing {marker}")
        pos = found + len(marker)


def audit(path, source):
    src = re.split(r"#\[cfg\(test\)\]\s*mod tests\s*\{", source)[0]
    if path == "telegram/archive.rs":
        audit_authored_health_fixture(src)
    if path == "telegram/ask_drafter.rs":
        # Its trailing local mock test module additionally requires turso-ops.
        # Do not treat feature-only production code as a test exemption.
        src = re.split(r'#\[cfg\(all\(test,\s*feature\s*=\s*"turso-ops"\)\)\]\s*mod tests\s*\{', src)[0]
    starts = list(FN.finditer(src))
    calls = Counter()
    deletions = Counter()
    expected = SITES.get(path, {})
    for i, match in enumerate(starts):
        name = match[1]
        body = src[match.start():starts[i+1].start() if i+1 < len(starts) else len(src)]
        if name in SCOPES.get(path, []) and "archive::scope(" not in body:
            raise ValueError(f"{path}::{name} lost its archive scope")
        if path == "features/spam_review.rs" and name in {"send_review_message", "send_review_message_receipt"} and "archive::" in body:
            raise ValueError("temporary review cards cannot enter public history")
        if name == "handle_spam_review_callback":
            if not 0 <= body.find(".delete_message(message.chat.id, message.id).await") < body.find("mark_message_deleted_by_bot("):
                raise ValueError("review deletion has no tombstone")
        if path == "features/first_comment/pipeline.rs" and name == "process_claimed_post_comment_job" and "process_claimed_comment_with_repo(" not in body:
            raise ValueError("comment entry lost its scoped delivery helper")
        if path == "features/voice/pipeline.rs":
            if name == "process_next_voice_job" and "process_next_selected_voice_job_with_execution(" not in body:
                raise ValueError("voice entry lost its selected delivery helper")
            if name == "process_next_selected_voice_job_with_execution" and body.count("process_next_voice_job_with_execution(") != 2:
                raise ValueError("voice backend path lost its scoped delivery helper")
        if path == "features/voice/pipeline.rs" and name in {"send_rendered_transcript_tracked", "send_rich_transcript_with_fallback_tracked", "send_regular_transcript"}:
            flags = re.findall(r"archive_checked:\s*([^,]+),", body)
            if flags != (["false", "journal.is_some()"] if name == "send_regular_transcript" else ["false"]):
                raise ValueError("unverified voice archive_checked flag")
        if path == "features/voice/pipeline.rs" and name == "send_regular_transcript":
            compact = re.sub(r"\s+", "", body)
            address = "letvalid=sent.id.0>0&&sent.chat.id==chat_id&&sent.reply_to_message().is_some_and(|r|r.id==source_message_id&&r.chat.id==chat_id)&&sent.document().is_some_and(|doc|doc.file_name.as_deref()==Some(filename.as_str()))&&file_id.as_ref().is_some_and(|id|!id.is_empty());"
            committed = "letarchived=valid&&crate::telegram::archive::committed().await;"
            prior = compact.find("ifletSome(journal)=journal&&(!crate::telegram::archive::committed().await||!journal.begin().await.unwrap_or(false)){returnErr(VoiceDeliveryFailure::Unknown);}")
            send = compact.find(".send_document_reply(chat_id,source_message_id,filename.clone(),body.clone())")
            checked = compact.find(address)
            archived = compact.find(committed)
            refuse = compact.find("if!archived{", archived)
            unknown = compact.find(".resolve(super::repo::VoiceFileOutcome::Unknown).await", refuse)
            stop = compact.find("returnErr(VoiceDeliveryFailure::Unknown);", unknown)
            confirm = compact.find(".resolve(super::repo::VoiceFileOutcome::Confirmed{message_id:sent.id.0,file_id:file_id.as_deref().unwrap(),}).await", stop)
            resolved = compact.find("if!resolved.unwrap_or(false){returnErr(VoiceDeliveryFailure::Unknown);}", confirm)
            flag = compact.find("archive_checked:journal.is_some()", resolved)
            if not (0 <= prior < send < checked < archived < refuse < unknown < stop < confirm < resolved < flag):
                raise ValueError("tracked voice document must confirm address, archive and journal before checked flag")
        if name == "process_voice_job":
            no_speech = body.find("if !crate::telegram::archive::committed().await")
            fence = body.find("if !sent.archive_checked && !crate::telegram::archive::committed().await")
            if not (0 <= no_speech < body.find("mark_voice_job_skipped(") and 0 <= fence < body.find("save_voice_result(")):
                raise ValueError("voice completion must follow its archive fence")
        if name == "deliver_prepared_post_comment":
            fence = body.find("let archived = crate::telegram::archive::committed().await;")
            receipt = body.find("let Some(receipt) = ArchivedCommentReceipt::from_confirmed_message(repo, job, &sent, archived)")
            final = body.find("finalize_completed_post_comment_job(bot, state, repo, job, completed, &receipt, sent.id.0)")
            if not 0 <= fence < receipt < final or "mark_post_comment_delivery_unknown(repo, job)" not in body[receipt:final]:
                raise ValueError("comment completion requires confirmed archive receipt")
        if path == "features/first_comment/repo.rs" and name == "from_confirmed_message" and "if !archive_committed || message.chat.id.0 != job.discussion_chat_id || message.id.0 <= 0" not in body:
            raise ValueError("comment receipt lost its archive/addressability check")
        if count := len(re.findall(r"(?:\.|::)\s*delete_messages?\s*\(", body)):
            deletions[name] += count
        if path == "telegram/ping.rs" and name == "handle_inner":
            if body.count("archive::public_health(") != 1 or not re.search(
                r"archive::public_health\(\s*state,\s*msg.chat.id,\s*send\s*\)", body
            ):
                raise ValueError("ping usage reply must be archived")
        if path == "telegram/ping.rs" and name == "drive_ping":
            if body.count("archive::public_health(") != 2 or not re.search(
                r"archive::public_health\(\s*state,\s*msg.chat.id,\s*drafter.finish\(", body
            ) or not re.search(
                r"Ok\(Ok\(sent\)\) if sent.id.0 == id && sent.chat.id == msg.chat.id =>\s*\{\s*let _ = crate::telegram::archive::public_health\(\s*state,\s*msg.chat.id,\s*async\s*\{\s*Ok::<_, std::convert::Infallible>\(sent\)", body
            ):
                raise ValueError("ping must archive its final edit and selected exact-address edit")
        if path == "telegram/service_messages.rs":
            if name == "html_transport" and not re.search(
                r"with_ephemeral_parameters\(\s*request,\s*receiver_user_id,\s*message_thread_id\s*\)", body
            ):
                raise ValueError("HTML transport lost its ephemeral scope")
            if len(re.findall(r"archive::deliver\(", body)) != len(re.findall(
                r"archive::deliver\(\s*[\w.]+,\s*audience,", body
            )):
                raise ValueError("service transport must preserve its audience")
        n = len(RAW.findall(body))
        if not n:
            continue
        calls[name] += n
        policy = expected.get(name, (0, "unknown"))[1]
        required = {
            "public": "archive::public(",
            "temporary review": "review_keyboard(",
            "health": "archive::public_health(",
            "deliver": "archive::deliver(",
            "ephemeral": "with_captcha_ephemeral_parameters(",
            "admin DM": "ChatId(admin_user_id)",
            "progress": "fn send_preview(",
            "dev only": 'dotenvy::from_filename(".env.dev")',
            "authored health fixture": "127.0.0.1",
            "private transport": f"fn {name}(",
        }.get(policy)
        if not required or required not in body:
            raise ValueError(f"unclassified delivery {path}::{name}")
    if path == "features/voice/pipeline.rs":
        flag_inventory = Counter(re.findall(r"archive_checked:\s*([^,]+),", src))
        if flag_inventory != Counter({"bool": 1, "false": 3, "journal.is_some()": 1}):
            raise ValueError("unexpected voice archive_checked issuance site")
    if deletions != DELETES.get(path, {}):
        raise ValueError(f"review deletion inventory for {path}: {deletions}")
    if calls != {k: v[0] for k, v in expected.items()}:
        raise ValueError(f"review delivery inventory for {path}: {calls}")
    if path == "telegram/service_messages.rs" and not re.search(r"archive::deliver\(\s*chat_id,\s*audience,\s*html_transport\(", src):
        raise ValueError("unscoped HTML transport")


def main():
    for path in ROOT.rglob("*.rs"):
        audit(str(path.relative_to(ROOT)), path.read_text())
    for name in set(SITES) | set(SCOPES) | set(DELETES):
        assert (ROOT / name).is_file()
    for path, src in [
        ("telegram/archive.rs", (ROOT / "telegram/archive.rs").read_text().replace(".no_proxy()", "")),
        ("telegram/callbacks.rs", (ROOT / "telegram/callbacks.rs").read_text().replace("bot.delete_message(", "mark_message_deleted_by_bot();bot.delete_message(")),
        ("features/voice/pipeline.rs", (ROOT / "features/voice/pipeline.rs").read_text().replace("if !crate::telegram::archive::committed().await", "let _ = crate::telegram::archive::committed().await; if false")),
        ("features/first_comment/pipeline.rs", (ROOT / "features/first_comment/pipeline.rs").read_text().replace("let archived = crate::telegram::archive::committed().await;", "let archived = true;")),
        ("features/first_comment/repo.rs", (ROOT / "features/first_comment/repo.rs").read_text().replace("if !archive_committed || message.chat.id.0 != job.discussion_chat_id || message.id.0 <= 0", "if false")),
        ("features/voice/pipeline.rs", (ROOT / "features/voice/pipeline.rs").read_text().replace("if !sent.archive_checked && !crate::telegram::archive::committed().await", "if false")),
        ("features/voice/pipeline.rs", (ROOT / "features/voice/pipeline.rs").read_text().replace("archive_checked: false,", "archive_checked: true,")),
        ("features/voice/pipeline.rs", (ROOT / "features/voice/pipeline.rs").read_text().replace("let archived = valid && crate::telegram::archive::committed().await;", "let archived = true;")),
        ("features/voice/pipeline.rs", (ROOT / "features/voice/pipeline.rs").read_text().replace("let valid = sent.id.0 > 0", "let valid = true")),
        ("features/voice/pipeline.rs", (ROOT / "features/voice/pipeline.rs").read_text().replace("!journal.begin().await.unwrap_or(false)", "false")),
        ("telegram/callbacks.rs", (ROOT / "telegram/callbacks.rs").read_text().replace("mark_message_deleted_by_bot(", "lost(")),
        ("features/first_comment/pipeline.rs", (ROOT / "features/first_comment/pipeline.rs").read_text().replace("archive::committed(", "bypass(")),
        ("features/spam_review.rs", (ROOT / "features/spam_review.rs").read_text().replace("bot.edit_message_text(", "archive::public(chat, bot.edit_message_text(")),
        ("other.rs", "async fn bypass(){bot.delete_message(chat,id).await;}"),
        ("telegram/service_messages.rs", (ROOT / "telegram/service_messages.rs").read_text().replace("chat_id, audience, async", "chat_id, MessageAudience::Public, async")),
        ("telegram/service_messages.rs", (ROOT / "telegram/service_messages.rs").read_text().replace("with_ephemeral_parameters(request, receiver_user_id, message_thread_id)", "request")),
        ("other.rs", "async fn bypass(){bot.send_photo(photo).await;}"),
        ("telegram/render.rs", (ROOT / "telegram/render.rs").read_text().replace("archive::public(", "bypass(")),
        ("telegram/updates.rs", (ROOT / "telegram/updates.rs").read_text().replace("archive::scope(", "ignore(")),
        ("telegram/ping.rs", (ROOT / "telegram/ping.rs").read_text().replace("archive::public_health(", "archive::public(")),
        ("telegram/ping.rs", (ROOT / "telegram/ping.rs").read_text().replace("sent.id.0 == id && sent.chat.id == msg.chat.id", "true")),
        ("telegram/ask_drafter.rs", (ROOT / "telegram/ask_drafter.rs").read_text().replace('#[cfg(all(test, feature = "turso-ops"))]', '#[cfg(feature = "turso-ops")]')),
    ]:
        try:
            audit(path, src)
        except ValueError:
            continue
        raise AssertionError(f"missed delivery bypass in {path}")
    print("Telegram delivery inventory and negative controls passed")


if __name__ == "__main__":
    main()
