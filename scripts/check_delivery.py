"""Audit direct Telegram writes by Rust function, including fallback arms."""
from collections import Counter
from pathlib import Path
import re

ROOT = Path(__file__).resolve().parents[1] / "src"
# Count the raw Telegram calls per function. Require a delivery boundary
# in the same function unless the path has a narrower policy listed here.
SITES = {
    "bin/dev_bot_smoke_send.rs": {"main": (1, "dev only")},
    "telegram/service_messages.rs": {
        "html_transport": (3, "private transport"),
        "send_html_reply": (3, "deliver"),
        "send_entities": (1, "deliver"),
        "send_rich_html": (3, "deliver"),
        "send_plain_fallback": (1, "private transport"),
        "send_preview": (1, "progress"),
    },
    "telegram/render.rs": {"send_rich_message": (1, "public"), "send_rich_message_reply": (1, "public")},
    "telegram/delivery.rs": {"send_document_reply": (1, "public")},
    "telegram/command_handler.rs": {"run_ask_command": (2, "public"), "send_ask_fallback": (1, "public")},
    "telegram/callbacks.rs": {"handle_report_callback": (2, "public")},
    "telegram/ping.rs": {"handle": (2, "health")},
    "features/spam_review.rs": {"send_review_message": (4, "temporary review")},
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
    "features/first_comment/pipeline.rs": ["process_claimed_post_comment_job"],
    "features/voice/pipeline.rs": ["process_next_voice_job"],
}
RAW = re.compile(r"(?:\.|::)\s*(?:send_(?:message|rich_message|document|photo|audio|video|animation|voice|video_note|media_group|location|venue|contact|poll|dice|sticker|invoice|game|paid_media|checklist)|edit_message_\w+|(?:forward|copy)_messages?)\s*\(|\bdrafter\s*\.\s*finish\s*\(")
FN = re.compile(r"\bfn\s+(\w+)\b")


def audit(path, source):
    src = re.split(r"#\[cfg\(test\)\]\s*mod tests\s*\{", source)[0]
    starts = list(FN.finditer(src))
    calls = Counter()
    deletions = Counter()
    expected = SITES.get(path, {})
    for i, match in enumerate(starts):
        name = match[1]
        body = src[match.start():starts[i+1].start() if i+1 < len(starts) else len(src)]
        if name in SCOPES.get(path, []) and "archive::scope(" not in body:
            raise ValueError(f"{path}::{name} lost its archive scope")
        if name == "send_review_message" and "archive::" in body:
            raise ValueError("temporary review cards cannot enter public history")
        if name == "handle_spam_review_callback":
            if not 0 <= body.find(".delete_message(message.chat.id, message.id).await?") < body.find("mark_message_deleted_by_bot("):
                raise ValueError("review deletion has no tombstone")
        if name in {"deliver_prepared_post_comment","process_voice_job"} and "if !crate::telegram::archive::committed().await" not in body:
            raise ValueError("archive failure must guard job completion")
        if name == "process_voice_job" and body.find("archive::committed(") >= body.find("save_voice_result("):
            raise ValueError("voice completed before archive")
        if name == "deliver_prepared_post_comment":
            fence = body.find("archive::committed(")
            if not 0 <= fence < body.find("finalize_completed_post_comment_job("):
                raise ValueError("comment completion precedes archive commit")
        if count := len(re.findall(r"(?:\.|::)\s*delete_messages?\s*\(", body)):
            deletions[name] += count
        if path == "telegram/ping.rs" and name == "handle":
            if body.count("archive::public_health(") != 2 or not re.search(
                r"archive::public_health\(\s*state,\s*msg.chat.id,\s*drafter.finish\(", body
            ):
                raise ValueError("ping must archive its final edit and usage reply")
        if path == "telegram/service_messages.rs":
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
            "private transport": f"fn {name}(",
        }.get(policy)
        if not required or required not in body:
            raise ValueError(f"unclassified delivery {path}::{name}")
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
        ("telegram/callbacks.rs", (ROOT / "telegram/callbacks.rs").read_text().replace("bot.delete_message(", "mark_message_deleted_by_bot();bot.delete_message(")),
        ("features/voice/pipeline.rs", (ROOT / "features/voice/pipeline.rs").read_text().replace("if !crate::telegram::archive::committed().await", "let _ = crate::telegram::archive::committed().await; if false")),
        ("features/first_comment/pipeline.rs", (ROOT / "features/first_comment/pipeline.rs").read_text().replace("if !crate::telegram::archive::committed().await", "let _ = crate::telegram::archive::committed().await; if false")),
        ("telegram/callbacks.rs", (ROOT / "telegram/callbacks.rs").read_text().replace("mark_message_deleted_by_bot(", "lost(")),
        ("features/first_comment/pipeline.rs", (ROOT / "features/first_comment/pipeline.rs").read_text().replace("archive::committed(", "bypass(")),
        ("features/spam_review.rs", (ROOT / "features/spam_review.rs").read_text().replace("bot.edit_message_text(", "archive::public(chat, bot.edit_message_text(")),
        ("other.rs", "async fn bypass(){bot.delete_message(chat,id).await;}"),
        ("telegram/service_messages.rs", (ROOT / "telegram/service_messages.rs").read_text().replace("chat_id, audience, async", "chat_id, MessageAudience::Public, async")),
        ("other.rs", "async fn bypass(){bot.send_photo(photo).await;}"),
        ("telegram/render.rs", (ROOT / "telegram/render.rs").read_text().replace("archive::public(", "bypass(")),
        ("telegram/updates.rs", (ROOT / "telegram/updates.rs").read_text().replace("archive::scope(", "ignore(")),
        ("telegram/ping.rs", (ROOT / "telegram/ping.rs").read_text().replace("archive::public_health(", "archive::public(")),
    ]:
        try:
            audit(path, src)
        except ValueError:
            continue
        raise AssertionError(f"missed delivery bypass in {path}")
    print("Telegram delivery inventory and negative controls passed")


if __name__ == "__main__":
    main()
