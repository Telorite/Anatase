#![cfg(feature = "search-turso")]

use std::path::Path;
use std::process::Command;

use sqlx::{Connection, postgres::PgConnection};
use tg_ai_bot_teloxide::features::search_turso::{
    LexicalMode, TursoSearchReadModel, handle_mcp_search, projection::build_shadow_generation,
};

const CHAT: i64 = -1_001_234_567_890;
const OTHER: i64 = -1_002_234_567_890;

fn migration(url: &str, args: &[&str]) -> String {
    let output = Command::new(std::env::var("ANATASE_TEST_MIGRATION_BIN").unwrap())
        .env_clear()
        .env("DATABASE_URL", url)
        .args(args)
        .output()
        .unwrap();
    // Only the test's generated disposable URI is supplied; output assertions
    // are intentionally based on actual CLI success and parity, not a mock API.
    assert!(
        output.status.success(),
        "A {} failed: {}",
        args[0],
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

fn word<'a>(line: &'a str, field: &str) -> &'a str {
    line.split_whitespace()
        .find_map(|s| s.strip_prefix(field))
        .unwrap()
}

async fn connect() -> (String, PgConnection) {
    let url = std::env::var("ANATASE_TEST_SHADOW_PG_URL").unwrap();
    let parsed = url::Url::parse(&url).unwrap();
    assert_eq!(parsed.scheme(), "postgres");
    assert_eq!(parsed.host_str(), Some("127.0.0.1"));
    assert_eq!(parsed.path(), "/anatase_shadow_probe");
    assert!(parsed.port().is_some() && parsed.query().is_none());
    let conn = PgConnection::connect(&url).await.unwrap();
    (url, conn)
}

#[tokio::test]
#[ignore = "requires synthetic loopback PostgreSQL and A CLI; run scripts/check-turso-shadow-search.sh"]
async fn persisted_a_shadow_gates_native_c_search_after_edit_and_delete() -> anyhow::Result<()> {
    let (url, mut pg) = connect().await;
    sqlx::raw_sql(r#"
      CREATE TABLE telegram_user_profiles (
        telegram_user_id bigint PRIMARY KEY, first_name text, last_name text, username text
      );
      CREATE TABLE telegram_messages (
        id bigserial PRIMARY KEY, chat_id bigint NOT NULL, message_id integer NOT NULL,
        user_id bigint, sender_chat_id bigint, text text, created_at timestamptz NOT NULL,
        reply_to_message_id integer, deleted_by_bot_at timestamptz, spam_marked_at timestamptz,
        is_forwarded boolean NOT NULL DEFAULT false,
        is_automatic_forward boolean NOT NULL DEFAULT false,
        UNIQUE (chat_id, message_id)
      );
      INSERT INTO telegram_user_profiles VALUES
        (4294967555, 'Анна', 'Волкова', 'different_handle'),
        (4294967556, NULL, NULL, 'backup_handle');
      INSERT INTO telegram_messages (chat_id,message_id,user_id,text,created_at,reply_to_message_id) VALUES
        (-1001234567890,17,4294967555,'Ёлку нарядили','2026-03-14T11:22:33.123456+03:00',16),
        (-1001234567890,18,4294967556,'Ёлками украсили площадь','2026-03-14T11:22:34+03:00',NULL),
        (-1002234567890,17,4294967555,'Ёлку видели за рекой','2026-03-14T11:22:33+03:00',NULL),
        (-1001234567890,19,4294967555,'Ёлки пропали','2026-03-14T11:22:35+03:00',NULL),
        (-1001234567890,20,4294967555,'Ёлку продают','2026-03-14T11:22:36+03:00',NULL),
        (-1001234567890,21,4294967555,'Ёлку прислали','2026-03-14T11:22:37+03:00',NULL),
        (-1001234567890,22,4294967555,'Ёлку переслали','2026-03-14T11:22:38+03:00',NULL);
      UPDATE telegram_messages SET deleted_by_bot_at=created_at WHERE message_id=19;
      UPDATE telegram_messages SET spam_marked_at=created_at WHERE message_id=20;
      UPDATE telegram_messages SET is_forwarded=true WHERE message_id=21;
      UPDATE telegram_messages SET is_automatic_forward=true WHERE message_id=22;
    "#).execute(&mut pg).await?;

    let temp = tempfile::tempdir()?;
    let path = |name| temp.path().join(name).to_str().unwrap().to_string();
    let snapshot = path("snapshot.jsonl");
    let shadow = path("shadow.db");
    let tables = [
        "--table",
        "telegram_user_profiles",
        "--table",
        "telegram_messages",
    ];
    migration(&url, &[&["install-capture"][..], &tables].concat());
    let export = migration(
        &url,
        &[&["export", "--out", &snapshot][..], &tables].concat(),
    );
    let snapshot_id = word(&export, "id=");
    let seq = word(&export, "watermark=").parse::<i64>()?;
    let target = ["--snapshot", &snapshot, "--turso-path", &shadow];
    let a = |command| migration(&url, &[&[command][..], &target].concat());
    a("import");
    assert!(a("audit").contains("audit ok=true"));

    let build = |at| build_shadow_generation(&shadow, temp.path(), CHAT, snapshot_id, at);
    let initial = build(seq).await?;
    assert_eq!(initial.message_count, 6);
    assert_eq!(initial.capture_seq, seq);
    assert_eq!(initial.snapshot_id, snapshot_id);
    let open = |p: &Path, chat| {
        let p = p.to_str().unwrap().to_owned();
        async move { TursoSearchReadModel::open(&p, chat).await }
    };
    let model = open(&initial.index_path, CHAT).await?;
    assert_eq!(model.lexical_mode, LexicalMode::NativeRuStem);
    let search = |q| handle_mcp_search(&model, q, None, None, None);
    let mut before = search("ёлка").await?.messages;
    before.sort_by_key(|m| m.message_id);
    assert_eq!(
        before.iter().map(|m| m.message_id).collect::<Vec<_>>(),
        [17, 18]
    );
    assert_eq!(before[0].user_id, Some(4_294_967_555));
    assert_eq!(before[0].author_name, "Анна Волкова");
    assert_eq!(before[0].text, "Ёлку нарядили");
    assert_eq!(before[0].created_at, "2026-03-14T08:22:33.123456000Z");
    assert_eq!(before[0].reply_to_message_id, Some(16));
    assert_eq!(before[1].author_name, "backup_handle");
    assert!(search("сосна").await?.messages.is_empty());
    let outside = open(&initial.index_path, OTHER).await?;
    let outside_result = handle_mcp_search(&outside, "ёлка", None, None, None)
        .await?
        .messages;
    assert!(
        outside_result.is_empty(),
        "foreign rows must not be copied to the scoped generation"
    );
    drop(outside);

    // Edit text and profile, physically delete another indexed message, and
    // replay through A's actual capture mechanism, not a fabricated shadow.
    sqlx::raw_sql(r#"
      UPDATE telegram_messages SET text='Сосну посадили' WHERE chat_id=-1001234567890 AND message_id=17;
      DELETE FROM telegram_messages WHERE chat_id=-1001234567890 AND message_id=18;
      UPDATE telegram_user_profiles SET last_name='Петрова' WHERE telegram_user_id=4294967555;
    "#).execute(&mut pg).await?;
    let replayed = a("replay");
    assert_eq!(word(&replayed, "applied="), "3");
    let to = word(&replayed, "to=").parse::<i64>()?;
    assert!(to > seq && a("audit-live").contains("audit ok=true"));

    let existing = || {
        std::fs::read_dir(temp.path())
            .unwrap()
            .filter_map(Result::ok)
            .filter(|entry| {
                entry
                    .file_name()
                    .to_string_lossy()
                    .starts_with("shadow-search-")
            })
            .count()
    };
    let generations = existing();
    assert!(
        build(seq)
            .await
            .unwrap_err()
            .to_string()
            .contains("audited snapshot")
    );
    assert_eq!(existing(), generations);
    let rebuilt = build(to).await?;
    assert_eq!(rebuilt.message_count, 5);
    let current = open(&rebuilt.index_path, CHAT).await?;
    assert!(
        handle_mcp_search(&current, "ёлка", None, None, None)
            .await?
            .messages
            .is_empty()
    );
    let edited = handle_mcp_search(&current, "сосна", None, None, None)
        .await?
        .messages;
    assert_eq!(edited.len(), 1);
    assert_eq!(edited[0].message_id, 17);
    assert_eq!(edited[0].author_name, "Анна Петрова");
    assert_eq!(edited[0].reply_to_message_id, Some(16));
    assert_eq!(search("ёлка").await?.messages.len(), 2); // prior generation untouched
    drop(current);

    // Missing facts and unsupported messages are explicit errors, never
    // silently synthesized authors/captions, never published partial results.
    for (sql, reason) in [
        (
            "UPDATE telegram_messages SET user_id=999 WHERE message_id=17 AND chat_id=-1001234567890",
            "missing user profile",
        ),
        (
            "UPDATE telegram_messages SET user_id=4294967555, text=NULL WHERE message_id=17 AND chat_id=-1001234567890",
            "no text",
        ),
    ] {
        sqlx::query(sql).execute(&mut pg).await?;
        let replayed = a("replay");
        let bad_seq = word(&replayed, "to=").parse::<i64>()?;
        assert!(a("audit-live").contains("audit ok=true"));
        let err = build(bad_seq).await.unwrap_err();
        assert!(format!("{err:#}").contains(reason), "{err:#}");
        assert_eq!(existing(), generations + 1);
    }
    Ok(())
}
