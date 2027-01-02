#![cfg(feature = "search-turso")]

use std::process::Command;

use sqlx::{Connection, postgres::PgConnection};
use tg_ai_bot_teloxide::features::search_turso::projection::build_gemma2_shadow_generation;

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
async fn pgvector_shadow_to_c_preserves_512d_bits_and_native_cosine() -> anyhow::Result<()> {
    let (url, mut pg) = connect().await;
    sqlx::raw_sql(r#"
      CREATE EXTENSION vector;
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
      CREATE TABLE telegram_message_embeddings_gemma2 (
        chat_id bigint NOT NULL, message_id integer NOT NULL,
        status text NOT NULL, embedding vector(512), embedding_model text,
        PRIMARY KEY(chat_id,message_id)
      );
      INSERT INTO telegram_message_embeddings_gemma2 VALUES
        (-1001234567890,17,'ready',(ARRAY[0.12345679::real,'-0'::real,0.75::real]||array_fill(0::real,ARRAY[509]))::vector,'gemma2@fixture'),
        (-1001234567890,18,'pending',NULL,NULL),
        (-1002234567890,17,'ready',(ARRAY[0.5::real,0.25::real]||array_fill(0::real,ARRAY[510]))::vector,'gemma2@fixture');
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
        "--table",
        "telegram_message_embeddings_gemma2",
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

    let output_paths = || std::fs::read_dir(temp.path()).unwrap().count();
    let before = output_paths();
    let wrong = build_gemma2_shadow_generation(
        &shadow,
        temp.path(),
        CHAT,
        snapshot_id,
        seq,
        "another-model",
    )
    .await
    .unwrap_err();
    assert!(wrong.to_string().contains("model differs"));
    assert_eq!(
        output_paths(),
        before,
        "invalid embedding published a generation"
    );
    let result = build_gemma2_shadow_generation(
        &shadow,
        temp.path(),
        CHAT,
        snapshot_id,
        seq,
        "gemma2@fixture",
    )
    .await?;

    let db = turso::Builder::new_local(result.index_path.to_str().unwrap())
        .experimental_index_method(true)
        .read_only(true)
        .build()
        .await?;
    let conn = db.connect()?;
    let stamped = conn
        .prepare("select value from meta where key='offline_gemma2_model'")
        .await?
        .query_row(())
        .await?
        .get::<String>(0)?;
    assert_eq!(stamped, "gemma2@fixture");
    let mut basis = vec![0.0_f32; 512];
    basis[0] = 1.0;
    let query: Vec<u8> = basis.iter().flat_map(|x| x.to_le_bytes()).collect();
    for chat in [CHAT, OTHER] {
        let scoped = build_gemma2_shadow_generation(
            &shadow,
            temp.path(),
            chat,
            snapshot_id,
            seq,
            "gemma2@fixture",
        )
        .await?;
        let scoped_db = turso::Builder::new_local(scoped.index_path.to_str().unwrap())
            .experimental_index_method(true)
            .read_only(true)
            .build()
            .await?;
        let scoped_conn = scoped_db.connect()?;
        let excluded = scoped_conn
            .prepare("select count(*) from docs where chat_id<>?1")
            .await?
            .query_row((chat,))
            .await?
            .get::<i64>(0)?;
        assert_eq!(
            excluded, 0,
            "another chat persisted in a scoped vector generation"
        );
        let expected: (Vec<u8>,f64)=sqlx::query_as(
            "select vector_send(embedding), embedding <=> ((ARRAY[1::real]||array_fill(0::real,ARRAY[511]))::vector)
             from telegram_message_embeddings_gemma2 where chat_id=$1 and message_id=17",
        ).bind(chat).fetch_one(&mut pg).await?;
        let row=scoped_conn.prepare("select embedding, vector_distance_cos(embedding,?1) from docs where chat_id=?2 and message_id=17")
            .await?.query_row((query.clone(),chat)).await?;
        let turso: Vec<u8> = row.get(0)?;
        assert_eq!(turso.len(), 2048);
        assert_eq!(expected.0.len(), 2052);
        // Pgvector's wire envelope is dimensionality and reserved fields
        // followed by network-order IEEE-754 scalar bits.
        assert_eq!(&expected.0[..4], &[2, 0, 0, 0]);
        if chat == CHAT {
            assert_eq!(&expected.0[8..12], &(-0.0_f32).to_be_bytes());
        }
        let (source_words, source_tail) = expected.0[4..].as_chunks::<4>();
        let (native_words, native_tail) = turso.as_chunks::<4>();
        assert!(source_tail.is_empty() && native_tail.is_empty());
        for (src, dst) in source_words.iter().zip(native_words) {
            assert_eq!(u32::from_be_bytes(*src), u32::from_le_bytes(*dst));
        }
        let distance: f64 = row.get(1)?;
        assert!((distance - expected.1).abs() < 2e-6);
    }
    let missing = conn
        .prepare("select length(embedding) from docs where chat_id=?1 and message_id=18")
        .await?
        .query_row((CHAT,))
        .await?
        .get::<i64>(0)?;
    assert_eq!(missing, 0);
    Ok(())
}
