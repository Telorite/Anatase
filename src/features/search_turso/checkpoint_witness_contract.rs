//! Synthetic contract for an independent deployment witness. No owner,
//! transport, freeze authority or deployment action is constructed here.
//! All approval hashes, time, and expected scope are independent inputs.
use super::*;
use std::io::Read;

use crate::features::search_turso::witness_contract::{
    Binding, Closure, Intent, LIMIT, Phase, PhysicalPin, State, decode_pinned, reserve_state,
    seal_state,
};

fn current_raw(store: &LockedStore) -> anyhow::Result<Vec<u8>> {
    store.lock.revalidate()?;
    let path = store.root.join("checkpoint.json");
    ensure!(
        fs::symlink_metadata(&path)?.file_type().is_file(),
        "invalid fixture checkpoint"
    );
    let mut bytes = Vec::new();
    File::open(path)?
        .take((LIMIT + 1) as u64)
        .read_to_end(&mut bytes)?;
    ensure!(bytes.len() <= LIMIT, "oversized fixture checkpoint");
    Ok(bytes)
}

fn binding() -> Binding {
    Binding {
        instance: "cursed".into(),
        bot: 1,
        chat: -100,
        candidate: "a".repeat(40),
        image_sha256: "b".repeat(64),
        schema_program_sha256: "c".repeat(64),
        freeze_id: "d".repeat(64),
        profile_metadata_sha256: "e".repeat(64),
        post_floor_pins_sha256: "f".repeat(64),
        lineage_sha256: "1".repeat(64),
        epoch: "2".repeat(32),
    }
}
fn fixtures() -> anyhow::Result<(Vec<u8>, Intent)> {
    let mut previous = binding();
    previous.freeze_id = "3".repeat(64);
    previous.epoch = "4".repeat(32);
    let raw = serde_json::to_vec(&State {
        version: 1,
        generation: 1,
        binding: previous,
        nonce: "5".repeat(64),
        phase: Phase::Sealed,
        intent_sha256: "6".repeat(64),
        closure_sha256: Some("7".repeat(64)),
    })?;
    let intent = Intent {
        version: 1,
        binding: binding(),
        predecessor_sha256: digest(&raw),
        nonce: "8".repeat(64),
        generation: 2,
        not_before: 10,
        expires_at: 20,
    };
    Ok((raw, intent))
}
fn closure(intent: &Intent, sha: &str) -> Closure {
    let pin = PhysicalPin {
        sha256: "9".repeat(64),
        bytes: 42,
    };
    Closure {
        version: 1,
        binding: intent.binding.clone(),
        intent_sha256: sha.into(),
        generation: intent.generation,
        main: pin.clone(),
        wal: Some(pin),
        logical_state_sha256: "0".repeat(64),
        receipt_sha256: "a".repeat(64),
        cursor_sha256: "b".repeat(64),
        index_generation_sha256: "c".repeat(64),
        revision: 0,
    }
}

#[test]
fn external_witness_one_reserved_intent_one_seal() -> anyhow::Result<()> {
    let (old, intent) = fixtures()?;
    let raw = serde_json::to_vec(&intent)?;
    let old_sha = digest(&old);
    let intent_sha = digest(&raw);
    let expected = binding(); // independent fixture observer, not deserialized from offered file
    let tmp = fresh_with_bytes(&old)?;
    let inode = lock_identity(tmp.path())?;
    let store = owned(tmp.path())?;
    assert!(matches!(acquire(tmp.path())?, Acquire::Busy));
    for now in [9, 20, 21] {
        assert!(reserve_state(&old, &old_sha, &raw, &intent_sha, &expected, now).is_err());
    }
    let mut wrong = expected.clone();
    wrong.chat -= 1;
    assert!(reserve_state(&old, &old_sha, &raw, &intent_sha, &wrong, 10).is_err());
    for changed in [
        Intent {
            generation: 1,
            ..intent.clone()
        },
        Intent {
            predecessor_sha256: "1".repeat(64),
            ..intent.clone()
        },
        Intent {
            nonce: "5".repeat(64),
            ..intent.clone()
        },
        Intent {
            expires_at: 3611,
            ..intent.clone()
        },
    ] {
        let altered = serde_json::to_vec(&changed)?;
        assert!(reserve_state(&old, &old_sha, &altered, &digest(&altered), &expected, 10).is_err());
    }
    let duplicate = format!(
        "{{\"version\":1,{}",
        std::str::from_utf8(&raw)?.strip_prefix('{').unwrap()
    )
    .into_bytes();
    assert!(
        reserve_state(
            &old,
            &old_sha,
            &duplicate,
            &digest(&duplicate),
            &expected,
            10
        )
        .is_err()
    );
    assert!(decode_pinned::<Intent>(&vec![b'a'; LIMIT + 1], &"a".repeat(64)).is_err());
    assert_eq!(current_raw(&store)?, old);
    let reserved = serde_json::to_vec(&reserve_state(
        &current_raw(&store)?,
        &old_sha,
        &raw,
        &intent_sha,
        &expected,
        10,
    )?)?;
    store.publish_bytes(&reserved, None)?;
    let reserved_sha = digest(&reserved);
    let current = current_raw(&store)?;
    assert!(reserve_state(&current, &old_sha, &raw, &intent_sha, &expected, 10).is_err());
    assert!(reserve_state(&current, &reserved_sha, &raw, &intent_sha, &expected, 10).is_err());
    let close = closure(&intent, &intent_sha);
    let close_raw = serde_json::to_vec(&close)?;
    let close_sha = digest(&close_raw);
    let mut missing: serde_json::Value = serde_json::from_slice(&close_raw)?;
    missing.as_object_mut().unwrap().remove("wal");
    let missing = serde_json::to_vec(&missing)?;
    assert!(decode_pinned::<Closure>(&missing, &digest(&missing)).is_err());
    let mut unknown: serde_json::Value = serde_json::from_slice(&close_raw)?;
    unknown
        .as_object_mut()
        .unwrap()
        .insert("extra".into(), true.into());
    let unknown = serde_json::to_vec(&unknown)?;
    assert!(decode_pinned::<Closure>(&unknown, &digest(&unknown)).is_err());
    for changed in [
        Closure {
            wal: None,
            ..close.clone()
        },
        Closure {
            cursor_sha256: "d".repeat(64),
            ..close.clone()
        },
        Closure {
            index_generation_sha256: "d".repeat(64),
            ..close.clone()
        },
        Closure {
            receipt_sha256: "d".repeat(64),
            ..close.clone()
        },
    ] {
        let altered = serde_json::to_vec(&changed)?;
        assert!(
            seal_state(
                &current,
                &reserved_sha,
                &raw,
                &intent_sha,
                &expected,
                19,
                &altered,
                &close_sha
            )
            .is_err()
        );
    }
    assert!(
        seal_state(
            &current,
            &reserved_sha,
            &raw,
            &intent_sha,
            &expected,
            20,
            &close_raw,
            &close_sha
        )
        .is_err()
    );
    assert_eq!(current_raw(&store)?, reserved);
    let sealed = serde_json::to_vec(&seal_state(
        &current,
        &reserved_sha,
        &raw,
        &intent_sha,
        &expected,
        19,
        &close_raw,
        &close_sha,
    )?)?;
    store.publish_bytes(&sealed, None)?;
    drop(store);
    let store = owned(tmp.path())?;
    let current = current_raw(&store)?;
    assert_eq!(current, sealed);
    let state: State = decode_pinned(&current, &digest(&sealed))?;
    assert_eq!(state.phase, Phase::Sealed);
    assert!(
        seal_state(
            &current,
            &digest(&sealed),
            &raw,
            &intent_sha,
            &expected,
            19,
            &close_raw,
            &close_sha
        )
        .is_err()
    );
    assert_eq!(lock_identity(tmp.path())?, inode);
    Ok(())
}

pub(super) fn crash_reserve(store: &LockedStore, boundary: Boundary) -> anyhow::Result<()> {
    let (old, intent) = fixtures()?;
    let raw = serde_json::to_vec(&intent)?;
    let state = reserve_state(
        &current_raw(store)?,
        &digest(&old),
        &raw,
        &digest(&raw),
        &binding(),
        10,
    )?;
    store.publish_bytes(&serde_json::to_vec(&state)?, Some(boundary))
}

#[test]
fn external_witness_reserved_crash_does_not_remint() -> anyhow::Result<()> {
    for boundary in Boundary::ALL {
        let (old, intent) = fixtures()?;
        let raw = serde_json::to_vec(&intent)?;
        let old_sha = digest(&old);
        let intent_sha = digest(&raw);
        let reserved = serde_json::to_vec(&reserve_state(
            &old,
            &old_sha,
            &raw,
            &intent_sha,
            &binding(),
            10,
        )?)?;
        let tmp = fresh_with_bytes(&old)?;
        let status =
            child(tmp.path(), &format!("witness-reserve-{}", boundary.name()))?.finish()?;
        assert_eq!(status.code(), Some(CRASH_CODE));
        let store = owned(tmp.path())?;
        let current = current_raw(&store)?;
        assert_eq!(
            current,
            if boundary.renamed() {
                reserved.clone()
            } else {
                old.clone()
            }
        );
        // Independent later minimum must refuse a restored old file. A
        // visible pending reservation must reject replacement even if its
        // own current hash was independently retained.
        assert!(
            reserve_state(
                &current,
                &digest(&reserved),
                &raw,
                &intent_sha,
                &binding(),
                10
            )
            .is_err()
        );
        assert_eq!(current_raw(&store)?, current);
    }
    Ok(())
}
