//! Private actual retained-owner index generations. Not a serving/Ready
//! manifest or a restart authority. Only the exact authored synthetic lane
//! can call this, and the original prepared generation is never replaced.
use super::*;
use crate::{
    config::Config,
    features::search_turso::{
        native_revision::verify_actual_mock_committed_revision_on,
        readiness::{ShadowPin, build_checked_actual_index_on, verify_checked_actual_index_on},
        witness_control_record::RootPin,
    },
};
use std::{
    fs::{File, Metadata, Permissions},
    os::unix::fs::{MetadataExt, PermissionsExt},
    sync::Arc,
};
use turso::transaction::TransactionBehavior;
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RefreshedIndexPin {
    current: bool,
    output_root_sha256: String,
    generation: PhysicalPin,
    content_sha256: String,
    count: usize,
    revision: RevisionToken,
    cursor_sha256: String,
    built_from_control_sha256: String,
}
impl RefreshedIndexPin {
    pub(super) fn validate(&self, record: &RuntimeCheckpoint) -> Result<()> {
        self.generation.validate()?;
        let distinct = |p: &PhysicalPin| {
            p.root_identity_sha256 != self.generation.root_identity_sha256
                && p.main_identity_sha256 != self.generation.main_identity_sha256
                && p.root_identity_sha256 != self.output_root_sha256
        };
        ensure!(
            record.cursor.serial == 2
                && record.worker.as_ref().is_some_and(|w| w.is_ready())
                && self.count > 0
                && [
                    &self.output_root_sha256,
                    &self.content_sha256,
                    &self.cursor_sha256,
                    &self.built_from_control_sha256
                ]
                .into_iter()
                .all(|v| valid_sha(v))
                && self.output_root_sha256 != self.generation.root_identity_sha256
                && distinct(&record.index)
                && distinct(&record.staging)
                && record.revision.preserves_exact_epoch(&self.revision)
                && (!self.current
                    || (self.revision == record.revision
                        && self.cursor_sha256 == record.cursor.checkpoint_sha256)),
            "actual refreshed index pin differs from local current"
        );
        Ok(())
    }
}
pub(super) fn stale(pin: &Option<RefreshedIndexPin>) -> Option<RefreshedIndexPin> {
    pin.clone().map(|mut p| {
        p.current = false;
        p
    })
}
pub(super) fn is_publication(prior: &RuntimeCheckpoint, next: &RuntimeCheckpoint) -> bool {
    next.refreshed_index != prior.refreshed_index
        && next.refreshed_index.as_ref().is_some_and(|p| p.current)
}
pub(super) fn validate_successor(
    prior: &RuntimeCheckpoint,
    next: &RuntimeCheckpoint,
    control: &str,
) -> Result<()> {
    let index = next
        .refreshed_index
        .as_ref()
        .context("missing refreshed index")?;
    ensure!(
        prior.refreshed_index.as_ref().is_none_or(|p| !p.current
            && p.output_root_sha256 != index.output_root_sha256
            && p.generation.root_identity_sha256 != index.generation.root_identity_sha256)
            && index.current
            && index.built_from_control_sha256 == control
            && index.cursor_sha256 == prior.cursor.checkpoint_sha256
            && index.revision == prior.revision
            && next.phase == prior.phase
            && next.cursor == prior.cursor
            && next.previous_cursor_sha256 == prior.previous_cursor_sha256
            && next.staging == prior.staging
            && next.revision == prior.revision
            && next.personal_epoch == prior.personal_epoch
            && next.terminal_count == prior.terminal_count
            && next.latest_terminal == prior.latest_terminal
            && next.terminal_chain_sha256 == prior.terminal_chain_sha256
            && next.worker == prior.worker
            && next.membership == prior.membership
            && next.profile_refresh == prior.profile_refresh,
        "actual refreshed index publication changed source state"
    );
    Ok(())
}
fn same_dir(a: &Metadata, b: &Metadata) -> bool {
    a.is_dir()
        && b.is_dir()
        && a.mode() & 0o077 == 0
        && b.mode() & 0o077 == 0
        && (a.dev(), a.ino(), a.uid()) == (b.dev(), b.ino(), b.uid())
}
fn check_dir(file: &File, path: &Path, identity: PrivateIdentity) -> Result<()> {
    ensure!(
        PrivateIdentity::directory(path)? == identity
            && same_dir(&file.metadata()?, &fs::symlink_metadata(path)?),
        "actual index directory identity changed"
    );
    Ok(())
}
fn open_output_file(path: &Path, uid: u32) -> Result<File> {
    let before = fs::symlink_metadata(path)?;
    ensure!(
        before.is_file() && before.nlink() == 1 && before.uid() == uid,
        "actual index output file type differs"
    );
    let file = File::open(path)?;
    ensure!(
        same_open_file(&before, &file.metadata()?)
            && same_open_file(&before, &fs::symlink_metadata(path)?),
        "actual index output file changed at open"
    );
    file.set_permissions(Permissions::from_mode(0o600))?;
    file.sync_all()?;
    PrivateIdentity::regular(path)?;
    Ok(file)
}
/// Retained exact output directory/closed main+WAL descriptors. Never a
/// path-derived authority or generic search model. Old stale artifacts remain
/// pinned in memory; no deletion, replacement, or restart/reopen adoption.
pub(super) struct RetainedIndexArtifact {
    root: RootPin,
    root_fd: File,
    generation_path: PathBuf,
    generation_identity: PrivateIdentity,
    generation_fd: File,
    main: File,
    wal: Option<File>,
    pin: RefreshedIndexPin,
}
impl RetainedIndexArtifact {
    fn index_path(&self) -> PathBuf {
        self.generation_path.join("search.db")
    }
    fn matches(&self, pin: &RefreshedIndexPin) -> bool {
        let mut p = self.pin.clone();
        p.current = pin.current;
        &p == pin
    }
    fn check(&self) -> Result<()> {
        check_dir(&self.root_fd, &self.root.path, self.root.identity)?;
        check_dir(
            &self.generation_fd,
            &self.generation_path,
            self.generation_identity,
        )?;
        let mut entries = fs::read_dir(&self.root.path)?;
        ensure!(
            entries
                .next()
                .transpose()?
                .is_some_and(|e| e.path() == self.generation_path)
                && entries.next().is_none(),
            "actual refreshed root membership changed"
        );
        let names = fs::read_dir(&self.generation_path)?
            .map(|e| Ok::<_, std::io::Error>(e?.file_name()))
            .collect::<std::io::Result<std::collections::BTreeSet<_>>>()?;
        let mut expected =
            std::collections::BTreeSet::from([std::ffi::OsString::from("search.db")]);
        if self.wal.is_some() {
            expected.insert("search.db-wal".into());
        }
        ensure!(
            names == expected,
            "actual refreshed index generation membership changed"
        );
        let main_path = self.index_path();
        let compare = || -> Result<()> {
            ensure!(
                same_open_file(&self.main.metadata()?, &fs::symlink_metadata(&main_path)?),
                "actual refreshed main descriptor changed"
            );
            if let Some(wal) = &self.wal {
                ensure!(
                    same_open_file(
                        &wal.metadata()?,
                        &fs::symlink_metadata(self.generation_path.join("search.db-wal"))?
                    ),
                    "actual refreshed WAL descriptor changed"
                );
            }
            Ok(())
        };
        compare()?;
        ensure!(
            PhysicalPin::inspect(&main_path)? == self.pin.generation,
            "actual refreshed index physical hash changed"
        );
        compare()?;
        check_dir(&self.root_fd, &self.root.path, self.root.identity)?;
        check_dir(
            &self.generation_fd,
            &self.generation_path,
            self.generation_identity,
        )
    }
    fn close(
        root: RootPin,
        root_fd: File,
        built: &crate::features::search_turso::readiness::ActualIndexGeneration,
        current: &PublishedCurrent,
    ) -> Result<Self> {
        check_dir(&root_fd, &root.path, root.identity)?;
        let path = built.index_path();
        let generation_path = path
            .parent()
            .context("missing generation parent")?
            .to_owned();
        ensure!(
            generation_path.parent() == Some(root.path.as_path())
                && path.file_name().is_some_and(|n| n == "search.db")
                && built.revision() == &current.record.revision,
            "actual index generation escaped or revision differs"
        );
        let generation_identity = PrivateIdentity::directory(&generation_path)?;
        let generation_fd = File::open(&generation_path)?;
        check_dir(&generation_fd, &generation_path, generation_identity)?;
        let uid = generation_fd.metadata()?.uid();
        let main = open_output_file(path, uid)?;
        let wal_path = generation_path.join("search.db-wal");
        let wal = match fs::symlink_metadata(&wal_path) {
            Ok(_) => Some(open_output_file(&wal_path, uid)?),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
            Err(e) => return Err(e.into()),
        };
        generation_fd.sync_all()?;
        root_fd.sync_all()?;
        let pin = RefreshedIndexPin {
            current: true,
            output_root_sha256: inode_pin(root.identity),
            generation: PhysicalPin::inspect(path)?,
            content_sha256: built.content_digest().into(),
            count: built.message_count(),
            revision: built.revision().clone(),
            cursor_sha256: current.record.cursor.checkpoint_sha256.clone(),
            built_from_control_sha256: current.sha256.clone(),
        };
        let result = Self {
            root,
            root_fd,
            generation_path,
            generation_identity,
            generation_fd,
            main,
            wal,
            pin,
        };
        result.check()?;
        Ok(result)
    }
}
pub(super) fn check_retained_indexes(
    owner: &InitializedRuntimeOwner,
    current: &PublishedCurrent,
) -> Result<()> {
    let all = owner
        .refreshed_artifacts
        .lock()
        .map_err(|_| anyhow::anyhow!("actual retained index lock poisoned"))?;
    for artifact in all.iter() {
        artifact.check()?;
    }
    if let Some(pin) = &current.record.refreshed_index {
        ensure!(
            all.iter().filter(|a| a.matches(pin)).count() == 1,
            "actual refreshed current lacks retained artifact"
        );
    }
    Ok(())
}
fn no_overlap(a: &RootPin, b: &RootPin) -> Result<()> {
    ensure!(
        a.identity != b.identity && !a.path.starts_with(&b.path) && !b.path.starts_with(&a.path),
        "actual refreshed index root overlaps protected input"
    );
    Ok(())
}
fn open_root(owner: &InitializedRuntimeOwner, root: &RootPin) -> Result<File> {
    for protected in [
        &owner.storage.prior.rollout,
        &owner.storage.prior.control,
        &owner.storage.prior.protected[0],
        &owner.storage.prior.protected[1],
        &owner.storage.index_output_root,
    ] {
        no_overlap(root, protected)?;
    }
    // All independently supplied source pins/receipts must stay outside the
    // writable output namespace, including paths not under stage/original.
    let req = &owner.storage.req;
    for input in [
        &req.prepared_receipt_path,
        &req.snapshot,
        &req.native_manifest,
        &req.sequences,
        &req.floor_report,
        &req.pins,
        &req.profile_metadata,
        &req.scope_audit,
        &req.lexical_audit,
        &req.vector_audit,
        &req.lineage,
    ] {
        ensure!(
            !input.starts_with(&root.path) && !root.path.starts_with(input),
            "actual refreshed output aliases independent input"
        );
    }
    {
        let all = owner
            .refreshed_artifacts
            .lock()
            .map_err(|_| anyhow::anyhow!("actual retained index lock poisoned"))?;
        ensure!(all.len() < 2, "authored index refresh budget exhausted");
        for a in all.iter() {
            no_overlap(root, &a.root)?;
        }
    }
    ensure!(
        PrivateIdentity::directory(&root.path)? == root.identity
            && fs::read_dir(&root.path)?.next().is_none(),
        "actual refreshed output root not empty or changed"
    );
    let fd = File::open(&root.path)?;
    check_dir(&fd, &root.path, root.identity)?;
    Ok(fd)
}
fn shadow_pin(owner: &InitializedRuntimeOwner) -> ShadowPin {
    let meta = &owner.storage.reserved.evidence.metadata.value;
    ShadowPin {
        instance_id: meta.instance_id.clone(),
        scope_chat_id: meta.scope_chat_id,
        snapshot_id: meta.snapshot_id.clone(),
        capture_seq: meta.capture_seq,
        public_metadata: true,
        gemma2_model: Some(meta.chat_embedding_model.clone()),
        pg_lexical_profile: Some(meta.lexical.clone()),
    }
}
struct ReadRun {
    owner: Arc<InitializedRuntimeOwner>,
    current: Arc<PublishedCurrent>,
    finished: bool,
}
impl Drop for ReadRun {
    fn drop(&mut self) {
        if !self.finished {
            self.owner.poison();
        }
    }
}
impl InitializedRuntimeOwner {
    fn begin_index_read(self: &Arc<Self>, config: &Config, refresh: bool) -> Result<ReadRun> {
        self.verify_state_binding(config)?;
        let current = {
            let mut phase = self
                .phase
                .lock()
                .map_err(|_| anyhow::anyhow!("actual index owner phase poisoned"))?;
            let RuntimeOwnerPhase::Ready(pin) = &*phase else {
                anyhow::bail!("actual local index requires idle owner")
            };
            ensure!(
                pin.record.cursor.serial == 2
                    && pin.record.worker.as_ref().is_some_and(|w| w.is_ready()),
                "actual index requires qualified authored archived rows"
            );
            ensure!(
                if refresh {
                    pin.record
                        .refreshed_index
                        .as_ref()
                        .is_none_or(|i| !i.current)
                } else {
                    pin.record
                        .refreshed_index
                        .as_ref()
                        .is_some_and(|i| i.current)
                },
                "actual local index absent, stale or already current"
            );
            let pin = pin.clone();
            *phase = RuntimeOwnerPhase::ReadingIndex(pin.clone());
            pin
        };
        Ok(ReadRun {
            owner: self.clone(),
            current,
            finished: false,
        })
    }
    pub(crate) async fn refresh_actual_synthetic_index(
        self: &Arc<Self>,
        config: &Config,
        root: RootPin,
    ) -> Result<()> {
        // Independent root identity/path is supplied by the authored fixture.
        let root_fd = open_root(self, &root)?;
        let mut run = self.begin_index_read(config, true)?;
        run.refresh(root, root_fd).await
    }
    #[cfg(test)]
    pub(crate) async fn actual_synthetic_lexical_ids(
        self: &Arc<Self>,
        config: &Config,
        query: &str,
    ) -> Result<Vec<i32>> {
        let mut run = self.begin_index_read(config, false)?;
        run.lexical(query).await
    }
}
impl ReadRun {
    fn check(&self) -> Result<HeldRuntimeCurrent<'_, '_>> {
        let phase = self
            .owner
            .phase
            .lock()
            .map_err(|_| anyhow::anyhow!("actual index owner phase poisoned"))?;
        ensure!(
            matches!(&*phase,RuntimeOwnerPhase::ReadingIndex(p) if Arc::ptr_eq(p,&self.current)),
            "actual index retained phase changed"
        );
        drop(phase);
        self.owner.read_current(&self.current, true)
    }
    async fn verify_source(&self, tx: &turso::transaction::Transaction<'_>) -> Result<()> {
        self.owner.verify_predecessor_on(tx, &self.current).await?;
        verify_actual_mock_committed_revision_on(tx, &self.current.record.revision).await?;
        gemma_worker::verify_terminal_prefix(tx, &self.current.record).await?;
        gemma_worker::verify_ready_pin_on(tx, &self.current.record).await?;
        membership_worker::verify_member_pin_on(tx, &self.current.record).await?;
        Ok(())
    }
    fn finish(&mut self, next: Arc<PublishedCurrent>) -> Result<()> {
        self.owner.read_current(&next, true)?;
        let mut phase = self
            .owner
            .phase
            .lock()
            .map_err(|_| anyhow::anyhow!("actual index owner phase poisoned"))?;
        ensure!(
            matches!(&*phase,RuntimeOwnerPhase::ReadingIndex(p) if Arc::ptr_eq(p,&self.current)),
            "actual index phase changed after closure"
        );
        *phase = RuntimeOwnerPhase::Ready(next);
        self.finished = true;
        Ok(())
    }
    async fn refresh(&mut self, root: RootPin, root_fd: File) -> Result<()> {
        let held = self.check()?;
        #[cfg(test)]
        {
            assert!(self.owner.require_observed_transition().is_err());
            assert!(self.owner.require_worker_transition().is_err());
            assert!(self.owner.prepare_synthetic_observation().await.is_err());
            assert!(self.owner.begin_actual_health_read().is_err());
        }
        check_dir(&root_fd, &root.path, root.identity)?;
        let source = self.owner.retained_source()?;
        let pin = shadow_pin(&self.owner);
        let mut conn = self.owner.db().connect()?;
        conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .await?;
        let built = async {
            self.verify_source(&tx).await?;
            check_dir(&root_fd, &root.path, root.identity)?;
            let built = build_checked_actual_index_on(
                &tx,
                &root.path,
                &pin,
                &source,
                &self.current.record.revision,
            )
            .await?;
            let expected = self
                .owner
                .storage
                .reserved
                .evidence
                .metadata
                .value
                .scoped_messages
                .checked_add(2)
                .context("actual index source count exhausted")?;
            ensure!(
                built.message_count() == expected,
                "actual complete authored index source count differs"
            );
            // Bind the actual closed physical artifact *inside* the same
            // held source snapshot, then independently compare its exact
            // retained path again. A build result alone cannot bless bytes
            // replaced before the descriptor/physical capture.
            let artifact = RetainedIndexArtifact::close(root, root_fd, &built, &self.current)?;
            artifact.check()?;
            verify_checked_actual_index_on(
                &tx,
                &artifact.index_path(),
                &pin,
                &source,
                &artifact.pin.revision,
                &artifact.pin.content_sha256,
                artifact.pin.count,
            )
            .await?;
            artifact.check()?;
            self.verify_source(&tx).await?;
            artifact.check()?;
            Ok::<_, anyhow::Error>(artifact)
        }
        .await;
        let artifact = match built {
            Ok(artifact) => {
                tx.commit().await?;
                Arc::new(artifact)
            }
            Err(error) => {
                tx.rollback().await?;
                return Err(error);
            }
        };
        drop(conn);
        self.check()?;
        artifact.check()?;
        let next = Arc::new(self.publish(held, &artifact)?);
        // Do not infer a publish from output presence. Only the actual CAS
        // successor may install this retained artifact in the in-memory owner.
        {
            let mut all = self
                .owner
                .refreshed_artifacts
                .lock()
                .map_err(|_| anyhow::anyhow!("actual retained index lock poisoned"))?;
            ensure!(all.len() < 2, "actual retained index budget exhausted");
            all.push(artifact);
        }
        self.finish(next)
    }
    fn publish(
        &self,
        held: HeldRuntimeCurrent<'_, '_>,
        artifact: &RetainedIndexArtifact,
    ) -> Result<PublishedCurrent> {
        let HeldRuntimeCurrent { owner, prior } = held;
        ensure!(
            std::ptr::eq(owner, &self.owner.storage)
                && prior.expected.state_sha256 == self.current.sha256,
            "actual index held storage differs"
        );
        self.check()?;
        artifact.check()?;
        let storage = HeldRuntimeCheckpointStorage::from_owner(owner);
        let context = prior.record.context.clone();
        let mut next = prior.record.clone();
        next.refreshed_index = Some(artifact.pin.clone());
        next.previous_control_sha256 = prior.expected.state_sha256.into();
        next.previous_control_identity_sha256 = inode_pin(prior.expected.state_identity);
        next.published_at = self.owner.sample_time()?;
        let published_at = next.published_at;
        atomic_publish(
            &owner.control,
            &owner.rollout,
            storage.control_root(),
            storage.protected(),
            prior,
            next,
            || {
                storage.check_roots(&context)?;
                self.owner.check_physical(&self.current, true)?;
                artifact.check()
            },
            || {
                let now = self.owner.sample_time()?;
                ensure!(now >= published_at, "actual index clock moved backwards");
                Ok(now)
            },
            || Ok(()),
        )
    }
    #[cfg(test)]
    async fn lexical(&mut self, query: &str) -> Result<Vec<i32>> {
        self.check()?;
        let index = self
            .current
            .record
            .refreshed_index
            .as_ref()
            .context("missing current refreshed index")?;
        ensure!(
            index.current
                && index.revision == self.current.record.revision
                && index.cursor_sha256 == self.current.record.cursor.checkpoint_sha256,
            "actual local refreshed index stale"
        );
        let artifact = {
            let all = self
                .owner
                .refreshed_artifacts
                .lock()
                .map_err(|_| anyhow::anyhow!("actual retained index lock poisoned"))?;
            all.iter()
                .find(|a| a.matches(index))
                .context("missing retained current generation")?
                .clone()
        };
        artifact.check()?;
        let source = self.owner.retained_source()?;
        let pin = shadow_pin(&self.owner);
        let mut conn = self.owner.db().connect()?;
        conn.execute("PRAGMA foreign_keys=ON", ()).await?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .await?;
        let ids = async {
            self.verify_source(&tx).await?;
            let hits = crate::features::search_turso::readiness::search_checked_actual_index_on(
                &tx,
                &artifact.index_path(),
                &pin,
                &source,
                &index.revision,
                &index.content_sha256,
                index.count,
                query,
            )
            .await?;
            self.verify_source(&tx).await?;
            Ok::<_, anyhow::Error>(hits)
        }
        .await;
        let ids = match ids {
            Ok(ids) => {
                tx.commit().await?;
                ids
            }
            Err(error) => {
                tx.rollback().await?;
                return Err(error);
            }
        };
        drop(conn);
        artifact.check()?;
        self.check()?;
        self.finish(self.current.clone())?;
        Ok(ids)
    }
}
