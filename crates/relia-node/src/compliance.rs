//! Local append-only audit journal and separate PII vault. The hash chain and durable head
//! detect corruption and lost records, not a privileged rewrite of both files. This is not WORM.

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, BufReader, Read, Write};
#[cfg(unix)]
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard};

use relia_core::state::{Deal, Side};
use relia_store::diagnostics::{Stage, Timer};
use relia_types::{AccountId, DealId, Money, OrderId, Price, Qty, SymbolId, Timestamp};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::error::NodeError;

const AUDIT_VERSION: u16 = 1;
const MAX_AUDIT_LINE: u64 = 4096;
const LOG: &str = "audit.log";
const HEAD: &str = "audit.head";
const SUBJECTS: &str = "subjects.json";

/// Authentication actions; no request data enters the journal.
#[derive(Debug, Clone, Copy)]
pub enum AuditAction {
    LoginFailed,
    LoginSucceeded,
    Logout,
}

/// Allowlisted committed execution fields, including fills with no order ID.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct AuditedDeal {
    pub deal_id: DealId,
    pub order_id: Option<OrderId>,
    pub symbol_id: SymbolId,
    pub side: Side,
    pub qty: Qty,
    pub price: Price,
    pub commission: Money,
    pub realized_pnl: Money,
    pub requested_price: Option<Price>,
    pub slippage: Option<Price>,
}

/// One record in journal order. `ts_micros` is the recorded wall clock, which can regress.
/// `monotonic_micros` is a logical stamp, not a measurement of elapsed time.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct AuditRecord {
    pub seq: u64,
    pub ts_micros: u64,
    pub monotonic_micros: u64,
    pub kind: String,
    pub subject_id: Option<String>,
    pub account_id: Option<u64>,
    pub deal: Option<AuditedDeal>,
    pub prev_hash: [u8; 32],
    pub hash: [u8; 32],
}

impl AuditRecord {
    fn hash(&self) -> Result<[u8; 32], NodeError> {
        let bytes = postcard::to_allocvec(&(
            AUDIT_VERSION,
            self.seq,
            self.ts_micros,
            self.monotonic_micros,
            &self.kind,
            &self.subject_id,
            self.account_id,
            &self.deal,
            self.prev_hash,
        ))
        .map_err(|_| invalid("cannot encode audit hash"))?;
        Ok(Sha256::digest(bytes).into())
    }

    fn validate_shape(&self) -> Result<(), NodeError> {
        if let Some(subject) = &self.subject_id {
            validate_subject_id(subject)?;
        }
        let valid = matches!(
            (
                self.kind.as_str(),
                &self.subject_id,
                self.account_id,
                &self.deal
            ),
            ("login_failed", None, None, None)
                | ("login_success" | "logout", Some(_), Some(_), None)
                | ("gdpr_erased", Some(_), None, None)
                | ("deal_committed", None, Some(_), Some(_))
        );
        if !valid || self.account_id == Some(0) {
            return Err(invalid("invalid audit record fields"));
        }
        Ok(())
    }
}

/// Verified, unfiltered journal in sequence order. No vault data is included.
#[derive(Debug, Serialize)]
pub struct AuditExport {
    pub version: u16,
    pub record_count: u64,
    pub head_hash: [u8; 32],
    pub records: Vec<AuditRecord>,
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Head {
    record_count: u64,
    hash: [u8; 32],
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct Cursor {
    head: Head,
    monotonic_micros: u64,
    last_deal: u64,
}

impl Cursor {
    fn stamp(&self, ts_micros: u64) -> Result<u64, NodeError> {
        if self.head.record_count == 0 {
            return Ok(ts_micros);
        }
        Ok(ts_micros.max(next(self.monotonic_micros)?))
    }

    fn advance(&mut self, record: &AuditRecord) -> Result<(), NodeError> {
        record.validate_shape()?;
        if record.seq != next(self.head.record_count)?
            || record.prev_hash != self.head.hash
            || record.monotonic_micros != self.stamp(record.ts_micros)?
            || record.hash != record.hash()?
        {
            return Err(invalid("audit chain, sequence or stamp mismatch"));
        }
        if let Some(deal) = &record.deal {
            if deal.deal_id.get() != next(self.last_deal)? {
                return Err(invalid("committed deal audit gap or duplicate"));
            }
            self.last_deal = deal.deal_id.get();
        }
        self.head = Head {
            record_count: record.seq,
            hash: record.hash,
        };
        self.monotonic_micros = record.monotonic_micros;
        Ok(())
    }
}

#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SubjectEntry {
    email: Option<String>,
    erased: bool,
}

type Subjects = BTreeMap<String, SubjectEntry>;
type AuditInput = (
    &'static str,
    Option<String>,
    Option<u64>,
    Option<AuditedDeal>,
    Timestamp,
);

struct StoreState {
    journal: File,
    journal_metadata: fs::Metadata,
    vault_metadata: fs::Metadata,
    cursor: Cursor,
    subjects: Subjects,
    failed: bool,
}

#[derive(Debug)]
struct DirectoryLock(PathBuf);

impl Drop for DirectoryLock {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

/// One writer per directory. After an unclean exit, clear `write.lock` only after confirming
/// that the previous process is gone; reopening then verifies all persisted evidence.
pub struct ComplianceStore {
    dir: PathBuf,
    retention_days: u64,
    state: Mutex<StoreState>,
    _lock: DirectoryLock,
}

impl std::fmt::Debug for ComplianceStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ComplianceStore")
            .field("dir", &self.dir)
            .field("retention_days", &self.retention_days)
            .finish_non_exhaustive()
    }
}

fn invalid(message: &str) -> NodeError {
    NodeError::Compliance(message.into())
}

fn next(value: u64) -> Result<u64, NodeError> {
    value
        .checked_add(1)
        .ok_or_else(|| invalid("audit counter exhausted"))
}

fn validate_subject_id(id: &str) -> Result<(), NodeError> {
    if id.len() != 64
        || !id
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(invalid(
            "subject ID must be an opaque lowercase hex pseudonym",
        ));
    }
    Ok(())
}

fn private_file() -> OpenOptions {
    let mut options = OpenOptions::new();
    #[cfg(unix)]
    options.mode(0o600);
    options
}

fn regular_file(path: &Path) -> Result<Option<fs::Metadata>, NodeError> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_file() => Ok(Some(metadata)),
        Ok(_) => Err(invalid("expected a regular compliance file")),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err.into()),
    }
}

fn required_file(path: &Path) -> Result<fs::Metadata, NodeError> {
    regular_file(path)?.ok_or_else(|| invalid("compliance file missing"))
}

fn unchanged(disk: &fs::Metadata, opened: &fs::Metadata) -> Result<bool, NodeError> {
    #[cfg(unix)]
    if (disk.dev(), disk.ino(), disk.ctime(), disk.ctime_nsec())
        != (
            opened.dev(),
            opened.ino(),
            opened.ctime(),
            opened.ctime_nsec(),
        )
    {
        return Ok(false);
    }
    Ok(disk.len() == opened.len() && disk.modified()? == opened.modified()?)
}

fn read_json<T: serde::de::DeserializeOwned>(path: &Path) -> Result<T, NodeError> {
    serde_json::from_reader(BufReader::new(File::open(path)?))
        .map_err(|_| invalid("invalid compliance metadata"))
}

fn temp_path(dir: &Path, name: &str) -> PathBuf {
    dir.join(format!("{name}.tmp"))
}

fn atomic_json(dir: &Path, name: &str, value: &impl Serialize) -> Result<(), NodeError> {
    let tmp = temp_path(dir, name);
    let mut file = private_file().write(true).create_new(true).open(&tmp)?;
    let result = (|| {
        serde_json::to_writer(&mut file, value)
            .map_err(|_| invalid("cannot write compliance metadata"))?;
        file.sync_all()?;
        fs::rename(&tmp, dir.join(name))?;
        File::open(dir)?.sync_all()?;
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(tmp);
    }
    result
}

fn scan_journal(
    path: &Path,
    head: Head,
    mut visit: impl FnMut(AuditRecord),
) -> Result<Cursor, NodeError> {
    let mut reader = BufReader::new(File::open(path)?);
    let mut line = Vec::new();
    let mut cursor = Cursor::default();
    if head.record_count == 0 && head != cursor.head {
        return Err(invalid("invalid genesis audit head"));
    }
    loop {
        line.clear();
        if (&mut reader)
            .take(MAX_AUDIT_LINE)
            .read_until(b'\n', &mut line)?
            == 0
        {
            break;
        }
        if line.pop() != Some(b'\n') {
            return Err(invalid("incomplete or oversized audit record"));
        }
        let record: AuditRecord =
            serde_json::from_slice(&line).map_err(|_| invalid("invalid audit record"))?;
        if serde_json::to_vec(&record).map_err(|_| invalid("cannot encode audit record"))? != line {
            return Err(invalid("noncanonical audit record"));
        }
        cursor.advance(&record)?;
        if cursor.head.record_count == head.record_count && cursor.head != head {
            return Err(invalid("audit checkpoint mismatch"));
        }
        visit(record);
    }
    if cursor.head.record_count < head.record_count {
        return Err(invalid("audit missing acknowledged records"));
    }
    Ok(cursor)
}

impl ComplianceStore {
    /// Initialize only when no store exists. Missing files in an initialized store fail closed.
    pub fn open(dir: impl AsRef<Path>, retention_days: u64) -> Result<Self, NodeError> {
        Self::open_inner(dir.as_ref(), retention_days, true)
    }

    /// Open for offline verification or export without treating a missing store as empty evidence.
    pub fn open_existing(dir: impl AsRef<Path>, retention_days: u64) -> Result<Self, NodeError> {
        Self::open_inner(dir.as_ref(), retention_days, false)
    }

    fn open_inner(dir: &Path, retention_days: u64, initialize: bool) -> Result<Self, NodeError> {
        if initialize {
            let mut builder = fs::DirBuilder::new();
            #[cfg(unix)]
            builder.mode(0o700);
            builder.recursive(true).create(dir)?;
        }
        let dir = dir.canonicalize()?;
        let lock = dir.join("write.lock");
        private_file().write(true).create_new(true).open(&lock)?;
        let lock = DirectoryLock(lock);
        let dir_file = File::open(&dir)?;
        for parent in dir.ancestors().skip(1) {
            File::open(parent)?.sync_all()?;
        }

        let audit_path = dir.join(LOG);
        let head_path = dir.join(HEAD);
        let subjects_path = dir.join(SUBJECTS);
        let layout = [&audit_path, &head_path, &subjects_path]
            .map(|path| regular_file(path).map(|metadata| metadata.is_some()));
        let [audit_exists, head_exists, subjects_exist] = layout;
        match (audit_exists?, head_exists?, subjects_exist?) {
            (true, true, true) => (),
            (false, false, false)
                if initialize
                    && regular_file(&temp_path(&dir, HEAD))?.is_none()
                    && regular_file(&temp_path(&dir, SUBJECTS))?.is_none() =>
            {
                private_file()
                    .write(true)
                    .create_new(true)
                    .open(&audit_path)?
                    .sync_all()?;
                atomic_json(&dir, HEAD, &Head::default())?;
                atomic_json(&dir, SUBJECTS, &Subjects::new())?;
            }
            _ => return Err(invalid("incomplete compliance store")),
        }
        let journal = OpenOptions::new().append(true).open(&audit_path)?;
        let journal_metadata = journal.metadata()?;
        let head = read_json(&head_path)?;
        #[cfg(unix)]
        if required_file(&subjects_path)?.mode() & 0o077 != 0 {
            return Err(invalid("subject vault permits access by other users"));
        }
        let mut subjects: Subjects = read_json(&subjects_path)?;
        for (subject, entry) in &subjects {
            validate_subject_id(subject)?;
            if entry.erased == entry.email.is_some() {
                return Err(invalid("invalid subject entry"));
            }
        }
        let mut repaired = false;
        let cursor = scan_journal(&audit_path, head, |record| {
            if record.kind == "gdpr_erased" {
                if let Some(subject) = record.subject_id {
                    let entry = subjects.entry(subject).or_default();
                    repaired |= !entry.erased;
                    entry.email = None;
                    entry.erased = true;
                }
            }
        })?;
        for name in [HEAD, SUBJECTS] {
            let tmp = temp_path(&dir, name);
            if regular_file(&tmp)?.is_some() {
                fs::remove_file(tmp)?;
            }
        }
        dir_file.sync_all()?;
        if cursor.head != head {
            // A complete suffix can survive a crash between journal sync and head replacement.
            journal.sync_all()?;
            atomic_json(&dir, HEAD, &cursor.head)?;
        }
        if repaired {
            atomic_json(&dir, SUBJECTS, &subjects)?;
        }
        let vault_metadata = required_file(&subjects_path)?;
        Ok(Self {
            dir,
            retention_days,
            state: Mutex::new(StoreState {
                journal,
                journal_metadata,
                vault_metadata,
                cursor,
                subjects,
                failed: false,
            }),
            _lock: lock,
        })
    }

    fn state(&self) -> Result<MutexGuard<'_, StoreState>, NodeError> {
        let state = self
            .state
            .lock()
            .map_err(|_| invalid("compliance mutex poisoned"))?;
        if state.failed {
            return Err(invalid("compliance store needs recovery"));
        }
        Ok(state)
    }

    fn check_files(&self, state: &StoreState) -> Result<(), NodeError> {
        let disk = required_file(&self.dir.join(LOG))?;
        let vault = required_file(&self.dir.join(SUBJECTS))?;
        if !unchanged(&disk, &state.journal_metadata)?
            || !unchanged(&vault, &state.vault_metadata)?
            || regular_file(&self.dir.join(HEAD))?.is_none()
            || read_json::<Head>(&self.dir.join(HEAD))? != state.cursor.head
        {
            return Err(invalid("compliance files changed while open"));
        }
        Ok(())
    }

    fn append_locked(
        &self,
        state: &mut StoreState,
        records: impl IntoIterator<Item = AuditInput>,
    ) -> Result<(), NodeError> {
        let mut cursor = state.cursor;
        let mut lines = Vec::new();
        for (kind, subject_id, account_id, deal, ts) in records {
            let mut record = AuditRecord {
                seq: next(cursor.head.record_count)?,
                ts_micros: ts.as_micros(),
                monotonic_micros: cursor.stamp(ts.as_micros())?,
                kind: kind.into(),
                subject_id,
                account_id,
                deal,
                prev_hash: cursor.head.hash,
                hash: [0; 32],
            };
            record.hash = record.hash()?;
            cursor.advance(&record)?;
            serde_json::to_writer(&mut lines, &record)
                .map_err(|_| invalid("cannot encode audit record"))?;
            lines.push(b'\n');
        }
        // Never append again after an uncertain write or a mismatch with disk.
        state.failed = true;
        self.check_files(state)?;
        if !lines.is_empty() {
            let _scope = Timer::scope(Stage::AuditFlush, None, 1);
            state.journal.write_all(&lines)?;
            state.journal.sync_all()?;
            atomic_json(&self.dir, HEAD, &cursor.head)?;
            state.journal_metadata = state.journal.metadata()?;
            state.cursor = cursor;
        }
        state.failed = false;
        Ok(())
    }

    /// Durably append an auth action. Failed login records must have no subject or account.
    pub fn record_action(
        &self,
        action: AuditAction,
        subject_id: Option<&str>,
        account_id: Option<AccountId>,
        ts: Timestamp,
    ) -> Result<(), NodeError> {
        let kind = match action {
            AuditAction::LoginFailed => "login_failed",
            AuditAction::LoginSucceeded => "login_success",
            AuditAction::Logout => "logout",
        };
        let mut state = self.state()?;
        self.append_locked(
            &mut state,
            [(
                kind,
                subject_id.map(str::to_owned),
                account_id.map(AccountId::get),
                None,
                ts,
            )],
        )
    }

    /// Durably append consecutive committed deals for this shard, in ascending DealId order.
    /// Start just after `last_committed_deal_id`; gaps and duplicates are rejected.
    pub fn append_committed_deals<'a>(
        &self,
        deals: impl IntoIterator<Item = &'a Deal>,
    ) -> Result<(), NodeError> {
        let mut state = self.state()?;
        self.append_locked(
            &mut state,
            deals.into_iter().map(|deal| {
                (
                    "deal_committed",
                    None,
                    Some(deal.account_id.get()),
                    Some(AuditedDeal {
                        deal_id: deal.id,
                        order_id: deal.order_id,
                        symbol_id: deal.symbol_id,
                        side: deal.side,
                        qty: deal.qty,
                        price: deal.price,
                        commission: deal.commission,
                        realized_pnl: deal.realized_pnl,
                        requested_price: deal.requested_price,
                        slippage: deal.slippage,
                    }),
                    deal.ts_micros,
                )
            }),
        )
    }

    /// Durable deal cursor for replay, or zero before the first deal.
    pub fn last_committed_deal_id(&self) -> Result<u64, NodeError> {
        Ok(self.state()?.cursor.last_deal)
    }

    /// Cheap durable journal count for metrics. Use `verify_chain` for integrity checks.
    pub fn record_count(&self) -> Result<u64, NodeError> {
        Ok(self.state()?.cursor.head.record_count)
    }

    /// Flush already-acknowledged audit writes again (appends perform their own fsync).
    pub fn sync(&self) -> Result<(), NodeError> {
        let mut state = self.state()?;
        state.failed = true;
        self.check_files(&state)?;
        state.journal.sync_all()?;
        state.failed = false;
        Ok(())
    }

    fn verify_locked(
        &self,
        state: &mut StoreState,
        visit: impl FnMut(AuditRecord),
    ) -> Result<(), NodeError> {
        state.failed = true;
        self.check_files(state)?;
        let cursor = scan_journal(&self.dir.join(LOG), state.cursor.head, visit)?;
        if cursor != state.cursor {
            return Err(invalid("journal changed while open"));
        }
        self.check_files(state)?;
        state.failed = false;
        Ok(())
    }

    /// Full operator export verified from disk under the append lock, including its local anchor.
    pub fn export_audit(&self) -> Result<AuditExport, NodeError> {
        let mut state = self.state()?;
        let mut records = Vec::new();
        self.verify_locked(&mut state, |record| records.push(record))?;
        Ok(AuditExport {
            version: AUDIT_VERSION,
            record_count: state.cursor.head.record_count,
            head_hash: state.cursor.head.hash,
            records,
        })
    }

    /// Verify persisted journal against its durable head and return the record count.
    pub fn verify_chain(&self) -> Result<u64, NodeError> {
        let mut state = self.state()?;
        self.verify_locked(&mut state, |_| {})?;
        Ok(state.cursor.head.record_count)
    }

    /// Return verified journal records, including all accounts. Not a subject export.
    pub fn records(&self) -> Result<Vec<AuditRecord>, NodeError> {
        Ok(self.export_audit()?.records)
    }

    /// Register an opaque subject once, without resurrecting an erased subject.
    pub fn ensure_subject(
        &self,
        subject_id: &str,
        email: &str,
        _ts: Timestamp,
    ) -> Result<(), NodeError> {
        validate_subject_id(subject_id)?;
        let mut state = self.state()?;
        state.failed = true;
        self.check_files(&state)?;
        if !state.subjects.contains_key(subject_id) {
            state.subjects.insert(
                subject_id.to_owned(),
                SubjectEntry {
                    email: Some(email.to_owned()),
                    erased: false,
                },
            );
            self.persist_subjects(&mut state)?;
        }
        state.failed = false;
        Ok(())
    }

    /// Persist an erasure marker before deleting PII. Reopen completes any interrupted purge.
    pub fn erase_subject(&self, subject_id: &str, ts: Timestamp) -> Result<(), NodeError> {
        validate_subject_id(subject_id)?;
        let mut state = self.state()?;
        self.verify_locked(&mut state, |_| {})?;
        if state
            .subjects
            .get(subject_id)
            .is_some_and(|entry| entry.erased)
        {
            return Ok(());
        }
        self.append_locked(
            &mut state,
            [("gdpr_erased", Some(subject_id.to_string()), None, None, ts)],
        )?;
        state.failed = true;
        state.subjects.insert(
            subject_id.to_owned(),
            SubjectEntry {
                email: None,
                erased: true,
            },
        );
        self.persist_subjects(&mut state)?;
        state.failed = false;
        Ok(())
    }

    /// Filter verified evidence to the subject and any account authorized by the caller.
    /// Account-only deal records can match; records naming a different subject never match.
    pub fn export_subject(
        &self,
        subject_id: &str,
        account_id: Option<AccountId>,
    ) -> Result<serde_json::Value, NodeError> {
        validate_subject_id(subject_id)?;
        let mut state = self.state()?;
        let mut audit = Vec::new();
        self.verify_locked(&mut state, |record| {
            let matches = match record.subject_id.as_deref() {
                Some(subject) => subject == subject_id,
                None => account_id.is_some_and(|id| record.account_id == Some(id.get())),
            };
            if matches {
                audit.push(record);
            }
        })?;
        let entry = state
            .subjects
            .get(subject_id)
            .ok_or_else(|| invalid("unknown subject"))?;
        Ok(serde_json::json!({
            "subject_id": subject_id,
            "email": entry.email,
            "erased": entry.erased,
            "retention_days": self.retention_days,
            "audit": audit,
        }))
    }

    /// Report records older than the retention window without deleting evidence.
    pub fn retention_candidates(&self, now: Timestamp) -> Result<Vec<u64>, NodeError> {
        let cutoff = now
            .as_micros()
            .saturating_sub(self.retention_days.saturating_mul(86_400_000_000));
        let mut state = self.state()?;
        let mut candidates = Vec::new();
        self.verify_locked(&mut state, |record| {
            if record.ts_micros < cutoff {
                candidates.push(record.seq);
            }
        })?;
        Ok(candidates)
    }

    fn persist_subjects(&self, state: &mut StoreState) -> Result<(), NodeError> {
        atomic_json(&self.dir, SUBJECTS, &state.subjects)?;
        state.vault_metadata = required_file(&self.dir.join(SUBJECTS))?;
        Ok(())
    }

    pub fn retention_days(&self) -> u64 {
        self.retention_days
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const SUBJECT: &str = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
    const OTHER: &str = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    const EMAIL: &str = "fixture@example.invalid";
    const ACCOUNT: AccountId = AccountId::new(8);

    fn ts(micros: u64) -> Timestamp {
        Timestamp::from_micros(micros)
    }

    fn deal(id: u64, micros: u64) -> Deal {
        Deal {
            id: DealId::new(id),
            order_id: None,
            account_id: ACCOUNT,
            symbol_id: SymbolId::new(3),
            side: Side::Sell,
            qty: Qty::try_new(10, 2).unwrap(),
            price: Price::try_new(120, 2).unwrap(),
            commission: Money::try_new(0, 2).unwrap(),
            realized_pnl: Money::try_new(-25, 2).unwrap(),
            ts_micros: ts(micros),
            requested_price: None,
            slippage: None,
        }
    }

    fn login_failed(store: &ComplianceStore, micros: u64) -> Result<(), NodeError> {
        store.record_action(AuditAction::LoginFailed, None, None, ts(micros))
    }

    #[test]
    fn committed_deals_preserve_wall_clock_and_monotonic_order_across_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let store = ComplianceStore::open(dir.path(), 365).unwrap();
        let first = deal(1, 1_000_017);
        let second = deal(2, 1_000_017);
        assert!(store.append_committed_deals([&first, &deal(3, 1)]).is_err());
        assert_eq!(store.record_count().unwrap(), 0);
        store.append_committed_deals([&first, &second]).unwrap();
        assert!(store.append_committed_deals([&second]).is_err());
        drop(store);

        let store = ComplianceStore::open_existing(dir.path(), 365).unwrap();
        assert_eq!(store.last_committed_deal_id().unwrap(), 2);
        store.append_committed_deals([&deal(3, 1_000_009)]).unwrap();
        let export = store.export_audit().unwrap();
        assert_eq!(export.record_count, 3);
        assert_eq!(export.head_hash, export.records[2].hash);
        let stamps: Vec<_> = export
            .records
            .iter()
            .map(|row| (row.seq, row.ts_micros, row.monotonic_micros))
            .collect();
        assert_eq!(
            stamps,
            [
                (1, 1_000_017, 1_000_017),
                (2, 1_000_017, 1_000_018),
                (3, 1_000_009, 1_000_019)
            ]
        );
        assert_eq!(
            export.records[2].deal.as_ref().unwrap().realized_pnl,
            first.realized_pnl
        );
    }

    #[test]
    fn export_and_reopen_fail_on_missing_or_truncated_acknowledged_audit() {
        for remove in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let store = ComplianceStore::open(dir.path(), 365).unwrap();
            login_failed(&store, 1).unwrap();
            let log = dir.path().join(LOG);
            let prefix = fs::read(&log).unwrap();
            login_failed(&store, 2).unwrap();
            if remove {
                fs::remove_file(&log).unwrap();
            } else {
                fs::write(&log, prefix).unwrap();
            }
            assert!(store.append_committed_deals([]).is_err());
            assert!(store.export_audit().is_err());
            assert!(login_failed(&store, 3).is_err());
            drop(store);
            assert!(ComplianceStore::open(dir.path(), 365).is_err());
        }
    }

    #[test]
    fn reopen_accepts_complete_uncheckpointed_suffix_but_rejects_torn_tail() {
        let dir = tempfile::tempdir().unwrap();
        let store = ComplianceStore::open(dir.path(), 365).unwrap();
        fs::write(temp_path(dir.path(), HEAD), []).unwrap();
        assert!(login_failed(&store, 1).is_err());
        assert!(login_failed(&store, 2).is_err());
        drop(store);
        let store = ComplianceStore::open_existing(dir.path(), 365).unwrap();
        assert_eq!(store.verify_chain().unwrap(), 1);
        drop(store);
        let log = dir.path().join(LOG);
        let mut bytes = fs::read(&log).unwrap();
        bytes.pop();
        fs::write(&log, bytes).unwrap();
        assert!(ComplianceStore::open(dir.path(), 365).is_err());
    }

    #[test]
    fn export_refuses_same_length_on_disk_edit_and_latches_failure() {
        let dir = tempfile::tempdir().unwrap();
        let store = ComplianceStore::open(dir.path(), 365).unwrap();
        login_failed(&store, 1).unwrap();
        let path = dir.path().join(LOG);
        let before = fs::read_to_string(&path).unwrap();
        let after = before.replacen("\"ts_micros\":1", "\"ts_micros\":2", 1);
        assert_ne!(before, after);
        assert_eq!(before.len(), after.len());
        fs::write(&path, after).unwrap();
        assert!(store.export_audit().is_err());
        assert!(store.record_count().is_err());
        drop(store);
        assert!(ComplianceStore::open_existing(dir.path(), 365).is_err());
    }

    #[test]
    fn audit_projection_excludes_vault_data_and_other_subjects_sharing_account() {
        let dir = tempfile::tempdir().unwrap();
        let store = ComplianceStore::open(dir.path(), 365).unwrap();
        assert!(store
            .record_action(
                AuditAction::LoginSucceeded,
                Some(EMAIL),
                Some(ACCOUNT),
                ts(1)
            )
            .is_err());
        store.ensure_subject(SUBJECT, EMAIL, ts(1)).unwrap();
        store
            .record_action(
                AuditAction::LoginSucceeded,
                Some(OTHER),
                Some(ACCOUNT),
                ts(2),
            )
            .unwrap();
        store.append_committed_deals([&deal(1, 3)]).unwrap();
        let all = serde_json::to_string(&store.export_audit().unwrap()).unwrap();
        assert!(!all.contains(EMAIL));
        assert!(!fs::read_to_string(dir.path().join(LOG))
            .unwrap()
            .contains(EMAIL));
        let subject = store.export_subject(SUBJECT, Some(ACCOUNT)).unwrap();
        assert_eq!(subject["email"], EMAIL);
        let audit = subject["audit"].as_array().unwrap();
        assert_eq!(audit.len(), 1);
        assert_eq!(audit[0]["kind"], "deal_committed");
    }

    #[test]
    fn reopen_finishes_interrupted_erasure_and_preserves_tombstone() {
        let dir = tempfile::tempdir().unwrap();
        let store = ComplianceStore::open(dir.path(), 365).unwrap();
        store.ensure_subject(SUBJECT, EMAIL, ts(1)).unwrap();
        let vault = dir.path().join(SUBJECTS);
        let before = fs::read(&vault).unwrap();
        store.erase_subject(SUBJECT, ts(2)).unwrap();
        drop(store);

        fs::write(&vault, before).unwrap();
        let store = ComplianceStore::open(dir.path(), 365).unwrap();
        store.ensure_subject(SUBJECT, EMAIL, ts(3)).unwrap();
        store.erase_subject(SUBJECT, ts(4)).unwrap();
        let export = store.export_subject(SUBJECT, None).unwrap();
        assert_eq!(export["erased"], true);
        assert_eq!(export["email"], serde_json::Value::Null);
        assert_eq!(store.verify_chain().unwrap(), 1);
        assert!(!fs::read_to_string(&vault).unwrap().contains(EMAIL));
    }

    #[test]
    fn vault_failure_is_not_exposed_until_durable_and_retried_on_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let store = ComplianceStore::open(dir.path(), 365).unwrap();
        let temp = temp_path(dir.path(), SUBJECTS);
        fs::write(&temp, []).unwrap();
        assert!(store.ensure_subject(SUBJECT, EMAIL, ts(1)).is_err());
        assert!(store.export_subject(SUBJECT, None).is_err());
        drop(store);
        let store = ComplianceStore::open_existing(dir.path(), 365).unwrap();
        assert!(!temp.exists());
        assert!(store.export_subject(SUBJECT, None).is_err());
        store.ensure_subject(SUBJECT, EMAIL, ts(1)).unwrap();
        assert_eq!(store.export_subject(SUBJECT, None).unwrap()["email"], EMAIL);
        #[cfg(unix)]
        assert_eq!(
            fs::metadata(dir.path().join(SUBJECTS)).unwrap().mode() & 0o777,
            0o600
        );
    }

    #[test]
    fn offline_open_requires_existing_evidence_and_excludes_second_writer() {
        let dir = tempfile::tempdir().unwrap();
        assert!(ComplianceStore::open_existing(dir.path(), 365).is_err());
        assert!(!dir.path().join(LOG).exists());
        let first = ComplianceStore::open(dir.path(), 365).unwrap();
        assert!(ComplianceStore::open(dir.path(), 365).is_err());
        assert!(ComplianceStore::open_existing(dir.path(), 365).is_err());
        drop(first);
        assert!(ComplianceStore::open_existing(dir.path(), 365).is_ok());
    }
}
