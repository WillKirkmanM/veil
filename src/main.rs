use std::collections::BTreeMap;
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc, Mutex, RwLock,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct VeilKey {
    index: usize,
    generation: u64,
}

impl VeilKey {
    pub fn index(self) -> usize {
        self.index
    }

    pub fn generation(self) -> u64 {
        self.generation
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VeilChange {
    pub key: VeilKey,
    pub before: bool,
    pub after: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VeilDiff {
    pub from: u64,
    pub to: u64,
    pub changes: Vec<VeilChange>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VeilError {
    MissingOrStaleKey(VeilKey),
}

#[derive(Debug, Clone, Copy)]
struct VisibilityRecord {
    version: u64,
    visible: bool,
}

struct Slot<T> {
    generation: u64,
    value: Arc<T>,
    log: RwLock<Vec<VisibilityRecord>>,
}

impl<T> Slot<T> {
    fn visible_at(&self, version: u64) -> bool {
        let log = self.log.read().unwrap();
        visible_at_log(&log, version)
    }

    fn append_visibility_change(&self, version: u64, visible: bool) -> Option<bool> {
        let mut log = self.log.write().unwrap();

        let before = log.last().map(|r| r.visible).unwrap_or(false);

        if before == visible {
            return None;
        }

        log.push(VisibilityRecord { version, visible });

        Some(before)
    }
}

fn visible_at_log(log: &[VisibilityRecord], version: u64) -> bool {
    let mut lo = 0;
    let mut hi = log.len();

    while lo < hi {
        let mid = (lo + hi) / 2;

        if log[mid].version <= version {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }

    if lo == 0 {
        false
    } else {
        log[lo - 1].visible
    }
}

struct Inner<T> {
    slots: RwLock<Vec<Arc<Slot<T>>>>,
    published: AtomicU64,
    commit_lock: Mutex<()>,
}

pub struct Veil<T> {
    inner: Arc<Inner<T>>,
}

impl<T> Clone for Veil<T> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<T> Default for Veil<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> Veil<T> {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(Inner {
                slots: RwLock::new(Vec::new()),
                published: AtomicU64::new(0),
                commit_lock: Mutex::new(()),
            }),
        }
    }

    pub fn version(&self) -> u64 {
        self.inner.published.load(Ordering::Acquire)
    }

    pub fn snapshot(&self) -> VeilSnapshot<T> {
        VeilSnapshot {
            inner: Arc::clone(&self.inner),
            version: self.version(),
        }
    }

    pub fn insert(&self, value: T) -> VeilKey {
        self.insert_with_visibility(value, true)
    }

    pub fn insert_hidden(&self, value: T) -> VeilKey {
        self.insert_with_visibility(value, false)
    }

    pub fn insert_with_visibility(&self, value: T, visible: bool) -> VeilKey {
        let _commit = self.inner.commit_lock.lock().unwrap();

        let from = self.inner.published.load(Ordering::Acquire);
        let to = from + 1;

        let mut slots = self.inner.slots.write().unwrap();

        let key = VeilKey {
            index: slots.len(),
            generation: 0,
        };

        let mut log = Vec::new();

        if visible {
            log.push(VisibilityRecord { version: to, visible });
        }

        let slot = Arc::new(Slot {
            generation: key.generation,
            value: Arc::new(value),
            log: RwLock::new(log),
        });

        slots.push(slot);

        drop(slots);

        self.inner.published.store(to, Ordering::Release);

        key
    }

    pub fn get(&self, key: VeilKey) -> Option<Arc<T>> {
        self.snapshot().get(key)
    }

    pub fn is_visible(&self, key: VeilKey) -> bool {
        self.snapshot().is_visible(key)
    }

    pub fn hide(&self, key: VeilKey) -> Result<VeilDiff, VeilError> {
        let mut tx = self.transaction();
        tx.hide(key);
        tx.commit()
    }

    pub fn reveal(&self, key: VeilKey) -> Result<VeilDiff, VeilError> {
        let mut tx = self.transaction();
        tx.reveal(key);
        tx.commit()
    }

    pub fn set_visibility(&self, key: VeilKey, visible: bool) -> Result<VeilDiff, VeilError> {
        let mut tx = self.transaction();
        tx.set_visibility(key, visible);
        tx.commit()
    }

    pub fn transaction(&self) -> VeilTx<T> {
        VeilTx {
            inner: Arc::clone(&self.inner),
            ops: BTreeMap::new(),
        }
    }

    pub fn diff_since(&self, from: u64) -> VeilDiff {
        let to = self.version();
        let slots = self.inner.slots.read().unwrap();

        let mut changes = Vec::new();

        for (index, slot) in slots.iter().enumerate() {
            let key = VeilKey {
                index,
                generation: slot.generation,
            };

            let log = slot.log.read().unwrap();

            let before = visible_at_log(&log, from);
            let after = visible_at_log(&log, to);

            if before != after {
                changes.push(VeilChange { key, before, after });
            }
        }

        VeilDiff { from, to, changes }
    }
}

pub struct VeilSnapshot<T> {
    inner: Arc<Inner<T>>,
    version: u64,
}

impl<T> VeilSnapshot<T> {
    pub fn version(&self) -> u64 {
        self.version
    }

    pub fn get(&self, key: VeilKey) -> Option<Arc<T>> {
        let slot = {
            let slots = self.inner.slots.read().unwrap();

            let slot = slots.get(key.index)?;

            if slot.generation != key.generation {
                return None;
            }

            Arc::clone(slot)
        };

        if slot.visible_at(self.version) {
            Some(Arc::clone(&slot.value))
        } else {
            None
        }
    }

    pub fn is_visible(&self, key: VeilKey) -> bool {
        self.get(key).is_some()
    }

    pub fn visible_entries(&self) -> Vec<(VeilKey, Arc<T>)> {
        let slots = self.inner.slots.read().unwrap();

        let mut out = Vec::new();

        for (index, slot) in slots.iter().enumerate() {
            let key = VeilKey {
                index,
                generation: slot.generation,
            };

            if slot.visible_at(self.version) {
                out.push((key, Arc::clone(&slot.value)));
            }
        }

        out
    }
}

pub struct VeilTx<T> {
    inner: Arc<Inner<T>>,
    ops: BTreeMap<VeilKey, bool>,
}

impl<T> VeilTx<T> {
    pub fn hide(&mut self, key: VeilKey) -> &mut Self {
        self.set_visibility(key, false)
    }

    pub fn reveal(&mut self, key: VeilKey) -> &mut Self {
        self.set_visibility(key, true)
    }

    pub fn set_visibility(&mut self, key: VeilKey, visible: bool) -> &mut Self {
        self.ops.insert(key, visible);
        self
    }

    pub fn swap_visibility(&mut self, old: VeilKey, new: VeilKey) -> &mut Self {
        self.hide(old);
        self.reveal(new);
        self
    }

    pub fn commit(self) -> Result<VeilDiff, VeilError> {
        let _commit = self.inner.commit_lock.lock().unwrap();

        let from = self.inner.published.load(Ordering::Acquire);

        if self.ops.is_empty() {
            return Ok(VeilDiff {
                from,
                to: from,
                changes: Vec::new(),
            });
        }

        let mut targets = Vec::with_capacity(self.ops.len());

        {
            let slots = self.inner.slots.read().unwrap();

            for (&key, &visible) in &self.ops {
                let Some(slot) = slots.get(key.index) else {
                    return Err(VeilError::MissingOrStaleKey(key));
                };

                if slot.generation != key.generation {
                    return Err(VeilError::MissingOrStaleKey(key));
                }

                targets.push((key, Arc::clone(slot), visible));
            }
        }

        let to = from + 1;
        let mut changes = Vec::new();

        for (key, slot, visible) in targets {
            if let Some(before) = slot.append_visibility_change(to, visible) {
                changes.push(VeilChange {
                    key,
                    before,
                    after: visible,
                });
            }
        }

        if changes.is_empty() {
            return Ok(VeilDiff {
                from,
                to: from,
                changes,
            });
        }

        self.inner.published.store(to, Ordering::Release);

        Ok(VeilDiff { from, to, changes })
    }
}

fn main() {
    let veil = Veil::new();

    let a = veil.insert("old layer");
    let b = veil.insert_hidden("new layer");

    let snap = veil.snapshot();

    assert_eq!(snap.get(a).as_deref(), Some(&"old layer"));
    assert_eq!(snap.get(b), None);

    let mut tx = veil.transaction();
    tx.swap_visibility(a, b);

    let diff = tx.commit().unwrap();

    assert_eq!(diff.changes.len(), 2);

    let next = veil.snapshot();

    assert_eq!(next.get(a), None);
    assert_eq!(next.get(b).as_deref(), Some(&"new layer"));

    // Old snapshot remains consistent.
    assert_eq!(snap.get(a).as_deref(), Some(&"old layer"));
    assert_eq!(snap.get(b), None);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snapshot_is_versioned() {
        let veil = Veil::new();

        let key = veil.insert("alpha");

        let before = veil.snapshot();

        veil.hide(key).unwrap();

        let after = veil.snapshot();

        assert_eq!(before.get(key).as_deref(), Some(&"alpha"));
        assert_eq!(after.get(key), None);
    }

    #[test]
    fn reveal_hidden_entry() {
        let veil = Veil::new();

        let key = veil.insert_hidden("secret");

        assert_eq!(veil.get(key), None);

        veil.reveal(key).unwrap();

        assert_eq!(veil.get(key).as_deref(), Some(&"secret"));
    }

    #[test]
    fn transaction_is_atomic_for_snapshots() {
        let veil = Veil::new();

        let a = veil.insert("a");
        let b = veil.insert("b");

        let before = veil.snapshot();

        let mut tx = veil.transaction();
        tx.hide(a).hide(b);
        tx.commit().unwrap();

        let after = veil.snapshot();

        assert_eq!(before.get(a).as_deref(), Some(&"a"));
        assert_eq!(before.get(b).as_deref(), Some(&"b"));

        assert_eq!(after.get(a), None);
        assert_eq!(after.get(b), None);
    }

    #[test]
    fn swap_visibility() {
        let veil = Veil::new();

        let old = veil.insert("old");
        let new = veil.insert_hidden("new");

        let mut tx = veil.transaction();
        tx.swap_visibility(old, new);

        let diff = tx.commit().unwrap();

        assert_eq!(diff.changes.len(), 2);

        assert_eq!(veil.get(old), None);
        assert_eq!(veil.get(new).as_deref(), Some(&"new"));
    }

    #[test]
    fn diff_since_version() {
        let veil = Veil::new();

        let a = veil.insert("a");
        let b = veil.insert("b");

        let version = veil.version();

        let mut tx = veil.transaction();
        tx.hide(a);
        tx.hide(b);
        tx.commit().unwrap();

        let diff = veil.diff_since(version);

        assert_eq!(diff.changes.len(), 2);
        assert!(diff.changes.iter().any(|c| c.key == a && c.before && !c.after));
        assert!(diff.changes.iter().any(|c| c.key == b && c.before && !c.after));
    }
}