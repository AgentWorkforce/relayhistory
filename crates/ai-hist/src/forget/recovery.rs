//! Whether a local hydration reads a session's evidence back.

use super::Key;
use crate::ingest::check_capture_cancelled;
use crate::ProviderRoots;
use rusqlite::{params, Connection};
use std::collections::{BTreeSet, HashMap, HashSet};

/// Delegation edges: parent to child and back, with the child's transcript.
#[derive(Default)]
pub(super) struct Family {
    pub(super) children: HashMap<Key, Vec<Key>>,
    pub(super) parents: HashMap<Key, Vec<Key>>,
    pub(super) locators: HashMap<Key, Vec<String>>,
}

impl Family {
    pub(super) fn load(conn: &Connection) -> anyhow::Result<Self> {
        let mut family = Family::default();
        let mut statement = conn.prepare(
            "SELECT source, parent_session_id, child_session_id, evidence_locator \
             FROM session_relationships \
             WHERE relationship = ? AND child_session_id IS NOT NULL",
        )?;
        let mut rows = statement.query([crate::relationships::RELATIONSHIP_DELEGATED])?;
        while let Some(row) = rows.next()? {
            let source: String = row.get(0)?;
            let parent = (source.clone(), row.get::<_, String>(1)?);
            let child = (source, row.get::<_, String>(2)?);
            if parent == child {
                continue;
            }
            if let Some(locator) = row.get::<_, Option<String>>(3)? {
                family
                    .locators
                    .entry(child.clone())
                    .or_default()
                    .push(locator);
            }
            family
                .children
                .entry(parent.clone())
                .or_default()
                .push(child.clone());
            family.parents.entry(child).or_default().push(parent);
        }
        Ok(family)
    }

    /// The nearest catalogued ancestors of `key`: up through its parents,
    /// stopping on each path at the first catalogued session.
    pub(super) fn catalogued_ancestors(&self, key: &Key, catalog: &HashSet<Key>) -> Vec<Key> {
        let mut found = Vec::new();
        let mut visited = HashSet::from([key.clone()]);
        let mut frontier = vec![key.clone()];
        while let Some(node) = frontier.pop() {
            for parent in self.parents.get(&node).into_iter().flatten() {
                if !visited.insert(parent.clone()) {
                    continue;
                }
                if catalog.contains(parent) {
                    found.push(parent.clone());
                } else {
                    frontier.push(parent.clone());
                }
            }
        }
        found
    }

    /// `start` and every descendant reached through children `descend`
    /// admits.
    pub(super) fn closure(
        &self,
        start: BTreeSet<Key>,
        descend: impl Fn(&Key) -> bool,
    ) -> BTreeSet<Key> {
        let mut reached = start;
        let mut frontier: Vec<Key> = reached.iter().cloned().collect();
        while let Some(node) = frontier.pop() {
            for child in self.children.get(&node).into_iter().flatten() {
                if !reached.contains(child) && descend(child) {
                    reached.insert(child.clone());
                    frontier.push(child.clone());
                }
            }
        }
        reached
    }
}

/// Claude transcripts the sweep's cursors know, by the session id their
/// records carry.
fn claude_transcripts(conn: &Connection) -> anyhow::Result<HashMap<String, Vec<String>>> {
    let mut statement = conn.prepare(
        "SELECT json_extract(parser_state_json, '$.claude.scan.fold.session_id'), locator \
         FROM transcript_cursors WHERE source = 'claude' AND json_valid(parser_state_json)",
    )?;
    let mut rows = statement.query([])?;
    let mut transcripts: HashMap<String, Vec<String>> = HashMap::new();
    while let Some(row) = rows.next()? {
        if let Some(session_id) = row.get::<_, Option<String>>(0)? {
            transcripts.entry(session_id).or_default().push(row.get(1)?);
        }
    }
    Ok(transcripts)
}

/// Whether the session has evidence rows, as against only a catalog row that
/// claims a hydrated state.
pub(super) fn holds_evidence(
    conn: &Connection,
    (source, session_id): &Key,
) -> anyhow::Result<bool> {
    Ok(conn
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM session_events WHERE source = ?1 AND session_id = ?2) \
             OR EXISTS(SELECT 1 FROM tool_calls WHERE source = ?1 AND session_id = ?2) \
             OR EXISTS(SELECT 1 FROM file_edits WHERE source = ?1 AND session_id = ?2) \
             OR EXISTS(SELECT 1 FROM session_markers WHERE source = ?1 AND session_id = ?2) \
             OR EXISTS(SELECT 1 FROM observation_evidence WHERE source = ?1 AND session_id = ?2)",
        )?
        .query_row(params![source, session_id], |row| row.get(0))?)
}

/// Evidence a remote connector or plugin intake supplied: local
/// hydration reads only the builtin local adapter's source.
pub(super) fn has_foreign_evidence(
    conn: &Connection,
    (source, session_id): &Key,
) -> anyhow::Result<bool> {
    Ok(conn
        .prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM session_presences \
               WHERE source = ?1 AND session_id = ?2 AND location <> 'local') \
             OR EXISTS(SELECT 1 FROM session_observations \
               WHERE source = ?1 AND session_id = ?2 AND (location <> 'local' \
               OR (connector_id NOT IN (?1, 'legacy-unknown') \
               OR connector_instance <> 'default')))",
        )?
        .query_row(params![source, session_id], |row| row.get(0))?)
}

/// Whether a local hydration reads a session's evidence back, answered by
/// the snapshot hydration itself takes.
pub(super) struct Recovery<'a> {
    conn: &'a Connection,
    roots: &'a ProviderRoots,
    family: &'a Family,
    catalog: &'a HashSet<Key>,
    /// Every Claude transcript a sweep has read, by the session id its
    /// records carry.
    transcripts: HashMap<String, Vec<String>>,
    probe: crate::ingest::hydrate::HydrationProbe,
    /// Each catalogued session's hydration reads, once probed; `None` when
    /// hydration would refuse it.
    reads: HashMap<Key, Option<HashSet<String>>>,
}

impl<'a> Recovery<'a> {
    pub(super) fn new(
        conn: &'a Connection,
        roots: &'a ProviderRoots,
        family: &'a Family,
        catalog: &'a HashSet<Key>,
    ) -> anyhow::Result<Self> {
        Ok(Self {
            conn,
            roots,
            family,
            catalog,
            transcripts: claude_transcripts(conn)?,
            probe: crate::ingest::hydrate::HydrationProbe::default(),
            reads: HashMap::new(),
        })
    }

    /// The sessions of `scope` to forget, and how many holding evidence were
    /// skipped as unrecoverable.
    pub(super) fn select(
        &mut self,
        scope: &BTreeSet<Key>,
        include_unrecoverable: bool,
    ) -> anyhow::Result<(BTreeSet<Key>, u64)> {
        let mut forget = BTreeSet::new();
        let mut skipped = 0;
        for key in scope {
            check_capture_cancelled()?;
            if include_unrecoverable || self.recoverable(key)? {
                forget.insert(key.clone());
            } else if holds_evidence(self.conn, key)? {
                skipped += 1;
            }
        }
        Ok((forget, skipped))
    }

    /// Every surviving catalogued ancestor whose hydration re-reads one of
    /// `locators`, the child's transcripts, through any catalog-less
    /// intermediaries: its checkpoint vouches for evidence that is about to
    /// go.
    pub(super) fn kept_parents(
        &mut self,
        key: &Key,
        locators: &[String],
        forget: &BTreeSet<Key>,
        scope: &BTreeSet<Key>,
    ) -> anyhow::Result<Vec<Key>> {
        let mut kept = Vec::new();
        for ancestor in self.family.catalogued_ancestors(key, self.catalog) {
            if forget.contains(&ancestor) || scope.contains(&ancestor) {
                continue;
            }
            if self.catalogued_recoverable(&ancestor)?
                && self
                    .reads(&ancestor)?
                    .is_some_and(|reads| locators.iter().any(|locator| reads.contains(locator)))
            {
                kept.push(ancestor);
            }
        }
        Ok(kept)
    }

    /// Catalogued ancestors that pass [`catalogued_recoverable`] and whose
    /// hydration re-reads every one of `locators` — the exact ancestors that
    /// vouch for a catalog-less child's local recoverability at plan time.
    pub(super) fn vouching_ancestors(
        &mut self,
        key: &Key,
        locators: &[String],
    ) -> anyhow::Result<Vec<Key>> {
        if locators.is_empty() {
            return Ok(Vec::new());
        }
        let mut vouching = Vec::new();
        for ancestor in self.family.catalogued_ancestors(key, self.catalog) {
            if self.rereads(&ancestor, locators)? {
                vouching.push(ancestor);
            }
        }
        Ok(vouching)
    }

    fn recoverable(&mut self, key: &Key) -> anyhow::Result<bool> {
        if self.catalog.contains(key) {
            return self.catalogued_recoverable(key);
        }
        if self.foreign(key)? {
            return Ok(false);
        }
        self.enumerated_by_ancestor(key)
    }

    /// A catalogued session hydration reads back in full: hydration accepts
    /// it, nothing of it came from another connector, and every transcript a
    /// sweep indexed it from is one hydration reads. A Claude conversation
    /// forked into branch files keeps its id in each of them; a sweep indexes
    /// all of them under that id, hydration only the catalogued one.
    fn catalogued_recoverable(&mut self, key: &Key) -> anyhow::Result<bool> {
        if self.foreign(key)? {
            return Ok(false);
        }
        let swept = match key.0.as_str() {
            "claude" => self.transcripts.get(&key.1).cloned().unwrap_or_default(),
            _ => Vec::new(),
        };
        Ok(self
            .reads(key)?
            .is_some_and(|reads| swept.iter().all(|locator| reads.contains(locator))))
    }

    /// A catalog-less child comes back only through the hydration of a
    /// catalogued ancestor that itself passes, and that hydration has to
    /// read every transcript the child's evidence came from: the child's own
    /// locators, checked against each ancestor, never an intermediary's.
    fn enumerated_by_ancestor(&mut self, key: &Key) -> anyhow::Result<bool> {
        let locators = self.family.locators.get(key).cloned().unwrap_or_default();
        if locators.is_empty() {
            return Ok(false);
        }
        for ancestor in self.family.catalogued_ancestors(key, self.catalog) {
            if self.rereads(&ancestor, &locators)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Whether `ancestor` hydrates back and its hydration reads every one of
    /// `locators`.
    fn rereads(&mut self, ancestor: &Key, locators: &[String]) -> anyhow::Result<bool> {
        if !self.catalogued_recoverable(ancestor)? {
            return Ok(false);
        }
        Ok(self
            .reads(ancestor)?
            .is_some_and(|reads| locators.iter().all(|locator| reads.contains(locator))))
    }

    fn reads(&mut self, key: &Key) -> anyhow::Result<Option<&HashSet<String>>> {
        if !self.reads.contains_key(key) {
            let reads = self
                .probe
                .reads(self.conn, &key.0, &key.1, self.roots)?
                .map(|paths| {
                    paths
                        .into_iter()
                        .map(|path| path.to_string_lossy().into_owned())
                        .collect()
                });
            self.reads.insert(key.clone(), reads);
        }
        Ok(self.reads.get(key).and_then(Option::as_ref))
    }

    /// Evidence a remote connector or plugin intake supplied: local
    /// hydration reads only the builtin local adapter's source.
    fn foreign(&self, key: &Key) -> anyhow::Result<bool> {
        has_foreign_evidence(self.conn, key)
    }
}
