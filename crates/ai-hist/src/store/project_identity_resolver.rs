//! The catalog sweep, cached discovery and selected hydration share one
//! identity repair. Only the latter two need to resolve parents here.
use super::*;
use crate::project_identity::CatalogIdentity;
use rusqlite::types::ValueRef;

pub(super) fn resolve_missing_project_keys(conn: &Connection) -> Result<usize> {
    #[cfg(test)]
    WORK.with(|work| work.borrow_mut().queries += 1);
    // Defer writes until the read finishes. Retain only changed rows and
    // address each by its indexed session identity, never by cwd.
    let mut pending = Vec::new();
    let mut stmt = conn.prepare(
        "SELECT source, session_id, cwd, repo_url, project_key, project_key_method FROM sessions
         WHERE ((project_key IS NULL OR project_key_method IN ('path','inherited'))
                AND (cwd IS NOT NULL OR repo_url IS NOT NULL))
            OR (project_key_method = 'remote' AND
                ((source IN ('claude','codex') AND repo_url IS NULL AND cwd IS NOT NULL)
                 OR (source = 'codex' AND repo_url IS NOT NULL AND project_key_origin IS NULL)
                 OR repo_url GLOB '*://*@*' OR repo_url GLOB '*://*[?#]*'
                 OR project_key GLOB '*[?#]*'))",
    )?;
    // A path fallback with no recorded URL depends only on the checkout.
    // Share negative lookups within this sweep, never across acquisitions.
    let mut unchanged_paths = std::collections::HashSet::<Vec<u8>>::new();
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        #[cfg(test)]
        WORK.with(|work| work.borrow_mut().rows += 1);
        let plain_path = match (
            row.get_ref(2)?,
            row.get_ref(3)?,
            row.get_ref(4)?,
            row.get_ref(5)?,
        ) {
            (ValueRef::Text(cwd), ValueRef::Null, ValueRef::Text(key), ValueRef::Text(b"path"))
                if cwd == key =>
            {
                Some(cwd)
            }
            _ => None,
        };
        if plain_path.is_some_and(|cwd| unchanged_paths.contains(cwd)) {
            continue;
        }
        #[cfg(test)]
        note_observation();
        let previous = StoredIdentity::read(row)?;
        if let Some(next) = previous.reconsider(None)? {
            pending.push((previous, next));
        } else if let Some(cwd) = plain_path {
            unchanged_paths.insert(cwd.to_vec());
        }
    }
    let mut written = 0;
    for (previous, next) in pending {
        written += previous.update(conn, &next)?;
    }
    Ok(written)
}

pub(crate) struct StoredIdentity {
    pub source: String,
    pub id: String,
    pub cwd: Option<String>,
    pub url: Option<String>,
    pub key: Option<String>,
    pub method: Option<String>,
}

impl StoredIdentity {
    pub(super) fn read(row: &rusqlite::Row<'_>) -> rusqlite::Result<Self> {
        Ok(Self {
            source: row.get(0)?,
            id: row.get(1)?,
            cwd: row.get(2)?,
            url: row.get(3)?,
            key: row.get(4)?,
            method: row.get(5)?,
        })
    }

    fn remote_identity(&self, key: &str) -> CatalogIdentity {
        let source = self.source.as_str();
        let settled = CatalogIdentity::settled(source, key, self.url.as_deref());
        if settled.url.is_some()
            || !matches!(source, "claude" | "codex")
            || (source == "codex" && self.url.is_some())
        {
            return settled;
        }
        // A checkout can supply a missing URL only for the same repository.
        // A different origin must never override a recorded Codex identity.
        self.cwd
            .as_deref()
            .and_then(|cwd| CatalogIdentity::matching_checkout(source, cwd, key))
            .unwrap_or(settled)
    }

    pub(crate) fn reconsider(
        &self,
        parents: Option<&Connection>,
    ) -> Result<Option<CatalogIdentity>> {
        let source = self.source.as_str();
        let cwd = self.cwd.as_deref();
        let url = self.url.as_deref();
        let method = self.method.as_deref();
        let mut next = if let (Some("remote"), Some(key)) = (method, self.key.as_deref()) {
            self.remote_identity(key)
        } else {
            CatalogIdentity::observe(source, cwd, url)
        };
        if next.method.as_deref() != Some("remote") {
            if let Some(conn) = parents {
                if let Some(parent) = inheritable_parent_project_key(conn, source, &self.id)? {
                    next.key = Some(parent);
                    next.method = Some("inherited".into());
                }
            }
            if next.key.is_none()
                || (method == Some("inherited") && next.method.as_deref() == Some("path"))
            {
                return Ok(None);
            }
        }
        Ok(
            (next.key != self.key || next.method != self.method || next.url != self.url)
                .then_some(next),
        )
    }

    // A concurrent capture may have installed stronger evidence since the
    // cache read. Only replace the exact observation we reconsidered.
    pub(crate) fn update(&self, conn: &Connection, next: &CatalogIdentity) -> Result<usize> {
        Ok(conn.prepare_cached(
            "UPDATE sessions SET project_key = ?1, project_key_method = ?2, repo_url = ?3,
             project_key_origin = CASE WHEN project_key_method = 'remote' THEN project_key_origin ELSE ?4 END
             WHERE source = ?5 AND session_id = ?6 AND cwd IS ?7 AND repo_url IS ?8
               AND project_key IS ?9 AND project_key_method IS ?10",
        )?.execute(params![next.key, next.method, next.url, next.origin, self.source, self.id,
                           self.cwd, self.url, self.key, self.method])?)
    }
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Work {
    pub queries: usize,
    pub rows: usize,
    pub observations: usize,
}
#[cfg(test)]
thread_local! {
    static WORK: std::cell::RefCell<Work> = const { std::cell::RefCell::new(Work { queries: 0, rows: 0, observations: 0 }) };
}
#[cfg(test)]
pub(crate) fn take_work() -> Work {
    WORK.with(|work| std::mem::take(&mut *work.borrow_mut()))
}

#[cfg(test)]
pub(crate) fn note_observation() {
    WORK.with(|work| work.borrow_mut().observations += 1);
}
