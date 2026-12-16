//! Catalog identity is one observation. In particular a usable remote key
//! need not have a URL that is safe to persist.
use super::{
    resolve_project_identity, split_scp_like, strip_dot_git, strip_port, strip_url_scheme,
};

#[derive(Default)]
pub(crate) struct CatalogIdentity {
    pub key: Option<String>,
    pub method: Option<String>,
    pub url: Option<String>,
    pub origin: Option<&'static str>,
}

impl CatalogIdentity {
    pub fn observe(source: &str, cwd: Option<&str>, recorded: Option<&str>) -> Self {
        if let Some((key, url)) = recorded.and_then(remote) {
            return Self::repository(source, key, url, "recorded");
        }
        let Some(cwd) = cwd.map(str::trim).filter(|s| !s.is_empty()) else {
            return Self::default();
        };
        if let Some((key, url)) = checkout_url(cwd).as_deref().and_then(remote) {
            return Self::repository(
                source,
                key,
                url.filter(|_| matches!(source, "claude" | "codex")),
                "checkout",
            );
        }
        Self {
            key: Some(cwd.into()),
            method: Some("path".into()),
            ..Self::default()
        }
    }

    /// Match the original address under both encodings before discarding
    /// URI queries or escaping literal SCP delimiters. Never persist the raw URL.
    pub fn matching_checkout(source: &str, cwd: &str, stored: &str) -> Option<Self> {
        let raw = checkout_url(cwd.trim())?;
        let (key, url) = remote(&raw)?;
        if key != stored && !matches_legacy_key(&raw, &key, stored) {
            return None;
        }
        Some(Self::repository(source, key, Some(url?), "checkout"))
    }

    fn repository(source: &str, key: String, url: Option<String>, origin: &'static str) -> Self {
        Self {
            key: Some(key),
            method: Some("remote".into()),
            url,
            origin: (source == "codex").then_some(origin),
        }
    }

    /// No checkout access on catalog reads. A recorded Codex URL can
    /// correct a legacy checkout key. Claude's settled key is authoritative.
    pub fn settled(source: &str, key: &str, url: Option<&str>) -> Self {
        // Without the original address a delimiter could be part of a
        // literal SCP path. Only a URI establishes a query or fragment.
        let clean = url
            .and_then(|raw| strip_url_scheme(raw.trim()))
            .and_then(|_| key.split_once(['?', '#']))
            .map(|(base, _)| strip_dot_git(base.trim_end_matches('/')));
        let clean = clean.as_deref().unwrap_or(key);
        let mut result = Self {
            key: Some(clean.into()),
            method: Some("remote".into()),
            ..Self::default()
        };
        let Some(raw) = url else { return result };
        if let Some((resolved, safe)) = remote(raw) {
            // Before escaping SCP delimiters the stored key could be literal.
            let matches_literal = || {
                split_scp_like(raw).is_some()
                    && super::canonicalize_remote_url(raw).as_deref() == Some(key)
            };
            if source == "codex" || resolved == clean || matches_literal() {
                result.key = Some(resolved);
                result.url = safe;
            }
        }
        result
    }
}

fn matches_legacy_key(raw: &str, resolved: &str, stored: &str) -> bool {
    if split_scp_like(raw.trim()).is_some() {
        return super::canonicalize_remote_url(raw).as_deref() == Some(stored);
    }
    // Only the URI path may contribute the legacy suffix. An @ in the path,
    // query or fragment must never move the authority boundary.
    let Some((_, path)) = strip_url_scheme(raw.trim()).and_then(|uri| uri.split_once('/')) else {
        return false;
    };
    let Some((host, _)) = resolved.split_once('/') else {
        return false;
    };
    let legacy_path = strip_dot_git(path.trim_end_matches('/'));
    stored == format!("{host}/{legacy_path}")
}

fn checkout_url(cwd: &str) -> Option<String> {
    if cwd.is_empty() || crate::protected_folder::keeping_raw_path(cwd) {
        return None;
    }
    resolve_project_identity(cwd).repo_url
}

// URI query strings and fragments may contain credentials. SCP paths are
// literal, so escape their delimiters in keys (including the escape itself).
fn remote(raw: &str) -> Option<(String, Option<String>)> {
    let raw = raw.trim();
    if raw.chars().any(char::is_control) {
        return None;
    }
    let uri = strip_url_scheme(raw);
    let (authority, path, address) = if let Some(rest) = uri {
        let (authority, path) = rest.split_once('/')?;
        let host = authority.rsplit('@').next()?;
        let path = path.split(['?', '#']).next()?;
        let scheme = raw.split_once("://")?.0;
        let address = safe_userinfo(authority)?.then(|| format!("{scheme}://{host}/{path}"));
        (host, path, address)
    } else {
        let (host, path) = split_scp_like(raw)?;
        (
            host,
            path.trim_start_matches('/'),
            Some(format!("git@{host}:{path}")),
        )
    };
    let host = strip_port(authority);
    let port = authority[host.len()..].strip_prefix(':');
    if !valid_authority(authority, host, port) || path.contains('\\') {
        return None;
    }
    let mut path = strip_dot_git(path.trim_end_matches('/'));
    if path.is_empty() {
        return None;
    }
    if uri.is_none() {
        path = path
            .replace('%', "%25")
            .replace('?', "%3F")
            .replace('#', "%23");
    }
    let url = address.filter(|_| {
        host.is_ascii() && !raw.contains('\\') && port.is_none_or(|p| p.parse::<u16>().is_ok())
    });
    Some((format!("{}/{path}", host.to_lowercase()), url))
}

// An unescaped delimiter inside a password makes the URL ambiguous. Recover
// only the host/path, and only when a user:password prefix is present.
fn safe_userinfo(authority: &str) -> Option<bool> {
    match authority.split_once(['?', '#']) {
        None => Some(true),
        Some((prefix, rest)) if prefix.contains(':') && rest.contains('@') => Some(false),
        _ => None,
    }
}

fn valid_authority(authority: &str, host: &str, port: Option<&str>) -> bool {
    !host.is_empty()
        && host
            .chars()
            .all(|c| c.is_alphanumeric() || ".-_:[]".contains(c))
        && (!host.starts_with('[') || host.ends_with(']'))
        && (authority == host || port.is_some_and(|p| p.bytes().all(|b| b.is_ascii_digit())))
}
