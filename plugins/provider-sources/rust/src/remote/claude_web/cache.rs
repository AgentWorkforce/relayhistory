use super::*;
use std::collections::BTreeSet;

struct Mappings {
    healthy: Vec<super::super::claude_chat::Chat>,
    conflicting_ids: BTreeSet<String>,
    excluded_ids: BTreeSet<String>,
}

pub(super) fn cached_chats(
    roots: &[PathBuf],
    organization: &str,
) -> Result<Vec<super::super::claude_chat::Chat>> {
    let mappings = read(roots, organization)?;
    if !mappings.conflicting_ids.is_empty() {
        eprintln!("Claude Desktop Chat discovery partial: conflicting mappings excluded; healthy chats remain available");
    }
    Ok(mappings.healthy)
}

pub(super) fn cached_chat_for_session(
    roots: &[PathBuf],
    organization: &str,
    session: &str,
) -> Result<Option<super::super::claude_chat::Chat>> {
    let mappings = read(roots, organization)?;
    anyhow::ensure!(
        !mappings.conflicting_ids.contains(session),
        "EVIDENCE_PARTIAL: conflicting Claude Chat mappings"
    );
    anyhow::ensure!(
        !mappings.excluded_ids.contains(session),
        "EVIDENCE_PARTIAL: Claude Chat mapping is archived or temporary"
    );
    Ok(mappings
        .healthy
        .into_iter()
        .find(|chat| chat.session_id == session))
}

fn read(roots: &[PathBuf], organization: &str) -> Result<Mappings> {
    let mut cached = BTreeMap::new();
    for root in roots {
        for chat in super::super::claude_chat::read(root, organization)? {
            super::super::claude_chat::reconcile(&mut cached, chat);
        }
    }
    let mut conflicting_ids = BTreeSet::new();
    let mut excluded_ids = BTreeSet::new();
    let mut owners = BTreeMap::new();
    let mut chats = Vec::new();
    for cached in cached.into_values() {
        let ambiguous = !cached.conflicting_ids.is_empty();
        conflicting_ids.extend(cached.conflicting_ids);
        let Some(chat) = cached.chat else { continue };
        if owners
            .insert(chat.session_id.clone(), chat.uuid.clone())
            .is_some_and(|old| old != chat.uuid)
        {
            conflicting_ids.insert(chat.session_id.clone());
        }
        if cached.excluded {
            excluded_ids.insert(chat.session_id);
        } else if !ambiguous {
            chats.push(chat);
        }
    }
    let healthy = chats
        .into_iter()
        .filter(|chat| !conflicting_ids.contains(&chat.session_id))
        .collect();
    Ok(Mappings {
        healthy,
        conflicting_ids,
        excluded_ids,
    })
}
