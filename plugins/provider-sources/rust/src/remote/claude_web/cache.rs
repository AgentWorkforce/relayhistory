use super::*;
use std::collections::BTreeSet;

struct Mappings {
    healthy: Vec<super::super::claude_chat::Chat>,
    conflicting_ids: BTreeSet<String>,
}

pub(super) fn cached_chats(
    roots: &[PathBuf],
    organization: &str,
) -> Result<Vec<super::super::claude_chat::Chat>> {
    let mappings = read(roots, organization)?;
    if !mappings.conflicting_ids.is_empty() {
        eprintln!("Claude Desktop Chat discovery partial: conflicting equal-time mappings excluded; healthy chats remain available");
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
        "EVIDENCE_PARTIAL: conflicting equal-time Claude Chat mappings"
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
    let mut chats = BTreeMap::<String, super::super::claude_chat::Chat>::new();
    for cached in cached.into_values().filter(|chat| !chat.excluded) {
        if !cached.conflicting_ids.is_empty() {
            conflicting_ids.extend(cached.conflicting_ids);
            continue;
        }
        let Some(chat) = cached.chat else { continue };
        anyhow::ensure!(
            !chats
                .get(&chat.session_id)
                .is_some_and(|old| old.uuid != chat.uuid),
            "EVIDENCE_PARTIAL: conflicting Claude Chat container mappings"
        );
        chats.insert(chat.session_id.clone(), chat);
    }
    let healthy = chats
        .into_values()
        .filter(|chat| !conflicting_ids.contains(&chat.session_id))
        .collect();
    Ok(Mappings {
        healthy,
        conflicting_ids,
    })
}
