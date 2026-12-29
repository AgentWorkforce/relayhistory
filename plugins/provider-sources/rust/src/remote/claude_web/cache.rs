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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    const HEALTHY_UUID: &str = "22222222-2222-4222-8222-222222222222";
    #[test]
    fn excluded_equal_time_ids_survive_row_and_root_order() {
        let cache = |rows: Vec<serde_json::Value>| {
            super::super::super::claude_chat::snapshot_tests::cache(
                json!({"clientState":{"queries":[{
                    "queryKey":["chat_conversation_list",{"orgUuid":"org-test"}],
                    "state":{"data":{"pages":[{"data":rows}]}}
                }]}}),
            )
        };
        for kind in ["is_archived", "is_temporary"] {
            for other_id in [None, Some("cse_other")] {
                for active_tie in [false, true] {
                    for collision in [false, true] {
                        let mut a = json!({"uuid":"11111111-1111-4111-8111-111111111111"});
                        a[kind] = json!(true);
                        if let Some(id) = other_id {
                            a["workspace_session_id"] = json!(id);
                        }
                        let mut b = a.clone();
                        b["workspace_session_id"] = json!("cse_excluded");
                        b[kind] = json!(!active_tie);
                        let mut healthy =
                            vec![json!({"uuid":HEALTHY_UUID,"workspace_session_id":"cse_b"})];
                        if collision {
                            healthy.push(json!({"uuid":"33333333-3333-4333-8333-333333333333","workspace_session_id":"cse_excluded"}));
                        }
                        for (first, second) in [(a.clone(), b.clone()), (b, a)] {
                            let mut rows = healthy.clone();
                            rows.extend([first.clone(), second.clone()]);
                            let single = cache(rows);
                            let left = cache(vec![first]);
                            let mut rows = healthy.clone();
                            rows.push(second);
                            let right = cache(rows);
                            for roots in [
                                vec![single.path().into()],
                                vec![left.path().into(), right.path().into()],
                                vec![right.path().into(), left.path().into()],
                            ] {
                                let chats = cached_chats(&roots, "org-test").unwrap();
                                assert_eq!(chats.len(), 1);
                                assert_eq!(chats[0].session_id, "cse_b");
                                assert!(cached_chat_for_session(
                                    &roots,
                                    "org-test",
                                    "cse_excluded"
                                )
                                .is_err());
                                if let Some(id) = other_id {
                                    assert!(
                                        cached_chat_for_session(&roots, "org-test", id).is_err()
                                    );
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}
