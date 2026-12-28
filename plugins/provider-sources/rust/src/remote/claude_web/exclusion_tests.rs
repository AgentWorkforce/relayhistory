use super::*;
use serde_json::json;

fn snapshot(rows: Value) -> tempfile::TempDir {
    super::super::claude_chat::snapshot_tests::cache(
        json!({"clientState":{"queries":[{"queryKey":["chat_conversation_list",{"orgUuid":"org"}],"state":{"data":{"pages":[{"data":rows}]}}}]}}),
    )
}

#[test]
fn newer_exclusions_survive_union_before_discovery_filtering() {
    let active = json!({"uuid":"11111111-1111-4111-8111-111111111111","workspace_session_id":"cse_excluded","updated_at":"2026-12-23T08:00:00Z"});
    for exclusion in ["is_archived", "is_temporary"] {
        let mut excluded = active.clone();
        excluded["updated_at"] = json!("2026-12-24T08:00:00Z");
        excluded[exclusion] = json!(true);
        let old = snapshot(json!([active]));
        let newer = snapshot(json!([excluded]));
        for roots in [
            vec![old.path().into(), newer.path().into()],
            vec![newer.path().into(), old.path().into()],
        ] {
            assert!(cached_chats(&roots, "org").unwrap().is_empty());
        }
        for rows in [json!([active, excluded]), json!([excluded, active])] {
            let joined = snapshot(rows);
            assert!(cached_chats(&[joined.path().into()], "org")
                .unwrap()
                .is_empty());
        }
    }
}

#[test]
fn exclusions_without_native_ids_shadow_older_active_mappings() {
    let active = json!({"uuid":"11111111-1111-4111-8111-111111111111","workspace_session_id":"cse_excluded","updated_at":"2026-12-23T08:00:00Z"});
    for exclusion in ["is_archived", "is_temporary"] {
        for native_id in [None, Some(Value::Null), Some(json!("invalid-id"))] {
            for at in ["2026-12-23T08:00:00Z", "2026-12-24T08:00:00Z"] {
                let mut excluded = active.clone();
                excluded["updated_at"] = json!(at);
                excluded[exclusion] = json!(true);
                excluded
                    .as_object_mut()
                    .unwrap()
                    .remove("workspace_session_id");
                if let Some(id) = &native_id {
                    excluded["workspace_session_id"] = id.clone();
                }
                let old = snapshot(json!([active]));
                let newer = snapshot(json!([excluded]));
                for roots in [
                    vec![old.path().into(), newer.path().into()],
                    vec![newer.path().into(), old.path().into()],
                ] {
                    assert!(cached_chats(&roots, "org").unwrap().is_empty());
                }
                for rows in [json!([active, excluded]), json!([excluded, active])] {
                    let joined = snapshot(rows);
                    assert!(cached_chats(&[joined.path().into()], "org")
                        .unwrap()
                        .is_empty());
                }
            }
        }
    }
}

#[test]
fn strictly_newer_active_mapping_can_restore_an_excluded_chat() {
    let archived = json!({"uuid":"11111111-1111-4111-8111-111111111111","is_archived":true,"updated_at":"2026-12-23T08:00:00Z"});
    let active = json!({"uuid":"11111111-1111-4111-8111-111111111111","workspace_session_id":"cse_restored","updated_at":"2026-12-24T08:00:00Z"});
    let old = snapshot(json!([archived]));
    let newer = snapshot(json!([active]));
    for roots in [
        vec![old.path().into(), newer.path().into()],
        vec![newer.path().into(), old.path().into()],
    ] {
        let found = cached_chats(&roots, "org").unwrap();
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].session_id, "cse_restored");
    }
}

#[test]
fn unmapped_active_rows_cannot_hide_usable_mappings() {
    let active = json!({"uuid":"11111111-1111-4111-8111-111111111111","workspace_session_id":"cse_valid","updated_at":"2026-12-23T08:00:00Z"});
    for native_id in [None, Some(Value::Null), Some(json!("invalid-id"))] {
        for at in ["2026-12-23T08:00:00Z", "2026-12-24T08:00:00Z"] {
            let mut unmapped = active.clone();
            unmapped["updated_at"] = json!(at);
            unmapped
                .as_object_mut()
                .unwrap()
                .remove("workspace_session_id");
            if let Some(id) = &native_id {
                unmapped["workspace_session_id"] = id.clone();
            }
            let valid = snapshot(json!([active]));
            let invalid = snapshot(json!([unmapped]));
            for roots in [
                vec![valid.path().into(), invalid.path().into()],
                vec![invalid.path().into(), valid.path().into()],
            ] {
                let found = cached_chats(&roots, "org").unwrap();
                assert_eq!(found.len(), 1);
                assert_eq!(found[0].session_id, "cse_valid");
            }
            for rows in [json!([active, unmapped]), json!([unmapped, active])] {
                let joined = snapshot(rows);
                let found = cached_chats(&[joined.path().into()], "org").unwrap();
                assert_eq!(found.len(), 1);
                assert_eq!(found[0].session_id, "cse_valid");
            }
        }
    }
}

#[test]
fn unmapped_active_rows_cannot_resurrect_pre_exclusion_mappings() {
    let active = json!({"uuid":"11111111-1111-4111-8111-111111111111","workspace_session_id":"cse_old","updated_at":"2026-12-22T08:00:00Z"});
    for exclusion in ["is_archived", "is_temporary"] {
        let mut excluded = active.clone();
        excluded["updated_at"] = json!("2026-12-23T08:00:00Z");
        excluded[exclusion] = json!(true);
        excluded
            .as_object_mut()
            .unwrap()
            .remove("workspace_session_id");
        let unmapped = json!({"uuid":active["uuid"],"updated_at":"2026-12-24T08:00:00Z"});
        let rows = [active.clone(), excluded, unmapped];
        let roots: Vec<_> = rows.iter().map(|row| snapshot(json!([row]))).collect();
        for order in [
            [0, 1, 2],
            [0, 2, 1],
            [1, 0, 2],
            [1, 2, 0],
            [2, 0, 1],
            [2, 1, 0],
        ] {
            let paths = order.map(|i| roots[i].path().into());
            assert!(cached_chats(&paths, "org").unwrap().is_empty());
            let joined = snapshot(json!(order.map(|i| &rows[i])));
            assert!(cached_chats(&[joined.path().into()], "org")
                .unwrap()
                .is_empty());
        }
    }
}

#[test]
fn equal_time_conflicting_mappings_are_explicit_in_both_orders() {
    for at in [Value::Null, json!("2026-12-24T08:00:00Z")] {
        let a = json!({"uuid":"11111111-1111-4111-8111-111111111111","workspace_session_id":"cse_a","updated_at":at});
        let mut b = a.clone();
        b["workspace_session_id"] = json!("cse_b");
        let roots = [snapshot(json!([a])), snapshot(json!([b]))];
        for order in [[0, 1], [1, 0]] {
            let paths = order.map(|i| roots[i].path().into());
            assert!(cached_chats(&paths, "org").unwrap().is_empty());
            for session in ["cse_a", "cse_b"] {
                let error = cached_chat_for_session(&paths, "org", session)
                    .err()
                    .unwrap();
                assert!(error
                    .to_string()
                    .contains("conflicting Claude Chat mappings"));
            }
        }
        for rows in [json!([a, b]), json!([b, a])] {
            let joined = snapshot(rows);
            assert!(cached_chats(&[joined.path().into()], "org")
                .unwrap()
                .is_empty());
            for session in ["cse_a", "cse_b"] {
                assert!(cached_chat_for_session(&[joined.path().into()], "org", session).is_err());
            }
        }
        let duplicate = snapshot(json!([a, a]));
        assert_eq!(
            cached_chats(&[duplicate.path().into()], "org")
                .unwrap()
                .len(),
            1
        );
    }
}

#[test]
fn exclusion_or_newer_mapping_supersedes_equal_time_ambiguity() {
    let a = json!({"uuid":"11111111-1111-4111-8111-111111111111","workspace_session_id":"cse_a","updated_at":"2026-12-23T08:00:00Z"});
    let mut b = a.clone();
    b["workspace_session_id"] = json!("cse_b");
    for kind in ["is_archived", "is_temporary", "newer"] {
        let mut final_row = a.clone();
        if kind == "newer" {
            final_row["updated_at"] = json!("2026-12-24T08:00:00Z");
        } else {
            final_row[kind] = json!(true);
            final_row
                .as_object_mut()
                .unwrap()
                .remove("workspace_session_id");
        }
        let rows = [a.clone(), b.clone(), final_row];
        let roots: Vec<_> = rows.iter().map(|row| snapshot(json!([row]))).collect();
        for order in [
            [0, 1, 2],
            [0, 2, 1],
            [1, 0, 2],
            [1, 2, 0],
            [2, 0, 1],
            [2, 1, 0],
        ] {
            let paths = order.map(|i| roots[i].path().into());
            assert_eq!(
                cached_chats(&paths, "org").unwrap().len(),
                usize::from(kind == "newer")
            );
            let joined = snapshot(json!(order.map(|i| &rows[i])));
            assert_eq!(
                cached_chats(&[joined.path().into()], "org").unwrap().len(),
                usize::from(kind == "newer")
            );
        }
    }
}

#[test]
fn known_excluded_native_ids_cannot_fall_back_as_uncached() {
    for kind in ["is_archived", "is_temporary"] {
        let mut row = json!({"uuid":"11111111-1111-4111-8111-111111111111","workspace_session_id":"cse_excluded"});
        row[kind] = json!(true);
        let app = snapshot(json!([row]));
        let roots = [app.path().into()];
        assert!(cached_chats(&roots, "org").unwrap().is_empty());
        let error = cached_chat_for_session(&roots, "org", "cse_excluded")
            .err()
            .unwrap();
        assert!(error.to_string().contains("archived or temporary"));
    }
}
