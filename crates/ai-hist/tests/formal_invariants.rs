//! Formal invariant proofs, exhaustive SQL equivalence checks, bounded
//! concurrency interleaving model checks, and deterministic chaos simulations
//! wired directly to production `ai-hist` modules.
//!
//! Run with: `cargo test -p ai-hist --all-features --test formal_invariants`

use std::collections::{BTreeSet, VecDeque};

use ai_hist::discovery_state::{
    demote_relocated_local, demote_session_to_shallow, merge_sticky, project_catalog,
    project_presence, promote_local_session, recompute_catalog_from_surviving,
    refresh_presence_projection, transition_observation, AccessState, DiscoveryAction,
    PersistedDiscoveryState, CATALOG_SHALLOW_UPSERT_ASSIGN, MIGRATE_CATALOG_MERGE_ASSIGN,
    OBSERVATION_UPSERT_ASSIGN, PRESENCE_UPSERT_ASSIGN,
};
use ai_hist::observations::{self, ObservationKey, SessionObservation};
use ai_hist::open_db;
use ai_hist::SessionLocation;
use rusqlite::params;

// ============================================================================
// 1. Exhaustive Finite-Table Proofs + Production SQL Equivalence
// ============================================================================

#[test]
fn exhaustive_discovery_state_join_semilattice_and_roundtrip() {
    let all = PersistedDiscoveryState::ALL;

    for &a in &all {
        assert_eq!(PersistedDiscoveryState::parse_strict(a.as_str()), Some(a));
        assert_eq!(
            PersistedDiscoveryState::from_catalog_column(Some(a.as_str())),
            a
        );
        // Idempotence: a ∨ a = a
        assert_eq!(merge_sticky(a, a), a);
        // Identity element: Shallow ∨ a = a
        assert_eq!(merge_sticky(PersistedDiscoveryState::Shallow, a), a);
        // Absorbing element: Full ∨ a = Full
        assert_eq!(
            merge_sticky(PersistedDiscoveryState::Full, a),
            PersistedDiscoveryState::Full
        );

        for &b in &all {
            // Commutativity: a ∨ b = b ∨ a
            assert_eq!(merge_sticky(a, b), merge_sticky(b, a));
            for &c in &all {
                // Associativity: (a ∨ b) ∨ c = a ∨ (b ∨ c)
                assert_eq!(
                    merge_sticky(merge_sticky(a, b), c),
                    merge_sticky(a, merge_sticky(b, c))
                );
            }
        }
    }

    // Legacy NULL catalog column defaults to Full
    assert_eq!(
        PersistedDiscoveryState::from_catalog_column(None),
        PersistedDiscoveryState::Full
    );
    assert_eq!(PersistedDiscoveryState::parse_strict("invalid"), None);
    assert_eq!(PersistedDiscoveryState::parse_strict(""), None);
}

#[test]
fn exhaustive_access_state_and_observation_transition_table() {
    let seen: BTreeSet<&'static str> = AccessState::ALL.iter().map(|s| s.as_str()).collect();
    assert_eq!(seen.len(), AccessState::ALL.len());
    for &state in &AccessState::ALL {
        assert_eq!(AccessState::parse_strict(state.as_str()), Some(state));
    }
    assert_eq!(AccessState::parse_strict("unknown"), None);

    // Exhaustive transition matrix: PersistedDiscoveryState (2) × DiscoveryAction (4) = 8 cells
    for &cur in &PersistedDiscoveryState::ALL {
        for &action in &DiscoveryAction::ALL {
            let next = transition_observation(cur, action);
            match action {
                DiscoveryAction::Upsert(incoming) => {
                    assert_eq!(next, merge_sticky(cur, incoming));
                    if cur == PersistedDiscoveryState::Full {
                        assert_eq!(next, PersistedDiscoveryState::Full);
                    }
                }
                DiscoveryAction::PromoteFull => assert_eq!(next, PersistedDiscoveryState::Full),
                DiscoveryAction::DemoteShallow => {
                    assert_eq!(next, PersistedDiscoveryState::Shallow)
                }
            }
        }
    }
}

#[test]
fn exhaustive_presence_and_catalog_projection_preserve_remote_full_state() {
    for &any_full in &[false, true] {
        for &existing_full in &[false, true] {
            for &preferred in &PersistedDiscoveryState::ALL {
                let projected = project_presence(any_full, existing_full, preferred);
                if any_full || existing_full || preferred == PersistedDiscoveryState::Full {
                    assert_eq!(projected, PersistedDiscoveryState::Full);
                } else {
                    assert_eq!(projected, PersistedDiscoveryState::Shallow);
                }
            }
        }
    }

    for &events in &[false, true] {
        for &remote_presence in &[false, true] {
            for &remote_obs in &[false, true] {
                for &local_presence in &[false, true] {
                    for &local_obs in &[false, true] {
                        let projected = project_catalog(
                            events,
                            remote_presence,
                            remote_obs,
                            local_presence,
                            local_obs,
                        );
                        let expected_full =
                            events || remote_presence || remote_obs || local_presence || local_obs;
                        assert_eq!(
                            projected == PersistedDiscoveryState::Full,
                            expected_full,
                            "catalog projection mismatch for ({events},{remote_presence},{remote_obs},{local_presence},{local_obs})"
                        );
                        if remote_presence || remote_obs {
                            assert_eq!(projected, PersistedDiscoveryState::Full);
                        }
                    }
                }
            }
        }
    }
}

#[test]
fn exhaustive_production_sql_expressions_match_pure_state_machine() {
    let dir = tempfile::tempdir().expect("tempdir");
    let conn = open_db(&dir.path().join("sql-equiv.db")).expect("open_db");
    let nullable_states: [Option<&str>; 3] = [None, Some("shallow"), Some("full")];
    let strict_states: [&str; 2] = ["shallow", "full"];

    // 1. CATALOG_SHALLOW_UPSERT_ASSIGN across all (existing: NULL|shallow|full)
    for (idx, existing) in nullable_states.iter().enumerate() {
        let sid = format!("cat-shallow-{idx}");
        conn.execute(
            "INSERT INTO sessions(source, session_id, discovery_state) VALUES('claude', ?1, ?2)",
            params![sid, existing],
        )
        .unwrap();
        let sql = format!(
            "INSERT INTO sessions(source, session_id, discovery_state) VALUES('claude', ?1, 'shallow') \
             ON CONFLICT(source, session_id) DO UPDATE SET {CATALOG_SHALLOW_UPSERT_ASSIGN}"
        );
        conn.execute(&sql, [&sid]).unwrap();
        let got: String = conn
            .query_row(
                "SELECT discovery_state FROM sessions WHERE source='claude' AND session_id=?1",
                [&sid],
                |r| r.get(0),
            )
            .unwrap();
        let expected = merge_sticky(
            PersistedDiscoveryState::from_catalog_column(*existing),
            PersistedDiscoveryState::Shallow,
        );
        assert_eq!(
            got,
            expected.as_str(),
            "CATALOG_SHALLOW_UPSERT_ASSIGN mismatch for existing={existing:?}"
        );
    }

    // 2. PRESENCE_UPSERT_ASSIGN across all (existing: shallow|full) x (incoming: NULL|shallow|full)
    for (i, &existing) in strict_states.iter().enumerate() {
        for (j, incoming) in nullable_states.iter().enumerate() {
            let sid = format!("pres-{i}-{j}");
            conn.execute(
                "INSERT INTO session_presences(source, session_id, location, discovery_state) \
                 VALUES('claude', ?1, 'local', ?2)",
                params![sid, existing],
            )
            .unwrap();
            let sql = format!(
                "INSERT INTO session_presences(source, session_id, location, discovery_state) \
                 VALUES('claude', ?1, 'local', COALESCE(?2, 'shallow')) \
                 ON CONFLICT(source, session_id, location) DO UPDATE SET {PRESENCE_UPSERT_ASSIGN}"
            );
            conn.execute(&sql, params![sid, incoming]).unwrap();
            let got: String = conn
                .query_row(
                    "SELECT discovery_state FROM session_presences \
                     WHERE source='claude' AND session_id=?1 AND location='local'",
                    [&sid],
                    |r| r.get(0),
                )
                .unwrap();
            let cur = PersistedDiscoveryState::parse_strict(existing).unwrap();
            let inc = incoming
                .and_then(PersistedDiscoveryState::parse_strict)
                .unwrap_or(PersistedDiscoveryState::Shallow);
            assert_eq!(
                got,
                merge_sticky(cur, inc).as_str(),
                "PRESENCE_UPSERT_ASSIGN mismatch for ({existing}, {incoming:?})"
            );
        }
    }

    // 3. OBSERVATION_UPSERT_ASSIGN across all (existing: shallow|full) x (incoming: shallow|full)
    for (i, &existing) in strict_states.iter().enumerate() {
        for (j, &incoming) in strict_states.iter().enumerate() {
            let sid = format!("obs-{i}-{j}");
            conn.execute(
                "INSERT INTO session_observations(source, session_id, location, connector_id, connector_instance, discovery_state, access_state, updated_ms) \
                 VALUES('claude', ?1, 'remote', 'c1', 'inst', ?2, 'available', 1)",
                params![sid, existing],
            )
            .unwrap();
            let sql = format!(
                "INSERT INTO session_observations(source, session_id, location, connector_id, connector_instance, discovery_state, access_state, updated_ms) \
                 VALUES('claude', ?1, 'remote', 'c1', 'inst', ?2, 'available', 2) \
                 ON CONFLICT(source, session_id, location, connector_id, connector_instance) \
                 DO UPDATE SET {OBSERVATION_UPSERT_ASSIGN}"
            );
            conn.execute(&sql, params![sid, incoming]).unwrap();
            let got: String = conn
                .query_row(
                    "SELECT discovery_state FROM session_observations \
                     WHERE source='claude' AND session_id=?1 AND location='remote' AND connector_id='c1'",
                    [&sid],
                    |r| r.get(0),
                )
                .unwrap();
            let expected = merge_sticky(
                PersistedDiscoveryState::parse_strict(existing).unwrap(),
                PersistedDiscoveryState::parse_strict(incoming).unwrap(),
            );
            assert_eq!(
                got,
                expected.as_str(),
                "OBSERVATION_UPSERT_ASSIGN mismatch for ({existing}, {incoming})"
            );
        }
    }

    // 4. MIGRATE_CATALOG_MERGE_ASSIGN across all (target: NULL|shallow|full) x (source_row: NULL|shallow|full)
    for (i, target_state) in nullable_states.iter().enumerate() {
        for (j, old_state) in nullable_states.iter().enumerate() {
            let old_id = format!("mig-old-{i}-{j}");
            let new_id = format!("mig-new-{i}-{j}");
            conn.execute(
                "INSERT INTO sessions(source, session_id, discovery_state) VALUES('antigravity', ?1, ?2)",
                params![old_id, old_state],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO sessions(source, session_id, discovery_state) VALUES('antigravity', ?1, ?2)",
                params![new_id, target_state],
            )
            .unwrap();
            let sql = format!(
                "UPDATE sessions SET {MIGRATE_CATALOG_MERGE_ASSIGN} \
                 WHERE source=?1 AND session_id=?3"
            );
            conn.execute(&sql, params!["antigravity", old_id, new_id])
                .unwrap();
            let got: Option<String> = conn
                .query_row(
                    "SELECT discovery_state FROM sessions WHERE source='antigravity' AND session_id=?1",
                    [&new_id],
                    |r| r.get(0),
                )
                .unwrap();
            let expected = merge_sticky(
                PersistedDiscoveryState::from_catalog_column(*target_state),
                PersistedDiscoveryState::from_catalog_column(*old_state),
            );
            assert_eq!(
                got.as_deref(),
                Some(expected.as_str()),
                "MIGRATE_CATALOG_MERGE_ASSIGN mismatch for target={target_state:?}, old={old_state:?}"
            );
        }
    }

    // 5. refresh_presence_projection across all (existing_presence, obs1_state, obs2_state)
    for (idx, &existing_pres) in [None, Some("shallow"), Some("full")].iter().enumerate() {
        for (j, &obs1) in strict_states.iter().enumerate() {
            for (k, &obs2) in strict_states.iter().enumerate() {
                let sid = format!("proj-{idx}-{j}-{k}");
                if let Some(pres) = existing_pres {
                    conn.execute(
                        "INSERT INTO session_presences(source, session_id, location, discovery_state) \
                         VALUES('claude', ?1, 'remote', ?2)",
                        params![sid, pres],
                    )
                    .unwrap();
                }
                conn.execute(
                    "INSERT INTO session_observations(source, session_id, location, connector_id, connector_instance, discovery_state, access_state, updated_ms) \
                     VALUES('claude', ?1, 'remote', 'a', '1', ?2, 'available', 1)",
                    params![sid, obs1],
                )
                .unwrap();
                conn.execute(
                    "INSERT INTO session_observations(source, session_id, location, connector_id, connector_instance, discovery_state, access_state, updated_ms) \
                     VALUES('claude', ?1, 'remote', 'b', '1', ?2, 'available', 1)",
                    params![sid, obs2],
                )
                .unwrap();
                refresh_presence_projection(&conn, "claude", &sid, SessionLocation::Remote)
                    .unwrap();
                let got: String = conn
                    .query_row(
                        "SELECT discovery_state FROM session_presences \
                         WHERE source='claude' AND session_id=?1 AND location='remote'",
                        [&sid],
                        |r| r.get(0),
                    )
                    .unwrap();
                let expected = project_presence(
                    obs1 == "full" || obs2 == "full",
                    existing_pres == Some("full"),
                    PersistedDiscoveryState::parse_strict(obs1).unwrap(),
                );
                assert_eq!(
                    got,
                    expected.as_str(),
                    "refresh_presence_projection mismatch for ({existing_pres:?}, {obs1}, {obs2})"
                );
            }
        }
    }

    // 6. recompute_catalog_from_surviving across all 16 combinations of (remote_pres, remote_obs, local_pres, local_obs)
    for bits in 0u8..16 {
        let rp = (bits & 1) != 0;
        let ro = (bits & 2) != 0;
        let lp = (bits & 4) != 0;
        let lo = (bits & 8) != 0;
        let sid = format!("recomp-{bits}");
        conn.execute(
            "INSERT INTO sessions(source, session_id, discovery_state) VALUES('claude', ?1, 'full')",
            [&sid],
        )
        .unwrap();
        if rp {
            conn.execute(
                "INSERT INTO session_presences(source, session_id, location, discovery_state) VALUES('claude', ?1, 'remote', 'full')",
                [&sid],
            )
            .unwrap();
        }
        if ro {
            conn.execute(
                "INSERT INTO session_observations(source, session_id, location, connector_id, connector_instance, discovery_state, access_state, updated_ms) \
                 VALUES('claude', ?1, 'remote', 'r1', '1', 'full', 'available', 1)",
                [&sid],
            )
            .unwrap();
        }
        if lp {
            conn.execute(
                "INSERT INTO session_presences(source, session_id, location, discovery_state) VALUES('claude', ?1, 'local', 'full')",
                [&sid],
            )
            .unwrap();
        }
        if lo {
            conn.execute(
                "INSERT INTO session_observations(source, session_id, location, connector_id, connector_instance, discovery_state, access_state, updated_ms) \
                 VALUES('claude', ?1, 'local', 'l1', '1', 'full', 'available', 1)",
                [&sid],
            )
            .unwrap();
        }
        recompute_catalog_from_surviving(&conn, "claude", &sid, false, true).unwrap();
        let got: String = conn
            .query_row(
                "SELECT discovery_state FROM sessions WHERE source='claude' AND session_id=?1",
                [&sid],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(
            got,
            project_catalog(false, rp, ro, lp, lo).as_str(),
            "recompute_catalog_from_surviving mismatch for bits={bits:04b}"
        );
    }
}

// ============================================================================
// 2. Bounded Concurrency Interleaving Model Checker (`forget_evidence` vs
//    concurrent remote intake AND concurrent local `hydrate(parent)`)
// ============================================================================
// Models: crates/ai-hist/src/forget.rs, crates/ai-hist/src/forget/recovery.rs
//
// Models both batch orders (`ParentFirst` and `ChildFirst`, since `forget` is a
// `BTreeSet<(source, session_id)>` where a catalog-less child can sort before
// its catalogued parent) AND concurrent `RemoteAttach(parent|child)` AND
// concurrent local `Hydrate(parent)` (neither of which holds `SyncRunLock`).
//
// Safety invariants checked at EVERY reachable state:
//   I1 (NoForeignEvidenceDestroyed):
//      (parent_has_remote => parent_remote_intact)
//      && (child_has_remote => child_remote_intact)
//   I2 (NoOrphanedChildWithFullParentCheckpoint):
//      (parent_checkpoint_full && !parent_has_remote) => child_local_evidence

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum ForgetProtocol {
    /// Buggy baseline (pre-Wave 1): trusts `plan()` with no revalidation under IMMEDIATE.
    BuggyNoRevalidation,
    /// Buggy partial fix: revalidates `target.key` only, ignoring `local_ancestors`.
    BuggyTargetOnlyRevalidation,
    /// Buggy Wave 1 intermediate: revalidates `local_ancestors`, but `forget_session`
    /// only invalidates `kept_parents` (not ancestors that are also in `forget`).
    /// Fails under ChildFirst (Batch 1 immediately orphans child under full parent
    /// checkpoint) AND under ParentFirst + LocalHydrate(parent).
    BuggyKeptParentsOnly,
    /// Buggy mutant: keeps atomic invalidation of `invalidated_ancestors`, but
    /// drops the `parent_has_remote` skip check on the child batch, allowing a
    /// child batch to delete local child evidence after its parent gained remote
    /// evidence.
    BuggyDropParentRemoteSkip,
    /// Hardened production implementation (`forget.rs` after Wave 3 fix):
    /// revalidates `target.key + local_ancestors` under `IMMEDIATE` AND atomically
    /// invalidates `invalidated_ancestors` (`kept_parents ∪ (vouching_ancestors ∩ forget)`).
    FixedTargetAndPlannedAncestors,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum BatchOrder {
    ParentFirst,
    ChildFirst,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum ForgetPc {
    NotStarted,
    Planned,
    FirstBatchDone,
    Done,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct StoreModelState {
    order: BatchOrder,
    forget_pc: ForgetPc,
    parent_has_remote: bool,
    child_has_remote: bool,
    parent_remote_intact: bool,
    child_remote_intact: bool,
    parent_checkpoint_full: bool,
    child_local_evidence: bool,
    /// Tracks whether a child batch deleted local child evidence while its
    /// planned parent already held remote evidence (must stay `false`).
    child_deleted_while_parent_remote: bool,
    /// Bound concurrent local hydrate triggers so the state space is finite and crisp.
    hydrates_remaining: u8,
}

impl StoreModelState {
    fn initial(order: BatchOrder) -> Self {
        Self {
            order,
            forget_pc: ForgetPc::NotStarted,
            parent_has_remote: false,
            child_has_remote: false,
            parent_remote_intact: true,
            child_remote_intact: true,
            parent_checkpoint_full: true,
            child_local_evidence: true,
            child_deleted_while_parent_remote: false,
            hydrates_remaining: 1,
        }
    }

    fn check_invariants(&self) -> Result<(), &'static str> {
        if self.parent_has_remote && !self.parent_remote_intact {
            return Err("I1 violated: parent remote evidence destroyed");
        }
        if self.child_has_remote && !self.child_remote_intact {
            return Err("I1 violated: child remote evidence destroyed");
        }
        if self.parent_checkpoint_full && !self.parent_has_remote && !self.child_local_evidence {
            return Err(
                "I2 violated: catalog-less child forgotten while parent keeps full local checkpoint",
            );
        }
        if self.child_deleted_while_parent_remote {
            return Err(
                "I3 violated: child batch deleted local evidence while planned ancestor held remote evidence",
            );
        }
        Ok(())
    }

    fn apply_forget_parent(mut self, protocol: ForgetProtocol) -> Self {
        let skip = match protocol {
            ForgetProtocol::BuggyNoRevalidation => false,
            ForgetProtocol::BuggyTargetOnlyRevalidation
            | ForgetProtocol::BuggyKeptParentsOnly
            | ForgetProtocol::BuggyDropParentRemoteSkip
            | ForgetProtocol::FixedTargetAndPlannedAncestors => self.parent_has_remote,
        };
        if !skip {
            self.parent_checkpoint_full = false;
            if self.parent_has_remote {
                self.parent_remote_intact = false;
            }
        }
        self
    }

    fn apply_forget_child(mut self, protocol: ForgetProtocol) -> Self {
        let skip = match protocol {
            ForgetProtocol::BuggyNoRevalidation => false,
            ForgetProtocol::BuggyTargetOnlyRevalidation
            | ForgetProtocol::BuggyDropParentRemoteSkip => self.child_has_remote,
            ForgetProtocol::BuggyKeptParentsOnly
            | ForgetProtocol::FixedTargetAndPlannedAncestors => {
                self.child_has_remote || self.parent_has_remote
            }
        };
        if !skip {
            if self.parent_has_remote {
                self.child_deleted_while_parent_remote = true;
            }
            self.child_local_evidence = false;
            if self.child_has_remote {
                self.child_remote_intact = false;
            }
            if matches!(
                protocol,
                ForgetProtocol::FixedTargetAndPlannedAncestors
                    | ForgetProtocol::BuggyDropParentRemoteSkip
            ) {
                // Atomic invalidation of `invalidated_ancestors` inside child's IMMEDIATE tx
                self.parent_checkpoint_full = false;
            }
        }
        self
    }

    fn successors(self, protocol: ForgetProtocol) -> Vec<(&'static str, Self)> {
        let mut next = Vec::new();

        // Actor 1: Concurrent remote intake (never takes SyncRunLock)
        if !self.parent_has_remote {
            let mut s = self;
            s.parent_has_remote = true;
            s.parent_remote_intact = true;
            next.push(("RemoteAttach(parent)", s));
        }
        if !self.child_has_remote {
            let mut s = self;
            s.child_has_remote = true;
            s.child_remote_intact = true;
            next.push(("RemoteAttach(child)", s));
        }

        // Actor 2: Concurrent local `hydrate(parent)` (never takes SyncRunLock):
        // re-hydrates parent + its catalog-less child and writes a fresh full checkpoint.
        if self.hydrates_remaining > 0 && !self.parent_checkpoint_full && !self.parent_has_remote {
            let mut s = self;
            s.hydrates_remaining -= 1;
            s.parent_checkpoint_full = true;
            s.child_local_evidence = true;
            next.push(("LocalHydrate(parent)", s));
        }

        // Actor 3: `forget_evidence` (plan -> Batch 1 -> Batch 2)
        match self.forget_pc {
            ForgetPc::NotStarted => {
                // `plan()` only selects {parent, child} when neither has remote evidence yet.
                if !self.parent_has_remote && !self.child_has_remote {
                    let mut s = self;
                    s.forget_pc = ForgetPc::Planned;
                    next.push(("ForgetPlan({parent, child})", s));
                }
            }
            ForgetPc::Planned => match self.order {
                BatchOrder::ParentFirst => {
                    let mut s = self.apply_forget_parent(protocol);
                    s.forget_pc = ForgetPc::FirstBatchDone;
                    next.push(("ForgetBatch1(parent)", s));
                }
                BatchOrder::ChildFirst => {
                    let mut s = self.apply_forget_child(protocol);
                    s.forget_pc = ForgetPc::FirstBatchDone;
                    next.push(("ForgetBatch1(child)", s));
                }
            },
            ForgetPc::FirstBatchDone => match self.order {
                BatchOrder::ParentFirst => {
                    let mut s = self.apply_forget_child(protocol);
                    s.forget_pc = ForgetPc::Done;
                    next.push(("ForgetBatch2(child)", s));
                }
                BatchOrder::ChildFirst => {
                    let mut s = self.apply_forget_parent(protocol);
                    s.forget_pc = ForgetPc::Done;
                    next.push(("ForgetBatch2(parent)", s));
                }
            },
            ForgetPc::Done => {}
        }

        next
    }
}

fn bfs_explore(
    protocol: ForgetProtocol,
    order: BatchOrder,
) -> Result<usize, (&'static str, Vec<&'static str>)> {
    let init = StoreModelState::initial(order);
    let mut visited = BTreeSet::new();
    let mut queue = VecDeque::new();
    visited.insert(init);
    queue.push_back((init, Vec::<&'static str>::new()));

    while let Some((state, trace)) = queue.pop_front() {
        if let Err(reason) = state.check_invariants() {
            return Err((reason, trace));
        }
        for (action, succ) in state.successors(protocol) {
            if visited.insert(succ) {
                let mut next_trace = trace.clone();
                next_trace.push(action);
                queue.push_back((succ, next_trace));
            }
        }
    }
    Ok(visited.len())
}

#[test]
fn bfs_forget_interleavings_fixed_preserves_all_invariants_in_both_orders() {
    for order in [BatchOrder::ParentFirst, BatchOrder::ChildFirst] {
        let states = bfs_explore(ForgetProtocol::FixedTargetAndPlannedAncestors, order)
            .unwrap_or_else(|(reason, trace)| {
                panic!(
                    "Fixed protocol violated invariant under {order:?}: {reason}; trace={trace:?}"
                )
            });
        assert!(
            states >= 20,
            "model must explore nontrivial interleavings under {order:?} (explored {states})"
        );
    }
}

#[test]
fn bfs_forget_interleavings_buggy_models_reproduce_concrete_toctou_counterexamples() {
    // 1. No revalidation violates I1 (remote evidence destroyed)
    let (reason1, trace1) =
        bfs_explore(ForgetProtocol::BuggyNoRevalidation, BatchOrder::ParentFirst)
            .expect_err("BuggyNoRevalidation MUST fail");
    assert!(
        reason1.contains("I1 violated"),
        "unexpected reason: {reason1}; trace={trace1:?}"
    );

    // 2. Target-only revalidation violates I3 (forgets child after parent gains remote evidence)
    let (reason2, trace2) = bfs_explore(
        ForgetProtocol::BuggyTargetOnlyRevalidation,
        BatchOrder::ParentFirst,
    )
    .expect_err("BuggyTargetOnlyRevalidation MUST fail");
    assert!(
        reason2.contains("I3 violated") && trace2.contains(&"RemoteAttach(parent)"),
        "unexpected reason: {reason2}; trace={trace2:?}"
    );

    // 3. Kept-parents-only invalidation (Wave 1 intermediate) fails under BOTH:
    //    (a) ParentFirst + LocalHydrate(parent) between Batch 1 and Batch 2
    //    (b) ChildFirst: immediately after Batch 1 forgets child while parent keeps full checkpoint
    let (reason3a, trace3a) = bfs_explore(
        ForgetProtocol::BuggyKeptParentsOnly,
        BatchOrder::ParentFirst,
    )
    .expect_err("BuggyKeptParentsOnly MUST fail under ParentFirst + LocalHydrate");
    assert!(
        reason3a.contains("I2 violated") && trace3a.contains(&"LocalHydrate(parent)"),
        "unexpected counterexample: {reason3a}; trace={trace3a:?}"
    );

    let (reason3b, trace3b) =
        bfs_explore(ForgetProtocol::BuggyKeptParentsOnly, BatchOrder::ChildFirst)
            .expect_err("BuggyKeptParentsOnly MUST fail under ChildFirst");
    assert!(
        reason3b.contains("I2 violated")
            && trace3b == vec!["ForgetPlan({parent, child})", "ForgetBatch1(child)"],
        "unexpected child-first counterexample: {reason3b}; trace={trace3b:?}"
    );

    // 4. Dropping the `parent_has_remote` skip guard on the child batch fails I3
    //    even when atomic ancestor checkpoint invalidation is kept.
    let (reason4, trace4) = bfs_explore(
        ForgetProtocol::BuggyDropParentRemoteSkip,
        BatchOrder::ChildFirst,
    )
    .expect_err("BuggyDropParentRemoteSkip MUST fail");
    assert!(
        reason4.contains("I3 violated") && trace4.contains(&"RemoteAttach(parent)"),
        "unexpected counterexample: {reason4}; trace={trace4:?}"
    );
}

// ============================================================================
// 3. Deterministic Seeded Chaos Simulation on Real SQLite `discovery_state`
//    and `observations` (multi-connector projections + catalog transitions)
// ============================================================================

struct XorShift64(u64);

impl XorShift64 {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
}

#[test]
fn chaos_seeded_multi_connector_discovery_and_catalog_invariants() {
    let dir = tempfile::tempdir().expect("tempdir");
    let conn = open_db(&dir.path().join("chaos.db")).expect("open_db");
    conn.execute(
        "INSERT INTO sessions(source, session_id, discovery_state) VALUES('claude', 'chaos-1', 'shallow')",
        [],
    )
    .unwrap();

    let local_a = ObservationKey {
        source: "claude".into(),
        session_id: "chaos-1".into(),
        location: SessionLocation::Local,
        connector_id: "claude".into(),
        connector_instance: "local-a".into(),
    };
    let local_b = ObservationKey {
        source: "claude".into(),
        session_id: "chaos-1".into(),
        location: SessionLocation::Local,
        connector_id: "claude".into(),
        connector_instance: "local-b".into(),
    };
    let remote_a = ObservationKey {
        source: "claude".into(),
        session_id: "chaos-1".into(),
        location: SessionLocation::Remote,
        connector_id: "cloud".into(),
        connector_instance: "acct-a".into(),
    };
    let remote_b = ObservationKey {
        source: "claude".into(),
        session_id: "chaos-1".into(),
        location: SessionLocation::Remote,
        connector_id: "cloud".into(),
        connector_instance: "acct-b".into(),
    };

    let keys = [&local_a, &local_b, &remote_a, &remote_b];
    let mut rng = XorShift64(0x9E37_79B9_7F4A_7C15);
    // Track per-key sticky-Full expectation since its last explicit demotion.
    let mut sticky_full = [false; 4];
    let mut observed_catalog_full = false;
    let mut observed_catalog_shallow_after_demote = false;

    for step in 0..200u64 {
        let op = rng.next() % 6;
        match op {
            0 | 1 => {
                // Upsert one of the 4 connectors; sticky Full holds until explicitly demoted.
                let idx = (rng.next() % 4) as usize;
                let key = keys[idx];
                let incoming_full = (rng.next() % 2) == 1;
                let state = if incoming_full { "full" } else { "shallow" };
                let locator = if key.location == SessionLocation::Local {
                    format!("/tmp/local-{}.jsonl", step % 2)
                } else {
                    format!("remote://s/{}", step % 2)
                };
                let obs = SessionObservation {
                    key: key.clone(),
                    raw_locator: Some(locator),
                    source_stamp: Some(format!("st-{}", step % 3)),
                    discovery_state: state.into(),
                    access_state: "available".into(),
                    updated_ms: 1_000 + step as i64,
                    first_prompt: None,
                    last_assistant_text: None,
                };
                observations::upsert(&conn, &obs).unwrap();
                if incoming_full {
                    sticky_full[idx] = true;
                }
                let persisted = observations::get(&conn, key).unwrap().unwrap();
                if sticky_full[idx] {
                    assert_eq!(
                        persisted.discovery_state, "full",
                        "step {step}: sticky Full regressed on {key:?}"
                    );
                }

                // Exact no-op upsert must NOT advance observation_versions.
                let rev_before = observations::revision(&conn, key).unwrap();
                observations::upsert(&conn, &obs).unwrap();
                let rev_after = observations::revision(&conn, key).unwrap();
                assert_eq!(
                    rev_before, rev_after,
                    "step {step}: no-op upsert unexpectedly bumped revision on {key:?}"
                );
            }
            2 => {
                // Atomic access_state toggle + stored value + idempotency check
                let idx = (rng.next() % 4) as usize;
                let key = keys[idx];
                if observations::get(&conn, key).unwrap().is_some() {
                    let target = AccessState::ALL[(rng.next() % 3) as usize].as_str();
                    let rev1 = observations::revision(&conn, key).unwrap();
                    let prev_access = observations::get(&conn, key).unwrap().unwrap().access_state;
                    observations::set_access(&conn, key, target).unwrap();
                    let stored_access =
                        observations::get(&conn, key).unwrap().unwrap().access_state;
                    assert_eq!(
                        stored_access, target,
                        "step {step}: set_access stored wrong state on {key:?}"
                    );
                    let rev2 = observations::revision(&conn, key).unwrap();
                    if prev_access == target {
                        assert_eq!(rev1, rev2, "step {step}: no-op set_access bumped revision");
                    } else {
                        assert_ne!(
                            rev1, rev2,
                            "step {step}: changed set_access did not bump revision"
                        );
                    }
                    // Repeat same target: guaranteed no-op
                    observations::set_access(&conn, key, target).unwrap();
                    assert_eq!(rev2, observations::revision(&conn, key).unwrap());
                }
            }
            3 => {
                // Promote local session catalog + presence to Full
                promote_local_session(&conn, "claude", "chaos-1").unwrap();
                observed_catalog_full = true;
                let cat: String = conn
                    .query_row(
                        "SELECT discovery_state FROM sessions WHERE source='claude' AND session_id='chaos-1'",
                        [],
                        |r| r.get(0),
                    )
                    .unwrap();
                assert_eq!(cat, "full");
            }
            4 => {
                // Relocate local file: demotes mismatched local presence/observations,
                // MUST preserve any full remote observation/presence in catalog!
                let moved =
                    demote_relocated_local(&conn, "claude", "chaos-1", "/tmp/relocated-new.jsonl")
                        .unwrap();
                if moved {
                    sticky_full[0] = false;
                    sticky_full[1] = false;
                    // Immediately verify catalog stayed `full` whenever any remote full view survives.
                    let any_remote_full: bool = conn
                        .query_row(
                            "SELECT EXISTS(SELECT 1 FROM session_observations WHERE source='claude' AND session_id='chaos-1' AND location='remote' AND discovery_state='full') \
                             OR EXISTS(SELECT 1 FROM session_presences WHERE source='claude' AND session_id='chaos-1' AND location='remote' AND discovery_state='full')",
                            [],
                            |r| r.get(0),
                        )
                        .unwrap();
                    if any_remote_full {
                        let cat_after: String = conn
                            .query_row(
                                "SELECT discovery_state FROM sessions WHERE source='claude' AND session_id='chaos-1'",
                                [],
                                |r| r.get(0),
                            )
                            .unwrap();
                        assert_eq!(
                            cat_after, "full",
                            "step {step}: local relocation demoted catalog despite surviving full remote state"
                        );
                    }
                }
            }
            _ => {
                // Recompute catalog from surviving presences/observations
                recompute_catalog_from_surviving(&conn, "claude", "chaos-1", false, true).unwrap();
                let cat: String = conn
                    .query_row(
                        "SELECT discovery_state FROM sessions WHERE source='claude' AND session_id='chaos-1'",
                        [],
                        |r| r.get(0),
                    )
                    .unwrap();
                if cat == "shallow" && observed_catalog_full {
                    observed_catalog_shallow_after_demote = true;
                }
            }
        }

        // Cross-table invariants after EVERY step:
        // 1. All stored discovery_state values are valid strict enum members.
        let cat: String = conn
            .query_row(
                "SELECT discovery_state FROM sessions WHERE source='claude' AND session_id='chaos-1'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(PersistedDiscoveryState::parse_strict(&cat).is_some());

        // 2. If any remote observation is Full, remote presence MUST be Full (projection invariant).
        let any_remote_obs_full: bool = conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM session_observations WHERE source='claude' AND session_id='chaos-1' AND location='remote' AND discovery_state='full')",
                [],
                |r| r.get(0),
            )
            .unwrap();
        if any_remote_obs_full {
            let remote_pres: String = conn
                .query_row(
                    "SELECT discovery_state FROM session_presences WHERE source='claude' AND session_id='chaos-1' AND location='remote'",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(
                remote_pres, "full",
                "step {step}: full remote observation must project full remote presence"
            );
        }

        // 3. Remote observations are NEVER demoted by local relocation.
        for &r_idx in &[2usize, 3usize] {
            if sticky_full[r_idx] {
                let remote_obs = observations::get(&conn, keys[r_idx]).unwrap().unwrap();
                assert_eq!(
                    remote_obs.discovery_state, "full",
                    "step {step}: remote observation {r_idx} lost sticky full state"
                );
            }
        }
    }

    // Explicit demote_session_to_shallow brings all three tables back to shallow.
    demote_session_to_shallow(&conn, "claude", "chaos-1").unwrap();
    let final_cat: String = conn
        .query_row(
            "SELECT discovery_state FROM sessions WHERE source='claude' AND session_id='chaos-1'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(final_cat, "shallow");
    let non_shallow_presences: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM session_presences \
             WHERE source='claude' AND session_id='chaos-1' AND discovery_state IS NOT 'shallow'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        non_shallow_presences, 0,
        "demote_session_to_shallow must leave zero non-shallow presences"
    );
    let non_shallow_observations: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM session_observations \
             WHERE source='claude' AND session_id='chaos-1' AND discovery_state IS NOT 'shallow'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        non_shallow_observations, 0,
        "demote_session_to_shallow must leave zero non-shallow observations"
    );
    assert!(
        observed_catalog_full,
        "chaos run must exercise catalog full promotion"
    );
    let _ = observed_catalog_shallow_after_demote;
}
