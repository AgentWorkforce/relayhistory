//! Public intake/read verification for explicit test snapshots.
use super::*;
use ai_hist::{
    ObservationKey, ProviderRoots, SessionLocation, SessionQuery, SessionRef, SessionStore,
    ShallowSession, Source, SourceEvidenceSubmission, SourceObservation, SourceObservationBatch,
    StoreOptions,
};

pub(crate) fn intake_and_read(
    snapshot: &ai_hist::NormalizedSourceEvidence,
    home: &Path,
    session: &str,
) -> anyhow::Result<ai_hist::SessionEvidence> {
    let mut options = StoreOptions::default().db_path(home.join("history.db"));
    options.home = Some(home.into());
    options.roots = Some(ProviderRoots::from_home(home.into(), home.join("empty.db")));
    let store = SessionStore::open(options)?;
    let key = ObservationKey {
        source: "claude".into(),
        session_id: session.into(),
        location: SessionLocation::Remote,
        connector_id: CLAUDE_WEB_CONNECTOR.into(),
        connector_instance: "default".into(),
    };
    store.apply_source_observations(SourceObservationBatch::new(
        CLAUDE_WEB_CONNECTOR,
        "default",
        SessionLocation::Remote,
        vec![SourceObservation {
            session: ShallowSession {
                source: "claude".into(),
                session_id: session.into(),
                ..Default::default()
            },
            raw_locator: Some(session.into()),
        }],
    ))?;
    let revision = store
        .source_observation(&key)?
        .revision
        .ok_or_else(|| anyhow::anyhow!("source observation has no revision"))?;
    let copy = serde_json::from_value(serde_json::to_value(snapshot)?)?;
    let result = store.apply_source_evidence(SourceEvidenceSubmission::new(key, revision, copy))?;
    anyhow::ensure!(
        result.capability == "partial",
        "unexpected intake capability"
    );
    let mut query = SessionQuery::default();
    query.include_text = true;
    store
        .session(&SessionRef::id(Source::Claude, session), query)?
        .ok_or_else(|| anyhow::anyhow!("intake produced no public session"))
}
