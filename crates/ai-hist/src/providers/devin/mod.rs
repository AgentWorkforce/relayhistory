use super::{with_coverage, ProviderAdapter};
use crate::discover::DevinProvider;
use crate::hydrate;
use crate::ingest::{devin::sync_devin_db, output};
use crate::sources::catalog::*;

pub(crate) const LOCAL_SOURCE: LocalSource = LocalSource {
    id: "devin",
    discovery: Discovery::Provider(|| Box::new(DevinProvider::default())),
    hydration: Hydration::Parser(hydrate::ingest_selected_devin),
    // Devin locators are validated against the configured `sessions.db`
    // in `source_snapshot`, not against a transcript root.
    transcript_roots: |_| Vec::new(),
    // Devin records no parent/child session relationships.
    relationships: Relationships::NONE,
    resume: None,
    fixtures: Fixtures::Dir("devin"),
};

pub(crate) const METADATA: super::ProviderMetadata = super::ProviderMetadata {
    markers: true,
    message_ids: crate::MessageIdOrigin::Mixed,
    usage: None,
};
pub(crate) const ADAPTER: Option<ProviderAdapter> = Some(ProviderAdapter::with_parser(
    |ctx| {
        let root = &ctx.roots.devin;
        let pass = with_coverage(|c| sync_devin_db(ctx.conn, ctx.state, root, ctx.repairs, c))?;
        if pass.inserted > 0 {
            output::note(format_args!("  [devin] +{} rows", pass.inserted));
        }
        Ok(pass)
    },
    |roots| super::discovery_watch_roots(&LOCAL_SOURCE, roots),
));
