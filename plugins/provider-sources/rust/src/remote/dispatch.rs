//! Connector dispatch: select exactly one adapter by id. Construction does
//! not read credentials or invoke a transport.
use std::path::{Path, PathBuf};

use ai_hist::SessionLocation;
use anyhow::Result;
use rusqlite::Connection;

use crate::discover::{Candidate, DiscoveryEnv, ScanEnv, ShallowSession, ShallowSessionProvider};

use super::claude_web::{claude_api_base_url, ClaudeWebProvider, UreqClaudeTransport};
use super::cursor_cloud::cursor_provider;
use super::devin_auth::{devin_auth_explicit, devin_provider};
use super::{
    claude_credentials_path, CodexCloudProvider, ExecCodexCli, RemoteCredential,
    RemoteSessionEvidence, CLAUDE_WEB_CONNECTOR, CODEX_CLOUD_CONNECTOR, CURSOR_CLOUD_CONNECTOR,
    DEVIN_CLOUD_CONNECTOR,
};

fn validate_selection(connector: &str, instance: &str, limit: Option<usize>) -> Result<()> {
    anyhow::ensure!(
        limit.is_none_or(|n| n <= 10_000),
        "INVALID_ARGUMENT: source limit exceeds 10000"
    );
    anyhow::ensure!(
        !instance.trim().is_empty() && instance.len() <= 512,
        "INVALID_ARGUMENT: invalid connector instance"
    );
    anyhow::ensure!(
        [
            CLAUDE_WEB_CONNECTOR,
            CODEX_CLOUD_CONNECTOR,
            DEVIN_CLOUD_CONNECTOR,
            CURSOR_CLOUD_CONNECTOR
        ]
        .contains(&connector),
        "INVALID_ARGUMENT: unknown provider source connector"
    );
    Ok(())
}

fn with_instance(
    inner: Box<dyn ShallowSessionProvider>,
    instance: &str,
) -> Box<dyn ShallowSessionProvider> {
    Box::new(InstanceProvider {
        inner,
        instance: instance.into(),
    })
}

/// Typed Claude adapter so a host can retain the projection from the same
/// enumeration instead of issuing a second provider scan. Construction has no I/O.
pub fn claude_web_provider(
    home: &Path,
    limit: Option<usize>,
    app_data: &[PathBuf],
) -> Result<ClaudeWebProvider> {
    validate_selection(CLAUDE_WEB_CONNECTOR, "default", limit)?;
    Ok(ClaudeWebProvider::new(
        claude_credentials_path(home),
        claude_api_base_url(),
        UreqClaudeTransport,
        limit,
    )
    .with_app_data(app_data.to_vec()))
}

/// Select exactly one adapter. Construction does not read credentials or invoke a transport.
pub fn provider(
    home: &Path,
    connector: &str,
    instance: &str,
    limit: Option<usize>,
) -> Result<Box<dyn ShallowSessionProvider>> {
    provider_with_claude_app_data(home, connector, instance, limit, &[])
}

/// Include explicitly shared Claude Desktop content roots while keeping
/// provider credential lookup in `home` (which may be temporary).
pub fn provider_with_claude_app_data(
    home: &Path,
    connector: &str,
    instance: &str,
    limit: Option<usize>,
    app_data: &[PathBuf],
) -> Result<Box<dyn ShallowSessionProvider>> {
    validate_selection(connector, instance, limit)?;
    let inner: Box<dyn ShallowSessionProvider> = match connector {
        CLAUDE_WEB_CONNECTOR => Box::new(
            ClaudeWebProvider::new(
                claude_credentials_path(home),
                claude_api_base_url(),
                UreqClaudeTransport,
                limit,
            )
            .with_app_data(app_data.to_vec()),
        ),
        CODEX_CLOUD_CONNECTOR => Box::new(CodexCloudProvider::new(ExecCodexCli, limit)),
        DEVIN_CLOUD_CONNECTOR => Box::new(devin_provider(home, limit)),
        CURSOR_CLOUD_CONNECTOR => Box::new(cursor_provider(home, limit)),
        _ => anyhow::bail!("INVALID_ARGUMENT: unknown provider source connector"),
    };
    Ok(with_instance(inner, instance))
}

/// Construct a Devin Cloud provider with host-resolved credentials. This
/// validates the input without reading CLI files, environment, or the network.
/// Other connectors do not accept a host credential.
pub fn provider_with(
    connector: &str,
    instance: &str,
    limit: Option<usize>,
    credential: &RemoteCredential,
) -> Result<Box<dyn ShallowSessionProvider>> {
    validate_selection(connector, instance, limit)?;
    anyhow::ensure!(
        connector == DEVIN_CLOUD_CONNECTOR,
        "INVALID_ARGUMENT: source connector does not accept an explicit credential"
    );
    let auth = devin_auth_explicit(
        &credential.bearer,
        &credential.org_id,
        credential.base_url.as_deref(),
    )?;
    Ok(with_instance(
        Box::new(super::devin_cloud::DevinCloudProvider::new_explicit(
            auth, limit,
        )),
        instance,
    ))
}
struct InstanceProvider {
    inner: Box<dyn ShallowSessionProvider>,
    instance: String,
}
impl ShallowSessionProvider for InstanceProvider {
    fn connector_id(&self) -> &str {
        self.inner.connector_id()
    }
    fn connector_instance(&self) -> &str {
        &self.instance
    }
    fn source(&self) -> &'static str {
        self.inner.source()
    }
    /// Instance wrapping does not change what the wrapped connector covers.
    fn evidence_kinds(&self) -> &'static [ai_hist::EvidenceKind] {
        self.inner.evidence_kinds()
    }
    fn location(&self) -> SessionLocation {
        self.inner.location()
    }
    fn check_available(&self, home: &Path) -> Result<()> {
        self.inner.check_available(home)
    }
    fn acquire(
        &self,
        home: &Path,
        observation: &ai_hist::observations::SessionObservation,
    ) -> Result<RemoteSessionEvidence> {
        self.inner.acquire(home, observation)
    }
    fn enumerate(&self, env: &DiscoveryEnv<'_>, limit: Option<usize>) -> Result<Vec<Candidate>> {
        self.inner.enumerate(env, limit)
    }
    fn read_shallow(
        &self,
        env: &ScanEnv<'_>,
        conn: Option<&Connection>,
        candidate: &Candidate,
    ) -> Result<Option<ShallowSession>> {
        self.inner.read_shallow(env, conn, candidate)
    }
}
