//! Devin v3 session message delivery. Sending needs `ManageOrgSessions` and
//! stays separate from metadata listing.

use std::path::Path;

use anyhow::{Context, Result};
use serde_json::json;

use super::devin_auth::{devin_auth, redact_explicit_error, DevinAuth};
use super::devin_cloud::{devin_session_hex, ensure_devin_status};
use super::devin_transport::DevinTransport;

/// Post one message into a remote Devin session. A suspended session resumes.
pub(super) fn send_devin_session_message_at(
    credentials_path: &Path,
    config_path: &Path,
    session_id: &str,
    message: &str,
    transport: &dyn DevinTransport,
) -> Result<()> {
    // Report malformed arguments before looking up a file or environment key.
    validate_send_args(session_id, message)?;
    let auth = devin_auth(credentials_path, config_path)?;
    send_devin_session_message(&auth, session_id, message, transport)
}

/// The same send with a host-resolved credential.
pub(super) fn send_devin_session_message(
    auth: &DevinAuth,
    session_id: &str,
    message: &str,
    transport: &dyn DevinTransport,
) -> Result<()> {
    send_devin_session_message_inner(auth, session_id, message, transport, false)
}

pub(super) fn send_devin_session_message_explicit(
    auth: &DevinAuth,
    session_id: &str,
    message: &str,
    transport: &dyn DevinTransport,
) -> Result<()> {
    send_devin_session_message_inner(auth, session_id, message, transport, true)
        .map_err(|error| redact_explicit_error(error, auth))
}

fn send_devin_session_message_inner(
    auth: &DevinAuth,
    session_id: &str,
    message: &str,
    transport: &dyn DevinTransport,
    explicit: bool,
) -> Result<()> {
    let hex = validate_send_args(session_id, message)?;
    let url = format!(
        "{}/v3/organizations/{}/sessions/devin-{hex}/messages",
        auth.base_url, auth.org_id,
    );
    let body = json!({ "message": message });
    let response = transport.post(&url, &auth.bearer, &body).map_err(|error| {
        if explicit {
            anyhow::anyhow!("CONNECTOR_FAILURE: Devin API request failed")
        } else {
            error
        }
    })?;
    ensure_devin_status(
        "Devin session message",
        "ManageOrgSessions",
        response.status,
        if explicit { "" } else { &response.body },
        &auth.bearer,
    )
}

/// Validate before auth. Returns the session's hex ID.
fn validate_send_args<'a>(session_id: &'a str, message: &str) -> Result<&'a str> {
    let hex = devin_session_hex(session_id)
        .context("INVALID_ARGUMENT: remote Devin session id is malformed")?;
    anyhow::ensure!(
        !message.trim().is_empty() && message.len() <= super::MAX_REMOTE_MESSAGE_BYTES,
        "INVALID_ARGUMENT: message must be non-empty and within {} bytes",
        super::MAX_REMOTE_MESSAGE_BYTES,
    );
    Ok(hex)
}
