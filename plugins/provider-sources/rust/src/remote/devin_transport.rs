//! Bounded HTTP transport for Devin organization API requests.

use std::io::Read;

use anyhow::Result;
use serde_json::Value;

use super::MAX_REMOTE_EVIDENCE_BYTES;

/// One HTTP response from an api.devin.ai endpoint.
pub struct DevinHttpResponse {
    pub status: u16,
    pub body: String,
}

/// The HTTP side of the Devin organization API, abstracted so mapping and
/// pagination are testable without a network.
pub trait DevinTransport: Send + Sync {
    fn get(&self, url: &str, bearer_token: &str) -> Result<DevinHttpResponse>;
    fn post(&self, url: &str, bearer_token: &str, body: &Value) -> Result<DevinHttpResponse>;
}

pub(super) struct UreqDevinTransport;

impl DevinTransport for UreqDevinTransport {
    fn get(&self, url: &str, bearer_token: &str) -> Result<DevinHttpResponse> {
        let request = devin_agent()
            .get(url)
            .timeout(std::time::Duration::from_secs(30))
            .set("Authorization", &format!("Bearer {bearer_token}"))
            .set("Content-Type", "application/json");
        match request.call() {
            Ok(response) => bounded_devin_response(response.status(), response),
            Err(ureq::Error::Status(status, response)) => bounded_devin_response(status, response),
            Err(error) => Err(anyhow::Error::from(error).context("api.devin.ai request")),
        }
    }

    fn post(&self, url: &str, bearer_token: &str, body: &Value) -> Result<DevinHttpResponse> {
        match devin_agent()
            .post(url)
            .timeout(std::time::Duration::from_secs(30))
            .set("Authorization", &format!("Bearer {bearer_token}"))
            .send_json(body)
        {
            Ok(response) => bounded_devin_response(response.status(), response),
            Err(ureq::Error::Status(status, response)) => bounded_devin_response(status, response),
            Err(error) => Err(anyhow::Error::from(error).context("api.devin.ai request")),
        }
    }
}

fn devin_agent() -> ureq::Agent {
    // Redirects are never followed: ureq would re-send the Authorization
    // header to the redirect target, so a redirecting endpoint could move
    // the stored credential to a host the https-or-loopback guard never
    // saw. A 3xx therefore surfaces as a failed request, not a hop.
    ureq::AgentBuilder::new().redirects(0).build()
}

fn bounded_devin_response(status: u16, response: ureq::Response) -> Result<DevinHttpResponse> {
    let mut bytes = Vec::new();
    response
        .into_reader()
        .take((MAX_REMOTE_EVIDENCE_BYTES + 1) as u64)
        .read_to_end(&mut bytes)?;
    anyhow::ensure!(
        bytes.len() <= MAX_REMOTE_EVIDENCE_BYTES,
        "Devin response exceeded the 16 MiB response-size limit"
    );
    Ok(DevinHttpResponse {
        status,
        body: String::from_utf8_lossy(&bytes).into_owned(),
    })
}
