//! Typed current mappings; never inferred from catalog URLs or titles.

/// A Desktop Chat mapping checked under the current authenticated organization.
/// Construction is private: this is display/selection metadata, not native-send
/// authority, and cannot turn on Receive, automatic activation or history upload.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ValidatedClaudeChat {
    session_id: String,
    organization_id: String,
}

impl ValidatedClaudeChat {
    /// The authenticated organization under which this mapping was checked.
    pub fn organization_id(&self) -> &str {
        &self.organization_id
    }

    /// The exact provider-confirmed CSE, with no model-provided identity input.
    pub fn session_id(&self) -> &str {
        &self.session_id
    }
}

pub(super) fn checked(session_id: &str, organization_id: &str) -> ValidatedClaudeChat {
    ValidatedClaudeChat {
        session_id: session_id.into(),
        organization_id: organization_id.into(),
    }
}
