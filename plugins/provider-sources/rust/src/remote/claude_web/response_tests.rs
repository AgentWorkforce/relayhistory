use super::*;

#[test]
fn successful_body_retains_its_exact_size_limit() {
    let maximum = "x".repeat(MAX_REMOTE_EVIDENCE_BYTES);
    let accepted =
        bounded_claude_response(200, ureq::Response::new(200, "OK", &maximum).unwrap()).unwrap();
    assert_eq!(accepted.body.len(), MAX_REMOTE_EVIDENCE_BYTES);
    let oversized = format!("{maximum}x");
    assert!(
        bounded_claude_response(200, ureq::Response::new(200, "OK", &oversized).unwrap()).is_err()
    );
}

#[test]
fn readable_non_denial_error_bodies_keep_existing_diagnostics_and_accounting() {
    for status in [302, 400, 404, 429, 500, 503] {
        let response = bounded_claude_response(
            status,
            ureq::Response::new(status, "Synthetic", "kept body").unwrap(),
        )
        .unwrap();
        assert_eq!(response.status, status);
        assert_eq!(response.body, "kept body");
    }
}

#[test]
fn authentication_and_permission_denial_do_not_depend_on_error_bodies() {
    for status in [401, 403] {
        let response = bounded_claude_response(
            status,
            ureq::Response::new(status, "Denied", "not evidence").unwrap(),
        )
        .unwrap();
        assert_eq!(response.status, status);
        assert!(response.body.is_empty());
    }
}
