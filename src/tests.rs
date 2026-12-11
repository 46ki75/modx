use std::{cell::RefCell, collections::BTreeMap, future::ready, time::SystemTime};

use openidconnect::{
    AccessToken, HttpRequest, HttpResponse, PkceCodeVerifier, PrivateSigningKey,
    core::{CoreEdDsaPrivateSigningKey, CoreIdToken, CoreJwsSigningAlgorithm},
};
use serde_json::{Value, json};

use super::*;

const HOST_ID: &str = "550e8400-e29b-41d4-a716-446655440000";
const HOST_URN: &str = "urn:uuid:550e8400-e29b-41d4-a716-446655440000";

#[test]
fn accepts_stable_bare_and_urn_uuidv4_host_ids() -> Result<()> {
    assert_eq!(parse_host_id(HOST_ID)?.urn().to_string(), HOST_URN);
    assert_eq!(parse_host_id(HOST_URN)?.urn().to_string(), HOST_URN);
    for invalid in [
        "",
        "not-a-uuid",
        "550e8400-e29b-11d4-a716-446655440000",
        "550e8400-e29b-41d4-1716-446655440000",
    ] {
        assert!(parse_host_id(invalid).is_err());
    }
    Ok(())
}

#[test]
fn ignores_wrong_state_but_reports_denied_consent() -> Result<()> {
    let callback = Url::parse("http://127.0.0.1:12345/auth/callback")?;
    let state = CsrfToken::new("expected".into());
    let unrelated = callback.join("?state=wrong&error=access_denied")?;
    assert!(parse_callback(&unrelated, &callback, &state).is_none());
    let duplicated =
        callback.join("?state=expected&state=wrong&code=code&client_id=oaiapp_test")?;
    assert!(parse_callback(&duplicated, &callback, &state).is_none());

    let denied = callback.join("?state=expected&error=access_denied")?;
    let error = parse_callback(&denied, &callback, &state)
        .context("expected a matching callback")?
        .expect_err("consent was denied");
    assert_eq!(error.to_string(), "Authorization was declined or denied");
    Ok(())
}

#[tokio::test]
async fn registers_and_exchanges_with_the_issued_client_id() -> Result<()> {
    let result = complete_sign_in(false).await?;
    assert_eq!(result["client_id"], "oaiapp_test");
    assert_eq!(result["access_token"], "test-access-token");
    assert_eq!(result["refresh_token"], "test-refresh-token");
    assert_eq!(result["scope"], PLAN_SCOPE);
    assert!(result["id_token"].is_string());
    Ok(())
}

#[tokio::test]
async fn rejects_signed_id_token_with_wrong_nonce() {
    let error = complete_sign_in(true)
        .await
        .expect_err("a wrong nonce must prevent sign-in");
    assert_eq!(error.to_string(), "ID token validation failed");
}

async fn complete_sign_in(wrong_nonce: bool) -> Result<Value> {
    // Fixed, public test key; never used for live OAuth.
    let key = CoreEdDsaPrivateSigningKey::from_ed25519_pem(
        "-----BEGIN PRIVATE KEY-----\nMC4CAQAwBQYDK2VwBCIEIAABAgMEBQYHCAkKCwwNDg8QERITFBUWFxgZGhscHR4f\n-----END PRIVATE KEY-----\n",
        None,
    )
    .map_err(|error| anyhow!(error))?;
    let host_id = parse_host_id(HOST_URN)?;
    let authorization = RefCell::new(BTreeMap::<String, String>::new());
    let mock_response = |request: HttpRequest| -> io::Result<HttpResponse> {
        assert_eq!(request.uri().host(), Some("auth.openai.com"));
        let body = match request.uri().path() {
            "/.well-known/openid-configuration" => json!({
                "issuer": ISSUER,
                "authorization_endpoint": format!("{ISSUER}/authorize"),
                "token_endpoint": format!("{ISSUER}/token"),
                "jwks_uri": format!("{ISSUER}/jwks"),
                "response_types_supported": ["code"],
                "subject_types_supported": ["public"],
                "id_token_signing_alg_values_supported": ["EdDSA"]
            }),
            "/jwks" => json!({"keys": [key.as_verification_key()]}),
            "/token" => {
                let form: BTreeMap<_, _> = url::form_urlencoded::parse(request.body()).collect();
                let authorization = authorization.borrow();
                assert_eq!(form["client_id"], "oaiapp_test");
                assert_eq!(form["code"], "test-code");
                assert_eq!(form["grant_type"], "authorization_code");
                assert_eq!(form["redirect_uri"], authorization["redirect_uri"]);
                assert_eq!(form["resource"], RESOURCE);
                assert!(!form.contains_key("client_secret"));
                let verifier = PkceCodeVerifier::new(form["code_verifier"].to_string());
                assert_eq!(
                    PkceCodeChallenge::from_code_verifier_sha256(&verifier).as_str(),
                    authorization["code_challenge"]
                );
                let now = SystemTime::UNIX_EPOCH
                    .elapsed()
                    .map_err(io::Error::other)?
                    .as_secs();
                let claims = serde_json::from_value(json!({
                    "iss": ISSUER,
                    "aud": "oaiapp_test",
                    "sub": "test-subject",
                    "exp": now + 600,
                    "iat": now,
                    "nonce": if wrong_nonce { "wrong" } else { &authorization["nonce"] }
                }))?;
                let access = AccessToken::new("test-access-token".into());
                let id_token = CoreIdToken::new(
                    claims,
                    &key,
                    CoreJwsSigningAlgorithm::EdDsa,
                    Some(&access),
                    None,
                )
                .map_err(io::Error::other)?;
                json!({
                    "access_token": access.secret(),
                    "refresh_token": "test-refresh-token",
                    "id_token": id_token,
                    "token_type": "Bearer",
                    "expires_in": 3600,
                    "scope": PLAN_SCOPE
                })
            }
            path => panic!("unexpected test endpoint: {path}"),
        };
        openidconnect::http::Response::builder()
            .header("content-type", "application/json")
            .body(serde_json::to_vec(&body)?)
            .map_err(io::Error::other)
    };

    let http = |request| ready(mock_response(request));
    let credentials = sign_in(&http, host_id, async |url| {
        let query: BTreeMap<String, String> = url.query_pairs().into_owned().collect();
        assert_eq!(query["client_id"], REGISTRATION_CLIENT);
        assert_eq!(query["ext_agent_host_id"], HOST_URN);
        assert_eq!(query["agent_name_hint"], "modx");
        assert_eq!(query["resource"], RESOURCE);
        assert_eq!(query["response_type"], "code");
        assert_eq!(query["code_challenge_method"], "S256");
        assert_eq!(query["scope"].split_ascii_whitespace().count(), 6);
        for scope in [
            "openid",
            "profile",
            "email",
            "offline_access",
            "resource.invoke",
            PLAN_SCOPE,
        ] {
            assert!(query["scope"].split_ascii_whitespace().any(|s| s == scope));
        }
        let mut callback = Url::parse(&query["redirect_uri"])?;
        assert_eq!(callback.host_str(), Some("127.0.0.1"));
        assert!(callback.port().is_some());
        let browser = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(2))
            .build()?;
        let wrong_state = callback.join("?state=wrong&error=access_denied")?;
        assert_eq!(
            browser.get(wrong_state).send().await?.status(),
            StatusCode::BAD_REQUEST
        );
        callback.query_pairs_mut().extend_pairs([
            ("state", query["state"].as_str()),
            ("code", "test-code"),
            ("client_id", "oaiapp_test"),
        ]);
        assert_eq!(
            browser.head(callback.clone()).send().await?.status(),
            StatusCode::METHOD_NOT_ALLOWED
        );
        let response = browser.get(callback).send().await?;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
        assert!(response.text().await?.starts_with("Callback received."));
        *authorization.borrow_mut() = query;
        Ok(())
    })
    .await?;
    Ok(serde_json::to_value(credentials)?)
}
