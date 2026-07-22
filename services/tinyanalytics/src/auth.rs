use jsonwebtoken::{decode, encode, DecodingKey, EncodingKey, Header, Validation};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug)]
pub(crate) struct AuthConfig {
    pub(crate) jwt_secret: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(crate) struct TokenClaims {
    pub(crate) access: String,
    pub(crate) subject: Option<String>,
    pub(crate) iat: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum AccessScope {
    Write,
}

impl AccessScope {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            AccessScope::Write => "write",
        }
    }
}

pub(crate) fn parse_access_scope(value: &str) -> Result<AccessScope, String> {
    match value {
        "write" => Ok(AccessScope::Write),
        _ => Err("invalid access scope; expected write".to_string()),
    }
}

pub(crate) fn create_token(
    config: &AuthConfig,
    access_scope: AccessScope,
    subject: Option<String>,
    issued_at_unix_seconds: u64,
) -> Result<String, String> {
    let claims = TokenClaims {
        access: access_scope.as_str().to_string(),
        subject,
        iat: issued_at_unix_seconds,
    };

    encode(
        &Header::default(),
        &claims,
        &EncodingKey::from_secret(config.jwt_secret.as_bytes()),
    )
    .map_err(|error| format!("failed to encode token: {error}"))
}

pub(crate) fn decode_token(config: &AuthConfig, token: &str) -> Result<TokenClaims, String> {
    let mut validation = Validation::default();
    validation.validate_exp = false;
    validation.required_spec_claims.clear();

    decode::<TokenClaims>(
        token,
        &DecodingKey::from_secret(config.jwt_secret.as_bytes()),
        &validation,
    )
    .map(|value| value.claims)
    .map_err(|error| format!("invalid token: {error}"))
}

pub(crate) fn authorize(claims: &TokenClaims, required_scope: AccessScope) -> Result<(), String> {
    let token_scope = parse_access_scope(&claims.access)?;
    (token_scope == required_scope)
        .then_some(())
        .ok_or_else(|| "token does not have write access".to_string())
}
