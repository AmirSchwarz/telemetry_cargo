use super::AdminError;
use argon2::{
    password_hash::{
        Error as PasswordError, PasswordHash, PasswordHasher, PasswordVerifier, SaltString,
    },
    Argon2, Params,
};
use ring::{digest as hash, hmac, rand};
use rusqlite::{params, Connection, Transaction};

const SECRET_BYTES: usize = 32;
const SESSION_CSRF_CONTEXT: &[u8] = b"telemetry/admin/session/csrf/v1";
pub(super) const LOGIN_CSRF_CONTEXT: &[u8] = b"telemetry/admin/login/csrf/v1";

pub(super) type Secret = [u8; SECRET_BYTES];

/// An authenticated admin session. Only the derived CSRF key and the hash
/// identifying the server-side session are retained.
pub struct Session {
    pub(super) token_hash: Secret,
    csrf_key: hmac::Key,
}

impl Session {
    pub(super) fn new(token_hash: Secret, token: &Secret) -> Self {
        Self {
            token_hash,
            csrf_key: hmac::Key::new(hmac::HMAC_SHA256, token),
        }
    }

    /// Recheck expiry and revocation during a transaction that performs an
    /// admin state change, after verifying the submitted CSRF token.
    pub fn valid_in(
        &self,
        connection: &Connection,
        now_unix_seconds: u64,
    ) -> Result<bool, AdminError> {
        connection
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM admin_sessions
                 WHERE token_hash = ?1 AND created_at <= ?2 AND expires_at > ?2)",
                params![self.token_hash, now_unix_seconds],
                |row| row.get(0),
            )
            .map_err(Into::into)
    }

    pub fn csrf_token(&self) -> String {
        token_for(&self.csrf_key, SESSION_CSRF_CONTEXT)
    }

    pub fn verify_csrf(&self, token: &str) -> bool {
        verify_csrf(&self.csrf_key, SESSION_CSRF_CONTEXT, token)
    }
}

/// Generate a 256-bit password and store its Argon2id PHC hash. The caller
/// commits before printing the one-time password to their local terminal.
pub fn bootstrap_generated(transaction: &Transaction<'_>) -> Result<String, AdminError> {
    let password = encode_hex(&generate_secret()?);
    bootstrap_password(transaction, &password)?;
    Ok(password)
}

/// Install a password read from a trusted local input. Existing accounts
/// cannot be overwritten by bootstrapping again.
pub fn bootstrap_password(transaction: &Transaction<'_>, password: &str) -> Result<(), AdminError> {
    if !valid_password_length(password) {
        return Err(AdminError::InvalidPassword);
    }
    let exists: bool = transaction.query_row(
        "SELECT EXISTS(SELECT 1 FROM admin_account WHERE id = 1)",
        [],
        |row| row.get(0),
    )?;
    if exists {
        return Err(AdminError::AlreadyBootstrapped);
    }
    let salt = generate_secret()?;
    let salt = SaltString::encode_b64(&salt[..16]).map_err(|_| AdminError::Credentials)?;
    let phc = Argon2::default()
        .hash_password(password.as_bytes(), &salt)
        .map_err(|_| AdminError::Credentials)?
        .to_string();
    let inserted = transaction.execute(
        "INSERT INTO admin_account VALUES (1, ?1) ON CONFLICT (id) DO NOTHING",
        [phc],
    )?;
    if inserted == 0 {
        return Err(AdminError::AlreadyBootstrapped);
    }
    Ok(())
}

pub(super) fn valid_password_length(password: &str) -> bool {
    (12..=1_024).contains(&password.len())
}

pub(super) fn verify_password(password: &str, phc: &str) -> Result<bool, AdminError> {
    let parsed = PasswordHash::new(phc).map_err(|_| AdminError::Credentials)?;
    if parsed.algorithm != argon2::ARGON2ID_IDENT || parsed.version != Some(19) {
        return Err(AdminError::Credentials);
    }
    let params = Params::try_from(&parsed).map_err(|_| AdminError::Credentials)?;
    if params.m_cost() > 64 * 1024 || params.t_cost() > 6 || params.p_cost() > 4 {
        return Err(AdminError::Credentials);
    }
    match Argon2::default().verify_password(password.as_bytes(), &parsed) {
        Ok(()) => Ok(true),
        Err(PasswordError::Password) => Ok(false),
        Err(_) => Err(AdminError::Credentials),
    }
}

pub(super) fn generate_secret() -> Result<Secret, AdminError> {
    let mut secret = [0; SECRET_BYTES];
    rand::SecureRandom::fill(&rand::SystemRandom::new(), &mut secret)
        .map_err(|_| AdminError::Credentials)?;
    Ok(secret)
}

pub(super) fn digest(secret: &Secret) -> Secret {
    hash::digest(&hash::SHA256, secret)
        .as_ref()
        .try_into()
        .expect("SHA256 output length")
}

pub(super) fn token_for(key: &hmac::Key, context: &[u8]) -> String {
    encode_hex(hmac::sign(key, context).as_ref())
}

pub(super) fn verify_csrf(key: &hmac::Key, context: &[u8], received: &str) -> bool {
    decode_hex(received).is_some_and(|tag| hmac::verify(key, context, &tag).is_ok())
}

pub(super) fn encode_hex(bytes: &[u8]) -> String {
    use std::fmt::Write;

    let mut hex = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        write!(hex, "{byte:02x}").expect("writing to a String cannot fail");
    }
    hex
}

pub(super) fn decode_hex(hex: &str) -> Option<Secret> {
    if hex.len() != SECRET_BYTES * 2 || !hex.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        return None;
    }
    let mut bytes = [0; SECRET_BYTES];
    for (index, byte) in bytes.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&hex[index * 2..index * 2 + 2], 16).ok()?;
    }
    Some(bytes)
}
