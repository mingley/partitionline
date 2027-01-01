//! SASL session state.

use super::BrokerConn;
use crate::error::Error;
use std::time::{Duration, Instant};

pub(super) fn session_expired() -> Error {
    Error::protocol(
        "broker SASL session lifetime expired; connection must be reauthenticated or closed",
    )
}

impl BrokerConn {
    /// Broker session lifetime in milliseconds, if negotiated via SaslAuthenticate v1+ (KIP-368).
    #[must_use]
    pub fn session_lifetime_ms(&self) -> Option<i64> {
        self.session_lifetime_ms
    }

    /// Instant when SASL authentication completed.
    #[must_use]
    pub fn authenticated_at(&self) -> Option<Instant> {
        self.authenticated_at
    }

    /// Absolute instant when the broker SASL session expires.
    #[must_use]
    pub fn session_expiry(&self) -> Option<Instant> {
        self.sasl_session_expires_at
    }

    /// Instant at which proactive reauthentication should start (85% of session lifetime).
    #[must_use]
    pub fn reauth_at(&self) -> Option<Instant> {
        self.reauth_at
    }

    /// Check if the session has expired at the given instant.
    #[must_use]
    pub fn is_session_expired_at(&self, now: Instant) -> bool {
        self.sasl_session_expires_at.is_some_and(|exp| now >= exp)
    }

    /// Check if the session has expired now.
    #[must_use]
    pub fn is_session_expired(&self) -> bool {
        self.is_session_expired_at(Instant::now())
    }

    /// Check if reauthentication is needed at the given instant (85% threshold reached).
    #[must_use]
    pub fn needs_reauth_at(&self, now: Instant) -> bool {
        self.reauth_at.is_some_and(|r| now >= r)
    }

    /// Check if reauthentication is needed now.
    #[must_use]
    pub fn needs_reauth(&self) -> bool {
        self.needs_reauth_at(Instant::now())
    }

    /// Number of in-flight application requests on this connection.
    #[must_use]
    pub fn in_flight(&self) -> usize {
        self.in_flight
    }

    /// Whether this connection can safely execute SASL reauthentication without interleaving with in-flight requests.
    #[must_use]
    pub fn can_reauthenticate(&self) -> bool {
        self.in_flight == 0 && !self.is_closed()
    }

    /// Record broker `session_lifetime_ms` at a specific instant.
    pub fn record_sasl_session_lifetime_at(&mut self, session_lifetime_ms: i64, now: Instant) {
        let Some(millis) = u64::try_from(session_lifetime_ms).ok().filter(|ms| *ms > 0) else {
            self.clear_sasl_session();
            return;
        };
        let reauth_after = Duration::from_millis(millis.saturating_mul(85) / 100);
        self.session_lifetime_ms = Some(session_lifetime_ms);
        self.authenticated_at = Some(now);
        self.sasl_session_expires_at = Some(now + Duration::from_millis(millis));
        self.reauth_at = Some(now + reauth_after);
    }

    /// Record broker `session_lifetime_ms` from a successful SaslAuthenticate.
    pub fn record_sasl_session_lifetime(&mut self, session_lifetime_ms: i64) {
        self.record_sasl_session_lifetime_at(session_lifetime_ms, Instant::now());
    }

    /// Clear SASL session lifetime state.
    pub fn clear_sasl_session(&mut self) {
        self.session_lifetime_ms = None;
        self.authenticated_at = None;
        self.sasl_session_expires_at = None;
        self.reauth_at = None;
    }

    /// Set negotiated SASL Handshake and Authenticate API versions.
    pub fn set_sasl_versions(&mut self, handshake: i16, authenticate: i16) {
        self.sasl_handshake_version = handshake;
        self.sasl_authenticate_version = authenticate;
    }

    /// Set negotiated SASL Authenticate API version.
    pub fn set_sasl_authenticate_version(&mut self, version: i16) {
        self.sasl_authenticate_version = version;
    }

    /// Negotiated SASL Handshake API version (-1 if unset).
    #[must_use]
    pub fn sasl_handshake_version(&self) -> i16 {
        self.sasl_handshake_version
    }

    /// Negotiated SASL Authenticate API version (-1 if unset).
    #[must_use]
    pub fn sasl_authenticate_version(&self) -> i16 {
        self.sasl_authenticate_version
    }
}
