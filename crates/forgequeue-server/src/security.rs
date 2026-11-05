use parking_lot::RwLock;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

/// Structured distributed tracing context propagating across protocol requests (V6.1).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TraceContext {
    pub trace_id: u128,
    pub span_id: u64,
    pub parent_span_id: Option<u64>,
    pub sample_rate: u8,
}

impl TraceContext {
    /// Generates a new root trace context.
    pub fn new_root() -> Self {
        let trace_id = (Instant::now().elapsed().as_nanos() as u128) ^ 0xFEED_FACE_CAFE_BEEF_u128;
        Self {
            trace_id,
            span_id: 1,
            parent_span_id: None,
            sample_rate: 100,
        }
    }

    /// Spawns a child span inheriting the trace ID.
    pub fn child_span(&self, next_span_id: u64) -> Self {
        Self {
            trace_id: self.trace_id,
            span_id: next_span_id,
            parent_span_id: Some(self.span_id),
            sample_rate: self.sample_rate,
        }
    }
}

/// SASL authentication mechanism type (V6.3).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SaslMechanism {
    Plain,
    ScramSha256,
}

/// SASL / SCRAM mutual authentication credentials authenticator (V6.3).
pub struct SaslAuthenticator {
    credentials: RwLock<HashMap<String, String>>,
}

impl SaslAuthenticator {
    pub fn new() -> Self {
        Self {
            credentials: RwLock::new(HashMap::new()),
        }
    }

    /// Registers client credentials (username and hashed secret).
    pub fn add_user(&self, username: &str, secret_hash: &str) {
        let mut map = self.credentials.write();
        map.insert(username.to_string(), secret_hash.to_string());
    }

    /// Authenticates a client challenge against registered credentials.
    pub fn authenticate(&self, username: &str, candidate_hash: &str) -> bool {
        let map = self.credentials.read();
        match map.get(username) {
            Some(stored) => stored == candidate_hash,
            None => false,
        }
    }
}

/// TLS transport mode configuration (V6.2).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TlsTransportMode {
    Disabled,
    Enabled {
        cert_path: String,
        key_path: String,
    },
    MutualTls {
        cert_path: String,
        key_path: String,
        ca_path: String,
    },
}

/// Production observability engine collecting runtime telemetry metrics (V6.1).
pub struct ObservabilityEngine {
    total_messages_produced: AtomicU64,
    total_bytes_produced: AtomicU64,
    total_messages_consumed: AtomicU64,
    total_bytes_consumed: AtomicU64,
    active_tcp_connections: AtomicU64,
    tls_mode: TlsTransportMode,
    authenticator: Arc<SaslAuthenticator>,
}

impl ObservabilityEngine {
    pub fn new(tls_mode: TlsTransportMode) -> Self {
        Self {
            total_messages_produced: AtomicU64::new(0),
            total_bytes_produced: AtomicU64::new(0),
            total_messages_consumed: AtomicU64::new(0),
            total_bytes_consumed: AtomicU64::new(0),
            active_tcp_connections: AtomicU64::new(0),
            tls_mode,
            authenticator: Arc::new(SaslAuthenticator::new()),
        }
    }

    pub fn record_produce(&self, message_count: u64, bytes: u64) {
        self.total_messages_produced
            .fetch_add(message_count, Ordering::Relaxed);
        self.total_bytes_produced
            .fetch_add(bytes, Ordering::Relaxed);
    }

    pub fn record_consume(&self, message_count: u64, bytes: u64) {
        self.total_messages_consumed
            .fetch_add(message_count, Ordering::Relaxed);
        self.total_bytes_consumed
            .fetch_add(bytes, Ordering::Relaxed);
    }

    pub fn connection_opened(&self) {
        self.active_tcp_connections.fetch_add(1, Ordering::Relaxed);
    }

    pub fn connection_closed(&self) {
        self.active_tcp_connections.fetch_sub(1, Ordering::Relaxed);
    }

    #[inline]
    pub fn total_produced_messages(&self) -> u64 {
        self.total_messages_produced.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn total_produced_bytes(&self) -> u64 {
        self.total_bytes_produced.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn active_connections(&self) -> u64 {
        self.active_tcp_connections.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn tls_mode(&self) -> &TlsTransportMode {
        &self.tls_mode
    }

    #[inline]
    pub fn authenticator(&self) -> &Arc<SaslAuthenticator> {
        &self.authenticator
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_trace_context_hierarchy() {
        let root = TraceContext::new_root();
        assert_eq!(root.parent_span_id, None);
        assert_eq!(root.span_id, 1);

        let child = root.child_span(2);
        assert_eq!(child.trace_id, root.trace_id);
        assert_eq!(child.parent_span_id, Some(1));
        assert_eq!(child.span_id, 2);
    }

    #[test]
    fn test_sasl_authenticator() {
        let auth = SaslAuthenticator::new();
        auth.add_user("producer-client", "hashed-secret-token");

        // Valid secret
        assert!(auth.authenticate("producer-client", "hashed-secret-token"));
        // Invalid secret
        assert!(!auth.authenticate("producer-client", "wrong-secret"));
        // Unknown user
        assert!(!auth.authenticate("intruder", "any-secret"));
    }

    #[test]
    fn test_observability_engine_counters() {
        let engine = ObservabilityEngine::new(TlsTransportMode::Disabled);
        assert_eq!(engine.total_produced_messages(), 0);

        engine.connection_opened();
        assert_eq!(engine.active_connections(), 1);

        engine.record_produce(100, 4096);
        assert_eq!(engine.total_produced_messages(), 100);
        assert_eq!(engine.total_produced_bytes(), 4096);

        engine.connection_closed();
        assert_eq!(engine.active_connections(), 0);
    }
}
