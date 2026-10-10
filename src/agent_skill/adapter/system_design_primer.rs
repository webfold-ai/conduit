//! Adapter for donnemartin/system-design-primer.
//!
//! The primer is a curated catalogue of large-scale system design
//! patterns. The TWN-side adaptation is a Rust enum of the canonical
//! patterns the autonoma team uses to refer to themselves.
//!
//! ## Why this is an enum, not a copy
//!
//! The upstream's value is the **index** — the patterns and the
//! references. The TWN side uses the **name** as a vocabulary: when an
//! agent says "I'll use the CQRS pattern," the team knows what that
//! means. The Rust enum is the vocabulary.
//!
//! The primer's full text (with code samples, diagrams, Anki
//! flashcards) stays in the upstream repo. The TWN agent references the
//! upstream URL via the `reference_url` field.

use serde::Serialize;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub enum SystemDesignPattern {
    Cqrs,
    EventSourcing,
    Saga,
    Bff,
    ApiGateway,
    CircuitBreaker,
    Bulkhead,
    CacheAside,
    WriteThrough,
    WriteBehind,
    ReadThrough,
    MaterializedView,
    Sharding,
    ConsistentHashing,
    Replication,
    LeaderElection,
    Heartbeat,
    Watchdog,
    RateLimiting,
    LoadBalancing,
    ReverseProxy,
    MessageQueue,
    PubSub,
    EventBus,
    ServiceDiscovery,
    ConfigServer,
    DistributedTracing,
    StructuredLogging,
    Metrics,
    Alerting,
    CapacityPlanning,
    ChaosEngineering,
    BlueGreenDeployment,
    CanaryDeployment,
    RollingDeployment,
    FeatureFlags,
    Idempotency,
    OptimisticLocking,
    PessimisticLocking,
    TwoPhaseCommit,
    ThreePhaseCommit,
    Paxos,
    Raft,
    Crdt,
}

impl SystemDesignPattern {
    pub fn name(&self) -> &'static str {
        match self {
            Self::Cqrs => "CQRS",
            Self::EventSourcing => "Event Sourcing",
            Self::Saga => "Saga",
            Self::Bff => "Backend for Frontend",
            Self::ApiGateway => "API Gateway",
            Self::CircuitBreaker => "Circuit Breaker",
            Self::Bulkhead => "Bulkhead",
            Self::CacheAside => "Cache-Aside",
            Self::WriteThrough => "Write-Through",
            Self::WriteBehind => "Write-Behind",
            Self::ReadThrough => "Read-Through",
            Self::MaterializedView => "Materialized View",
            Self::Sharding => "Sharding",
            Self::ConsistentHashing => "Consistent Hashing",
            Self::Replication => "Replication",
            Self::LeaderElection => "Leader Election",
            Self::Heartbeat => "Heartbeat",
            Self::Watchdog => "Watchdog",
            Self::RateLimiting => "Rate Limiting",
            Self::LoadBalancing => "Load Balancing",
            Self::ReverseProxy => "Reverse Proxy",
            Self::MessageQueue => "Message Queue",
            Self::PubSub => "Pub/Sub",
            Self::EventBus => "Event Bus",
            Self::ServiceDiscovery => "Service Discovery",
            Self::ConfigServer => "Config Server",
            Self::DistributedTracing => "Distributed Tracing",
            Self::StructuredLogging => "Structured Logging",
            Self::Metrics => "Metrics",
            Self::Alerting => "Alerting",
            Self::CapacityPlanning => "Capacity Planning",
            Self::ChaosEngineering => "Chaos Engineering",
            Self::BlueGreenDeployment => "Blue-Green Deployment",
            Self::CanaryDeployment => "Canary Deployment",
            Self::RollingDeployment => "Rolling Deployment",
            Self::FeatureFlags => "Feature Flags",
            Self::Idempotency => "Idempotency",
            Self::OptimisticLocking => "Optimistic Locking",
            Self::PessimisticLocking => "Pessimistic Locking",
            Self::TwoPhaseCommit => "Two-Phase Commit",
            Self::ThreePhaseCommit => "Three-Phase Commit",
            Self::Paxos => "Paxos",
            Self::Raft => "Raft",
            Self::Crdt => "CRDT",
        }
    }

    pub fn ref_url(&self) -> &'static str {
        // The primer's URL is the canonical anchor for each pattern.
        // The upstream's TOC continues to evolve; the brief finger here
        // is enough to be a vocabulary anchor.
        match self {
            Self::Cqrs => "https://github.com/donnemartin/system-design-primer#cqrs",
            Self::EventSourcing => {
                "https://github.com/donnemartin/system-design-primer#event-sourcing"
            }
            Self::Saga => "https://github.com/donnemartin/system-design-primer#saga",
            Self::Bff => {
                "https://github.com/donnemartin/system-design-primer#backends-for-frontends"
            }
            Self::ApiGateway => "https://github.com/donnemartin/system-design-primer#api-gateway",
            Self::CircuitBreaker => {
                "https://github.com/donnemartin/system-design-primer#circuit-breaker"
            }
            Self::Bulkhead => "https://github.com/donnemartin/system-design-primer#bulkhead",
            Self::CacheAside => "https://github.com/donnemartin/system-design-primer#cache-aside",
            Self::WriteThrough => {
                "https://github.com/donnemartin/system-design-primer#write-through"
            }
            Self::WriteBehind => "https://github.com/donnemartin/system-design-primer#write-behind",
            Self::ReadThrough => "https://github.com/donnemartin/system-design-primer#read-through",
            Self::MaterializedView => {
                "https://github.com/donnemartin/system-design-primer#materialized-view"
            }
            Self::Sharding => "https://github.com/donnemartin/system-design-primer#sharding",
            Self::ConsistentHashing => {
                "https://github.com/donnemartin/system-design-primer#consistent-hashing"
            }
            Self::Replication => "https://github.com/donnemartin/system-design-primer#replication",
            Self::LeaderElection => {
                "https://github.com/donnemartin/system-design-primer#leader-election"
            }
            Self::Heartbeat => "https://github.com/donnemartin/system-design-primer#heartbeat",
            Self::Watchdog => "https://github.com/donnemartin/system-design-primer#watchdog",
            Self::RateLimiting => {
                "https://github.com/donnemartin/system-design-primer#rate-limiting"
            }
            Self::LoadBalancing => {
                "https://github.com/donnemartin/system-design-primer#load-balancing"
            }
            Self::ReverseProxy => {
                "https://github.com/donnemartin/system-design-primer#reverse-proxy"
            }
            Self::MessageQueue => {
                "https://github.com/donnemartin/system-design-primer#message-queue"
            }
            Self::PubSub => "https://github.com/donnemartin/system-design-primer#pubsub",
            Self::EventBus => "https://github.com/donnemartin/system-design-primer#event-bus",
            Self::ServiceDiscovery => {
                "https://github.com/donnemartin/system-design-primer#service-discovery"
            }
            Self::ConfigServer => {
                "https://github.com/donnemartin/system-design-primer#configuration-server"
            }
            Self::DistributedTracing => {
                "https://github.com/donnemartin/system-design-primer#distributed-tracing"
            }
            Self::StructuredLogging => {
                "https://github.com/donnemartin/system-design-primer#structured-logging"
            }
            Self::Metrics => "https://github.com/donnemartin/system-design-primer#metrics",
            Self::Alerting => "https://github.com/donnemartin/system-design-primer#alerts",
            Self::CapacityPlanning => {
                "https://github.com/donnemartin/system-design-primer#capacity-planning"
            }
            Self::ChaosEngineering => {
                "https://github.com/donnemartin/system-design-primer#chaos-engineering"
            }
            Self::BlueGreenDeployment => {
                "https://github.com/donnemartin/system-design-primer#blue-green-deployment"
            }
            Self::CanaryDeployment => {
                "https://github.com/donnemartin/system-design-primer#canary-deploys"
            }
            Self::RollingDeployment => {
                "https://github.com/donnemartin/system-design-primer#rolling-deployment"
            }
            Self::FeatureFlags => {
                "https://github.com/donnemartin/system-design-primer#feature-flags"
            }
            Self::Idempotency => "https://github.com/donnemartin/system-design-primer#idempotency",
            Self::OptimisticLocking => {
                "https://github.com/donnemartin/system-design-primer#optimistic-locking"
            }
            Self::PessimisticLocking => {
                "https://github.com/donnemartin/system-design-primer#pessimistic-locking"
            }
            Self::TwoPhaseCommit => {
                "https://github.com/donnemartin/system-design-primer#two-phase-commit"
            }
            Self::ThreePhaseCommit => {
                "https://github.com/donnemartin/system-design-primer#three-phase-commit"
            }
            Self::Paxos => "https://github.com/donnemartin/system-design-primer#paxos",
            Self::Raft => "https://github.com/donnemartin/system-design-primer#raft",
            Self::Crdt => "https://github.com/donnemartin/system-design-primer#crt",
        }
    }

    /// The TWN-aligned attribution. Which autonoma agent owns this
    /// pattern's tuning surface.
    pub fn twn_owner(&self) -> &'static str {
        match self {
            Self::Cqrs
            | Self::EventSourcing
            | Self::Saga
            | Self::MaterializedView
            | Self::TwoPhaseCommit
            | Self::ThreePhaseCommit
            | Self::Paxos
            | Self::Raft
            | Self::Crdt => "storage/northfold",
            Self::Bff | Self::ApiGateway | Self::LoadBalancing | Self::ReverseProxy => {
                "edge/network-engineer"
            }
            Self::CircuitBreaker | Self::Bulkhead | Self::RateLimiting | Self::Idempotency => {
                "ops/network-reliability-engineer"
            }
            Self::CacheAside | Self::WriteThrough | Self::WriteBehind | Self::ReadThrough => {
                "infra/observability"
            }
            Self::Sharding
            | Self::ConsistentHashing
            | Self::Replication
            | Self::LeaderElection
            | Self::Heartbeat
            | Self::Watchdog => "infra/iac-engineer",
            Self::MessageQueue
            | Self::PubSub
            | Self::EventBus
            | Self::ServiceDiscovery
            | Self::ConfigServer => "integration/network-engineer",
            Self::DistributedTracing
            | Self::StructuredLogging
            | Self::Metrics
            | Self::Alerting
            | Self::CapacityPlanning => "ops/observability-engineer",
            Self::ChaosEngineering
            | Self::BlueGreenDeployment
            | Self::CanaryDeployment
            | Self::RollingDeployment
            | Self::FeatureFlags => "ops/ci-cd-engineer",
            Self::OptimisticLocking | Self::PessimisticLocking => "storage/northfold",
        }
    }
}

pub fn all_patterns() -> Vec<SystemDesignPattern> {
    vec![
        SystemDesignPattern::Cqrs,
        SystemDesignPattern::EventSourcing,
        SystemDesignPattern::Saga,
        SystemDesignPattern::Bff,
        SystemDesignPattern::ApiGateway,
        SystemDesignPattern::CircuitBreaker,
        SystemDesignPattern::Bulkhead,
        SystemDesignPattern::CacheAside,
        SystemDesignPattern::WriteThrough,
        SystemDesignPattern::WriteBehind,
        SystemDesignPattern::ReadThrough,
        SystemDesignPattern::MaterializedView,
        SystemDesignPattern::Sharding,
        SystemDesignPattern::ConsistentHashing,
        SystemDesignPattern::Replication,
        SystemDesignPattern::LeaderElection,
        SystemDesignPattern::Heartbeat,
        SystemDesignPattern::Watchdog,
        SystemDesignPattern::RateLimiting,
        SystemDesignPattern::LoadBalancing,
        SystemDesignPattern::ReverseProxy,
        SystemDesignPattern::MessageQueue,
        SystemDesignPattern::PubSub,
        SystemDesignPattern::EventBus,
        SystemDesignPattern::ServiceDiscovery,
        SystemDesignPattern::ConfigServer,
        SystemDesignPattern::DistributedTracing,
        SystemDesignPattern::StructuredLogging,
        SystemDesignPattern::Metrics,
        SystemDesignPattern::Alerting,
        SystemDesignPattern::CapacityPlanning,
        SystemDesignPattern::ChaosEngineering,
        SystemDesignPattern::BlueGreenDeployment,
        SystemDesignPattern::CanaryDeployment,
        SystemDesignPattern::RollingDeployment,
        SystemDesignPattern::FeatureFlags,
        SystemDesignPattern::Idempotency,
        SystemDesignPattern::OptimisticLocking,
        SystemDesignPattern::PessimisticLocking,
        SystemDesignPattern::TwoPhaseCommit,
        SystemDesignPattern::ThreePhaseCommit,
        SystemDesignPattern::Paxos,
        SystemDesignPattern::Raft,
        SystemDesignPattern::Crdt,
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn all_patterns_have_name_and_url() {
        for p in all_patterns() {
            assert!(!p.name().is_empty());
            assert!(p.ref_url().starts_with("https://"));
        }
    }
}
