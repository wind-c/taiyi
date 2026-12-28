# Changelog

All notable changes to Taiyi are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

### Added

- MQTT 3.1.1 and MQTT 5 TCP/WebSocket transport with TLS/mTLS, QoS 0/1/2, retained messages, Will, persistent sessions, session takeover, offline replay, and expiry maintenance.
- Ignite-backed standalone storage and clustered `full`/`sharding` distribution modes with storage quotas and WAL recovery.
- SQL and AviatorScript rule engine, Connector/Action support, REST management API, JWT authentication, ACLs, sensitive configuration masking, and Dashboard.
- Optional GraalVM Native Image build with tracing-agent metadata, standalone and two-node cluster smoke verification, and warmed/unwarmed performance results.
- Open-source repository structure: Apache-2.0 license, contributing guide, security policy, code of conduct, CI/CodeQL workflows, issue/PR templates, and Dependabot configuration.

### Changed

- Moved detailed configuration, deployment, API, rule-engine, Native Image, and operations documentation into `docs/`.
- Removed internal planning, review, handoff, and temporary development files from the public tree.
