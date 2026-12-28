# Security Policy

## Supported Versions

Taiyi is under active development. Security fixes are applied to the latest release line and `master`.

| Version | Supported |
| --- | --- |
| 1.0.x / `master` | Yes |
| Older snapshots and forks | No |

## Reporting a Vulnerability

Please **do not** report security vulnerabilities in public GitHub issues, discussions, or pull requests.

Use GitHub's private vulnerability reporting in the **Security** tab of this repository ("Report a vulnerability"). If private reporting is unavailable, contact the maintainer at 573966@qq.com. Include:

- affected version or commit;
- deployment mode (standalone, `full`, `sharding`, Native Image, or JVM);
- a minimal reproduction or proof of concept;
- impact and any relevant configuration details;
- redacted logs if available.

Please do not include live credentials, private keys, customer data, or production endpoints in reports. Maintainers will acknowledge the report and coordinate disclosure after a fix is available.

## Security Notes for Deployments

- The files under `config/` are development examples. They contain plaintext listeners, test users, and placeholder secrets. Production and custom profiles require explicit TLS/mTLS material, real credentials, and `mqtt.checkAuthorization=true`; do not reuse development values in production.
- Replace default users, JWT secrets, CORS settings, ACL policy, and Ignite discovery settings before exposing the broker.
- Keep the management API, EventBus, Ignite discovery/communication ports, and the health listener on trusted networks. The default health listener is loopback-only.
- Review `api.connectorTestPolicy` before enabling connector connection tests in untrusted environments.
- Keep the JVM, Ignite, Vert.x, Apache Camel, and Calcite dependencies up to date. Dependabot is configured for Gradle and GitHub Actions updates.
- GraalVM Native Image executables have the documented runtime limitations (for example, SQL-condition rules are not supported). See the [Native Image documentation](docs/en/native-image.md) and the known limitations in the README.

## Disclosure

Please give maintainers a reasonable opportunity to investigate and release a fix before publicly disclosing the vulnerability. Credit will be given unless you prefer to remain anonymous.
