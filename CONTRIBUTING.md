# Contributing to Taiyi

Thanks for your interest in improving Taiyi. Bug reports, documentation fixes, tests, and focused pull requests are welcome.

## Prerequisites

- JDK 21
- The Gradle Wrapper in this repository (`./gradlew` or `.\gradlew.bat`)
- Docker Desktop (or Docker Engine with Compose) for Docker, cluster, and E2E work
- Optional: GraalVM Community 25.6.x with a native toolchain for Native Image builds (see [Native Image documentation](docs/en/native-image.md))

## Build and Test

Run the unit/integration suite (E2E tests are excluded by default):

```powershell
.\gradlew.bat test --console=plain
```

```bash
./gradlew test --console=plain
```

Build the runnable fat jar:

```powershell
.\gradlew.bat shadowJar --console=plain
```

Run specific tests:

```powershell
.\gradlew.bat test --tests "com.wind.taiyi.verticles.ruleengine.RuleEnginePipelineTest" --console=plain
```

E2E tests require external services and are tagged separately:

```bash
./gradlew e2eTest --console=plain
./gradlew clusterE2eTest --console=plain
```

See the [operations documentation](docs/en/operations.md) for the E2E setup and test commands.

## Coding Guidelines

- Target JDK 21 and Kotlin idioms used by the surrounding module.
- Prefer `data class` for pure data, `object` for singletons, `runCatching` for recoverable failures, and `use` for closeable resources.
- Do not use `!!` or `println` in production code; use structured logging and null-safe handling.
- Keep Verticle communication over the Vert.x EventBus. Do not introduce blocking calls on event-loop threads.
- Follow the existing architecture: Verticle isolation, Connector/Action interfaces, RuleEngine pipeline, and Ignite storage abstractions.
- Add or update tests for behavior changes. New tests should be deterministic and use the existing Arrange/Act/Assert structure.
- Keep changes focused. Do not reformat or refactor unrelated code in the same pull request.
- Update both `README.md` and `README.en.md`, or the relevant document under `docs/`, when user-facing behavior or configuration changes.

## Pull Request Process

1. Fork the repository and create a branch from `master` using a descriptive name such as `fix/session-expiry` or `feat/http-connector-timeout`.
2. Make the smallest useful change and run the relevant tests locally.
3. Keep secrets, certificates, private endpoints, and personal paths out of commits and logs.
4. Fill in the pull request template with the motivation, change summary, and verification evidence.
5. A maintainer will review the change; CI must pass before merging.

Use clear commit messages such as `fix: ...`, `feat: ...`, `test: ...`, or `docs: ...`.

## Security

Do not report security vulnerabilities in public issues. Follow the [security policy](SECURITY.md) and use GitHub private vulnerability reporting.

## License

By contributing, you agree that your contributions are licensed under the [Apache License 2.0](LICENSE).
