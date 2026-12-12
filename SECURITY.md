# Security policy

## Report a vulnerability privately

Use the **Security** tab and **Report a vulnerability** when available. If that option is unavailable, open a public issue asking for a private contact channel, without describing the flaw. Wait for a private channel before sharing details. Do not post sensitive attachments, credentials or reproduction steps in an issue or pull request.

Include the affected version or commit, operating system, execution route, expected behavior, observed impact and a minimal reproduction using synthetic data. Redact access tokens, host identities, catalog names and storage paths. Revoke any exposed credentials through their issuer.

## Scope and deployment

Report issues against the current development branch and identify affected releases when known. This preview has no guaranteed support window for earlier builds.

- Run the CLI and local services with a dedicated unprivileged identity. Treat plans, local file paths, extension code and remote endpoints as trusted inputs.
- Bind the preview Connect service to loopback. Keep test services separate from deployed systems. Use explicit storage allowlists and the narrowest catalog permissions.
- Verify uncertain writes with the [recovery guide](docs/iceberg-recovery.md). Preserve the original journal and operation identity until the result is known.
- Use disposable local data for tests. Avoid attaching provider credentials to CI, and run untrusted contributions on isolated GitHub-hosted runners. Review changes to workflows, dependencies and build scripts before running them.

See [operations](docs/operations.md) and the [Iceberg qualification plan](docs/iceberg-production-qualification.md) for current limits.
