# Security policy

## Supported versions

DataBridge is in early development. Security fixes are targeted at the current main branch; no stable release support or response-time guarantee is offered yet.

## Reporting vulnerabilities

Use [GitHub private vulnerability reporting](https://github.com/databridge-labs/databridge/security/advisories/new) if enabled. Otherwise contact a maintainer privately through a contact method listed on their GitHub profile. Do not publish exploit details, credentials or private data in public issues.

Include affected versions, reproduction steps using synthetic data, impact and suggested mitigation if available. Allow maintainers time to investigate and coordinate disclosure.

## Safe operation

Use least-privilege database credentials, verified TLS where supported, trusted configurations and plugins, and keep secrets and input data outside version control. Do not assume early development builds are production-ready.

Native Arrow capsule interfaces accept trusted exporters only; they are not a sandbox for arbitrary pointers or plugins. Treat configuration and plugins as trusted code inputs, validate schemas and ownership boundaries, and do not assume memory budgets are process-wide limits. Native sanitizer and packaging hardening remain planned.
