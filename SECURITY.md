# Security policy

## Report privately

[Report a vulnerability on GitHub](https://github.com/lczllx/lyqtRpc/security/advisories/new) while signed in. Include the affected tag or commit, transport and configuration, impact, and minimal steps to reproduce on an isolated system. Redact credentials, personal data and production payloads.

Keep sensitive details out of public issues, pull requests and CI logs. If the private form is unavailable, open a public issue asking only for a private contact route.

## Deployment scope

lyqtRpc does not provide built-in authentication or transport encryption. Restrict access to trusted peers, including the registry, gateway and metrics endpoints. Restrict local access to SHM resources and notification sockets.

Specify whether the issue also occurs on current `main`. There is no published maintenance window or backport schedule for older tags.
