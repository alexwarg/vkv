# Security Policy

## Supported Versions

`vkv` is experimental and has not reached 1.0. Security fixes are provided
for the latest release only. Upgrade to the latest version before reporting
a vulnerability.

| Version | Supported |
| --- | --- |
| Latest release | Yes |
| Older releases | No |

## Reporting a Vulnerability

Please report suspected vulnerabilities privately through
[GitHub Security Advisories](https://github.com/alexwarg/vkv/security/advisories/new).
Do not report security issues in public GitHub issues or discussions.

Include, if possible:

- The affected version, crate, and configuration
- The impact and conditions needed to trigger the issue
- Steps to reproduce or a proof of concept
- Any suggested mitigation

We’ll acknowledge reports as soon as reasonably possible, investigate them,
and coordinate on a fix and disclosure. Please allow maintainers time to
respond and prepare a fix before sharing vulnerability details publicly.

## Scope

Reports may include issues affecting `vkv` or its crates, such as:

- Authentication or encryption in node-to-node transport or the RESP listener
- Unauthorized access to data or operations
- Data corruption, loss, or exposure caused by a security flaw
- Denial of service caused by malicious network input or crafted data files

This policy does not cover vulnerabilities in third-party dependencies unless
they affect `vkv`.
