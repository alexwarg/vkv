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

vkv's production use cases are the in-process API and the replication between
nodes (Raft and multi-master) over the Noise or TLS transport. The RESP
listener is experimental and meant for development; the HTTP endpoints are
meant for development and internal monitoring, on `127.0.0.1` or a trusted
network. See "Security" in the README for the assumptions behind each.

Reports may include issues affecting `vkv` or its crates, such as:

- Authentication or encryption in the node-to-node transport
- Authentication, limits or parsing in the RESP listener: though meant for
  development, it should hold up against clients that misbehave
- Unauthorized access to data or operations
- Data corruption, loss, or exposure caused by a security flaw
- Denial of service caused by malicious network input or crafted data files

Out of scope:

- Attacks that need a node's private key or certificate, or a compromised
  member or peer: Raft and multi-master trust authenticated nodes
- What their documented limits allow once the RESP listener or the HTTP
  endpoints are exposed to an untrusted network (no TLS, no ACLs, no idle
  timeouts, no timeout for HTTP requests)
- Vulnerabilities in third-party dependencies, unless they affect `vkv`
