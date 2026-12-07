# Security policy

## Supported versions

aggbalancer is pre-1.0. Security fixes target the latest release on `master`
(currently the v0.1 line). Older commits and tagged snapshots are not
maintained.

v0 is not production-hardened. The architecture documents the intended safety
properties, but there has been no independent security review, no long-running
multi-host soak test, and no third-party penetration test. Treat it as
experimental software.

## Reporting a vulnerability

Please do **not** open a public issue for a security problem.

Use GitHub's private vulnerability reporting:

1. Open the repository's **Security** tab.
2. Choose **Report a vulnerability**.
3. Include the affected commit or release, a minimal reproduction, the impact
   you believe is possible, and any suggested fix.

If private reporting is unavailable, contact the maintainer through the GitHub
profile linked from the repository.

## What is in scope

- Authentication or authorization bypass in the daemon or CLI.
- A fencing failure that lets two writers accept writes for the same shard.
- Loss of an acknowledged event, or a recovery that diverges from a clean
  replay.
- Path traversal or escape from the `LocalStore` root.
- Server-side request forgery or credential leaks through ingest forwarding.
- Leaks of secrets, tokens or tenant data through logs, metrics or the object
  store layout.
- Denial of service that is not simply "send a lot of traffic" (unbounded
  memory, panic on malformed input, unbounded replay).

## Out of scope

- Missing hardening that is already documented as a v0 limitation.
- Vulnerabilities in third-party dependencies with no exploitable path in this
  code; report them upstream, but a note is welcome.
- Rate limiting, WAF behaviour, TLS configuration of a particular deployment.
- Social engineering or physical access.

## Disclosure

We aim to acknowledge a report within 7 days and to agree on a disclosure
timeline before publishing details. Please give us a reasonable window to ship a
fix; 90 days is the default upper bound.

There is no bug bounty.
