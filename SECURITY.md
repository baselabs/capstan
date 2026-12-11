# Security policy

This page explains how to report a vulnerability in capstan and which versions receive fixes. It is
for anyone who finds a security problem in the library, its examples or its scripts.

## Supported versions

Security fixes are released for the latest minor version of the current major version. Upgrade to
it to receive them; [Upgrading to 2.0](documentation/how-to/upgrade-to-2-0.md) covers the move from
1.x.

## Report a vulnerability

Report privately through GitHub's private vulnerability reporting:
<https://github.com/baselabs/capstan/security/advisories/new>. Do not open a public issue,
discussion or pull request for a vulnerability.

Include the capstan version, the MySQL version, the configuration involved (without credentials)
and the steps to reproduce. A reproduction against a disposable MySQL server is the most useful
report.

The fix and its advisory are published together.

## Scope

In scope: anything that lets capstan deliver, skip or corrupt data without halting, put a row value,
statement text or password into an error, log line or telemetry event, or weaken the TLS or
authentication choices described in [Connect over TLS](documentation/how-to/connect-over-tls.md).

Dependency advisories that affect capstan's runtime dependencies are tracked on the
[compatibility page](documentation/topics/source/compatibility.md).
