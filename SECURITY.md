# Security policy

Report suspected vulnerabilities privately to the PayCloud security and
platform owners. Do not open a public issue containing credentials, customer
data, exploit details, or unpublished vulnerabilities.

## Dependency advisory policy

`cargo-deny` and `cargo-audit` are release gates. An advisory may be ignored
only when no fixed dependency release exists, the compatibility requirement is
documented, and the exception is mirrored in `deny.toml` and
`.cargo/audit.toml`.

The following temporary exception remains after the 2026-09-08 dependency refresh:

| Advisory | Dependency path | Reason and removal condition |
|---|---|---|
| RUSTSEC-2023-0071 | — | **Resolved (PA-711, 2026-11-27):** `rsa` 0.10.0 (patched) and `jsonwebtoken` 12.0.0 (rsa 0.10). No rsa 0.9 left in the graph; the `deny.toml` / `.cargo/audit.toml` exceptions are removed. Signature bytes are pinned by `crates/pc-snapbi/tests/rsa_jwt_upgrade_compat.rs`. |

The Lapin 4 and Tonic 0.14 migration removed `instant` and `rustls-pemfile`
from the resolved dependency graph. Their advisory exceptions
(`RUSTSEC-2024-0384`, `RUSTSEC-2025-0134`) have been removed from both scanners.

These exceptions are risk acceptances, not declarations that the dependencies
are safe. Each dependency refresh must rerun both scanners and try to remove
the entries.
