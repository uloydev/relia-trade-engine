# ADR-008 — License: proprietary (all rights reserved)

## Status
Accepted provisionally (2026-12-14). Revisit before any distribution or third-party contribution.

## Context
The project is a commercial trading platform that may be offered as hosted software, white-label,
or on-premise. Licensing affects contribution, distribution, and the ability to keep derivatives
private. Options: permissive open source (Apache-2.0/MIT), copyleft (AGPL), source-available
(BSL/SSPL), or proprietary.

## Decision
Proprietary, all rights reserved, for now. No open-source license is granted. A commercial license
may be defined later per customer/partner.

## Rationale
- Keeps all commercial options open while the product and market are unproven.
- Avoids an irreversible open-source grant before the business model is clear.
- Third-party dependencies remain under their own licenses (MIT/Apache-2.0/etc.), tracked by
  `cargo-deny`; this does not relicense them.

## Alternatives
- **Apache-2.0**: maximum adoption and contribution; gives away commercial exclusivity.
- **AGPL-3.0**: copyleft; discourages hosted competitors but scares enterprise buyers.
- **BSL/SSPL**: source-available with commercial restrictions; complexity and ambiguity for users.

## Consequences
- Contributions require a CLA or are not accepted from outside.
- Any future open-sourcing is a deliberate, reviewed decision with legal input.
- `LICENSE` states proprietary terms; dependency licenses are audited separately.
- Market-data and exchange licensing is a separate, independent legal gate (docs/19 risk register).
