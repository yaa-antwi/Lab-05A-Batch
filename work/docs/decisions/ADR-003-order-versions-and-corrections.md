# ADR-003: Preserve order history and apply each valid Finance instruction once

- **Status:** Accepted
- **Date:** 2026-12-19
- **Decision owner:** Data Engineer

## Context

A repeated shopper event and a repeated order line have different meanings. The platform redelivered 429,495 events. The January re-export also supplied newer versions of 220,811 November order lines. Finance supplied 1,891 instructions, including two extra copies and five requests without a matching line.

## Decision

I will exclude a resend only after matching its ID and all 11 payload fields to its original, and retain every order export while selecting the latest version by source, order ID and line number. I will replace the discount once per distinct matched platform instruction, keep the reason on the line and record an outcome for every instruction.

## Alternatives considered

### Alternative A: Remove repeated keys with a single deduplication rule

- **How it would work:** Keep one row per event ID or order-line key without ordering by export time.
- **Why it is attractive:** It reduces the volume before reporting and is simple to implement.
- **Why rejected:** It can retain an outdated order status or hide conflicting resend values. A stale cancellation changes sales even if the distinct order count looks correct.

### Alternative B: Apply Finance updates directly to all exported versions

- **How it would work:** Join the correction list to the order history and update discounts wherever keys match.
- **Why it is attractive:** The historical and corrected amounts would be available in one table.
- **Why rejected:** Multiple export versions and repeated instructions can multiply matches. An overwrite also makes the original amount harder to audit.

## Consequences

- **What this buys:** All 5,310,290 exported versions remain available. The 5,089,479 current lines include 1,884 corrected lines with matching reasons. FS2603A sales fell by GHS 337,039.56 after excluding cancellations.
- **What this costs:** I maintain original, corrected and audit tables. Tied latest versions, conflicting instructions and mismatched resends stop publication for review.
- **What it costs the client if I am wrong:** Counting an obsolete version or ignoring a correction could lead Nana to repeat an offer whose sales were overstated. FS2603A’s original figure fell by 12.34% after correction.
- **What would make me revisit this:** I would review the matching key if a source starts reusing IDs or if Finance issues successive valid revisions to one line. The five unmatched requests need confirmation before any adjustment.

## What this survives

Identical retries and late order versions remain distinguishable. Protected versions of the original and corrected tables let an auditor compare like-for-like current lines. The reason field existed from the first corrected-table schema. The comparison uses two historical tables and does not claim an earlier uncorrected snapshot of the corrected table.
