# ADR-006: Compare each promotion with matching ordinary windows using business time

- **Status:** Accepted
- **Date:** 2026-12-19
- **Decision owner:** Data Engineer

## Context

Nana needs to know whether sales and shopper activity rose during each offer. The storefront changed event names, and the app gateway recorded some orders one hour late. A one-hour shift changed which promotions were active for 29,501 candidate orders before category and cancellation checks. A two-hour offer is especially sensitive to that shift.

## Decision

I will compare each promotion with the average of ordinary windows in the same category, weekday, start time and duration using corrected business time. I will count each qualifying order once and sum its eligible non-cancelled line values after discounts, keeping shopper purchase events separate.

## Alternatives considered

### Alternative A: Use only orders carrying the promotion code

- **How it would work:** Match each line’s offer code directly to the promotion calendar.
- **Why it is attractive:** This measures recorded code use and avoids attributing unrelated purchases to an offer.
- **Why rejected:** Nana asked what happened during the window. Code use misses eligible uncoded sales and cannot measure views and cart activity.

### Alternative B: Compare with the immediately preceding day

- **How it would work:** Use the same hours on the previous calendar day as the baseline.
- **Why it is attractive:** It keeps the comparison close to the sale and is easy to explain.
- **Why rejected:** A Friday evening and Thursday evening can differ systematically. A single prior day may also contain another sale or a migration disruption.

## Consequences

- **What this buys:** Adwoa can compare views, cart additions, purchase events, distinct orders and net sales on the same basis. Mapping view to page_view and add_to_cart to cart_add keeps both platforms comparable.
- **What this costs:** Excluding promotion dates, 1–24 December, 1–10 January and 12–14 July 2025 reduces the available comparisons. Using the wider history can mix periods with different underlying traffic.
- **What it costs the client if I am wrong:** An incorrect clock or weak comparison could make an ordinary increase in demand look like a successful promotion and divert next quarter’s budget.
- **What would make me revisit this:** I would revisit the baseline if strong traffic growth or seasonality makes earlier weekdays unrepresentative, or if the gateway or export schedule changes.

## What this survives

The original order timestamp remains available. App orders in the affected March 2025 to April 2026 business period use the export cycle to apply the one-hour correction. Start times are inclusive and end times exclusive. New categories use the product catalogue. Percentage lift remains undefined without a usable nonzero baseline. Pending and returned lines are included, so the comparison cannot establish settled cash, profit or causality.
