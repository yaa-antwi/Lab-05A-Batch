# Data findings — Kloud Kart

## Summary

**Finance’s corrections reduced reported sales for FS2603A by GHS 337,039.56, or 12.34% of the original figure.** Sales after discounts fell from GHS 2,731,858.69 to GHS 2,394,819.13. I recalculated all 74 promotions using the same time windows, categories and cancellation rule before and after applying Finance’s discounts. FS2603A was the only promotion whose in-window sales changed.

Two other issues could change how Nana interprets the results. An hour’s difference on app orders could move purchases across the boundaries of a two-hour sale. The storefront migration also changed the names of two common shopper actions. Counting only the old names would make engagement on the new platform appear to collapse.

I reconciled 113,236,843 rows across 9,257 files for 1 October 2024 through 30 September 2026. Every source row has an outcome. Five Finance instructions remain unresolved. The sales figures include pending and returned lines, so they cannot establish cash collected or whether a promotion paid for itself.

## Reconciliation

### Source inventory

Rows are counted as delivered, before removing repeated deliveries or selecting the latest order-line version. The delta is the number of source rows left unaccounted for.

| Stage | Rows | Delta | Reason |
|---|---:|---:|---|
| Legacy shopper events | 35,338,244 | 0 | 35,338,131 accepted and 113 outside the reporting period |
| Platform shopper events | 72,585,144 | 0 | 72,155,179 accepted, 429,495 resends and 470 outside the period |
| Legacy order exports | 1,594,772 | 0 | All versions retained, with one version per line |
| Platform order exports | 3,715,518 | 0 | 3,494,707 current lines and 220,811 earlier versions retained |
| Finance instructions | 1,891 | 0 | 1,884 applied, 2 repeated and 5 unmatched |
| **Transactional subtotal** | **113,235,569** | **0** | **All five source totals balanced independently** |
| Product catalogue | 1,200 | 0 | One product per unique product ID |
| Promotion calendar | 74 | 0 | One calendar entry per unique promotion code |
| **All source rows** | **113,236,843** | **0** | **Includes both reference datasets** |

The 9,257 files comprise 30 legacy and 9,199 platform event files, 9 legacy and 16 platform order files, one product catalogue, one promotion calendar and one Finance export.

### From delivered rows to reported numbers

Each section below starts with a separate population. The delta shows the change from the preceding row within that population. Rows excluded from a calculation remain available for review.

| Stage | Rows | Delta | Reason |
|---|---:|---:|---|
| Shopper events delivered | 107,923,388 | — | Both storefronts combined |
| After removing verified resends | 107,493,893 | −429,495 | Each repeated delivery matched an original event |
| Events inside the reporting period | 107,493,310 | −583 | Exclude timestamps before 1 October 2024 or on or after 1 October 2026 |
| Order-line versions delivered | 5,310,290 | — | Retain the complete export history |
| Current order lines | 5,089,479 | −220,811 | Select the latest export for each source, order and line number |
| Current lines after Finance corrections | 5,089,479 | 0 | Replace the discount on 1,884 existing lines |
| Lines eligible for the sales calculation | 4,817,137 | −272,342 | Exclude cancelled lines before applying promotion dates and categories |
| Finance instructions delivered | 1,891 | — | Preserve every instruction and its outcome |
| Distinct instructions | 1,889 | −2 | Count identical copies once |
| Instructions applied | 1,884 | −5 | Five distinct instructions had no matching current platform line |

### Curated tables

I read back all nine tables. Delta here measures the difference between expected and stored rows. Every count matched the expected population. Several tables describe the same records at different stages, so adding their counts would count some rows more than once.

| Stage | Rows | Delta | Reason |
|---|---:|---:|---|
| Accepted shopper events | 107,493,310 | 0 | One accepted event per retained delivery |
| Original order-line history | 5,310,290 | 0 | Includes earlier versions |
| Corrected current order lines | 5,089,479 | 0 | Includes cancelled lines for audit |
| Finance correction audit | 1,891 | 0 | One outcome per instruction |
| Products | 1,200 | 0 | Preserves the catalogue |
| Promotions | 74 | 0 | Preserves the calendar |
| Source reconciliation | 55 | 0 | One summary row per source, outcome and business month combination present |
| Source exceptions | 430,078 | 0 | 429,495 resends plus 583 events outside the period |
| Promotion performance | 74 | 0 | One result per promotion, including offers with no qualifying activity |

## Findings, ranked by risk

I ranked findings by their potential to change Nana’s decision about repeating an offer. A measured revenue error ranks ahead of a larger record count whose effect on a specific offer remains uncertain.

### F-01 — Missing discounts overstated FS2603A sales

- **Severity** — High
- **What it is** — The latest order exports showed zero discount on 1,884 lines for which Finance supplied a replacement discount.
- **How I detected it** — I read the protected historical versions of the original orders, corrected orders, Finance audit and promotion report. I selected the most recent export of each order line, matched the two populations by source, order ID and line number, then compared the discount and reason against every applied instruction. I held quantity, gross line value, status, category and order time constant when comparing net sales.
- **Scale** — All 1,884 applied instructions matched distinct platform lines. All had a reason. Of those lines, 1,693 were delivered, 75 returned and 116 cancelled.
- **Effect on the client's number** — The 1,768 non-cancelled lines reduced FS2603A sales by GHS 337,039.56. The remaining GHS 10,542.95 of additional discounts belonged to cancelled lines already excluded from sales. Deducting the full correction from the promotion would understate its sales by that amount.
- **What I did about it** — I replaced each affected discount once and recalculated net sales as quantity multiplied by unit price, less the line discount. I checked that every uncorrected line retained its discount. The recalculated after-correction sales matched all 74 published promotion totals.
- **Residual risk** — The comparison shows the effect of the supplied discounts on recorded sales. It cannot establish how many shoppers would have bought at full price.

| Population or measure | Before (GHS) | After (GHS) | Change (GHS) |
|---|---:|---:|---:|
| Discounts on all 1,884 corrected lines | 0.00 | 347,582.51 | +347,582.51 |
| Net value of all 1,884 corrected lines | 1,390,310.15 | 1,042,727.64 | −347,582.51 |
| Discounts across all non-cancelled lines | 107,752,069.28 | 108,089,108.84 | +337,039.56 |
| Net sales across all non-cancelled lines | 6,008,362,151.75 | 6,008,025,112.19 | −337,039.56 |
| FS2603A net sales | 2,731,858.69 | 2,394,819.13 | −337,039.56 |

The percentage reduction uses the original FS2603A sales figure as its denominator. The rows overlap. The FS2603A change is already included in the change across the full history.

### F-02 — App orders could fall into the wrong promotion window

- **Severity** — High
- **What it is** — The payment gateway recorded affected app orders one hour late from March 2025 through April 2026. An order placed near the end of a sale could appear outside it. An earlier order could also appear to fall inside the sale.
- **How I detected it** — I compared recorded order times with linked purchase events and examined the gaps by channel and date. I then tested each candidate order against the promotion calendar at its recorded time and one hour earlier. I checked the export cycle to resolve cases near midnight and the first and last affected months.
- **Scale** — Of 724,622 candidate orders, 724,621 followed a gap of 3,605 to 3,659 seconds. One had a 41-second gap. Shifting the candidate times changed the calendar date for 19,728 orders and the month for 633. It changed which promotion windows were active for 29,501 orders covering 53,144 lines, including 991 Finance-corrected lines.
- **Effect on the client's number** — Allocating an order to the wrong hour can move orders and revenue between a sale and an ordinary comparison period. The 29,501 orders measure sensitivity to timing. Category and cancellation rules still determine whether a particular line contributes to a promotion.
- **What I did about it** — I preserved the recorded timestamp. For app orders in the affected export cycles, I subtracted one hour when deriving the business date, month and promotion time. I included the January re-export and used the same rule for full builds and monthly replacements. A sale includes its start time and excludes its end time.
- **Residual risk** — A single matched event cannot establish the correct time for every order. The 41-second case did not follow the dominant pattern. The rule uses the known gateway period and export schedule, so a change in that schedule needs review.

### F-03 — Re-exported order lines could be counted twice

- **Severity** — High
- **What it is** — November 2025 platform orders appeared again in the 5 January 2026 export. Multiple versions can describe one sale.
- **How I detected it** — I grouped orders by source, order ID and line number, compared export times and checked for ties at the latest timestamp. I also checked whether the same order and line number appeared in both storefronts.
- **Scale** — The platform contained 220,811 repeated key groups with one extra version each. The legacy source had no repeated keys. No current order-line keys overlapped across storefronts.
- **Effect on the client's number** — Summing both versions can count a line’s revenue twice even when the distinct order count looks correct. Keeping an older status can also include a line later cancelled.
- **What I did about it** — I retained all 5,310,290 export versions and selected 5,089,479 current lines before applying Finance instructions. The build stops if two versions tie for the latest export time.
- **Residual risk** — The latest export reflects the last status supplied. Later returns or cancellations outside the delivered history remain unknown.

### F-04 — Storefront changes made engagement measures inconsistent

- **Severity** — High
- **What it is** — The legacy storefront used `page_view` and `cart_add`. The new storefront used `view` and `add_to_cart`. Event prices also changed from cedis to pesewas.
- **How I detected it** — I compared field names, types, price units and event labels across both formats, then counted accepted events separately for each source and action.
- **Scale** — After removing repeated deliveries and out-of-period events, the new platform contributed 54,031,480 accepted page views and 7,371,219 cart additions. The legacy source contributed 26,462,704 views and 3,610,635 cart additions.
- **Effect on the client's number** — Filtering only for the legacy labels would miss the platform activity above. Purchases could still be counted while views disappeared, making the purchase-to-view ratio misleading or undefined. Treating pesewas as cedis would multiply displayed event prices by 100.
- **What I did about it** — I mapped both versions to common action names and divided platform event prices by 100. I calculated sales from order-line amounts and discounts. Event prices serve a separate purpose.
- **Residual risk** — Matching action names cannot establish that the two storefronts captured every shopper interaction in the same way.

### F-05 — Repeated deliveries inflated shopper activity

- **Severity** — High
- **What it is** — The platform sent copies of events that had already arrived.
- **How I detected it** — I grouped the platform events by event ID and compared each resend with its original across 11 fields, treating two missing values as equal. Every resend had a matching original and none had different business values.
- **Scale** — The 429,495 repeated deliveries comprised 321,591 views, 44,021 cart additions, 20,411 purchases, 26,808 searches and 16,664 wishlist events.
- **Effect on the client's number** — Counting the copies would add 321,591 views and 20,411 purchase events across the history. A resend concentrated in a promotion window could inflate measured lift. A resend on an ordinary day could reduce it.
- **What I did about it** — I kept the original events and recorded the repeated deliveries separately. The build stops if a resend lacks an original, has conflicting values or fails the one-to-one check.
- **Residual risk** — Repeated activity with a newly assigned event ID would need another way to distinguish a delivery error from a genuine repeat action.

### F-06 — Two Finance instructions were repeated and five could not be matched

- **Severity** — Medium
- **What it is** — Finance supplied two extra copies of instructions and five instructions with no corresponding current platform order line.
- **How I detected it** — I compared order ID, line number, corrected discount, reason and date raised. I separated identical copies from conflicting instructions, then matched distinct requests to current platform lines.
- **Scale** — The two copies represented GHS 115.00 each. Together they explain the GHS 230.00 difference between GHS 347,812.51 on matched instructions including repeats and GHS 347,582.51 applied once. The five unmatched requests specified GHS 1,136.00 in replacement discounts.
- **Effect on the client's number** — A direct join to repeated instructions could multiply order lines and revenue. Applying unmatched amounts to unrelated sales would misstate discounts. The GHS 1,136.00 cannot be treated as a known revenue reduction because the original amounts and order statuses are unknown.
- **What I did about it** — I applied one copy of each matched instruction, retained all seven exceptions in the Finance audit and left unmatched amounts out of sales. Conflicting instructions for one line stop the build.
- **Residual risk** — Finance needs to confirm the five keys and the intended orders before those instructions can change any reported figure.

### F-07 — Events fell outside the two-year reporting period

- **Severity** — Low
- **What it is** — Some events arrived in the history exports even though their event times fell outside the agreed dates.
- **How I detected it** — I compared the actual event times with the start and end of the history independently of the delivery folder.
- **Scale** — 113 legacy and 470 platform events fell outside the period, for a total of 583.
- **Effect on the client's number** — Including these rows would add activity from outside the agreed history and could distort comparisons near its boundaries.
- **What I did about it** — I retained the 583 rows in the exceptions population and excluded them from promotion and ordinary-window calculations.
- **Residual risk** — The dates establish eligibility for this report. They do not establish why the records arrived in these exports.

## Looked wrong, is not wrong

| Apparent problem | Why it looks wrong | Why it is actually fine |
|---|---|---|
| Reconciliation decreased from 56 rows to 55 | A summary row appeared to disappear. | The earlier calculation assigned 77 legacy order lines to July 2025. Correcting business time removed that group. All five source totals remained identical, including 1,594,772 legacy order versions. |
| A purchase count differs from an order count | Both appear to count sales. | One counts recorded purchase events. The other counts distinct orders with qualifying non-cancelled lines. A multi-line order contributes its eligible line amounts but counts once within a promotion. |
| 6,724,478 accepted events have no category | The product lookup may appear incomplete. | The raw exports contained 2,210,237 legacy and 4,541,088 platform events without product IDs. After exclusions, all uncategorised events were searches. A search can occur before the shopper selects a product. These rows do not contribute to category-specific views, carts or purchases. |
| Many raw events have no order ID | 33,665,755 legacy and 69,147,743 platform events cannot be linked directly to orders. | Browsing and searching do not require an order. Removing these events would discard much of the activity used to calculate engagement. |
| Customer and app details are missing | 11,048,623 legacy events lack a customer ID and 32,835,744 platform events lack an app version. | Neither field is required to count a view. The records remain usable for aggregate activity, with limits on customer and app-version analysis. |
| Many order lines have no promotion code | 1,494,195 legacy and 3,462,819 platform export rows lack a code. | Ordinary purchases can lack an offer code. The requested measure counts eligible sales during the window and within the category. It does not measure code redemption. |
| A cancelled order line still has a Finance correction | A corrected amount appears in the audit but contributes nothing to reported sales. | The audit preserves the instruction. The cancellation rule separately excludes the line from sales. This accounts for GHS 10,542.95 of the correction total. |

## Could not verify

- **Incremental sales and profit.** I compared each promotion with ordinary windows of the same category, weekday, start time and duration. The comparison excludes promotion dates, the Christmas and New Year periods and the July 2025 migration interval. It cannot isolate the effect of the discount from traffic growth, stock availability or other changes. Product costs and margins are needed to assess profit.
- **Cash retained.** The 4,817,137 non-cancelled lines comprise 4,104,608 delivered, 554,092 pending and 158,437 returned lines. The sales definition includes all three. Final payments and refunds cannot be established from these figures.
- **Unresolved Finance requests.** The five unmatched instructions remain open. The protected original and corrected versions establish the impact of the 1,884 applied instructions only.
- **Individual shopper behaviour.** Missing customer identifiers limit repeat-customer analysis. A shopper’s presence during a promotion does not establish that the promotion caused the purchase.
