# How Adwoa’s promotion report compares with the curated results

Use the Spark version of Adwoa’s calculation to compare processing times. Use the curated promotion table to decide which offers deserve a closer look. The two calculations can give different answers even when both run successfully.

## What each report counts

Both reports include the start of a sale and exclude its end. They use the product catalogue to select the advertised category. An ALL offer covers every category. An order can qualify without carrying the promotion code.

| Measure | Adwoa’s original script | Curated report |
|---|---|---|
| Views and cart additions | Counts page_view and cart_add as written | Also recognises the older names view and add_to_cart |
| Shopper activity | Reads every exported event | Removes verified resends and excludes events outside the two-year history |
| Purchases and orders | Counts purchase events and distinct order IDs separately | Keeps that distinction and uses the latest version of each order line |
| Sale timing | Uses recorded order time | Corrects the one-hour delay for affected app orders using the export cycle and preserves the original time |
| Sales after discounts | Sums quantity times unit price less discount across non-cancelled export rows | Uses eligible current lines and applies each matched Finance instruction once |
| Ordinary trading | Reports the sale window alone | Shows the ordinary average, difference and percentage lift for each measure |

A repeated export can leave the distinct order count unchanged while adding the same line value twice. Across the two years, 220,811 older line versions were retained for audit. The effect on any one promotion depends on which lines fell inside its window.

## How to read a comparison

For each sale, match the category, weekday, start time and duration across the history. Exclude promotion dates, 1–24 December, 1–10 January and 12–14 July 2025. The difference is the sale result minus the ordinary average. Divide that difference by the ordinary average and multiply by 100 for percentage lift. Leave lift blank if there are no comparable windows or the average is zero.

For the Fashion offer FS2603A on 17 March 2026, Finance corrections reduced reported sales from GHS 2,731,858.69 to GHS 2,394,819.13. The reduction was GHS 337,039.56. The corrected figure was GHS 2,296,360.68 above the average across 91 comparable Tuesdays. The first figure is the pre-correction amount for this comparison. Adwoa’s full-history Pandas run exhausted its memory before producing a report.

Sales include pending and returned lines and exclude cancellations. Traffic can grow over two years, and shoppers can bring purchases forward. Check retained revenue, costs and subsequent sales before attributing profit to a promotion.
