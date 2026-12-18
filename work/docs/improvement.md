# Improvement beyond the brief: Promotion decision scorecard

## The problem it solves

Nana has 74 offers to review before deciding where to spend the next promotion budget. All 74 qualified for “Consider repeating”. That label alone gives her no way to choose between the offer with the biggest increase in Ghana cedis and the one with the biggest increase relative to ordinary sales.

## What I built

I built an interactive scorecard that Nana can open offline. It ranks promotions within each category in two ways. The first shows which offers gained the most sales after discount in Ghana cedis. The second shows which grew most relative to their ordinary sales. Offers covering all categories form their own group. Tied results share a rank. Offers on hold remain visible without a rank. Nana can filter by category or recommended action, search by promotion code and open an offer to see the figures behind the recommendation.

The scorecard compares views, cart additions, purchase events, distinct orders and sales after discount with averages for ordinary periods in the same category, on the same weekday, at the same time and for the same duration. It applies the first matching rule below.

| What happened compared with ordinary periods | Suggested action |
|---|---|
| Fewer than three comparable periods, a missing measure or an ordinary average of zero or less | Hold the decision and ask Adwoa to review the comparison. |
| Purchase events, orders and sales all rose | Consider repeating after checking margins and stock. |
| Orders or purchase events rose while sales fell | Review the discount and how much shoppers spent per order. |
| Views or cart additions rose, purchase events fell and orders did not rise | Check stock, delivery charges and payment failures. |
| Purchase events, orders and sales all fell | Rework the offer or its timing. |
| Results were mixed or flat | Review the figures before spending again. |

I chose three comparable periods as a minimum so that one or two ordinary days cannot determine a recommendation. Small changes can still affect the result, so the scorecard shows the amounts alongside each action.

## What it is worth to Nana

On 18 December 2026, all 74 promotions received “Consider repeating”. Each recorded more purchase events, more distinct orders and higher sales after discount than its ordinary-period average. The rule accepts any increase in all three measures, so a small gain and a large gain receive the same recommendation.

The two rankings identify seven offers for closer review. They agree in Fashion, Phones and Accessories, and the separate group of storewide offers. They point to different offers in Appliances and Groceries.

| Group | Offers | Largest increase in sales after discount | Increase (GHS) | Largest percentage increase | Increase (%) |
|---|---:|---|---:|---|---:|
| Appliances | 18 | FS2608B | 53,809,313.28 | FS2510A | 15,051.71% |
| Fashion | 18 | FS2605A | 2,395,979.14 | FS2605A | 2,539.07% |
| Groceries | 23 | FS2608A | 559,054.16 | FS2608C | 3,543.80% |
| Phones and Accessories | 13 | FS2508B | 11,959,852.78 | FS2508B | 1,835.05% |
| Storewide | 2 | BLACKFRI25 | 10,269,511.44 | BLACKFRI25 | 126.47% |

**Appliances illustrates why the choice matters.** FS2510A led on percentage growth, but its sales exceeded the ordinary average by GHS 32,435,926.12. FS2608B exceeded its own average by GHS 53,809,313.28. The difference between those two increases was GHS 21,373,387.16. Choosing by percentage alone would have overlooked the larger gain.

If Nana wants to prioritise sales in cedis, I recommend reviewing FS2608B first for Appliances and FS2608A first for Groceries. Before committing money, ask Adwoa to check the ordinary sales amounts behind the unusually large percentages, the duration of each offer and whether a few large orders dominated the results. Check stock and margins for the shortlisted offers.

The figures describe what happened during each promotion. They cannot establish how much of the change the offer caused. Sales exclude cancellations but include pending and returned lines. Nana still needs costs and final returns to judge profit. No financial saving has been measured.

## What it cost

I reused the existing promotion report and the protected historical snapshot. In a live run, Job 12 checks all 26 columns for each of the 74 promotion codes before generating the scorecard. It reads no raw shopper files and requires no additional service or subscription.

Adwoa must review any difference between the current and protected reports before a new scorecard can be issued. The decision rules also need review if the business changes how it counts orders or sales. I tested the rules and filtering logic with sample data. The historical run exercised only the “Consider repeating” outcome. I did not measure staff time saved or the cost of running the scorecard.

The original Job 12 run compared the compacted promotion report with the protected snapshot. It found zero differences across 74 rows and 26 columns. The ranking run reused those saved figures offline and preserved all 74 decisions. It did not query the live tables again.

- Original comparison — `work/evidence/scorecard_716774dcb24b4cb0b3ad030292b15a69.json`
- Ranked scorecard — `work/outputs/scorecard_4e62f63aaf3a43d1a6239fd3b48729a4/promotion_scorecard.html`
- Ranking evidence — `work/evidence/scorecard_4e62f63aaf3a43d1a6239fd3b48729a4.json`
