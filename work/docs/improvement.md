# Improvement beyond the brief: Promotion decision scorecard

## The problem it solves

Nana needs to decide which offers deserve a closer look before she sets next quarter’s budget. All 74 promotions recorded more purchase events, more distinct orders and higher sales after discounts than their ordinary-period averages. All 74 therefore received the same suggestion, “Consider repeating”.

That leaves Nana with a practical question. If she can review only a few offers with Finance, where should she start? A large percentage increase can come from a low starting point. An offer with a smaller percentage increase can account for a much larger difference in cedis.

## What I built

[Open the promotion scorecard](promotion_scorecard.html)

Download the HTML file and open it in a browser. Select **Category leaders only**. Review the five leaders by cedi gain, then switch to percentage increase. Together the two lists identify seven distinct offers. Select a promotion to see its underlying figures.

I built an interactive scorecard that Nana can open offline. It ranks each offer against others in its category in two ways.

- **Increase in cedis** shows how far sales after discounts exceeded the average for comparable ordinary periods.
- **Percentage increase** divides that difference by the ordinary average. It shows how unusual the result was relative to sales at that time.

Storewide offers have their own group. Equal results share a rank. Nana can search by promotion code, filter by category or suggested action, and switch between the two rankings. Filtering keeps the original category ranks visible, so an offer ranked third stays third even when the two offers above it are hidden.

Opening an offer shows views, cart additions, purchase events, distinct orders and sales after discounts alongside their ordinary averages. Adwoa can check how many periods support the comparison. Each period matches the offer’s category, weekday, start time and duration.

The scorecard applies the first matching rule below.

| Result compared with ordinary periods | Suggested action |
|---|---|
| Fewer than three comparison periods, a missing measure or an ordinary average of zero or less | Hold the decision. Ask Adwoa to check the comparison. |
| Purchase events, orders and sales all rose | Consider repeating. Check margins and available stock first. |
| Purchases or orders rose while sales fell | Review the discount and spending per order. |
| Views or cart additions rose, purchases fell and orders did not rise | Check stock, delivery charges and payment failures. |
| Purchases, orders and sales all fell | Rework the offer or its timing. |
| Other mixed or flat results | Review the individual measures before committing more money. |

I set a minimum of three ordinary periods so that one or two days cannot determine the recommendation. Offers on hold remain visible without a rank. Even a small increase can qualify an offer for review, so Nana can see the size of each change alongside the suggestion.

## What it is worth to Nana

**The two rankings narrow the first review from 74 offers to seven.** Taking the leader under each measure gives the same choice in Fashion, Phones and Accessories, and storewide sales. In Appliances and Groceries, the choice depends on which measure Nana uses.

| Group | Offers | Leader by cedis | Sales above ordinary average (GHS) | Leader by percentage | Increase |
|---|---:|---|---:|---|---:|
| Appliances | 18 | FS2608B | 53,809,313.28 | FS2510A | 15,051.71% |
| Fashion | 18 | FS2605A | 2,395,979.14 | FS2605A | 2,539.07% |
| Groceries | 23 | FS2608A | 559,054.16 | FS2608C | 3,543.80% |
| Phones and Accessories | 13 | FS2508B | 11,959,852.78 | FS2508B | 1,835.05% |
| Storewide | 2 | BLACKFRI25 | 10,269,511.44 | BLACKFRI25 | 126.47% |

**Start with the 14 August 2026 Appliances offer, FS2608B.** It ranked third by percentage but first in cedis. Sales reached GHS 54,240,358.96 against an ordinary average of GHS 431,045.68. The percentage leader, FS2510A, started from a much lower ordinary average of GHS 215,496.64. Its sales exceeded that average by GHS 32,435,926.12.

The difference between the two increases was **GHS 21,373,387.16**. That is why I would review FS2608B first. For Groceries, the cedi leader FS2608A exceeded its ordinary average by GHS 50,080.80 more than the percentage leader FS2608C.

Before approving a repeat, Nana should ask Adwoa whether a few large orders account for the result and whether sales dipped afterwards. Finance should compare margins after product costs, refunds and campaign expenses. The sales totals exclude cancellations but include pending and returned lines. The rankings alone cannot establish how much demand the offer created or whether it earned a profit.

## What it cost

I reused the existing promotion report. Before issuing the scorecard, I compared all 26 fields for each of the 74 offers against the protected historical version. Every value matched. I then ranked those verified figures offline without rereading the two years of shopper activity. No additional service or subscription was required.

Adwoa needs to investigate any difference between the current report and the protected version before refreshing the scorecard. Changes to the definition of an order, the treatment of returns or the comparison calendar also require a review of the rules.

Only “Consider repeating” occurred in the historical results. I tested the other decision paths with sample cases. I have not measured staff time saved or any financial return from using the shortlist.
