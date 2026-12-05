# German Mittelstand prospecting pipeline

A small GTM prospecting pipeline that finds German companies with multi-entity
group structures, scores them on how well they fit a mid-market finance
software product, and writes a call list a sales rep can work from.

Built over an afternoon as a self-directed project. Python, the public GLEIF
API, no paid data sources.

---

## The result

| | |
|---|---|
| Seed companies searched | 117 |
| Legal entities checked in GLEIF | 458 |
| Checks that completed successfully | 452 |
| Multi-entity groups found | 66 |
| Hit rate | 14.6% |
| Tier A targets (the actual call list) | 34 |
| Run time | 196 seconds |

Top of the call list, with recorded subsidiaries and how many sit outside
Germany:

```
 38  Jungheinrich AG              Hamburg            13 abroad
 37  Schaeffler AG                Herzogenaurach     12 abroad
 34  Dr. August Oetker KG         Bielefeld           8 abroad
 34  LANXESS AG                   Köln               14 abroad
 30  Freudenberg SE               Weinheim           11 abroad
 21  WEIDMÜLLER Holding AG        Detmold            14 abroad
 21  Wacker Neuson SE             München            13 abroad
 20  B. Braun SE                  Melsungen          14 abroad
 17  Knorr-Bremse AG              München            14 abroad
  6  Phoenix Contact GmbH & Co.   Blomberg            2 abroad
  6  Melitta Unternehmensgruppe   Minden              4 abroad
  5  KRONES AG                    Neutraubling        4 abroad
  4  HERRENKNECHT AG              Schwanau            1 abroad
  4  Vaillant GmbH                Remscheid           4 abroad
```

Full output: `arc_targets_scored.csv`

---

## Why these companies

The product being sold consolidates finance data across entities. The pain is
real once a company has several sets of books to close every month, and worse
when some of those books are in another country with another currency and
another set of local reporting rules.

So the qualifying question is not "how big is this company". It is "how many
entities does its finance team have to reconcile". Group structure is the
signal, not revenue.

That produces a deliberate scoring choice:

- **Tier A, 3 to 40 subsidiaries.** Enough entities that the monthly close
  genuinely hurts, not so many that the company already runs SAP Group
  Reporting and employs forty people in finance. 34 companies.
- **Tier B, over 40 subsidiaries.** MAHLE at 84, Dürr at 69, Beiersdorf at 55.
  Impressive, but they solved this years ago. Deprioritised. 6 companies.
- **Tier C, 1 to 2 subsidiaries.** Too small to feel it yet. 26 companies.

A list sorted purely by subsidiary count would put adidas at the top. That
list is useless to a rep, which is the whole reason the scoring layer exists.

---

## How it works

1. Search GLEIF, the official global register of legal entities, for a seed
   list of German company names.
2. For each entity found, ask GLEIF for its direct subsidiaries.
3. Keep the ones that have any, count how many sit outside Germany.
4. Score into tiers and write a CSV with a plain-English reason per company:
   *"34 direct subsidiaries, so 35 sets of books to consolidate each month;
   at least 8 outside Germany, so multiple currencies and local reporting
   rules."*

---

## Four versions, and what each one taught me

**v1 — random sampling. 0 groups out of 200 companies.**

Pulled active German entities straight from GLEIF and checked each for
subsidiaries. Found nothing at all. I assumed this was a sampling problem,
since most of Germany's roughly 240,000 LEIs belong to micro-entities that
registered only to satisfy a securities or derivatives reporting rule.

That assumption was half right and I had no way to know it, because the code
treated a failed request and an empty result as the same thing. The conclusion
was not supported by the data I actually had.

**v2 — seed from real companies instead. 15 groups.**

Inverted the approach: instead of asking GLEIF to discover companies, give it
about 120 names of German Mittelstand firms, family groups, listed holding
companies and PE houses, and use GLEIF to verify. Better. But 358 of 458 calls
failed silently, so the hit rate was measured against calls that never
completed and meant nothing.

**v3 — fix the measurement before the method. 66 groups.**

Recorded every HTTP status code, cut concurrency from 8 to 3, added
exponential backoff on failure. The log then showed what had been happening
all along: **216 HTTP 429 responses.** GLEIF was rate-limiting, and the retry
logic absorbed all of it. Same seeds, same method, 452 of 458 checks now
succeeding, and four times as many groups.

The lesson I took from this is that v1's zero was never diagnosable. Bad error
handling did not just lose data, it produced a confident wrong answer.

**v4 — add the sales judgement.** Tiering, cross-border enrichment, and the
reason column.

---

## What I found out about the data source

The pipeline runs the product's five publicly named customers as a control
group, to test whether the targeting criterion actually describes known wins.

**None of them appear in GLEIF as multi-entity groups.** One has no GLEIF
record at all.

Meanwhile the companies the pipeline surfaces most confidently are AGs and
SEs: listed corporates that are legally required to report group structure.

Put those two facts together and there is a real bias in the source. GLEIF's
ownership data skews heavily towards large listed companies, because reporting
it is mandatory for them and largely optional for everyone else. Private
Mittelstand firms, which are exactly the target market, are mostly invisible
in it.

So GLEIF is excellent for **verifying and sizing** a group once you have a
name, and quietly misleading as a **discovery** source for this market. It
hands you the wrong end of the market with great confidence. The pipeline
works because it seeds from known companies rather than trusting GLEIF to
find them.

---

## Known limitations

- **Seed-dependent.** The pipeline can only find companies on the seed list.
  It verifies and scores; it does not discover.
- **Name matching is naive and produces false positives.** GLEIF matches on
  substrings, so the seed "Nord Holding", meant to find the Hannover private
  equity firm, returned `ALDI Nord Holding Stiftung & Co. KG` instead. One
  wrong row in 66. Needs a confirmation step on city or legal form.
- **No deduplication by group.** A group's holding company and its operating
  company are separate legal entities, so Jungheinrich AG (38 subsidiaries)
  and Jungheinrich Beteiligungs-GmbH (1) both appear as separate rows.
  Legally correct, unhelpful for a rep who wants one row per company to call.
- **Foreign subsidiary count is a floor, not a total.** GLEIF returns
  subsidiaries 15 per page and this only reads the first page, so any company
  showing 14 abroad may well have more.
- **Group size is a proxy for complexity, not for company size.** adidas has
  22 recorded subsidiaries and lands in tier A despite obviously being an
  enterprise account. A revenue or headcount filter would fix this.
- **Subsidiary counts are only as current as the register.** GLEIF records
  what entities have reported, not necessarily what is true today.

---

## What I would do next

1. **Replace GLEIF as the discovery source with the Bundesanzeiger.** A German
   company that files a *Konzernabschluss*, a consolidated financial
   statement, is by definition a group carrying a consolidation burden. That
   is a direct signal of the exact pain this product solves, it is public, and
   it covers the private Mittelstand firms GLEIF cannot see. Keep GLEIF for
   verification and group sizing.
2. **Add a trigger layer.** A new CFO or Head of Finance, a recent
   acquisition, or an ERP migration are the moments this gets bought. A list
   without timing is a list of names.
3. **Draft the first line with an LLM.** One call per company using group
   size, foreign entity count and trigger, so the rep opens the CRM to
   something specific rather than a template.
4. **Push to HubSpot through the API instead of a CSV**, and schedule a weekly
   run so the list maintains itself.

---

## Running it

```bash
pip install requests
python gleif_pipeline_v4.py
```

No API key required. GLEIF is free and open. Expect roughly three minutes;
most of that is deliberate rate-limit backoff.

| File | |
|---|---|
| `gleif_pipeline_v4.py` | Final version. Run this one. |
| `gleif_pipeline_v3.py` | Added status logging and backoff. |
| `gleif_pipeline_v2.py` | Seeded search. Rate-limited without knowing it. |
| `gleif_pipeline.py` | v1. Random sampling, found nothing. Kept on purpose. |
| `arc_targets_scored.csv` | The output. |

The earlier versions are in the repository deliberately. The interesting part
of this project was not the final script, it was finding out that the first
one was lying to me.

---

Rishabh Kashyap · [LinkedIn](https://www.linkedin.com/in/rishabh-kashyap-26b375180/)
