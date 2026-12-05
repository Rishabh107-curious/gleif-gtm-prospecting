"""
ARC Intelligence - GTM prospecting pipeline (v4, final)
--------------------------------------------------------
THE FOUR VERSIONS

v1  Random German entities from GLEIF -> 0 groups in 200 companies.
    I blamed sampling. I could not actually tell, because failed calls
    and empty results looked identical in my code.

v2  Seeded from ~120 named German Mittelstand firms instead -> 15 groups.
    But 358 of 458 calls failed silently, so the number meant nothing.

v3  Instrumented every HTTP status, cut concurrency, added backoff.
    GLEIF had returned 198 x HTTP 429. With that fixed: 452 of 458 calls
    succeeded and the same seeds produced 66 groups, not 15.

v4  Adds the judgement layer. A list sorted purely by subsidiary count
    puts adidas and Beiersdorf at the top. ARC sells to the mid-market,
    so that list is useless to a BDR. This version scores each company
    on fit rather than size, and separates the targets worth calling
    from the ones that only look impressive.

KNOWN LIMITATION, FOUND BY TESTING
    None of ARC's five named customers (Burmester, Pfanner, Ferrotec,
    AUCTUS, GENUI) appear in GLEIF as multi-entity groups. Listed
    companies report group structure because regulation requires it;
    private Mittelstand firms largely do not. GLEIF is therefore strong
    for verifying a known company and weak for discovering ARC's actual
    ICP. See NEXT STEPS at the bottom of this file.

Run it with:   python gleif_pipeline_v4.py
"""

import csv
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

import requests

BASE = "https://api.gleif.org/api/v1"
HEADERS = {"Accept": "application/vnd.api+json"}
OUTPUT = "arc_targets_scored.csv"

WORKERS = 3
PAUSE = 0.15
MAX_RETRIES = 4

STATUS_COUNTS = Counter()

# ----------------------------------------------------------------------
# SCORING - where the sales judgement lives
#
# ARC's product consolidates finance data across entities. The pain is
# real once there are several sets of books, but a DAX corporate already
# runs SAP Group Reporting and has a 40-person finance function. The
# sweet spot is a group big enough to hurt and small enough to move fast.
# ----------------------------------------------------------------------
SWEET_SPOT = range(3, 41)     # 3 to 40 subsidiaries
SMALL = range(1, 3)           # 1 to 2
# anything above 40 is treated as likely-enterprise


def tier_for(n):
    if n in SWEET_SPOT:
        return "A - sweet spot"
    if n in SMALL:
        return "C - small group"
    return "B - likely enterprise"


CUSTOMERS = ["Burmester", "Pfanner", "Ferrotec", "AUCTUS", "GENUI"]

SEEDS = [
    "Würth", "TRUMPF", "Festo", "Miele", "Liebherr", "Knorr-Bremse",
    "Dürr", "Kärcher", "STIHL", "CLAAS", "fischerwerke", "Sennheiser",
    "Carl Zeiss", "SCHOTT", "Heraeus", "Freudenberg", "Phoenix Contact",
    "Weidmüller", "HARTING", "HELLA", "MAHLE", "Brose", "Webasto",
    "ZF Friedrichshafen", "Schaeffler", "Voith", "Krones", "GEA",
    "Jungheinrich", "KION", "Wacker Neuson", "Herrenknecht", "SICK",
    "Pepperl+Fuchs", "Balluff", "Beckhoff", "Lenze", "SEW-EURODRIVE",
    "Pilz", "Rittal", "Hettich", "Hörmann", "Festool",
    "Viessmann", "Vaillant", "Stiebel Eltron", "Hansgrohe", "Duravit",
    "Villeroy & Boch", "Knauf", "Sto", "Wienerberger",
    "Dr. Oetker", "HARIBO", "Bahlsen", "Storck", "Melitta", "Tchibo",
    "Hochland", "Zentis", "Develey", "Alfred Ritter", "Katjes",
    "Rügenwalder", "PHW", "Bitburger", "Krombacher", "Radeberger",
    "Boehringer Ingelheim", "Merck", "Evonik", "LANXESS", "Wacker Chemie",
    "ALTANA", "Brenntag", "FUCHS", "Beiersdorf", "Henkel", "STADA",
    "Fresenius", "B. Braun", "Paul Hartmann", "Ottobock",
    "Otto", "Dirk Rossmann", "dm-drogerie markt", "Fielmann", "Douglas",
    "Deichmann", "HUGO BOSS", "adidas", "PUMA", "Seidensticker",
    "Bertelsmann", "Axel Springer", "Haufe", "DATEV", "Software",
    "Nemetschek", "CompuGroup", "TeamViewer", "Scout24", "Jenoptik",
    "INDUS Holding", "GESCO", "AURELIUS", "MUTARES", "Deutsche Beteiligungs",
    "EMERAM", "Quadriga Capital", "Odewald", "Afinum", "Halder",
    "Nord Holding", "Orlando", "Perusa", "Maxburg",
]


def get(url, params=None):
    delay = 1.0
    for _ in range(MAX_RETRIES):
        try:
            r = requests.get(url, params=params, headers=HEADERS, timeout=30)
            STATUS_COUNTS[r.status_code] += 1
            if r.status_code == 200:
                time.sleep(PAUSE)
                return r
            if r.status_code in (429, 500, 502, 503, 504):
                time.sleep(delay)
                delay *= 2
                continue
            return None
        except requests.RequestException:
            STATUS_COUNTS["exception"] += 1
            time.sleep(delay)
            delay *= 2
    return None


def search_company(name):
    r = get(f"{BASE}/lei-records", {
        "filter[entity.legalName]": name,
        "filter[entity.legalAddress.country]": "DE",
        "page[size]": 5,
    })
    if r is None:
        return []
    out = []
    for d in r.json().get("data", []):
        e = d["attributes"]["entity"]
        addr = e.get("legalAddress") or {}
        out.append({
            "seed": name,
            "lei": d["id"],
            "name": e["legalName"]["name"],
            "legal_form": (e.get("legalForm") or {}).get("id", ""),
            "city": addr.get("city", ""),
        })
    return out


def count_children(c):
    r = get(f"{BASE}/lei-records/{c['lei']}/direct-children")
    if r is None:
        c["subsidiaries"] = None
        c["subsidiary_names"] = ""
        c["foreign_subsidiaries"] = 0
        return c
    payload = r.json()
    data = payload.get("data", [])
    total = (payload.get("meta", {}).get("pagination", {}) or {}).get("total", len(data))

    # How many of the visible subsidiaries sit outside Germany?
    # Cross-border entities mean more currencies and more local GAAP,
    # which makes the monthly close harder and ARC more valuable.
    foreign = 0
    for d in data:
        addr = (d["attributes"]["entity"].get("legalAddress") or {})
        if addr.get("country") and addr["country"] != "DE":
            foreign += 1

    c["subsidiaries"] = total
    c["foreign_subsidiaries"] = foreign
    c["subsidiary_names"] = "; ".join(
        d["attributes"]["entity"]["legalName"]["name"] for d in data[:5])
    return c


def run(names, label):
    print(f"\n{label}: {len(names)} names")
    found = []
    with ThreadPoolExecutor(max_workers=WORKERS) as pool:
        for hits in pool.map(search_company, names):
            found.extend(hits)
    matched = {c["seed"] for c in found}
    missing = [n for n in names if n not in matched]
    print(f"  {len(matched)}/{len(names)} matched -> {len(found)} entities to check")

    checked = []
    with ThreadPoolExecutor(max_workers=WORKERS) as pool:
        for i, c in enumerate(pool.map(count_children, found), 1):
            checked.append(c)
            if i % 100 == 0:
                print(f"  checked {i}/{len(found)}")
    ok = [c for c in checked if c["subsidiaries"] is not None]
    groups = [c for c in ok if c["subsidiaries"] > 0]
    return groups, ok, checked, missing


def main():
    start = time.time()

    cg, _, _, cg_missing = run(CUSTOMERS, "CONTROL GROUP (ARC's named customers)")
    print(f"  -> {len(cg)} of ARC's own customers appear as groups in GLEIF")
    if cg_missing:
        print(f"  -> no GLEIF record at all: {', '.join(cg_missing)}")

    groups, ok, checked, missing = run(SEEDS, "PROSPECT SEARCH")

    for g in groups:
        n = g["subsidiaries"]
        g["tier"] = tier_for(n)
        reason = (f"{n} direct {'subsidiary' if n == 1 else 'subsidiaries'}, "
                  f"so {n + 1} sets of books to consolidate each month")
        if g["foreign_subsidiaries"]:
            reason += (f"; at least {g['foreign_subsidiaries']} outside Germany, "
                       f"so multiple currencies and local reporting rules")
        g["why_arc"] = reason

    # Sweet spot first, then by size inside each tier
    groups.sort(key=lambda c: (c["tier"], -c["subsidiaries"]))

    with open(OUTPUT, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=[
            "tier", "name", "city", "legal_form", "subsidiaries",
            "foreign_subsidiaries", "why_arc", "subsidiary_names", "seed", "lei"])
        w.writeheader()
        w.writerows(groups)

    elapsed = time.time() - start
    tiers = Counter(g["tier"] for g in groups)
    a_list = [g for g in groups if g["tier"].startswith("A")]

    print("\n" + "=" * 60)
    print("RESULTS")
    print("=" * 60)
    print(f"  Entities checked           : {len(checked)}")
    print(f"  Checks that succeeded      : {len(ok)}")
    print(f"  Multi-entity groups        : {len(groups)}")
    print(f"  Hit rate (of successful)   : {len(groups)/len(ok)*100:.1f}%")
    print(f"  Run time                   : {elapsed:.0f} seconds")
    print(f"  Written to                 : {OUTPUT}")
    print("-" * 60)
    for t in sorted(tiers):
        print(f"  {t:<24}: {tiers[t]}")
    print("-" * 60)
    print("  HTTP responses seen:")
    for code, n in sorted(STATUS_COUNTS.items(), key=lambda kv: str(kv[0])):
        print(f"    {code}: {n}")
    print("=" * 60)

    print(f"\nTHE CALL LIST - tier A, {len(a_list)} companies a BDR should phone:\n")
    for g in a_list[:25]:
        flag = f" ({g['foreign_subsidiaries']} abroad)" if g["foreign_subsidiaries"] else ""
        print(f"  {g['subsidiaries']:>3}  {g['name'][:44]:<44} {g['city'][:18]:<18}{flag}")

    print("\nDeprioritised as likely enterprise (big, but already have a solution):")
    for g in [x for x in groups if x["tier"].startswith("B")][:8]:
        print(f"  {g['subsidiaries']:>3}  {g['name'][:44]}")
    print()


# ----------------------------------------------------------------------
# NEXT STEPS, if this ran for another week
#
# 1. Replace GLEIF as the discovery source. A company that files a
#    Konzernabschluss (consolidated financial statement) in the German
#    Bundesanzeiger is, by definition, a group with a consolidation
#    burden. That is a direct signal of ARC's pain, it is public, and it
#    covers private Mittelstand firms that GLEIF misses entirely.
#    Keep GLEIF for verification and group-size enrichment.
#
# 2. Add a trigger layer: a new CFO or Head of Finance, a recent
#    acquisition, or an ERP migration are the moments this gets bought.
#
# 3. Add the message draft. One call to an LLM per company, using the
#    group size, the foreign subsidiary count and the trigger, so the
#    BDR opens HubSpot to a first line that is already specific.
#
# 4. Push to HubSpot via API rather than CSV, and schedule a weekly run
#    so the list maintains itself.
# ----------------------------------------------------------------------

if __name__ == "__main__":
    main()
