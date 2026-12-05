"""
ARC Intelligence - GTM prospecting pipeline (v2)
--------------------------------------------------
WHAT CHANGED FROM v1, AND WHY

v1 pulled random active German entities from GLEIF and checked each one
for subsidiaries. Result: 0 groups out of 200 companies.

That was not a bug. The calls returned HTTP 200 with "total": 0. The
problem was the sample. Most of Germany's ~240,000 LEIs belong to tiny
entities that only registered because a regulator required it for
securities or derivatives reporting. They are real records of companies
that are not real prospects.

v2 inverts the approach: start from named companies that look like ARC's
market, then verify against GLEIF rather than discover through it.

It also runs ARC's own named customers as a control group. If known
customers come back as multi-entity groups, the targeting hypothesis is
validated against real wins rather than assumed.

Run it with:   python gleif_pipeline_v2.py
"""

import csv
import time
from concurrent.futures import ThreadPoolExecutor

import requests

BASE = "https://api.gleif.org/api/v1"
HEADERS = {"Accept": "application/vnd.api+json"}
WORKERS = 8
OUTPUT = "arc_targets.csv"

# ----------------------------------------------------------------------
# CONTROL GROUP - companies ARC names as customers on its own job posting.
# If these come back as groups, the targeting thesis holds.
# ----------------------------------------------------------------------
CUSTOMERS = [
    "Burmester", "Pfanner", "Ferrotec", "AUCTUS", "GENUI",
]

# ----------------------------------------------------------------------
# SEED LIST - German Mittelstand, family groups and holding companies.
# Add names here to widen the search; that is the main dial on this script.
# ----------------------------------------------------------------------
SEEDS = [
    # Industrial and engineering Mittelstand
    "Würth", "TRUMPF", "Festo", "Miele", "Liebherr", "Knorr-Bremse",
    "Dürr", "Kärcher", "STIHL", "CLAAS", "fischerwerke", "Sennheiser",
    "Carl Zeiss", "SCHOTT", "Heraeus", "Freudenberg", "Phoenix Contact",
    "Weidmüller", "HARTING", "HELLA", "MAHLE", "Brose", "Webasto",
    "ZF Friedrichshafen", "Schaeffler", "Voith", "Krones", "GEA",
    "Jungheinrich", "KION", "Wacker Neuson", "Herrenknecht", "SICK",
    "Pepperl+Fuchs", "Balluff", "Beckhoff", "Lenze", "SEW-EURODRIVE",
    "Pilz", "Rittal", "Hettich", "Hörmann", "Festool", "Metabo",
    # Building, heating, sanitary
    "Viessmann", "Vaillant", "Stiebel Eltron", "Hansgrohe", "Duravit",
    "Villeroy & Boch", "Knauf", "Sto", "Wienerberger",
    # Food and consumer
    "Dr. Oetker", "HARIBO", "Bahlsen", "Storck", "Melitta", "Tchibo",
    "Hochland", "Zentis", "Develey", "Alfred Ritter", "Katjes",
    "Rügenwalder", "PHW", "Bitburger", "Krombacher", "Radeberger",
    # Chemicals, pharma, healthcare
    "Boehringer Ingelheim", "Merck", "Evonik", "LANXESS", "Wacker Chemie",
    "ALTANA", "Brenntag", "FUCHS", "Beiersdorf", "Henkel", "STADA",
    "Fresenius", "B. Braun", "Paul Hartmann", "Ottobock",
    # Retail and consumer brands
    "Otto", "Dirk Rossmann", "dm-drogerie markt", "Fielmann", "Douglas",
    "Deichmann", "HUGO BOSS", "adidas", "PUMA", "Seidensticker",
    # Software and services
    "Bertelsmann", "Axel Springer", "Haufe", "DATEV", "Software",
    "Nemetschek", "CompuGroup", "TeamViewer", "Scout24", "Jenoptik",
    # Listed holding companies that own portfolios of Mittelstand firms
    "INDUS Holding", "GESCO", "AURELIUS", "MUTARES", "Deutsche Beteiligungs",
    # German-speaking private equity
    "EMERAM", "Quadriga Capital", "Paragon Partners", "Odewald",
    "Afinum", "Halder", "Nord Holding", "Orlando", "Perusa", "Maxburg",
]


def search_company(name):
    """Find a German entity in GLEIF by name."""
    params = {
        "filter[entity.legalName]": name,
        "filter[entity.legalAddress.country]": "DE",
        "page[size]": 5,
    }
    try:
        r = requests.get(f"{BASE}/lei-records", params=params,
                         headers=HEADERS, timeout=30)
        if r.status_code != 200:
            return []
        out = []
        for d in r.json().get("data", []):
            entity = d["attributes"]["entity"]
            addr = entity.get("legalAddress") or {}
            out.append({
                "seed": name,
                "lei": d["id"],
                "name": entity["legalName"]["name"],
                "legal_form": (entity.get("legalForm") or {}).get("id", ""),
                "city": addr.get("city", ""),
            })
        return out
    except requests.RequestException:
        return []


def count_children(company):
    """Ask GLEIF how many direct subsidiaries this entity has."""
    url = f"{BASE}/lei-records/{company['lei']}/direct-children"
    try:
        r = requests.get(url, headers=HEADERS, timeout=30)
        if r.status_code != 200:
            company["subsidiaries"] = -1          # -1 means the call failed
            company["subsidiary_names"] = ""
            return company
        payload = r.json()
        data = payload.get("data", [])
        total = (payload.get("meta", {}).get("pagination", {}) or {}).get("total", len(data))
        company["subsidiaries"] = total
        company["subsidiary_names"] = "; ".join(
            d["attributes"]["entity"]["legalName"]["name"] for d in data[:5]
        )
    except requests.RequestException:
        company["subsidiaries"] = -1
        company["subsidiary_names"] = ""
    return company


def run(names, label):
    print(f"\n{label}: searching {len(names)} names in GLEIF")

    found = []
    with ThreadPoolExecutor(max_workers=WORKERS) as pool:
        for hits in pool.map(search_company, names):
            found.extend(hits)

    matched_seeds = {c["seed"] for c in found}
    missing = [n for n in names if n not in matched_seeds]
    print(f"  {len(matched_seeds)}/{len(names)} names matched, "
          f"{len(found)} entities to check")

    checked = []
    with ThreadPoolExecutor(max_workers=WORKERS) as pool:
        for i, c in enumerate(pool.map(count_children, found), 1):
            checked.append(c)
            if i % 50 == 0:
                print(f"  checked {i}/{len(found)}")

    groups = [c for c in checked if c["subsidiaries"] > 0]
    groups.sort(key=lambda c: c["subsidiaries"], reverse=True)
    return groups, checked, missing


def main():
    start = time.time()

    # ---- control group: ARC's own named customers ----
    cust_groups, cust_checked, cust_missing = run(CUSTOMERS, "CONTROL GROUP (ARC's named customers)")

    print("\n  Control group results:")
    for c in cust_groups:
        print(f"    {c['subsidiaries']:>4}  {c['name'][:50]}")
    if cust_missing:
        print(f"    not found in GLEIF: {', '.join(cust_missing)}")

    # ---- the actual prospect list ----
    groups, checked, missing = run(SEEDS, "PROSPECT SEARCH (German Mittelstand seeds)")

    for g in groups:
        n = g["subsidiaries"]
        g["why_arc"] = (
            f"{n} direct {'subsidiary' if n == 1 else 'subsidiaries'}, "
            f"so {n + 1} sets of books to consolidate each month"
        )

    with open(OUTPUT, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=[
            "name", "city", "legal_form", "subsidiaries",
            "subsidiary_names", "why_arc", "seed", "lei",
        ])
        w.writeheader()
        w.writerows(groups)

    elapsed = time.time() - start
    failed = sum(1 for c in checked if c["subsidiaries"] == -1)
    hit_rate = (len(groups) / len(checked) * 100) if checked else 0

    print("\n" + "=" * 56)
    print("RESULTS")
    print("=" * 56)
    print(f"  Seed names searched      : {len(SEEDS)}")
    print(f"  Names not found in GLEIF : {len(missing)}")
    print(f"  Entities checked         : {len(checked)}")
    print(f"  Multi-entity groups      : {len(groups)}")
    print(f"  Hit rate                 : {hit_rate:.1f}%")
    print(f"  Failed calls             : {failed}")
    print(f"  Largest group            : {groups[0]['subsidiaries'] if groups else 0} subsidiaries")
    print(f"  Run time                 : {elapsed:.0f} seconds")
    print(f"  Written to               : {OUTPUT}")
    print("=" * 56)
    print("\n  (v1, pulling random German entities, found 0 groups in 200 companies)")

    print("\nTop 15 targets:\n")
    for g in groups[:15]:
        print(f"  {g['subsidiaries']:>4}  {g['name'][:48]:<48} {g['city']}")

    if missing:
        print(f"\nSeeds with no GLEIF match ({len(missing)}):")
        print("  " + ", ".join(missing))
    print()


if __name__ == "__main__":
    main()
