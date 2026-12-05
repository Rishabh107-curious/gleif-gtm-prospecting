"""
ARC Intelligence - GTM prospecting pipeline (v3)
--------------------------------------------------
THE THREE VERSIONS, AND WHAT EACH ONE TAUGHT ME

v1  Pulled random active German entities from GLEIF, checked each for
    subsidiaries. Found 0 groups in 200 companies. I assumed this was a
    sampling problem: most German LEIs belong to micro-entities that
    registered only to satisfy a reporting rule.

v2  Inverted the approach. Started from ~120 named German Mittelstand
    firms, family groups, listed holding companies and PE houses, and
    used GLEIF to verify rather than discover. Found 15 multi-entity
    groups, including MAHLE (84 subsidiaries) and Dürr (69).
    BUT: 358 of 458 calls failed silently. The hit rate was measured
    against calls that never completed, so it was meaningless.

v3  Fixes the measurement before the method. Every HTTP status is
    recorded and reported, failed calls are retried with exponential
    backoff, and concurrency is reduced. The honest lesson from v1 is
    that I could not distinguish "no subsidiaries" from "request
    failed", so the conclusion I drew from it was not supported by the
    data I had.

Run it with:   python gleif_pipeline_v3.py
"""

import csv
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

import requests

BASE = "https://api.gleif.org/api/v1"
HEADERS = {"Accept": "application/vnd.api+json"}
OUTPUT = "arc_targets.csv"

WORKERS = 3          # was 8 in v2, which GLEIF throttled
PAUSE = 0.15         # polite gap between requests
MAX_RETRIES = 4      # on 429 / 5xx, back off and try again

STATUS_COUNTS = Counter()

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
    """GET with retry and backoff. Records every status code it sees."""
    delay = 1.0
    for attempt in range(MAX_RETRIES):
        try:
            r = requests.get(url, params=params, headers=HEADERS, timeout=30)
            STATUS_COUNTS[r.status_code] += 1
            if r.status_code == 200:
                time.sleep(PAUSE)
                return r
            if r.status_code in (429, 500, 502, 503, 504):
                time.sleep(delay)
                delay *= 2                      # 1s, 2s, 4s, 8s
                continue
            return None                          # a real error, don't retry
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


def count_children(company):
    r = get(f"{BASE}/lei-records/{company['lei']}/direct-children")
    if r is None:
        company["subsidiaries"] = None            # None = we do not know
        company["subsidiary_names"] = ""
        return company
    payload = r.json()
    data = payload.get("data", [])
    total = (payload.get("meta", {}).get("pagination", {}) or {}).get("total", len(data))
    company["subsidiaries"] = total
    company["subsidiary_names"] = "; ".join(
        d["attributes"]["entity"]["legalName"]["name"] for d in data[:5]
    )
    return company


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
            if i % 50 == 0:
                ok = sum(1 for x in checked if x["subsidiaries"] is not None)
                print(f"  checked {i}/{len(found)}  ({ok} successful)")

    ok = [c for c in checked if c["subsidiaries"] is not None]
    groups = sorted([c for c in ok if c["subsidiaries"] > 0],
                    key=lambda c: c["subsidiaries"], reverse=True)
    return groups, ok, checked, missing


def main():
    start = time.time()

    cg, cg_ok, cg_all, cg_missing = run(CUSTOMERS, "CONTROL GROUP (ARC's named customers)")
    print("\n  Control group: are ARC's own customers multi-entity groups?")
    for c in cg:
        print(f"    {c['subsidiaries']:>4}  {c['name'][:50]}")
    if not cg:
        print("    none with recorded subsidiaries")
    if cg_missing:
        print(f"    no GLEIF match: {', '.join(cg_missing)}")

    groups, ok, checked, missing = run(SEEDS, "PROSPECT SEARCH (German Mittelstand seeds)")

    for g in groups:
        n = g["subsidiaries"]
        g["why_arc"] = (f"{n} direct {'subsidiary' if n == 1 else 'subsidiaries'}, "
                        f"so {n + 1} sets of books to consolidate each month")

    with open(OUTPUT, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=[
            "name", "city", "legal_form", "subsidiaries",
            "subsidiary_names", "why_arc", "seed", "lei"])
        w.writeheader()
        w.writerows(groups)

    elapsed = time.time() - start
    unknown = len(checked) - len(ok)
    hit_rate = (len(groups) / len(ok) * 100) if ok else 0

    print("\n" + "=" * 58)
    print("RESULTS")
    print("=" * 58)
    print(f"  Seed names searched        : {len(SEEDS)}")
    print(f"  Names not found in GLEIF   : {len(missing)}")
    print(f"  Entities checked           : {len(checked)}")
    print(f"  Checks that succeeded      : {len(ok)}")
    print(f"  Checks still unresolved    : {unknown}")
    print(f"  Multi-entity groups        : {len(groups)}")
    print(f"  Hit rate (of successful)   : {hit_rate:.1f}%")
    print(f"  Largest group              : {groups[0]['subsidiaries'] if groups else 0} subsidiaries")
    print(f"  Run time                   : {elapsed:.0f} seconds")
    print(f"  Written to                 : {OUTPUT}")
    print("-" * 58)
    print("  HTTP responses seen:")
    for code, n in sorted(STATUS_COUNTS.items(), key=lambda kv: str(kv[0])):
        print(f"    {code}: {n}")
    print("=" * 58)

    print("\nTop 20 targets:\n")
    for g in groups[:20]:
        print(f"  {g['subsidiaries']:>4}  {g['name'][:46]:<46} {g['city']}")

    if missing:
        print(f"\nNo GLEIF match ({len(missing)}): " + ", ".join(missing))
    print()


if __name__ == "__main__":
    main()
