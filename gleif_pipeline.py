"""
ARC Intelligence - GTM prospecting pipeline
--------------------------------------------------
Finds German companies that are multi-entity groups, which is ARC's
ideal customer: a parent with subsidiaries has several sets of books to
consolidate every month, which is the pain ARC sells into.

Source: GLEIF, the official global register of legal entities.
Free, no API key, no sign-up.

How it works:
  1. Pull a batch of active German legal entities from GLEIF.
  2. For each one, ask GLEIF whether it has direct subsidiaries.
  3. Keep only the ones that do. Those are the multi-entity groups.
  4. Write them to arc_targets.csv, sorted by group size.

Run it with:   python gleif_pipeline.py
"""

import csv
import time
from concurrent.futures import ThreadPoolExecutor

import requests

# ----------------------------------------------------------------------
# CONFIG - these are the numbers to change when you want a bigger run
# ----------------------------------------------------------------------
PAGES = 2          # how many pages of companies to pull
PAGE_SIZE = 100    # companies per page (GLEIF allows up to 200)
WORKERS = 8        # how many subsidiary checks to run at the same time
OUTPUT = "arc_targets.csv"

BASE = "https://api.gleif.org/api/v1/lei-records"
HEADERS = {"Accept": "application/vnd.api+json"}


def fetch_german_companies(pages, page_size):
    """Step 1: pull active German legal entities from GLEIF."""
    companies = []
    for page in range(1, pages + 1):
        params = {
            "filter[entity.legalAddress.country]": "DE",
            "filter[entity.status]": "ACTIVE",
            "page[size]": page_size,
            "page[number]": page,
        }
        r = requests.get(BASE, params=params, headers=HEADERS, timeout=30)
        r.raise_for_status()
        for item in r.json().get("data", []):
            entity = item["attributes"]["entity"]
            addr = entity.get("legalAddress") or {}
            companies.append({
                "lei": item["id"],
                "name": entity["legalName"]["name"],
                "legal_form": (entity.get("legalForm") or {}).get("id", ""),
                "city": addr.get("city", ""),
                "postal_code": addr.get("postalCode", ""),
            })
        print(f"  page {page}: {len(companies)} companies so far")
        time.sleep(0.2)
    return companies


def count_subsidiaries(company):
    """Step 2: ask GLEIF how many direct subsidiaries this company has."""
    url = f"{BASE}/{company['lei']}/direct-children"
    try:
        r = requests.get(url, headers=HEADERS, timeout=30)
        if r.status_code != 200:
            company["subsidiaries"] = 0
            company["subsidiary_names"] = ""
            return company
        payload = r.json()
        data = payload.get("data", [])
        total = (payload.get("meta", {}).get("pagination", {}) or {}).get("total", len(data))
        names = [
            d["attributes"]["entity"]["legalName"]["name"]
            for d in data[:5]
        ]
        company["subsidiaries"] = total
        company["subsidiary_names"] = "; ".join(names)
    except requests.RequestException:
        company["subsidiaries"] = 0
        company["subsidiary_names"] = ""
    return company


def main():
    start = time.time()

    print(f"\nStep 1: pulling {PAGES * PAGE_SIZE} German companies from GLEIF")
    companies = fetch_german_companies(PAGES, PAGE_SIZE)
    print(f"  got {len(companies)} companies\n")

    print(f"Step 2: checking each one for subsidiaries ({WORKERS} at a time)")
    checked = []
    with ThreadPoolExecutor(max_workers=WORKERS) as pool:
        for i, result in enumerate(pool.map(count_subsidiaries, companies), 1):
            checked.append(result)
            if i % 25 == 0:
                hits = sum(1 for c in checked if c["subsidiaries"] > 0)
                print(f"  checked {i}/{len(companies)} - {hits} groups found")

    print("\nStep 3: keeping only the multi-entity groups")
    groups = [c for c in checked if c["subsidiaries"] > 0]
    groups.sort(key=lambda c: c["subsidiaries"], reverse=True)

    # Step 4: a plain-English reason each one is worth a call
    for g in groups:
        n = g["subsidiaries"]
        g["why_arc"] = (
            f"{n} direct {'subsidiary' if n == 1 else 'subsidiaries'}, "
            f"so {n + 1} sets of books to consolidate each month"
        )

    with open(OUTPUT, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=[
            "name", "city", "postal_code", "legal_form",
            "subsidiaries", "subsidiary_names", "why_arc", "lei",
        ])
        writer.writeheader()
        writer.writerows(groups)

    # ------------------------------------------------------------------
    # The numbers to put in the write-up
    # ------------------------------------------------------------------
    elapsed = time.time() - start
    checked_n = len(checked)
    hit_rate = (len(groups) / checked_n * 100) if checked_n else 0

    print("\n" + "=" * 52)
    print("RESULTS")
    print("=" * 52)
    print(f"  Companies checked      : {checked_n}")
    print(f"  Multi-entity groups    : {len(groups)}")
    print(f"  Hit rate               : {hit_rate:.1f}%")
    print(f"  Largest group          : {groups[0]['subsidiaries'] if groups else 0} subsidiaries")
    print(f"  Run time               : {elapsed:.0f} seconds")
    print(f"  Written to             : {OUTPUT}")
    print("=" * 52)

    print("\nTop 10 targets:\n")
    for g in groups[:10]:
        print(f"  {g['subsidiaries']:>3}  {g['name'][:45]:<45} {g['city']}")
    print()


if __name__ == "__main__":
    main()
