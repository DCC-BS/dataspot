#!/usr/bin/env python3
"""
List the direct sub-folders of a record in the Staatsarchiv Basel-Stadt
catalogue, with folder name, parent folder name and description (rico:history),
and save them to a JSON file.

Usage:
    python dls_children.py 548575
    python dls_children.py 548575 -o children.json

Only the Python standard library is used.
"""

import argparse
import json
import urllib.parse
import urllib.request

ENDPOINT = "https://ld.bs.ch/query"

QUERY = """
PREFIX rico: <https://www.ica.org/standards/RiC/ontology#>
SELECT ?rec ?title ?parentTitle ?history WHERE {
  ?rec rico:isDirectlyIncludedIn <https://ld.bs.ch/ais/Record/548575> .
  OPTIONAL { ?rec rico:title ?title }
  OPTIONAL { <https://ld.bs.ch/ais/Record/548575> rico:title ?parentTitle }
  OPTIONAL { ?rec rico:history ?history }
}
ORDER BY ?title
"""

# Note: id for base folder is 548575


# extracts the forst level of subfolders of the staatsarchiv folder structure via SPARQL endpoint
def run_query() -> list[dict]:
    data = urllib.parse.urlencode({"query": QUERY}).encode()
    req = urllib.request.Request(
        ENDPOINT,
        data=data,
        headers={
            "Accept": "application/sparql-results+json",
            "Content-Type": "application/x-www-form-urlencoded",
            "User-Agent": "dls-children-export/1.0",
        },
    )
    with urllib.request.urlopen(req, timeout=60) as resp:
        return json.load(resp)["results"]["bindings"]


def main():

    rows = run_query()

    # One entry per folder; if a field has several values, keep the first.
    folders: dict[str, dict] = {}
    for r in rows:
        uri = r["rec"]["value"]
        entry = folders.setdefault(uri, {
            "id": uri.rsplit("/", 1)[-1],
            "name": None,
            "parent_name": None,
            "description": None,
        })
        for key, var in (("name", "title"), ("parent_name", "parentTitle"), ("description", "history")):
            if entry[key] is None and var in r:
                entry[key] = r[var]["value"]

    result = list(folders.values())
    out = f"children_548575.json"
    with open(out, "w", encoding="utf-8") as f:
        json.dump(result, f, ensure_ascii=False, indent=2)
    print(f"Saved {len(result)} folder(s) to {out}")


if __name__ == "__main__":
    main()
