import argparse
import json
import urllib.parse
import urllib.request
import logging
from src.clients.dnk_client import DNKClient

ENDPOINT = "https://ld.bs.ch/query"

QUERY = """
PREFIX rico: <https://www.ica.org/standards/RiC/ontology#>
PREFIX rdfs: <http://www.w3.org/2000/01/rdf-schema#>
SELECT ?rec ?title ?parentTitle ?history ?identifier ?website ?lodId WHERE {
  ?rec rico:isDirectlyIncludedIn <https://ld.bs.ch/ais/Record/548575> .
  OPTIONAL { ?rec rico:title ?title }
  OPTIONAL { <https://ld.bs.ch/ais/Record/548575> rico:title ?parentTitle }
  OPTIONAL { ?rec rico:history ?history }
  OPTIONAL { ?rec rico:identifier ?identifier }
  OPTIONAL { ?rec rdfs:seeAlso ?website }
  BIND(STRAFTER(STR(?rec), "/Record/") AS ?lodId)
}
ORDER BY ?title
"""

# TOOD: Future-proof me by only defining the UUID
ROOT_PATH = "Regierung und Verwaltung/Präsidialdepartement/Abteilung Kultur/Staatsarchiv"
TOP_COLLECTION = "Archivplan"

# Note: id for base folder is 548575

# Logging configuration
# TODO: Not sure how we want to implement logging so that it works system-wide
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

# TODO:
# - vorherigen inhalt wieder herstellen (ups)


# extracts the first level of subfolders of the staatsarchiv folder structure via SPARQL endpoint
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

def build_upload_structure(query_result: list[dict]) -> list[dict]:
    top_path = f"{ROOT_PATH}/{TOP_COLLECTION}"
     
    collections = []   # path -> entry (dict keeps insertion order, no duplicates)
    
    collections.append({
        "_type": "Collection",
        "label": TOP_COLLECTION,
        "inCollection": ROOT_PATH,
    })

    for result in query_result:
        collections.append({
            "_type": "Collection",
            "label": result.get("name"),
            "inCollection": top_path,
            "stereotype" : "stateArchive",
            "description": result.get("description"),
            "title": result.get("identifier"),
            "stateArchiveId" : result.get("lodId"),
            "stateArchiveLink" : result.get("website"),
            "linkedOpenDataLink" : result.get("rec"),
            "readOnly" : True
        })

    with open("collections.json", "w", encoding="utf-8") as f:
        json.dump(collections, f, ensure_ascii=False, indent=2)

    return collections
    

def upload_to_dataspot(assets: list[dict], status: str, client):

    logger.info("Uploading now")

    client.bulk_create_or_update_assets(
        scheme_name=client.scheme_name,
        data=assets,
        operation="REPLACE",
        status = status
    )


def main():

    logger.info("--- ETL Process Start: Staatsarchiv -> Data Catalog ---")
    
    client = DNKClient()

    rows = run_query()

    # One entry per folder; if a field has several values, keep the first.
    folders: dict[str, dict] = {}
    for r in rows:
        uri = r["rec"]["value"]
        entry = folders.setdefault(uri, {
            "rec": uri,
            "lodId": uri.rsplit("/", 1)[-1],
            "name": None,
            "parent_name": None,
            "description": None,
            "identifier": None,
            "website": None,
        })
        for key, var in (
            ("name", "title"),
            ("parent_name", "parentTitle"),
            ("description", "history"),
            ("identifier", "identifier"),
            ("website", "website"),
        ):
            if entry[key] is None and var in r:
                entry[key] = r[var]["value"]

    result = build_upload_structure(list(folders.values()))
    upload_to_dataspot(result, "PUBLISHED", client)


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(filename)s:%(lineno)d %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
        force=True,
        )
    main()
