import datetime
import logging
import os
import uuid
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Set, Tuple

import pytest

import config
from scripts.sync_law_fedlex_domestic import sync_law_fedlex_domestic
from src.law_fedlex_helpers import (
    WRITE_STATUS,
    fetch_active_laws_from_fedlex,
    normalize_systematic_number,
    parse_articles_from_fedlex_xml,
)
from src.clients.dnk_client import DNKClient
from src.clients.law_client import LAWClient
from src.clients.helpers import coerce_utc_midnight_ms, parse_iso_date_utc_midnight_ms, url_join
from src.common import requests_delete, requests_get, requests_post
from src.dataspot_dataset import OGDDataset


pytestmark = [pytest.mark.integration]

ASSET_TYPE_ENDPOINTS = {
    "enumerations": "enumerations",
    "literals": "literals",
    "datasets": "datasets",
    "collections": "collections",
    "derivations": "derivations",
}


def _bool_env(name: str, default: bool = False) -> bool:
    value = os.getenv(name)
    if value is None:
        return default
    return value.strip().lower() in {"1", "true", "yes", "on"}


def _sql_quote(value: str) -> str:
    return value.replace("'", "''")


def _now_compact() -> str:
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%d%H%M%S")


def _uuid8() -> str:
    return uuid.uuid4().hex[:8]


def _namespace() -> str:
    return f"IT-LAW-{_now_compact()}-{_uuid8()}"


def _obsolete_systematic_number(namespace: str) -> str:
    return f"9999.IT.{namespace}"


@dataclass
class CleanupItem:
    asset_type: str
    asset_id: str


@dataclass
class CleanupManager:
    namespace: str
    law_client: LAWClient
    skip_cleanup: bool
    stack: List[CleanupItem] = field(default_factory=list)

    def register(self, asset_type: str, asset_id: str) -> None:
        self.stack.append(CleanupItem(asset_type=asset_type, asset_id=asset_id))

    def cleanup(self) -> None:
        if self.skip_cleanup:
            kept_ids = [f"{item.asset_type}:{item.asset_id}" for item in self.stack]
            logging.info(
                "LAW integration cleanup skipped for namespace=%s retained=%s",
                self.namespace,
                kept_ids,
            )
            return

        for item in reversed(self.stack):
            endpoint_name = ASSET_TYPE_ENDPOINTS.get(item.asset_type)
            if not endpoint_name:
                logging.error(
                    "Unknown cleanup asset type=%s id=%s", item.asset_type, item.asset_id
                )
                continue

            endpoint = url_join(
                "rest",
                config.database_name,
                endpoint_name,
                item.asset_id,
                leading_slash=True,
            )
            full_url = url_join(config.base_url, endpoint)
            try:
                requests_delete(
                    full_url,
                    headers=self.law_client.auth.get_headers(),
                    silent_status_codes=[404, 410],
                )
                logging.info("Cleanup deleted %s id=%s", item.asset_type, item.asset_id)
            except Exception as exc:
                logging.error(
                    "Cleanup failed for %s id=%s error=%s",
                    item.asset_type,
                    item.asset_id,
                    str(exc),
                )


@pytest.fixture(scope="session")
def law_client() -> LAWClient:
    if config.database_name != config.test_database_name:
        raise AssertionError(
            "Integration tests must run against test DB only. "
            f"database_name={config.database_name}, test_database_name={config.test_database_name}"
        )
    if config.database_name == config.database_name_prod:
        raise AssertionError(
            "Integration tests cannot run against production DB. "
            f"database_name={config.database_name}, database_name_prod={config.database_name_prod}"
        )
    client = LAWClient()
    logging.info("Initialized LAWClient for DB=%s", config.database_name)
    return client


@pytest.fixture(scope="session")
def law_collection_uuid(law_client: LAWClient) -> str:
    collection_uuid = law_client.resolve_collection_uuid_by_label(
        config.law_ch_collection_label
    )
    logging.info("Resolved LAW collection uuid=%s", collection_uuid)
    return collection_uuid


@pytest.fixture(scope="session")
def dnk_client() -> DNKClient:
    client = DNKClient()
    logging.info("Initialized DNKClient for DB=%s", config.database_name)
    return client


@pytest.fixture(scope="function")
def test_namespace() -> str:
    value = _namespace()
    logging.info("Created test namespace=%s", value)
    return value


@pytest.fixture(scope="function")
def cleanup_manager(test_namespace: str, law_client: LAWClient):
    manager = CleanupManager(
        namespace=test_namespace,
        law_client=law_client,
        skip_cleanup=_bool_env("LAW_TEST_SKIP_CLEANUP", default=False),
    )
    yield manager
    manager.cleanup()


@pytest.fixture(scope="session")
def fedlex_live_sample() -> Dict[str, Any]:
    sample = select_live_fedlex_law(require_paragraphs=False)
    logging.info(
        "Loaded Fedlex sample systematic_number=%s", sample.get("systematic_number", "")
    )
    return sample

def select_live_fedlex_law(require_paragraphs: bool = True) -> Dict[str, Any]:
    # CH sync uses SPARQL title_de for labels when present; otherwise label is "SR {systematic_number}".
    laws = fetch_active_laws_from_fedlex(sr_scope="domestic")
    for law in laws:
        systematic_number = normalize_systematic_number(law.get("systematic_number"))
        xml_response = requests_get(url=law.get("xml_url") or "")
        paragraphs = parse_articles_from_fedlex_xml(xml_response.text)
        if not systematic_number:
            continue
        if require_paragraphs and not paragraphs:
            continue
        logging.info("Selected Fedlex law systematic_number=%s", systematic_number)
        return law
    raise AssertionError("No suitable active Fedlex law found")


def _download_law_assets(
    law_client: LAWClient, collection_uuid: str
) -> List[Dict[str, Any]]:
    assets = law_client.download_law_assets_in_collection(collection_uuid)
    logging.info("Downloaded %s scheme assets for assertions", len(assets))
    return assets


def _existing_systematic_numbers(law_client: LAWClient, collection_uuid: str) -> Set[str]:
    result: Set[str] = set()
    for asset in _download_law_assets(law_client, collection_uuid):
        if asset.get("_type") != "ReferenceObject":
            continue
        if asset.get("inCollection") != config.law_ch_collection_label:
            continue
        normalized = normalize_systematic_number(asset.get("systematic_number"))
        if normalized:
            result.add(normalized)
    logging.info("Found %s existing LAW systematic numbers", len(result))
    return result


def _existing_laws_by_systematic_number(
    law_client: LAWClient,
    collection_uuid: str,
) -> Dict[str, Dict[str, Any]]:
    result: Dict[str, Dict[str, Any]] = {}
    for asset in _download_law_assets(law_client, collection_uuid):
        if asset.get("_type") != "ReferenceObject":
            continue
        if asset.get("inCollection") != config.law_ch_collection_label:
            continue
        normalized = normalize_systematic_number(asset.get("systematic_number"))
        if normalized:
            result[normalized] = asset
    logging.info("Built existing LAW map with %s entries", len(result))
    return result


def select_live_fedlex_law_present_in_db(
    law_client: LAWClient,
    collection_uuid: str,
) -> Tuple[Dict[str, Any], Dict[str, Any]]:
    existing_by_number = _existing_laws_by_systematic_number(law_client, collection_uuid)
    laws = fetch_active_laws_from_fedlex(sr_scope="domestic")
    for law in laws:
        systematic_number = normalize_systematic_number(law.get("systematic_number"))
        xml_response = requests_get(url=law.get("xml_url") or "")
        paragraphs = parse_articles_from_fedlex_xml(xml_response.text)
        if not systematic_number:
            continue
        if not paragraphs:
            continue
        existing = existing_by_number.get(systematic_number)
        if not existing:
            continue
        return law, existing
    raise AssertionError("No Fedlex law present in DB with parsable paragraphs found")


def select_live_fedlex_law_absent_in_db(
    law_client: LAWClient, collection_uuid: str
) -> Dict[str, Any]:
    existing_numbers = _existing_systematic_numbers(law_client, collection_uuid)
    laws = fetch_active_laws_from_fedlex(sr_scope="domestic")
    for law in laws:
        systematic_number = normalize_systematic_number(law.get("systematic_number"))
        xml_response = requests_get(url=law.get("xml_url") or "")
        paragraphs = parse_articles_from_fedlex_xml(xml_response.text)
        if not systematic_number or systematic_number in existing_numbers:
            continue
        if not paragraphs:
            continue
        logging.info(
            "Selected Fedlex law absent in DB systematic_number=%s", systematic_number
        )
        return law
    raise AssertionError(
        "No active Fedlex law absent from LAW DB found. This test DB may already be fully synced."
    )


def _find_law_asset_by_systematic_number(
    law_client: LAWClient, collection_uuid: str, systematic_number: str
) -> Optional[Dict[str, Any]]:
    target = normalize_systematic_number(systematic_number)
    for asset in _download_law_assets(law_client, collection_uuid):
        if asset.get("_type") != "ReferenceObject":
            continue
        if asset.get("inCollection") != config.law_ch_collection_label:
            continue
        if normalize_systematic_number(asset.get("systematic_number")) == target:
            return asset
    return None


def _delete_law_and_children_from_db(
    law_client: LAWClient, collection_uuid: str, systematic_number: str
) -> None:
    law = _find_law_asset_by_systematic_number(law_client, collection_uuid, systematic_number)
    if not law:
        raise AssertionError(
            f"Cannot delete law for setup; systematic_number={systematic_number} not found in DB"
        )
    law_id = law.get("id")
    if not law_id:
        raise AssertionError(
            f"Cannot delete law for setup; law has no id for systematic_number={systematic_number}"
        )
    child_literals = query_child_literals(law_client, law_id)
    for literal in child_literals:
        literal_id = str(literal.get("id") or "").strip()
        if not literal_id:
            continue
        law_client.delete_literal(literal_id)
    law_client.delete_reference_object(law_id)
    logging.info(
        "Deleted setup law systematic_number=%s with %s child literals",
        systematic_number,
        len(child_literals),
    )


def _has_deployment_for_law_in_system(
    law_client: LAWClient, law_id: str, system_uuid: str
) -> bool:
    sql = (
        "SELECT COUNT(*) AS cnt "
        "FROM deployedin_view d "
        f"WHERE d.resource_id = '{_sql_quote(law_id)}'::uuid "
        f"AND d.deployed_in = '{_sql_quote(system_uuid)}'::uuid"
    )
    rows = law_client.execute_query_api(sql)
    if not rows:
        return False
    count_raw = rows[0].get("cnt", 0)
    try:
        return int(count_raw) > 0
    except (TypeError, ValueError):
        return False


def _normalized_paragraph_codes_for_law(law: Dict[str, Any]) -> Set[str]:
    xml_response = requests_get(url=law.get("xml_url") or "")
    paragraphs = parse_articles_from_fedlex_xml(xml_response.text)
    if not paragraphs:
        return {"§"}
    return {str(p.get("code") or "").strip().strip(" *") for p in paragraphs}


def _literal_codes_for_parent_label(
    law_client: LAWClient, collection_uuid: str, parent_label: str
) -> Set[str]:
    result: Set[str] = set()
    for asset in _download_law_assets(law_client, collection_uuid):
        if asset.get("_type") != "ReferenceValue":
            continue
        if asset.get("literalOf") != parent_label:
            continue
        time_series = asset.get("timeSeries") or []
        if not time_series:
            continue
        code = str(time_series[0].get("code") or "").strip().strip(" *")
        if code:
            result.add(code)
    return result


def _select_present_law_with_existing_literal(
    law_client: LAWClient,
    collection_uuid: str,
    excluded_systematic_numbers: Optional[Set[str]] = None,
) -> Tuple[Dict[str, Any], Dict[str, Any], Dict[str, str]]:
    excluded = excluded_systematic_numbers or set()
    existing_by_number = _existing_laws_by_systematic_number(law_client, collection_uuid)
    laws = fetch_active_laws_from_fedlex(sr_scope="domestic")
    for law in laws:
        systematic_number = normalize_systematic_number(law.get("systematic_number"))
        if not systematic_number or systematic_number in excluded:
            continue
        existing = existing_by_number.get(systematic_number)
        if not existing:
            continue
        xml_response = requests_get(url=law.get("xml_url") or "")
        paragraphs = parse_articles_from_fedlex_xml(xml_response.text)
        if not paragraphs:
            continue
        first = paragraphs[0]
        target_code = str(first.get("code") or "").strip().strip(" *")
        target_short_text = str(first.get("shortText") or "").strip().strip(" *")
        article_eid = str(first.get("articleEid") or "").strip().strip(" *")
        expression_url = str(law.get("expression") or "").strip()
        original_url_de = expression_url.replace(
            "https://fedlex.data.admin.ch", "https://www.fedlex.admin.ch"
        )
        target_description = f"{original_url_de}#{article_eid}" if original_url_de and article_eid else ""

        law_id = str(existing.get("id") or "").strip()
        if not law_id:
            continue
        parent_label = str(existing.get("label") or "").strip()
        literal_id = None
        for asset in _download_law_assets(law_client, collection_uuid):
            if asset.get("_type") != "ReferenceValue":
                continue
            if str(asset.get("literalOf") or "").strip() != parent_label:
                continue
            time_series = asset.get("timeSeries") or []
            if not time_series:
                continue
            code = str(time_series[0].get("code") or "").strip().strip(" *")
            if code != target_code:
                continue
            literal_id = str(asset.get("id") or "").strip()
            if literal_id:
                break
        if not literal_id:
            continue
        return law, existing, {
            "literal_id": literal_id,
            "code": target_code,
            "shortText": target_short_text,
            "description": target_description,
        }
    raise AssertionError(
        "No present Fedlex law with matching existing literal found"
    )


def _force_parent_xml_url_mismatch(
    law_client: LAWClient, parent_asset: Dict[str, Any]
) -> str:
    law_id = str(parent_asset.get("id") or "").strip()
    systematic_number = normalize_systematic_number(parent_asset.get("systematic_number"))
    current_xml_url = str(parent_asset.get("xml_url") or "").strip()
    if not law_id or not systematic_number or not current_xml_url:
        raise AssertionError(
            "Cannot force xml_url mismatch: parent must have id, systematic_number, and xml_url"
        )

    drifted_xml_url = f"{current_xml_url}#it-drift-{_uuid8()}"
    payload = {
        "_type": "ReferenceObject",
        "label": str(parent_asset.get("label") or "").strip(),
        "description": str(parent_asset.get("description") or "").strip(),
        "title": str(parent_asset.get("title") or "").strip(),
        "customProperties": {
            "legal_form": str(parent_asset.get("legal_form") or "").strip(),
            "short_title": str(parent_asset.get("short_title") or "").strip(),
            "abbreviation": str(parent_asset.get("abbreviation") or "").strip(),
            "systematic_number": systematic_number,
            "xml_url": drifted_xml_url,
        },
    }
    law_client.update_reference_object(law_id=law_id, data=payload, status=WRITE_STATUS)
    logging.info(
        "Forced xml_url mismatch for law_id=%s systematic_number=%s",
        law_id,
        systematic_number,
    )
    return drifted_xml_url


def _force_parent_amendment_date_drift(
    law_client: LAWClient, parent_asset: Dict[str, Any]
) -> None:
    law_id = str(parent_asset.get("id") or "").strip()
    systematic_number = normalize_systematic_number(parent_asset.get("systematic_number"))
    xml_url = str(parent_asset.get("xml_url") or "").strip()
    if not law_id or not systematic_number or not xml_url:
        raise AssertionError(
            "Cannot force amendment_date drift: parent must have id, systematic_number, and xml_url"
        )
    drifted_ms = 946684800000  # 2000-01-01T00:00:00Z; unlikely to be a legitimate Fedlex value
    enactment_date = coerce_utc_midnight_ms(parent_asset.get("enactment_date"))
    payload = {
        "_type": "ReferenceObject",
        "label": str(parent_asset.get("label") or "").strip(),
        "description": str(parent_asset.get("description") or "").strip(),
        "title": str(parent_asset.get("title") or "").strip(),
        "customProperties": {
            "legal_form": str(parent_asset.get("legal_form") or "").strip(),
            "short_title": str(parent_asset.get("short_title") or "").strip(),
            "abbreviation": str(parent_asset.get("abbreviation") or "").strip(),
            "systematic_number": systematic_number,
            "xml_url": xml_url,
            "enactment_date": enactment_date if enactment_date is not None else "",
            "amendment_date": drifted_ms,
        },
    }
    law_client.update_reference_object(law_id=law_id, data=payload, status=WRITE_STATUS)
    logging.info(
        "Forced amendment_date drift for law_id=%s systematic_number=%s",
        law_id,
        systematic_number,
    )


def _literal_short_text(law_client: LAWClient, literal_id: str) -> str:
    literal = get_asset_by_uuid(law_client, "literals", literal_id)
    assert literal is not None, f"Expected literal {literal_id} to exist"
    time_series = literal.get("timeSeries") or []
    assert time_series, f"Expected literal {literal_id} to have timeSeries"
    return str(time_series[0].get("shortText") or "").strip()


def create_test_parent(
    law_client: LAWClient,
    collection_uuid: str,
    systematic_number: str,
    title: str,
    namespace: str,
) -> Dict[str, Any]:
    xml_url = f"https://fedlex.data.admin.ch/eli/cc/{systematic_number}/xml"
    payload = {
        "_type": "ReferenceObject",
        "label": f"{namespace} SG {systematic_number} - {title}",
        "description": "",
        "title": namespace,
        "customProperties": {
            "systematic_number": systematic_number,
            "xml_url": xml_url,
        },
    }
    parent = law_client.create_reference_object(
        collection_uuid=collection_uuid,
        data=payload,
        status=WRITE_STATUS,
    )
    logging.info(
        "Created test parent id=%s systematic_number=%s",
        parent.get("id"),
        systematic_number,
    )
    return parent


def create_test_literal(
    law_client: LAWClient,
    parent_id: str,
    code: str,
    short_text: str,
) -> Dict[str, Any]:
    payload = {
        "_type": "ReferenceValue",
        "timeSeries": [
            {
                "code": code,
                "shortText": short_text,
                "validFrom": -2208988800000,
                "validTo": 32503593600000,
            }
        ],
    }
    literal = law_client.create_reference_value(
        law_id=parent_id,
        data=payload,
        status=WRITE_STATUS,
    )
    logging.info("Created test literal id=%s code=%s", literal.get("id"), code)
    return literal


def create_disposable_target_asset(
    dnk_client: DNKClient, namespace: str
) -> Dict[str, Any]:
    collection_payload = {"_type": "Collection", "label": f"{namespace}-dataset-collection"}
    collection_endpoint = f"/rest/{config.database_name}/schemes/{config.dnk_scheme_name}/collections"
    target_collection = dnk_client._create_asset(
        endpoint=collection_endpoint, data=collection_payload, status="PUBLISHED"
    )
    collection_id = target_collection.get("id")
    if not collection_id:
        raise ValueError("Dataset target collection create response missing id")

    dataset_obj = OGDDataset(
        name=f"{namespace} Test Dataset",
        datenportal_identifikation=f"tmp-{namespace}",
    )
    dataset_payload = dataset_obj.to_json()
    dataset_payload["inCollection"] = collection_id
    dataset_endpoint = url_join(
        "rest",
        config.database_name,
        "collections",
        collection_id,
        "datasets",
        leading_slash=True,
    )
    target_dataset = dnk_client._create_asset(
        endpoint=dataset_endpoint, data=dataset_payload, status="PUBLISHED"
    )
    dataset_id = target_dataset.get("id")
    if not dataset_id:
        raise ValueError("Dataset target create response missing id")

    logging.info(
        "Created disposable dataset target id=%s collection_id=%s",
        dataset_id,
        collection_id,
    )
    return {"id": dataset_id, "collection_id": collection_id}


def create_disposable_derivation(
    law_client: LAWClient,
    dataset_id: str,
    derived_from_id: str,
    qualifier: str = "LAWFUL_BASIS",
) -> Dict[str, Any]:
    url = f"{config.base_url}/rest/{config.database_name}/derivations"
    payload = {
        "_type": "Derivation",
        "derivedTo": dataset_id,
        "derivedFrom": derived_from_id,
        "qualifier": qualifier,
    }
    response = requests_post(
        url=url,
        json=payload,
        headers=law_client.auth.get_headers(),
    )
    result = response.json()
    logging.info(
        "Created derivation id=%s derivedTo=%s derivedFrom=%s qualifier=%s",
        result.get("id"),
        dataset_id,
        derived_from_id,
        qualifier,
    )
    return result


def delete_derivation(law_client: LAWClient, derivation_id: str) -> None:
    url = f"{config.base_url}/rest/{config.database_name}/derivations/{derivation_id}"
    requests_delete(
        url=url,
        headers=law_client.auth.get_headers(),
        silent_status_codes=[404, 410],
    )
    logging.info("Deleted derivation id=%s", derivation_id)


def get_asset_by_uuid(
    law_client: LAWClient, asset_type: str, asset_id: str
) -> Optional[Dict[str, Any]]:
    endpoint_name = ASSET_TYPE_ENDPOINTS.get(asset_type)
    if not endpoint_name:
        raise ValueError(f"Unknown asset_type '{asset_type}'")
    url = f"{config.base_url}/rest/{config.database_name}/{endpoint_name}/{asset_id}"
    response = requests_get(
        url=url,
        headers=law_client.auth.get_headers(),
        silent_status_codes=[404, 410],
    )
    body = response.json()
    if response.status_code in (404, 410):
        logging.info("%s id=%s not found (status=%s)", asset_type, asset_id, response.status_code)
        return None
    logging.info("Fetched %s id=%s", asset_type, asset_id)
    return body


def query_child_literals(law_client: LAWClient, parent_id: str) -> List[Dict[str, Any]]:
    sql = (
        "SELECT l.id, l.status "
        "FROM dataspot.literal_view l "
        f"WHERE l.literal_of = '{_sql_quote(parent_id)}'::uuid"
    )
    rows = law_client.execute_query_api(sql)
    logging.info("Queried %s child literals for parent=%s", len(rows), parent_id)
    return rows


def query_child_literals_in_use(law_client: LAWClient, parent_id: str) -> Set[str]:
    sql = (
        "SELECT DISTINCT l.id AS literal_id "
        "FROM dataspot.literal_view l "
        "JOIN dataspot.derivedfrom_view d ON d.derived_from = l.id "
        f"WHERE l.literal_of = '{_sql_quote(parent_id)}'::uuid"
    )
    rows = law_client.execute_query_api(sql)
    result = {str(row["literal_id"]) for row in rows if row.get("literal_id")}
    logging.info("Found %s in-use child literals for parent=%s", len(result), parent_id)
    return result


def query_parent_in_use(law_client: LAWClient, parent_id: str) -> bool:
    sql = (
        "SELECT DISTINCT d.derived_from "
        "FROM dataspot.derivedfrom_view d "
        f"WHERE d.derived_from = '{_sql_quote(parent_id)}'::uuid"
    )
    rows = law_client.execute_query_api(sql)
    in_use = len(rows) > 0
    logging.info("Parent in-use=%s for parent=%s", in_use, parent_id)
    return in_use


def assert_deleted(law_client: LAWClient, asset_type: str, asset_id: str) -> None:
    asset = get_asset_by_uuid(law_client, asset_type, asset_id)
    assert asset is None, f"Expected {asset_type} {asset_id} to be deleted"


def assert_status(
    law_client: LAWClient, asset_type: str, asset_id: str, expected_status: str
) -> None:
    asset = get_asset_by_uuid(law_client, asset_type, asset_id)
    assert asset is not None, f"Expected {asset_type} {asset_id} to exist"
    assert asset.get("status") == expected_status


#def _ensure_not_tiny_ods_subset() -> None:
#    count = len(fetch_active_laws_from_fedlex(sr_scope="domestic"))
#    assert count >= 10, (
#        "Precondition failed: active ODS fetch appears tiny. "
#        "Integration tests require uncapped realistic ODS set."
#    )


def _create_parent_with_two_literals(
    law_client: LAWClient,
    cleanup: CleanupManager,
    collection_uuid: str,
    systematic_number: str,
    namespace: str,
) -> Tuple[Dict[str, Any], Dict[str, Any], Dict[str, Any]]:
    parent = create_test_parent(
        law_client=law_client,
        collection_uuid=collection_uuid,
        systematic_number=systematic_number,
        title="Obsolete Parent",
        namespace=namespace,
    )
    cleanup.register("enumerations", parent["id"])
    literal_a = create_test_literal(
        law_client=law_client,
        parent_id=parent["id"],
        code=f"§ {namespace}-A",
        short_text=f"{namespace} child A",
    )
    cleanup.register("literals", literal_a["id"])
    literal_b = create_test_literal(
        law_client=law_client,
        parent_id=parent["id"],
        code=f"§ {namespace}-B",
        short_text=f"{namespace} child B",
    )
    cleanup.register("literals", literal_b["id"])
    return parent, literal_a, literal_b


def test_sync_runs_once_noop(
    law_client: LAWClient,
) -> None:
    report = sync_law_fedlex_domestic()
    assert isinstance(report, dict)
    assert "status" in report
    assert "counts" in report


def test_case_a_obsolete_literal_not_in_use_deleted(
    law_client: LAWClient,
    law_collection_uuid: str,
    cleanup_manager: CleanupManager,
    test_namespace: str,
) -> None:
    #_ensure_not_tiny_ods_subset()
    fedlex_law, parent = select_live_fedlex_law_present_in_db(law_client, law_collection_uuid)
    xml_response = requests_get(url=fedlex_law.get("xml_url") or "")
    paragraphs = parse_articles_from_fedlex_xml(xml_response.text)
    assert paragraphs, "Expected Fedlex law with at least one paragraph"

    obsolete = create_test_literal(
        law_client=law_client,
        parent_id=parent["id"],
        code=f"§ {test_namespace}-obsolete",
        short_text="obsolete literal",
    )
    cleanup_manager.register("literals", obsolete["id"])
    # Reconciliation of existing-law literals is gated by xml_url change.
    _force_parent_xml_url_mismatch(law_client=law_client, parent_asset=parent)

    assert get_asset_by_uuid(law_client, "literals", obsolete["id"]) is not None

    report = sync_law_fedlex_domestic()

    assert_deleted(law_client, "literals", obsolete["id"])
    assert get_asset_by_uuid(law_client, "enumerations", parent["id"]) is not None
    assert report["counts"]["values_deleted"] >= 1
    assert report["counts"]["errors"] == 0


def test_case_b_obsolete_literal_in_use_marked(
    law_client: LAWClient,
    dnk_client: DNKClient,
    law_collection_uuid: str,
    cleanup_manager: CleanupManager,
    test_namespace: str,
) -> None:
    #_ensure_not_tiny_ods_subset()
    fedlex_law, parent = select_live_fedlex_law_present_in_db(law_client, law_collection_uuid)

    obsolete = create_test_literal(
        law_client=law_client,
        parent_id=parent["id"],
        code=f"§ {test_namespace}-obsolete",
        short_text="obsolete literal in use",
    )
    cleanup_manager.register("literals", obsolete["id"])
    # Reconciliation of existing-law literals is gated by xml_url change.
    _force_parent_xml_url_mismatch(law_client=law_client, parent_asset=parent)

    target = create_disposable_target_asset(
        dnk_client=dnk_client,
        namespace=f"{test_namespace}-target",
    )
    cleanup_manager.register("collections", target["collection_id"])

    derivation = create_disposable_derivation(
        law_client=law_client,
        dataset_id=target["id"],
        derived_from_id=obsolete["id"],
    )
    cleanup_manager.register("derivations", derivation["id"])

    in_use_before = query_child_literals_in_use(law_client, parent["id"])
    assert obsolete["id"] in in_use_before

    report = sync_law_fedlex_domestic()

    assert_status(law_client, "literals", obsolete["id"], "DELETENEW")
    assert get_asset_by_uuid(law_client, "enumerations", parent["id"]) is not None
    assert report["counts"]["values_marked_for_deletion"] >= 1
    assert any(
        item.get("type") == "ReferenceValue" and item.get("id") == obsolete["id"]
        for item in report.get("marked_items", [])
    )
    assert report["counts"]["errors"] == 0


def test_case_c_obsolete_parent_no_usage_deleted_with_children(
    law_client: LAWClient,
    law_collection_uuid: str,
    cleanup_manager: CleanupManager,
    test_namespace: str,
) -> None:
    #_ensure_not_tiny_ods_subset()
    parent, literal_a, literal_b = _create_parent_with_two_literals(
        law_client=law_client,
        cleanup=cleanup_manager,
        collection_uuid=law_collection_uuid,
        systematic_number=_obsolete_systematic_number(test_namespace),
        namespace=test_namespace,
    )
    assert query_parent_in_use(law_client, parent["id"]) is False
    assert query_child_literals_in_use(law_client, parent["id"]) == set()

    report = sync_law_fedlex_domestic()

    assert_deleted(law_client, "literals", literal_a["id"])
    assert_deleted(law_client, "literals", literal_b["id"])
    assert_deleted(law_client, "enumerations", parent["id"])
    assert report["counts"]["laws_deleted"] >= 1
    assert report["counts"]["errors"] == 0


def test_case_d_obsolete_parent_directly_in_use_marked(
    law_client: LAWClient,
    dnk_client: DNKClient,
    law_collection_uuid: str,
    cleanup_manager: CleanupManager,
    test_namespace: str,
) -> None:
    #_ensure_not_tiny_ods_subset()
    parent, _, _ = _create_parent_with_two_literals(
        law_client=law_client,
        cleanup=cleanup_manager,
        collection_uuid=law_collection_uuid,
        systematic_number=_obsolete_systematic_number(test_namespace),
        namespace=test_namespace,
    )

    target = create_disposable_target_asset(
        dnk_client=dnk_client,
        namespace=f"{test_namespace}-target",
    )
    cleanup_manager.register("collections", target["collection_id"])

    derivation = create_disposable_derivation(
        law_client=law_client,
        dataset_id=target["id"],
        derived_from_id=parent["id"],
    )
    cleanup_manager.register("derivations", derivation["id"])
    assert query_parent_in_use(law_client, parent["id"]) is True

    report = sync_law_fedlex_domestic()

    assert_status(law_client, "enumerations", parent["id"], "DELETENEW")
    assert report["counts"]["laws_marked_for_deletion"] >= 1
    assert any(
        item.get("type") == "ReferenceObject" and item.get("id") == parent["id"]
        for item in report.get("marked_items", [])
    )
    assert report["counts"]["errors"] == 0


def test_case_e_obsolete_parent_child_only_in_use_marked_with_child_focus(
    law_client: LAWClient,
    dnk_client: DNKClient,
    law_collection_uuid: str,
    cleanup_manager: CleanupManager,
    test_namespace: str,
) -> None:
    #_ensure_not_tiny_ods_subset()
    parent, used_literal, unused_literal = _create_parent_with_two_literals(
        law_client=law_client,
        cleanup=cleanup_manager,
        collection_uuid=law_collection_uuid,
        systematic_number=_obsolete_systematic_number(test_namespace),
        namespace=test_namespace,
    )

    target = create_disposable_target_asset(
        dnk_client=dnk_client,
        namespace=f"{test_namespace}-target",
    )
    cleanup_manager.register("collections", target["collection_id"])

    derivation = create_disposable_derivation(
        law_client=law_client,
        dataset_id=target["id"],
        derived_from_id=used_literal["id"],
    )
    cleanup_manager.register("derivations", derivation["id"])

    assert query_parent_in_use(law_client, parent["id"]) is False
    assert used_literal["id"] in query_child_literals_in_use(law_client, parent["id"])

    report = sync_law_fedlex_domestic()

    assert_status(law_client, "literals", used_literal["id"], "DELETENEW")
    assert_deleted(law_client, "literals", unused_literal["id"])
    assert_status(law_client, "enumerations", parent["id"], "DELETENEW")
    assert any(
        item.get("type") == "ReferenceValue" and item.get("id") == used_literal["id"]
        for item in report.get("marked_items", [])
    )
    assert not any(
        item.get("type") == "ReferenceObject" and item.get("id") == parent["id"]
        for item in report.get("marked_items", [])
    )
    assert report["counts"]["errors"] == 0


def test_case_f_rename_systematic_number_change_semantics(
    law_client: LAWClient,
    law_collection_uuid: str,
    cleanup_manager: CleanupManager,
    test_namespace: str,
) -> None:
    #_ensure_not_tiny_ods_subset()
    fedlex_law = select_live_fedlex_law(require_paragraphs=True)
    canonical_systematic_number = normalize_systematic_number(fedlex_law["systematic_number"])
    old_systematic_number = _obsolete_systematic_number(f"{test_namespace}-old")

    old_parent = create_test_parent(
        law_client=law_client,
        collection_uuid=law_collection_uuid,
        systematic_number=old_systematic_number,
        title=fedlex_law["title_de"],
        namespace=test_namespace,
    )
    cleanup_manager.register("enumerations", old_parent["id"])
    old_literal = create_test_literal(
        law_client=law_client,
        parent_id=old_parent["id"],
        code=f"§ {test_namespace}-old",
        short_text="rename old literal",
    )
    cleanup_manager.register("literals", old_literal["id"])

    report = sync_law_fedlex_domestic()

    # Old object gets obsolete processing, while canonical Fedlex systematic number exists post-sync.
    old_parent_after = get_asset_by_uuid(law_client, "enumerations", old_parent["id"])
    assert old_parent_after is None or old_parent_after.get("status") == "DELETENEW"

    existing_numbers = _existing_systematic_numbers(law_client, law_collection_uuid)
    assert canonical_systematic_number in existing_numbers
    assert report["counts"]["errors"] == 0


def test_case_t6_follow_up_convergence_after_blocking_child_resolved(
    law_client: LAWClient,
    dnk_client: DNKClient,
    law_collection_uuid: str,
    cleanup_manager: CleanupManager,
    test_namespace: str,
) -> None:
    #_ensure_not_tiny_ods_subset()
    parent, used_literal, _ = _create_parent_with_two_literals(
        law_client=law_client,
        cleanup=cleanup_manager,
        collection_uuid=law_collection_uuid,
        systematic_number=_obsolete_systematic_number(test_namespace),
        namespace=test_namespace,
    )

    target = create_disposable_target_asset(
        dnk_client=dnk_client,
        namespace=f"{test_namespace}-target",
    )
    cleanup_manager.register("collections", target["collection_id"])

    derivation = create_disposable_derivation(
        law_client=law_client,
        dataset_id=target["id"],
        derived_from_id=used_literal["id"],
    )
    cleanup_manager.register("derivations", derivation["id"])

    first_report = sync_law_fedlex_domestic()
    assert_status(law_client, "enumerations", parent["id"], "DELETENEW")
    assert first_report["counts"]["errors"] == 0

    delete_derivation(law_client, derivation["id"])

    second_report = sync_law_fedlex_domestic()
    assert_deleted(law_client, "enumerations", parent["id"])
    assert second_report["counts"]["errors"] == 0


def test_case_g_dates_synced_from_fedlex(
    law_client: LAWClient,
    law_collection_uuid: str,
) -> None:
    fedlex_law, parent = select_live_fedlex_law_present_in_db(law_client, law_collection_uuid)
    expected_amendment_ms = parse_iso_date_utc_midnight_ms(fedlex_law.get("date_applicability"))
    expected_enactment_ms = parse_iso_date_utc_midnight_ms(fedlex_law.get("date_entry_in_force"))

    _force_parent_amendment_date_drift(law_client=law_client, parent_asset=parent)

    report = sync_law_fedlex_domestic()

    updated_parent = get_asset_by_uuid(law_client, "enumerations", parent["id"])
    assert updated_parent is not None
    actual_amendment_ms = coerce_utc_midnight_ms(
        updated_parent.get("customProperties", {}).get("amendment_date")
    )
    actual_enactment_ms = coerce_utc_midnight_ms(
        updated_parent.get("customProperties", {}).get("enactment_date")
    )
    assert actual_amendment_ms == expected_amendment_ms
    assert actual_enactment_ms == expected_enactment_ms
    assert report["counts"]["errors"] == 0


def test_case_upload_happy_path_recreate_parent_literals_and_deployment(
    law_client: LAWClient,
    law_collection_uuid: str,
) -> None:
    fedlex_law, existing_parent = select_live_fedlex_law_present_in_db(
        law_client=law_client,
        collection_uuid=law_collection_uuid,
    )
    systematic_number = normalize_systematic_number(fedlex_law.get("systematic_number"))
    assert systematic_number
    old_parent_id = str(existing_parent.get("id") or "").strip()
    assert old_parent_id

    _delete_law_and_children_from_db(
        law_client=law_client,
        collection_uuid=law_collection_uuid,
        systematic_number=systematic_number,
    )
    assert _find_law_asset_by_systematic_number(
        law_client=law_client,
        collection_uuid=law_collection_uuid,
        systematic_number=systematic_number,
    ) is None

    report = sync_law_fedlex_domestic()

    recreated_parent = _find_law_asset_by_systematic_number(
        law_client=law_client,
        collection_uuid=law_collection_uuid,
        systematic_number=systematic_number,
    )
    assert recreated_parent is not None
    recreated_parent_id = str(recreated_parent.get("id") or "").strip()
    assert recreated_parent_id and recreated_parent_id != old_parent_id

    expected_codes = _normalized_paragraph_codes_for_law(fedlex_law)
    recreated_codes = _literal_codes_for_parent_label(
        law_client=law_client,
        collection_uuid=law_collection_uuid,
        parent_label=str(recreated_parent.get("label") or ""),
    )
    assert expected_codes.issubset(recreated_codes)

    law_system_uuid = law_client.resolve_system_uuid_by_label(config.law_ch_system_label)
    assert _has_deployment_for_law_in_system(
        law_client=law_client,
        law_id=recreated_parent_id,
        system_uuid=law_system_uuid,
    )

    assert report["counts"]["laws_created"] >= 1
    assert report["counts"]["values_created"] >= 1
    assert report["counts"]["errors"] == 0


def test_case_upload_mixed_create_and_update_in_single_run(
    law_client: LAWClient,
    law_collection_uuid: str,
) -> None:
    create_law, _ = select_live_fedlex_law_present_in_db(
        law_client=law_client,
        collection_uuid=law_collection_uuid,
    )
    create_systematic_number = normalize_systematic_number(create_law.get("systematic_number"))
    assert create_systematic_number
    _delete_law_and_children_from_db(
        law_client=law_client,
        collection_uuid=law_collection_uuid,
        systematic_number=create_systematic_number,
    )

    _, update_parent, update_target = _select_present_law_with_existing_literal(
        law_client=law_client,
        collection_uuid=law_collection_uuid,
        excluded_systematic_numbers={create_systematic_number},
    )
    drift_payload = {
        "_type": "ReferenceValue",
        "description": "DRIFTED_FOR_UPLOAD_TEST",
        "timeSeries": [
            {
                "code": update_target["code"],
                "shortText": "DRIFTED_SHORT_TEXT_FOR_UPLOAD_TEST",
                "validFrom": -2208988800000,
                "validTo": 32503593600000,
            }
        ],
    }
    law_client.update_reference_value(
        value_id=update_target["literal_id"],
        data=drift_payload,
        status=WRITE_STATUS,
    )
    # Reconciliation of existing-law literals is gated by xml_url change.
    _force_parent_xml_url_mismatch(law_client=law_client, parent_asset=update_parent)

    report = sync_law_fedlex_domestic()

    recreated_parent = _find_law_asset_by_systematic_number(
        law_client=law_client,
        collection_uuid=law_collection_uuid,
        systematic_number=create_systematic_number,
    )
    assert recreated_parent is not None

    updated_literal = get_asset_by_uuid(law_client, "literals", update_target["literal_id"])
    assert updated_literal is not None, "Expected updated literal to exist after sync"
    updated_time_series = updated_literal.get("timeSeries") or []
    assert updated_time_series, "Expected updated literal to include timeSeries after sync"
    updated_short_text = str(updated_time_series[0].get("shortText") or "").strip()
    assert updated_short_text == update_target["shortText"]

    assert report["counts"]["laws_created"] >= 1
    assert report["counts"]["values_updated"] >= 1
    assert report["counts"]["errors"] == 0


def test_case_upload_existing_law_skip_when_xml_url_unchanged(
    law_client: LAWClient,
    law_collection_uuid: str,
) -> None:
    # Reconciliation is gated by xml_url change for existing laws.
    _, _, update_target = _select_present_law_with_existing_literal(
        law_client=law_client,
        collection_uuid=law_collection_uuid,
    )

    drifted_short_text = "DRIFTED_UNCHANGED_XML_URL_SKIP_TEST"
    drift_payload = {
        "_type": "ReferenceValue",
        "description": "DRIFTED_UNCHANGED_XML_URL_SKIP_TEST",
        "timeSeries": [
            {
                "code": update_target["code"],
                "shortText": drifted_short_text,
                "validFrom": -2208988800000,
                "validTo": 32503593600000,
            }
        ],
    }
    law_client.update_reference_value(
        value_id=update_target["literal_id"],
        data=drift_payload,
        status=WRITE_STATUS,
    )

    before = _literal_short_text(law_client, update_target["literal_id"])
    assert before == drifted_short_text

    report = sync_law_fedlex_domestic()

    after = _literal_short_text(law_client, update_target["literal_id"])
    assert after == drifted_short_text
    assert report["counts"]["values_unchanged"] >= 1
    assert report["counts"]["errors"] == 0


def test_case_upload_business_key_mapping_for_recreated_assets(
    law_client: LAWClient,
    law_collection_uuid: str,
) -> None:
    fedlex_law, _ = select_live_fedlex_law_present_in_db(
        law_client=law_client,
        collection_uuid=law_collection_uuid,
    )
    systematic_number = normalize_systematic_number(fedlex_law.get("systematic_number"))
    assert systematic_number

    _delete_law_and_children_from_db(
        law_client=law_client,
        collection_uuid=law_collection_uuid,
        systematic_number=systematic_number,
    )

    report = sync_law_fedlex_domestic()

    recreated_parent = _find_law_asset_by_systematic_number(
        law_client=law_client,
        collection_uuid=law_collection_uuid,
        systematic_number=systematic_number,
    )
    assert recreated_parent is not None
    assert recreated_parent.get("inCollection") == config.law_ch_collection_label

    expected_codes = _normalized_paragraph_codes_for_law(fedlex_law)
    linked_codes = _literal_codes_for_parent_label(
        law_client=law_client,
        collection_uuid=law_collection_uuid,
        parent_label=str(recreated_parent.get("label") or ""),
    )
    assert expected_codes.issubset(linked_codes)

    assert report["counts"]["laws_created"] >= 1
    assert report["counts"]["values_created"] >= 1
    assert report["counts"]["errors"] == 0
