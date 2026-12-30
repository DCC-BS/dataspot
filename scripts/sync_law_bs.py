import datetime
import html
import json
import logging
import os
import re
import traceback
from typing import Any, Dict, List, Optional
from urllib.parse import quote

import config
from src.clients.helpers import coerce_utc_midnight_ms, parse_iso_date_utc_midnight_ms
from src.clients.law_client import LAWClient
from src.common import email_helpers, requests_get
from src.ods_client import ODSClient


ODS_DATASET_ID = "100354"
ODS_BATCH_SIZE = 100
WRITE_STATUS = "PUBLISHED"
BS_LAW_JSON_URL = "https://www.gesetzessammlung.bs.ch/api/de/texts_of_law/{systematic_number}"


def normalize_systematic_number(value: Any) -> str:
    """Normalize systematic_number by trimming and removing wrapping quotes."""
    if value is None:
        return ""
    normalized = str(value).strip()
    while len(normalized) >= 2 and normalized[0] == normalized[-1] and normalized[0] in ("'", '"'):
        normalized = normalized[1:-1].strip()
    return normalized


def _normalize_literal_field(value: Any) -> str:
    """Normalize literal code/shortText for cache key and comparison: strip and remove trailing spaces and '*'."""
    if value is None:
        return ""
    return (str(value) or "").strip().strip(" *")


def _strip_numeric_footnotes(value: str) -> str:
    """Remove all numeric footnotes like '[3]' and normalize whitespace."""
    cleaned = re.sub(r"\s*\[\d+\]\s*", " ", value)
    return " ".join(cleaned.split()).strip()


def _normalize_short_text(value: Any) -> str:
    """Normalize shortText, remove numeric footnotes, and drop bracket-only placeholders."""
    normalized = _normalize_literal_field(value)
    normalized = _strip_numeric_footnotes(normalized)
    if normalized.startswith("[") and normalized.endswith("]"):
        return ""
    return normalized


def _strip_html(raw: str) -> str:
    raw = re.sub(r"<[^>]+>", "", raw or "")
    raw = html.unescape(raw)
    raw = raw.replace("\xa0", " ")
    return " ".join(raw.split()).strip()


def detect_norm_category(gesetzestext_html: str) -> Optional[str]:
    """
    Detect the norm category (article_symbol) for a law from its HTML.
    Returns the symbol for prefixing (e.g. "§", "Art.", "Ziff.") or None for no norms.
    """
    if not gesetzestext_html:
        return None
    m = re.search(
        r"<span class=['\"]article_symbol['\"]>(.*?)</span>",
        str(gesetzestext_html),
        re.DOTALL | re.IGNORECASE,
    )
    if not m:
        return None
    symbol = _strip_html(m.group(1))
    if not symbol:
        return None
    # §: normalize &sect;, &#167;, &#xa7;, or literal § to "§"
    if symbol == "§" or html.unescape(symbol).strip() == "§":
        return "§"
    return symbol


def parse_paragraphs_from_gesetzestext_html(gesetzestext_html: str) -> List[Dict[str, str]]:
    """
    Parse paragraph entries from law html.
    Paragraph code is the number after article_symbol; shortText is article title.
    """
    if not gesetzestext_html:
        return []

    article_pattern = re.compile(
        r"<div class=['\"]article['\"]>\s*"
        r"<div class=['\"]article_number['\"]>(?P<number_block>.*?)</div>\s*"
        r"<div class=['\"]article_title['\"]>(?P<title_block>.*?)</div>\s*"
        r"</div>",
        re.DOTALL | re.IGNORECASE,
    )
    number_pattern = re.compile(
        r"<span class=['\"]article_symbol['\"]>.*?</span>\s*"
        r"<span class=['\"]number['\"]>(?P<code>.*?)</span>",
        re.DOTALL | re.IGNORECASE,
    )
    title_text_pattern = re.compile(
        r"<span class=['\"]title_text['\"]>(?P<title>.*?)</span>",
        re.DOTALL | re.IGNORECASE,
    )

    paragraphs: List[Dict[str, str]] = []
    seen_codes: set[str] = set()
    for match in article_pattern.finditer(gesetzestext_html):
        number_match = number_pattern.search(match.group("number_block"))
        if not number_match:
            continue

        code = _strip_html(number_match.group("code"))
        if not code or code in seen_codes:
            continue

        title_match = title_text_pattern.search(match.group("title_block"))
        short_text = (
            _normalize_short_text(_strip_html(title_match.group("title")))
            if title_match
            else ""
        )
        if short_text in {"§", "�"}:
            short_text = ""

        paragraphs.append({"code": code, "shortText": short_text})
        seen_codes.add(code)

    return paragraphs


def fetch_active_laws_from_ods(
    batch_size: int = ODS_BATCH_SIZE, max_records: Optional[int] = None
) -> List[Dict[str, Any]]:
    """
    Read active law records from ODS dataset 100354 using pagination.
    """
    laws: List[Dict[str, Any]] = []
    offset = 0
    ods_client = ODSClient()
    while True:
        if max_records is not None and len(laws) >= max_records:
            break

        request_limit = batch_size
        if max_records is not None:
            request_limit = min(batch_size, max_records - len(laws))
            if request_limit <= 0:
                break

        payload = ods_client.get_explore_records(
            ODS_DATASET_ID,
            params={
                "where": "is_active='True'",
                "order_by": "systematic_number",
                "limit": request_limit,
                "offset": offset,
            },
        )
        batch = payload.get("results", [])
        if not batch:
            break

        laws.extend(batch)
        logging.info(
            f"Retrieved {len(batch)} ODS law records (offset={offset}, total_collected={len(laws)})"
        )
        offset += batch_size

    normalized_numbers = [normalize_systematic_number(r.get("systematic_number")) for r in laws]
    if len(normalized_numbers) != len(set(normalized_numbers)):
        raise ValueError(
            "systematic_number is not unique for items with is_active='True' "
            "in https://data.bs.ch/explore/dataset/100354"
        )

    logging.info(f"Retrieved {len(laws)} total active laws from ODS")
    return laws


def fetch_enactment_date_iso(systematic_number: str) -> str:
    """
    Read In Kraft seit from the Basel-Stadt Gesetzessammlung JSON API.
    """
    encoded_systematic_number = quote(systematic_number, safe="")
    url = BS_LAW_JSON_URL.format(systematic_number=encoded_systematic_number)
    response = requests_get(url)
    payload = response.json()
    enactment = str(((payload.get("text_of_law") or {}).get("enactment") or "")).strip()
    if not enactment:
        raise ValueError(
            f"Missing text_of_law.enactment for systematic_number={systematic_number}"
        )
    logging.info(
        f"Fetched enactment_date={enactment} for systematic_number={systematic_number}"
    )
    return enactment


def build_law_cache(
    assets: List[Dict[str, Any]], law_collection_label: str
) -> Dict[str, Dict[str, Any]]:
    """
    Build immutable run cache keyed by normalized systematic_number.
    """
    by_law_label: Dict[str, Dict[str, Any]] = {}
    by_systematic_number: Dict[str, Dict[str, Any]] = {}

    for asset in assets:
        if asset.get("_type") != "ReferenceObject":
            continue
        if asset.get("inCollection") != law_collection_label:
            continue

        systematic_number = normalize_systematic_number(asset["systematic_number"])
        if not systematic_number:
            raise ValueError(
                f"LAW asset {asset.get('id')} has empty systematic_number after normalization"
            )

        law_entry = {
            "id": asset.get("id"),
            "label": asset.get("label", ""),
            "description": asset.get("description", ""),
            "title": asset.get("title", ""),
            "legal_form": asset.get("legal_form", ""),
            "systematic_number": systematic_number,
            "enactment_date": coerce_utc_midnight_ms(asset.get("enactment_date")),
            "amendment_date": coerce_utc_midnight_ms(asset.get("amendment_date")),
            "values_by_code": {},
        }
        label = asset["label"]
        by_law_label[label] = law_entry
        by_systematic_number[systematic_number] = law_entry

    mapped_literals = 0
    for asset in assets:
        if asset.get("_type") != "ReferenceValue":
            continue
        parent_label_raw = asset.get("literalOf")
        if parent_label_raw is None:
            raise ValueError(
                f"ReferenceValue id={asset.get('id')} code={asset.get('code')} has no literalOf; "
                "every literal must reference a parent ReferenceObject"
            )
        parent_label_normalized = normalize_systematic_number(parent_label_raw)
        parent_label_lookup = parent_label_raw
        if parent_label_lookup not in by_law_label and parent_label_normalized in by_law_label:
            parent_label_lookup = parent_label_normalized

        if parent_label_lookup not in by_law_label:
            raise ValueError(
                f"ReferenceValue id={asset.get('id')} code={asset.get('code')} literalOf='{parent_label_raw}' "
                "does not match any LAW ReferenceObject in the target collection; breaking data integrity"
            )

        time_series = asset["timeSeries"]
        if len(time_series) > 1:
            raise ValueError(
                "The code currently does not support multiple entries in the time series."
            )
        ts0 = time_series[0]
        code = _normalize_literal_field(ts0["code"])
        short_text = _normalize_literal_field(ts0.get("shortText"))
        description = asset.get("description") or ""

        by_law_label[parent_label_lookup]["values_by_code"][code] = {
            "id": asset.get("id"),
            "code": code,
            "shortText": short_text,
            "description": description,
        }
        mapped_literals += 1

    logging.info(
        f"Built LAW cache with {len(by_systematic_number)} ReferenceObjects and {mapped_literals} literals from Download API"
    )
    return by_systematic_number


def build_reference_object_payload(
    systematic_number: str,
    title_de: str,
    original_url_de: str,
    keywords_de: str = "",
    legal_form: str = "",
    enactment_date: Optional[int] = None,
    amendment_date: Optional[int] = None,
) -> Dict[str, Any]:
    return {
        "_type": "ReferenceObject",
        "label": f"SG {systematic_number} - {title_de}",
        "description": original_url_de or "",
        "title": keywords_de or "",
        "customProperties": {
            "legal_form": legal_form or "",
            "systematic_number": systematic_number,
            "enactment_date": enactment_date if enactment_date is not None else "",
            "amendment_date": amendment_date if amendment_date is not None else "",
        },
    }


def _build_prefixed_code(raw_code: str, norm_symbol: Optional[str]) -> str:
    """
    Build ReferenceValue.code with norm prefix.
    For §: "§ <code>"; for other symbols: "<symbol> <code>"; for no norms: "§".
    """
    cleaned = _normalize_literal_field(raw_code)
    if norm_symbol is None:
        return cleaned
    if norm_symbol == "§":
        return f"§ {cleaned}" if cleaned else "§"
    return f"{norm_symbol} {cleaned}" if cleaned else norm_symbol


def build_reference_value_payload(code: str, short_text: str, description: str = "") -> Dict[str, Any]:
    if not short_text:
        short_text = ""
    description = (description or "").strip()

    return {
        '_type': 'ReferenceValue',
        'description': description,
        'timeSeries': [{
            'code': code,
            'shortText': short_text,
            'validFrom': -2208988800000,
            'validTo': 32503593600000
        }]
    }


def _create_law_email_content(report: Dict[str, Any]) -> tuple:
    """
    Create email content for LAW sync. Send only if marks-for-deletion or errors.
    Returns (email_subject, email_text, should_send).
    """
    counts = report.get("counts", {})
    marked = counts.get("values_marked_for_deletion", 0) + counts.get("laws_marked_for_deletion", 0)
    errors = counts.get("errors", 0)
    if marked == 0 and errors == 0:
        return None, None, False

    is_error = report.get("status") == "error"
    if is_error:
        email_subject = f"[ERROR][{config.database_name}/GS] LAW Sync: failed"
    else:
        email_subject = (
            f"[{config.database_name}/GS] LAW Sync: "
            f"{marked} marked for deletion, {errors} errors"
        )

    email_text = "Hi there,\n\n"
    if is_error:
        email_text += "There was an error during the Basel-Stadt law sync in Dataspot.\n"
        for err in report.get("errors", [])[:10]:
            email_text += f"- {err}\n"
        if len(report.get("errors", [])) > 10:
            email_text += f"- ... and {len(report['errors']) - 10} more (see attachment)\n"
        email_text += "\n"
    else:
        email_text += "The Basel-Stadt law sync completed. The following assets were marked for deletion (still in use):\n\n"
        for item in report.get("marked_items", []):
            link = item.get("link", "")
            if item.get("type") == "ReferenceValue":
                email_text += f"- ReferenceValue code={item.get('code', '')}: {link}\n"
            else:
                email_text += f"- ReferenceObject {item.get('label', '')}: {link}\n"
        if errors > 0:
            email_text += f"\nAdditionally, {errors} error(s) occurred (see report attachment).\n"
        email_text += "\n"

    email_text += "Best regards,\n"
    email_text += "Your Dataspot LAW Sync Assistant\n"
    return email_subject, email_text, True


def sync_law_bs(max_records: Optional[int] = None) -> Dict[str, Any]:
    logging.info("Starting Basel-Stadt law sync")

    report = {
        "status": "pending",
        "counts": {
            "laws_created": 0,
            "laws_updated": 0,
            "laws_unchanged": 0,
            "values_created": 0,
            "values_updated": 0,
            "values_unchanged": 0,
            "values_deleted": 0,
            "values_marked_for_deletion": 0,
            "laws_deleted": 0,
            "laws_marked_for_deletion": 0,
            "errors": 0,
        },
        "errors": [],
        "marked_items": [],
    }

    law_client = LAWClient()
    try:
        ods_laws = fetch_active_laws_from_ods(max_records=max_records)
        law_collection_uuid = law_client.resolve_collection_uuid_by_label(
            config.law_bs_collection_label
        )
        logging.info(f"Resolved LAW target collection UUID: {law_collection_uuid}")
        law_system_uuid = law_client.resolve_system_uuid_by_label(config.law_bs_system_label)
        scheme_assets = law_client.download_law_assets_in_collection(collection_uuid=law_collection_uuid)

        law_cache = build_law_cache(
            assets=scheme_assets, law_collection_label=config.law_bs_collection_label
        )

        total = len(ods_laws)
        for idx, record in enumerate(ods_laws, start=1):
            systematic_number = normalize_systematic_number(record.get("systematic_number"))
            title_de = (record.get("title_de") or "").strip()
            original_url_de = (record.get("original_url_de") or "").strip()
            legal_form = (record.get("category_name") or "").strip()
            amendment_date = parse_iso_date_utc_midnight_ms(record.get("version_active_since"))
            raw_keywords = record.get("keywords_de")
            if isinstance(raw_keywords, list):
                keywords_de = ", ".join(str(v) for v in raw_keywords if v is not None).strip()
            else:
                keywords_de = (raw_keywords or "").strip()
            gesetzestext_html = record.get("gesetzestext_html", "")
            paragraphs = parse_paragraphs_from_gesetzestext_html(gesetzestext_html)
            norm_symbol = detect_norm_category(gesetzestext_html)

            if not systematic_number or not title_de:
                report["counts"]["errors"] += 1
                error_msg = (
                    f"Skipping record due to missing required field(s): "
                    f"systematic_number='{systematic_number}', title_de='{title_de}'"
                )
                report["errors"].append(error_msg)
                logging.error(error_msg)
                continue

            existing_law = law_cache.get(systematic_number)
            enactment_date = None
            needs_json_fetch = (
                not existing_law
                or existing_law.get("enactment_date") is None
                or existing_law.get("amendment_date") != amendment_date
            )
            if needs_json_fetch:
                try:
                    enactment_iso = fetch_enactment_date_iso(systematic_number)
                    enactment_date = parse_iso_date_utc_midnight_ms(enactment_iso)
                    if enactment_date is None:
                        raise ValueError(
                            f"Could not parse enactment_date '{enactment_iso}' "
                            f"for systematic_number={systematic_number}"
                        )
                except Exception as exc:
                    report["counts"]["errors"] += 1
                    error_msg = (
                        f"Failed to fetch enactment_date for systematic_number={systematic_number}: {str(exc)}"
                    )
                    report["errors"].append(error_msg)
                    logging.error(error_msg)
                    enactment_date = None
            else:
                enactment_date = existing_law.get("enactment_date")

            desired_law = build_reference_object_payload(
                systematic_number=systematic_number,
                title_de=title_de,
                original_url_de=original_url_de,
                keywords_de=keywords_de,
                legal_form=legal_form,
                enactment_date=enactment_date,
                amendment_date=amendment_date,
            )

            current_law_id = None
            current_values_by_code: Dict[str, Dict[str, Any]] = {}

            if not existing_law:
                created_law = law_client.create_reference_object(
                    collection_uuid=law_collection_uuid, data=desired_law, status=WRITE_STATUS
                )
                current_law_id = created_law.get("id")
                report["counts"]["laws_created"] += 1
                logging.info(
                    f"[{idx}/{total}] Created law '{desired_law['label']}' with systematic_number={systematic_number}"
                )
                if current_law_id:
                    deployment_ok = law_client.create_reference_object_deployment(
                        law_id=current_law_id,
                        systematic_number=systematic_number,
                        system_uuid=law_system_uuid,
                    )
                    if not deployment_ok:
                        report["counts"]["errors"] += 1
                        report["errors"].append(
                            f"Failed to create system deployment for law systematic_number={systematic_number} law_id={current_law_id}"
                        )
            else:
                current_law_id = existing_law.get("id")
                current_values_by_code = existing_law.get("values_by_code", {})

                law_changed = (
                    existing_law.get("label") != desired_law["label"]
                    or (existing_law.get("description") or "") != desired_law["description"]
                    or (existing_law.get("title") or "") != (desired_law.get("title") or "")
                    or (existing_law.get("legal_form") or "")
                    != (desired_law.get("customProperties", {}).get("legal_form") or "")
                    or normalize_systematic_number(existing_law.get("systematic_number"))
                    != normalize_systematic_number(
                        desired_law.get("customProperties", {}).get("systematic_number")
                    )
                    or existing_law.get("enactment_date")
                    != coerce_utc_midnight_ms(
                        desired_law.get("customProperties", {}).get("enactment_date")
                    )
                    or existing_law.get("amendment_date")
                    != coerce_utc_midnight_ms(
                        desired_law.get("customProperties", {}).get("amendment_date")
                    )
                )

                if law_changed:
                    law_client.update_reference_object(
                        law_id=current_law_id, data=desired_law, status=WRITE_STATUS
                    )
                    report["counts"]["laws_updated"] += 1
                    logging.info(
                        f"Updated law '{desired_law['label']}' with systematic_number={systematic_number}"
                    )
                else:
                    report["counts"]["laws_unchanged"] += 1

            if not current_law_id:
                report["counts"]["errors"] += 1
                error_msg = (
                    f"Cannot sync literals because law id is missing for systematic_number={systematic_number}"
                )
                report["errors"].append(error_msg)
                logging.error(error_msg)
                continue

            if not paragraphs:
                paragraphs.append({"code": "§", "shortText": "(keine Rechtsnormen)"})

            for paragraph in paragraphs:
                desired_value_code = _build_prefixed_code(paragraph["code"], norm_symbol)
                desired_value_short_text = _normalize_short_text(paragraph["shortText"])
                desired_value_description = (original_url_de or "").strip()

                desired_value = build_reference_value_payload(
                    code=desired_value_code,
                    short_text=desired_value_short_text,
                    description=desired_value_description,
                )
                existing_value = current_values_by_code.get(desired_value_code)

                if not existing_value:
                    law_client.create_reference_value(
                        law_id=current_law_id, data=desired_value, status=WRITE_STATUS
                    )

                    report["counts"]["values_created"] += 1
                    logging.info(
                        f"Created literal code={desired_value_code} for law systematic_number={systematic_number}"
                    )
                    continue

                value_changed = (
                    (existing_value.get("code") or "") != desired_value_code
                    or (existing_value.get("shortText") or "") != desired_value_short_text
                    or (existing_value.get("description") or "") != desired_value_description
                )

                if value_changed:
                    law_client.update_reference_value(
                        value_id=existing_value.get("id"),
                        data=desired_value,
                        status=WRITE_STATUS,
                    )
                    report["counts"]["values_updated"] += 1
                    logging.info(
                        f"Updated literal code={desired_value_code} for law systematic_number={systematic_number}"
                    )
                else:
                    report["counts"]["values_unchanged"] += 1

            # Case 2: obsolete literals within existing law
            desired_value_codes = {
                _build_prefixed_code(p["code"], norm_symbol) for p in paragraphs
            }
            obsolete_codes = set(current_values_by_code.keys()) - desired_value_codes
            if obsolete_codes:
                child_in_use = law_client.get_child_literal_ids_in_use(current_law_id)
                for code in sorted(obsolete_codes):
                    literal_info = current_values_by_code[code]
                    literal_id = literal_info.get("id")
                    if not literal_id:
                        report["counts"]["errors"] += 1
                        report["errors"].append(
                            f"Obsolete literal code={code} has no id for systematic_number={systematic_number}"
                        )
                        logging.error(
                            f"Obsolete literal code={code} has no id for systematic_number={systematic_number}"
                        )
                        continue
                    try:
                        if literal_id in child_in_use:
                            law_client.mark_literal_for_deletion(literal_id)
                            report["counts"]["values_marked_for_deletion"] += 1
                            report["marked_items"].append(
                                {
                                    "type": "ReferenceValue",
                                    "id": literal_id,
                                    "code": code,
                                    "link": f"{config.base_url}/web/{config.database_name}/literals/{literal_id}",
                                }
                            )
                            logging.info(
                                f"Marked literal code={code} for deletion (in use) for law systematic_number={systematic_number}"
                            )
                        else:
                            law_client.delete_literal(literal_id)
                            report["counts"]["values_deleted"] += 1
                            logging.info(
                                f"Deleted literal code={code} for law systematic_number={systematic_number}"
                            )
                    except Exception as e:
                        report["counts"]["errors"] += 1
                        report["errors"].append(
                            f"Failed to process obsolete literal code={code} id={literal_id}: {str(e)}"
                        )
                        logging.error(
                            f"Failed to process obsolete literal code={code} id={literal_id}: {str(e)}"
                        )

        # Case 1: obsolete laws (ReferenceObjects) absent from ODS
        ods_systematic_numbers = {
            normalize_systematic_number(r.get("systematic_number")) for r in ods_laws
        }
        obsolete_systematic_numbers = set(law_cache.keys()) - ods_systematic_numbers
        for systematic_number in obsolete_systematic_numbers:
            existing_law = law_cache.get(systematic_number)
            if not existing_law:
                continue
            enum_id = existing_law.get("id")
            if not enum_id:
                report["counts"]["errors"] += 1
                report["errors"].append(
                    f"Obsolete law systematic_number={systematic_number} has no id"
                )
                logging.error(
                    f"Obsolete law systematic_number={systematic_number} has no id"
                )
                continue
            parent_in_use = law_client.is_parent_in_use(enum_id)
            child_in_use = law_client.get_child_literal_ids_in_use(enum_id)
            values_by_code = existing_law.get("values_by_code", {})
            children_sorted = sorted(values_by_code.items(), key=lambda x: x[0])
            any_child_marked = False
            for code, literal_info in children_sorted:
                literal_id = literal_info.get("id")
                if not literal_id:
                    report["counts"]["errors"] += 1
                    report["errors"].append(
                        f"Obsolete law literal code={code} has no id for systematic_number={systematic_number}"
                    )
                    logging.error(
                        f"Obsolete law literal code={code} has no id for systematic_number={systematic_number}"
                    )
                    continue
                try:
                    if literal_id in child_in_use:
                        law_client.mark_literal_for_deletion(literal_id)
                        report["counts"]["values_marked_for_deletion"] += 1
                        any_child_marked = True
                        report["marked_items"].append(
                            {
                                "type": "ReferenceValue",
                                "id": literal_id,
                                "code": code,
                                "link": f"{config.base_url}/web/{config.database_name}/literals/{literal_id}",
                            }
                        )
                        logging.info(
                            f"Marked literal code={code} for deletion (in use) for obsolete law systematic_number={systematic_number}"
                        )
                    else:
                        law_client.delete_literal(literal_id)
                        report["counts"]["values_deleted"] += 1
                        logging.info(
                            f"Deleted literal code={code} for obsolete law systematic_number={systematic_number}"
                        )
                except Exception as e:
                    report["counts"]["errors"] += 1
                    report["errors"].append(
                        f"Failed to process obsolete law literal code={code} id={literal_id}: {str(e)}"
                    )
                    logging.error(
                        f"Failed to process obsolete law literal code={code} id={literal_id}: {str(e)}"
                    )
            try:
                if parent_in_use or any_child_marked:
                    law_client.mark_reference_object_for_deletion(
                        enum_id
                    )
                    report["counts"]["laws_marked_for_deletion"] += 1
                    if parent_in_use:
                        report["marked_items"].append(
                            {
                                "type": "ReferenceObject",
                                "id": enum_id,
                                "label": existing_law.get("label", ""),
                                "link": f"{config.base_url}/web/{config.database_name}/enumerations/{enum_id}",
                            }
                        )
                        logging.info(
                            f"Marked law for deletion (in use) systematic_number={systematic_number}"
                        )
                    else:
                        logging.info(
                            f"Marked law for deletion (child in use) systematic_number={systematic_number}"
                        )
                else:
                    law_client.delete_reference_object(enum_id)
                    report["counts"]["laws_deleted"] += 1
                    logging.info(
                        f"Deleted obsolete law systematic_number={systematic_number}"
                    )
            except Exception as e:
                report["counts"]["errors"] += 1
                report["errors"].append(
                    f"Failed to process obsolete law systematic_number={systematic_number} id={enum_id}: {str(e)}"
                )
                logging.error(
                    f"Failed to process obsolete law systematic_number={systematic_number} id={enum_id}: {str(e)}"
                )

        report["status"] = "success"
    except Exception as exc:
        report["status"] = "error"
        report["counts"]["errors"] += 1
        error_msg = f"Basel-Stadt law sync failed: {str(exc)}"
        report["errors"].append(error_msg)
        logging.error(error_msg)
        logging.error(traceback.format_exc())

    report_file = None
    try:
        current_file_path = os.path.abspath(__file__)
        project_root = os.path.dirname(os.path.dirname(current_file_path))
        reports_dir = os.path.join(project_root, "reports")
        os.makedirs(reports_dir, exist_ok=True)
        timestamp = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
        report_file = os.path.join(reports_dir, f"law_bs_sync_report_{timestamp}.json")
        with open(report_file, "w", encoding="utf-8") as f:
            json.dump(report, f, indent=2, ensure_ascii=False)
        logging.info(f"Wrote LAW sync report: {report_file}")
    except Exception as report_error:
        logging.error(f"Failed to write LAW sync report: {str(report_error)}")

    email_subject, email_content, should_send = _create_law_email_content(report)
    if should_send:
        try:
            attachment = report_file if report_file and os.path.exists(report_file) else None
            msg = email_helpers.create_email_msg(
                subject=email_subject,
                text=email_content,
                attachment=attachment,
            )
            email_helpers.send_email(msg, technical_only=True)
            logging.info("LAW sync email notification sent successfully")
        except Exception as email_error:
            logging.error(f"Failed to send LAW sync email notification: {str(email_error)}")
    else:
        logging.info("No marks-for-deletion or errors - email notification not sent")

    logging.info(
        "LAW sync result: "
        f"{report['counts']['laws_created']} laws created, "
        f"{report['counts']['laws_updated']} laws updated, "
        f"{report['counts']['laws_unchanged']} laws unchanged, "
        f"{report['counts']['values_created']} literals created, "
        f"{report['counts']['values_updated']} literals updated, "
        f"{report['counts']['values_unchanged']} literals unchanged, "
        f"{report['counts']['values_deleted']} literals deleted, "
        f"{report['counts']['values_marked_for_deletion']} literals marked for deletion, "
        f"{report['counts']['laws_deleted']} laws deleted, "
        f"{report['counts']['laws_marked_for_deletion']} laws marked for deletion, "
        f"{report['counts']['errors']} errors"
    )
    return report


def main():
    sync_law_bs(max_records=None)


if __name__ == "__main__":
    if config.logging_for_prod:
        logging.basicConfig(level=logging.INFO)
    else:
        logging.basicConfig(
            level=logging.INFO,
            format="%(asctime)s [%(levelname)s] %(filename)s:%(lineno)d %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S",
        )
    logging.info(f"=== CURRENT DATABASE: {config.database_name} ===")
    logging.info(f"Executing {__file__}...")
    main()
