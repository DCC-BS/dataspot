import config
import datetime
import requests
import logging
import json
from src.clients.tdm_client import TDMClient
from src.clients.dnk_client import DNKClient
from src.clients.helpers import escape_special_chars
from src.dataspot_auth import DataspotAuth
from src.common import email_helpers
from collections import Counter
from typing import List, Dict, Any, Tuple

from src.kdm_api import KdmClient

from markdownify import markdownify as md
import html

# Docs: https://kdm.test.bs.ch/api/config/swagger-ui/index.html#/

# Notes to self:
#
# Name of test-db is "test-kdm-api"
# This is in an unfinished state, but I'm waiting for feedback before I can continue - so I commit this in this state
#  for now.
# See different FIXME and TODOs.
# Logging needs to be unified (currently is at the top and in __main__.
# Regarding "ETL": ET is done, L is missing.
# Open question: Do we use "name" or "label" for the label in dataproducts. name is unclean ("adressePlzOrt"), label is
#  clean ("Adresse PLZ & Ort") but might be missing or duplicate. Waiting for Feedback from Dani H.
# Don't forget to publish and write-protect the folders.
# Don't forget to update Datenbankobjekte-YAML.
# Connector can probably be removed and all DBOs deleted (check with Jonas). If so, clean everything up cleanly:
#  - Remove user from SQL-Server
#  - Remove tufin rule
#  - Remove code
#  - Remove assets from dataspot

# --- CONFIGURATION ---
KDM_API_URL = "https://kdm.bs.ch/api/config"
kdm_client = KdmClient()

_TDM_KDM_COLLECTION_UUID = '839208cf-9535-41ce-a1d2-cb52036d7dcc'
_PHYSICAL_MODEL_LABEL = 'Physisches Modell'
_LOGICAL_MODEL_LABEL = 'Logisches Modell'

#_DNK_KDM_COLLECTION_UUID = '1be154ad-e86a-4aed-8c8b-4e07ceb370cb' # CHANGE ME - THIS IS FOR TEST-DB ONLY (test-kdm-api)
_DNK_KDM_COLLECTION_UUID = '7ba1353d-fa2a-463c-916a-336c17efb506' # CHANGE ME - THIS IS FOR TEST-DB ONLY (test-kdm-20261019)

STATUS_ON_INSERT = 'WORKING' # PUBLISHED
STATUS_ON_UPDATE = 'WORKING' # PUBLISHED
STATUS_ON_DELETE = None # None: Delete directly

KDM_DATATYPE_MAPPING = {
    "boolean": "Ja/Nein",
    "date": "Datum",
    "datetime": "Zeitpunkt",
    "link": "URL",
    "number": "Ganzzahl",
    "steuerwert": "Dezimalzahl",
    "string": "Text",
}

# --- SETUP ---
dataspot_auth = DataspotAuth()

tdm_client = TDMClient()
_tdm_all_kdm_collections = requests.get(f"{config.base_url}/api/{config.database_name}/collections/{_TDM_KDM_COLLECTION_UUID}/download?mediaType=application%2Fjson&format=JSON&attachment=true&language=de&v=3&baseTenant=true&downloadName=Metadaten+Export&downloadKey=download.json&resourceTypes=Collection", headers=dataspot_auth.get_headers()).json()
_tdm_kdm_collection_path = [item['inCollection'] + '/' + item['label'] for item in _tdm_all_kdm_collections if item['_type'] == "Collection" and item['id'] == _TDM_KDM_COLLECTION_UUID][0]
PHYSICAL_MODEL_PATH = [item['inCollection'] + '/' + item['label'] for item in _tdm_all_kdm_collections if item['_type'] == 'Collection' and item.get('label') == _PHYSICAL_MODEL_LABEL][0]
LOGICAL_MODEL_PATH = [item['inCollection'] + '/' + item['label'] for item in _tdm_all_kdm_collections if item['_type'] == 'Collection' and item.get('label') == _LOGICAL_MODEL_LABEL][0]

dnk_client = DNKClient()
_dnk_all_kdm_collections = requests.get(f"{config.base_url}/api/{config.database_name}/collections/{_DNK_KDM_COLLECTION_UUID}/download?mediaType=application%2Fjson&format=JSON&attachment=true&language=de&v=3&baseTenant=true&downloadName=Metadaten+Export&downloadKey=download.json&resourceTypes=Collection", headers=dataspot_auth.get_headers()).json()
_dnk_kdm_incollection_path = [item['inCollection'] for item in _dnk_all_kdm_collections if item['_type'] == "Collection" and item['id'] == _DNK_KDM_COLLECTION_UUID][0]
_dnk_kdm_collection_label = [item['label'] for item in _dnk_all_kdm_collections if item['_type'] == "Collection" and item['id'] == _DNK_KDM_COLLECTION_UUID][0]
DNK_KDM_COLLECTION_PATH = f"{_dnk_kdm_incollection_path}/{_dnk_kdm_collection_label}"

# Logging configuration
# TODO: Not sure how we want to implement logging so that it works system-wide
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)


def _html_to_markdown(html_string: str | None) -> str:
    if not html_string:
        return ""

    # 1. Convert HTML to Markdown
    # we use strip=True to remove unnecessary whitespace around tags
    markdown_text = md(html_string, strip=['span']).strip()

    # 2. Handle the &nbsp; entities
    # markdownify handles most, but to be absolutely sure about &nbsp;
    # and to clean up double newlines:
    markdown_text = html.unescape(markdown_text)
    markdown_text = markdown_text.replace('\u00a0', ' ')

    # 3. Fine-tuning the line breaks
    # HTML <p> tags often result in double newlines (\n\n)
    # We ensure the formatting matches your requirement exactly
    markdown_text = markdown_text.replace('\n\n\n', '\n\n').strip()
    return markdown_text


def extract_from_kdm() -> Dict[str, List[Dict[str, Any]]]:
    """
    1. EXTRACT: Reads data from the "Kantonaler Datenmarkt" (KDM).
    """
    logger.info("Starting extraction from KDM...")

    data = {"logical_entities": [],
            "logical_attributes": [],
            "physical_entities": [],
            "physical_attributes": [],
            "data_owners": [],
            "logical_attributes_data_owner_attributions": [],
    }

    try:
        response = kdm_client.get(KDM_API_URL + "/modell/logisch")
        response.raise_for_status()

        data_logical = response.json()

        data["logical_entities"] = data_logical["entitaeten"]
        data["logical_attributes"] = data_logical["attribute"]

        logger.info(f"Successfully extracted {len(data['logical_entities'])} logical entities and {len(data['logical_attributes'])} logical attributes from KDM.")
    except requests.exceptions.RequestException as e:
        logger.error(f"Error reading logical model from KDM: {e}")
        return dict()

    try:
        response = kdm_client.get(KDM_API_URL + "/modell/physisch")
        response.raise_for_status()

        data_physical = response.json()

        data["physical_entities"] = data_physical["entities"]
        data["physical_attributes"] = data_physical["attributes"]

        logger.info(f"Successfully extracted {len(data['physical_entities'])} physical entities and {len(data['physical_attributes'])} physical attributes from KDM.")
    except requests.exceptions.RequestException as e:
        logger.error(f"Error reading physical model from KDM: {e}")
        return dict()

    try:
        response = kdm_client.get(KDM_API_URL + "/modell/dateneigner")
        response.raise_for_status()

        data_data_owners = response.json()

        data["data_owners"] = data_data_owners

        logger.info(f"Successfully extracted {len(data['data_owners'])} data owners from KDM.")
    except requests.exceptions.RequestException as e:
        logger.error(f"Error reading logical model from KDM: {e}")
        return dict()

    try:
        response = kdm_client.get(KDM_API_URL + "/modell/logisch/dateneignerzuordnungen")
        response.raise_for_status()

        data_logical_data_owner_assignments = response.json()

        # Filter out expired assignments
        for assignment in data_logical_data_owner_assignments:
            if 'bis' in assignment:
                assignment_expiration_date = datetime.date.fromisoformat(assignment['bis'])
                if assignment_expiration_date < datetime.date.today():
                    continue
            data["logical_attributes_data_owner_attributions"].append(assignment)

        logger.info(f"Successfully extracted {len(data['logical_attributes_data_owner_attributions'])} data owner attributions on logical attributes from KDM.")
    except requests.exceptions.RequestException as e:
        logger.error(f"Error reading logical model from KDM: {e}")
        return dict()

    return data


def transform_to_datenbankobjekte_json(raw_data: Dict[str, List[Dict[str, Any]]]) -> List[Dict[str, Any]]:
    """
    2a. TRANSFORM: Formats the data as JSON suitable for the Datenbankobjekte Catalog.
    """
    logger.info("Transforming data into JSON format for the Datenbankobjekte catalog...")
    transformed_data = []

    ### Physisches Modell ###
    physical_entities: List[Dict[str, Any]] = raw_data['physical_entities']
    physical_entities.sort(key=lambda d: d['id'])

    physical_entity_names_by_id = {item['id']: item['name'] for item in physical_entities}

    physical_attributes = raw_data['physical_attributes']
    physical_attributes.sort(key=lambda d: d['id'])

    # 1. Collection
    item = {
        "_type": "Collection",
        "label": f"{_PHYSICAL_MODEL_LABEL}",
        "inCollection": _tdm_kdm_collection_path,
    }
    transformed_data.append(item)

    # 2. UmlClass
    for entity in physical_entities:
        item = {
            "_type": "UmlClass",
            "label": entity['name'],
            "stereotype": "kdm_physical_entity",
            "inCollection": PHYSICAL_MODEL_PATH,
            "physicalName": entity['name'],
            "kdm_id": entity['id'],
        }
        transformed_data.append(item)

    # 3. UmlDatatype
    physical_datatypes = sorted(list(set([item['datentyp'] for item in physical_attributes])))
    for datatype in physical_datatypes:
        item = {
            "_type": "UmlDatatype",
            "label": datatype,
            "inCollection": PHYSICAL_MODEL_PATH,
        }
        transformed_data.append(item)

    # 4. UmlAttribute
    for attribute in physical_attributes:
        item = {
            "_type": "UmlAttribute",
            "hasDomain": f"{PHYSICAL_MODEL_PATH}/{physical_entity_names_by_id[attribute['entityId']]}",
            "label": attribute['name'],
            "hasRange": f"{PHYSICAL_MODEL_PATH}/{attribute['datentyp']}",
            "order": attribute['id'],
            "physicalName": attribute['name'],
        }
        transformed_data.append(item)

    # 5. Deployment
    for entity in physical_entities:
        item = {
            "_type": "Deployment",
            "deploymentOf": f"{PHYSICAL_MODEL_PATH}/{entity['name']}",
            "deployedIn": "/Systeme/Kantonaler Datenmarkt (KDM)",
        }
        transformed_data.append(item)

    ### Logisches Modell ###
    logical_entities: List[Dict[str, Any]] = raw_data["logical_entities"]
    logical_entities.sort(key=lambda d: d["id"])

    logical_entity_names_by_id = {item['id']: item['name'] for item in logical_entities}

    logical_attributes = raw_data['logical_attributes']
    logical_attributes.sort(key=lambda d: d["id"])

    logical_attributes_by_id = {item['id']: item for item in logical_attributes}

    # 1. Collection
    item = {
        "_type": "Collection",
        "label": f"{_LOGICAL_MODEL_LABEL}",
        "inCollection": _tdm_kdm_collection_path,
    }
    transformed_data.append(item)

    # 2. UmlClass
    for entity in logical_entities:
        item = {
            "_type": "UmlClass",
            "label": entity['name'],
            "stereotype": "kdm_logical_entity",
            "inCollection": LOGICAL_MODEL_PATH,
            "physicalName": entity['name'],
            "kdm_id": entity['id'],
        }
        if 'base' in entity:
            item['subtypeOf'] = f"{LOGICAL_MODEL_PATH}/{entity['base']}"
        transformed_data.append(item)

    # 3. UmlDatatype
    logical_datatypes = sorted(list(set([item['datentyp'] for item in logical_attributes])))
    for datatype in logical_datatypes:
        if datatype in logical_entity_names_by_id.values():
            continue
        item = {
            "_type": "UmlDatatype",
            "label": datatype,
            "inCollection": LOGICAL_MODEL_PATH,
        }
        transformed_data.append(item)

    # 4. UmlAttribute
    for attribute in logical_attributes:
        item = {
            "_type": "UmlAttribute",
            "hasDomain": f"{LOGICAL_MODEL_PATH}/{logical_entity_names_by_id[attribute['entitaetId']]}",
            "label": attribute['name'],
            "hasRange": f"{LOGICAL_MODEL_PATH}/{attribute['datentyp']}",
            "order": attribute['id'],
            "physicalName": attribute['name'],
            "identifying": False,
            "cardinality" : "ONE",
        }
        if attribute['isPk']:
            item['identifying'] = True
        if attribute['isCollection']:
            item['cardinality'] = "MANY"
        transformed_data.append(item)

    # 5. Derivation
    for physical_attribute in physical_attributes:
        if physical_attribute.get('logicalAttributeIds') is None:
            continue
        for logical_attribute_id in physical_attribute['logicalAttributeIds']:
            physical_entity_label = physical_entity_names_by_id[physical_attribute['entityId']]
            physical_attribute_label = physical_attribute['name']

            logical_attribute = logical_attributes_by_id[logical_attribute_id]
            logical_entity_label = logical_entity_names_by_id[logical_attribute['entitaetId']]
            logical_attribute_label = logical_attribute['name']

            item = {
                "_type": "Derivation",
                "derivedFrom": f"{PHYSICAL_MODEL_PATH}/{physical_entity_label}/{physical_attribute_label}",
                "derivedTo": f"{LOGICAL_MODEL_PATH}/{logical_entity_label}/{logical_attribute_label}",
            }
            transformed_data.append(item)

    # 6. Deployment
    for logical_entity in logical_entities:
        item = {
            "_type": "Deployment",
            "deploymentOf": f"{LOGICAL_MODEL_PATH}/{logical_entity['name']}",
            "deployedIn": "/Systeme/Kantonaler Datenmarkt (KDM)",
        }
        transformed_data.append(item)


    with open("kdm_import_datenbankobjekte.json", "w", encoding="UTF-8") as f:
        f.write(json.dumps(transformed_data, ensure_ascii=False, indent=4))

    return transformed_data


def transform_to_datenprodukte_json(
    raw_data: Dict[str, List[Dict[str, Any]]],
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    """
    2b. TRANSFORM: Formats the data as JSON suitable for the Datenprodukte Catalog.
    Also returns groups of logical attributes that share a label within the same entity.
    """
    logger.info("Transforming data into JSON format for the Datenprodukte catalog...")
    transformed_data = []
    duplicate_groups_by_key: Dict[Tuple[Any, str], Dict[str, Any]] = {}

    logical_entities: List[Dict[str, Any]] = raw_data["logical_entities"]
    logical_entities.sort(key=lambda d: d["id"])

    logical_entity_names_by_id = {item['id']: item['name'] for item in logical_entities}

    logical_attributes = raw_data['logical_attributes']
    logical_attributes.sort(key=lambda d: d["id"])

    logical_attributes_by_entitaetId = {}
    for item in logical_attributes:
        if item['entitaetId'] in logical_attributes_by_entitaetId:
            logical_attributes_by_entitaetId[item['entitaetId']].append(item)
        else:
            logical_attributes_by_entitaetId[item['entitaetId']] = [item]

    if any(Counter([item['id'] for item in raw_data['data_owners']])) > 1:
        raise Exception("Data owners in KDM are not unique!")

    data_owners_by_id = {item['id']: item['name'] for item in raw_data['data_owners']}
    data_owners_by_logical_attribute_id = {item['attributId']: data_owners_by_id[item['dateneignerId']] for item in raw_data['logical_attributes_data_owner_attributions']}

    # 1. Collection
    item = {
        "_type": "Collection",
        "label": _dnk_kdm_collection_label,
        "inCollection": _dnk_kdm_incollection_path,
    }
    transformed_data.append(item)

    # 2. Dataset
    for entity in logical_entities:
        item = {
            "_type": "Dataset",
            "label": f"{entity['name']} (KDM)",
            "actualLabel": entity['name'],
            "order": entity['id'],
            "description": f"https://kdm.bs.ch/protected/modell/logisch/entitaeten/{entity['id']}",
            "inCollection": DNK_KDM_COLLECTION_PATH,
        }
        transformed_data.append(item)

    # 3. Composition
    for entity_id in logical_attributes_by_entitaetId:
        #current_data_owners = set()
        logical_entity_name = logical_entity_names_by_id[entity_id]
        logical_attributes_of_entity = logical_attributes_by_entitaetId[entity_id]
        logical_attributes_of_entity_label_counts = Counter([item.get('label', f"({item['name']})") for item in logical_attributes_of_entity])
        for attribute in logical_attributes_of_entity:
            logical_attribute_name = attribute['name']
            logical_attribute_label = attribute.get('label', f"({logical_attribute_name})") # Fill in missing values
            dbo_attribute_path = f"/Datenbankobjekte/{LOGICAL_MODEL_PATH}/{logical_entity_name}/{logical_attribute_name}"
            datentyp = attribute['datentyp']
            if datentyp in KDM_DATATYPE_MAPPING:
                composed_of = f"/Datentypen (fachlich)/{escape_special_chars(KDM_DATATYPE_MAPPING[datentyp])}"
            else:
                composed_of = f"{datentyp} (KDM)"

            item = {
                "_type": "Composition",
                "componentOf": f"{logical_entity_name} (KDM)",
                "actualLabel": attribute.get('label', ''),
                "label": logical_attribute_label,
                "composedOf": composed_of,
                "order": attribute['id'],
                "title": "",
                "description": "",
                "customId": attribute['id'],
                "kdmDataOwner": data_owners_by_logical_attribute_id.get(attribute['id'], "")
            }
            #if attribute['id'] in data_owners_by_logical_attribute_id:
            #    current_data_owners.add(data_owners_by_logical_attribute_id[attribute['id']])
            if 'beschreibung' in attribute:
                item['description'] = _html_to_markdown(attribute['beschreibung'])
            if logical_attributes_of_entity_label_counts[logical_attribute_label] > 1:
                item["label"] = f"{logical_attribute_label} ({logical_attribute_name})"
                group_key = (entity_id, logical_attribute_label)
                if group_key not in duplicate_groups_by_key:
                    duplicate_groups_by_key[group_key] = {
                        "label": logical_attribute_label,
                        "attribute_ids": [],
                    }
                duplicate_groups_by_key[group_key]["attribute_ids"].append(attribute["id"])
            transformed_data.append(item)
            transformed_data.append({
                "_type": "Derivation",
                "derivedTo": (
                    f"{escape_special_chars(f'{logical_entity_name} (KDM)')}/"
                    f"{escape_special_chars(item['label'])}"
                ),
                "derivedFrom": dbo_attribute_path,
            })
        #print(f"Datenprodukt '{logical_entity_name}' has {len(current_data_owners)} Data Owners: {current_data_owners}")

    # 4. Deployment
    for entity in logical_entities:
        item = {
            "_type": "Deployment",
            "deploymentOf": f"{logical_entity_names_by_id[entity['id']]} (KDM)",
            "deployedIn": "/Systeme/Kantonaler Datenmarkt (KDM)",
        }
        transformed_data.append(item)

    with open("kdm_import_datenprodukte.json", "w", encoding="UTF-8") as f:
        f.write(json.dumps(transformed_data, ensure_ascii=False, indent=4))

    duplicate_groups = []
    for group in duplicate_groups_by_key.values():
        attribute_ids = sorted(group["attribute_ids"])
        duplicate_groups.append({
            "label": group["label"],
            "attribute_ids": attribute_ids,
            "urls": [
                f"https://kdm.bs.ch/protected/modell/logisch/attribute/{attribute_id}"
                for attribute_id in attribute_ids
            ],
        })

    colliding_attribute_count = sum(len(group["attribute_ids"]) for group in duplicate_groups)
    logger.info(
        f"Found {len(duplicate_groups)} duplicate logical attribute label groups "
        f"({colliding_attribute_count} attributes)."
    )

    return transformed_data, duplicate_groups


def _send_duplicate_label_mail(duplicate_groups: List[Dict[str, Any]]) -> None:
    """Notify technical recipients about logical attributes that share a label within an entity."""
    if not duplicate_groups:
        return

    n = len(duplicate_groups)
    email_subject = f"[{config.database_name}] KDM import: {n} duplicate logical attribute labels"
    email_text = "Hi there,\n\n"
    email_text += "Folgende Logische Attribute haben innerhalb einer Entität das gleiche Label:\n"
    for group in duplicate_groups:
        email_text += f"- {group['label']}: {' & '.join(group['urls'])}\n"
    email_text += "\nBest regards,\n"
    email_text += "Your Dataspot KDM Import Assistant"

    try:
        msg = email_helpers.create_email_msg(subject=email_subject, text=email_text)
        email_helpers.send_email(msg, technical_only=True)
        logger.info("Email notification sent successfully")
    except Exception as e:
        logger.error(f"Failed to send email notification: {str(e)}")
        logger.info("Continuing execution despite email failure")


def load_into_catalog(datenbankobjekte_json: List[Dict[str, Any]], datenprodukte_json: List[Dict[str, Any]]) -> bool:
    """
    3. LOAD: Imports the formatted data into the Data Catalog.
    """
    if not datenbankobjekte_json or not datenprodukte_json:
        logger.warning("No data available for import.")
        return False

    try:
        # 1. Upload Datenbankobjekte: ADD (Add new Datenbankobjekte)
        logger.info(f"Importing {len(datenbankobjekte_json)} entries into Datenbankobjekte (ADD)...")
        logger.debug("Breakdown:")
        type_counts = Counter([item['_type'] for item in datenbankobjekte_json])
        for t in type_counts:
            logger.debug(f"  - {t}:   {type_counts[t]}")
        logger.debug("")

        tdm_client.upload_via_upload_api(scheme_name=config.tdm_scheme_name,
                                         data=datenbankobjekte_json,
                                         operation="ADD",
                                         dry_run=False,
                                         on_insert=STATUS_ON_INSERT,
                                         on_update=STATUS_ON_UPDATE)

        # 2. Upload Datenprodukte: REPLACE
        logger.info(f"Importing {len(datenprodukte_json)} entries into Datenprodukte (REPLACE)...")
        logger.debug("Breakdown:")
        type_counts = Counter([item['_type'] for item in datenprodukte_json])
        for t in type_counts:
            logger.debug(f"  - {t}:   {type_counts[t]}")
        logger.debug("")

        dnk_client.upload_via_upload_api(scheme_name=config.dnk_scheme_name,
                                         data=datenprodukte_json,
                                         operation="REPLACE",
                                         dry_run=False,
                                         on_insert=STATUS_ON_INSERT,
                                         on_update=STATUS_ON_UPDATE,
                                         on_delete=STATUS_ON_DELETE)

        # 3. Upload Datenbankobjekte: REPLACE (Delete Datenbankobjekte that no longer exist)
        logger.info(f"Importing {len(datenbankobjekte_json)} entries into Datenbankobjekte (REPLACE)...")
        logger.debug("Breakdown:")
        type_counts = Counter([item['_type'] for item in datenbankobjekte_json])
        for t in type_counts:
            logger.debug(f"  - {t}:   {type_counts[t]}")
        logger.debug("")

        tdm_client.upload_via_upload_api(scheme_name=config.tdm_scheme_name,
                                         data=datenbankobjekte_json,
                                         operation="REPLACE",
                                         dry_run=False,
                                         on_insert=STATUS_ON_INSERT,
                                         on_update=STATUS_ON_UPDATE,
                                         on_delete=STATUS_ON_DELETE)

        logger.info("Import into the data catalog completed successfully.")
        return True
    except Exception as e:
        logger.error(f"Error importing into the data catalog: {e}")
        return False


def main():
    """
    Main control for the ETL process.
    """
    logger.info("--- ETL Process Start: KDM -> Data Catalog ---")

    # Step 1: Extract
    raw_data = extract_from_kdm()

    if raw_data:
        # Step 2: Transform
        datenbankobjekte_json = transform_to_datenbankobjekte_json(raw_data)
        datenprodukte_json, duplicate_label_groups = transform_to_datenprodukte_json(raw_data)

        _send_duplicate_label_mail(duplicate_label_groups)

        # Step 3: Load
        success = load_into_catalog(datenbankobjekte_json=datenbankobjekte_json, datenprodukte_json=datenprodukte_json)

        if success:
            logger.info("ETL process finished successfully.")
        else:
            logger.error("ETL process failed during the data loading phase.")
    else:
        logger.error("ETL process aborted: No data received from KDM.")


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(filename)s:%(lineno)d %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
        force=True,
        )
    main()
