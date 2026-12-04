import csv
import logging
import re
from pathlib import Path
from typing import Optional

from toolbox.api.datagalaxy_api import PATH_SEPARATOR
from toolbox.api.datagalaxy_api_modules import DataGalaxyApiModules
from toolbox.api.http_client import HttpClient
from toolbox.commands.utils import config_workspace

# CSV columns
STEP = 'Étape'
LAYER = 'Couche'
SCHEMA = 'Schéma'
TABLE = 'Table / objet'
COLUMN = 'Colonne'
FED_BY = 'Alimenté par (étape)'
TRANSFORMATION = 'Type de transformation'
PROCESS = 'Nom du traitement / requête'
RULE = 'Règle (ID)'

# Dictionary sources (names) of each layer ("Couche")
LAYER_SOURCES = {
    'Source ERP': ['NAV-BL'],
    'Bronze': ['navision_lh_bronze'],
    'Silver': ['base_decisionnelle_lh_silver'],
    'Gold': ['sales_lh_gold', 'reference_lh_gold'],
}

# Parent data flow of the data processings
DATA_FLOW = 'Notebooks'
DATA_FLOW_TECHNOLOGY = 'fabric'

# Uses: Power BI rows ("Couche" starting with this prefix) are objects of this dataset
POWER_BI_LAYER = 'Power BI'
USAGE_DATASET = 'ARR_V4'

# "E14" or "E14 (ARRDate)" or "E16 (MontantArrJour, dates, TypeArr)"
FEEDER_REGEX = re.compile(r'(E\d+)\s*(?:\(([^)]*)\))?')


def create_lineage(url: str,
                   token: str,
                   workspace_name: str,
                   version_name: Optional[str],
                   file_path: str,
                   http_client: HttpClient) -> int:
    workspace = config_workspace(
        mode="target",
        url=url,
        token=token,
        workspace_name=workspace_name,
        version_name=version_name,
        http_client=http_client
    )
    if not workspace:
        return 1

    lineage_file = Path(file_path)
    if not lineage_file.exists():
        logging.warning(f'create-lineage - No lineage file found at {lineage_file}, aborting.')
        return 1
    with open(lineage_file, encoding='utf-8-sig', newline='') as f:
        rows = list(csv.DictReader(f, delimiter=';'))
    logging.info(f"create-lineage - Lineage file loaded successfully ({len(rows)} rows)")

    def api(module):
        return DataGalaxyApiModules(url=url, token=token, workspace=workspace, module=module, http_client=http_client)

    # Rows of each step, used to find the tables of a feeding step
    rows_by_step = {}
    for row in rows:
        rows_by_step.setdefault(row[STEP].strip(), []).append(row)

    tables, fields = index_dictionary(api("Dictionary"), workspace_name)
    create_dictionary_lineage(workspace_name, rows, rows_by_step, tables, fields, api("DataProcessing"), api("Links"))
    create_usage_links(workspace_name, rows, rows_by_step, tables, fields, api("Uses"), api("Links"))
    return 0


def create_dictionary_lineage(workspace_name: str, rows: list, rows_by_step: dict, tables: dict, fields: dict,
                              dataprocessing_api: DataGalaxyApiModules, links_api: DataGalaxyApiModules):
    """Lineage inside the dictionary: data processings (in the data flow) with the dictionary objects as inputs / outputs."""

    # { dp name: { dpi name: dpi } }, inputs and outputs being dictionary objects
    dataprocessings = {}
    for row in rows:
        if row[LAYER].strip() not in LAYER_SOURCES:
            continue
        step = row[STEP].strip()
        feeders = [(s, c) for s, c in FEEDER_REGEX.findall(row[FED_BY]) if s != step]
        if not feeders:
            continue  # source object, or computed inside its own step

        outputs = find_objects(row, tables, fields)
        if not outputs:
            logging.warning(f'create-lineage - {step} "{row[TABLE]}" / "{row[COLUMN]}" not found in dictionary, skipping.')
            continue

        inputs = []
        for feeder_step, feeder_columns in feeders:
            feeder_rows = rows_by_step.get(feeder_step, [])
            columns = [c.strip() for c in feeder_columns.split(',')] if feeder_columns else [row[COLUMN]]
            found = find_feeder_objects(row, feeder_rows, columns, tables, fields)
            if not found:
                logging.warning(f'create-lineage - No dictionary object found for feeding step {feeder_step} of {step} "{row[TABLE]}" / "{row[COLUMN]}".')
            inputs += found
        if not inputs:
            continue

        dpis = dataprocessings.setdefault(process_name(row), {})
        for output in outputs:
            dpi = dpis.setdefault(output['name'], {'summary': row[TRANSFORMATION].strip(), 'inputs': {}, 'outputs': {}})
            dpi['outputs'][output['id']] = output
            dpi['inputs'].update({input['id']: input for input in inputs})
    logging.info(f'create-lineage - {len(dataprocessings)} data processings to create')
    if not dataprocessings:
        return

    # 1. Data processings and their items (inputs / outputs sent in the bulktree are ignored by the API)
    # Only the data flow holds the technology, the API refuses it on its children
    bulktree = [{
        'name': DATA_FLOW,
        'technicalName': DATA_FLOW,
        'type': 'DataFlow',
        'technologyCode': DATA_FLOW_TECHNOLOGY,
        'children': [{
            'name': dp_name,
            'technicalName': dp_name,
            'type': 'DataProcessing',
            # inputs / outputs are mandatory (the API answers 500 without them), even if ignored
            'dataProcessingItems': [{'name': name, 'technicalName': name, 'type': 'Undefined', 'summary': dpi['summary'], 'inputs': [], 'outputs': []}
                                    for name, dpi in dpis.items()]
        } for dp_name, dpis in dataprocessings.items()]
    }]
    dataprocessing_api.bulk_upsert_tree(workspace_name=workspace_name, bulktree=bulktree)

    # 2. Links between data processings and dictionary objects. They must exist before the links of the items.
    dp_ids = {dp['path']: dp['id'] for page in dataprocessing_api.list_objects(workspace_name) for dp in page}
    dp_links = []
    dpi_links = []
    for dp_name, dpis in dataprocessings.items():
        dp_id = dp_ids[PATH_SEPARATOR + DATA_FLOW + PATH_SEPARATOR + dp_name]
        dpi_ids = {item['name']: item['id'] for item in dataprocessing_api.list_object_items(workspace_name, dp_id)}
        for dpi_name, dpi in dpis.items():
            if dpi_name not in dpi_ids:
                logging.error(f'create-lineage - Item "{dpi_name}" of data processing "{dp_name}" was not created, skipping its links.')
                continue
            for link_type, key in [('HasInput', 'inputs'), ('HasOutput', 'outputs')]:
                for object_id in dpi[key]:
                    dp_link = {'fromId': dp_id, 'toId': object_id, 'type': link_type}
                    if dp_link not in dp_links:
                        dp_links.append(dp_link)
                    dpi_links.append({'fromId': dpi_ids[dpi_name], 'toId': object_id, 'type': link_type})

    # 3. Links between data processing items and dictionary objects
    for links in [dp_links, dpi_links]:
        for start in range(0, len(links), 5000):
            links_api.bulk_upsert_tree(workspace_name=workspace_name, bulktree=links[start:start + 5000], links_by_id=True)
    logging.info(f'create-lineage - {len(dp_links)} data processing links and {len(dpi_links)} data processing item links created')


def create_usage_links(workspace_name: str, rows: list, rows_by_step: dict, tables: dict, fields: dict,
                       usages_api: DataGalaxyApiModules, links_api: DataGalaxyApiModules):
    """
    Lineage of the Power BI dataset:
    - "Calls" links from each object to the objects of the dataset it is computed from
    - "Uses" links from each object to the dictionary objects it is loaded from
    """
    usages = index_usages(usages_api, workspace_name)
    if usages is None:
        logging.warning(f'create-lineage - Dataset "{USAGE_DATASET}" not found in Uses, skipping Power BI lineage.')
        return

    links = []
    uses_links = []
    for row in rows:
        if not row[LAYER].strip().startswith(POWER_BI_LAYER):
            continue
        step = row[STEP].strip()
        output = find_usage(usages, row[TABLE], row[COLUMN])
        if output is None:
            logging.warning(f'create-lineage - {step} "{row[TABLE]}" / "{row[COLUMN]}" not found in dataset {USAGE_DATASET}, skipping.')
            continue

        inputs = []
        for feeder in row[FED_BY].split(';'):
            feeder = feeder.strip()
            step_match = FEEDER_REGEX.fullmatch(feeder)
            dax_match = re.fullmatch(r'(.+)\[(.+)\]', feeder)
            if step_match:
                # "E16" or "E16 (Montant ARR)": columns of another Power BI step
                feeder_step, feeder_columns = step_match.groups()
                feeder_rows = rows_by_step.get(feeder_step, [])
                if feeder_step == step or not feeder_rows or not feeder_rows[0][LAYER].strip().startswith(POWER_BI_LAYER):
                    continue  # the dictionary -> Uses lineage is not handled here
                feeder_tables = {r[TABLE].strip() for r in feeder_rows}
                columns = [c.strip() for c in feeder_columns.split(',')] if feeder_columns else [row[COLUMN]]
                found = [find_usage(usages, t, c) for t in feeder_tables for c in columns]
                found = [f for f in found if f] or [find_usage(usages, t) for t in feeder_tables]
            elif dax_match:
                # "fARR[TypeArr]": DAX reference to a column
                found = [find_usage(usages, *dax_match.groups())]
            else:
                # "ARR BoP": another object of the same table
                found = [find_usage(usages, row[TABLE], feeder)]
            found = [f for f in found if f]
            if not found:
                logging.warning(f'create-lineage - "{feeder}" (feeding {step} "{row[TABLE]}" / "{row[COLUMN]}") not found in dataset {USAGE_DATASET}.')
            inputs += found

        for input in inputs:
            link = {'fromId': output['id'], 'toId': input['id'], 'type': 'Calls'}
            if input['id'] != output['id'] and link not in links:
                links.append(link)

        for source in find_dictionary_sources(row, rows_by_step, tables, fields, usages):
            link = {'fromId': output['id'], 'toId': source['id'], 'type': 'Uses'}
            if link not in uses_links:
                uses_links.append(link)

    if links:
        links_api.bulk_upsert_tree(workspace_name=workspace_name, bulktree=links, links_by_id=True)
    logging.info(f'create-lineage - {len(links)} "Calls" links created in dataset {USAGE_DATASET}')
    if uses_links:
        links_api.bulk_upsert_tree(workspace_name=workspace_name, bulktree=uses_links, links_by_id=True)
    logging.info(f'create-lineage - {len(uses_links)} "Uses" links created from dataset {USAGE_DATASET} to the dictionary')


def find_dictionary_sources(row: dict, rows_by_step: dict, tables: dict, fields: dict, usages: dict) -> list:
    """
    Dictionary objects feeding a Power BI row, only as written in the file:
    - "E14 (ARRDate)": the named columns of the dictionary step, "E14": the column with the same name (the tables for a table row)
    - a Power BI step missing in the dataset (e.g. a Power Query expression) is crossed, for the rows it documents only
    """
    step = row[STEP].strip()
    table_row = is_table_column(row[COLUMN])
    result = []
    for feeder_step, feeder_columns in FEEDER_REGEX.findall(row[FED_BY]):
        feeder_rows = rows_by_step.get(feeder_step, [])
        if feeder_step == step or not feeder_rows:
            continue
        columns = [c.strip() for c in feeder_columns.split(',')] if feeder_columns else [row[COLUMN]]
        found = []
        if feeder_rows[0][LAYER].strip() in LAYER_SOURCES:
            feeder_tables = find_step_tables(feeder_rows, tables)
            found = feeder_tables if table_row else [f for c in columns for f in find_columns(feeder_tables, c, fields)]
        elif feeder_rows[0][LAYER].strip().startswith(POWER_BI_LAYER):
            names = {c.lower() for c in columns}
            for feeder_row in feeder_rows:
                same_object = is_table_column(feeder_row[COLUMN]) if table_row else feeder_row[COLUMN].strip().lower() in names
                if same_object and find_usage(usages, feeder_row[TABLE], feeder_row[COLUMN]) is None:
                    found += find_dictionary_sources(feeder_row, rows_by_step, tables, fields, usages)
        else:
            continue
        if not found and feeder_rows[0][LAYER].strip() in LAYER_SOURCES:
            logging.warning(f'create-lineage - No dictionary object found in {feeder_step} for {step} "{row[TABLE]}" / "{row[COLUMN]}".')
        result += [f for f in found if f not in result]
    return result


def is_table_column(column: str) -> bool:
    """Rows describing a whole table have an empty column or a column in parenthesis, e.g. "(table)"."""
    return not column.strip() or column.strip().startswith('(')


def index_dictionary(dictionary_api: DataGalaxyApiModules, workspace_name: str):
    """
    Fetch all tables and columns of the dictionary.
    Returns { (source name, table name): [tables] } and { (table path, column name): [columns] }, names being lowercased.
    """
    tables = {}
    fields = {}
    for source_page in dictionary_api.list_objects(workspace_name):
        for source in source_page:
            for page in dictionary_api.list_children_objects(workspace_name, source['id'], "structures"):
                for table in page:
                    for name in {table['name'].lower(), table.get('technicalName', table['name']).lower()}:
                        tables.setdefault((source['name'], name), []).append(table)
            for page in dictionary_api.list_children_objects(workspace_name, source['id'], "fields"):
                for field in page:
                    parent_path = field['path'].rsplit(PATH_SEPARATOR, 1)[0]
                    for name in {field['name'].lower(), field.get('technicalName', field['name']).lower()}:
                        fields.setdefault((parent_path, name), []).append(field)
    return tables, fields


def find_tables(row: dict, tables: dict) -> list:
    """Find the dictionary tables of a row, in the sources of its layer. "Table / objet" can hold several tables separated by ';'."""
    schema = re.sub(r'\s*\(.*\)', '', row[SCHEMA]).strip()  # "dbo (supposé)" -> "dbo"
    result = []
    for table_name in row[TABLE].split(';'):
        candidates = []
        for source_name in LAYER_SOURCES.get(row[LAYER].strip(), []):
            candidates += tables.get((source_name, table_name.strip().lower()), [])
        # The same table can exist in several schemas of a source (e.g. dbo and new): keep the one of the CSV if found
        in_schema = [t for t in candidates if schema in t['path'].split(PATH_SEPARATOR)]
        result += in_schema or candidates
    return result


def find_columns(tables: list, column_name: str, fields: dict) -> list:
    result = []
    for table in tables:
        result += fields.get((table['path'], column_name.strip().lower()), [])
    return result


def find_objects(row: dict, tables: dict, fields: dict) -> list:
    """The column of the row, or the table itself when the row describes the whole table, e.g. "(table)"."""
    row_tables = find_tables(row, tables)
    if not row[COLUMN].strip() or row[COLUMN].strip().startswith('('):
        return row_tables
    return find_columns(row_tables, row[COLUMN], fields)


def find_step_tables(step_rows: list, tables: dict) -> list:
    result = []
    for step_row in step_rows:
        result += [t for t in find_tables(step_row, tables) if t not in result]
    return result


def find_feeder_objects(row: dict, feeder_rows: list, columns: list, tables: dict, fields: dict) -> list:
    """
    Columns with the same name in the tables of the feeding step.
    Otherwise, for a column, the columns of the feeding step sharing a rule ("Règle (ID)") with it.
    Otherwise the tables of the feeding step.
    """
    feeder_tables = find_step_tables(feeder_rows, tables)
    found = []
    for column in columns:
        found += find_columns(feeder_tables, column, fields)
    if not found and not row[COLUMN].strip().startswith('('):
        rules = split(row.get(RULE))
        for feeder_row in feeder_rows:
            if rules & split(feeder_row.get(RULE)):
                found += [o for o in find_objects(feeder_row, tables, fields) if o not in found]
    return found or feeder_tables


def split(value: Optional[str]) -> set:
    """ "R05 ; R19" -> {'R05', 'R19'} """
    return {part.strip() for part in (value or '').split(';') if part.strip()}


def index_usages(usages_api: DataGalaxyApiModules, workspace_name: str) -> Optional[dict]:
    """
    Objects of the dataset, by lowercased path relative to the dataset: { ('farr',): table, ('farr', 'montant arr'): field }.
    None if the dataset does not exist.
    """
    objects = [usage for page in usages_api.list_objects(workspace_name) for usage in page]
    dataset = next((u for u in objects if u['type'] == 'DataSet' and u['name'] == USAGE_DATASET), None)
    if dataset is None:
        return None
    # Filter on the technical path: the report of the dataset can have the same functional path
    prefix = dataset['functionalPath'] + PATH_SEPARATOR
    return {tuple(u['functionalPath'][len(prefix):].lower().split(PATH_SEPARATOR)): u
            for u in objects if u['path'].startswith(dataset['path'] + PATH_SEPARATOR)}


def find_usage(usages: dict, table: str, column: str = '') -> Optional[dict]:
    """The column of a table of the dataset, or the table itself when there is no column or for "(table)"."""
    column = column.strip()
    if not column or column.startswith('('):
        return usages.get((table.strip().lower(),))
    return usages.get((table.strip().lower(), column.lower()))


def process_name(row: dict) -> str:
    """Name of the data processing, without the trailing details in parenthesis. Defaults to the step and table."""
    name = re.sub(r'\s*\(.*\)\s*$', '', row[PROCESS]).strip()
    return name or f"{row[STEP].strip()} - {row[TABLE].strip()}"


# Parsers
def create_lineage_parse(subparsers):
    # create the parser for the "create_lineage" command
    create_lineage_parse = subparsers.add_parser('create-lineage', help='create-lineage help')
    create_lineage_parse.add_argument(
        '--url',
        type=str,
        help='url environnement',
        required=True)
    create_lineage_parse.add_argument(
        '--token',
        type=str,
        help='token environnement',
        required=True)
    create_lineage_parse.add_argument(
        '--workspace',
        type=str,
        help='workspace name',
        required=True)
    create_lineage_parse.add_argument(
        '--version',
        type=str,
        help='version name')
    create_lineage_parse.add_argument(
        '--file-path',
        type=str,
        help='path to the lineage CSV file (";" separated)',
        required=True)
