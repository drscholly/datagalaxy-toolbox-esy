from toolbox.api.datagalaxy_api_modules import DataGalaxyApiModules
from toolbox.api.http_client import HttpClient
from toolbox.commands.create_lineage import create_lineage, find_feeder_objects

HEADER = 'Étape;Couche;Système / espace;Schéma;Table / objet;Colonne;Alimenté par (étape);Type de transformation;Nom du traitement / requête\n'

# Same table name in the ERP and in the bronze layer: the layer ("Couche") gives the source
STRUCTURES = [
    {'source': 'erp', 'id': 't1', 'name': 'Facture', 'technicalName': 'Facture', 'type': 'Table', 'path': '\\ERP\\dbo\\Facture'},
    {'source': 'bronze', 'id': 't2', 'name': 'Facture', 'technicalName': 'Facture', 'type': 'Table', 'path': '\\lh_bronze\\NAV\\Facture'},
    {'source': 'gold', 'id': 't_fact', 'name': 'fact_arr', 'technicalName': 'fact_arr', 'type': 'Table', 'path': '\\OneLake\\billing\\fact_arr'},
]
FIELDS = [
    {'source': 'erp', 'id': 'f1', 'name': 'Montant', 'technicalName': 'Montant', 'type': 'Column', 'path': '\\ERP\\dbo\\Facture\\Montant'},
    {'source': 'bronze', 'id': 'f2', 'name': 'Montant', 'technicalName': 'Montant', 'type': 'Column', 'path': '\\lh_bronze\\NAV\\Facture\\Montant'},
    {'source': 'gold', 'id': 'f_amount', 'name': 'reference_arr_amount_', 'type': 'Column', 'path': '\\OneLake\\billing\\fact_arr\\reference_arr_amount_'},
    {'source': 'gold', 'id': 'f_jour', 'name': 'MontantArrJour', 'type': 'Column', 'path': '\\OneLake\\billing\\fact_arr\\MontantArrJour'},
    {'source': 'gold', 'id': 'f_type', 'name': 'TypeArr', 'type': 'Column', 'path': '\\OneLake\\billing\\fact_arr\\TypeArr'},
]

# Power BI dataset, with a report having the same functional path
DS = '\\app\\ws\\ds'
FDS = '\\app\\PBI\\ARR_V4'
USAGES = [
    {'id': 'ds', 'name': 'ARR_V4', 'type': 'DataSet', 'path': DS, 'functionalPath': FDS},
    {'id': 'u_farr', 'name': 'fARR', 'type': 'DataSet', 'path': DS + '\\fARR', 'functionalPath': FDS + '\\fARR'},
    {'id': 'u_montant', 'name': 'Montant ARR', 'type': 'UsageField', 'path': DS + '\\fARR\\Montant ARR', 'functionalPath': FDS + '\\fARR\\Montant ARR'},
    {'id': 'u_jour', 'name': 'MontantArrJour', 'type': 'UsageField', 'path': DS + '\\fARR\\MontantArrJour', 'functionalPath': FDS + '\\fARR\\MontantArrJour'},
    {'id': 'u_type', 'name': 'TypeArr', 'type': 'UsageField', 'path': DS + '\\fARR\\TypeArr', 'functionalPath': FDS + '\\fARR\\TypeArr'},
    {'id': 'u_retro', 'name': 'Rétroactif', 'type': 'UsageField', 'path': DS + '\\fARR\\Rétroactif', 'functionalPath': FDS + '\\fARR\\Rétroactif'},
    {'id': 'u_bop', 'name': 'ARR BoP', 'type': 'UsageField', 'path': DS + '\\KPI\\ARR BoP', 'functionalPath': FDS + '\\KPI\\ARR BoP'},
    {'id': 'u_eop', 'name': 'ARR EoP', 'type': 'UsageField', 'path': DS + '\\KPI\\ARR EoP', 'functionalPath': FDS + '\\KPI\\ARR EoP'},
    {'id': 'report', 'name': 'ARR_V4', 'type': 'Report', 'path': '\\app\\ws\\report', 'functionalPath': FDS},
    {'id': 'page', 'name': 'KPI', 'type': 'UsageComponent', 'path': '\\app\\ws\\report\\p1', 'functionalPath': FDS + '\\KPI'},
]


def call(file_path):
    return create_lineage(
        url='url',
        token='token',
        workspace_name='workspace',
        version_name=None,
        file_path=str(file_path),
        http_client=HttpClient(verify_ssl=True)
    )


def mock_api(mocker):
    mocker.patch('toolbox.commands.create_lineage.config_workspace', return_value={'id': 'ws_id', 'versionId': 'v'})
    sources = [[{'id': 'erp', 'name': 'NAV-BL'}, {'id': 'bronze', 'name': 'navision_lh_bronze'}, {'id': 'gold', 'name': 'sales_lh_gold'}]]
    dataprocessings = [[{'id': 'df1', 'path': '\\Notebooks'}, {'id': 'dp1', 'path': '\\Notebooks\\copy_facture'}]]
    mocker.patch.object(DataGalaxyApiModules, 'list_objects', autospec=True,
                        side_effect=lambda self, ws: {'Dictionary': sources, 'DataProcessing': dataprocessings}.get(self.module, [USAGES]))
    mocker.patch.object(DataGalaxyApiModules, 'list_children_objects', autospec=True,
                        side_effect=lambda self, ws, parent_id, object_type: [[o for o in (STRUCTURES if object_type == 'structures' else FIELDS) if o['source'] == parent_id]])
    mocker.patch.object(DataGalaxyApiModules, 'list_object_items', autospec=True,
                        return_value=[{'id': 'dpi1', 'name': 'Facture'}, {'id': 'dpi2', 'name': 'Montant'}])
    return mocker.patch.object(DataGalaxyApiModules, 'bulk_upsert_tree', autospec=True)


def test_create_lineage_when_workspace_does_not_exist(mocker, tmp_path):
    mocker.patch('toolbox.commands.create_lineage.config_workspace', return_value=None)
    assert call(tmp_path / 'lineage.csv') == 1


def test_create_lineage_when_file_does_not_exist(mocker, tmp_path):
    mocker.patch('toolbox.commands.create_lineage.config_workspace', return_value={'id': 'ws_id'})
    assert call(tmp_path / 'missing.csv') == 1


def test_create_lineage_creates_dataprocessings(mocker, tmp_path):
    # GIVEN
    bulk = mock_api(mocker)
    lineage_file = tmp_path / 'lineage.csv'
    lineage_file.write_text(
        HEADER +
        'E01;Source ERP;SQL Server;dbo;Facture;(table);;Non documenté;\n'
        'E01;Source ERP;SQL Server;dbo;Facture;Montant;;Non documenté;\n'
        'E02;Bronze;store;NAV;Facture;(table);E01;Copy job;copy_facture (details)\n'
        'E02;Bronze;store;NAV;Facture;Montant;E01;Copie directe;copy_facture\n',
        encoding='utf-8'
    )

    # THEN
    result = call(lineage_file)

    # ASSERT / VERIFY
    assert result == 0
    assert bulk.call_count == 3
    # 1. data flow, data processings and items
    assert bulk.call_args_list[0].kwargs['bulktree'] == [{
        'name': 'Notebooks',
        'technicalName': 'Notebooks',
        'type': 'DataFlow',
        'technologyCode': 'fabric',
        'children': [{
            'name': 'copy_facture',
            'technicalName': 'copy_facture',
            'type': 'DataProcessing',
            'dataProcessingItems': [
                {'name': 'Facture', 'technicalName': 'Facture', 'type': 'Undefined', 'summary': 'Copy job', 'inputs': [], 'outputs': []},
                {'name': 'Montant', 'technicalName': 'Montant', 'type': 'Undefined', 'summary': 'Copie directe', 'inputs': [], 'outputs': []},
            ]
        }]
    }]
    # 2. links of the data processing, ERP objects as inputs and bronze objects as outputs
    assert bulk.call_args_list[1].kwargs == {'workspace_name': 'workspace', 'links_by_id': True, 'bulktree': [
        {'fromId': 'dp1', 'toId': 't1', 'type': 'HasInput'},
        {'fromId': 'dp1', 'toId': 't2', 'type': 'HasOutput'},
        {'fromId': 'dp1', 'toId': 'f1', 'type': 'HasInput'},
        {'fromId': 'dp1', 'toId': 'f2', 'type': 'HasOutput'},
    ]}
    # 3. links of the items
    assert bulk.call_args_list[2].kwargs['bulktree'] == [
        {'fromId': 'dpi1', 'toId': 't1', 'type': 'HasInput'},
        {'fromId': 'dpi1', 'toId': 't2', 'type': 'HasOutput'},
        {'fromId': 'dpi2', 'toId': 'f1', 'type': 'HasInput'},
        {'fromId': 'dpi2', 'toId': 'f2', 'type': 'HasOutput'},
    ]


def test_create_lineage_creates_usage_calls_links(mocker, tmp_path):
    # GIVEN
    bulk = mock_api(mocker)
    lineage_file = tmp_path / 'lineage.csv'
    lineage_file.write_text(
        HEADER +
        'E14;Gold;sales;billing;fact_ARR;reference_arr_amount_;E13;Notebook;nb\n'
        'E16;Power BI – jeu de données;ARR;;fARR;Montant ARR;E14 (reference_arr_amount_);Copie directe;sourceColumn\n'
        'E16;Power BI – jeu de données;ARR;;fARR;TypeArr;E14;Copie directe;sourceColumn\n'
        'E16;Power BI – jeu de données;ARR;;fARR;Rétroactif;fARR[TypeArr] ; fARR[Unknown];DAX;Colonne calculée\n'
        'E18;Power BI – mesure;ARR;;KPI;ARR BoP;E16 (Montant ARR);DAX;Mesure\n'
        'E18;Power BI – mesure;ARR;;KPI;ARR EoP;ARR BoP;DAX;Mesure\n',
        encoding='utf-8'
    )

    # THEN
    result = call(lineage_file)

    # ASSERT / VERIFY: only links between objects of the dataset, from the calculated object to its sources
    assert result == 0
    assert bulk.call_args_list[-2].kwargs == {'workspace_name': 'workspace', 'links_by_id': True, 'bulktree': [
        {'fromId': 'u_retro', 'toId': 'u_type', 'type': 'Calls'},
        {'fromId': 'u_bop', 'toId': 'u_montant', 'type': 'Calls'},
        {'fromId': 'u_eop', 'toId': 'u_bop', 'type': 'Calls'},
    ]}
    # and the dataset columns loaded from the dictionary "Uses" it
    assert bulk.call_args_list[-1].kwargs['bulktree'] == [
        {'fromId': 'u_montant', 'toId': 'f_amount', 'type': 'Uses'},
        {'fromId': 'u_type', 'toId': 'f_type', 'type': 'Uses'},
    ]


def test_create_lineage_creates_usage_uses_links_to_dictionary(mocker, tmp_path):
    # GIVEN: E16 loaded from E14 directly, or through the Power Query expression E15 that is not in the dataset
    bulk = mock_api(mocker)
    lineage_file = tmp_path / 'lineage.csv'
    lineage_file.write_text(
        HEADER +
        'E14;Gold;sales;billing;fact_ARR;(table);;Notebook;nb\n'
        'E14;Gold;sales;billing;fact_ARR;reference_arr_amount_;;Notebook;nb\n'
        'E14;Gold;sales;billing;fact_ARR;MontantArrJour;;Notebook;nb\n'
        'E14;Gold;sales;billing;fact_ARR;TypeArr;;Notebook;nb\n'
        'E15;Power BI – jeu de données;ARR;;ARR_vMoisEnCours (expression M);(requête);E14;Power Query;q\n'
        'E15;Power BI – jeu de données;ARR;;ARR_vMoisEnCours (expression M);MontantArrJour;E14;Power Query;q\n'
        'E16;Power BI – jeu de données;ARR;;fARR;(table);E15;Power Query;Partition\n'
        'E16;Power BI – jeu de données;ARR;;fARR;Montant ARR;E14 (reference_arr_amount_);Copie directe;sourceColumn\n'
        'E16;Power BI – jeu de données;ARR;;fARR;MontantArrJour;E15;Copie directe;sourceColumn\n'
        'E16;Power BI – jeu de données;ARR;;fARR;TypeArr;E15;Copie directe;sourceColumn\n',
        encoding='utf-8'
    )

    # THEN
    result = call(lineage_file)

    # ASSERT / VERIFY: TypeArr is not documented in E15, so it gets no link
    assert result == 0
    assert bulk.call_args_list[-1].kwargs == {'workspace_name': 'workspace', 'links_by_id': True, 'bulktree': [
        {'fromId': 'u_farr', 'toId': 't_fact', 'type': 'Uses'},
        {'fromId': 'u_montant', 'toId': 'f_amount', 'type': 'Uses'},
        {'fromId': 'u_jour', 'toId': 'f_jour', 'type': 'Uses'},
    ]}


def test_find_feeder_objects_uses_shared_rules_when_column_is_not_found():
    # GIVEN: a feeding step with two reference tables, the calculated column shares rule R24 with dim_currency only
    calendar = {'id': 'cal', 'path': '\\gold\\dbo\\dim_calendar'}
    currency = {'id': 'cur', 'path': '\\gold\\dbo\\dim_currency'}
    rate = {'id': 'rate', 'path': '\\gold\\dbo\\dim_currency\\rate'}
    year = {'id': 'year', 'path': '\\gold\\dbo\\dim_calendar\\year'}
    tables = {('sales_lh_gold', 'dim_calendar'): [calendar], ('sales_lh_gold', 'dim_currency'): [currency]}
    fields = {(currency['path'], 'rate'): [rate], (calendar['path'], 'year'): [year]}
    feeder_rows = [
        {'Couche': 'Gold', 'Schéma': 'dbo', 'Table / objet': 'dim_calendar', 'Colonne': 'year', 'Règle (ID)': 'R13'},
        {'Couche': 'Gold', 'Schéma': 'dbo', 'Table / objet': 'dim_currency', 'Colonne': 'rate', 'Règle (ID)': 'R24'},
    ]
    column_row = {'Colonne': 'Devise', 'Règle (ID)': 'R05 ; R24'}
    table_row = {'Colonne': '(table)', 'Règle (ID)': 'R24'}

    # ASSERT / VERIFY: the column gets the columns sharing its rule, the table gets all the tables
    assert find_feeder_objects(column_row, feeder_rows, ['Devise'], tables, fields) == [rate]
    assert find_feeder_objects(table_row, feeder_rows, ['(table)'], tables, fields) == [calendar, currency]
