import codecs
import re
import pytest

from yql_utils import KSV_ATTR, execute_sql, get_supported_providers, log, is_xfail, \
    yql_binary_path, get_tables, \
    get_files, get_http_files, get_yt_files, get_pragmas, skip_test_if_required

from yqlrun import YQLRun

from test_utils import get_config, get_parameters_json, get_case_file, replace_vars

from yt.yql.tests.common.test_framework.test_utils import infer_yt_schema

from yt.yql.tests.sql.runners.common import DATA_PATH, resolve_langver
from yt.yql.tests.sql.runners.compare import compare_file_run_with_reference
from yt.yql.tests.sql.runners.yt_setup import upload_yt_files

DQRUN_PATH = yql_binary_path('yt/yql/tools/dqrun_light/dqrun_light')


def run_test(provider, prepare, suite, case, cfg, tmpdir, tmpdir_module, mongo, yt, yql_api):
    exclude_suites = [
        'action',
        'binding',
        'insert',
        'select_yql',
        'stream_lookup_join',
        'table_range',
    ]
    if suite in exclude_suites:
        pytest.skip('TODO: some suites are not supported yet')

    exclude_tests = [
        'column_order-insert',  # in Output output.txt
        'dq-pool_trees_whitelist',  # Error: Pool tree "cloud" not found
        'key_filter-in_over_tmp_yql_21277',  # Fatal: An abnormal situation found
        'limit-empty_read_after_limit',  # Fatal: An abnormal situation found
        'optimizers-bypass_merge_with_rename',  # Fatal: An abnormal situation found
        'optimizers-yql-20556',  # Invalid type: expected "int64", actual "string"
        'pg-insert',  # Error: Failed to convert 'key': pgtext to String (flaky)
        'schema-limit_directread',  # Fatal: An abnormal situation found
        'schema-user_schema_directread',  # Fatal: An abnormal situation found
        'simple_columns-simple_columns_union_all_qualified_star',  # INSERT INTO @A
        'type_v3-float',  # in Output output.txt
        'type_v3-uuid',  # in Output output.txt
        'ypath-direct_read_from_dynamic',  # Fatal: An abnormal situation found
    ]
    testname = suite + '-' + case
    if testname in exclude_tests:
        pytest.skip('TODO: some tests are not supported yet')

    yql_api.default_provider = yt
    yql_api.httpd.forget_files()

    config = get_config(suite, case, cfg, data_path=DATA_PATH)
    skip_test_if_required(config)

    if 'dq' not in get_supported_providers(config):
        pytest.skip('DQ provider is not supported')

    log('===' + suite + '-' + case + '-' + cfg)

    files = get_files(suite, config, DATA_PATH)
    http_files = get_http_files(suite, config, DATA_PATH)
    http_files_urls = yql_api.httpd.register_files({}, http_files)
    pragmas = get_pragmas(config)

    yt_files = get_yt_files(suite, config, DATA_PATH)
    upload_yt_files(yt, yt_files)

    sql_file = get_case_file(DATA_PATH, suite, case)
    with codecs.open(sql_file, encoding='utf-8') as program_file_descr:
        sql_query = prepare(program_file_descr.read())

    pragmas.append(sql_query)
    sql_query = ';\n'.join(pragmas)
    sql_query = replace_vars(sql_query, 'yt_local_var')

    if 'dq can not' in sql_query:
        pytest.skip('DQ can not execute this')
    if 'dqfile can not' in sql_query:
        pytest.skip('dqfile can not execute this')

    if 'SAMPLE' in sql_query or 'sample' in sql_query:
        pytest.skip('SELECT ... SAMPLE ... is not supported')

    if any(["range(''" in sql_query, "RANGE(''" in sql_query,
            'range(""' in sql_query, 'RANGE(""' in sql_query,
            'range(``' in sql_query, 'RANGE(``' in sql_query]):
        pytest.skip('TODO: Error resolving path ///: Unexpected "slash" token "/" in YPath')

    in_tables, out_tables = get_tables(suite, config, DATA_PATH, def_attr=KSV_ATTR, attr_postprocess=infer_yt_schema)
    xfail = is_xfail(config)
    langver = resolve_langver(config)
    parameters = get_parameters_json(suite, config, DATA_PATH)

    if xfail:
        pytest.skip('xfail is not supported')

    if not in_tables:
        pytest.skip('No input tables - nothing altering to dynamic tables')

    yql_api.write_tables(in_tables + out_tables)

    yqlrun = YQLRun(
        prov='yt',
        keep_temp=not re.search(r"yt\.ReleaseTempData", sql_query),
        gateway_config=str(yql_api.gateway_config),
        binary=DQRUN_PATH,
        langver=langver,
    )

    dqs_res, dqs_tables_res = execute_sql(
        yqlrun,
        program=sql_query,
        input_tables=in_tables,
        output_tables=out_tables,
        files=files,
        urls=http_files_urls,
        verbose=True,
        parameters=parameters)

    for out_table in out_tables:
        output_table = '//' + out_table.name
        if yt.yt_client.exists(output_table):
            yt.yt_client.remove(output_table)
    yql_api.write_tables(out_tables)

    for in_table in in_tables:
        input_table = '//' + in_table.name
        if not yt.yt_client.exists(input_table):
            continue
        if not yt.yt_client.exists(input_table + "/@schema"):
            continue
        if not yt.yt_client.get(input_table + "/@schema/@strict"):
            log('"strict" cannot be "false" for a dynamic table')
            continue
        if not yt.yt_client.get(input_table + "/@schema/@unique_keys"):
            log('"unique_keys" cannot be "false" for a sorted dynamic table')
            continue
        yt.yt_client.alter_table(input_table, dynamic=True)
        yt.yt_client.mount_table(input_table, sync=True)

    dqd_res, dqd_tables_res = execute_sql(
        yqlrun,
        program=sql_query,
        input_tables=in_tables,
        output_tables=out_tables,
        files=files,
        urls=http_files_urls,
        verbose=True,
        parameters=parameters)

    compare_file_run_with_reference(
        dqs_res, dqs_tables_res, dqd_res, dqd_tables_res,
        "DQ_with_static_tables", "DQ_with_dynamic_tables"
    )
