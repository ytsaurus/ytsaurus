import codecs
import re
import pytest

from yql_utils import get_langver_attrs, KSV_ATTR, execute_sql, get_supported_providers, log, is_xfail, \
    yql_binary_path, get_tables, normalize_result, is_unordered_result_bytes, dump_table_yson, \
    get_files, get_http_files, get_yt_files, get_pragmas, skip_test_if_required

from yqlrun import YQLRun

from test_utils import get_config, get_parameters_json, get_case_file, replace_vars

from yt.yql.tests.common.test_framework.test_utils import infer_yt_schema

from yt.yql.tests.sql.runners.common import DATA_PATH, resolve_langver
from yt.yql.tests.sql.runners.yt_setup import upload_yt_files

DQRUN_PATH = yql_binary_path('yt/yql/tools/dqrun_light/dqrun_light')


def _create_tables(yql_api, yt_client, tables):
    for t in tables:
        table = '//' + t.name
        if yt_client.exists(table):
            yt_client.remove(table)
    yql_api.write_tables(tables)


def _alter_tables_into_dynamic(yt_client, in_tables):
    result_count = 0
    for in_table in in_tables:
        input_table = '//' + in_table.name
        try:
            if yt_client.get(input_table + '/@dynamic'):
                continue
            if not yt_client.get(input_table + '/@schema/@strict'):
                log('"strict" cannot be "false" for a dynamic table')
                continue
            schema = yt_client.get(input_table + '/@schema')
            schema.attributes['unique_keys'] = True
            attributes = {'schema': schema}
            if yt_client.exists(input_table + '/@user_attributes'):
                ua = yt_client.get(input_table + '/@user_attributes')
                attributes.update(ua)
            dst = yt_client.TablePath(input_table, attributes=attributes)
            yt_client.run_merge(input_table, dst, sync=True)
            yt_client.alter_table(input_table, dynamic=True)
            result_count += 1
        except Exception as ex:
            log(ex)
            continue
    return result_count


def run_test(provider, prepare, suite, case, cfg, tmpdir, tmpdir_module, mongo, yt, yql_api):
    exclude_suites = [
        'action',
        'binding',
        'select_yql',
        'stream_lookup_join',
        'table_range',
        'ypath',  # YT-30925
    ]
    if suite in exclude_suites:
        pytest.skip('TODO: some suites are not supported yet')

    exclude_tests = [
        'ddl_symlink-insert_after_commit',  # Error: Symlink "Link" already exists
        'ddl_symlink-read_after_commit',  # Error: Symlink "Link" already exists
        'dq-pool_trees_whitelist',  # Error: Pool tree "cloud" not found
        'key_filter-in_over_tmp_yql_21277',  # Fatal: An abnormal situation found
        'limit-empty_read_after_limit',  # Fatal: An abnormal situation found
        'optimizers-bypass_merge_with_rename',  # Fatal: An abnormal situation found
        'optimizers-yql-20556',  # Invalid type: expected "int64", actual "string"
        'schema-limit_directread',  # Fatal: An abnormal situation found
        'schema-user_schema_directread',  # Fatal: An abnormal situation found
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

    _create_tables(yql_api, yt.yt_client, in_tables + out_tables)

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
        attrs=get_langver_attrs(config),
        input_tables=in_tables,
        output_tables=out_tables,
        files=files,
        urls=http_files_urls,
        verbose=True,
        parameters=parameters)

    _create_tables(yql_api, yt.yt_client, in_tables + out_tables)

    if _alter_tables_into_dynamic(yt.yt_client, in_tables) == 0:
        pytest.skip('No input tables altered to dynamic')

    dqd_res, dqd_tables_res = execute_sql(
        yqlrun,
        program=sql_query,
        attrs=get_langver_attrs(config),
        input_tables=in_tables,
        output_tables=out_tables,
        files=files,
        urls=http_files_urls,
        verbose=True,
        parameters=parameters)

    dqs_norm = normalize_result(dqs_res.results, is_unordered_result_bytes(dqs_res.results))
    dqd_norm = normalize_result(dqd_res.results, is_unordered_result_bytes(dqd_res.results))
    assert dqs_norm == dqd_norm, \
        'RESULTS_DIFFER:\n' \
        'DQ over static :\n%(dqs_norm)s\n' \
        'DQ over dynamic:\n%(dqd_norm)s\n' % locals()

    assert len(dqs_tables_res) == len(dqd_tables_res)
    for table in dqs_tables_res:
        assert table in dqd_tables_res
        dqs_table_yson = dump_table_yson(dqs_tables_res[table].content)
        dqd_table_yson = dump_table_yson(dqd_tables_res[table].content)
        assert dqs_table_yson == dqd_table_yson, \
            'OUT_TABLE_DIFFER: %(table)s\n' \
            'DQ over static :\n%(dqs_table_yson)s\n' \
            'DQ over dynamic:\n%(dqd_table_yson)s\n' % locals()
