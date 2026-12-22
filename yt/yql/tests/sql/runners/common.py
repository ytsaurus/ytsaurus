import codecs
import os

import yatest.common

from yql_utils import get_gateway_cfg_patch, get_langver, get_table_clusters, pytest_get_current_part
from test_utils import get_case_file, pytest_generate_tests_for_run

SUITES_PATH = 'yt/yql/tests/sql/suites'
DATA_PATH = yatest.common.source_path(SUITES_PATH)

DEFAULT_LANG_VER = '2026.01'


def collect_tests(metafunc, test_file, suites=None):
    current_part, part_count = pytest_get_current_part(test_file)
    return pytest_generate_tests_for_run(
        metafunc, currentPart=current_part, partsCount=part_count, data_path=DATA_PATH, suites=suites
    )


def table_attr_file(yqlrun_file):
    return yqlrun_file + '.attr'


def maybe_append_table_attr_canon(to_canonize, yqlrun_file, diff_tool):
    attr_file = table_attr_file(yqlrun_file)
    if os.path.exists(attr_file):
        to_canonize.append(yatest.common.canonical_file(attr_file, diff_tool=diff_tool))


def resolve_langver(config, default_langver=DEFAULT_LANG_VER):
    langver = get_langver(config)
    if langver is None:
        return default_langver
    return langver


def read_sql_query(data_path, suite, case):
    program_sql = get_case_file(data_path, suite, case)
    with codecs.open(program_sql, encoding='utf-8') as program_file:
        return program_file.read()


def patch_cfg_file(data_path, suite, config):
    patch_name = get_gateway_cfg_patch(config)
    if patch_name:
        return os.path.join(data_path, suite, patch_name)
    return None


def iter_out_tables_for_canon(out_tables, tables_res):
    return sorted(
        (table for table in out_tables if table.full_name in tables_res),
        key=lambda table: table.name,
    )


def add_table_clusters(suite, config, data_path=DATA_PATH):
    clusters = get_table_clusters(suite, config, data_path)
    if not clusters:
        return None

    def patch(cfg_message):
        for c in sorted(clusters):
            mapping = cfg_message.Yt.ClusterMapping.add()
            mapping.Name = c
            mapping.Cluster = c
    return patch
