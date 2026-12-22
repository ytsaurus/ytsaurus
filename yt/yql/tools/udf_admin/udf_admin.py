import argparse
import datetime
import logging
import os
import re
import uuid

from collections import Counter
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import urlsplit

import yt.wrapper as yt

################################################################################

logger = logging.getLogger(__name__)

UDF_FILENAME_RE = re.compile(r'^lib(.+)\.so$')
META_BACKUP_FILENAME_RE = re.compile(r'^_meta\.(\d+)$')
META_LOCK_WAIT_TIMEOUT = 60 * 1000  # milliseconds


################################################################################


@dataclass
class UdfModule:
    name: str
    functions: list[Any] = field(default_factory=list)

    @classmethod
    def parse_from(cls, name: str, data: dict[str, Any]) -> 'UdfModule':
        return cls(name=name, functions=data['functions'])

    def serialize(self) -> dict[str, Any]:
        return {'functions': self.functions}


@dataclass
class UdfLibrary:
    key: str
    alias: str
    updated_at: str
    modules: dict[str, UdfModule] = field(default_factory=dict)

    @classmethod
    def parse_from(cls, key: str, data: dict[str, Any]) -> 'UdfLibrary':
        return cls(
            key=key,
            alias=data['alias'],
            updated_at=data['updated_at'],
            modules={name: UdfModule.parse_from(name, module) for name, module in data['modules'].items()},
        )

    def serialize(self) -> dict[str, Any]:
        return {
            'alias': self.alias,
            'updated_at': self.updated_at,
            'modules': {name: modules.serialize() for name, modules in self.modules.items()},
        }


@dataclass
class UdfMeta:
    udfs: dict[str, UdfLibrary] = field(default_factory=dict)

    @classmethod
    def parse_from(cls, data: dict[str, Any]) -> 'UdfMeta':
        return cls(
            udfs={key: UdfLibrary.parse_from(key, udf) for key, udf in data['udfs'].items()}
        )

    @classmethod
    def parse_from_resolve_result(
        cls,
        cluster: str,
        udfs: dict[str, str],  # key -> remote path
        resolve_result: Any,
        transaction_id: str
    ) -> 'UdfMeta':
        updated_at = datetime.datetime.now(datetime.timezone.utc).isoformat()
        alias_to_key = {
            f'yt://{cluster}{path}?transaction_id={transaction_id}': key
            for key, path in udfs.items()
        }

        meta = cls()

        module_to_file_alias: dict[str, str] = {}
        for imp in resolve_result.get('Imports', []):
            alias = imp.get('FileAlias')
            key = alias_to_key[alias]
            if key in meta.udfs:
                raise ValueError(f'Duplicated UDF key: {key}')

            udf = UdfLibrary(
                key=key,
                alias=f'yt://{cluster}{udfs[key]}',
                updated_at=updated_at
            )
            meta.udfs[key] = udf

            for module in imp.get('Modules', []):
                if module in udf.modules:
                    raise ValueError(f'Duplicated UDF module: {module}')

                udf.modules[module] = UdfModule(name=module)

                if module in module_to_file_alias and module_to_file_alias[module] != alias:
                    raise ValueError(f'Module {module} is present in both {module_to_file_alias[module]} and {alias}')
                module_to_file_alias[module] = alias

        for function in resolve_result.get('Udfs', []):
            module_name = function['Name'].split('.')[0]
            assert module_name, f'Invalid UDF function name: {function['Name']}'

            udf = meta.udfs[alias_to_key[module_to_file_alias[module_name]]]
            module = udf.modules[module_name]
            module.functions.append(function)

        return meta

    def update(self, other: 'UdfMeta') -> None:
        self.udfs.update(other.udfs)

    def serialize(self) -> dict[str, Any]:
        return {
            'udfs': {key: udf.serialize() for key, udf in self.udfs.items()}
        }


################################################################################


def parse_udf_key(path: str, udfs_root: str | None = None) -> str:
    if udfs_root is not None:
        target_dir = os.path.dirname(os.path.abspath(path))
        key = os.path.relpath(target_dir, os.path.abspath(udfs_root))
        if key == os.curdir or key == os.pardir or key.startswith(f'{os.pardir}{os.sep}'):
            raise ValueError(f'UDF target directory must be inside the udfs root {udfs_root}: {path}')

        return key
    else:
        name = os.path.basename(path)
        match = UDF_FILENAME_RE.match(name)
        if match is None:
            raise ValueError(f'Invalid UDF filename: {name}, expected to match lib<name>.so')

        key = match.group(1).removesuffix('_udf')
        if not key:
            raise ValueError(f'Empty UDF key for filename: {name}')

        return key


################################################################################


def fetch_udf_meta(
    client: yt.YtClient,
    cluster: str,
    udfs: dict[str, str],
    stage: str,
    yql_agent_stage: str,
    transaction_id: str
) -> UdfMeta:
    files = [
        {'name': key, 'content': f'yt://{cluster}{remote_path}?transaction_id={transaction_id}', 'type': 'url'}
        for key, remote_path in udfs.items()
    ]

    query = client.run_query(
        engine='yql',
        query='',
        settings={'query_type': 'udf_meta', 'stage': yql_agent_stage},
        files=files,
        stage=stage,
        is_indexed=False,
        access_control_objects=["admin"]
    )

    rows = list(query.get_result(0).read_rows())
    assert len(rows) == 1 and rows[0].get('result') is not None, f'Invalid udf_meta query result: {rows}'

    return UdfMeta.parse_from_resolve_result(cluster, udfs, rows[0]['result'][0], transaction_id)


def upload_udf(client: yt.YtClient, udfs_root: str, key: str, local_path: str) -> str:
    remote_path = f'{udfs_root}/{key}/{uuid.uuid4()}'

    logger.info('Uploading %s -> %s', local_path, remote_path)
    client.create('file', remote_path)
    with open(local_path, 'rb') as f:
        client.write_file(remote_path, f)

    return remote_path


def update_udf_registry(
    client: yt.YtClient,
    udfs_root: str,
    uploaded: dict[str, str],
    new_meta: UdfMeta
) -> None:
    meta_path = f'{udfs_root}/_meta'

    client.lock(meta_path, mode='exclusive', waitable=True, wait_for=META_LOCK_WAIT_TIMEOUT)

    current_meta = UdfMeta.parse_from(client.get(meta_path))
    current_meta.update(new_meta)

    client.set(meta_path, current_meta.serialize())

    for key, remote_path in uploaded.items():
        client.link(remote_path, f'{udfs_root}/{key}/latest', force=True)


################################################################################


def meta_backup_revision(name: str) -> int:
    match = META_BACKUP_FILENAME_RE.fullmatch(name)
    if match is None:
        raise ValueError(f'Invalid UDF meta backup name: {name}')
    return int(match.group(1))


def find_empty_directories(directories: dict[str, int], removed_paths: set[str]) -> set[str]:
    removed_children = Counter(yt.ypath_dirname(path) for path in removed_paths)
    empty_dirs: set[str] = set()
    for path in sorted(directories, key=lambda path: (-path.count('/'), path)):
        # All direct children must be in the removal plan before their parent
        if directories[path] == removed_children[path]:
            empty_dirs.add(path)
            removed_children[yt.ypath_dirname(path)] += 1
    return empty_dirs


def prune_udf_registry(
    client: yt.YtClient,
    udfs_root: str,
    keep_last_backups: int,
    skip_confirmation: bool
) -> None:
    meta_path = f'{udfs_root}/_meta'
    backups_path = f'{udfs_root}/_meta_backups'

    with client.Transaction():
        client.lock(meta_path, mode='exclusive', waitable=True, wait_for=META_LOCK_WAIT_TIMEOUT)

        meta_paths = [meta_path]
        if keep_last_backups and client.exists(backups_path):
            backups = client.list(backups_path)
            if backups.attributes.get('incomplete', False):
                raise ValueError(f'Incomplete UDF meta backup listing: {backups_path}')
            backups = sorted(backups, key=meta_backup_revision, reverse=True)
            meta_paths.extend(f'{backups_path}/{name}' for name in backups[:keep_last_backups])

        used_paths: set[str] = set()
        for path in meta_paths:
            meta = UdfMeta.parse_from(client.get(path))
            for udf in meta.udfs.values():
                alias = urlsplit(udf.alias)
                if alias.scheme != 'yt' or not alias.netloc or not alias.path.startswith('//') or alias.query or alias.fragment:
                    raise ValueError(f'Invalid UDF alias in {path}: {udf.alias}')
                used_paths.add(alias.path)

        nodes = list(
            client.search(
                udfs_root,
                node_type=['file', 'link', 'map_node'],
                attributes=['type', 'target_path', 'broken', 'count'],
                exclude=[meta_path, backups_path],
                follow_links=False,
            )
        )
        unused_files = {
            str(node) for node in nodes
            if node.attributes['type'] == 'file' and str(node) not in used_paths
        }
        unused_links = {
            str(node) for node in nodes
            if node.attributes['type'] == 'link'
            and yt.ypath_split(str(node))[1] == 'latest'
            and (node.attributes.get('target_path') in unused_files or node.attributes.get('broken', False))
        }
        unused_dirs = find_empty_directories(
            {
                str(node): node.attributes['count'] for node in nodes
                if node.attributes['type'] == 'map_node' and str(node) != udfs_root
            },
            unused_files | unused_links,
        )

        unused_paths = sorted(unused_files | unused_links | unused_dirs)
        if not unused_paths:
            print('No unused nodes to remove')
            return

        print(f'Nodes to remove ({len(unused_paths)}):')
        for path in unused_paths:
            print(f'  {path}')

        if not skip_confirmation:
            try:
                answer = input('Remove these nodes? [y/N] ')
            except EOFError:
                answer = ''
            if answer.strip().lower() not in ('y', 'yes'):
                print('Pruning cancelled')
                return

        for path in unused_links:
            client.remove(f'{path}&')
        for path in unused_files:
            client.remove(path)
        for path in sorted(unused_dirs, key=lambda path: (-path.count('/'), path)):
            client.remove(path)

    print(f'Removed {len(unused_paths)} unused node(s)')


################################################################################


def run(args: argparse.Namespace) -> None:
    client = yt.YtClient(proxy=args.proxy or args.cluster, token=os.environ.get('YT_TOKEN'))

    udfs_root = f'{args.root.rstrip('/')}/udfs'

    if args.command == 'upload':
        udf_files: dict[str, str] = {}
        for path in args.udfs:
            key = parse_udf_key(path, args.udfs_root)
            if key in udf_files:
                raise ValueError(f'Duplicated UDF key {key}: {udf_files[key]} and {path}')

            udf_files[key] = path

        logger.info(f'Uploading {len(udf_files)} UDF(s): {udf_files}')

        client.create(
            'document', f'{udfs_root}/_meta', recursive=True,
            attributes={'value': UdfMeta().serialize()}, ignore_existing=True,
        )
        for key in udf_files:
            client.create('map_node', f'{udfs_root}/{key}', recursive=True, ignore_existing=True)

        with client.Transaction() as transaction:
            uploaded_udfs: dict[str, str] = {}  # key -> remote path
            for key, local_path in udf_files.items():
                uploaded_udfs[key] = upload_udf(client, udfs_root, key, local_path)

            uploaded_udfs_meta = fetch_udf_meta(
                client, args.cluster, uploaded_udfs,
                args.stage, args.yql_agent_stage, transaction.transaction_id
            )
            update_udf_registry(client, udfs_root, uploaded_udfs, uploaded_udfs_meta)
    elif args.command == 'prune':
        prune_udf_registry(client, udfs_root, args.keep_last_backups, args.yes)
    else:
        assert False, f'Unknown command: {args.command}'

    logger.info('Done')


def main() -> None:
    parser = argparse.ArgumentParser(description='UDF registry admin tool', formatter_class=argparse.ArgumentDefaultsHelpFormatter)
    subparsers = parser.add_subparsers(dest='command', required=True)

    common_parser = argparse.ArgumentParser(add_help=False)
    common_parser.add_argument('--cluster', required=True, help='YQL agent cluster name')
    common_parser.add_argument('--proxy', help='YT proxy address (defaults to cluster name)')
    common_parser.add_argument('--root', default='//sys/yql_agent', help='YQL agent root path')

    upload_parser = subparsers.add_parser(
        'upload',
        help='Upload UDF modules to the registry',
        parents=[common_parser],
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    upload_parser.add_argument('--stage', default='experimental', help='Query Tracker stage')
    upload_parser.add_argument('--yql-agent-stage', default='testing', help='YQL agent stage')
    upload_parser.add_argument('--udfs-root', help='Use paths relative to the specified directory for UDF keys')
    upload_parser.add_argument('udfs', metavar='path', nargs='+', help='Paths to local UDF modules for upload')

    prune_parser = subparsers.add_parser(
        'prune',
        help='Remove unused UDF files, latest links and empty directories',
        parents=[common_parser],
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    prune_parser.add_argument('--keep-last-backups', type=int, default=0, metavar='N', help='Preserve UDF files referenced by the N newest meta backups')
    prune_parser.add_argument('-y', '--yes', action='store_true', help='Skip confirmation when pruning')
    args = parser.parse_args()

    if args.command == 'prune' and args.keep_last_backups < 0:
        prune_parser.error('--keep-last-backups must be non-negative')

    run(args)


if __name__ == '__main__':
    main()
