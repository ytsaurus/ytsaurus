from base import ClickHouseTestBase, Clique, UserJobFailed
from yt_commands import authors, create, create_user, write_table, abort_job, raises_yt_error

from clickhouse_driver import Client, errors
from clickhouse_driver.clientinfo import ClientInfo
from clickhouse_driver.connection import Connection, ServerInfo
from clickhouse_driver.reader import read_binary_str, read_binary_uint64
from clickhouse_driver.varint import read_varint, write_varint
from clickhouse_driver.writer import write_binary_str, write_binary_bytes

import hashlib
import secrets
import uuid

import pytest


AuthenticationFailed = 516


class InterserverConnection(Connection):
    """Test client for the existing ClickHouse interserver protocol (revision 54462)."""

    def __init__(self, *args, secret, initial_user, signed_user=None, **kwargs):
        super().__init__(*args, user=" INTERSERVER SECRET ", client_revision=54462, **kwargs)
        self.secret = secret
        self.initial_user = initial_user
        self.signed_user = initial_user if signed_user is None else signed_user
        self.salt = secrets.token_bytes(32)

    def send_hello(self):
        super().send_hello()
        write_binary_str("chyt", self.fout)
        write_binary_bytes(self.salt, self.fout)
        self.fout.flush()

    def receive_hello(self):
        assert read_varint(self.fin) == 0  # Server Hello.
        name = read_binary_str(self.fin)
        major, minor, revision = (read_varint(self.fin) for _ in range(3))
        timezone, display_name = read_binary_str(self.fin), read_binary_str(self.fin)
        patch = read_varint(self.fin)
        for _ in range(read_varint(self.fin)):  # Password complexity rules.
            read_binary_str(self.fin)
            read_binary_str(self.fin)
        self.nonce = read_binary_uint64(self.fin)
        self.server_info = ServerInfo(name, major, minor, patch, revision, timezone, display_name, 54462)
        self.context.server_info = self.server_info

    def send_query(self, query, query_id=None, params=None):
        query_id = query_id or str(uuid.uuid4())
        write_varint(1, self.fout)  # Query.
        write_binary_str(query_id, self.fout)
        info = ClientInfo(self.client_name, self.context, client_revision=54462)
        info.query_kind = ClientInfo.QueryKind.INITIAL_QUERY
        info.initial_user = self.initial_user
        info.write(54462, self.fout)
        write_binary_str("", self.fout)  # Settings terminator.
        signature = b""
        if self.secret is not None:
            data = self.salt + str(self.nonce).encode() + self.secret.encode()
            data += (query + query_id + self.signed_user).encode()
            signature = hashlib.sha256(data).digest()
        write_binary_bytes(signature, self.fout)
        write_varint(2, self.fout)  # Complete processing stage.
        write_varint(0, self.fout)  # No compression.
        write_binary_str(query, self.fout)
        write_binary_str("", self.fout)  # Query parameters terminator.
        self.fout.flush()


def native_client(instance, **kwargs):
    client = Client(str(instance.attributes["host"]))
    client.connections.clear()
    client.connection = Connection(
        str(instance.attributes["host"]), port=int(instance.attributes["tcp_port"]),
        connect_timeout=5, send_receive_timeout=10, **kwargs)
    return client


def interserver_client(instance, **kwargs):
    client = Client(str(instance.attributes["host"]))
    client.connections.clear()
    client.connection = InterserverConnection(
        str(instance.attributes["host"]), port=int(instance.attributes["tcp_port"]),
        connect_timeout=5, send_receive_timeout=10, **kwargs)
    return client


@authors("a-romanov")
class TestNativeAuthentication(ClickHouseTestBase):
    def test_signed_queries(self):
        create_user("native_reader")
        with Clique(2, config_patch={"expose_config_in_orchid": True}) as clique:
            secret = clique.spec["secure_vault"]["CHYT_CLUSTER_SECRET"]
            for instance in clique.get_active_instances():
                assert secret not in repr(clique.get_orchid(instance, "/config"))
                # This user has not been prepared on either instance yet.
                with interserver_client(instance, secret=secret, initial_user="native_reader") as client:
                    assert client.execute("SELECT currentUser()") == [("native_reader",)]

            create("table", self.tmp_path + "/t", attributes={"schema": [{"name": "value", "type": "int64"}]})
            for value in range(6):
                write_table("<append=%true>" + self.tmp_path + "/t", [{"value": value}])
            for instance in clique.get_active_instances():
                assert clique.make_direct_query(instance, f'SELECT sum(value) AS s FROM "{self.tmp_path}/t"') == [{"s": 15}]

            job = str(clique.get_active_instances()[0])
            abort_job(job)
            clique.wait_instance_count(2, unwanted_jobs=[job], wait_discovery_sync=True)
            assert clique.make_query(f'SELECT sum(value) AS s FROM "{self.tmp_path}/t"') == [{"s": 15}]
            for instance in clique.get_active_instances():
                with interserver_client(instance, secret=secret, initial_user="native_reader") as client:
                    assert client.execute("SELECT currentUser()") == [("native_reader",)]

    @pytest.mark.parametrize("user,password", [("$remote", ""), ("root", ""), ("configured", "password")],
                             ids=["service", "user", "configured"])
    def test_rejects_plain_native(self, user, password):
        config = {"clickhouse": {"users": {"users": {"configured": {
            "password": "password", "profile": "default", "quota": "default", "networks": {"ip": "::/0"},
        }}}}}
        with Clique(1, config_patch=config) as clique:
            # Even an already registered user cannot authenticate without a secret.
            clique.make_query("SELECT 1")
            with native_client(clique.get_active_instances()[0], user=user, password=password) as client:
                with pytest.raises(errors.ServerException) as error:
                    client.execute("SELECT 1")
                assert error.value.code == AuthenticationFailed

    @pytest.mark.parametrize("invalid", ["missing", "wrong", "forged_user"])
    def test_rejects_invalid_signature(self, invalid):
        with Clique(1) as clique:
            secret = clique.spec["secure_vault"]["CHYT_CLUSTER_SECRET"]
            kwargs = {"secret": secret, "initial_user": "root"}
            if invalid == "missing":
                kwargs["secret"] = None
            elif invalid == "wrong":
                kwargs["secret"] = secrets.token_hex(32)
            else:
                kwargs["signed_user"] = "some_other_user"
            with interserver_client(clique.get_active_instances()[0], **kwargs) as client:
                # ClickHouse closes unauthenticated interserver connections.
                with pytest.raises((errors.NetworkError, EOFError, OSError)):
                    client.execute("SELECT 1")

    def test_rejects_other_clique(self):
        with Clique(1, spec={"secure_vault": {"unrelated": "preserved"}}) as first, Clique(1) as second:
            assert first.spec["secure_vault"]["unrelated"] == "preserved"
            first_secret = first.spec["secure_vault"]["CHYT_CLUSTER_SECRET"]
            second_secret = second.spec["secure_vault"]["CHYT_CLUSTER_SECRET"]
            assert first_secret != second_secret
            with interserver_client(second.get_active_instances()[0], secret=first_secret, initial_user="root") as client:
                with pytest.raises((errors.NetworkError, EOFError, OSError)):
                    client.execute("SELECT 1")

    @pytest.mark.parametrize("secret", [None, "too-short"])
    def test_requires_secret(self, secret):
        clique = Clique(1)
        if secret is None:
            del clique.spec["secure_vault"]["CHYT_CLUSTER_SECRET"]
        else:
            clique.spec["secure_vault"]["CHYT_CLUSTER_SECRET"] = secret
        with raises_yt_error(code=UserJobFailed):
            with clique:
                pass
