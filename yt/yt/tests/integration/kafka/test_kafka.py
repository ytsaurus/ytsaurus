from yt_env_setup import YTEnvSetup, Restarter, KAFKA_PROXIES_SERVICE, with_additional_threads

from yt_helpers import profiler_factory

from yt_queue_agent_test_base import TestQueueAgentBase

from yt.environment.tls_helpers import (
    create_certificate,
    get_certificate_fingerprint,
    get_server_certificate,
)

from yt_commands import (
    authors, get, ls, create, sync_mount_table, insert_rows, sync_create_cells,
    create_user, issue_token, raises_yt_error, pull_queue, pull_consumer, set,
    make_ace, select_rows, sync_unmount_table, wait, exists, print_debug)

import yt.yson

from confluent_kafka import (
    Consumer, TopicPartition, Producer, KafkaError)

from confluent_kafka.admin import AdminClient, NewTopic

from confluent_kafka.serialization import StringSerializer

import builtins
import functools
import logging
import pytest
import threading
import time


##################################################################


class KafkaMessageHelper:
    def __init__(self, kafka_message):
        self.kafka_message = kafka_message

    def parse(self) -> tuple[str | None, str | dict]:
        if self.kafka_message.key() is None:
            return None, yt.yson.loads(self.kafka_message.value())

        return self.kafka_message.key().decode("utf-8"), self.kafka_message.value().decode("utf-8")

    def assert_matching(self, expected_key: str | bytes, expected_value: dict | str | bytes, is_kafka_message: bool, checked_sys_fields: list[str] | None = None):
        if isinstance(expected_key, str):
            expected_key = expected_key.encode("utf-8")
        if isinstance(expected_value, str):
            expected_value = expected_value.encode("utf-8")

        if checked_sys_fields is None:
            checked_sys_fields = []

        assert self.kafka_message.key() == expected_key
        if is_kafka_message:
            assert isinstance(expected_value, bytes), "type of \"expected_value\" should be \"str\" or \"bytes\" if \"is_kafka_message\" is True"
            assert self.kafka_message.value() == expected_value
        else:
            assert isinstance(expected_value, dict), "type of \"expected_value\" should be \"dict\" if \"is_kafka_message\" is False"
            _, kafka_value = self.parse()

            fields = builtins.set(kafka_value.keys()) | builtins.set(expected_value.keys())
            filtered_fields = {field for field in fields if not field.startswith("$") or field in checked_sys_fields}

            filtered_kafka_value = {checked_field: kafka_value.get(checked_field, None) for checked_field in filtered_fields}
            filtered_value = {checked_field: expected_value.get(checked_field, None) for checked_field in filtered_fields}

            assert filtered_kafka_value == filtered_value


class KafkaMessageListHelper(list):
    def assert_matching(self, messages: list[dict], is_kafka_message: bool):
        for kafka_message, message in zip(self, messages):
            kafka_message.assert_matching(message["key"], message["value"], is_kafka_message)


##################################################################

def _get_token(token, config):
    return token, time.time() + 3600


def _fail_on_error(err, msg):
    assert err is None


def _check_error(code, err, msg):
    assert isinstance(err, KafkaError) and err.code() == code


def get_producer_config(address: str, token: str) -> dict:
    return {
        "bootstrap.servers": address,
        "security.protocol": "SASL_PLAINTEXT",
        "sasl.mechanisms": "OAUTHBEARER",
        "oauth_cb": functools.partial(_get_token, token),
        "client.id": "1234567",
        "debug": "all",
    }


def get_consumer_config(address: str, token: str, consumer_path: str, sasl_mechanism: str = "PLAIN", client_id: str = "1234567", username: str = "u") -> dict:
    consumer_config = {
        "bootstrap.servers": address,
        "security.protocol": "SASL_PLAINTEXT",
        "sasl.mechanisms": sasl_mechanism,
        "client.id": client_id,
        "group.id": consumer_path,
        "debug": "all",
    }
    if sasl_mechanism == "OAUTHBEARER":
        consumer_config["oauth_cb"] = functools.partial(_get_token, token)
    elif sasl_mechanism == "PLAIN":
        consumer_config["sasl.username"] = "u"
        consumer_config["sasl.password"] = token

    return consumer_config


class KafkaProxyBase(TestQueueAgentBase, YTEnvSetup):
    ENABLE_HTTP_PROXY = True
    NUM_HTTP_PROXIES = 1
    NUM_KAFKA_PROXIES = 1

    DEFAULT_QUEUE_SCHEMA = [
        {"name": "$timestamp", "type": "uint64"},
        {"name": "$cumulative_data_weight", "type": "int64"},
        {"name": "surname", "type": "string"},
        {"name": "number", "type": "int64"},
    ]

    KAFKA_QUEUE_SCHEMA = [
        {"name": "$timestamp", "type": "uint64"},
        {"name": "$cumulative_data_weight", "type": "int64"},
        {"name": "key", "type": "string"},
        {"name": "value", "type": "string", "required": True},
    ]

    DELTA_QUEUE_AGENT_DYNAMIC_CONFIG = {
        "queue_agent": {
            "controller": {
                "enable_automatic_trimming": True,
            },
        },
        "cypress_synchronizer": {
            "policy": "watching",
        },
    }

    def _create_cells(self):
        set("//sys/tablet_cell_bundles/default/@cell_balancer_config/enable_tablet_cell_smoothing", False)
        sync_create_cells(1)

    @staticmethod
    def _create_queue(path, **kwargs):
        attributes = {
            "dynamic": True,
            "schema": TestKafkaProxy.DEFAULT_QUEUE_SCHEMA,
        }
        attributes.update(kwargs)
        create("table", path, attributes=attributes)
        sync_mount_table(path)

    @staticmethod
    def _create_kafka_queue(path, **kwargs):
        attributes = {
            "dynamic": True,
            "schema": TestKafkaProxy.KAFKA_QUEUE_SCHEMA,
        }
        attributes.update(kwargs)
        create("table", path, attributes=attributes)
        sync_mount_table(path)

    def _consume_messages(self, queue_path, consumer_path, token, message_count=3, sasl_mechanism="OAUTHBEARER", assign_partitions=None):
        address = self.Env.get_kafka_proxy_address()
        c = Consumer(get_consumer_config(address, token, consumer_path, sasl_mechanism))

        if assign_partitions:
            c.assign([TopicPartition(queue_path, partition_index) for partition_index in assign_partitions])
        else:
            c.subscribe([queue_path])

        none_message_count = 0
        error_count = 0

        messages = []

        while True:
            msg = c.poll(1.0)

            if msg is None:
                none_message_count += 1
                if none_message_count > 100:
                    assert False, "Too much none messages"
                continue

            if msg.error():
                error_count += 1
                if error_count > 10:
                    assert not msg.error()
                continue

            messages += [msg]

            if len(messages) >= message_count:
                break

            c.commit(msg)

        c.close()

        messages = KafkaMessageListHelper([KafkaMessageHelper(message) for message in messages])
        return messages


class TestKafkaProxy(KafkaProxyBase):
    NUM_TEST_PARTITIONS = 2

    @authors("nadya73")
    def test_check_cypress(self):
        address = self.Env.get_kafka_proxy_address()

        assert len(get("//sys/kafka_proxies/instances")) == 1
        assert ls("//sys/kafka_proxies/instances")[0] == address

    @authors("nadya73")
    def test_dynamic_config(self):
        proxy_name = ls("//sys/kafka_proxies/instances")[0]

        local_host_name = "123"
        set(
            "//sys/kafka_proxies/@config",
            {"local_host_name": local_host_name},
        )

        def config_updated():
            config = get("//sys/kafka_proxies/instances/" + proxy_name + "/orchid/dynamic_config_manager/effective_config")
            return "local_host_name" in config and local_host_name == config["local_host_name"]

        wait(config_updated)

        with Restarter(self.Env, KAFKA_PROXIES_SERVICE):
            pass

        wait(config_updated, ignore_exceptions=True)

        set(
            "//sys/kafka_proxies/@config",
            {},
        )

        def config_cleared():
            config = get("//sys/kafka_proxies/instances/" + proxy_name + "/orchid/dynamic_config_manager/effective_config")
            return "local_host_name" not in config

        wait(config_cleared)

    @authors("nadya73")
    def test_basic(self):
        username = "u"
        create_user(username)
        token, _ = issue_token(username)

        self._create_cells()

        queue_path = "primary://tmp/queue"
        consumer_path = "primary://tmp/consumer"

        TestKafkaProxy._create_queue(queue_path)
        self._create_registered_consumer(consumer_path, queue_path)

        insert_rows(queue_path, [
            {"surname": "foo-0", "number": 0},
            {"surname": "foo-1", "number": 1},
            {"surname": "foo-2", "number": 2},
        ])

        set(f"{queue_path}/@inherit_acl", False)
        set(f"{consumer_path}/@inherit_acl", False)

        with raises_yt_error("Access denied"):
            pull_queue(queue_path, authenticated_user=username, partition_index=0, offset=0)

        with raises_yt_error("Access denied"):
            pull_consumer(consumer_path, queue_path, authenticated_user=username, partition_index=0, offset=0)

        set(f"{queue_path}/@acl/end", make_ace("allow", "u", ["read"]))
        set(f"{consumer_path}/@acl/end", make_ace("allow", "u", ["read", "write"]))

        messages = self._consume_messages(queue_path, consumer_path, token, message_count=3, assign_partitions=[0])
        assert len(messages) == 3

        assert select_rows("* from [//tmp/consumer]")[0]["offset"] == len(messages)

    @authors("nadya73")
    def test_basic_plain_sasl_mechanism(self):
        username = "u"
        create_user(username)
        token, _ = issue_token(username)

        self._create_cells()

        queue_path = "primary://tmp/queue"
        consumer_path = "primary://tmp/consumer"

        TestKafkaProxy._create_queue(queue_path)
        self._create_registered_consumer(consumer_path, queue_path)

        insert_rows(queue_path, [
            {"surname": "foo-0", "number": 0},
            {"surname": "foo-1", "number": 1},
            {"surname": "foo-2", "number": 2},
        ])

        set(f"{queue_path}/@inherit_acl", False)
        set(f"{consumer_path}/@inherit_acl", False)

        with raises_yt_error("Access denied"):
            pull_queue(queue_path, authenticated_user=username, partition_index=0, offset=0)

        with raises_yt_error("Access denied"):
            pull_consumer(consumer_path, queue_path, authenticated_user=username, partition_index=0, offset=0)

        set(f"{queue_path}/@acl/end", make_ace("allow", "u", ["read"]))
        set(f"{consumer_path}/@acl/end", make_ace("allow", "u", ["read", "write"]))

        messages = self._consume_messages(queue_path, consumer_path, token, message_count=3, sasl_mechanism="PLAIN", assign_partitions=[0])
        assert len(messages) == 3

        assert select_rows("* from [//tmp/consumer]")[0]["offset"] == len(messages)

    @authors("nadya73")
    def test_producer(self):
        username = "u"
        create_user(username)
        token, _ = issue_token(username)

        self._create_cells()

        queue_path = "primary://tmp/queue"

        TestKafkaProxy._create_kafka_queue(queue_path, tablet_count=3)

        address = self.Env.get_kafka_proxy_address()
        p = Producer(get_producer_config(address, token))

        serializer = StringSerializer('utf_8')

        rows_count = 20
        messages = [[f"key_{i}", f"value_{i}"] for i in range(int(rows_count / 2))]
        messages += [[f"value_{i}"] for i in range(int(rows_count / 2), rows_count)]

        for msg_index, msg in enumerate(messages):
            p.poll(0.0)

            if len(msg) > 1:
                p.produce(topic=queue_path,
                          key=serializer(msg[0]),
                          value=serializer(msg[1]),
                          on_delivery=_fail_on_error)
            else:
                p.produce(topic=queue_path,
                          value=serializer(msg[0]),
                          on_delivery=_fail_on_error)
            if msg_index % 4 == 0:
                p.flush()

        p.flush()

        def _check_rows(expected_rows_count):
            rows = select_rows("* from [//tmp/queue]")
            rows = sorted(rows, key=lambda row: int(row["value"][6:]))
            assert len(rows) == expected_rows_count

            for row_index, row in enumerate(rows):
                if row_index < rows_count / 2:
                    assert row["key"] == f"key_{row_index}"
                else:
                    assert row["key"] == ""
                assert row["value"] == f"value_{row_index}"

        _check_rows(rows_count)

        # Failed to write rows.
        sync_unmount_table(queue_path)

        p.poll(0.0)

        p.produce(topic=queue_path,
                  key=serializer("key_20"),
                  value=serializer("value_20"),
                  on_delivery=functools.partial(_check_error, KafkaError.UNKNOWN))

        p.flush()

        sync_mount_table(queue_path)

        _check_rows(rows_count)

        # No write permission.
        set(f"{queue_path}/@inherit_acl", False)

        p.poll(0.0)

        p.produce(topic=queue_path,
                  key=serializer("key_20"),
                  value=serializer("value_20"),
                  on_delivery=functools.partial(_check_error, KafkaError.TOPIC_AUTHORIZATION_FAILED))

        p.flush()

        set(f"{queue_path}/@inherit_acl", True)

        _check_rows(rows_count)

    @authors("panesher")
    def test_same_key_same_partition_and_order(self):
        username = "u"
        create_user(username)
        token, _ = issue_token(username)

        self._create_cells()

        queue_path = "primary://tmp/queue"

        TestKafkaProxy._create_kafka_queue(queue_path, tablet_count=5)

        address = self.Env.get_kafka_proxy_address()
        p = Producer(get_producer_config(address, token))
        serializer = StringSerializer("utf_8")

        keys = [f"key_{i}" for i in range(10)]
        repeats = 5

        for seq in range(repeats):
            for key in keys:
                p.poll(0.0)
                p.produce(topic=queue_path,
                          key=serializer(key),
                          value=serializer(f"{seq}"),
                          on_delivery=_fail_on_error)
            p.flush()
        p.flush()

        def _check():
            rows = select_rows("key, value, [$tablet_index], [$row_index] from [//tmp/queue]")
            if len(rows) != len(keys) * repeats:
                return False

            # Same key must always land on the same tablet (partition).
            key_to_tablet = {}
            for row in rows:
                tablet_index = row["$tablet_index"]
                if row["key"] in key_to_tablet:
                    assert key_to_tablet[row["key"]] == tablet_index, \
                        f"Key '{row['key']}' landed on tablets {key_to_tablet[row['key']]} and {tablet_index}"
                else:
                    key_to_tablet[row["key"]] = tablet_index

            # Within a partition messages are ordered by row index, so per key
            # the produce order must be preserved.
            rows.sort(key=lambda row: (row["$tablet_index"], row["$row_index"]))
            key_to_values = {}
            for row in rows:
                key_to_values.setdefault(row["key"], []).append(row["value"])

            for key, values in key_to_values.items():
                assert values == [f"{seq}" for seq in range(repeats)], \
                    f"Key '{key}' has out-of-order values {values}"

            return True

        wait(_check)

    @authors("apachee")
    def test_fetch(self):
        username = "u"
        create_user(username)
        token, _ = issue_token(username)

        self._create_cells()

        queue_path = "primary://tmp/queue"
        kafka_queue_path = "primary://tmp/kafka_queue"
        consumer_path = "primary://tmp/consumer"
        kafka_consumer_path = "primary://tmp/kafka_consumer"

        TestKafkaProxy._create_queue(queue_path)
        TestKafkaProxy._create_kafka_queue(kafka_queue_path)
        self._create_registered_consumer(consumer_path, queue_path)
        self._create_registered_consumer(kafka_consumer_path, kafka_queue_path)

        queue_rows = [
            {"surname": "foo-0", "number": 0},
            {"surname": "foo-1", "number": 1},
            {"surname": "foo-2", "number": 2},
        ]

        kafka_queue_rows = [
            {"key": "foo", "value": "foo-value"},
            {"key": "bar", "value": "bar-value"},
            {"key": "baz", "value": "baz-value"},
        ]

        insert_rows(queue_path, queue_rows)
        insert_rows(kafka_queue_path, kafka_queue_rows)

        def generic_queue_message(row):
            return {
                "key": None,
                "value": row,
            }

        messages = self._consume_messages(queue_path, consumer_path, token, message_count=3, assign_partitions=[0])
        messages.assert_matching([generic_queue_message(row) for row in queue_rows], False)

        messages = self._consume_messages(kafka_queue_path, consumer_path, token, message_count=3, assign_partitions=[0])
        messages.assert_matching([
            {
                "key": row["key"],
                "value": row["value"],
            } for row in kafka_queue_rows
        ], True)

    @authors("nadya73")
    @pytest.mark.timeout(240)
    def test_consumer_group_coordinator(self):
        logger = logging.getLogger()

        username = "u"
        create_user(username)
        token, _ = issue_token(username)

        self._create_cells()

        queue_path = "primary://tmp/queue"
        consumer_path = "primary://tmp/consumer"

        tablet_count = 6
        row_count = tablet_count

        TestKafkaProxy._create_queue(queue_path, tablet_count=tablet_count)
        self._create_registered_consumer(consumer_path, queue_path)

        consumer_count = 3
        rows = [
            {"surname": "foo-0", "number": i, "$tablet_index": i} for i in range(row_count)
        ]

        address = self.Env.get_kafka_proxy_address()

        consumers = []
        for consumer_id in range(consumer_count):
            consumer_config = get_consumer_config(address, token, consumer_path, client_id=f"consumer-{consumer_id}") | {
                "partition.assignment.strategy": "range",
                "heartbeat.interval.ms": 150,
            }

            c = Consumer(consumer_config)
            c.subscribe([queue_path])
            consumers.append(c)

        def is_assignments_balanced():
            assert tablet_count % len(consumers) == 0, "Tablet count is not divisible by consumer count"
            expected_partitions_per_consumer = tablet_count // len(consumers)

            for consumer in consumers:
                consumer.poll(0.1)

            return all(len(consumer.assignment()) == expected_partitions_per_consumer for consumer in consumers)

        wait(is_assignments_balanced)

        insert_rows(queue_path, rows)

        none_message_count = 0
        error_count = 0

        messages = []
        consumer_message_counts = [0] * len(consumers)
        consumer_none_message_counts = [0] * len(consumers)
        consumer_error_counts = [0] * len(consumers)

        while True:
            if none_message_count > 30:
                logger.debug("Total none message count limit was reached (TotalNoneMessageCount: %s, NoneMessageCounts: %s, MessageCounts: %s, ErrorCounts: %s)",
                             none_message_count,
                             consumer_none_message_counts,
                             consumer_message_counts,
                             consumer_error_counts)
                break
            for consumer_index, consumer in enumerate(consumers):
                msg = consumer.poll(0.3)

                if msg is None:
                    none_message_count += 1
                    continue

                if msg.error():
                    error_count += 1
                    if error_count > 6:
                        logger.debug("Error count limit was reached (ErrorCount: %s, NoneMessageCounts: %s, MessageCounts: %s, ErrorCounts: %s)",
                                     error_count,
                                     consumer_none_message_counts,
                                     consumer_message_counts,
                                     consumer_error_counts)
                        assert not msg.error()
                    continue

                messages += [msg]
                consumer_message_counts[consumer_index] += 1

                consumer.commit(msg)

        assert len(messages) == row_count

        for consumer_message_count in consumer_message_counts:
            assert consumer_message_count == 2

        consumer_rows = select_rows("* from [//tmp/consumer]")
        for consumer_row in consumer_rows:
            consumer_row["offset"] == 1

        # Create more consumers.
        for consumer_id in range(consumer_count, consumer_count * 2):
            consumer_config = get_consumer_config(address, token, consumer_path, client_id=f"consumer-{consumer_id}") | {
                "partition.assignment.strategy": "range",
                "heartbeat.interval.ms": 300,
            }

            c = Consumer(consumer_config)
            c.subscribe([queue_path])
            consumers.append(c)

        # Wait rebalancing.
        wait(is_assignments_balanced)

        consumer_count *= 2
        rows *= 2
        row_count *= 2
        messages = []
        none_message_count = 0
        error_count = 0

        insert_rows(queue_path, rows)

        consumer_message_counts = [0] * len(consumers)
        consumer_none_message_counts = [0] * len(consumers)
        consumer_error_counts = [0] * len(consumers)

        while True:
            if none_message_count > 120:
                logger.debug("Total none message count limit was reached (TotalNoneMessageCount: %s, NoneMessageCounts: %s, MessageCounts: %s, ErrorCounts: %s)",
                             none_message_count,
                             consumer_none_message_counts,
                             consumer_message_counts,
                             consumer_error_counts)
                break
            for consumer_index, consumer in enumerate(consumers):
                msg = consumer.poll(0.3)

                if msg is None:
                    consumer_none_message_counts[consumer_index] += 1
                    none_message_count += 1
                    continue

                if msg.error():
                    error_count += 1
                    if error_count > 100:
                        logger.debug("Error count limit was reached (ErrorCount: %s, NoneMessageCounts: %s, MessageCounts: %s, ErrorCounts: %s)",
                                     error_count,
                                     consumer_none_message_counts,
                                     consumer_message_counts,
                                     consumer_error_counts)
                        assert not msg.error()
                    continue

                messages += [msg]
                consumer_message_counts[consumer_index] += 1

                consumer.commit(msg)

        for consumer in consumers:
            consumer.close()

        assert len(messages) == row_count, f"Read {len(messages)} messages, {row_count} messages were expected"

        consumer_rows = select_rows("* from [//tmp/consumer]")
        for consumer_row in consumer_rows:
            consumer_row["offset"] == 2

    @authors("nadya73")
    def test_topic_name_transformations(self):
        username = "u"
        create_user(username)
        token, _ = issue_token(username)

        self._create_cells()

        kafka_queue_path = "primary-..tmp.queue"

        queue_path = "primary://tmp/queue"
        consumer_path = "primary://tmp/consumer"

        TestKafkaProxy._create_queue(queue_path)
        self._create_registered_consumer(consumer_path, queue_path)

        insert_rows(queue_path, [
            {"surname": "foo-0", "number": 0},
            {"surname": "foo-1", "number": 1},
            {"surname": "foo-2", "number": 2},
        ])

        set(f"{queue_path}/@inherit_acl", False)
        set(f"{consumer_path}/@inherit_acl", False)
        set(f"{queue_path}/@acl/end", make_ace("allow", "u", ["read"]))
        set(f"{consumer_path}/@acl/end", make_ace("allow", "u", ["read", "write"]))

        messages = self._consume_messages(kafka_queue_path, consumer_path, token, message_count=3, assign_partitions=[0])
        assert len(messages) == 3

        assert select_rows("* from [//tmp/consumer]")[0]["offset"] == len(messages)

    @authors("nadya73")
    def test_create_topic(self):
        username = "u"
        create_user(username)
        token, _ = issue_token(username)

        self._create_cells()

        admin_client = AdminClient({
            "bootstrap.servers": self.Env.get_kafka_proxy_address(),
            "security.protocol": "SASL_PLAINTEXT",
            "sasl.mechanisms": "PLAIN",
            "client.id": "admin-client",
            "group.id": "admin-client",
            "debug": "all",
            "sasl.username": "u",
            "sasl.password": token,
        })

        create("map_node", "//tmp/queue")

        set("//tmp/queue/@acl/end", make_ace("allow", "u", "mount"))

        path_foo = "primary-..tmp.queue.foo"
        path_bar = "primary-..tmp.queue.bar"

        new_topic_foo = NewTopic(path_foo, num_partitions=2, replication_factor=2)
        new_topic_bar = NewTopic(path_bar, num_partitions=1, replication_factor=3)

        futures = admin_client.create_topics([new_topic_foo, new_topic_bar])

        for topic, future in futures.items():
            try:
                future.result()
            except Exception as e:
                assert False, f"Failed to create topic '{topic}': {e}"

        assert exists("//tmp/queue/foo")
        assert exists("//tmp/queue/bar")

        assert get("//tmp/queue/foo/@replication_factor", 2)
        assert get("//tmp/queue/bar/@replication_factor", 3)

        assert get("//tmp/queue/foo/@tablet_count", 2)
        assert get("//tmp/queue/bar/@replication_factor", 1)

        wait(lambda: get("//tmp/queue/foo/@tablet_count_by_state/mounted") == 2)
        wait(lambda: get("//tmp/queue/bar/@tablet_count_by_state/mounted") == 1)

    @authors("panesher")
    @pytest.mark.parametrize("expected_kafka_error", [KafkaError.TOPIC_AUTHORIZATION_FAILED, KafkaError.UNKNOWN])
    def test_request_metrics(self, expected_kafka_error):
        username = "u"
        create_user(username)
        token, _ = issue_token(username)

        self._create_cells()

        queue_path = f'primary:{self.create_queue_path("error")}'

        TestKafkaProxy._create_kafka_queue(queue_path)

        address = self.Env.get_kafka_proxy_address()
        proxy_name = ls("//sys/kafka_proxies/instances")[0]
        profiler = profiler_factory().at_kafka_proxy(proxy_name, fixed_tags={"request_type": "produce"})

        request_count = profiler.counter("kafka_proxy/requests/count")
        failed_request_count = profiler.counter("kafka_proxy/requests/failed_count")
        authorization_error_count = profiler.counter(
            "kafka_proxy/requests/error_count",
            tags={"error_code": "topic_authorization_failed"})
        unknown_error_count = profiler.counter(
            "kafka_proxy/requests/error_count",
            tags={"error_code": "unknown_server_error"})
        request_time = profiler.histogram("kafka_proxy/requests/time")

        p = Producer(get_producer_config(address, token))
        serializer = StringSerializer("utf_8")

        p.produce(topic=queue_path,
                  key=serializer("key_0"),
                  value=serializer("value_0"),
                  on_delivery=_fail_on_error)
        p.flush()

        wait(lambda: request_count.get_delta() > 0)
        wait(lambda: sum(bin["count"] for bin in request_time.get_bins()) > 0)
        assert failed_request_count.get_delta() == 0
        assert authorization_error_count.get_delta() == 0
        assert unknown_error_count.get_delta() == 0

        if expected_kafka_error == KafkaError.TOPIC_AUTHORIZATION_FAILED:
            set(f"{queue_path}/@inherit_acl", False)
        elif expected_kafka_error == KafkaError.UNKNOWN:
            sync_unmount_table(queue_path)
        else:
            assert False, "Invalid expected Kafka error"

        def produce_fails_with_expected_error():
            error = None

            def set_errror(err, msg):
                nonlocal error
                error = err

            p.produce(
                topic=queue_path,
                key=serializer("key_1"),
                value=serializer("value_1"),
                on_delivery=set_errror,
            )
            p.flush()

            if error is not None:
                return isinstance(error, KafkaError) and error.code() == expected_kafka_error

            if failed_request_count.get_delta() == 0:
                return False

            if expected_kafka_error == KafkaError.TOPIC_AUTHORIZATION_FAILED:
                return authorization_error_count.get_delta() > 0
            elif expected_kafka_error == KafkaError.UNKNOWN:
                return unknown_error_count.get_delta() > 0

        wait(produce_fails_with_expected_error)

    @authors("panesher")
    @with_additional_threads
    @pytest.mark.timeout(120)
    @pytest.mark.parametrize("partitions_count", [1, 5])
    @pytest.mark.parametrize("is_kafka_queue", [True, False])
    def test_producer_consumer_parallel(self, partitions_count, is_kafka_queue):
        username = "u"
        create_user(username)
        token, _ = issue_token(username)

        self._create_cells()

        queue_path = "primary://tmp/queue"
        consumer_path = "primary://tmp/consumer"

        if is_kafka_queue:
            TestKafkaProxy._create_kafka_queue(queue_path, tablet_count=partitions_count)
        else:
            TestKafkaProxy._create_queue(queue_path, tablet_count=partitions_count)

        self._create_registered_consumer(consumer_path, queue_path)

        address = self.Env.get_kafka_proxy_address()
        rows_count = 100
        batch_size = 10

        received_messages = []
        errors = []
        assigned = threading.Event()

        def consumer_func():
            c = Consumer(get_consumer_config(address, token, consumer_path))
            c.subscribe([queue_path], on_assign=lambda *_: assigned.set())

            # Wait for messages with a timeout
            i = 0
            while len(received_messages) < rows_count:
                msg = c.poll(1.0)
                if msg is None:
                    continue
                if msg.error():
                    errors.append(msg.error())
                    break

                key, value = KafkaMessageHelper(msg).parse()
                received_messages.append((key, value))

                # NB(panesher): We can't garantee order for multiple partitions.
                if partitions_count == 1:
                    if is_kafka_queue:
                        if key != f"key_{i}" or value != f"value_{i}":
                            break
                    else:
                        if key is not None or value != {"surname": f"foo-{i}", "number": i}:
                            break

                i += 1

            c.close()

        consumer_thread = self.spawn_additional_thread(target=consumer_func, name="consumer_thread")

        # Start writing only once the consumer is ready to read, so that reads and writes overlap.
        wait(assigned.is_set)

        written_messages = []
        if is_kafka_queue:
            p = Producer(get_producer_config(address, token))
            serializer = StringSerializer('utf_8')

            for i in range(rows_count):
                written_messages.append((f"key_{i}", f"value_{i}"))
                p.produce(
                    topic=queue_path,
                    partition=i % partitions_count,
                    key=serializer(f"key_{i}"),
                    value=serializer(f"value_{i}"),
                    on_delivery=_fail_on_error)
                p.poll(0)
                if (i + 1) % batch_size == 0:
                    p.flush()
                    time.sleep(0.1)
        else:
            for start in range(0, rows_count, batch_size):
                rows = [
                    {"surname": f"foo-{i}", "number": i}
                    for i in range(start, start + batch_size)
                ]
                written_messages += [(None, row) for row in rows]
                insert_rows(queue_path, rows)
                time.sleep(0.1)

        consumer_thread.join()

        assert len(errors) == 0

        if partitions_count > 1:
            if is_kafka_queue:
                received_messages.sort(key=lambda kv: int(kv[0].split("_")[1]))
            else:
                received_messages.sort(key=lambda kv: int(kv[1]["number"]))

        print_debug("received_messages: ", received_messages)

        assert len(received_messages) == len(written_messages) == rows_count
        for i, (kv, expected_kv) in enumerate(zip(received_messages, written_messages)):
            assert kv == expected_kv, f"Key value is missing: index '{i}' value: '{expected_kv}'"


##################################################################


class TestKafkaProxyTls(KafkaProxyBase):
    ENABLE_TLS = True

    DELTA_KAFKA_PROXY_CONFIG = {
        "server": {
            "credentials": {
                "update_period": 1000,
            },
        },
    }

    def _get_proxy_cert_path(self, index=0):
        proxy_config = self.Env.configs["kafka_proxy"][index]
        proxy_cert = proxy_config["server"]["credentials"]["cert_chain"]["file_name"]
        proxy_cert_key = proxy_config["server"]["credentials"]["private_key"]["file_name"]
        return proxy_cert, proxy_cert_key

    def _get_tls_consumer_config(self, address, token, consumer_path, sasl_mechanism="PLAIN"):
        consumer_config = get_consumer_config(address, token, consumer_path, sasl_mechanism)
        consumer_config["security.protocol"] = "SASL_SSL"
        consumer_config["ssl.ca.location"] = self.Env.yt_config.public_ca_cert
        return consumer_config

    def _get_tls_producer_config(self, address, token):
        producer_config = get_producer_config(address, token)
        producer_config["security.protocol"] = "SASL_SSL"
        producer_config["ssl.ca.location"] = self.Env.yt_config.public_ca_cert
        return producer_config

    def _produce_and_consume(self):
        username = "u"
        create_user(username)
        token, _ = issue_token(username)

        self._create_cells()

        queue_path = f"primary:{self.create_queue_path()}"
        consumer_path = f"primary:{self.create_consumer_path()}"

        TestKafkaProxyTls._create_kafka_queue(queue_path)
        self._create_registered_consumer(consumer_path, queue_path)

        set(f"{queue_path}/@inherit_acl", False)
        set(f"{consumer_path}/@inherit_acl", False)
        set(f"{queue_path}/@acl/end", make_ace("allow", "u", ["read", "write"]))
        set(f"{consumer_path}/@acl/end", make_ace("allow", "u", ["read", "write"]))

        address = self.Env.get_kafka_proxy_address()

        p = Producer(self._get_tls_producer_config(address, token))
        serializer = StringSerializer('utf_8')

        sent_messages = [
            (f"key_{i}", f"value_{i}") for i in range(3)
        ]
        for key, value in sent_messages:
            p.poll(0.0)
            p.produce(
                topic=queue_path,
                partition=0,
                key=serializer(key),
                value=serializer(value),
                on_delivery=_fail_on_error)

        p.flush()

        c = Consumer(self._get_tls_consumer_config(address, token, consumer_path))
        c.assign([TopicPartition(queue_path, 0)])

        messages = []
        none_message_count = 0
        error_count = 0
        while True:
            msg = c.poll(1.0)
            if msg is None:
                none_message_count += 1
                assert none_message_count <= 100, "Too much none messages"
                continue

            if msg.error():
                error_count += 1
                assert error_count <= 10, msg.error()
                continue

            messages.append(KafkaMessageHelper(msg).parse())
            if len(messages) >= 3:
                break

            c.commit(msg)

        c.close()
        assert messages == sent_messages

    @authors("panesher")
    def test_tls_producer_consumer(self):
        self._produce_and_consume()

    @authors("panesher")
    def test_certificate_update(self):
        proxy_cert, proxy_cert_key = self._get_proxy_cert_path()

        old_fingerprint = get_certificate_fingerprint(proxy_cert)
        print_debug("Old certificate fingerprint: {}", old_fingerprint)

        address = self.Env.get_kafka_proxy_address()

        def current_fingerprint():
            return get_certificate_fingerprint(cert_content=get_server_certificate(address))

        assert current_fingerprint() == old_fingerprint

        create_certificate(
            ca_cert=self.Env.yt_config.public_ca_cert,
            ca_cert_key=self.Env.yt_config.public_ca_cert_key,
            cert=proxy_cert,
            cert_key=proxy_cert_key,
            names=[self.Env.yt_config.fqdn, self.Env.yt_config.cluster_name],
        )

        new_fingerprint = get_certificate_fingerprint(proxy_cert)
        print_debug("New certificate fingerprint: {}", new_fingerprint)

        assert new_fingerprint != old_fingerprint

        wait(lambda: current_fingerprint() == new_fingerprint)

        self._produce_and_consume()
