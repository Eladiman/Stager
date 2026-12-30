"""The settings shared by the pod's Kafka clients: nodes, login, message size."""
import pytest

from stager.messaging import KafkaConnection

NODES = ["kafka-1:9092", "kafka-2:9092", "kafka-3:9092"]
LOGIN = {"security_protocol": "SASL_PLAINTEXT", "sasl_mechanism": "SCRAM-SHA-256",
         "username": "stager", "password": "test-password"}


def test_login_and_all_nodes_reach_the_client():
    assert KafkaConnection(NODES, **LOGIN).client_config() == {
        "bootstrap.servers": "kafka-1:9092,kafka-2:9092,kafka-3:9092",
        "security.protocol": "SASL_PLAINTEXT",
        "sasl.mechanism": "SCRAM-SHA-256",
        "sasl.username": "stager",
        "sasl.password": "test-password",
        "message.max.bytes": 1_000_000,
    }


def test_without_a_login_no_sasl_setting_is_sent():
    assert not [name for name in KafkaConnection(NODES).client_config() if name.startswith("sasl")]


@pytest.mark.parametrize("missing", ["sasl_mechanism", "username", "password"])
def test_incomplete_login_is_rejected_without_showing_the_password(missing):
    with pytest.raises(ValueError, match="SASL_PLAINTEXT needs") as error:
        KafkaConnection(NODES, **{**LOGIN, missing: ""})
    assert "test-password" not in str(error.value)


def test_a_login_that_would_not_be_used_is_rejected():
    with pytest.raises(ValueError, match="PLAINTEXT has no login"):
        KafkaConnection(NODES, username="stager", password="test-password")


def test_password_is_not_printed():
    assert "test-password" not in repr(KafkaConnection(NODES, **LOGIN))
