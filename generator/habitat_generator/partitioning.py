"""Habitat → Kafka partition rule shared by every habitat producer.

Rule: partition = (habitat_number - 1) % partition_count
    habitat_01 -> 0, habitat_02 -> 1, ... ; beyond the partition count it wraps evenly.

Every production producer must apply exactly this formula, or a habitat's messages would be split
across partitions and lose their order. Raising the topic's partition count moves habitats numbered
above the old count to new partitions, so change it only while producers are paused.
"""
from __future__ import annotations

import re
from enum import StrEnum

HABITAT_NUMBER_PATTERN = re.compile(r"^habitat_(\d+)$")


class Partitioning(StrEnum):
    """Allowed values of PARTITIONING."""

    HABITAT_NUMBER = "habitat_number"  # the rule above: exact, even spread
    KEY_HASH = "key_hash"  # Kafka's default murmur2 hash of the key


def habitat_number(habitat_id: str) -> int:
    match = HABITAT_NUMBER_PATTERN.match(habitat_id)
    if match is None or int(match[1]) < 1:
        raise ValueError(f"Habitat id must look like habitat_05, got {habitat_id!r}")
    return int(match[1])


def habitat_partition(habitat_id: str, partition_count: int) -> int:
    if partition_count < 1:
        raise ValueError(f"partition_count must be at least 1, got {partition_count}")
    return (habitat_number(habitat_id) - 1) % partition_count
