import pytest

from habitat_generator.partitioning import habitat_number, habitat_partition


def test_six_habitats_get_six_distinct_partitions():
    partitions = [habitat_partition(f"habitat_0{n}", 24) for n in range(1, 7)]
    assert partitions == [0, 1, 2, 3, 4, 5]


def test_wraps_evenly_beyond_partition_count():
    assert habitat_partition("habitat_25", 24) == 0
    assert habitat_partition("habitat_48", 24) == 23
    counts = [0] * 24
    for n in range(1, 51):
        counts[habitat_partition(f"habitat_{n:02d}", 24)] += 1
    assert max(counts) - min(counts) <= 1


def test_supports_numbers_above_99():
    assert habitat_number("habitat_101") == 101


@pytest.mark.parametrize("habitat_id", ["station_1", "habitat_", "habitat_00", "habitat_-3"])
def test_rejects_ids_without_a_positive_number(habitat_id):
    with pytest.raises(ValueError):
        habitat_number(habitat_id)


def test_rejects_zero_partitions():
    with pytest.raises(ValueError):
        habitat_partition("habitat_01", 0)
