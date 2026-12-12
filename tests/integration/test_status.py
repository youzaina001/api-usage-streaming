from confluent_kafka import OFFSET_INVALID, Consumer, TopicPartition

from usage_stream.storage import Storage

from .conftest import Demo
from .helpers import (
    checked,
    consumer_conn,
    delete_before,
    replace_topic,
    state,
    watermarks,
)


def test_status_reports_lag_without_advancing_offsets(demo: Demo) -> None:
    checked(demo.cli("setup"))
    checked(demo.cli("publish-fixture"))
    probe = Consumer({
        "bootstrap.servers": demo.broker,
        "group.id": "usage",
        "enable.auto.commit": False,
    })
    partition = TopicPartition(demo.topic, 0)
    try:
        assert probe.committed([partition], timeout=10)[0].offset == OFFSET_INVALID

        assert checked(demo.cli("status")) == "Next offset 0, high watermark 6, lag 6"
        assert state(demo) == (0, 0, 0)
        assert watermarks(demo) == (0, 6)
        assert probe.committed([partition], timeout=10)[0].offset == OFFSET_INVALID

        checked(demo.cli("consume", "--until-high-watermark"))
        assert checked(demo.cli("status")) == "Next offset 6, high watermark 6, lag 0"
        assert state(demo) == (6, 6, 3)
        assert watermarks(demo) == (0, 6)
        assert probe.committed([partition], timeout=10)[0].offset == OFFSET_INVALID

        replace_topic(demo)
        assert "Source guard: topic identity changed" in checked(demo.cli("status"), code=3)
        assert state(demo) == (6, 6, 3)
        assert watermarks(demo) == (0, 0)
        assert probe.committed([partition], timeout=10)[0].offset == OFFSET_INVALID
    finally:
        probe.close()


def test_status_requires_a_checkpoint(demo: Demo) -> None:
    assert "checkpoint is missing, run setup first" in checked(demo.cli("status"), code=3)


def test_status_rejects_a_checkpoint_before_log_start(demo: Demo) -> None:
    checked(demo.cli("setup"))
    checked(demo.cli("publish-fixture"))
    assert delete_before(demo, 2) == 2
    assert "saved offset 0 is outside [2, 6]" in checked(demo.cli("status"), code=3)
    assert state(demo) == (0, 0, 0)


def test_recent_uses_only_committed_outcomes_from_the_checked_source(demo: Demo) -> None:
    checked(demo.cli("setup"))
    checked(demo.cli("publish-fixture"))
    assert checked(demo.cli("status", "--recent", "6")).splitlines() == [
        "Next offset 0, high watermark 6, lag 6",
        "No deliveries recorded.",
    ]
    checked(demo.cli("consume", "--until-high-watermark", "--batch-size", "2"))
    expected = [
        "Offset 0  accepted",
        "Offset 1  accepted",
        "Offset 2  duplicate",
        "Offset 3  conflict  changed_event",
        "Offset 4  invalid  invalid_tokens",
        "Offset 5  accepted",
    ]
    assert checked(demo.cli("status", "--recent", "100")).splitlines() == [
        "Next offset 6, high watermark 6, lag 0", *expected,
    ]
    checked(demo.cli("publish-fixture"))
    assert checked(demo.cli("status", "--recent", "2")).splitlines() == [
        "Next offset 6, high watermark 12, lag 6", *expected[-2:],
    ]
    assert state(demo) == (6, 6, 3)
    # A worker can commit between sampling the checkpoint and reading its history.
    with consumer_conn(demo) as conn:
        conn.autocommit = True
        storage = Storage(conn)
        sampled = storage.read_checkpoint("usage")
        assert sampled is not None
        checked(demo.cli("consume", "--until-high-watermark"))
        assert storage.recent_deliveries(sampled, 2) == [
            (4, "invalid", "invalid_tokens"), (5, "accepted", None),
        ]
    assert checked(demo.cli("status", "--recent", "1")).splitlines() == [
        "Next offset 12, high watermark 12, lag 0", "Offset 11  duplicate",
    ]
    assert state(demo) == (12, 12, 3)
    replace_topic(demo)
    refused = demo.cli("status", "--recent", "1")
    assert "Source guard: topic identity changed" in checked(refused, code=3)
    assert refused.stdout == ""
