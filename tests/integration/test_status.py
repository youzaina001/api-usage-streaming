from confluent_kafka import OFFSET_INVALID, Consumer, TopicPartition

from .conftest import Demo
from .helpers import checked, delete_before, replace_topic, state, watermarks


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
