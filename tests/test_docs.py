from pathlib import Path


def test_recovery_timing_describes_only_recorded_spans() -> None:
    page = Path(__file__).resolve().parents[1] / "docs" / "performance.md"
    text = " ".join(page.read_text(encoding="utf-8").split())

    assert "wall time for the whole run" not in text
    for phrase in (
        "two recorded spans", "first commit marker", "restarted CLI run",
        "pause at the marker", "SIGKILL", "reap the first process", "state check between runs",
        "one uninterrupted CLI run", "The suite does not isolate restart latency.",
    ):
        assert phrase in text
