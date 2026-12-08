"""What a call reports of the memory and disk it used, so that a change meant to use less can be checked on a project."""

import resource
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest
from cq import measure, runner


def test_peak_memory_is_what_the_process_has_used_at_most_in_megabytes(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(sys, "platform", "linux")
    monkeypatch.setattr(resource, "getrusage", lambda _who: SimpleNamespace(ru_maxrss=2048 * 1024))  # kilobytes

    assert measure.peak_memory_mb() == 2048.0

    monkeypatch.setattr(resource, "getrusage", lambda _who: SimpleNamespace(ru_maxrss=1024 * measure.MB))
    monkeypatch.setattr(sys, "platform", "darwin")  # where the same number is bytes
    assert measure.peak_memory_mb() == 1024.0


def test_peak_memory_of_this_process_is_a_real_number() -> None:
    assert measure.peak_memory_mb() > 1


@pytest.mark.parametrize(
    ("contents", "expected"),
    [
        (["268435456\n"], 256.0),
        (["max\n"], None),  # no limit is set
        (["9223372036854771712\n"], None),  # what an unlimited cgroup v1 says
        (["not a number"], None),
        ([None], None),  # the file is not there
    ],
)
def test_the_memory_limit_is_read_from_the_container_and_missing_when_there_is_none(
    tmp_path: Path, contents: list[str | None], expected: float | None
) -> None:
    files = []
    for number, text in enumerate(contents):
        path = tmp_path / f"limit{number}"
        if text is not None:
            path.write_text(text)
        files.append(str(path))

    assert measure.memory_limit_mb(files) == expected


def test_the_first_limit_file_that_can_be_read_wins(tmp_path: Path) -> None:
    (tmp_path / "second").write_text("1048576")

    assert measure.memory_limit_mb([str(tmp_path / "missing"), str(tmp_path / "second")]) == 1.0


def test_the_disk_a_folder_is_on_has_a_size_and_free_space(tmp_path: Path) -> None:
    disk = measure.disk_mb(str(tmp_path))

    assert disk["totalMb"] > 0
    assert 0 < disk["freeMb"] <= disk["totalMb"]


def test_a_folder_is_as_big_as_its_files(tmp_path: Path) -> None:
    (tmp_path / "a").write_bytes(b"x" * 1000)
    (tmp_path / "b").write_bytes(b"y" * 234)
    (tmp_path / "sub").mkdir()

    assert measure.folder_bytes(str(tmp_path)) == 1234


def test_every_call_says_how_much_memory_it_used() -> None:
    timing = runner._timing(count=1.0)  # type: ignore[attr-defined]

    assert timing["resources"]["peakMemoryMb"] > 1
    assert "memoryLimitMb" in timing["resources"]
