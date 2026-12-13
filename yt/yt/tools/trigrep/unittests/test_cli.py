import subprocess

import pytest
import yatest.common


@pytest.fixture
def run_trigrep(tmp_path):
    binary = yatest.common.binary_path("yt/yt/tools/trigrep/bin/trigrep")
    (tmp_path / "first.log").write_text("skip\nmatch1\n")
    (tmp_path / "second.log").write_text("match2\nother\n")

    def run(*args):
        return subprocess.run([binary, *args], cwd=tmp_path, capture_output=True, text=True)

    return run


def test_search_single_file(run_trigrep):
    result = run_trigrep("match[0-9]", "first.log")
    assert result.returncode == 0, result.stderr
    assert result.stdout == "match1\n"


def test_search_multiple_files(run_trigrep):
    result = run_trigrep("-n", "match[0-9]", "first.log", "second.log")
    assert result.returncode == 0, result.stderr
    assert result.stdout == "first.log:2:match1\nsecond.log:1:match2\n"


def test_search_multiple_patterns(run_trigrep):
    result = run_trigrep("-e", "match1", "-e", "other", "first.log", "second.log")
    assert result.returncode == 0, result.stderr
    assert result.stdout == "first.log:match1\nsecond.log:other\n"


def test_search_continues_after_missing_file(run_trigrep):
    result = run_trigrep("match[0-9]", "first.log", "missing.log", "second.log")
    assert result.returncode == 2
    assert "missing.log" in result.stderr
    assert result.stdout == "first.log:match1\nsecond.log:match2\n"
