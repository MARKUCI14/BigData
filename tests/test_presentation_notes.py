"""The presentation notes: required sections, a five-minute plan that adds up, and links that resolve."""

from __future__ import annotations

import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
NOTES = ROOT / "docs" / "presentation-notes.md"
LINK = re.compile(r"!?\[[^\]]*\]\(([^)\s]+)\)")


@pytest.fixture(scope="module")
def text() -> str:
    return NOTES.read_text(encoding="utf-8")


def _slug(heading: str) -> str:
    """GitHub's anchor for a heading: lower case, punctuation removed, spaces turned into hyphens."""
    return re.sub(r"\s", "-", re.sub(r"[^\w\s-]", "", heading.strip().lower()))


def _anchors(path: Path) -> set[str]:
    in_fence = False
    anchors = set()
    for line in path.read_text(encoding="utf-8").splitlines():
        if line.lstrip().startswith("```"):
            in_fence = not in_fence
        elif not in_fence and (match := re.match(r"#{1,6}\s+(.*)", line)):
            anchors.add(_slug(match.group(1)))
    return anchors


def _seconds(clock: str) -> int:
    minutes, seconds = clock.split(":")
    return int(minutes) * 60 + int(seconds)


@pytest.mark.parametrize("heading", [
    "## Five-minute plan", "## Talking points by architecture layer", "## Live demo", "## Anticipated questions",
    "## Team and responsibilities", "## Screenshots for fallback slides",
])
def test_the_required_sections_are_present(text, heading):
    assert re.search(rf"^{re.escape(heading)}$", text, re.M)


@pytest.mark.parametrize("question", [
    "### Why a Lambda architecture?", "### How do you handle data quality issues?",
    "### What do the correlation results actually mean?", "### How would this scale with more data?",
])
def test_the_four_required_questions_are_answered(text, question):
    section = text.split(question, 1)[1].split("\n### ", 1)[0]

    assert len(section.split()) > 80


def test_the_five_minute_plan_is_contiguous_and_ends_at_five_minutes(text):
    plan = text.split("## Five-minute plan", 1)[1].split("\n## ", 1)[0]
    ranges = re.findall(r"^\| (\d+:\d\d)–(\d+:\d\d) \|", plan, re.M)

    assert len(ranges) >= 6
    assert _seconds(ranges[0][0]) == 0
    for (_, end), (start, _) in zip(ranges, ranges[1:]):
        assert end == start
    assert _seconds(ranges[-1][1]) == 300
    assert all(_seconds(start) < _seconds(end) for start, end in ranges)


def test_the_demo_covers_the_five_required_steps_in_order(text):
    steps = text.split("### Steps", 1)[1].split("### Repeating the demo", 1)[0]
    required = ["docker compose ps", "localhost:8080", "Historical Analysis", "Temperature Analysis",
                "Correlation Analysis", "Real-Time Monitoring", "observation_producer.py --mode replay"]

    positions = [steps.index(item) for item in required]

    assert positions == sorted(positions)
    # The real-time page is shown before the producer starts (inactive) and again after it (filling up).
    assert steps.rindex("Real-Time Monitoring") > steps.index("observation_producer.py")


def test_the_team_table_lists_every_member_of_the_proposal(text):
    team = text.split("## Team and responsibilities", 1)[1]

    for member in ("Alixandrescu Elena-Adina", "Faur Ucu-Mihai", "Gergely Kinga",
                   "Portik Márk-Krisztián", "Zoltáni Szabolcs"):
        assert member in team
    assert "draft" in team.lower()


def test_every_link_image_and_anchor_resolves(text):
    problems = []
    for target in LINK.findall(text):
        if target.startswith("http"):
            continue
        path, _, anchor = target.partition("#")
        destination = (NOTES.parent / path).resolve() if path else NOTES
        if not destination.exists():
            problems.append(f"missing file: {target}")
        elif anchor and destination.suffix == ".md" and anchor not in _anchors(destination):
            problems.append(f"missing anchor: {target}")

    assert problems == []


def test_the_runbook_links_to_existing_sections_of_the_notes():
    runbook = (ROOT / "docs" / "runbook.md").read_text(encoding="utf-8")
    anchors = _anchors(NOTES)

    targets = re.findall(r"presentation-notes\.md#([\w-]+)", runbook)

    assert targets
    assert set(targets) <= anchors
