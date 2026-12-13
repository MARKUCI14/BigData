"""The architecture diagrams: the README copy matches the canonical page and every required component is drawn.

The canonical diagrams live in ``docs/architecture-diagram.md``; the README embeds the same two. These tests read
the Mermaid source as text, so they need neither Spark nor a browser.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
CANONICAL = ROOT / "docs" / "architecture-diagram.md"
README = ROOT / "README.md"
MERMAID_BLOCK = re.compile(r"```mermaid\n(.*?)```", re.S)
NODE = re.compile(r'^\s+([A-Za-z0-9_]+)(?:\[\(|\[|\{)"(.*?)"(?:\)\]|\]|\})\s*$', re.M)


def _blocks(path: Path) -> list[str]:
    return [block.strip() for block in MERMAID_BLOCK.findall(path.read_text(encoding="utf-8"))]


@pytest.fixture(scope="module")
def end_to_end() -> str:
    return _blocks(CANONICAL)[0]


@pytest.fixture(scope="module")
def streaming() -> str:
    return _blocks(CANONICAL)[1]


def _labels(diagram: str) -> dict[str, str]:
    """Node id -> label text (with the line breaks as spaces) for every quoted node definition."""
    return {node: label.replace("<br/>", " ") for node, label in NODE.findall(diagram)}


def test_the_readme_embeds_the_canonical_end_to_end_and_streaming_diagrams(end_to_end, streaming):
    readme = _blocks(README)

    assert len(readme) >= 2
    assert readme[0] == end_to_end, "the README end-to-end diagram differs from docs/architecture-diagram.md"
    assert readme[1] == streaming, "the README streaming diagram differs from docs/architecture-diagram.md"


def test_the_readme_introduces_the_diagrams_before_the_streaming_one():
    text = README.read_text(encoding="utf-8")

    assert text.index("## Architecture") < text.index("### Streaming flow")
    assert "(docs/architecture-diagram.md)" in text


@pytest.mark.parametrize("required", [
    "iNaturalist", "Copernicus", "Streaming simulator",
    "ingest_observations.py", "ingest_temperatures.py", "observation_producer.py",
    "Apache Kafka", "BRONZE", "SILVER", "GOLD",
    "SPARK BATCH", "SPARK STREAMING",
    "observations", "monthly_", "correlations", "realtime_",
    "Streamlit",
])
def test_the_end_to_end_diagram_draws_every_required_component(end_to_end, required):
    assert required in end_to_end


def test_every_component_names_its_technology(end_to_end):
    labels = _labels(end_to_end)
    collections = {"C_OBS", "C_MON", "C_COR", "C_RT"}  # their technology is in the "MongoDB 7.0" box around them
    legend = {name for name in labels if re.fullmatch(r"K\d+", name)}
    technologies = ("CSV", "Python", "PySpark", "Parquet", "Apache Kafka", "SPARK", "Streamlit", "MongoDB")

    unlabeled = {name: text for name, text in labels.items()
                 if name not in collections | legend and not any(word in text for word in technologies)}
    checked = set(labels) - collections - legend

    assert len(checked) >= 12
    assert unlabeled == {}
    assert "MongoDB 7.0" in end_to_end


def test_the_dashboard_reads_only_mongodb(end_to_end, streaming):
    # The dashboard has no Parquet reader; Gold data reaches it through the batch loader and MongoDB.
    for diagram in (end_to_end, streaming):
        assert not re.search(r"\b(?:BRONZE|SILVER|GOLD|DEAD)\b[^\n]*-->[^\n]*\bDASH\b", diagram)
    for source in ("C_OBS", "C_MON", "C_COR", "C_RT"):
        assert re.search(rf"\b{source}\b[^\n]*-->\s*DASH\b", end_to_end), source


def test_the_end_to_end_diagram_keeps_the_batch_and_the_stream_paths_apart_until_mongodb(end_to_end):
    assert re.search(r"BRONZE --> SB1 --> SILVER --> SB2 --> GOLD", end_to_end)
    assert re.search(r"SIM -- \"events\" --> PROD", end_to_end)
    assert re.search(r"PROD -- [^\n]*--> KAFKA", end_to_end)
    assert re.search(r"KAFKA -- [^\n]*--> SS", end_to_end)
    for collection in ("C_OBS", "C_MON", "C_COR"):
        assert re.search(rf"LOADER -- [^\n]*--> {collection}\b", end_to_end)
    assert re.search(r"SS -- [^\n]*--> C_OBS\b", end_to_end)
    assert re.search(r"SS -- [^\n]*--> C_RT\b", end_to_end)


def test_the_streaming_diagram_shows_producer_kafka_spark_mongodb_and_streamlit_in_order(streaming):
    chain = [r"SOURCE -- [^\n]*--> PRODUCER", r"PRODUCER -- [^\n]*--> TOPIC", r"TOPIC -- [^\n]*--> SPARK",
             r"VALID -- \"yes\" --> UPSERT --> MONGO_OBS", r"VALID -- \"yes\" --> AGG --> MONGO_RT",
             r"MONGO_OBS --> DASH", r"MONGO_RT --> DASH"]

    positions = [re.search(pattern, streaming) for pattern in chain]

    assert all(positions), [pattern for pattern, hit in zip(chain, positions) if not hit]
    assert [hit.start() for hit in positions[:4]] == sorted(hit.start() for hit in positions[:4])
    assert "DEAD" in streaming and "Dead-letter" in streaming  # rejected events have a destination


def test_the_streaming_diagram_does_not_claim_a_weather_stream(end_to_end, streaming):
    for diagram in (end_to_end, streaming):
        assert "weather" not in diagram.lower()


def test_every_diagram_on_the_canonical_page_is_valid_mermaid_flowchart_text():
    blocks = _blocks(CANONICAL)

    assert len(blocks) == 5
    assert all(block.startswith("flowchart ") for block in blocks)
    for block in blocks:
        assert block.count("subgraph ") == len(re.findall(r"^\s*end\s*$", block, re.M))
