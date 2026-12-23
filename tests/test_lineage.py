from pathlib import Path

from lineage import DOCUMENT, manifest, render


def test_the_lineage_document_matches_the_code():
    assert DOCUMENT.read_text(encoding="utf-8") == render(manifest(Path("dbt")))
