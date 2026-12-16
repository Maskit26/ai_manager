from __future__ import annotations

from ai_seller_core.persistence.knowledge_chunking import split_knowledge_text


def test_chunking_prefers_paragraph_boundaries_and_retains_overlap() -> None:
    first_paragraph = "a" * 3_500
    second_paragraph = "b" * 3_500

    chunks = split_knowledge_text(f"{first_paragraph}\n\n{second_paragraph}")

    assert chunks[0] == first_paragraph
    assert chunks[1].startswith("a" * 400)
    assert all(len(chunk) <= 4_000 for chunk in chunks)
    assert "".join(chunks).count("a") >= len(first_paragraph)
    assert "".join(chunks).count("b") >= len(second_paragraph)


def test_chunking_ignores_empty_text_and_trims_single_chunk() -> None:
    assert split_knowledge_text(" \n\t ") == []
    assert split_knowledge_text("  source text  ") == ["source text"]
