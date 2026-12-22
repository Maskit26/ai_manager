from __future__ import annotations

from ai_seller_core.knowledge.chunking import split_knowledge_text


def test_token_bounded_unicode_chunks_keep_redacted_source_coordinates():
    from ai_seller_core.knowledge.chunking import canonical_document, prepare_chunks

    original = "token=sensitive-value private@example.test " + "Инструкция по работе. " * 1000
    location = {"format": "txt", "char_start": 0, "char_end": len(original)}
    safe, _ = canonical_document([{"text": original, "location": location}])
    spans = [{"start": 0, "end": len(original), "source": location}]
    chunks = prepare_chunks(original, spans, max_tokens=128)
    assert len(chunks) > 1
    assert chunks == prepare_chunks(original, spans, max_tokens=128)
    for chunk in chunks:
        meta = chunk["source_metadata"]
        assert chunk["content"] == safe[meta["text_start"] : meta["text_end"]]
        assert len(chunk["content"].encode()) + 32 <= 128
        assert meta["spans"][0]["char_start"] == 0
        assert "sensitive-value" not in chunk["content"]
        assert "private@example.test" not in chunk["content"]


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
