from __future__ import annotations

KNOWLEDGE_CHUNK_CHARS = 4_000
KNOWLEDGE_CHUNK_OVERLAP_CHARS = 400


def split_knowledge_text(content: str) -> list[str]:
    text = content.strip()
    if not text:
        return []

    chunks: list[str] = []
    start = 0
    while start < len(text):
        end = min(start + KNOWLEDGE_CHUNK_CHARS, len(text))
        if end < len(text):
            boundary = text.rfind("\n\n", start + KNOWLEDGE_CHUNK_CHARS // 2, end)
            if boundary <= start:
                boundary = text.rfind(" ", start + KNOWLEDGE_CHUNK_CHARS // 2, end)
            if boundary > start:
                end = boundary

        chunk = text[start:end].strip()
        if chunk:
            chunks.append(chunk)
        if end == len(text):
            break
        start = max(start + 1, end - KNOWLEDGE_CHUNK_OVERLAP_CHARS)
    return chunks
