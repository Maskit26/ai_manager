from __future__ import annotations

import hashlib
from bisect import bisect_right

from ai_seller_core.persistence.safe_json import redact_sensitive_data

KNOWLEDGE_CHUNK_CHARS = 4_000
KNOWLEDGE_CHUNK_OVERLAP_CHARS = 400


def split_knowledge_text(
    content: str, *, max_chars=KNOWLEDGE_CHUNK_CHARS, max_tokens=None
) -> list[str]:
    return [
        chunk
        for _, _, chunk in split_with_offsets(content, max_chars=max_chars, max_tokens=max_tokens)
    ]


def split_with_offsets(content, *, max_chars=KNOWLEDGE_CHUNK_CHARS, max_tokens=None):
    text = content
    if not text:
        return []
    if max_chars < 1 or (max_tokens is not None and max_tokens <= 32):
        raise ValueError("Invalid knowledge chunk budget")
    chunks = []
    start = 0
    while start < len(text):
        end = min(start + max_chars, len(text))
        if max_tokens is not None:
            # UTF-8 bytes conservatively bound ordinary byte/subword tokenizer input;
            # reserve 32 tokens for model framing. No remote tokenizer/probe call.
            low, high = start, end
            while low < high:
                mid = (low + high + 1) // 2
                if len(text[start:mid].encode("utf-8")) + 32 <= max_tokens:
                    low = mid
                else:
                    high = mid - 1
            end = low
            if end == start:
                raise ValueError("Knowledge token budget cannot fit a character")
        if end < len(text):
            boundary = text.rfind("\n\n", start + (end - start) // 2, end)
            if boundary <= start:
                boundary = text.rfind(" ", start + (end - start) // 2, end)
            if boundary > start:
                end = boundary

        left = start + len(text[start:end]) - len(text[start:end].lstrip())
        right = end - len(text[start:end]) + len(text[start:end].rstrip())
        chunk = text[left:right]
        if chunk:
            chunks.append((left, right, chunk))
        if end == len(text):
            break
        overlap = min(KNOWLEDGE_CHUNK_OVERLAP_CHARS, max_chars // 10, (end - start) // 2)
        start = max(start + 1, end - overlap)
    return chunks


def canonical_document(segments):
    texts, spans, offset = [], [], 0
    for segment in segments:
        text = redact_sensitive_data(segment["text"], mask_personal_data=True)
        if not text.strip():
            continue
        if texts:
            offset += 2
        spans.append(
            {
                "start": offset,
                "end": offset + len(text),
                "source": redact_sensitive_data(segment["location"], mask_personal_data=True),
            }
        )
        texts.append(text)
        offset += len(text)
    return "\n\n".join(texts), spans


def prepare_chunks(content, spans=(), *, max_tokens=4000):
    if spans:
        safe, spans = canonical_document(
            [
                {"text": content[span["start"] : span["end"]], "location": span["source"]}
                for span in spans
            ]
        )
    else:
        safe = redact_sensitive_data(content, mask_personal_data=True)
    chunks = []
    ends = [span["end"] for span in spans]
    for start, end, text in split_with_offsets(safe, max_tokens=max_tokens):
        sources = []
        for span_index in range(bisect_right(ends, start), len(spans)):
            span = spans[span_index]
            if span["start"] >= end:
                break
            if span["start"] < end and span["end"] > start:
                sources.append(
                    {
                        **span["source"],
                        "span_start": max(0, start - span["start"]),
                        "span_end": min(span["end"], end) - span["start"],
                    }
                )
        chunks.append(
            {
                "content": text,
                "content_hash": hashlib.sha256(text.encode()).hexdigest(),
                "source_metadata": {
                    "spans": sources,
                    "text_start": start,
                    "text_end": end,
                    "splitter_version": 1,
                },
            }
        )
    return chunks
