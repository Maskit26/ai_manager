"""Library-backed readers in a disposable process with memory and wall-time limits."""

import asyncio
import codecs
import ctypes
import hashlib
import json
import logging
import multiprocessing
import os
import zipfile
from pathlib import Path

MAX_BYTES = 50_000_000
MAX_TEXT = 500_000
MAX_PAGES = 500
MAX_UNPACKED = 10_000_000
MAX_RESULT = 8_000_000
_JOB_HANDLE = None


class ExtractionError(Exception):
    def __init__(self, code):
        super().__init__(code)
        self.code = code


def _memory_limit(memory_bytes):
    """Apply an OS commit/address-space cap before importing parsing libraries."""
    global _JOB_HANDLE
    if os.name != "nt":
        import resource

        resource.setrlimit(resource.RLIMIT_AS, (memory_bytes, memory_bytes))
        return
    from ctypes import wintypes

    class Basic(ctypes.Structure):
        _fields_ = [
            ("process_time", ctypes.c_longlong),
            ("job_time", ctypes.c_longlong),
            ("flags", wintypes.DWORD),
            ("min_ws", ctypes.c_size_t),
            ("max_ws", ctypes.c_size_t),
            ("active", wintypes.DWORD),
            ("affinity", ctypes.c_size_t),
            ("priority", wintypes.DWORD),
            ("scheduling", wintypes.DWORD),
        ]

    class IO(ctypes.Structure):
        _fields_ = [
            (name, ctypes.c_ulonglong)
            for name in (
                "read_ops",
                "write_ops",
                "other_ops",
                "read_bytes",
                "write_bytes",
                "other_bytes",
            )
        ]

    class Extended(ctypes.Structure):
        _fields_ = [
            ("basic", Basic),
            ("io", IO),
            ("process_memory", ctypes.c_size_t),
            ("job_memory", ctypes.c_size_t),
            ("peak_process", ctypes.c_size_t),
            ("peak_job", ctypes.c_size_t),
        ]

    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel.CreateJobObjectW.argtypes = [ctypes.c_void_p, wintypes.LPCWSTR]
    kernel.CreateJobObjectW.restype = wintypes.HANDLE
    kernel.SetInformationJobObject.argtypes = [
        wintypes.HANDLE,
        ctypes.c_int,
        ctypes.c_void_p,
        wintypes.DWORD,
    ]
    kernel.AssignProcessToJobObject.argtypes = [wintypes.HANDLE, wintypes.HANDLE]
    kernel.CloseHandle.argtypes = [wintypes.HANDLE]
    kernel.GetCurrentProcess.restype = wintypes.HANDLE
    handle = kernel.CreateJobObjectW(None, None)
    info = Extended()
    info.basic.flags = 0x100 | 0x2000  # PROCESS_MEMORY | KILL_ON_JOB_CLOSE
    info.process_memory = memory_bytes
    if not handle or not kernel.SetInformationJobObject(
        handle, 9, ctypes.byref(info), ctypes.sizeof(info)
    ):
        raise ExtractionError("knowledge_document_resource_limit_unavailable")
    if not kernel.AssignProcessToJobObject(handle, kernel.GetCurrentProcess()):
        kernel.CloseHandle(handle)
        raise ExtractionError("knowledge_document_resource_limit_unavailable")
    _JOB_HANDLE = handle


def _extract(path, format, checksum):
    path = Path(path)
    if path.stat().st_size > MAX_BYTES:
        raise ExtractionError("knowledge_document_limit_exceeded")
    digest = hashlib.sha256()
    with path.open("rb") as file:
        while chunk := file.read(256 * 1024):
            digest.update(chunk)
    if digest.hexdigest() != checksum:
        raise ExtractionError("knowledge_document_checksum_mismatch")
    segments, total = [], 0

    def add(text, location):
        nonlocal total
        total += len(text)
        if total > MAX_TEXT:
            raise ExtractionError("knowledge_document_limit_exceeded")
        if text.strip():
            segments.append({"text": text, "location": location})
        if len(segments) > 20_000:
            raise ExtractionError("knowledge_document_resource_limit")

    if format == "txt":
        decoder = codecs.getincrementaldecoder("utf-8-sig")()
        pieces, size = [], 0
        try:
            with path.open("rb") as file:
                while chunk := file.read(8192):
                    value = decoder.decode(chunk)
                    if any(ord(c) < 32 and c not in "\r\n\t\f" for c in value):
                        raise ExtractionError("knowledge_document_format_unsupported")
                    size += len(value)
                    if size > MAX_TEXT:
                        raise ExtractionError("knowledge_document_limit_exceeded")
                    pieces.append(value)
                pieces.append(decoder.decode(b"", final=True))
                whole = "".join(pieces)
                add(whole, {"format": "txt", "char_start": 0, "char_end": len(whole)})
        except UnicodeDecodeError as exc:
            raise ExtractionError("knowledge_document_encoding_unsupported") from exc
    elif format == "pdf":
        from pypdf import PdfReader
        from pypdf.errors import PdfReadError, PdfStreamError

        try:
            reader = PdfReader(path, strict=True)
            if reader.is_encrypted:
                raise ExtractionError("knowledge_document_protected")
            if len(reader.pages) > MAX_PAGES:
                raise ExtractionError("knowledge_document_limit_exceeded")
            for index, page in enumerate(reader.pages, 1):
                add(page.extract_text() or "", {"format": "pdf", "page": index})
        except (PdfReadError, PdfStreamError, ValueError, KeyError, TypeError) as exc:
            raise ExtractionError("knowledge_document_corrupt") from exc
        if not segments:
            raise ExtractionError("knowledge_document_pdf_no_text")
    elif format == "docx":
        from docx import Document
        from docx.oxml.exceptions import InvalidXmlError
        from docx.table import Table
        from docx.text.paragraph import Paragraph
        from lxml.etree import XMLSyntaxError

        with path.open("rb") as file:
            magic = file.read(8)
        if magic.startswith(b"\xd0\xcf\x11\xe0"):
            raise ExtractionError("knowledge_document_protected")
        try:
            with zipfile.ZipFile(path) as archive:
                infos = archive.infolist()
                if len(infos) > 10000:
                    raise ExtractionError("knowledge_document_limit_exceeded")
                unpacked = 0
                for info in infos:
                    if info.flag_bits & 1:
                        raise ExtractionError("knowledge_document_protected")
                    if info.file_size + unpacked > MAX_UNPACKED:
                        raise ExtractionError("knowledge_document_limit_exceeded")
                    with archive.open(info) as entry:
                        while block := entry.read(65536):
                            unpacked += len(block)
                            if unpacked > MAX_UNPACKED:
                                raise ExtractionError("knowledge_document_limit_exceeded")
            document = Document(path)
            section, paragraph = "", 0

            def blocks(container, depth=0, prefix=""):
                nonlocal section, paragraph
                if depth > 16:
                    raise ExtractionError("knowledge_document_resource_limit")
                for block_index, block in enumerate(container.iter_inner_content(), 1):
                    coordinate = f"{prefix}{block_index}"
                    if isinstance(block, Paragraph):
                        paragraph += 1
                        if block.style and block.style.name.startswith("Heading"):
                            section = block.text[:500]
                        add(
                            block.text,
                            {
                                "format": "docx",
                                "paragraph": paragraph,
                                "block": coordinate,
                                "section": section,
                            },
                        )
                    elif isinstance(block, Table):
                        for row_index, row in enumerate(block.rows, 1):
                            seen = set()
                            for col_index, cell in enumerate(row.cells, 1):
                                if cell._tc in seen:
                                    continue
                                seen.add(cell._tc)
                                blocks(cell, depth + 1, f"{coordinate}/r{row_index}c{col_index}/")

            blocks(document)
        except (zipfile.BadZipFile, KeyError, ValueError, InvalidXmlError, XMLSyntaxError) as exc:
            raise ExtractionError("knowledge_document_corrupt") from exc
    else:
        raise ExtractionError("knowledge_document_format_unsupported")
    if not segments:
        raise ExtractionError("knowledge_document_empty")
    return segments


def _child(connection, path, format, checksum, memory_bytes, max_tokens):
    logging.disable(logging.CRITICAL)
    try:
        _memory_limit(memory_bytes)
        from ai_seller_core.knowledge.chunking import canonical_document, prepare_chunks

        content, spans = canonical_document(_extract(path, format, checksum))
        if len(content) > MAX_TEXT:
            raise ExtractionError("knowledge_document_limit_exceeded")
        result = {
            "content": content,
            "spans": spans,
            "chunks": prepare_chunks(content, spans, max_tokens=max_tokens),
        }
        encoded = json.dumps(result, ensure_ascii=False).encode("utf-8")
        if len(encoded) > MAX_RESULT:
            raise ExtractionError("knowledge_document_resource_limit")
    except MemoryError:
        encoded = b'{"error":"knowledge_document_resource_limit"}'
    except ExtractionError as exc:
        encoded = json.dumps({"error": exc.code}).encode()
    except ValueError:
        encoded = b'{"error":"knowledge_document_token_limit_invalid"}'
    except OSError:
        encoded = b'{"error":"knowledge_document_original_unavailable"}'
    except NotImplementedError:
        encoded = b'{"error":"knowledge_document_format_unsupported"}'
    except Exception:
        encoded = b'{"error":"knowledge_document_corrupt"}'
    try:
        connection.send_bytes(encoded)
    finally:
        connection.close()


async def extract_document(
    path, format, checksum, *, timeout=300, memory_bytes=512 * 1024**2, max_tokens=4000
):
    """A timeout/cancellation always terminates and reaps the parsing process."""
    context = multiprocessing.get_context("spawn")
    receive, send = context.Pipe(duplex=False)
    process = context.Process(
        target=_child, args=(send, str(path), format, checksum, memory_bytes, max_tokens)
    )
    try:
        process.start()
    except BaseException:
        send.close()
        receive.close()
        process.close()
        raise
    send.close()
    try:
        async with asyncio.timeout(timeout):
            while not receive.poll():
                if not process.is_alive():
                    raise ExtractionError("knowledge_document_resource_limit")
                await asyncio.sleep(0.02)
            data = await asyncio.to_thread(receive.recv_bytes, MAX_RESULT)
            result = json.loads(data)
            if "error" in result:
                raise ExtractionError(result["error"])
            return result
    except TimeoutError as exc:
        raise ExtractionError("knowledge_document_timeout") from exc
    except (EOFError, OSError) as exc:
        raise ExtractionError("knowledge_document_resource_limit") from exc
    finally:
        if process.is_alive():
            process.terminate()
        await asyncio.to_thread(process.join, 2)
        if process.is_alive():
            process.kill()
            await asyncio.to_thread(process.join)
        receive.close()
        process.close()
