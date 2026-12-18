"""Private, bounded filesystem storage and non-executing previews."""

import asyncio
import csv
import hashlib
import os
import re
import shutil
import time
import zipfile
from datetime import datetime
from pathlib import Path, PurePosixPath
from uuid import UUID, uuid4

from openpyxl import load_workbook

from ai_seller_core.catalog.xml_limits import guard_worksheet
from ai_seller_core.persistence.safe_json import redact_sensitive_data

BLOCK = 256 * 1024
KEY = re.compile(r"[0-9a-f]{32}/[0-9a-f]{32}/(?:part-[1-9][0-9]*|assembled)")
PREFIX = re.compile(r"[0-9a-f]{32}/[0-9a-f]{32}")


class UploadStorageError(Exception):
    def __init__(self, code: str):
        super().__init__(code)
        self.code = code


def safe_cell(value):
    if value is None:
        return ""
    return redact_sensitive_data(str(value)[:200], mask_personal_data=True)


async def disk_io(function, *args):
    # Finish an in-flight write before closing/removing its file on cancellation.
    task = asyncio.create_task(asyncio.to_thread(function, *args))
    try:
        return await asyncio.shield(task)
    except asyncio.CancelledError:
        await task
        raise


class BoundedLines:
    def __init__(self, source):
        self.source = source
        self.record_chars = 0

    def __iter__(self):
        return self

    def __next__(self):
        line = self.source.readline(65537)
        if not line:
            raise StopIteration
        self.record_chars += len(line)
        if len(line) > 65536 or self.record_chars > 1024**2:
            raise UploadStorageError("csv_row_limit")
        return line


class LocalCatalogStorage:
    def __init__(self, root: Path):
        self.root = root.absolute()
        self.root.mkdir(parents=True, exist_ok=True, mode=0o700)
        if self.root.is_symlink():
            raise UploadStorageError("unsafe_storage_root")
        self.root = self.root.resolve()

    def path(self, key: str) -> Path:
        if not KEY.fullmatch(key):
            raise UploadStorageError("invalid_storage_key")
        path = self.root.joinpath(*key.split("/"))
        for candidate in (path.parent.parent, path.parent, path):
            if candidate.is_symlink():
                raise UploadStorageError("unsafe_storage_path")
        if not path.resolve().is_relative_to(self.root):
            raise UploadStorageError("unsafe_storage_path")
        return path

    def _temporary(self, key):
        path = self.path(key)
        path.parent.parent.mkdir(exist_ok=True, mode=0o700)
        path.parent.mkdir(exist_ok=True, mode=0o700)
        temporary = path.with_name(f".tmp-{uuid4().hex}")
        fd = os.open(temporary, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        return path, temporary, os.fdopen(fd, "wb")

    async def receive(self, chunks, *, key: str, expected_size: int, sha256: str):
        path, temporary, target = self._temporary(key)
        digest, size = hashlib.sha256(), 0
        try:
            async for chunk in chunks:
                size += len(chunk)
                if size > expected_size:
                    raise UploadStorageError("part_too_large")
                digest.update(chunk)
                # The ASGI server may supply one large chunk; do not make a second full copy.
                view = memoryview(chunk)
                for offset in range(0, len(view), BLOCK):
                    await disk_io(target.write, view[offset : offset + BLOCK])
            if size != expected_size:
                raise UploadStorageError("part_size_mismatch")
            if digest.hexdigest() != sha256:
                raise UploadStorageError("part_checksum_mismatch")
            await disk_io(target.flush)
            await disk_io(os.fsync, target.fileno())
            target.close()
            os.replace(temporary, path)
        finally:
            target.close()
            temporary.unlink(missing_ok=True)

    async def validate(self, chunks, *, expected_size: int, sha256: str):
        digest, size = hashlib.sha256(), 0
        async for chunk in chunks:
            size += len(chunk)
            if size > expected_size:
                raise UploadStorageError("part_too_large")
            digest.update(chunk)
        if size != expected_size:
            raise UploadStorageError("part_size_mismatch")
        if digest.hexdigest() != sha256:
            raise UploadStorageError("part_checksum_mismatch")

    async def assemble(self, parts, *, key: str, expected_size: int, sha256: str):
        await disk_io(self._assemble, parts, key, expected_size, sha256)

    def _assemble(self, parts, key, expected_size, sha256):
        path, temporary, target = self._temporary(key)
        digest, total = hashlib.sha256(), 0
        try:
            for part_key, expected_part_size, part_hash in parts:
                part_digest, part_size = hashlib.sha256(), 0
                with self.path(part_key).open("rb") as source:
                    while chunk := source.read(BLOCK):
                        total += len(chunk)
                        part_size += len(chunk)
                        if total > expected_size or part_size > expected_part_size:
                            raise UploadStorageError("file_size_mismatch")
                        part_digest.update(chunk)
                        digest.update(chunk)
                        target.write(chunk)
                if part_size != expected_part_size or part_digest.hexdigest() != part_hash:
                    raise UploadStorageError("stored_part_corrupt")
            if total != expected_size or digest.hexdigest() != sha256:
                raise UploadStorageError("file_checksum_mismatch")
            target.flush()
            os.fsync(target.fileno())
            target.close()
            os.replace(temporary, path)
        except OSError as exc:
            raise UploadStorageError("stored_file_unavailable") from exc
        finally:
            target.close()
            temporary.unlink(missing_ok=True)

    async def delete_tree(self, prefix: str):
        if not PREFIX.fullmatch(prefix):
            raise UploadStorageError("invalid_storage_prefix")
        path = self.path(prefix + "/assembled").parent
        if path.exists():
            await disk_io(shutil.rmtree, path)

    async def delete_project(self, project_id: str):
        """Erase the private UUID namespace, including upload directories missing from SQL."""
        project = self.root / UUID(project_id).hex
        if project.is_symlink() or not project.resolve().is_relative_to(self.root):
            raise UploadStorageError("unsafe_storage_path")
        if not project.exists():
            return
        for upload in project.iterdir():
            if (
                upload.is_symlink()
                or not upload.is_dir()
                or not re.fullmatch(r"[0-9a-f]{32}", upload.name)
            ):
                raise UploadStorageError("unsafe_storage_path")
            await self.delete_tree(f"{project.name}/{upload.name}")
        await disk_io(project.rmdir)

    async def cleanup_orphans(self, active_prefixes: set[str], older_than: datetime):
        def cleanup():
            for project in self.root.iterdir():
                if project.is_symlink() or not re.fullmatch(r"[0-9a-f]{32}", project.name):
                    continue
                if not project.is_dir():
                    continue
                for upload in project.iterdir():
                    if upload.is_symlink() or not re.fullmatch(r"[0-9a-f]{32}", upload.name):
                        continue
                    prefix = f"{project.name}/{upload.name}"
                    if (
                        upload.is_dir()
                        and prefix not in active_prefixes
                        and upload.stat().st_mtime < older_than.timestamp()
                    ):
                        shutil.rmtree(upload)

        await asyncio.to_thread(cleanup)

    async def inspect_file(
        self,
        key,
        format,
        *,
        encoding="utf-8-sig",
        delimiter=";",
        xlsx_unpacked_bytes=512 * 1024**2,
        max_columns=100,
        header_row=1,
        selected_sheets=None,
    ):
        try:
            return await asyncio.to_thread(
                self._inspect,
                self.path(key),
                format,
                encoding,
                delimiter,
                xlsx_unpacked_bytes,
                max_columns,
                header_row,
                selected_sheets,
            )
        except UploadStorageError:
            raise
        except (OSError, ValueError, UnicodeError, csv.Error, zipfile.BadZipFile) as exc:
            raise UploadStorageError("invalid_catalog_file") from exc
        except Exception as exc:
            # Parsing exceptions must not echo supplier contents or private paths.
            raise UploadStorageError("invalid_catalog_file") from exc

    def _inspect(self, path, format, encoding, delimiter, unpacked, columns, header, selected):
        if not 1 <= header <= 1000:
            raise UploadStorageError("header_row_limit")
        if format == "csv":
            with path.open("rb") as source:
                start = source.read(4096)
                if b"\x00" in start or start.startswith(b"PK"):
                    raise UploadStorageError("invalid_csv")
            with path.open(encoding=encoding, newline="") as source:
                lines = BoundedLines(source)
                rows = csv.reader(
                    lines, delimiter="\t" if delimiter == "tab" else delimiter, strict=True
                )
                result = []
                for number, row in enumerate(rows, 1):
                    lines.record_chars = 0
                    if len(row) > columns:
                        raise UploadStorageError("column_limit_exceeded")
                    if number >= header:
                        result.append([safe_cell(v) for v in row])
                    if number >= header + 5:
                        break
            return {
                "sheets": [
                    {"name": "", "headers": result[0] if result else [], "sample_rows": result[1:]}
                ]
            }
        if format != "xlsx":
            raise UploadStorageError("unsupported_catalog_format")
        deadline = time.monotonic() + 60
        with zipfile.ZipFile(path) as archive:
            members = archive.infolist()
            names = [m.filename for m in members]
            if (
                len(members) > 10000
                or len(set(names)) != len(names)
                or not {"xl/workbook.xml", "[Content_Types].xml"} <= set(names)
                or sum(m.file_size for m in members) > unpacked
            ):
                raise UploadStorageError("unsafe_xlsx_archive")
            for member in members:
                parts = PurePosixPath(member.filename)
                if (
                    parts.is_absolute()
                    or ".." in parts.parts
                    or "\\" in member.filename
                    or member.flag_bits & 1
                    or member.external_attr >> 16 & 0o170000 == 0o120000
                    or member.file_size > max(1, member.compress_size) * 1000
                    or "vbaproject" in member.filename.lower()
                    or member.filename.startswith("xl/externalLinks/")
                ):
                    raise UploadStorageError("unsafe_xlsx_archive")
                if member.filename == "xl/sharedStrings.xml" and member.file_size > 8 * 1024**2:
                    raise UploadStorageError("xlsx_shared_strings_limit")
                if (
                    not member.filename.startswith("xl/worksheets/")
                    and member.filename.endswith((".xml", ".rels"))
                    and member.filename != "xl/sharedStrings.xml"
                    and member.file_size > 2 * 1024**2
                ):
                    raise UploadStorageError("xlsx_metadata_limit")
                if member.filename.endswith((".xml", ".rels")):
                    if member.filename.startswith("xl/worksheets/"):
                        with archive.open(member) as source:
                            guard_worksheet(source, deadline)
                    tail = b""
                    with archive.open(member) as source:
                        while chunk := source.read(BLOCK):
                            scan = (tail + chunk).upper()
                            if b"<!DOCTYPE" in scan or b"<!ENTITY" in scan:
                                raise UploadStorageError("unsafe_xlsx_xml")
                            tail = scan[-32:]
                            if time.monotonic() > deadline:
                                raise UploadStorageError("preview_time_limit")
        binary = path.open("rb")
        try:
            workbook = load_workbook(binary, read_only=True, data_only=False, keep_links=False)
        except BaseException:
            binary.close()
            raise
        try:
            if len(workbook.worksheets) > 100:
                raise UploadStorageError("sheet_limit_exceeded")
            visible = {w.title for w in workbook.worksheets if w.sheet_state == "visible"}
            if selected and not set(selected) <= visible:
                raise UploadStorageError("invalid_sheet_selection")
            sheets = []
            for worksheet in workbook.worksheets:
                if worksheet.title not in visible or (selected and worksheet.title not in selected):
                    continue
                if worksheet.max_column and worksheet.max_column > columns:
                    raise UploadStorageError("column_limit_exceeded")
                rows = []
                for number, row in enumerate(
                    worksheet.iter_rows(
                        max_col=min(worksheet.max_column or columns + 1, columns + 1),
                        max_row=header + 5,
                    ),
                    1,
                ):
                    if len(row) > columns and row[columns].value is not None:
                        raise UploadStorageError("column_limit_exceeded")
                    if number >= header:
                        rows.append(
                            [
                                safe_cell(c.value) if c.data_type != "f" else ""
                                for c in row[:columns]
                            ]
                        )
                    if time.monotonic() > deadline:
                        raise UploadStorageError("preview_time_limit")
                width = max(
                    (i + 1 for row in rows for i, value in enumerate(row) if value), default=0
                )
                rows = [row[:width] for row in rows]
                sheets.append(
                    {
                        "name": safe_cell(worksheet.title),
                        "headers": rows[0] if rows else [],
                        "sample_rows": rows[1:],
                    }
                )
            if not sheets:
                raise UploadStorageError("visible_sheet_required")
            return {"sheets": sheets}
        finally:
            workbook.close()
            binary.close()
