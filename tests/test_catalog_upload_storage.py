import asyncio
import hashlib
import os
import zipfile
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from openpyxl import Workbook

from ai_seller_core.catalog.upload_storage import LocalCatalogStorage, UploadStorageError


def test_streaming_storage_checksum_preview_and_cleanup(tmp_path):
    async def verify():
        store = LocalCatalogStorage(tmp_path / "private")
        prefix = f"{uuid4().hex}/{uuid4().hex}"
        body = b"id;name\n001;token=topsecret\n002;phone=+79991234567\n"

        async def chunks(data):
            for index in range(0, len(data), 7):
                yield data[index : index + 7]

        key = prefix + "/part-1"
        digest = hashlib.sha256(body).hexdigest()
        await store.receive(chunks(body), key=key, expected_size=len(body), sha256=digest)
        with pytest.raises(UploadStorageError, match="part_checksum_mismatch"):
            await store.receive(
                chunks(body), key=prefix + "/part-2", expected_size=len(body), sha256="0" * 64
            )
        assert not store.path(prefix + "/part-2").exists()
        assert not list(store.path(key).parent.glob(".tmp-*"))
        await store.assemble(
            [(key, len(body), digest)],
            key=prefix + "/assembled",
            expected_size=len(body),
            sha256=digest,
        )
        preview = await store.inspect_file(prefix + "/assembled", "csv")
        assert preview["sheets"][0]["headers"] == ["id", "name"]
        assert "topsecret" not in str(preview) and "+79991234567" not in str(preview)
        with pytest.raises(UploadStorageError):
            store.path("../../sensitive")
        with pytest.raises(UploadStorageError, match="part_too_large"):
            await store.receive(
                chunks(body), key=prefix + "/part-2", expected_size=2, sha256=digest
            )
        await store.delete_tree(prefix)
        assert not store.path(key).parent.exists()
        orphan = f"{uuid4().hex}/{uuid4().hex}"
        await store.receive(
            chunks(body), key=orphan + "/part-1", expected_size=len(body), sha256=digest
        )
        old = datetime.now(UTC) - timedelta(days=2)
        os.utime(store.path(orphan + "/part-1").parent, (old.timestamp(), old.timestamp()))
        await store.cleanup_orphans(set(), datetime.now(UTC) - timedelta(days=1))
        assert not store.path(orphan + "/part-1").parent.exists()

    asyncio.run(verify())


def test_real_17mib_xlsx_preview_does_not_execute_formulas(tmp_path):
    workbook = Workbook(write_only=True)
    sheet = workbook.create_sheet("Products")
    sheet.append(["id", "name"])
    sheet.append(["00001", '=HYPERLINK("https://example.com","external")'])
    # Real worksheet data, rather than a small XLSX padded with arbitrary trailing bytes.
    for number in range(23000):
        sheet.append([str(number), os.urandom(720).hex()])
    hidden = workbook.create_sheet("Hidden")
    hidden.sheet_state = "hidden"
    hidden.append(["private"])
    source = tmp_path / "large.xlsx"
    workbook.save(source)
    assert source.stat().st_size >= 17 * 1024**2

    async def verify():
        store = LocalCatalogStorage(tmp_path / "private")
        key = f"{uuid4().hex}/{uuid4().hex}/assembled"
        target = store.path(key)
        target.parent.mkdir(parents=True)
        source.replace(target)
        result = await store.inspect_file(key, "xlsx")
        assert [s["name"] for s in result["sheets"]] == ["Products"]
        assert result["sheets"][0]["sample_rows"][0] == ["00001", ""]
        assert len(result["sheets"][0]["sample_rows"]) == 5
        assert 0 < len(result["sheets"][0]["sample_rows"][1][1]) <= 200
        with pytest.raises(UploadStorageError, match="unsafe_xlsx_archive"):
            await store.inspect_file(key, "xlsx", xlsx_unpacked_bytes=100)
        bad = f"{uuid4().hex}/{uuid4().hex}/assembled"
        badpath = store.path(bad)
        badpath.parent.mkdir(parents=True)
        with zipfile.ZipFile(badpath, "w") as archive:
            archive.writestr("[Content_Types].xml", "safe")
            archive.writestr("xl/workbook.xml", "<!DOCTYPE x [<!ENTITY x 'boom'>]>")
        with pytest.raises(UploadStorageError, match="unsafe_xlsx_xml"):
            await store.inspect_file(bad, "xlsx")

    asyncio.run(verify())
