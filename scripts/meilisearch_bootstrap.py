"""Provision shared indexes and restricted backend keys; never print credentials."""

from __future__ import annotations

import argparse
import asyncio
import os
import re
import tempfile
import urllib.error
from pathlib import Path
from uuid import NAMESPACE_URL, uuid5

import httpx
import meilisearch_local as transport
from pydantic import SecretStr

from ai_seller_core.core.config import Settings
from ai_seller_core.persistence.meilisearch import (
    INDEX_ACTIONS,
    SEARCH_ACTIONS,
    SUPPORTED_VERSION,
    search_index_lifespan,
)


async def provision(master, indexes, *, output_env, url, spaces):
    settings = Settings(_env_file=output_env).model_copy(
        update={
            "meilisearch_url": url,
            "meilisearch_index_products": indexes[0],
            "meilisearch_index_kb_chunks": indexes[1],
        }
    )
    async with search_index_lifespan(settings, admin_key=SecretStr(master)) as admin:
        version = await admin._request("GET", "version", admin=True)
        if version.get("pkgVersion") != SUPPORTED_VERSION:
            raise RuntimeError("Unsupported Meilisearch release")
        await admin.provision()
        for model_id, version, dimension in spaces:
            for index in indexes:
                await admin.provision_space(
                    index=index,
                    model_id=model_id,
                    model_version=int(version),
                    dimension=int(dimension),
                )


def backend_key(master: str, indexes: list[str], role: str, actions: list[str]) -> str:
    uid = str(uuid5(NAMESPACE_URL, f"ai-manager:{indexes}:{role}:v3"))
    try:
        existing = transport.request("GET", f"/keys/{uid}", master)
        if set(existing["actions"]) != set(actions) or set(existing["indexes"]) != set(indexes):
            raise RuntimeError(
                "Existing backend key permissions differ; explicit rotation required"
            )
        return existing["key"]
    except urllib.error.HTTPError as error:
        if error.code != 404:
            raise
    result = transport.request(
        "POST",
        "/keys",
        master,
        {
            "uid": uid,
            "name": f"AI manager {role}",
            "actions": actions,
            "indexes": indexes,
            "expiresAt": None,
        },
    )
    return result["key"]


def retire_legacy_keys(master, indexes, *, temporary_only=False, protected_indexes=()):
    """Explicit second deployment phase, after API/workers load their new v3 keys."""
    if temporary_only:
        first = re.fullmatch(r"test_products_([0-9a-f]{32})", indexes[0])
        second = re.fullmatch(r"test_knowledge_([0-9a-f]{32})", indexes[1])
        if (
            len(indexes) != 2
            or not first
            or not second
            or first[1] != second[1]
            or not protected_indexes
            or set(indexes) & set(protected_indexes)
        ):
            raise RuntimeError("Test revocation is restricted to UUID-owned temporary indexes")
    with httpx.Client(
        base_url=transport.BASE_URL, headers={"Authorization": "Bearer " + master}, timeout=10
    ) as client:
        for role in ("search", "indexing"):
            uid = str(uuid5(NAMESPACE_URL, f"ai-manager:{indexes}:{role}:v2"))
            response = client.get(f"keys/{uid}")
            if response.status_code == 404:
                continue
            if response.status_code != 200:
                raise RuntimeError("Cannot inspect legacy backend key")
            data = response.json()
            if (
                set(data.get("indexes", [])) != set(indexes)
                or data.get("name") != f"AI manager {role}"
            ):
                raise RuntimeError("Legacy backend key identity differs")
            if client.delete(f"keys/{uid}").status_code != 204:
                raise RuntimeError("Legacy backend key revocation was not confirmed")


def update_environment(path: Path, values: dict[str, str]):
    original = path.stat() if path.exists() else None
    lines = path.read_text(encoding="utf-8-sig").splitlines() if original else []
    names = set(values)
    output = []
    for line in lines:
        name = line.partition("=")[0].strip()
        if name in values:
            if name in names:
                output.append(f"{name}={values[name]}")
                names.remove(name)
        else:
            output.append(line)
    output.extend(f"{name}={values[name]}" for name in sorted(names))
    fd, temporary = tempfile.mkstemp(prefix=".meili-env-", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as stream:
            stream.write("\n".join(output) + "\n")
        os.chmod(temporary, (original.st_mode & 0o660) if original else 0o600)
        if original and os.name != "nt":
            os.chown(temporary, original.st_uid, original.st_gid)
        os.replace(temporary, path)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--credentials-file", type=Path, required=True)
    parser.add_argument("--output-env", type=Path, required=True)
    parser.add_argument("--url", default="http://127.0.0.1:7700")
    parser.add_argument("--products", default="products")
    parser.add_argument("--knowledge", default="kb_chunks")
    parser.add_argument(
        "--space", nargs=3, action="append", default=[], metavar=("MODEL", "VERSION", "DIMENSION")
    )
    parser.add_argument(
        "--revoke-legacy-keys",
        action="store_true",
        help="Use only after API/workers restart with v3 credentials",
    )
    args = parser.parse_args()
    indexes = [args.products, args.knowledge]
    if indexes[0] == indexes[1] or any(not re.fullmatch(r"[a-zA-Z0-9_-]+", i) for i in indexes):
        parser.error("Distinct valid index names are required")
    raw = args.credentials_file.read_text(encoding="utf-8").strip()
    if "MEILI_MASTER_KEY=" in raw:
        master = next(
            line.partition("=")[2]
            for line in raw.splitlines()
            if line.startswith("MEILI_MASTER_KEY=")
        )
    else:
        master = raw
    transport.BASE_URL = args.url.rstrip("/")
    asyncio.run(
        provision(master, indexes, output_env=args.output_env, url=args.url, spaces=args.space)
    )
    read = backend_key(master, indexes, "search", SEARCH_ACTIONS)
    write = backend_key(master, indexes, "indexing", INDEX_ACTIONS)
    update_environment(
        args.output_env,
        {
            "MEILISEARCH_URL": args.url,
            "MEILISEARCH_API_KEY": write,
            "MEILISEARCH_SEARCH_API_KEY": read,
            "MEILISEARCH_INDEX_PRODUCTS": indexes[0],
            "MEILISEARCH_INDEX_KB_CHUNKS": indexes[1],
        },
    )
    if args.revoke_legacy_keys:
        retire_legacy_keys(master, indexes)
    print("Shared indexes provisioned; restricted backend keys saved to environment file")


if __name__ == "__main__":
    main()
