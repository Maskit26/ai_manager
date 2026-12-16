"""Provision shared indexes and restricted backend keys; never print credentials."""

from __future__ import annotations

import argparse
import os
import re
import tempfile
import urllib.error
from pathlib import Path
from uuid import NAMESPACE_URL, uuid5

import meilisearch_local as transport

FILTERABLE = ["project_id", "generation_id", "object_type"]


def provision(master: str, indexes: list[str]):
    for index in indexes:
        try:
            existing = transport.request("GET", f"/indexes/{index}", master)
            if existing.get("primaryKey") != "id":
                raise RuntimeError("Existing index has incompatible primary key")
        except urllib.error.HTTPError as error:
            if error.code != 404:
                raise
            transport.wait_task(transport.request(
                "POST", "/indexes", master, {"uid": index, "primaryKey": "id"},
            ), master)
        current = transport.request("GET", f"/indexes/{index}/settings", master)
        transport.wait_task(transport.request("PATCH", f"/indexes/{index}/settings", master, {
            "filterableAttributes": sorted(set(current["filterableAttributes"]) | set(FILTERABLE)),
            "displayedAttributes": sorted(set(
                [] if current["displayedAttributes"] == ["*"] else current["displayedAttributes"]
            ) | {
                "id", "chunk_id", "project_id", "generation_id", "object_type",
            }),
            "searchableAttributes": (
                ["content"] if current["searchableAttributes"] == ["*"]
                else current["searchableAttributes"]
            ),
        }), master)


def backend_key(master: str, indexes: list[str], role: str, actions: list[str]) -> str:
    uid = str(uuid5(NAMESPACE_URL, f"ai-manager:{indexes}:{role}:v2"))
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
    result = transport.request("POST", "/keys", master, {
        "uid": uid, "name": f"AI manager {role}", "actions": actions,
        "indexes": indexes, "expiresAt": None,
    })
    return result["key"]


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
    args = parser.parse_args()
    indexes = [args.products, args.knowledge]
    if indexes[0] == indexes[1] or any(not re.fullmatch(r"[a-zA-Z0-9_-]+", i) for i in indexes):
        parser.error("Distinct valid index names are required")
    raw = args.credentials_file.read_text(encoding="utf-8").strip()
    if "MEILI_MASTER_KEY=" in raw:
        master = next(line.partition("=")[2] for line in raw.splitlines()
                      if line.startswith("MEILI_MASTER_KEY="))
    else:
        master = raw
    transport.BASE_URL = args.url.rstrip("/")
    provision(master, indexes)
    read = backend_key(master, indexes, "search", ["search", "settings.get", "indexes.get"])
    write = backend_key(master, indexes, "indexing", [
        "search", "documents.get", "documents.add", "documents.delete",
        "settings.get", "settings.update",
        "indexes.get", "tasks.get",
    ])
    update_environment(args.output_env, {
        "MEILISEARCH_URL": args.url,
        "MEILISEARCH_API_KEY": write,
        "MEILISEARCH_SEARCH_API_KEY": read,
        "MEILISEARCH_INDEX_PRODUCTS": indexes[0],
        "MEILISEARCH_INDEX_KB_CHUNKS": indexes[1],
    })
    print("Shared indexes provisioned; restricted backend keys saved to environment file")


if __name__ == "__main__":
    main()
