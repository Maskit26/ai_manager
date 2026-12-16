"""Exercise the actual backend adapter against temporary indexes on a real engine."""

from __future__ import annotations

import argparse
import asyncio
from pathlib import Path
from uuid import uuid4

from pydantic import SecretStr

from ai_seller_core.core.config import Settings
from ai_seller_core.persistence.meilisearch import MeilisearchIndex, search_index_lifespan


async def verify(settings: Settings):
    suffix = uuid4().hex
    settings = settings.model_copy(update={
        "meilisearch_index_products": f"test_products_{suffix}",
        "meilisearch_index_kb_chunks": f"test_knowledge_{suffix}",
        "meilisearch_search_api_key": None,
    })
    keys = []
    async with search_index_lifespan(settings) as admin:
        try:
            await admin.provision()
            for role, actions in [
                ("read", ["search", "settings.get", "indexes.get"]),
                ("write", ["search", "documents.get", "documents.add", "documents.delete",
                           "settings.get", "settings.update", "indexes.get", "tasks.get"]),
            ]:
                key = await admin._request("POST", "keys", body={
                    "name": f"temporary-backend-check-{role}-{suffix}",
                    "actions": actions, "indexes": [admin.products, admin.knowledge],
                    "expiresAt": None,
                })
                keys.append(key)
            index = MeilisearchIndex(admin.client, settings.model_copy(update={
                "meilisearch_search_api_key": SecretStr(keys[0]["key"]),
                "meilisearch_api_key": SecretStr(keys[1]["key"]),
            }))
            await index.check()
            denied = await admin.client.post(
                f"indexes/{index.knowledge}/documents", json=[],
                headers={"Authorization": f"Bearer {keys[0]['key']}"},
            )
            assert denied.status_code in {401, 403}
            denied = await admin.client.get(
                "indexes/unrelated-index/settings",
                headers={"Authorization": f"Bearer {keys[1]['key']}"},
            )
            assert denied.status_code in {401, 403}
            for project, generation, model, vector in [
                ("a", "one", "model-a", [1.0, 0.1]),
                ("b", "one", "model-a", [1.0, 0.1]),
                ("a", "two", "model-b", [0.1, 1.0, 0.2]),
                ("a", "three", "model-c", [1.0, 0.1]),
            ]:
                await index.upsert_knowledge_documents(
                    project_id=project, generation_id=generation,
                    model_id=model, model_version=1,
                    documents=[{
                        "id": "same-chunk-id", "vector": vector,
                        "payload": {
                            "project_id": project, "generation_id": generation,
                            "object_type": "kb_chunk",
                        },
                    }],
                )
                hits = await index.search_knowledge_documents(
                    project_id=project, generation_id=generation,
                    vector=vector, model_id=model, model_version=1, limit=5,
                )
                assert len(hits) == 1 and hits[0][0] == "same-chunk-id"
            await index.delete_knowledge_generation(project_id="a", generation_id="one")
            assert await index.search_knowledge_documents(
                project_id="a", generation_id="one", vector=[1.0, 0.1],
                model_id="model-a", model_version=1, limit=5,
            ) == []
            assert len(await index.search_knowledge_documents(
                project_id="b", generation_id="one", vector=[1.0, 0.1],
                model_id="model-a", model_version=1, limit=5,
            )) == 1
            await index.delete_project_documents("a")
            assert await index.search_knowledge_documents(
                project_id="a", generation_id="two", vector=[0.1, 1.0, 0.2],
                model_id="model-b", model_version=1, limit=5,
            ) == []
            assert len(await index.search_knowledge_documents(
                project_id="b", generation_id="one", vector=[1.0, 0.1],
                model_id="model-a", model_version=1, limit=5,
            )) == 1
            print("PASS: adapter, scoped IDs, tenants/generations, model spaces and cleanup")
        finally:
            for name in (admin.products, admin.knowledge):
                # Only UUID-qualified indexes owned by this check are ever deleted.
                try:
                    await admin._wait(await admin._request("DELETE", f"indexes/{name}"))
                except Exception:
                    print(f"Temporary index cleanup failed: {name}")
                    raise
            for key in keys:
                response = await admin.client.delete(
                    f"keys/{key['uid']}",
                    headers={
                        "Authorization": (
                            "Bearer " + settings.meilisearch_api_key.get_secret_value()
                        ),
                    },
                )
                assert response.status_code == 204
            print("PASS: restricted key permissions; temporary indexes and keys removed")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--master-key-file", type=Path, required=True)
    parser.add_argument("--backend-env-file", type=Path, default=Path(".env"))
    args = parser.parse_args()
    key = args.master_key_file.read_text(encoding="utf-8").strip()
    if "MEILI_MASTER_KEY=" in key:
        key = next(line.partition("=")[2] for line in key.splitlines()
                   if line.startswith("MEILI_MASTER_KEY="))
    settings = Settings(_env_file=args.backend_env_file).model_copy(update={
        "meilisearch_api_key": SecretStr(key),
    })
    asyncio.run(verify(settings))


if __name__ == "__main__":
    main()
