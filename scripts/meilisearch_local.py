"""Install, start and smoke-test the project's private Windows Meilisearch."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import secrets
import subprocess
import time
import urllib.error
import urllib.request
from pathlib import Path
from uuid import uuid4

VERSION = "1.60.1"
SHA256 = "86ce09b09df50a0705bf4872c7c09e554122af1f2b9d0ff3ccbd92370ae6e2b3"
ROOT = Path(__file__).resolve().parents[1]
STATE = ROOT / ".runtime" / "meilisearch"
BASE_URL = "http://127.0.0.1:7700"


def request(method: str, path: str, key: str | None = None, body=None):
    headers = {"Content-Type": "application/json"}
    if key:
        headers["Authorization"] = f"Bearer {key}"
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(BASE_URL + path, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=10) as response:
        return json.load(response)


def wait_task(task, key: str):
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        result = request("GET", f"/tasks/{task['taskUid']}", key)
        if result["status"] == "succeeded":
            return result
        if result["status"] in {"failed", "canceled"}:
            raise RuntimeError("Meilisearch task did not succeed")
        time.sleep(0.2)
    raise TimeoutError("Meilisearch task confirmation exceeded 60 seconds")


def prepare():
    if os.name != "nt":
        raise RuntimeError("Use deploy/meilisearch/install.sh on Linux")
    STATE.mkdir(parents=True, exist_ok=True)
    # Protect all state, including the credential and binary, from other local users.
    current_sid = subprocess.check_output(
        ["whoami", "/user", "/fo", "csv", "/nh"], text=True
    ).strip().split(",")[-1].strip('"')
    subprocess.run(
        ["icacls", str(STATE), "/inheritance:r", "/grant:r",
         f"*{current_sid}:(OI)(CI)F", "*S-1-5-18:(OI)(CI)F"],
        check=True, stdout=subprocess.DEVNULL,
    )
    credential = STATE / "master.key"
    if not credential.exists():
        credential.write_text(secrets.token_hex(32), encoding="ascii")
    binary = STATE / f"meilisearch-{VERSION}.exe"
    if not binary.exists():
        url = (
            "https://github.com/meilisearch/meilisearch/releases/download/"
            f"v{VERSION}/meilisearch-windows-amd64.exe"
        )
        temporary = binary.with_suffix(".download")
        urllib.request.urlretrieve(url, temporary)
        with temporary.open("rb") as source:
            downloaded_digest = hashlib.file_digest(source, "sha256").hexdigest()
        if downloaded_digest != SHA256:
            temporary.unlink()
            raise RuntimeError("Official Meilisearch binary checksum mismatch")
        temporary.replace(binary)
    with binary.open("rb") as source:
        if hashlib.file_digest(source, "sha256").hexdigest() != SHA256:
            raise RuntimeError("Installed Meilisearch binary checksum mismatch")
    return binary, credential.read_text(encoding="ascii").strip()


def start(binary: Path, key: str):
    try:
        request("GET", "/health")
    except urllib.error.URLError:
        pass
    else:
        # Never replace or stop an existing listener; verify it belongs to our instance.
        version = request("GET", "/version", key)
        if version["pkgVersion"] != VERSION:
            raise RuntimeError("Port 7700 is occupied by a different Meilisearch version")
        print("Existing authenticated local instance is running")
        return
    env = os.environ.copy()
    env.update({
        "MEILI_ENV": "production",
        "MEILI_MASTER_KEY": key,
        "MEILI_HTTP_ADDR": "127.0.0.1:7700",
        "MEILI_DB_PATH": str(STATE / "data.ms"),
        "MEILI_DUMP_DIR": str(STATE / "dumps"),
        "MEILI_SNAPSHOT_DIR": str(STATE / "snapshots"),
        "MEILI_SCHEDULE_SNAPSHOT": "86400",
        "MEILI_NO_ANALYTICS": "true",
        "MEILI_HTTP_PAYLOAD_SIZE_LIMIT": "100000000",
        "MEILI_MAX_INDEXING_MEMORY": "536870912",
        "MEILI_MAX_INDEXING_THREADS": "1",
    })
    with (STATE / "stdout.log").open("ab") as stdout, (
        STATE / "stderr.log"
    ).open("ab") as stderr:
        process = subprocess.Popen(
            [str(binary)], cwd=STATE, env=env, stdin=subprocess.DEVNULL,
            stdout=stdout, stderr=stderr,
            creationflags=subprocess.CREATE_NO_WINDOW | subprocess.CREATE_NEW_PROCESS_GROUP,
        )
    (STATE / "pid").write_text(str(process.pid), encoding="ascii")
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError("Meilisearch exited; inspect private .runtime logs")
        try:
            request("GET", "/version", key)
            print(f"Started Meilisearch {VERSION} at {BASE_URL}; PID {process.pid}")
            return
        except urllib.error.URLError:
            time.sleep(0.3)
    raise TimeoutError("Meilisearch startup exceeded 30 seconds")


def check(key: str):
    assert request("GET", "/health")["status"] == "available"
    assert request("GET", "/version", key)["pkgVersion"] == VERSION
    try:
        request("GET", "/indexes")
    except urllib.error.HTTPError as error:
        assert error.code == 401
    else:
        raise RuntimeError("Meilisearch index API is accessible without credentials")
    index = f"infrastructure_smoke_{uuid4().hex}"
    created = False
    try:
        wait_task(request("POST", "/indexes", key, {"uid": index, "primaryKey": "id"}), key)
        created = True
        wait_task(request("PATCH", f"/indexes/{index}/settings", key, {
            "searchableAttributes": ["name"],
            "filterableAttributes": ["project_id"],
        }), key)
        wait_task(request("POST", f"/indexes/{index}/documents", key, [
            {"id": "1", "project_id": "a", "name": "Samsung"},
            {"id": "2", "project_id": "b", "name": "Samsung"},
        ]), key)
        result = request("POST", f"/indexes/{index}/search", key, {
            "q": "Samsung", "filter": 'project_id = "a"',
        })
        assert [hit["id"] for hit in result["hits"]] == ["1"]
        print("PASS: version, health, authentication, confirmed writes and project filter")
    finally:
        if created:
            wait_task(request("DELETE", f"/indexes/{index}", key), key)
            print("PASS: temporary smoke index deleted")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["start", "check"])
    parser.add_argument("--environment-file", type=Path)
    args = parser.parse_args()
    if args.environment_file is not None:
        if args.action != "check":
            parser.error("--environment-file is only supported for check")
        values = dict(
            line.split("=", 1)
            for line in args.environment_file.read_text(encoding="utf-8").splitlines()
            if line and not line.startswith("#") and "=" in line
        )
        check(values["MEILI_MASTER_KEY"])
        return
    binary, key = prepare()
    if args.action == "start":
        start(binary, key)
    check(key)


if __name__ == "__main__":
    main()
