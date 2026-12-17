#!/usr/bin/env bash
# Run as root on the x86_64 Linux host. Existing configuration is preserved.
set -euo pipefail
version=1.60.1
sha256=26c0be1309175050ce9b4d86b0f7653575af77595c1c4504a9892c1d1ecf7a27
script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
test "$(id -u)" = 0 || { echo 'Run as root' >&2; exit 1; }
test "$(uname -m)" = x86_64 || { echo 'Only x86_64 is supported' >&2; exit 1; }
for executable in curl sha256sum openssl systemctl; do
    command -v "$executable" >/dev/null
done
if systemctl is-active --quiet meilisearch.service; then
    echo 'Existing active Meilisearch service: inspect before replacing it' >&2
    exit 1
fi
id meilisearch >/dev/null 2>&1 || useradd --system --home-dir /var/lib/meilisearch --shell /usr/sbin/nologin meilisearch
install -d -m 0755 "/opt/meilisearch/$version"
install -d -m 0750 -o root -g meilisearch /etc/meilisearch
install -d -m 0700 -o meilisearch -g meilisearch /var/lib/meilisearch
binary="/opt/meilisearch/$version/meilisearch"
if ! test -f "$binary"; then
    download=$(mktemp)
    trap 'rm -f -- "$download"' EXIT
    curl --fail --location --proto '=https' --tlsv1.2 \
        "https://github.com/meilisearch/meilisearch/releases/download/v$version/meilisearch-linux-amd64" \
        --output "$download"
    printf '%s  %s\n' "$sha256" "$download" | sha256sum --check --status
    install -m 0755 -o root -g root "$download" "$binary"
fi
printf '%s  %s\n' "$sha256" "$binary" | sha256sum --check --status
printf '%s  %s\n' "$sha256" "$binary" > "$binary.sha256"
chmod 0644 "$binary.sha256"
if ! test -f /etc/meilisearch/meilisearch.env; then
    umask 0077
    memory_kib=$(awk '/MemTotal:/ {print $2}' /proc/meminfo)
    memory_bytes=$((memory_kib * 1024 / 4))
    if ((memory_bytes > 2147483648)); then memory_bytes=2147483648; fi
    threads=$(( $(nproc) / 2 ))
    if ((threads < 1)); then threads=1; fi
    cat > /etc/meilisearch/meilisearch.env <<EOF
MEILI_ENV=production
MEILI_HTTP_ADDR=127.0.0.1:7700
MEILI_MASTER_KEY=$(openssl rand -hex 32)
MEILI_DB_PATH=/var/lib/meilisearch/data.ms
MEILI_DUMP_DIR=/var/lib/meilisearch/dumps
MEILI_SNAPSHOT_DIR=/var/lib/meilisearch/snapshots
MEILI_SCHEDULE_SNAPSHOT=86400
MEILI_NO_ANALYTICS=true
MEILI_HTTP_PAYLOAD_SIZE_LIMIT=100000000
MEILI_MAX_INDEXING_MEMORY=$memory_bytes
MEILI_MAX_INDEXING_THREADS=$threads
EOF
    chown root:meilisearch /etc/meilisearch/meilisearch.env
    chmod 0640 /etc/meilisearch/meilisearch.env
fi
install -m 0644 "$script_dir/meilisearch.service" /etc/systemd/system/meilisearch.service
systemd-analyze verify /etc/systemd/system/meilisearch.service
systemctl daemon-reload
cpu_quota=$(( $(nproc) * 50 ))
systemctl set-property meilisearch.service "CPUQuota=${cpu_quota}%"
systemctl enable --now meilisearch.service
echo 'Meilisearch installed. Verify health, authenticated access and temporary indexing.'
