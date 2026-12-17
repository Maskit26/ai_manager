# Загрузка прайсов: запуск API, worker и очистки

Этот каталог содержит units, а не второй экземпляр приложения. Код по-прежнему обновляется через Git. Meilisearch для загрузки/preview не требуется; индексация подключается отдельным шагом.

После получения нового кода на сервере `/opt/ai_manager`:

```bash
uv sync --frozen
```

В серверном `.env` установить общий для API, worker и cleanup путь:

```dotenv
CATALOG_UPLOAD_STORAGE_ROOT=/var/lib/ai_manager/catalog_uploads
```

Для локального Windows-проекта используется `.runtime/catalog_uploads`. Корень не должен находиться в web root Битрикса, публиковаться как static или храниться в Git. Все процессы должны работать на одном файловом хранилище; перенос API/worker на разные серверы требует общего закрытого storage adapter.

Пользователь существующих API и worker на сервере проверен: `ai-seller`, рабочая директория `/opt/ai_manager`. Все процессы загрузки должны сохранять этот общий UID: новые файлы закрыты правами 0600, директории — 0700. Установка новых units после обновления кода:

```bash
sudo install -d -o ai-seller -g ai-seller -m 0700 /var/lib/ai_manager/catalog_uploads
sudo install -m 0644 deploy/catalog/ai-seller-catalog-worker.service /etc/systemd/system/
sudo install -m 0644 deploy/catalog/ai-seller-catalog-cleanup.service /etc/systemd/system/
sudo install -m 0644 deploy/catalog/ai-seller-catalog-cleanup.timer /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now ai-seller-catalog-worker.service ai-seller-catalog-cleanup.timer
```

Перезапустить API обычным способом после обновления кода и `.env`. Очередь `catalog_upload` отдельная от входящих сообщений и БЗ. В ней выполняются verify/assemble, preview и cancel. Cleanup запускается независимо каждые 10 минут; ручной запуск:

```bash
sudo systemctl start ai-seller-catalog-cleanup.service
sudo systemctl status ai-seller-catalog-worker.service ai-seller-catalog-cleanup.timer
sudo journalctl -u ai-seller-catalog-worker.service -n 50
```

Локально, из одного virtualenv и с одинаковым `.env`:

```powershell
.venv\Scripts\ai-seller-worker.exe --queue catalog_upload
.venv\Scripts\python.exe -m ai_seller_core.jobs.catalog_upload_cleanup
```

Начальные квоты и настройки приведены в `.env.example` и GET `/catalog/limits`: файл 64 MiB, набор 256 MiB, часть 8 MiB, 32 файла, общий deadline draft/upload 24 часа. Резерв диска — 3 размера manifest, до 1 GiB на проект / 4 GiB на аккаунт. При нехватке квоты запрос отклоняется до приёма байтов. Очистка оставляет диагностические метаданные, но удаляет временные binaries и строки частей. Каталог товаров в PostgreSQL от TTL загрузки не зависит.

Для Битрикса: отправлять бинарные части с `application/octet-stream`, `X-Part-SHA256`, `Idempotency-Key`; обычные команды — JSON. Прокси должен пропускать запрос части до 8 MiB (например `client_max_body_size 10m` для соответствующих API paths), с timeout не меньше 120 секунд. JSON-лимит API остаётся 2 MiB. При продолжении читать accepted/missing части и не загружать уже принятые заново. Цена и остаток этим этапом ещё не изменяются; `/imports/{id}/start` подключается вместе с полным pipeline следующих шагов.

Файлы могут содержать произвольные данные поставщика: preview редактирует секреты/ПДн, формулы не выполняются, внешние URL не запрашиваются. Векторы и платные LLM-вызовы на этом шаге не создаются.
