# feed

Сервис ленты активности: read-model событий каталога и задач из Kafka,
внутренний HTTP API `GET /v1/feed`.

Ограниченная очистка raw payload: [настройки и запуск](docs/raw-retention.md).
Временные данные пересборки: [dry-run и безопасная уборка](docs/rebuild-cleanup.md).
Docker: [контекст, сборка и проверки](docs/docker-build.md).

## Jet

PostgreSQL-репозиторий строит запросы из таблиц Jet и выполняет их через pgx.
Модели находятся в `internal/adapter/postgres/generated/{model,table}`.
Таблицы используются с `FromSchema("")`, чтобы соединение выбирало схему по
своему `search_path`. Jet и его CLI из `tool` закреплены на `v2.15.0` в
`go.mod`. Файлы генератора коммитятся, их не редактируют вручную.

```bash
make jet-db
export JET_DATABASE_DSN='postgres://feed_jet_test@127.0.0.1:55446/feed_jet_test?sslmode=disable'
make jet-generate
make jet-check
docker compose -f compose.jet.yaml down
```

`make jet-db` запускает выделенную PostgreSQL 17 на `127.0.0.1:55446` и применяет
миграции Feed. Генератор читает `JET_DATABASE_DSN` из окружения и схему
`JET_SCHEMA` (по умолчанию `public`). Он исключает `goose_db_version`.
`make jet-check` сравнивает свежую генерацию с текущими моделями и запускается
в CI. Для отдельного каталога используйте `JET_OUTPUT_DIR`. Скрипт проверяет
содержимое каталога и симлинки перед генерацией или сравнением.

Неподдерживаемые Jet конструкции выражены короткими фрагментами PostgreSQL.
К ним относятся типизация связанных параметров UUID, JSONB, времени и
nullable bigint для CAS, разность с подзапросом для возраста карантина,
`session_user`, декларации полей `jsonb_to_recordset`, а также `DISTINCT` и
`FILTER` в агрегатах предпросмотра. Фиксированные литералы в фильтрах сохраняют
доступность частичных индексов в generic plan. Ограничение памяти предпросмотра
задаёт `SET LOCAL work_mem` в транзакции.

Общие правила описаны в [конвенции Jet](https://github.com/overmindv/docs/blob/main/architecture/jet-generation.md).

## Компонентные проверки

В CI `FEED_TEST_DSN` указывает на выделенную БД с именем, оканчивающимся на
`_test`. Тесты накатывают миграции в отдельную схему. Локальный
`FEED_TEST_DSN` может указывать на fixture из `make jet-db`.
Тест Kafka запускается при `FEED_TEST_MATERIAL_KAFKA=127.0.0.1:19092`
и требует отдельного loopback-брокера.
