# Docker-сборка Feed

`.dockerignore` пропускает go.mod, go.sum, Go-файлы cmd/feed и runtime-пакетов
internal, а также корневые SQL-миграции с префиксом из 6 или 12 цифр.
Оба формата нужны: старые миграции не переименовываются.
Тесты, testdata, internal/cmd, скрытые каталоги, bin/tmp/reports/logs,
`.env.example` и произвольные файлы за пределами списка исключены.

Это фильтр путей, а не содержимого Go/SQL. Разрешенный исходник тоже нужно
проверять на секреты. Dockerfile и .dockerignore читаются Docker как управляющие
файлы, но не доступны для COPY ([правила Docker](https://docs.docker.com/build/concepts/context/#dockerignore-files)).
При добавлении go:embed или нового runtime-ресурса нужны точное правило,
положительный пример в тесте и проверка production-сборки.
Dockerfile.dockerignore переопределяет общую политику, поэтому тест отклоняет
его появление до явного обновления проверки.

```sh
docker buildx build --load -t feed:local .
make docker-context-check
DOCKER_CONTEXT_BUILDER=ovm331-limited make docker-context-check
```

Тест использует только свои синтетические файлы. Настоящие .env и локальные
каталоги не читаются. BuildKit копирует контекст в scratch-stage и экспортирует
результат: проверяется точный набор файлов, а не собственная трактовка ignore.
Проверка не требует PostgreSQL/Kafka и удаляет только свой временный каталог.

В CI после проверки контекста собирается production Dockerfile. Из этого образа
применяются миграции к отдельной feed_image_test и выполняется read-only команда
list-rebuild-runs. Проверяется USER feed; root filesystem read-only,
capabilities отключены. Образы не публикуются и рабочая БД не используется.

В Windows запускать из Git Bash; без make подойдет
`sh tests/contract/docker_context_test.sh`. Для нового скрипта закреплен LF в
`.gitattributes`, в том числе при core.autocrlf=true.

## Проверка изменения

На одинаковом LF-дереве с синтетическим backup.sql размером 1 MiB BuildKit
передал 1,66 MB без фильтра и 333,58 kB с фильтром. Builder ограничен
2 CPU / 3 GiB; кеш зависимостей прогрет. Это замер контекста, а не cold build.

Production Dockerfile собрал тот же runtime-образ, что до изменения:
`sha256:237d8a29c9fd71e08fa2fba8fce3e5e4768177969431981fc7ef290de3457ce0`.
Миграции из образа применены к отдельной PostgreSQL 17, команда list-rebuild-runs
прошла от USER feed с read-only root и без capabilities. Порты и постоянные тома
не использовались. Повторный benchmark выполнения Go не нужен: runtime-слои
побайтово совпали, исходники и SQL не менялись.
