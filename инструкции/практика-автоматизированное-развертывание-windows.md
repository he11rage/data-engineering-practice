# Практическая работа: автоматизированное развёртывание стенда в Windows

## Статус проверки

Методика проверена 13 октября 2026 года на Windows 11 x64, WSL 2.7.13.0, Docker Desktop 4.93.0, Docker Engine 29.8.1 и Docker Compose 5.5.1. После удаления контейнеров, volumes и образов стенд был собран заново из ZIP; Spark обработал 599 строк, dbt завершил проверки с `PASS=4`, ClickHouse вернул 5 строк, а Spark записал и сверил три строки в Cloud.ru S3.

Эта версия автоматизирует Compose-команды сценариями PowerShell. Ручная версия с теми же этапами приведена в [методике ручного развёртывания](практика-ручное-развертывание.md).

## Цель и итоговый результат

Цель работы — развернуть локальный стенд Airflow, PostgreSQL, Spark, Delta Lake, dbt и ClickHouse, выполнить три pipeline и проверить обмен данными с Cloud.ru Object Storage.

После завершения работы должны быть получены:

- пять постоянно работающих сервисов в состоянии `healthy`;
- Delta-таблица customer из 599 записей;
- модель dbt в ClickHouse и четыре успешные проверки;
- три строки Parquet в `s3a://de-course-bucket/test/codex_df`;
- внешняя таблица ClickHouse, читающая те же файлы из S3.

## Требования

- Windows 11 x64 с включённой аппаратной виртуализацией.
- Не менее 8 ГБ RAM, рекомендуется 16 ГБ.
- Около 8 ГБ свободного места.
- Аккаунт Cloud.ru и доступ к созданию проекта, бакета и ключа S3 API.
- Свободные порты `8080`, `8123`, `9000` и `5432`.
- Подключение к интернету для загрузки Docker-образов и зависимостей.

Права администратора могут потребоваться только для включения WSL2 и установки Docker Desktop. Перезагрузка выполняется вручную, только если её запросит Windows.

## 1. Установить WSL2 и Docker Desktop

### 1.1. Проверить виртуализацию

Откройте **Диспетчер задач → Производительность → ЦП** и убедитесь, что виртуализация включена. Затем откройте PowerShell:

```powershell
wsl --version
```

Если WSL отсутствует, запустите PowerShell от имени администратора:

```powershell
wsl --install --no-distribution
```

Если WSL уже установлен, обновите его:

```powershell
wsl --update
```

Перезагрузите компьютер только по запросу Windows, затем снова выполните `wsl --version`.

### 1.2. Установить Docker Desktop

Скачайте Docker Desktop с [официальной страницы](https://docs.docker.com/desktop/setup/install/windows-install/) и установите вариант для своей архитектуры. В настройках используйте backend WSL2.

После установки запустите Docker Desktop, дождитесь готовности Engine и откройте новое окно PowerShell. Проверьте окружение:

```powershell
docker --version
docker compose version
docker info
docker run --rm hello-world
```

Успешный результат: команды версий работают, `docker info` показывает Linux Server, а контейнер выводит `Hello from Docker!`.

## 2. Подготовить комплект практики

Распакуйте ZIP в обычную локальную папку. Не запускайте файлы непосредственно из архива. Откройте PowerShell в корне комплекта, где находятся `README.md`, `infrastructure`, `dags`, `projects`, `data` и `scripts`.

Проверьте структуру:

```powershell
Get-ChildItem
Test-Path .\infrastructure\compose.yaml
Test-Path .\data\input\customer.parquet
```

Обе команды `Test-Path` должны вернуть `True`.

## 3. Подготовить Cloud.ru Object Storage

### 3.1. Создать проект и бакет

В Cloud.ru создайте или выберите проект на платформе Evolution. В разделе **Хранение данных → Object Storage** создайте приватный бакет:

- имя — `de-course-bucket`;
- класс хранения — Standard;
- максимальный объём — 15 ГБ.

Лимит бакета не является финансовым лимитом. Перед длительной работой проверьте актуальные тарифы, квоты и потребление.

### 3.2. Создать ключ S3 API

Создайте сервисный аккаунт с минимальными правами чтения и записи Object Storage. Создайте ключ S3 API и сохраните `Key ID` и `Key Secret`; после закрытия окна секрет может быть недоступен. Отдельно скопируйте `ID тенанта`.

Для практики используются:

| Переменная | Значение |
|---|---|
| `S3_CRU_KEY` | `<tenant_id>:<key_id>` |
| `S3_CRU_SECRET_KEY` | `Key Secret` |
| `S3_CRU_DEFAULT_REGION_NAME` | `ru-central-1` |
| `S3_CRU_ENDPOINT` | `https://s3.cloud.ru` |

Не помещайте секретный ключ в Git, DAG, Python-файлы, ноутбуки или сообщения.

## 4. Настроить локальный `.env`

Создайте локальный файл из шаблона и откройте его:

```powershell
Copy-Item .\infrastructure\.env.example .\infrastructure\.env
notepad .\infrastructure\.env
```

Заполните четыре S3-параметра:

```dotenv
S3_CRU_KEY=<tenant_id>:<key_id>
S3_CRU_SECRET_KEY=<key_secret>
S3_CRU_DEFAULT_REGION_NAME=ru-central-1
S3_CRU_ENDPOINT=https://s3.cloud.ru
```

Файл `.env` исключён из Git и ZIP. Бакет и префикс относятся к конкретной Spark job и заданы константами в `projects/spark/s3_write_test.py`.

Сценарии автоматически вычисляют абсолютный `COURSE_HOST_ROOT`; персональный путь в `.env` добавлять не нужно.

## 5. Собрать и запустить стенд

Запустите единый сценарий:

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\start.ps1
```

Сценарий проверяет Docker Engine и обязательные S3-параметры до сборки, проверяет Compose, собирает Airflow, Spark и dbt, инициализирует metadata-базу Airflow, запускает сервисы и ждёт healthchecks.

Если `.env` отсутствует, сценарий создаст его из шаблона и остановится до заполнения S3-параметров. При успехе выводится адрес <http://localhost:8080>.

## 6. Открыть веб-интерфейсы

После запуска обязательно откройте в браузере оба интерфейса:

1. **Airflow:** <http://localhost:8080>. Войдите с именем и паролем из `AIRFLOW_ADMIN_USER` и `AIRFLOW_ADMIN_PASSWORD` файла `infrastructure/.env` (в шаблоне — `airflow` / `airflow`). Убедитесь, что открывается список DAG и видны `spark_customer_core`, `dbt_clickhouse_pipeline` и `spark_s3_write_test`.
2. **ClickHouse Play UI:** <http://localhost:8123/play>. Если интерфейс запросит подключение, укажите адрес `http://localhost:8123`, а также `CLICKHOUSE_USER` и `CLICKHOUSE_PASSWORD` из `infrastructure/.env` (в шаблоне — `course` / `course_password`). Выполните запрос:

```sql
SELECT version(), currentUser();
```

Ожидается строка с версией ClickHouse и пользователем `course`. Порт `8123` предоставляет HTTP-интерфейс ClickHouse; путь `/play` открывает встроенный браузерный редактор SQL.

Если страница не открывается, не переходите к pipelines: сначала проверьте состояние контейнеров командой из раздела 5 и занятость соответствующего порта.

## 7. Выполнить быструю проверку

```powershell
.\scripts\check.ps1
```

Сценарий проверяет состояния пяти сервисов, Airflow health API, import errors, список DAG и `SELECT 1` в ClickHouse. Быстрая проверка не запускает pipeline и подходит сразу после первого старта.

Ожидается финальное сообщение `Проверка завершена успешно`.

## 8. Выполнить три pipeline

```powershell
.\scripts\check.ps1 -RunPipelines
```

Сценарий последовательно создаёт обычные Airflow runs для `spark_customer_core`, `dbt_clickhouse_pipeline` и `spark_s3_write_test`, ждёт состояния каждого запуска и затем проверяет обе таблицы ClickHouse. Эти запуски сохраняются в истории Airflow и видны в UI.

Ожидаемые признаки успеха:

- `spark_customer_core` — состояние `success`;
- `dbt_clickhouse_pipeline` — состояние `success`;
- `spark_s3_write_test` — состояние `success`;
- итоговый запрос ClickHouse — `5`;
- финальное сообщение — `Проверка завершена успешно`.

Откройте или обновите страницу **DAGs** в Airflow по адресу <http://localhost:8080>. Убедитесь, что у всех трёх DAG последний запуск с префиксом `practice__` зелёный и имеет состояние `success`. Откройте каждый запуск и проверьте, что все его задачи также зелёные. При состоянии `failed` откройте неуспешную задачу и её лог.

## 9. Проверить чтение S3 из ClickHouse

Spark DAG записывает три строки в `test/codex_df`. Полный путь `https://s3.cloud.ru/de-course-bucket/test/codex_df/*.parquet` указан непосредственно в `infrastructure/clickhouse/s3_test.sql`; named collection `cloudru_s3` передаёт только ключ, секрет и формат. SQL при каждом запуске пересоздаёт лишь локальное определение внешней таблицы и не удаляет объекты из S3.

Выполните подготовленный SQL-файл:

```powershell
$env:COURSE_HOST_ROOT = (Resolve-Path -LiteralPath .).Path
docker compose -f infrastructure/compose.yaml --env-file infrastructure/.env exec -T clickhouse sh -lc 'clickhouse-client --user "$CLICKHOUSE_USER" --password "$CLICKHOUSE_PASSWORD" --multiquery --queries-file /opt/course/s3_test.sql'
```

Ожидаются строки `(1, alpha, 10.5)`, `(2, beta, 20.0)` и `(3, gamma, 30.25)`.

Вернитесь в ClickHouse Play UI по адресу <http://localhost:8123/play> и выполните запросы к двум получившимся таблицам:

```sql
SELECT number, label, loaded_at
FROM analytics.course_healthcheck
ORDER BY number;

SELECT id, name, value
FROM analytics.codex_s3_test
ORDER BY id;
```

Первый запрос должен вернуть пять строк `row_0`–`row_4`, созданных dbt. Второй должен вернуть три строки `alpha`, `beta`, `gamma`, прочитанные непосредственно из Parquet-файлов в Cloud.ru S3.

## 10. Понять, когда нужна пересборка

Пересборка не требуется после изменений в `projects/spark`, `projects/dbt`, `data/input` или `dags`: эти папки подключаются во время запуска контейнеров. Повторите соответствующий DAG или `check.ps1 -RunPipelines`.

Пересборка требуется после изменения Dockerfile, `requirements.txt`, версий Spark, Delta, Hadoop AWS, AWS SDK, dbt либо других runtime-зависимостей. Повторно запустите `start.ps1` без `-NoBuild`.

## 11. Остановить, повторно запустить или полностью сбросить стенд

Остановить контейнеры с сохранением данных:

```powershell
.\scripts\stop.ps1
```

Повторно создать и запустить сервисы без сборки образов:

```powershell
.\scripts\start.ps1 -NoBuild
```

Полный сброс удаляет контейнеры, образы, базы, логи и результаты:

```powershell
$env:COURSE_HOST_ROOT = (Resolve-Path -LiteralPath .).Path
docker compose -f infrastructure/compose.yaml --env-file infrastructure/.env down --volumes --remove-orphans --rmi all
docker volume inspect data-engineering-course-spark-core-data *> $null
if ($LASTEXITCODE -eq 0) {
    docker volume rm data-engineering-course-spark-core-data
}
```

Delta-volume проверяется отдельно, потому что его может первым создать временный контейнер DockerOperator без Compose-метки.

## 12. Собрать диагностику

Этот шаг не обязателен при успешной работе стенда. Он нужен, если сервис не становится `healthy`, DAG не импортируется или pipeline завершается ошибкой. Сценарий сохраняет единый снимок состояния вместо ручного копирования множества команд и логов. По отчёту можно установить версии Docker, увидеть состояние контейнеров, ошибки импорта DAG, список DAG, volumes и последние строки логов.

Сценарий не исправляет ошибку, не перезапускает сервисы и не удаляет данные. Запустите его сразу после сбоя, до полного сброса стенда: после удаления контейнеров и volumes часть диагностической информации будет потеряна.

```powershell
.\scripts\collect-diagnostics.ps1
```

По умолчанию в отчёт попадают последние 300 строк логов каждого Compose-сервиса. При необходимости объём можно изменить в диапазоне от 50 до 2000 строк:

```powershell
.\scripts\collect-diagnostics.ps1 -LogTail 1000
```

В `diagnostics/` появятся каталог с `report.txt` и ZIP с тем же отчётом. Сам `.env` не копируется: для переменных указывается только `<set>` или `<empty>`, а известные значения паролей, ключей и токенов заменяются на `<redacted>`. Автоматическая маскировка не гарантирует удаление произвольных чувствительных данных из логов, поэтому перед передачей архива откройте `report.txt` и проверьте содержимое.

## 13. Частые проблемы

- **PowerShell запрещает запуск сценария.** Используйте полную команду с `-ExecutionPolicy Bypass`; настройка действует только для запущенного процесса.
- **Docker Engine недоступен.** Запустите Docker Desktop и дождитесь готовности Linux Engine.
- **PowerShell не находит `docker`.** Откройте новое окно после установки Docker Desktop.
- **Не заполнены S3-параметры.** Откройте `infrastructure/.env`, заполните четыре значения и повторите `start.ps1`.
- **Порт занят.** Освободите `8080`, `8123`, `9000` или `5432` либо измените левую часть публикации порта в Compose.
- **`mount path must be absolute`.** Запускайте команды из `scripts`; они вычисляют абсолютный путь автоматически.
- **DAG не появился.** Выполните `check.ps1` и проверьте раздел import errors в диагностическом отчёте.
- **Airflow не открывает лог задачи и сообщает о `secret_key`.** Обновите файлы стенда, повторно выполните `start.ps1 -NoBuild` и обновите страницу Airflow. Сценарий передаст всем компонентам единый ключ из локального `.env`.
- **`AccessDenied` или `InvalidAccessKeyId`.** Проверьте роль сервисного аккаунта, ID тенанта и формат `S3_CRU_KEY`.
- **`NoSuchBucket`.** Проверьте проект, имя `de-course-bucket`, регион и endpoint.
- **Нужно сохранить прежние объекты S3.** Измените `PREFIX` в `projects/spark/s3_write_test.py`: текущая job намеренно использует `overwrite`.
- **После изменения кода результат не изменился.** Убедитесь, что файл находится в runtime-mounted папке, и повторите pipeline без сборки образа.

## 14. Официальные источники

- [Установка WSL](https://learn.microsoft.com/windows/wsl/install)
- [Установка Docker Desktop на Windows](https://docs.docker.com/desktop/setup/install/windows-install/)
- [Docker Compose](https://docs.docker.com/compose/)
- [Airflow UI](https://airflow.apache.org/docs/apache-airflow/stable/ui.html)
- [Airflow DockerOperator](https://airflow.apache.org/docs/apache-airflow-providers-docker/stable/operators/docker.html)
- [ClickHouse Play UI](https://clickhouse.com/blog/clickhouse-release-25-02)
- [ClickHouse: named collections](https://clickhouse.com/docs/concepts/features/configuration/server-config/named-collections)
- [Hadoop S3A](https://hadoop.apache.org/docs/current/hadoop-aws/tools/hadoop-aws/connecting.html)
- [dbt: переменные окружения](https://docs.getdbt.com/docs/build/environment-variables)
