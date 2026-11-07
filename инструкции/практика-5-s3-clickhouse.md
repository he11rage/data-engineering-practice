# Практическая работа 5. Перенос lakehouse в S3 и знакомство с ClickHouse

## Цель и результат

В практических работах 1–2 уже создан небольшой lakehouse Sakila:

1. скрипт практики 1 читает десять таблиц из SQLite и формирует слой `raw`;
2. скрипт практики 2 читает `raw`, выполняет Spark SQL-преобразования и формирует слой `core`.

В этой работе не нужно заново писать преобразования. Нужно адаптировать собственные скрипты из Colab к учебному стенду, запустить их как единый DAG и перенести существующие слои в Cloud.ru S3. Четыре таблицы практики 3 — `customer`, `inventory`, `rental`, `payment` — добавляются в тот же Core-слой. После этого ClickHouse подключит Core Delta-таблицы без копирования и построит горячую витрину продаж.

Итоговая сквозная схема:

```text
sakila.db
   │
   ▼
raw/raw_sakila.py ──► S3 / raw
                    │
                    ├──► core/core_actor.py
                    ├──► core/core_film.py
                    └──► остальные Core-скрипты
                                  │
data/input/*.parquet ─────────────┘
                                  │
                                  ▼
                             S3 / core
                                      │
                                      ▼
                              ClickHouse lake.*
                                      │
                                      ▼
                            analytics.rental_sales
```

### Зачем разделять Core-таблицы на отдельные скрипты

Целевая структура проекта предусматривает отдельный Spark-скрипт для каждой Core-таблицы: например, `core_actor.py`, `core_film.py` и `core_payment.py`. Такое разделение нужно не ради количества файлов, а для управления pipeline:

- каждую таблицу можно независимо адаптировать под её источник, схему, правила очистки и способ записи;
- при необходимости независимые таблицы можно будет загружать параллельно, не объединяя преобразования обратно в один файл;
- сбой одной таблицы можно перезапустить отдельно, не повторяя уже успешные загрузки;
- для каждой задачи можно отдельно настроить CPU, память Spark, timeout и число повторных попыток;
- тяжёлой таблице, например `payment`, можно выделить больше ресурсов, а маленьким справочникам `language` или `store` — меньше.

В текущей практике задачи намеренно выполняются последовательно: так учебный компьютер запускает только один Spark-контейнер одновременно, а первая ошибка останавливает цепочку в понятном месте. В DAG установлено `max_active_tasks=1`. Отдельные скрипты сохраняют возможность позднее включить контролируемую параллельность через зависимости, `max_active_tasks` или Airflow pool.

В проекте подготовлены 14 отдельных Core-скриптов.

Каждый скрипт поддерживает два способа переноса преобразований:

- при использовании DataFrame API переносится цепочка `select`, `withColumn`, `cast` и других преобразований без переписывания на SQL;
- при использовании Spark SQL исходный DataFrame заранее регистрируется как временное представление, после чего можно перенести существующий `spark.sql`;
- в обоих случаях учебная функция `build_core(spark, source)` возвращает итоговый DataFrame, а готовая обвязка записывает его в S3.

Таким образом, практика учит адаптировать окружение и orchestration, но не заставляет менять выбранный в предыдущих работах API.

## Материалы

| Файл | Назначение |
|---|---|
| `projects/spark/raw/raw_sakila.py` | Скрипт переноса загрузки SQLite из практики 1 |
| `projects/spark/core/core_*.py` | Четырнадцать Core-скриптов: одна таблица на один скрипт |
| `projects/spark/course_runtime.py` | Готовая служебная настройка Spark, Delta Lake и Cloud.ru S3 |
| `projects/spark/core/core_validate.py` | Проверка количества строк, схем и ключей Core-слоя |
| `projects/spark/analytics/analytics_delta_versions.py` | История и time travel Delta через Spark |
| `projects/spark/analytics/log4j2-warn.properties` | Уровень `WARN` для Spark-анализа версий |
| `dags/sakila_lakehouse.py` | Последовательный DAG из Raw-загрузки, 14 Core-задач и общей валидации |
| `dags/analytics_delta_versions.py` | DAG для запуска Spark-анализа версий без локального Python |
| `data/input/sakila.db` | SQLite-источник из практики 1 |
| `data/input/sqlite-jdbc-3.45.1.0.jar` | JDBC-драйвер, который DAG передаёт Spark |
| `data/input/*.parquet` | Четыре источника с JSON из практики 3 |
| `infrastructure/clickhouse/practice_5/01_attach_delta.sql` | Подключение четырнадцати Core Delta-таблиц |
| `infrastructure/clickhouse/practice_5/02_storage_and_changes.sql` | MergeTree, parts, pruning, ReplacingMergeTree и мутация |
| `infrastructure/clickhouse/practice_5/03_validator.sql` | Итоговые контрольные запросы |

Скрипты подключаются в Spark-контейнер как read-only bind mount. После изменения Python или SQL пересобирать образ не нужно.

## 1. Сохранить собственное решение

Не редактируйте единственную копию прежней работы. Сохраните свои скрипты или выгрузите код из Colab отдельно.

В текущем проекте откройте скрипты:

- `projects/spark/raw/raw_sakila.py` — сюда переносится чтение SQLite из практики 1;
- `projects/spark/core/core_<таблица>.py` — в каждый файл переносится преобразование только одной таблицы из практики 2 или 3.

Скрипты содержат чтение источника, служебный цикл запуска и запись результата. Предметные преобразования отмечены комментариями `TODO`.

## 2. Проверить структуру S3-путей

Путь состоит из бакета, слоя и таблицы:

```text
s3a://de-course-bucket/raw/<имя_таблицы>
s3a://de-course-bucket/core/<имя_таблицы>
```

Например, таблицы `actor` будут записаны в `s3a://de-course-bucket/raw/actor` и `s3a://de-course-bucket/core/actor`. В следующих практиках в этом же бакете появятся новые таблицы и слои без префиксов с номерами заданий.

## 3. Убрать из скриптов зависимости от Colab

При переносе не копируйте следующие строки:

```python
!pip install pyspark delta-spark
from google.colab import drive
drive.mount("/content/drive")
from delta import configure_spark_with_delta_pip
```

В стенде Spark, Delta Lake, S3A и JDBC-драйвер уже подготовлены. Вместо Colab-конфигурации используется готовый модуль:

```python
from course_runtime import create_spark

spark = create_spark("понятное-имя-задачи")
```

Сопоставление старой и новой среды:

| В Colab | В учебном стенде |
|---|---|
| `/content/sakila.db` | `/opt/course/input/sakila.db` |
| `/content/sqlite-jdbc-3.45.1.0.jar` | Передаётся DAG через `spark-submit --jars` |
| `/content/drive/MyDrive/data_lake/raw/actor/` | `s3a://de-course-bucket/raw/actor` |
| `/content/drive/MyDrive/data_lake/core/actor/` | `s3a://de-course-bucket/core/actor` |
| ключи в коде | переменные из `infrastructure/.env` |
| запуск ячеек вручную | задачи Airflow в контейнерах Spark |

Не помещайте S3-ключи в Python-файлы.

## 4. Адаптировать загрузку Raw

Откройте `projects/spark/raw/raw_sakila.py`. В функции `read_sqlite_table` находится первый незавершённый шаг:

```python
def read_sqlite_table(spark, table_name):
    # TODO 1. Перенесите чтение JDBC из практики 1.
    raise NotImplementedError(...)
```

Перенесите из своей первой работы только выражение `spark.read.format("jdbc")...`. Измените в нём:

1. URL на `jdbc:sqlite:/opt/course/input/sakila.db`;
2. постоянное имя таблицы на аргумент `table_name`;
3. последнюю операцию на `return ...load()`.

Цикл по таблицам и запись в S3 уже находятся в скрипте. Их не нужно дублировать.

Для таблицы `film` сохраните своё исправление `customSchema` или подзапрос с `CAST`. SQLite JDBC может неверно распознать текстовые поля этой таблицы.

После адаптации функция должна возвращать DataFrame, но не должна сама записывать его на Google Drive или в S3.

## 5. Адаптировать формирование Core

Для каждой таблицы уже создан отдельный файл `projects/spark/core/core_<таблица>.py`. Откройте нужный файл и найдите функцию:

```python
def build_core(spark, source):
    # TODO. Перенесите преобразование этой таблицы.
    raise NotImplementedError(...)
```

Переменная `source` уже содержит входной DataFrame, а в конце файла готовая обвязка записывает результат в `s3a://de-course-bucket/core/<таблица>`. Не копируйте из Colab создание SparkSession, монтирование Google Drive и запись по старому пути.

### Если использовался DataFrame API

Перенесите существующую цепочку преобразований без переписывания на SQL. Замените имя старого входного DataFrame на `source` и верните результат:

```python
def build_core(spark, source):
    result = source.select(...).withColumn(...)
    return result
```

Импорты `functions as F` и `types as T` уже добавлены в каждый файл.

### Если использовался Spark SQL

Скрипт заранее регистрирует источник как временное представление. Для таблиц практики 2 оно называется `raw_<таблица>`, например `raw_actor`. Для таблиц практики 3 — `source_<таблица>`, например `source_payment`.

Перенесите свой запрос и верните DataFrame:

```python
def build_core(spark, source):
    source.createOrReplaceTempView("raw_actor")
    result = spark.sql("SELECT ... FROM raw_actor")
    return result
```

Не смешивайте два подхода без необходимости. Задача состоит в адаптации уже написанного решения, а не в переводе DataFrame API в SQL или обратно.

Десять файлов `core_actor.py` — `core_store.py` читают соответствующие Delta-таблицы Raw. Файлы `core_customer.py`, `core_inventory.py`, `core_rental.py` и `core_payment.py` уже читают Parquet-источники практики 3.

## 6. Поднять стенд и выполнить DAG

Запустите или обновите контейнеры стенда:

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\start.ps1 -NoBuild
```

Откройте Airflow: <http://localhost:8080>.

Запустите DAG `sakila_lakehouse`. Он содержит:

1. `raw_sakila` — собственный код практики 1;
2. десять задач `build_<таблица>` для таблиц из Raw;
3. четыре задачи `core_customer`, `core_inventory`, `core_rental` и `core_payment` для Parquet-файлов;
4. `core_validate` после успешного завершения всей цепочки.

Задачи соединены в явную последовательную цепочку в порядке, указанном выше. Дополнительно задано `max_active_tasks=1`, поэтому одновременно работает только один Spark-контейнер этого DAG.

Для каждой таблицы в `CORE_RESOURCES` отдельно заданы `cpus`, `mem_limit` и `driver_memory`. Например, `payment`, `rental` и `film` получают больше памяти, чем маленькие справочники. Эти значения можно менять независимо от кода преобразований.

Если один из `TODO` не выполнен, соответствующая задача завершится ошибкой с понятным сообщением.

Успешный валидатор выводит по строке `OK` для каждой таблицы и завершает лог сообщением:

```text
CORE_VALIDATION_RESULT=success
```

Контрольные количества:

| Таблица | Строк |
|---|---:|
| `actor` | 200 |
| `address` | 603 |
| `category` | 16 |
| `city` | 600 |
| `country` | 109 |
| `film` | 1000 |
| `film_actor` | 5462 |
| `language` | 6 |
| `staff` | 2 |
| `store` | 2 |
| `customer` | 599 |
| `inventory` | 4581 |
| `rental` | 16044 |
| `payment` | 16049 |

## 7. Разобрать S3 и Delta Lake

S3 хранит объекты и ключи, а не каталоги файловой системы. Например:

```text
core/actor/part-00000-....snappy.parquet
```

В каждом корне Delta-таблицы находятся:

- Parquet-файлы с данными;
- каталог `_delta_log`;
- JSON commit-файлы с версиями и схемой.

Поэтому ClickHouse получает URL корня таблицы, а не маску `*.parquet`. Прямое чтение файлов обошло бы журнал Delta Lake и могло бы смешать разные версии.

Повторный запуск DAG перезаписывает таблицы через новую атомарную Delta-версию. Путь проекта при этом не меняется.

## 8. Подключить Core к ClickHouse

Откройте ClickHouse Play: <http://localhost:8123/play>.

Откройте `infrastructure/clickhouse/practice_5/01_attach_delta.sql`. Пути уже соответствуют структуре `бакет/core/таблица`, например:

```text
https://s3.cloud.ru/de-course-bucket/core/actor/
```

Выполните SQL целиком. Named collection `cloudru_s3` передаст ключ и секрет, а таблицы `lake.*` прочитают актуальный Delta snapshot прямо из S3.

Проверьте:

```sql
SELECT * FROM lake.actor ORDER BY ActorId LIMIT 10;
SELECT * FROM lake.film ORDER BY FilmId LIMIT 10;
SELECT count() FROM lake.film_actor;
```

Дополнительно проверьте транзакционные таблицы:

```sql
SELECT count() FROM lake.inventory;
SELECT count() FROM lake.rental;
SELECT count(), sum(Amount) FROM lake.payment;
```

Ожидаются 4581 единица инвентаря, 16044 аренды, 16049 платежей и сумма `67416.51`.

## 9. Исследовать Delta history, движки, партиции и план запроса

Откройте `infrastructure/clickhouse/practice_5/02_storage_and_changes.sql` и выполняйте его блоками. Не запускайте весь файл одним выделением: после каждого смыслового блока сначала прочитайте результат.

### Связь с лекцией по моделированию

В лекции физическая модель была описана как реализация логической модели в конкретной СУБД: на этом уровне появляются точные типы, индексы и партиции. Широкая таблица OBT рассматривалась как подходящая форма конечной витрины для колоночной СУБД, в том числе ClickHouse. Подробный выбор движка, ключа сортировки и ключа партиционирования в лекции не отрабатывался, поэтому в этой практике эти решения разбираются с нуля.

`analytics.rental_sales` продолжает эту идею: четыре Core-таблицы заранее объединяются в широкую локальную витрину. Delta Lake остаётся источником истины, а ClickHouse отвечает за быстрое аналитическое чтение.

### История Delta через ClickHouse

Delta Lake хранит версии в каталоге `_delta_log`. Файлы называются `00000000000000000000.json`, `00000000000000000001.json` и далее. Номер файла является номером версии. Внутри находятся отдельные JSON-строки действий: `commitInfo`, `add`, `remove`, `metaData` и `protocol`.

ClickHouse пока не выводит полную Delta history через обычную таблицу `system.*`. Первый запрос второго SQL-файла читает журнал функцией `s3(..., format = 'LineAsString')`, оставляет строки `commitInfo` и показывает:

- `version` — номер версии;
- `committed_at` — время фиксации;
- `operation` — тип операции, например `WRITE`;
- `mode` — режим записи, например `Overwrite`;
- `output_rows` — число записанных строк, если источник сохранил эту метрику.

История описывает операции над таблицей, а не хранит полную копию каждой версии внутри JSON. Снимок собирается из действий `add` и `remove`, которые определяют набор актуальных Parquet-файлов.

### Time travel и откат

#### Time travel в Spark

Основной инструмент работы с версиями Delta в проекте — Spark. Откройте `projects/spark/analytics/analytics_delta_versions.py`. В начале файла находятся два небольших задания:

1. `TODO 1` — выбрать полный S3-путь Core-таблицы и существующую старую версию;
2. `TODO 2` — добавить сравнение изменявшейся бизнес-колонки или выбранного ключа.

Готовая обвязка создаёт SparkSession, использует указанный в скрипте полный S3-путь, показывает историю и читает актуальный и старый snapshots. История получается командой:

```python
history = spark.sql(f"DESCRIBE HISTORY delta.`{table_path}`")
```

В результате смотрите `version`, `timestamp`, `operation`, `operationParameters` и `operationMetrics`. После этого выбранная версия читается обычным DataFrame API:

```python
historical = (
    spark.read.format("delta")
    .option("versionAsOf", VERSION_TO_READ)
    .load(table_path)
)
```

Полученный `historical` является обычным DataFrame. К нему применимы знакомые `select`, `filter`, `groupBy`, `join`, `exceptAll` и другие преобразования. Актуальная версия читается тем же кодом без `versionAsOf`.

Spark также поддерживает два альтернативных способа:

```python
# Выбрать snapshot по времени.
historical_by_time = (
    spark.read.format("delta")
    .option("timestampAsOf", "2026-10-26 12:00:00")
    .load(table_path)
)

# Прочитать версию через Spark SQL.
historical_sql = spark.sql(
    f"SELECT * FROM delta.`{table_path}` VERSION AS OF {VERSION_TO_READ}"
)
```

Для воспроизводимой учебной проверки предпочтительнее `versionAsOf`: номер версии не зависит от часового пояса и временных меток файлов.

После успешной загрузки `core/payment` откройте Airflow и запустите DAG `analytics_delta_versions`. Он выполняет `analytics_delta_versions.py` в подготовленном Spark-контейнере.

Уровень служебных сообщений Spark установлен в `WARN`. DAG передаёт драйверу файл `projects/spark/analytics/log4j2-warn.properties`, поэтому уровень применяется ещё до создания `SparkContext`. В самом скрипте он повторно фиксируется строкой:

```python
spark.sparkContext.setLogLevel("WARN")
```

Предупреждения и ошибки Spark остаются видны.

Собственные сообщения выводятся через стандартный `logging` с префиксом `[COURSE]`, а табличные результаты — через `DataFrame.show()`. Оба вида вывода попадают в лог задачи `analytics_delta_versions` в Airflow. Ищите в логе блоки:

```text
[COURSE] WARNING История операций:
[COURSE] WARNING Метрики snapshot версии 0:
[COURSE] WARNING Метрики актуального snapshot:
```

Между сообщениями должны находиться таблица истории и две таблицы `show()` с метками выбранной версии и `latest`. Предупреждения самого Spark также останутся видны; его многочисленные информационные сообщения уровня `INFO` будут скрыты. В JSON-логе Airflow оболочка `DockerOperator` может помечать принятую строку полем `"level":"info"`; фактический уровень и текст Spark находятся внутри поля `event`.

#### Быстрое чтение версии в ClickHouse

Если нужно только быстро выполнить SQL-проверку, сравнить агрегаты или найти версию перед откатом, отдельное Spark-преобразование необязательно. Настройка `delta_lake_snapshot_version` позволяет ClickHouse прочитать тот же снимок непосредственно из S3:

```sql
SELECT count(), sum(Amount)
FROM deltaLake(
    cloudru_s3,
    url = 'https://s3.cloud.ru/de-course-bucket/core/payment/'
)
SETTINGS delta_lake_snapshot_version = 0;
```

Spark `versionAsOf` и ClickHouse `delta_lake_snapshot_version` выполняют time travel только для чтения. Оба варианта не меняют актуальную таблицу:

| Инструмент | Когда использовать |
|---|---|
| Spark `versionAsOf`, `timestampAsOf` или `VERSION AS OF` | Версия нужна внутри pipeline, DataFrame-преобразования, повторной обработки или подготовки восстановления |
| ClickHouse `delta_lake_snapshot_version` | Нужна быстрая интерактивная SQL-проверка или сравнение агрегатов без отдельной Spark job |

После нескольких одинаковых запусков количество строк может совпасть во всех версиях. Тогда сравнивайте не только `count()`, но и конкретные значения или контрольную сумму изменявшихся колонок.

#### Настоящий откат

Настоящий откат создаёт новую актуальную версию, содержимое которой соответствует выбранной старой версии. Его выполняет владелец Delta-таблицы через Spark/Delta, а не запрос чтения ClickHouse. В нашем окружении можно использовать Spark SQL:

```python
payment_path = "s3a://de-course-bucket/core/payment"
spark.sql(
    f"RESTORE TABLE delta.`{payment_path}` TO VERSION AS OF 0"
).show(truncate=False)
```

Не выполняйте `RESTORE` на общей или единственной рабочей таблице только ради демонстрации. Сначала определите ошибочную и целевую версии, проверьте старый snapshot через ClickHouse, затем согласуйте восстановление. `RESTORE` не стирает историю: Delta добавляет новый commit. Старую версию нельзя восстановить, если нужные файлы уже удалены `VACUUM` или журнал вышел за срок хранения.

ClickHouse 26.3 также содержит настройки `delta_lake_snapshot_start_version` и `delta_lake_snapshot_end_version` для Change Data Feed. Они работают только для Delta-таблицы, у которой заранее включено свойство `delta.enableChangeDataFeed`. В текущих учебных таблицах оно не включено, поэтому CDF не является обязательной частью практики.

### Для чего нужен движок таблицы

Движок определяет, где лежат данные, как ClickHouse их читает, объединяет и изменяет. В этой работе встречаются три разных роли:

| Движок | Роль в проекте | Когда выбирать |
|---|---|---|
| `DeltaLake` | Внешняя таблица поверх Delta в S3 | Источник остаётся в lakehouse, локальная копия не нужна |
| `MergeTree` | Основная локальная аналитическая таблица | Факты, события и витрины с обычными вставками |
| `ReplacingMergeTree(version)` | Хранение нескольких версий строки с последующим схлопыванием | Повторные загрузки, upsert-подобный поток и CDC |
| `SummingMergeTree` | Суммирование числовых колонок при merge | Простые аддитивные агрегаты с заранее понятной семантикой |
| `AggregatingMergeTree` | Хранение состояний агрегатных функций | Предагрегации и materialized view с `AggregateFunction` |
| `CollapsingMergeTree` и `VersionedCollapsingMergeTree` | Схлопывание пар состояний по знаку и версии | Специализированные потоки изменений; для первого знакомства избыточны |
| `Distributed` | Маршрутизация запросов к локальным таблицам шарда | Кластер; сам по себе не заменяет локальный движок хранения |

Выбор движка является частью физической модели. Он должен следовать из характера загрузки и запросов, а не из названия практики или привычки использовать один движок везде.

### Parts и партиции

`MergeTree` записывает каждый `INSERT` в один или несколько неизменяемых parts. Фоновые merge объединяют небольшие parts внутри одной партиции. Parts из разных партиций не объединяются.

Витрина использует:

```sql
PARTITION BY toYYYYMM(PaymentDate)
ORDER BY (PaymentDate, PaymentId)
```

Эти выражения решают разные задачи:

- `PARTITION BY` группирует parts для управления жизненным циклом и позволяет целиком отсоединять, заменять или удалять диапазон данных;
- `ORDER BY` задаёт физическую сортировку строк внутри parts и основу разреженного первичного индекса;
- `PRIMARY KEY`, если он не указан отдельно, совпадает с `ORDER BY`;
- ни `PARTITION BY`, ни `ORDER BY` не обеспечивают уникальность.

Месячная партиция подходит для учебной витрины, потому что отчёты и возможные перезагрузки естественно ограничиваются месяцем. Не используйте высококардинальный ключ вроде `PaymentId`, `CustomerId` или случайного UUID: это создаст слишком много маленьких партиций и parts. Партиционирование прежде всего помогает управлять большими диапазонами данных. Ускорение запросов является дополнительным эффектом, когда фильтр действительно ограничивает partition key.

В `system.parts` смотрите:

- `partition` — идентификатор партиции;
- `name` — имя физического part;
- `level` — число стадий merge в истории part;
- `rows` и `marks` — объём строк и гранул;
- `bytes_on_disk` — размер на диске;
- `active` — участвует ли part в текущем состоянии таблицы.

### Почему это понадобится в dbt

dbt создаёт физическую таблицу по конфигурации модели. Эти параметры не должны оставаться неявными:

```sql
{{ config(
    materialized = 'table',
    engine = 'MergeTree()',
    partition_by = 'toYYYYMM(PaymentDate)',
    order_by = '(PaymentDate, PaymentId)'
) }}
```

При переходе к dbt тот же выбор будет находиться рядом с SQL-моделью: `engine` определит движок, `partition_by` — единицу управления данными, `order_by` — сортировку и разреженный индекс. Для incremental-модели стратегия `insert_overwrite` потребует `partition_by`, потому что dbt заменяет затронутые партиции целиком.

### Анализатор и `EXPLAIN`

До выполнения запроса ClickHouse проходит несколько стадий: разбирает SQL, разрешает имена и типы, строит логический план, затем физический pipeline. Семейство `EXPLAIN` позволяет увидеть эти решения без полного выполнения тяжёлого запроса.

Во втором SQL-файле один запрос рассматривается четырьмя способами:

| Команда | Что показывает | На что смотреть |
|---|---|---|
| `EXPLAIN SYNTAX` | Нормализованный SQL после синтаксических преобразований | Не изменился ли смысл выражений и фильтров |
| `EXPLAIN ESTIMATE` | Оценку выбранных parts, строк и marks | Насколько чтение меньше всей таблицы |
| `EXPLAIN indexes = 1` | Работу `MinMax`, `Partition`, `PrimaryKey` и skipping indexes | Отношения `Parts: выбранные/все` и `Granules: выбранные/все` |
| `EXPLAIN PIPELINE` | Физические процессоры и потоки выполнения | `ReadFromMergeTree`, агрегацию, `Resize` и степень параллельности |

Для июльского диапазона ожидается, что `Partition` оставит одну месячную партицию, а `PrimaryKey` уточнит диапазон гранул внутри выбранного part. Особенно проверяйте:

1. условие нужного индекса не равно просто `true`;
2. число выбранных parts меньше общего числа;
3. число выбранных granules меньше общего числа;
4. фильтр применён до дорогой агрегации или JOIN;
5. pipeline не содержит неожиданного полного чтения или лишней сортировки.

`EXPLAIN` показывает план, но не фактическое время и память завершившегося запроса. После реального запуска эти показатели можно посмотреть в `system.query_log`:

```sql
SYSTEM FLUSH LOGS;

SELECT
    event_time,
    query_duration_ms,
    read_rows,
    formatReadableSize(read_bytes) AS read_bytes,
    formatReadableSize(memory_usage) AS memory
FROM system.query_log
WHERE type = 'QueryFinish'
  AND query LIKE '%analytics.rental_sales%'
ORDER BY event_time DESC
LIMIT 5;
```

### `ReplacingMergeTree` и `FINAL`

Таблица `payment_versions_demo` получает две версии одного платежа. Обычный `SELECT` может показать обе строки до фонового merge. `SELECT ... FINAL` сразу возвращает запись с максимальной версией.

Учебный `OPTIMIZE ... FINAL` принудительно объединяет parts. В рабочей системе такую операцию не запускают после каждой загрузки.

### Мутация вместо OLTP-обновления

`ALTER TABLE ... UPDATE` в `payment_mutation_demo` создаёт асинхронную мутацию и переписывает затронутый part. Состояние проверяется в `system.mutations`.

Повторяйте запрос состояния до `is_done = 1`.

## 10. Выполнить итоговую проверку

Запустите `infrastructure/clickhouse/practice_5/03_validator.sql`.

Восемь запросов `throwIf` должны вернуть нули без исключений. Затем валидатор покажет выручку по рейтингам и список созданных таблиц.

Повторно запустите DAG `sakila_lakehouse`, затем выполните:

```sql
SELECT count(), sum(Amount) FROM lake.payment;
SELECT count(), sum(Amount) FROM analytics.rental_sales;
```

`lake.payment` читает новый актуальный Delta snapshot без пересоздания внешней таблицы. Локальная витрина не обновляется автоматически: повторное выполнение второго SQL-скрипта пересоздаёт и наполняет её заново. Это различие между внешним источником и материализованной аналитической таблицей важно сохранить для следующих практик.

## Частые проблемы

### `NotImplementedError` в `raw_sakila`

Первый `TODO` ещё не выполнен. Перенесите в `read_sqlite_table` JDBC-чтение из практики 1.

### `NotImplementedError` в одной из Core-задач

Откройте указанный в логе файл `projects/spark/core/core_<таблица>.py` и заполните его `build_core`. Можно вернуть результат прежней цепочки DataFrame API или прежнего `spark.sql`; переходить на другой API не требуется.

### Ошибка чтения `film`

Сохраните из первой работы исправление `customSchema` или чтение через SQL-подзапрос с явными `CAST`.

### Ошибка доступа к S3

Проверьте `S3_CRU_KEY`, `S3_CRU_SECRET_KEY`, `S3_CRU_DEFAULT_REGION_NAME` и `S3_CRU_ENDPOINT` в `infrastructure/.env`. Не публикуйте этот файл.

### ClickHouse не находит `_delta_log`

Проверьте, что таблица записана в слой `core`, а URL в `01_attach_delta.sql` имеет вид `https://s3.cloud.ru/<бакет>/core/<таблица>/` и не содержит `*.parquet`.

### DAG не появился

Подождите цикл обработки DAG и обновите страницу. При ошибке импорта запустите `scripts/collect-diagnostics.ps1`.

### Airflow не открывает лог задачи и сообщает о `secret_key`

Обновите стенд до версии, в которой всем компонентам Airflow передаётся общий `AIRFLOW__API__SECRET_KEY`, затем повторно запустите `scripts/start.ps1 -NoBuild` и обновите страницу Airflow. Значение ключа хранится в `infrastructure/.env`; не публикуйте этот файл и не копируйте значение в методичку или скрипты.

## Официальные источники

- [Spark: JDBC data sources](https://spark.apache.org/docs/latest/sql-data-sources-jdbc.html)
- [Airflow: параметр API `secret_key`](https://airflow.apache.org/docs/apache-airflow/stable/configurations-ref.html#secret-key)
- [Spark: SQL reference](https://spark.apache.org/docs/latest/sql-ref.html)
- [Hadoop: S3A connector](https://hadoop.apache.org/docs/stable/hadoop-aws/tools/hadoop-aws/index.html)
- [Delta Lake: transaction log](https://docs.delta.io/delta-faq/)
- [Delta Lake: history и RESTORE](https://docs.delta.io/delta-utility/)
- [Delta Lake: time travel и сроки хранения версий](https://docs.delta.io/delta-batch/)
- [Cloud.ru Object Storage: начало работы](https://cloud.ru/docs/s3e/ug/topics/quickstart)
- [ClickHouse: обзор табличных движков](https://clickhouse.com/docs/engines/table-engines)
- [ClickHouse: DeltaLake table engine](https://clickhouse.com/docs/engines/table-engines/integrations/deltalake)
- [ClickHouse: MergeTree](https://clickhouse.com/docs/engines/table-engines/mergetree-family/mergetree)
- [ClickHouse: ключ партиционирования MergeTree](https://clickhouse.com/docs/engines/table-engines/mergetree-family/custom-partitioning-key)
- [ClickHouse: ReplacingMergeTree](https://clickhouse.com/docs/engines/table-engines/mergetree-family/replacingmergetree)
- [ClickHouse: SummingMergeTree](https://clickhouse.com/docs/engines/table-engines/mergetree-family/summingmergetree)
- [ClickHouse: AggregatingMergeTree](https://clickhouse.com/docs/engines/table-engines/mergetree-family/aggregatingmergetree)
- [ClickHouse: CollapsingMergeTree](https://clickhouse.com/docs/engines/table-engines/mergetree-family/collapsingmergetree)
- [ClickHouse: VersionedCollapsingMergeTree](https://clickhouse.com/docs/engines/table-engines/mergetree-family/versionedcollapsingmergetree)
- [ClickHouse: Distributed](https://clickhouse.com/docs/engines/table-engines/special/distributed)
- [ClickHouse: EXPLAIN](https://clickhouse.com/docs/sql-reference/statements/explain)
- [ClickHouse: system.query_log](https://clickhouse.com/docs/operations/system-tables/query_log)
- [ClickHouse и dbt: материализации и настройки моделей](https://clickhouse.com/docs/integrations/dbt/materializations)
- [ClickHouse: mutations](https://clickhouse.com/docs/guides/developer/mutations)
