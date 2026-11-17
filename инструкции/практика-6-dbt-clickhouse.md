# Практическая работа 6. Витрина ClickHouse под управлением dbt

## Цель и результат

В практике 5 витрина `analytics.rental_sales` создавалась вручную. Теперь её построением будет управлять dbt: источники и зависимости станут частью проекта, а проверки будут запускаться вместе с моделью.

После выполнения:

- Core-таблицы `lake.*` описаны как dbt sources;
- зависимости моделей заданы через `ref`;
- `analytics.rental_sales` сохраняет гранулярность «одна строка на платёж»;
- движок, партиционирование и сортировка выбраны и объяснены;
- полный и частичный расчёт запускаются командами dbt;
- data tests проверяют схему, контрольные показатели, связи и физическую организацию.

Перед началом работы должен быть запущен стенд, включая ClickHouse. Airflow в шагах этой практики не используется.

## Материалы

| Путь | Назначение |
|---|---|
| `projects/dbt/profiles.yml` | Подключение dbt к ClickHouse |
| `projects/dbt/models/sources/sakila.yml` | Описание Core-источников |
| `projects/dbt/models/staging/stg_payment.sql` | Staging-модель платежей |
| `projects/dbt/models/marts/rental_sales.sql` | Заготовка витрины с `TODO` |
| `projects/dbt/models/marts/marts.yml` | Описания и стандартные data tests |
| `projects/dbt/tests/` | Предметные SQL-тесты витрины |
| `projects/dbt/macros/recalculation_window.sql` | Макрос диапазона пересчёта |

Папка `models/marts` группирует модели проекта, но сама не определяет схему ClickHouse. Целевая схема явно задана в `projects/dbt/profiles.yml`:

```yaml
schema: analytics
```

Эта настройка применяется к создаваемым dbt-моделям, поэтому витрина получает имя `analytics.rental_sales`, а staging-модель — `analytics.stg_payment`. Для Core-источников схема `lake` указана отдельно в `models/sources/sakila.yml`.

## 1. Проверить подключение dbt

Из корня проекта вычислите абсолютный путь, который требуется общей Compose-конфигурации:

```powershell
$env:COURSE_HOST_ROOT = (Resolve-Path '.').Path
```

Проверьте профиль dbt и соединение с уже работающим ClickHouse:

```powershell
docker compose -f infrastructure/compose.yaml `
  --env-file infrastructure/.env `
  --profile tools run --rm dbt debug
```

Ожидаемый итог — `All checks passed!`. Команда создаёт одноразовый контейнер dbt; Airflow для неё не нужен.

## 2. Разобрать `source` и `ref`

Посмотрите цепочку будущей витрины:

```powershell
docker compose -f infrastructure/compose.yaml --env-file infrastructure/.env `
  --profile tools run --rm dbt ls --select +rental_sales
```

- `source('lake', 'payment')` ссылается на внешнюю Core-таблицу, описанную в YAML;
- `ref('stg_payment')` ссылается на другую dbt-модель;
- dbt использует эти ссылки, чтобы определить порядок построения объектов и тестов;
- знак `+` перед `rental_sales` добавляет её родительские модели.

В `stg_payment` обязательные поля приводятся к non-null типам. Это нужно перед использованием даты и идентификатора в физических ключах ClickHouse. Тесты `not_null` проверяют, что такое преобразование соответствует данным.

## 3. Исследовать данные

Перед выбором физической организации посмотрите диапазон дат и гранулярность источника:

```sql
SELECT
    min(PaymentDate) AS min_date,
    max(PaymentDate) AS max_date,
    count() AS rows,
    uniqExact(PaymentId) AS payments
FROM lake.payment;
```

Сравните несколько вариантов группировки дат и ответьте:

1. Сколько партиций получится?
2. Какие запросы смогут отсечь ненужные партиции?
3. Какой объём данных придётся заменять при частичном пересчёте?
4. Не станет ли партиция слишком маленькой при росте данных?

## 4. Завершить JOIN витрины

Откройте `projects/dbt/models/marts/rental_sales.sql` и выполните `TODO 2`.

Нужно определить:

- связи `payment → rental → inventory → film`;
- типы JOIN, сохраняющие все платежи;
- обработку пяти платежей без `RentalId`;
- способ сохранить одну строку на `PaymentId` без завышения суммы.

Замените временные `NULL` связанными атрибутами. Каждой выходной колонке задайте явный alias: ClickHouse может сохранить квалифицированное имя вроде `r.InventoryId`, если alias отсутствует.

## 5. Выбрать движок и физические ключи

В `TODO 1` добавьте в `config` выбранные `engine` и `partition_by`, а временный `order_by='tuple()'` замените итоговым ключом.

При выборе движка подумайте:

- нужна ли таблице замена или хранение нескольких версий одной строки;
- поддерживает ли движок партиции и сортировку;
- требуется ли дополнительная логика чтения актуальной версии;
- сочетается ли движок со стратегией `insert_overwrite`.

Data test принимает движки семейства MergeTree, потому что в этой работе используются parts, партиции, сортировка и замена партиций. Конкретный вариант семейства выберите и объясните самостоятельно.

Для `partition_by` оцените размер и число партиций, а для `order_by` — будущие фильтры запросов. Не используйте `PaymentId` как партицию: уникальный идентификатор создаст слишком много мелких партиций.

`unique_key` с `insert_overwrite` в закреплённом `dbt-clickhouse 1.10.2` не используется: стратегия заменяет партиции целиком. Уникальность `PaymentId` проверяется data test.

Добавьте рядом с конфигурацией короткий комментарий с обоснованием выбора.

## 6. Сравнить `dbt run`, `dbt test` и `dbt build`

### `dbt run`

`dbt run` строит выбранные модели, но не запускает их data tests.

Первый запуск должен полностью заменить ручную таблицу из практики 5:

```powershell
docker compose -f infrastructure/compose.yaml `
  --env-file infrastructure/.env `
  --profile tools run --rm dbt run `
  --full-refresh --select +rental_sales
```

`--full-refresh` заставляет dbt пересоздать incremental-модель целиком. Без него существующая `analytics.rental_sales` считалась бы уже инициализированной.

### Как работают dbt-тесты

В проекте используются два вида data tests.

Стандартные тесты записаны в YAML:

- `not_null` ищет строки с `NULL`;
- `unique` ищет повторяющиеся `PaymentId`.

Предметные тесты находятся в `projects/dbt/tests/` и являются обычными SQL-запросами:

- `rental_sales_control_totals.sql` проверяет количество строк, сумму и пять платежей без аренды;
- `rental_sales_relationships.sql` возвращает строки с потерянными связями;
- `rental_sales_storage.sql` проверяет выбранный движок, наличие ключей и то, что данные разделены более чем на одну партицию.

Правило одинаково для всех data tests: запрос должен вернуть **ноль строк**. Каждая возвращённая строка считается нарушением, и тест получает статус `FAIL`.

Запустите тесты уже построенных моделей:

```powershell
docker compose -f infrastructure/compose.yaml --env-file infrastructure/.env `
  --profile tools run --rm dbt test --select +rental_sales
```

### `dbt build`

`dbt build` выполняет выбранный граф целиком: строит модели и затем запускает связанные тесты в правильном порядке. Если проверка важного промежуточного объекта не проходит, зависимые шаги могут быть пропущены.

То есть две предыдущие команды можно объединить:

```powershell
docker compose -f infrastructure/compose.yaml `
  --env-file infrastructure/.env `
  --profile tools run --rm dbt build `
  --full-refresh --select +rental_sales
```

Повторять её сразу после успешных `run` и `test` не обязательно. Далее используйте `build`, чтобы изменение модели и проверки выполнялись одной командой.

## 7. Реализовать макрос диапазона

Откройте `projects/dbt/macros/recalculation_window.sql` и выполните `TODO 3`.

Макрос похож на небольшую функцию: dbt вызывает его до отправки SQL в ClickHouse и подставляет полученный текст в запрос.

Команда запуска передаёт две даты:

- `period_start` — с какой даты пересчитывать;
- `period_end` — до какой даты пересчитывать.

При значениях `2005-07-01` и `2005-08-01` вызов для `PaymentDate` должен сформировать условие со следующим смыслом:

```sql
PaymentDate >= toDate('2005-07-01')
AND PaymentDate < toDate('2005-08-01')
```

Начальная дата входит в диапазон, конечная — нет. Поэтому соседние периоды не пересекаются.

Чтение переменных и проверка их порядка уже находятся в заготовке. Замените завершающую ошибку сравнением `column_name` с `period_start` и `period_end`.

Макрос вызывается внутри `is_incremental()`:

- при `--full-refresh` условие не добавляется и читаются все строки;
- при следующем запуске добавляется фильтр выбранного диапазона.

Диапазон должен покрывать партиции целиком. Если выбрать только часть партиции, `insert_overwrite` заменит полную старую партицию неполным новым результатом.

## 8. Выполнить частичный расчёт

Подставьте границы, согласованные с вашим `partition_by`:

```powershell
docker compose -f infrastructure/compose.yaml `
  --env-file infrastructure/.env `
  --profile tools run --rm dbt build `
  --select rental_sales `
  --vars '{"period_start": "<начало>", "period_end": "<конец>"}'
```

Здесь используется `build`, поэтому после изменения выбранных партиций автоматически запускаются все тесты `rental_sales`.

Проверьте активные parts:

```sql
SELECT
    partition,
    count() AS active_parts,
    sum(rows) AS rows
FROM system.parts
WHERE database = 'analytics'
  AND table = 'rental_sales'
  AND active
GROUP BY partition
ORDER BY partition;
```

После корректного частичного запуска общие количество строк и сумма остаются прежними, а заменяются только выбранные партиции.

Автоматический тест не задаёт максимальное число партиций. Оцените результат самостоятельно: сопоставьте число и размер parts с выбранной гранулярностью, объёмом данных и предполагаемыми запросами.

## 9. Открыть граф готового проекта

После успешного `dbt build` сгенерируйте документацию и запустите локальный интерфейс dbt Docs:

```powershell
docker compose -f infrastructure/compose.yaml `
  --env-file infrastructure/.env `
  --profile tools run --rm `
  -p 8081:8081 `
  --entrypoint sh dbt -lc `
  'dbt parse && dbt docs generate --no-compile && dbt docs serve --host 0.0.0.0 --port 8081'
```

`dbt parse` собирает описание моделей и их зависимостей. Затем `dbt docs generate --no-compile` создаёт каталог для сайта, не компилируя incremental-модель повторно и поэтому не требуя `period_start` и `period_end`.

Откройте <http://localhost:8081> и найдите модель `rental_sales`. Чтобы открыть Lineage Graph, нажмите синюю кнопку графа в правом нижнем углу страницы. Ссылка `Depends On` в описании модели показывает зависимости списком, но не открывает сам граф.

Сначала откроется панель с ближайшими связями модели. Чтобы развернуть граф целиком, нажмите `Expand` в правом верхнем углу этой панели. В готовом графе должны быть видны:

- `source lake.payment → stg_payment → rental_sales`;
- sources `lake.rental`, `lake.inventory` и `lake.film`, ведущие напрямую в `rental_sales`;
- тесты и документация выбранных объектов.

`source()` и `ref()` компилируются в обычные имена таблиц, но одновременно регистрируют связи в проекте. Если написать в модели только `lake.payment` или `analytics.stg_payment`, ClickHouse выполнит запрос, однако dbt не увидит зависимость. Такая таблица не появится как связанный узел графа, а выбор `+rental_sales` не сможет автоматически найти её как родителя.

Граф позволяет ответить на практические вопросы: откуда пришли данные, какие модели нужно построить раньше и что может измениться при правке источника или промежуточной модели.

Для остановки dbt Docs нажмите `Ctrl+C`. Параметр `--rm` после этого удалит только временный контейнер документации; таблицы ClickHouse сохранятся.

## Что должно быть в результате

- завершённые JOIN и стабильный набор колонок;
- обоснованные `engine`, `partition_by` и `order_by`;
- реализованный макрос диапазона;
- успешные `dbt run` и `dbt test`;
- успешный частичный `dbt build` по полным партициям;
- граф готового проекта в dbt Docs.

## Частые проблемы

### `Table lake.payment does not exist`

Core-таблицы не подключены после практики 5. Повторно выполните её шаг создания `lake.*`.

### Частичный запуск сообщает `Завершите TODO 3`

Замените завершающую ошибку в `recalculation_window.sql` на SQL-условие диапазона.

### После частичного запуска стало меньше строк

Диапазон захватил часть партиции. Выполните `dbt run --full-refresh`, затем выберите границы полных партиций.

### Страница dbt Docs не открывается

Не закрывайте окно с командой: пока сайт работает, в нём должно оставаться сообщение `Press Ctrl+C to exit`. Откройте адрес, указанный в выводе: <http://localhost:8081>.

Если команда завершилась и вернула приглашение PowerShell, сайт уже не запущен. Посмотрите ошибку выше в выводе и повторите команду после её исправления.

### dbt сообщает, что версия 1.10.23 deprecated

Это предупреждение закреплённой версии стенда, а не ошибка модели. Не обновляйте `dbt-core` отдельно от адаптера во время практики.

## Официальные источники

- [dbt: команды run, test и build](https://docs.getdbt.com/reference/dbt-commands)
- [dbt: data tests](https://docs.getdbt.com/docs/build/data-tests)
- [dbt: sources](https://docs.getdbt.com/docs/build/sources)
- [dbt: ref](https://docs.getdbt.com/reference/dbt-jinja-functions/ref)
- [dbt: incremental models](https://docs.getdbt.com/docs/build/incremental-models)
- [dbt: Jinja и macros](https://docs.getdbt.com/docs/build/jinja-macros)
- [ClickHouse: материализации dbt-clickhouse](https://clickhouse.com/docs/integrations/data-ingestion/etl-tools/dbt/materializations)
