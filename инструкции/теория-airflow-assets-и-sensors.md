# Теория: Airflow Assets и Sensors

## Зачем нужны два механизма

Assets и Sensors помогают связать процессы, но отвечают на разные вопросы:

- **Asset:** «Какие данные успешно обновились и какие потребители теперь можно запустить?»
- **Sensor:** «Наступило ли условие, которого уже созданная задача должна дождаться?»

Asset ориентирован на данные и создаёт новый consumer DAG Run. Sensor является задачей внутри уже созданного DAG Run и ждёт файл, время, запись, состояние другого DAG или другое проверяемое условие.

## Asset и Asset Event

Asset — логическое описание данных. Его идентичность задаёт URI:

```python
from airflow.sdk import Asset

orders_asset = Asset(
    uri="x-course://warehouse/core/table/orders",
    name="core_orders_updated",
)
```

Airflow не переносит через Asset содержимое таблицы. URI связывает producer и consumer, а данные остаются в S3, базе или другом хранилище.

Задача producer объявляет Asset в `outlets`. После её успешного завершения Airflow создаёт Asset Event:

```python
@task(outlets=[orders_asset])
def build_orders() -> None:
    # Расчёт и запись orders выполняются этой же задачей.
    ...
```

При состояниях `failed` и `skipped` обычное outlet-событие не создаётся. Наличие события означает только выполненный producer-контракт. Оно не доказывает качество данных, если producer не выполнял соответствующие проверки.

URI и metadata события хранятся в metadata database в открытом виде. В них нельзя помещать пароли, S3-ключи, токены и персональные пути.

## Гранулярность Asset

Гранулярность должна соответствовать независимости потребителей.

Один Asset всего слоя удобен потребителю, которому нужен полностью рассчитанный и проверенный слой. Он слишком груб для витрины, использующей только часть таблиц: такая витрина будет без необходимости ждать остальные данные.

В учебном проекте используются два уровня:

| Уровень | Что означает событие | Кто может ждать |
|---|---|---|
| Asset отдельной таблицы | задача таблицы успешно записала результат | витрина, использующая эту таблицу |
| Asset полного слоя | рассчитаны все таблицы и успешно завершена общая проверка | проверка или выгрузка всего слоя |

Слишком крупный Asset увеличивает задержку и связывает независимые процессы. Слишком мелкие Assets усложняют граф, историю событий и обработку большого числа входов. Выбирать нужно минимальную устойчивую единицу данных, готовность которой имеет отдельный смысл для потребителей.

## Расписание по одному и нескольким Assets

Один Asset запускает consumer после его нового события:

```python
with DAG(
    dag_id="example_consumer",
    schedule=[orders_asset],
    ...,
):
    ...
```

Список нескольких Assets означает AND. После предыдущего consumer-run каждый элемент списка должен получить хотя бы одно новое событие:

```python
schedule=[orders_asset, customers_asset, products_asset]
```

Если `orders` обновился дважды, а `products` ещё не обновился, consumer не запускается. После появления событий всех обязательных входов создаётся один DAG Run.

Для составных условий можно использовать выражения:

```python
schedule=(asset_a & asset_b)       # нужны оба
schedule=(asset_a | asset_b)       # достаточно любого
schedule=(asset_a | (asset_b & asset_c))
```

OR нужен только когда любой из входов действительно позволяет выполнить корректный расчёт. Использовать OR ради более быстрого запуска нельзя, если витрине нужны все источники.

## Что получает consumer

`triggering_asset_events` содержит события, участвовавшие в запуске. Для каждого события доступны URI, metadata и `source_dag_run` исходного producer:

```python
@task(inlets=input_assets)
def show_sources(triggering_asset_events=None) -> None:
    if not triggering_asset_events:
        print("Ручной запуск не содержит Asset Events")
        return

    for asset, events in triggering_asset_events.items():
        event = events[-1]
        print(asset.uri, event.source_dag_run.run_id)
```

При нескольких Assets события могут прийти от разных producer-runs и даже разных DAG. Consumer сам решает, обрабатывать ли последнее событие, весь накопленный интервал или другую комбинацию. Asset scheduling не делает запись идемпотентной автоматически.

## Sensor

Sensor — специальный Operator, который периодически проверяет условие. Когда условие истинно, Sensor получает `success`, и его downstream-задачи продолжают выполняться. Если истёк `timeout`, Sensor обычно получает `failed`.

Типичные Sensors:

- `FileSensor` — появился файл;
- `ExternalTaskSensor` — завершилась задача или группа задач другого DAG для согласованного интервала;
- `SqlSensor` — запрос вернул ожидаемый результат;
- `TimeSensor` и `TimeDeltaSensor` — наступило время или прошёл интервал;
- provider-specific Sensors — объект S3, завершение внешней job и другие состояния систем.

Общая форма:

```python
wait_for_condition = SomeSensor(
    task_id="wait_for_condition",
    poke_interval=60,
    timeout=60 * 60,
    mode="reschedule",
)
```

Основные параметры:

| Параметр | Назначение |
|---|---|
| `poke_interval` | пауза между проверками |
| `timeout` | максимальное общее время ожидания |
| `mode="poke"` | Sensor всё ожидание занимает worker slot |
| `mode="reschedule"` | между проверками освобождает worker slot |
| `soft_fail=True` | по timeout получает `skipped`, а не `failed` |
| `exponential_backoff=True` | постепенно увеличивает интервал проверок |

Для ожидания в минуты и часы обычно разумнее `reschedule`. `poke` подходит короткому ожиданию с частыми проверками, когда важна минимальная задержка и worker slot не является дефицитным.

## Deferrable Sensor

Deferrable Sensor передаёт ожидание компоненту triggerer и не занимает worker slot. Это эффективно для большого числа долгих ожиданий, но требует:

- Sensor или Operator с поддержкой `deferrable=True`;
- запущенный Airflow triggerer;
- корректно установленный provider.

В текущем учебном Compose triggerer не запущен, поэтому примеры практики должны использовать Assets либо `mode="reschedule"`. Добавлять deferrable Sensors без инфраструктурного шага нельзя.

## ExternalTaskSensor — особый случай

`ExternalTaskSensor` ждёт состояние конкретного DAG, task или task group для согласованной logical date. Он полезен, когда зависимость относится именно к выполнению процесса, а не к повторно используемому объекту данных.

```python
from airflow.providers.standard.sensors.external_task import ExternalTaskSensor

wait_for_external_task = ExternalTaskSensor(
    task_id="wait_for_external_task",
    external_dag_id="upstream_pipeline",
    external_task_id="prepare_result",
    allowed_states=["success"],
    failed_states=["failed", "skipped"],
    mode="reschedule",
    poke_interval=60,
    timeout=60 * 60,
)
```

Он сильнее связывает consumer с именем и календарём upstream-DAG. Если несколько независимых потребителей ждут одни данные, предметный Asset обычно устойчивее.

## Как выбрать

| Ситуация | Лучше Asset | Лучше Sensor |
|---|:---:|:---:|
| Airflow управляет producer и знает момент успешной записи данных | да | нет |
| Одни данные используют несколько независимых DAG | да | редко |
| Consumer должен создаваться только после готовности данных | да | нет |
| DAG Run уже создан и внутри него нужно дождаться условия | нет | да |
| Внешняя система не умеет отправлять событие в Airflow | возможно через bridge | да |
| Нужно ждать конкретную task другого DAG для того же интервала | возможно | да, `ExternalTaskSensor` |
| Нужно ждать появления файла или строки, которые никто не публикует как Asset | нет | да |
| Нужны AND/OR-зависимости между наборами данных | да | возможно, но громоздко |
| Нужно явно получить timeout задачи ожидания | косвенно | да |

Короткое правило:

1. Если зависимость формулируется как «данные X обновились» и producer под контролем Airflow — начинайте с Asset.
2. Если зависимость формулируется как «проверяй внешнее условие, пока оно не наступит» — начинайте с Sensor.
3. Если Sensor обнаруживает внешние данные, нужные многим потребителям, рассмотрите гибрид: Sensor объявляет обнаруженные данные в `outlets`, а потребители подписываются на этот Asset.

## Примеры выбора

### Витрина продаж

Producer сам знает, когда записаны заказы, клиенты и товары. Эти данные могут понадобиться нескольким витринам. Выбор: отдельные Assets входов и AND-расписание consumer.

### Ежедневный файл партнёра в S3

Партнёр загружает файл вне Airflow и не вызывает API. Нужно дождаться ключа с конкретной датой и завершить ожидание по timeout. Выбор: S3 Sensor в `reschedule` либо deferrable-режиме при наличии triggerer.

Если после появления файла его используют несколько DAG, первый pipeline может проверить файл и опубликовать предметный Asset. Дальнейшие потребители уже не должны каждый независимо опрашивать S3.

### Недельный отчёт ждёт ежедневный DAG

Если отчёту нужны данные как контракт независимо от имени upstream-задачи — Asset. Если требуется успех конкретной task за конкретную logical date и важна связь clearing между DAG — `ExternalTaskSensor` и при необходимости `ExternalTaskMarker`.

### Запуск не раньше 06:00

Если DAG Run уже создан, но одна ветвь должна продолжиться после времени — `TimeSensor`. Если весь DAG должен создаваться в 06:00, проще обычное cron-расписание, а не Sensor.

### Проверка доступности внешнего API

Если API не умеет уведомлять Airflow, Sensor может периодически проверять статус с timeout и backoff. Если внешняя система умеет надёжно отправлять событие через Airflow API, можно зарегистрировать Asset Event и не выполнять polling.

## Частые ошибки

- использовать Sensor для связи двух собственных DAG, хотя producer может опубликовать Asset;
- создавать один Asset всего слоя, когда потребителям нужны независимые части;
- объявлять слишком мелкий Asset для каждого технического файла, не имеющего отдельного потребителя;
- считать outlet доказательством качества, хотя producer только завершил запись;
- использовать `mode="poke"` для многочасового ожидания;
- не задавать `timeout` и получить бесконечно ожидающую задачу;
- включать `deferrable=True` без работающего triggerer;
- связывать предметную готовность данных с хрупким `external_task_id`;
- помещать секреты в Asset URI или event metadata.

## Официальные источники

- [Airflow 3.3.1: Asset definitions](https://airflow.apache.org/docs/apache-airflow/3.3.1/authoring-and-scheduling/assets.html)
- [Airflow 3.3.1: Asset-aware scheduling](https://airflow.apache.org/docs/apache-airflow/3.3.1/authoring-and-scheduling/asset-scheduling.html)
- [Airflow 3.3.1: Sensors](https://airflow.apache.org/docs/apache-airflow/3.3.1/core-concepts/sensors.html)
- [Airflow Standard Provider: cross-DAG dependencies](https://airflow.apache.org/docs/apache-airflow-providers-standard/stable/sensors/external_task_sensor.html)
- [Airflow 3.3.1: Deferrable Operators and Triggers](https://airflow.apache.org/docs/apache-airflow/3.3.1/authoring-and-scheduling/deferring.html)
