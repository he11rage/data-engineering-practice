from __future__ import annotations

from airflow.sdk import Asset


# Логический контракт готовности, а не адрес с реквизитами доступа.
# Схема x-course используется для учебного Asset без требований S3-провайдера.
SAKILA_CORE_VERIFIED = Asset(
    uri="x-course://sakila/core/verified",
    name="sakila_core_verified",
)

# Отдельный контракт учебного прогона: данные S3 при нём не обновляются.
SAKILA_CORE_SIMULATED = Asset(
    uri="x-course-demo://sakila/core/simulated",
    name="sakila_core_simulated",
)


def core_table_asset(table_name: str) -> Asset:
    """Возвращает контракт успешного обновления одной реальной Core-таблицы."""
    return Asset(
        uri=f"x-course://sakila/core/table/{table_name}",
        name=f"sakila_core_{table_name}_updated",
    )


def simulated_core_table_asset(table_name: str) -> Asset:
    """Возвращает отдельный контракт учебного обновления одной Core-таблицы."""
    return Asset(
        uri=f"x-course-demo://sakila/core/table/{table_name}",
        name=f"sakila_core_{table_name}_simulated",
    )
