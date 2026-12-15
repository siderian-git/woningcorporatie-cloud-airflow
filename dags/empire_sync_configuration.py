
from __future__ import annotations

import logging

from datetime import datetime, timedelta, timezone

from airflow.sdk import (
    dag,
    task,
    Param,
    get_current_context
)

from plugins.db.settings import Settings

from plugins.ingest.empire_configuration import (
    EmpireConfigurationEngine
)


logger = logging.getLogger(__name__)


@dag(
    dag_id="empire_sync_configuration",
    description=(
        "Synchronize Empire companies, endpoints "
        "and ingestion configuration"
    ),
    schedule=None,
    start_date=datetime(
        2026, 1, 1,
        tzinfo=timezone.utc
    ),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    is_paused_upon_creation=False,
    default_args={
        "owner": "platform",
        "retries": 0,
        "execution_timeout": timedelta(hours=6)
    },
    params={
        "dry_run": Param(
            default=True,
            type="boolean"
        ),
        "companies_only": Param(
            default=False,
            type="boolean"
        ),
        "company_id": Param(
            default=None,
            type=["null", "string"]
        ),
        "endpoint": Param(
            default=None,
            type=["null", "string"]
        )
    },
    tags=[
        "empire",
        "configuration",
        "lakehouse"
    ]
)
def empire_sync_configuration():

    @task(
        task_id="synchronize_configuration",
        do_xcom_push=True
    )
    def synchronize():

        context = get_current_context()

        params = context["params"]

        engine = EmpireConfigurationEngine(
            settings=Settings(),
            dry_run=params["dry_run"]
        )

        result = engine.run(
            company_id=params["company_id"],
            endpoint_name=params["endpoint"],
            companies_only=params["companies_only"],
            validate_watermarks=True
        )

        logger.info(
            "Synchronization result: %s",
            result
        )

        return result

    synchronize()


empire_sync_configuration()
