
from __future__ import annotations

import logging

from datetime import datetime, timedelta, timezone
from pathlib import Path

from airflow.sdk import (
    dag,
    task,
    Param,
    get_current_context
)

from plugins.db.settings import Settings
from plugins.db.migrations import MigrationEngine


logger = logging.getLogger(__name__)


DAGS_DIR = Path(__file__).resolve().parent

MIGRATIONS_DIR = (
    DAGS_DIR
    / "deployment"
    / "sql"
    / "migrations"
)


@dag(
    dag_id="deployment_lakehouse",
    description=(
        "Deploy and migrate Lakehouse infrastructure"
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
        "execution_timeout": timedelta(hours=1)
    },
    params={
        "dry_run": Param(
            default=True,
            type="boolean",
            description=(
                "Validate and list pending migrations "
                "without applying them"
            )
        )
    },
    tags=[
        "deployment",
        "lakehouse",
        "infrastructure"
    ]
)
def deployment_lakehouse():

    @task(
        task_id="deploy_lakehouse",
        do_xcom_push=True
    )
    def deploy():

        context = get_current_context()

        dry_run = context["params"]["dry_run"]

        run_id = context["run_id"]

        settings = Settings()

        engine = MigrationEngine(
            migrations_dir=MIGRATIONS_DIR,
            settings=settings,
            control_schema="control"
        )

        result = engine.run(
            airflow_run_id=run_id,
            dry_run=dry_run
        )

        logger.info(
            "Deployment result: %s",
            result
        )

        return result

    deploy()


deployment_lakehouse()
