from __future__ import annotations

import hashlib
import logging
import re

from dataclasses import dataclass
from pathlib import Path

from plugins.db.settings import Settings
from plugins.db.trino import TrinoSqlExecutor


logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class Migration:

    migration_id: str
    filename: str
    checksum: str
    sql: str


class MigrationEngine:

    FILENAME_PATTERN = re.compile(
        r"^(\d{3,})_[a-zA-Z0-9_]+\.sql$"
    )

    def __init__(
        self,
        migrations_dir: str | Path,
        settings: Settings | None = None,
        control_schema: str = "control"
    ):

        self.settings = settings or Settings()

        self.executor = TrinoSqlExecutor()

        self.migrations_dir = Path(
            migrations_dir
        ).resolve()

        self.catalog = self.settings.trino.catalog
        self.control_schema = control_schema

        self.namespace = (
            f"{self._identifier(self.catalog)}."
            f"{self._identifier(self.control_schema)}"
        )

        self.registry_table = (
            f"{self.namespace}.schema_migrations"
        )

    @staticmethod
    def _identifier(value: str) -> str:

        if not value:
            raise ValueError("Empty SQL identifier")

        return '"' + value.replace('"', '""') + '"'

    def _execute(
        self,
        sql: str,
        params: list | tuple | None = None
    ):

        return self.executor.execute(
            sql,
            settings=self.settings,
            params=params
        )

    # ==========================================
    # BOOTSTRAP
    # ==========================================

    def bootstrap(self):

        logger.info(
            "Bootstrapping migration registry: %s",
            self.registry_table
        )

        self._execute(
            f"""
            CREATE SCHEMA IF NOT EXISTS
                {self.namespace}
            """
        )

        self._execute(
            f"""
            CREATE TABLE IF NOT EXISTS
                {self.registry_table}
            (
                migration_id VARCHAR NOT NULL,
                filename VARCHAR NOT NULL,
                checksum VARCHAR NOT NULL,
                applied_at TIMESTAMP(6) WITH TIME ZONE,
                airflow_run_id VARCHAR
            )
            WITH (
                format = 'PARQUET'
            )
            """
        )

        logger.info("Bootstrap completed")

    # ==========================================
    # DISCOVER MIGRATIONS
    # ==========================================

    def discover_migrations(self) -> list[Migration]:

        if not self.migrations_dir.is_dir():

            raise FileNotFoundError(
                f"Migration directory not found: "
                f"{self.migrations_dir}"
            )

        migrations = []
        seen_ids = set()

        for path in self.migrations_dir.glob("*.sql"):

            match = self.FILENAME_PATTERN.fullmatch(
                path.name
            )

            if not match:

                raise ValueError(
                    f"Invalid migration filename: "
                    f"{path.name}"
                )

            migration_id = match.group(1)
            numeric_id = int(migration_id)

            if numeric_id in seen_ids:

                raise ValueError(
                    f"Duplicate migration ID: "
                    f"{migration_id}"
                )

            seen_ids.add(numeric_id)

            sql = path.read_text(
                encoding="utf-8"
            )

            if not sql.strip():

                raise ValueError(
                    f"Empty migration: {path.name}"
                )

            checksum = hashlib.sha256(
                sql.encode("utf-8")
            ).hexdigest()

            migrations.append(
                Migration(
                    migration_id=migration_id,
                    filename=path.name,
                    checksum=checksum,
                    sql=sql
                )
            )

        migrations.sort(
            key=lambda migration: int(
                migration.migration_id
            )
        )

        if not migrations:

            raise RuntimeError(
                "No SQL migrations discovered"
            )

        logger.info(
            "Discovered %s migrations",
            len(migrations)
        )

        return migrations

    # ==========================================
    # LOAD APPLIED MIGRATIONS
    # ==========================================

    def get_applied_migrations(self) -> dict:

        _, rows = self._execute(
            f"""
            SELECT
                migration_id,
                filename,
                checksum,
                applied_at,
                airflow_run_id
            FROM {self.registry_table}
            ORDER BY migration_id
            """
        )

        applied = {}
        seen_ids = set()

        for row in rows:

            migration_id = row[0]
            numeric_id = int(migration_id)

            if numeric_id in seen_ids:

                raise RuntimeError(
                    f"Duplicate migration registry entry: "
                    f"{migration_id}"
                )

            seen_ids.add(numeric_id)

            applied[migration_id] = {
                "filename": row[1],
                "checksum": row[2],
                "applied_at": row[3],
                "airflow_run_id": row[4]
            }

        return applied

    # ==========================================
    # VALIDATE MIGRATIONS
    # ==========================================

    def validate_migrations(
        self,
        migrations: list[Migration],
        applied: dict
    ):

        available = {
            migration.migration_id: migration
            for migration in migrations
        }

        for migration_id, record in applied.items():

            if migration_id not in available:

                raise RuntimeError(
                    f"Previously applied migration "
                    f"{migration_id} is missing from Git"
                )

            migration = available[migration_id]

            if migration.filename != record["filename"]:

                raise RuntimeError(
                    f"Migration filename changed: "
                    f"{migration_id}"
                )

            if migration.checksum != record["checksum"]:

                raise RuntimeError(
                    f"Migration checksum mismatch: "
                    f"{migration.filename}. "
                    f"Create a new migration instead."
                )

        if applied:

            highest_applied_id = max(
                int(migration_id)
                for migration_id in applied
            )

            for migration in migrations:

                if (
                    migration.migration_id not in applied
                    and int(migration.migration_id)
                    < highest_applied_id
                ):

                    raise RuntimeError(
                        f"Out-of-order migration: "
                        f"{migration.filename}"
                    )

        logger.info(
            "Migration validation completed"
        )

    # ==========================================
    # RENDER SQL
    # ==========================================

    def render_sql(self, sql: str) -> str:

        return (
            sql
            .replace(
                "{{ catalog }}",
                self._identifier(self.catalog)
            )
            .replace(
                "{{ control_schema }}",
                self._identifier(self.control_schema)
            )
            .strip()
            .removesuffix(";")
            .strip()
        )

    # ==========================================
    # REGISTER MIGRATION
    # ==========================================

    def register_migration(
        self,
        migration: Migration,
        airflow_run_id: str | None = None
    ):

        self._execute(
            f"""
            INSERT INTO {self.registry_table}
            (
                migration_id,
                filename,
                checksum,
                applied_at,
                airflow_run_id
            )
            VALUES (
                ?,
                ?,
                ?,
                current_timestamp,
                ?
            )
            """,
            params=[
                migration.migration_id,
                migration.filename,
                migration.checksum,
                airflow_run_id
            ]
        )

    # ==========================================
    # APPLY MIGRATION
    # ==========================================

    def apply_migration(
        self,
        migration: Migration,
        airflow_run_id: str | None = None
    ):

        logger.info(
            "Applying migration [%s] %s",
            migration.migration_id,
            migration.filename
        )

        sql = self.render_sql(migration.sql)

        try:

            self._execute(sql)

            self.register_migration(
                migration=migration,
                airflow_run_id=airflow_run_id
            )

        except Exception:

            logger.exception(
                "Migration failed: %s",
                migration.filename
            )

            raise

        logger.info(
            "Migration completed: %s",
            migration.filename
        )

    # ==========================================
    # RUN DEPLOYMENT
    # ==========================================

    def run(
        self,
        airflow_run_id: str | None = None,
        dry_run: bool = False
    ) -> dict:

        logger.info("Starting Lakehouse deployment")

        logger.info("Catalog: %s", self.catalog)
        logger.info("Schema: %s", self.control_schema)

        migrations = self.discover_migrations()

        if dry_run:

            _, schemas = self._execute(
                f"SHOW SCHEMAS FROM "
                f"{self._identifier(self.catalog)}"
            )

            schema_exists = any(
                row[0] == self.control_schema
                for row in schemas
            )

            registry_exists = False

            if schema_exists:

                _, tables = self._execute(
                    f"SHOW TABLES FROM {self.namespace}"
                )

                registry_exists = any(
                    row[0] == "schema_migrations"
                    for row in tables
                )

            applied = (
                self.get_applied_migrations()
                if registry_exists
                else {}
            )

        else:

            self.bootstrap()

            applied = self.get_applied_migrations()

        self.validate_migrations(
            migrations=migrations,
            applied=applied
        )

        pending = [
            migration
            for migration in migrations
            if migration.migration_id not in applied
        ]

        logger.info(
            "Previously applied migrations: %s",
            len(applied)
        )

        logger.info(
            "Pending migrations: %s",
            len(pending)
        )

        if dry_run:

            for migration in pending:

                logger.info(
                    "[DRY RUN] %s",
                    migration.filename
                )

            return {
                "status": "dry_run",
                "total": len(migrations),
                "previously_applied": len(applied),
                "pending": len(pending),
                "executed": 0
            }

        executed = 0

        for migration in pending:

            self.apply_migration(
                migration=migration,
                airflow_run_id=airflow_run_id
            )

            executed += 1

        # Verify the final migration registry.

        final_applied = self.get_applied_migrations()

        self.validate_migrations(
            migrations=migrations,
            applied=final_applied
        )

        missing = [
            migration.filename
            for migration in migrations
            if migration.migration_id not in final_applied
        ]

        if missing:

            raise RuntimeError(
                f"Deployment verification failed: "
                f"{missing}"
            )

        logger.info(
            "Lakehouse deployment completed"
        )

        return {
            "status": "success",
            "total": len(migrations),
            "previously_applied": len(applied),
            "pending": 0,
            "executed": executed
        }
