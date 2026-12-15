
from __future__ import annotations

import hashlib
import json
import logging
import tempfile

from pathlib import Path
from uuid import UUID

from plugins.db.settings import Settings
from plugins.db.trino import TrinoSqlExecutor

from plugins.ingest import config
from plugins.ingest.empire import EmpireIngestEngine

from plugins.ingest.empire_metadata import (
    EmpireMetadataEngine,
    EmpireEndpoint
)


logger = logging.getLogger(__name__)


class EmpireConfigurationEngine:

    def __init__(
        self,
        settings: Settings | None = None,
        connection_id: str = config.EMPIRE_CONNECTION_ID,
        tenant: str = config.EMPIRE_ODATA_TENANT,
        dry_run: bool = True
    ):

        self.settings = settings or Settings()

        self.executor = TrinoSqlExecutor()

        self.connection_id = connection_id
        self.tenant = tenant
        self.dry_run = dry_run

        catalog = self.settings.trino.catalog

        self.namespace = (
            f"{self._identifier(catalog)}."
            f'"control"'
        )

        self.companies_table = (
            f"{self.namespace}.empire_companies"
        )

        self.endpoints_table = (
            f"{self.namespace}.empire_company_endpoints"
        )

        self.ingestion_config_table = (
            f"{self.namespace}.empire_ingestion_config"
        )

    # ==========================================
    # SQL HELPERS
    # ==========================================

    @staticmethod
    def _identifier(value: str) -> str:

        if not value:
            raise ValueError("Empty SQL identifier")

        return '"' + value.replace('"', '""') + '"'

    def _query(self, sql, params=None):

        return self.executor.execute(
            sql,
            settings=self.settings,
            params=params
        )

    def _write(self, sql, params=None):

        if self.dry_run:

            logger.debug(
                "[DRY RUN] SQL write skipped"
            )

            return

        return self._query(
            sql,
            params=params
        )

    @staticmethod
    def _checksum(path: Path) -> str:

        return hashlib.sha256(
            path.read_bytes()
        ).hexdigest()

    # ==========================================
    # COMPANY DISCOVERY
    # ==========================================

    def discover_companies(self) -> list[dict]:

        logger.info(
            "Discovering Empire companies"
        )

        with EmpireIngestEngine(
            tenant=self.tenant
        ) as engine:

            companies = engine.get_companies()

        # An empty response could indicate a permission
        # issue or an unexpected API response.
        # Never mark all companies unavailable based on it.

        if not companies:

            raise RuntimeError(
                "No companies returned by Empire"
            )

        result = []
        seen_ids = set()

        for company in companies:

            company_id = str(
                UUID(str(company["id"]))
            )

            company_name = company.get("name")

            if not company_name:

                raise ValueError(
                    f"Missing company name: {company_id}"
                )

            if company_id in seen_ids:

                raise RuntimeError(
                    f"Duplicate company ID: {company_id}"
                )

            seen_ids.add(company_id)

            result.append({
                "company_id": company_id,
                "company_name": company_name,
                "display_name": company.get("displayName"),
                "system_version": company.get("systemVersion"),
                "source_created_at": company.get("systemCreatedAt"),
                "source_modified_at": company.get("systemModifiedAt"),
                "tenant": self.tenant,
                "connection_id": self.connection_id
            })

        logger.info(
            "Discovered %s companies",
            len(result)
        )

        return result

    # ==========================================
    # COMPANY SYNCHRONIZATION
    # ==========================================

    def get_registered_companies(self) -> dict:

        _, rows = self._query(
            f"""
            SELECT
                company_id,
                company_name,
                system_version,
                enabled,
                source_available,
                connection_id,
                tenant
            FROM {self.companies_table}
            """
        )

        result = {}

        for row in rows:

            company_id = row[0]

            if company_id in result:

                raise RuntimeError(
                    f"Duplicate registered company ID: "
                    f"{company_id}"
                )

            result[company_id] = {
                "company_id": company_id,
                "company_name": row[1],
                "system_version": row[2],
                "enabled": row[3],
                "source_available": row[4],
                "connection_id": row[5],
                "tenant": row[6]
            }

        return result

    def upsert_company(self, company: dict):

        sql = f"""
        MERGE INTO {self.companies_table} AS target

        USING (
            SELECT
                CAST(? AS VARCHAR) AS company_id,
                CAST(? AS VARCHAR) AS company_name,
                CAST(? AS VARCHAR) AS display_name,
                CAST(? AS VARCHAR) AS tenant,
                CAST(? AS VARCHAR) AS connection_id,
                CAST(? AS VARCHAR) AS system_version,
                CAST(
                    from_iso8601_timestamp_nanos(
                        CAST(? AS VARCHAR)
                    )
                    AS TIMESTAMP(6) WITH TIME ZONE
                ) AS source_created_at,
                CAST(
                    from_iso8601_timestamp_nanos(
                        CAST(? AS VARCHAR)
                    )
                    AS TIMESTAMP(6) WITH TIME ZONE
                ) AS source_modified_at,
                CAST(? AS BOOLEAN) AS enabled
        ) AS source

        ON target.company_id = source.company_id
            AND target.connection_id = source.connection_id
            AND target.tenant = source.tenant

        WHEN MATCHED THEN UPDATE SET
            company_name = source.company_name,
            display_name = source.display_name,
            system_version = source.system_version,
            source_created_at = source.source_created_at,
            source_modified_at = source.source_modified_at,
            source_available = true,
            last_seen_at = current_timestamp,
            updated_at = current_timestamp

        WHEN NOT MATCHED THEN INSERT (
            company_id,
            company_name,
            display_name,
            tenant,
            connection_id,
            system_version,
            source_created_at,
            source_modified_at,
            source_available,
            last_seen_at,
            enabled,
            created_at,
            updated_at
        )
        VALUES (
            source.company_id,
            source.company_name,
            source.display_name,
            source.tenant,
            source.connection_id,
            source.system_version,
            source.source_created_at,
            source.source_modified_at,
            true,
            current_timestamp,
            source.enabled,
            current_timestamp,
            current_timestamp
        )
        """

        self._write(
            sql,
            params=[
                company["company_id"],
                company["company_name"],
                company["display_name"],
                company["tenant"],
                company["connection_id"],
                company["system_version"],
                company["source_created_at"],
                company["source_modified_at"],
                config.EMPIRE_DEFAULT_COMPANY_ENABLED
            ]
        )

    def sync_companies(self) -> list[dict]:

        companies = self.discover_companies()

        registered = self.get_registered_companies()

        discovered_ids = {
            company["company_id"]
            for company in companies
        }

        # Validate identities before writing anything.
        # The current child tables use company_id only.

        for company in companies:

            existing = registered.get(
                company["company_id"]
            )

            if existing and (
                existing["connection_id"] != self.connection_id
                or existing["tenant"] != self.tenant
            ):

                raise RuntimeError(
                    "Company ID collision across "
                    "Empire connections or tenants: "
                    f"{company['company_id']}"
                )

        for company in companies:

            company_id = company["company_id"]

            existing = registered.get(company_id)

            if existing:

                logger.info(
                    "Updating company: %s",
                    company["company_name"]
                )

                if (
                    existing["system_version"]
                    != company["system_version"]
                ):

                    logger.warning(
                        "Empire system version changed "
                        "for %s: %s -> %s",
                        company["company_name"],
                        existing["system_version"],
                        company["system_version"]
                    )

            else:

                logger.info(
                    "Registering new company: %s",
                    company["company_name"]
                )

            self.upsert_company(company)

        # Only mark companies unavailable after
        # a complete and successful discovery.

        for company_id, existing in registered.items():

            if (
                existing["connection_id"]
                != self.connection_id
                or existing["tenant"] != self.tenant
            ):

                continue

            if company_id in discovered_ids:

                continue

            logger.warning(
                "Company no longer available: %s",
                existing["company_name"]
            )

            self._write(
                f"""
                UPDATE {self.companies_table}
                SET
                    source_available = false,
                    updated_at = current_timestamp
                WHERE company_id = ?
                    AND connection_id = ?
                    AND tenant = ?
                    AND source_available IS DISTINCT FROM false
                """,
                params=[
                    company_id,
                    self.connection_id,
                    self.tenant
                ]
            )

        return companies

    # ==========================================
    # LOCAL METADATA
    # ==========================================

    def load_endpoint_metadata(
        self,
        endpoint: EmpireEndpoint
    ):

        metadata_dir = config.get_empire_metadata_dir(
            source=endpoint.source,
            schema=endpoint.schema
        )

        xml_path = metadata_dir / "metadata.xml"

        definitions_path = (
            metadata_dir / "entityDefinitions.json"
        )

        watermark_path = (
            metadata_dir / "watermark_validation.json"
        )

        for path in (
            xml_path,
            definitions_path,
            watermark_path
        ):

            if not path.is_file():

                raise FileNotFoundError(
                    f"Missing metadata file: {path}"
                )

        metadata = EmpireMetadataEngine()

        entities = metadata.load_files(
            endpoint=endpoint,
            xml_path=xml_path,
            definitions_path=definitions_path
        )

        if not entities:

            raise RuntimeError(
                f"No entities found: {endpoint.schema}"
            )

        with watermark_path.open(
            encoding="utf-8"
        ) as file:

            watermarks = json.load(file)

        if (
            watermarks["metadata_checksum"]
            != self._checksum(xml_path)
        ):

            raise RuntimeError(
                f"Outdated watermark validation: "
                f"{endpoint.schema}"
            )

        if (
            watermarks["publisher"] != endpoint.source
            or watermarks["schema"] != endpoint.schema
        ):

            raise RuntimeError(
                f"Watermark endpoint mismatch: "
                f"{endpoint.schema}"
            )

        watermark_entities = {}

        for item in watermarks["entities"]:

            name = item["entity_set_name"]

            if name in watermark_entities:

                raise RuntimeError(
                    f"Duplicate watermark metadata: {name}"
                )

            watermark_entities[name] = item

        if set(entities) != set(watermark_entities):

            raise RuntimeError(
                f"Entity and watermark metadata mismatch: "
                f"{endpoint.schema}"
            )

        return metadata, entities, watermark_entities

    # ==========================================
    # COMPANY METADATA VALIDATION
    # ==========================================

    def validate_company_metadata(
        self,
        engine: EmpireIngestEngine,
        endpoint: EmpireEndpoint,
        local_metadata,
        local_entities
    ):

        logger.info(
            "Validating metadata: %s / %s",
            engine.company,
            endpoint.schema
        )

        xml = engine.get_metadata(
            source=endpoint.source,
            schema=endpoint.schema
        )

        with tempfile.TemporaryDirectory() as directory:

            directory = Path(directory)

            xml_path = directory / "metadata.xml"

            definitions_path = (
                directory / "entityDefinitions.json"
            )

            xml_path.write_text(
                xml,
                encoding="utf-8"
            )

            # Captions are not needed for comparing
            # technical schemas.

            definitions_path.write_text(
                '{"value": []}',
                encoding="utf-8"
            )

            remote_metadata = EmpireMetadataEngine()

            remote_entities = remote_metadata.load_files(
                endpoint=endpoint,
                xml_path=xml_path,
                definitions_path=definitions_path
            )

            missing = (
                set(local_entities)
                - set(remote_entities)
            )

            additional = (
                set(remote_entities)
                - set(local_entities)
            )

            if missing or additional:

                raise RuntimeError(
                    f"Company metadata mismatch for "
                    f"{engine.company}/{endpoint.schema}. "
                    f"Missing entities: {sorted(missing)}. "
                    f"Additional entities: {sorted(additional)}"
                )

            changed = []

            for name in sorted(local_entities):

                local_schema = (
                    local_metadata.get_arrow_schema(
                        endpoint,
                        name
                    )
                )

                remote_schema = (
                    remote_metadata.get_arrow_schema(
                        endpoint,
                        name
                    )
                )

                local_keys = (
                    local_metadata.get_primary_keys(
                        endpoint,
                        name
                    )
                )

                remote_keys = (
                    remote_metadata.get_primary_keys(
                        endpoint,
                        name
                    )
                )

                local_candidates = (
                    local_metadata.get_watermark_candidates(
                        endpoint,
                        name
                    )
                )

                remote_candidates = (
                    remote_metadata.get_watermark_candidates(
                        endpoint,
                        name
                    )
                )

                if (
                    not local_schema.equals(
                        remote_schema,
                        check_metadata=False
                    )
                    or local_keys != remote_keys
                    or local_candidates != remote_candidates
                ):

                    changed.append(name)

            if changed:

                raise RuntimeError(
                    f"Incompatible company schemas: "
                    f"{engine.company}/{endpoint.schema}: "
                    f"{changed}"
                )

        logger.info(
            "Company metadata validated: %s / %s",
            engine.company,
            endpoint.schema
        )

    # ==========================================
    # ENDPOINT SYNCHRONIZATION
    # ==========================================

    def sync_company_endpoints(
        self,
        company: dict,
        endpoint: EmpireEndpoint
    ):

        api_group, api_version = (
            endpoint.schema.rsplit("/", 1)
        )

        sql = f"""
        MERGE INTO {self.endpoints_table} AS target

        USING (
            SELECT
                CAST(? AS VARCHAR) AS company_id,
                CAST(? AS VARCHAR) AS publisher,
                CAST(? AS VARCHAR) AS api_group,
                CAST(? AS VARCHAR) AS api_version,
                CAST(? AS BOOLEAN) AS enabled,
                CAST(? AS INTEGER) AS default_page_size,
                CAST(? AS INTEGER) AS default_batch_size
        ) AS source

        ON target.company_id = source.company_id
            AND target.publisher = source.publisher
            AND target.api_group = source.api_group
            AND target.api_version = source.api_version

        WHEN NOT MATCHED THEN INSERT (
            company_id,
            publisher,
            api_group,
            api_version,
            enabled,
            default_page_size,
            default_batch_size,
            updated_at
        )
        VALUES (
            source.company_id,
            source.publisher,
            source.api_group,
            source.api_version,
            source.enabled,
            source.default_page_size,
            source.default_batch_size,
            current_timestamp
        )
        """

        self._write(
            sql,
            params=[
                company["company_id"],
                endpoint.source,
                api_group,
                api_version,
                config.EMPIRE_DEFAULT_ENDPOINT_ENABLED,
                config.EMPIRE_DEFAULT_PAGE_SIZE,
                config.EMPIRE_DEFAULT_BATCH_SIZE
            ]
        )

        logger.info(
            "Endpoint synchronized: %s / %s",
            company["company_name"],
            endpoint.schema
        )

    # ==========================================
    # INGESTION CONFIGURATION
    # ==========================================

    def get_existing_ingestion_config(
        self,
        company: dict,
        endpoint: EmpireEndpoint
    ) -> dict:

        api_group, api_version = (
            endpoint.schema.rsplit("/", 1)
        )

        _, rows = self._query(
            f"""
            SELECT
                entity_set_name,
                enabled,
                load_type,
                watermark_column
            FROM {self.ingestion_config_table}
            WHERE company_id = ?
                AND publisher = ?
                AND api_group = ?
                AND api_version = ?
            """,
            params=[
                company["company_id"],
                endpoint.source,
                api_group,
                api_version
            ]
        )

        result = {}

        for row in rows:

            name = row[0]

            if name in result:

                raise RuntimeError(
                    f"Duplicate ingestion configuration: "
                    f"{name}"
                )

            result[name] = {
                "enabled": row[1],
                "load_type": row[2],
                "watermark_column": row[3]
            }

        return result

    def validate_table_watermark(
        self,
        engine,
        endpoint,
        entity_name,
        candidates
    ):

        if not candidates:

            return "snapshot", None

        result = engine.test_watermark_candidates(
            source=endpoint.source,
            schema=endpoint.schema,
            table=entity_name,
            candidates=candidates
        )

        if any(
            test["filterable"] is None
            for test in result["results"]
        ):

            raise RuntimeError(
                f"Unresolved watermark validation: "
                f"{engine.company}/"
                f"{endpoint.schema}/"
                f"{entity_name}"
            )

        selected = result.get("selected_watermark")

        if selected:

            return "incremental", selected

        return "snapshot", None

    def insert_ingestion_config_batch(
        self,
        records: list[dict]
    ):

        if not records:

            return

        row_template = """
        (
            CAST(? AS VARCHAR),
            CAST(? AS VARCHAR),
            CAST(? AS VARCHAR),
            CAST(? AS VARCHAR),
            CAST(? AS VARCHAR),
            CAST(? AS BOOLEAN),
            CAST(? AS VARCHAR),
            CAST(? AS VARCHAR),
            CAST(? AS INTEGER),
            CAST(? AS BOOLEAN)
        )
        """

        values_sql = ",\n".join(
            row_template
            for _ in records
        )

        params = []

        for record in records:

            params.extend([
                record["company_id"],
                record["publisher"],
                record["api_group"],
                record["api_version"],
                record["entity_set_name"],
                record["enabled"],
                record["load_type"],
                record["watermark_column"],
                record["watermark_overlap_seconds"],
                record["reconciliation_enabled"]
            ])

        sql = f"""
        MERGE INTO {self.ingestion_config_table} AS target

        USING (
            VALUES {values_sql}
        ) AS source (
            company_id,
            publisher,
            api_group,
            api_version,
            entity_set_name,
            enabled,
            load_type,
            watermark_column,
            watermark_overlap_seconds,
            reconciliation_enabled
        )

        ON target.company_id = source.company_id
            AND target.publisher = source.publisher
            AND target.api_group = source.api_group
            AND target.api_version = source.api_version
            AND target.entity_set_name = source.entity_set_name

        WHEN NOT MATCHED THEN INSERT (
            company_id,
            publisher,
            api_group,
            api_version,
            entity_set_name,
            enabled,
            load_type,
            watermark_column,
            watermark_overlap_seconds,
            page_size,
            batch_size,
            reconciliation_enabled,
            updated_at
        )
        VALUES (
            source.company_id,
            source.publisher,
            source.api_group,
            source.api_version,
            source.entity_set_name,
            source.enabled,
            source.load_type,
            source.watermark_column,
            source.watermark_overlap_seconds,
            NULL,
            NULL,
            source.reconciliation_enabled,
            current_timestamp
        )
        """

        self._write(
            sql,
            params=params
        )

    def sync_ingestion_config(
        self,
        company,
        endpoint,
        metadata,
        entities,
        watermark_entities,
        engine,
        validate_watermarks=True
    ):

        api_group, api_version = (
            endpoint.schema.rsplit("/", 1)
        )

        existing = (
            self.get_existing_ingestion_config(
                company,
                endpoint
            )
        )

        records = []

        for entity_name in sorted(entities):

            candidates = (
                metadata.get_watermark_candidates(
                    endpoint,
                    entity_name
                )
            )

            candidate_names = {
                candidate["name"]
                for candidate in candidates
            }

            recommendation = (
                watermark_entities[entity_name]
            )

            recommended_watermark = (
                recommendation.get("selected_watermark")
            )

            # Preserve existing configuration.

            if entity_name in existing:

                current = existing[entity_name]

                current_watermark = (
                    current["watermark_column"]
                )

                if (
                    current["load_type"] == "incremental"
                    and current_watermark not in candidate_names
                ):

                    raise RuntimeError(
                        f"Configured watermark no longer "
                        f"exists or is incompatible: "
                        f"{company['company_name']}/"
                        f"{endpoint.schema}/"
                        f"{entity_name}: "
                        f"{current_watermark}"
                    )

                if (
                    current_watermark
                    != recommended_watermark
                ):

                    logger.warning(
                        "Watermark differs from Git "
                        "recommendation: %s/%s/%s. "
                        "Existing=%s, recommended=%s",
                        company["company_name"],
                        endpoint.schema,
                        entity_name,
                        current_watermark,
                        recommended_watermark
                    )

                continue

            # Validate new tables against the actual company.

            if validate_watermarks:

                load_type, watermark = (
                    self.validate_table_watermark(
                        engine=engine,
                        endpoint=endpoint,
                        entity_name=entity_name,
                        candidates=candidates
                    )
                )

            else:

                load_type = recommendation[
                    "recommended_load_type"
                ]

                watermark = recommended_watermark

                if load_type not in (
                    "incremental",
                    "snapshot"
                ):

                    raise RuntimeError(
                        f"Unresolved Git recommendation: "
                        f"{entity_name}"
                    )

            if (
                load_type == "incremental"
                and watermark not in candidate_names
            ):

                raise RuntimeError(
                    f"Invalid watermark: {entity_name}"
                )

            records.append({
                "company_id": company["company_id"],
                "publisher": endpoint.source,
                "api_group": api_group,
                "api_version": api_version,
                "entity_set_name": entity_name,
                "enabled": config.EMPIRE_DEFAULT_TABLE_ENABLED,
                "load_type": load_type,
                "watermark_column": watermark,
                "watermark_overlap_seconds": (
                    config.EMPIRE_DEFAULT_WATERMARK_OVERLAP_SECONDS
                    if load_type == "incremental"
                    else None
                ),
                "reconciliation_enabled": (
                    config.EMPIRE_DEFAULT_RECONCILIATION_ENABLED
                    if load_type == "incremental"
                    else False
                )
            })

        removed = (
            set(existing)
            - set(entities)
        )

        for entity_name in sorted(removed):

            logger.warning(
                "Configured table missing from Git metadata: "
                "%s/%s/%s",
                company["company_name"],
                endpoint.schema,
                entity_name
            )

        # Fail before inserting new configuration when
        # an enabled table has disappeared.

        active_removed = [
            name
            for name in removed
            if existing[name]["enabled"]
        ]

        if active_removed:

            raise RuntimeError(
                f"Enabled tables missing from metadata: "
                f"{active_removed}"
            )

        # Batch inserts to avoid creating an Iceberg
        # snapshot for every individual table.

        batch_size = 100

        for offset in range(
            0,
            len(records),
            batch_size
        ):

            self.insert_ingestion_config_batch(
                records[offset:offset + batch_size]
            )

        incremental = sum(
            record["load_type"] == "incremental"
            for record in records
        )

        snapshot = sum(
            record["load_type"] == "snapshot"
            for record in records
        )

        result = {
            "company": company["company_name"],
            "endpoint": endpoint.schema,
            "existing": len(
                set(existing) & set(entities)
            ),
            "new": len(records),
            "incremental": incremental,
            "snapshot": snapshot,
            "removed": len(removed)
        }

        logger.info(
            "Ingestion configuration result: %s",
            result
        )

        return result

    # ==========================================
    # ORCHESTRATION
    # ==========================================

    def run(
        self,
        company_id: str | None = None,
        endpoint_name: str | None = None,
        companies_only: bool = False,
        validate_watermarks: bool = True
    ) -> dict:

        logger.info(
            "Starting Empire configuration synchronization"
        )

        logger.info(
            "Connection: %s",
            self.connection_id
        )

        logger.info(
            "Dry run: %s",
            self.dry_run
        )

        endpoints = {
            name: settings
            for name, settings in config.EMPIRE_ENDPOINTS.items()
            if settings.get("enabled", False)
        }

        if endpoint_name is not None:

            if endpoint_name not in endpoints:

                raise ValueError(
                    f"Unknown or disabled endpoint: "
                    f"{endpoint_name}"
                )

            endpoints = {
                endpoint_name: endpoints[endpoint_name]
            }

        if not companies_only and not endpoints:

            raise RuntimeError(
                "No enabled endpoints configured"
            )

        # Validate local metadata before writing to Trino.

        endpoint_metadata = {}

        if not companies_only:

            for name, settings in endpoints.items():

                endpoint = EmpireEndpoint(
                    source=settings["source"],
                    schema=settings["schema"]
                )

                endpoint_metadata[name] = (
                    endpoint,
                    *self.load_endpoint_metadata(endpoint)
                )

        companies = self.sync_companies()

        result = {
            "status": (
                "dry_run"
                if self.dry_run
                else "success"
            ),
            "companies_discovered": len(companies),
            "endpoints_processed": 0,
            "new_table_configurations": 0,
            "details": []
        }

        if companies_only:

            return result

        if company_id is not None:

            company_id = str(UUID(company_id))

            companies = [
                company
                for company in companies
                if company["company_id"] == company_id
            ]

            if not companies:

                raise ValueError(
                    f"Company not found: {company_id}"
                )

        for company in companies:

            logger.info(
                "Processing company: %s",
                company["company_name"]
            )

            with EmpireIngestEngine(
                company=company["company_name"],
                tenant=company["tenant"]
            ) as engine:

                for name, bundle in endpoint_metadata.items():

                    (
                        endpoint,
                        metadata,
                        entities,
                        watermarks
                    ) = bundle

                    self.validate_company_metadata(
                        engine=engine,
                        endpoint=endpoint,
                        local_metadata=metadata,
                        local_entities=entities
                    )

                    self.sync_company_endpoints(
                        company=company,
                        endpoint=endpoint
                    )

                    detail = self.sync_ingestion_config(
                        company=company,
                        endpoint=endpoint,
                        metadata=metadata,
                        entities=entities,
                        watermark_entities=watermarks,
                        engine=engine,
                        validate_watermarks=validate_watermarks
                    )

                    result["details"].append(detail)

                    result["endpoints_processed"] += 1

                    result["new_table_configurations"] += (
                        detail["new"]
                    )

        logger.info(
            "Empire configuration synchronization completed"
        )

        return result
