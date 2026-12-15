
#!/usr/bin/env python3

from __future__ import annotations

import argparse
import hashlib
import json
import sys
import tempfile

from pathlib import Path
from xml.dom import minidom

from dotenv import load_dotenv


ROOT_DIR = Path(__file__).resolve().parent

sys.path.insert(
    0,
    str(ROOT_DIR / "dags")
)

load_dotenv(ROOT_DIR / ".env")


from plugins.ingest import config

from plugins.ingest.empire import (
    EmpireIngestEngine
)

from plugins.ingest.empire_metadata import (
    EmpireMetadataEngine,
    EmpireEndpoint
)


# ==========================================
# ARGUMENTS
# ==========================================

def parse_args():

    parser = argparse.ArgumentParser(
        description="Refresh Empire API metadata"
    )

    parser.add_argument(
        "--endpoint",
        choices=sorted(config.EMPIRE_ENDPOINTS),
        default=None,
        help="Refresh a specific endpoint"
    )

    parser.add_argument(
        "--company",
        default=config.EMPIRE_COMPANY,
        help="Reference company for metadata discovery"
    )

    parser.add_argument(
        "--tenant",
        default=config.EMPIRE_ODATA_TENANT
    )

    parser.add_argument(
        "--skip-watermarks",
        action="store_true",
        help="Skip watermark filter validation"
    )

    return parser.parse_args()


# ==========================================
# FILE HELPERS
# ==========================================

def write_json(path: Path, data):

    with path.open(
        "w",
        encoding="utf-8"
    ) as file:

        json.dump(
            data,
            file,
            indent=2,
            ensure_ascii=False,
            sort_keys=True
        )

        file.write("\n")


def write_xml(path: Path, xml: str):

    document = minidom.parseString(xml)

    formatted = document.toprettyxml(
        indent="  "
    )

    # Remove unnecessary empty lines.
    formatted = "\n".join(
        line
        for line in formatted.splitlines()
        if line.strip()
    )

    path.write_text(
        formatted + "\n",
        encoding="utf-8"
    )


def checksum(path: Path) -> str:

    return hashlib.sha256(
        path.read_bytes()
    ).hexdigest()


def publish_file(
    source: Path,
    destination: Path
):

    if (
        destination.exists()
        and checksum(source) == checksum(destination)
    ):

        print(
            f"  UNCHANGED: {destination.name}"
        )

        return

    source.replace(destination)

    print(
        f"  UPDATED:   {destination.name}"
    )


# ==========================================
# WATERMARK VALIDATION
# ==========================================

def validate_watermarks(
    engine,
    metadata,
    endpoint,
    entities
):

    results = []

    total = len(entities)

    for index, entity_name in enumerate(
        sorted(entities),
        start=1
    ):

        candidates = (
            metadata.get_watermark_candidates(
                endpoint,
                entity_name
            )
        )

        result = engine.test_watermark_candidates(
            source=endpoint.source,
            schema=endpoint.schema,
            table=entity_name,
            candidates=candidates
        )

        selected = result.get(
            "selected_watermark"
        )

        tests = []

        for test in result.get("results", []):

            # Keep technical results only.
            # Do not store volatile row counts
            # or HTTP response bodies in Git.

            tests.append({
                "column": test["column"],
                "type": test["type"],
                "status": test["status"],
                "filterable": test["filterable"]
            })

        unresolved = any(
            test["filterable"] is None
            for test in tests
        )

        if unresolved:

            strategy = "unresolved"

        elif selected:

            strategy = "incremental"

        else:

            strategy = "snapshot"

        results.append({
            "entity_set_name": entity_name,
            "recommended_load_type": strategy,
            "selected_watermark": selected,
            "candidates": tests
        })

        print(
            f"  [{index:04d}/{total:04d}] "
            f"{entity_name:<45} "
            f"{strategy:<12} "
            f"{selected or '-'}"
        )

        if unresolved:

            for test in result.get("results", []):

                if test["filterable"] is None:

                    print(
                        f"    ERROR: "
                        f"{test.get('error', '')}"
                    )

    return results


# ==========================================
# ENDPOINT REFRESH
# ==========================================

def refresh_endpoint(
    engine,
    endpoint_name,
    settings,
    skip_watermarks=False
):

    endpoint = EmpireEndpoint(
        source=settings["source"],
        schema=settings["schema"]
    )

    output_dir = config.get_empire_metadata_dir(
        source=endpoint.source,
        schema=endpoint.schema
    )

    output_dir.mkdir(
        parents=True,
        exist_ok=True
    )

    print()
    print("=" * 80)
    print(f"Endpoint: {endpoint_name}")
    print(f"Publisher: {endpoint.source}")
    print(f"Schema: {endpoint.schema}")
    print(f"Reference company: {engine.company}")
    print(f"Output directory: {output_dir}")
    print("=" * 80)

    # ======================================
    # DOWNLOAD
    # ======================================

    print("\nDownloading OData metadata...")

    xml = engine.get_metadata(
        source=endpoint.source,
        schema=endpoint.schema
    )

    print("Downloading entity definitions...")

    definitions = engine.get_entity_definitions(
        source=endpoint.source,
        schema=endpoint.schema
    )

    if not definitions.get("value"):

        raise RuntimeError(
            "No entity definitions returned"
        )

    print(
        f"Entity definitions received: "
        f"{len(definitions['value'])}"
    )

    # ======================================
    # STAGING
    # ======================================

    with tempfile.TemporaryDirectory(
        dir=output_dir
    ) as temporary_directory:

        staging_dir = Path(
            temporary_directory
        )

        xml_path = (
            staging_dir / "metadata.xml"
        )

        definitions_path = (
            staging_dir / "entityDefinitions.json"
        )

        watermark_path = (
            staging_dir / "watermark_validation.json"
        )

        write_xml(
            xml_path,
            xml
        )

        write_json(
            definitions_path,
            definitions
        )

        # ==================================
        # VALIDATE METADATA
        # ==================================

        print("\nValidating metadata...")

        metadata = EmpireMetadataEngine()

        entities = metadata.load_files(
            endpoint=endpoint,
            xml_path=xml_path,
            definitions_path=definitions_path
        )

        if not entities:

            raise RuntimeError(
                "No entities discovered"
            )

        print(
            f"Entities discovered: {len(entities)}"
        )

        for entity_name in sorted(entities):

            arrow_schema = (
                metadata.get_arrow_schema(
                    endpoint,
                    entity_name
                )
            )

            if len(arrow_schema) == 0:

                raise RuntimeError(
                    f"Empty Arrow schema: {entity_name}"
                )

        print("Arrow schemas validated")

        # ==================================
        # WATERMARK VALIDATION
        # ==================================

        if not skip_watermarks:

            print("\nValidating watermark filters...")

            results = validate_watermarks(
                engine=engine,
                metadata=metadata,
                endpoint=endpoint,
                entities=entities
            )

            incremental = sum(
                result["recommended_load_type"]
                == "incremental"
                for result in results
            )

            snapshot = sum(
                result["recommended_load_type"]
                == "snapshot"
                for result in results
            )

            unresolved = sum(
                result["recommended_load_type"]
                == "unresolved"
                for result in results
            )

            print()
            print("Watermark validation summary")
            print(f"  Incremental: {incremental}")
            print(f"  Snapshot:    {snapshot}")
            print(f"  Unresolved:  {unresolved}")

            if unresolved:

                raise RuntimeError(
                    f"{unresolved} unresolved watermark "
                    "validations. Existing metadata "
                    "will not be replaced."
                )

            write_json(
                watermark_path,
                {
                    "publisher": endpoint.source,
                    "schema": endpoint.schema,
                    "reference_company": engine.company,
                    "reference_tenant": engine.tenant,
                    "metadata_checksum": checksum(
                        xml_path
                    ),
                    "summary": {
                        "total": len(results),
                        "incremental": incremental,
                        "snapshot": snapshot,
                        "unresolved": unresolved
                    },
                    "entities": results
                }
            )

        else:

            # Prevent publishing changed metadata
            # alongside outdated watermark results.

            existing_watermarks = (
                output_dir / "watermark_validation.json"
            )

            if existing_watermarks.exists():

                with existing_watermarks.open(
                    encoding="utf-8"
                ) as file:

                    previous = json.load(file)

                if (
                    previous.get("metadata_checksum")
                    != checksum(xml_path)
                ):

                    raise RuntimeError(
                        "Metadata has changed. "
                        "Run without --skip-watermarks "
                        "to refresh watermark validation."
                    )

        # ==================================
        # PUBLISH
        # ==================================

        print("\nPublishing validated metadata...")

        for staged_file in sorted(
            staging_dir.iterdir()
        ):

            publish_file(
                source=staged_file,
                destination=(
                    output_dir / staged_file.name
                )
            )

    print(
        f"\nRefresh completed: {endpoint_name}"
    )


# ==========================================
# MAIN
# ==========================================

def main():

    args = parse_args()

    endpoints = config.EMPIRE_ENDPOINTS

    selected = {
        name: settings
        for name, settings in endpoints.items()
        if settings.get("enabled", False)
        and (
            args.endpoint is None
            or name == args.endpoint
        )
    }

    if not selected:

        raise RuntimeError(
            "No enabled endpoints selected"
        )

    print("Empire metadata refresh")
    print(f"Company: {args.company}")
    print(f"Tenant: {args.tenant}")
    print(f"Endpoints: {len(selected)}")

    with EmpireIngestEngine(
        company=args.company,
        tenant=args.tenant
    ) as engine:

        for name, settings in selected.items():

            refresh_endpoint(
                engine=engine,
                endpoint_name=name,
                settings=settings,
                skip_watermarks=args.skip_watermarks
            )

    print()
    print("=" * 80)
    print("ALL METADATA REFRESHES COMPLETED")
    print("=" * 80)


if __name__ == "__main__":

    main()
