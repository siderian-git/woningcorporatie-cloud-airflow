
import argparse
import sys
import time
from pathlib import Path

from dotenv import load_dotenv


# Make the existing plugins package available without Airflow
ROOT_DIR = Path(__file__).resolve().parent

sys.path.insert(0, str(ROOT_DIR / "dags"))

# Load environment variables before importing the engines
load_dotenv(ROOT_DIR / ".env")

from plugins.ingest.empire import EmpireIngestEngine
from plugins.ingest.empire_metadata import (
    EmpireMetadataEngine,
    EmpireEndpoint,
)


def parse_args():

    parser = argparse.ArgumentParser(
        description="Standalone Empire ingestion test"
    )

    parser.add_argument("--source", default="zig")
    parser.add_argument("--schema", default="tablesFinance/v2.1")
    parser.add_argument("--table", default="glEntries")

    parser.add_argument("--page-size", type=int, default=100)
    parser.add_argument("--batch-size", type=int, default=250)
    parser.add_argument("--max-batches", type=int, default=2)

    parser.add_argument("--captions", action="store_true")
    parser.add_argument("--metadata-only", action="store_true")
    parser.add_argument("--list-tables", action="store_true")
    parser.add_argument("--full", action="store_true")
    parser.add_argument("--show-data", action="store_true")

    parser.add_argument("--filter", default=None)

    parser.add_argument(
        "--test-watermarks",
        action="store_true",
        help="Test which watermark columns support OData filtering"
    )

    parser.add_argument(
        "--list-companies",
        action="store_true",
        help="List available Empire companies"
    )

    return parser.parse_args()


def print_header(title):

    print()
    print("=" * 70)
    print(title)
    print("=" * 70)


def main():

    args = parse_args()

    endpoint = EmpireEndpoint(
        source=args.source,
        schema=args.schema
    )

    total_start = time.perf_counter()

    print_header("EMPIRE STANDALONE TEST")

    print(f"Source:     {args.source}")
    print(f"Schema:     {args.schema}")
    print(f"Table:      {args.table}")
    print(f"Page size:  {args.page_size}")
    print(f"Batch size: {args.batch_size}")

    with EmpireIngestEngine(
        page_size=args.page_size,
        batch_size=args.batch_size
    ) as engine:

        # ==============================================
        # TEST 1 - AUTHENTICATION
        # ==============================================

        print_header("TEST 1 - Authentication")

        start = time.perf_counter()

        engine._connect()

        print("Authentication successful")
        print(f"Duration: {time.perf_counter() - start:.2f}s")

        if args.list_companies:

            list_companies(engine)

            return

        # ==============================================
        # TEST 2 - METADATA DISCOVERY
        # ==============================================

        print_header("TEST 2 - Metadata discovery")

        start = time.perf_counter()

        metadata = EmpireMetadataEngine(
            ingest_engine=engine
        )

        entities = metadata.discover(
            endpoint=endpoint,
            captions=args.captions
        )

        print(f"Discovered entities: {len(entities)}")
        print(f"Duration: {time.perf_counter() - start:.2f}s")

        # ==============================================
        # WATERMARK VALIDATION
        # ==============================================

        if args.test_watermarks:

            print_header("WATERMARK FILTER VALIDATION")

            if args.list_tables:

                tables_to_test = sorted(entities)

            else:

                if args.table not in entities:

                    raise ValueError(
                        f"Table '{args.table}' not found "
                        f"in endpoint '{args.schema}'"
                    )

                tables_to_test = [args.table]

            watermark_results = []

            for index, entity_name in enumerate(
                tables_to_test, start=1
            ):

                print(
                    f"\n[{index}/{len(tables_to_test)}]"
                )

                result = test_entity_watermarks(
                    engine=engine,
                    metadata=metadata,
                    endpoint=endpoint,
                    entity_name=entity_name
                )

                watermark_results.append(result)

            # ==========================================
            # SUMMARY
            # ==========================================

            print_header("WATERMARK VALIDATION SUMMARY")

            incremental_candidates = [
                result for result in watermark_results
                if result["selected_watermark"]
            ]

            unresolved = [
                result for result in watermark_results
                if not result["selected_watermark"]
                and any(
                    item["filterable"] is None
                    for item in result["results"]
                )
            ]

            snapshot_candidates = [
                result for result in watermark_results
                if not result["selected_watermark"]
                and result not in unresolved
            ]

            print(f"Tables tested:          {len(watermark_results)}")
            print(f"Incremental candidates: {len(incremental_candidates)}")
            print(f"Snapshot candidates:    {len(snapshot_candidates)}")
            print(f"Unresolved:             {len(unresolved)}")

            for result in watermark_results:

                print(
                    f"{result['table']:45} "
                    f"{result['selected_watermark'] or '-'}"
                )

            # Save results locally

            import json

            filename = (
                f"watermark_validation_"
                f"{args.source}_"
                f"{args.schema.replace('/', '_')}.json"
            )

            output_path = ROOT_DIR / filename

            with output_path.open(
                "w", encoding="utf-8"
            ) as output_file:

                json.dump(
                    watermark_results,
                    output_file,
                    indent=2,
                    ensure_ascii=False
                )

            print(f"\nResults saved to: {output_path}")

            return


        if args.list_tables:

            for entity_name in sorted(entities):

                keys = metadata.get_primary_keys(
                    endpoint, entity_name
                )

                watermark = metadata.get_watermark_column(
                    endpoint, entity_name
                )

                print(
                    f"{entity_name:45} "
                    f"PK={','.join(keys):15} "
                    f"Watermark={watermark}"
                )

            if args.metadata_only:

                print(f"\nTotal entities: {len(entities)}")
                print("Metadata discovery completed successfully")

                return
        # ==============================================
        # TEST 3 - ENTITY METADATA
        # ==============================================

        print_header("TEST 3 - Entity metadata")

        if args.table not in entities:

            raise ValueError(
                f"Table '{args.table}' not found "
                f"in endpoint '{args.schema}'"
            )

        entity = metadata.get_entity(
            endpoint, args.table
        )

        primary_keys = metadata.get_primary_keys(
            endpoint, args.table
        )

        watermark = metadata.get_watermark_column(
            endpoint, args.table
        )

        print(f"Entity type:  {entity['entity_type']}")
        print(f"Primary keys: {primary_keys}")
        print(f"Watermark:    {watermark}")
        print(f"Columns:      {len(entity['columns'])}")
        print(f"Schema hash:  {entity['schema_hash']}")

        # ==============================================
        # TEST 4 - PYARROW SCHEMA
        # ==============================================

        print_header("TEST 4 - PyArrow schema")

        arrow_schema = metadata.get_arrow_schema(
            endpoint, args.table
        )

        print(arrow_schema)

        print(f"\nArrow columns: {len(arrow_schema)}")

        if args.captions:

            print_header("Dutch column captions")

            captions = metadata.get_column_captions(
                endpoint,
                args.table,
                language_code=1043
            )

            for column, caption in captions.items():

                print(f"{column:40} {caption}")

        if args.metadata_only:

            print("\nMetadata tests completed successfully")
            return

        # ==============================================
        # TEST 5 - DATA EXTRACTION
        # ==============================================

        print_header("TEST 5 - Data extraction")

        start = time.perf_counter()

        total_rows = 0
        total_bytes = 0
        batch_count = 0

        batches = engine.ingest_full_table(
            source=args.source,
            schema=args.schema,
            table=args.table,
            arrow_schema=arrow_schema,
            select_columns=arrow_schema.names,
            odata_filter=args.filter
        )

        try:

            for batch in batches:

                batch_count += 1
                total_rows += batch.num_rows
                total_bytes += batch.nbytes

                elapsed = time.perf_counter() - start

                print(
                    f"Batch {batch_count:04d} | "
                    f"Rows: {batch.num_rows:8,} | "
                    f"Total: {total_rows:10,} | "
                    f"Size: {batch.nbytes / 1024**2:8.2f} MiB | "
                    f"Elapsed: {elapsed:.2f}s"
                )

                batch.validate(full=True)

                if not batch.schema.equals(
                    arrow_schema,
                    check_metadata=False
                ):

                    raise ValueError(
                        "Received batch schema differs "
                        "from metadata schema"
                    )

                if args.show_data and batch_count == 1:

                    print("\nFirst 5 records:")
                    print(batch.slice(0, 5).to_pylist())
                    print()

                if (
                    not args.full
                    and batch_count >= args.max_batches
                ):

                    print("\nTest batch limit reached.")
                    break

        finally:

            batches.close()

        # ==============================================
        # TEST RESULTS
        # ==============================================

        duration = time.perf_counter() - start

        print_header("TEST RESULTS")

        print(f"Endpoint:        {args.schema}")
        print(f"Table:           {args.table}")
        print(f"Batches:         {batch_count:,}")
        print(f"Rows received:   {total_rows:,}")
        print(f"Arrow data size: {total_bytes / 1024**2:.2f} MiB")
        print(f"Extract time:    {duration:.2f}s")
        print(f"Rows per second: {total_rows / max(duration, 0.001):,.0f}")
        print(f"Total test time: {time.perf_counter() - total_start:.2f}s")

        print("\nALL TESTS PASSED")



def test_entity_watermarks(
    engine,
    metadata,
    endpoint,
    entity_name
):

    candidates = metadata.get_watermark_candidates(
        endpoint,
        entity_name
    )

    print(f"\nTable: {entity_name}")

    if not candidates:

        print("  No watermark candidates found")

        return {
            "table": entity_name,
            "selected_watermark": None,
            "results": []
        }

    result = engine.test_watermark_candidates(
        source=endpoint.source,
        schema=endpoint.schema,
        table=entity_name,
        candidates=candidates
    )

    for item in result["results"]:

        print(
            f"  {item['column']:30} "
            f"{item['type']:25} "
            f"{item['status']}"
        )

        if item.get("error"):

            print(f"    Error: {item['error']}")

    print(
        f"  Selected watermark: "
        f"{result['selected_watermark']}"
    )

    return result

def list_companies(engine):

    companies = engine.get_companies()

    print()
    print("=" * 100)
    print("AVAILABLE EMPIRE COMPANIES")
    print("=" * 100)

    for company in companies:

        print()

        print(
            f"ID:             "
            f"{company.get('id')}"
        )

        print(
            f"Name:           "
            f"{company.get('name')}"
        )

        print(
            f"Display name:   "
            f"{company.get('displayName')}"
        )

        print(
            f"System version: "
            f"{company.get('systemVersion')}"
        )

        print(
            f"Created at:     "
            f"{company.get('systemCreatedAt')}"
        )

        print(
            f"Modified at:    "
            f"{company.get('systemModifiedAt')}"
        )

    print()
    print("=" * 100)
    print(f"Total companies: {len(companies)}")
    print("=" * 100)

if __name__ == "__main__":

    try:

        main()

    except KeyboardInterrupt:

        print("\nTest interrupted")
        sys.exit(130)

    except Exception:

        print("\nTEST FAILED")
        raise

