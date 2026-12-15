#!/usr/bin/env python3

from __future__ import annotations

import argparse
import json
import logging
import sys

from pathlib import Path

from dotenv import load_dotenv


ROOT_DIR = Path(__file__).resolve().parent

sys.path.insert(
    0,
    str(ROOT_DIR / "dags")
)

load_dotenv(ROOT_DIR / ".env")


from plugins.db.settings import Settings

from plugins.ingest import config

from plugins.ingest.empire_configuration import (
    EmpireConfigurationEngine
)


def parse_args():

    parser = argparse.ArgumentParser(
        description="Synchronize Empire configuration"
    )

    parser.add_argument(
        "--apply",
        action="store_true",
        help="Apply changes to the Lakehouse"
    )

    parser.add_argument(
        "--companies-only",
        action="store_true",
        help="Synchronize companies only"
    )

    parser.add_argument(
        "--company-id",
        default=None
    )

    parser.add_argument(
        "--endpoint",
        choices=sorted(config.EMPIRE_ENDPOINTS),
        default=None
    )

    parser.add_argument(
        "--skip-watermark-validation",
        action="store_true",
        help="Use Git watermark recommendations "
             "without company-specific validation"
    )

    parser.add_argument(
        "--debug",
        action="store_true"
    )

    return parser.parse_args()


def main():

    args = parse_args()

    logging.basicConfig(
        level=(
            logging.DEBUG
            if args.debug
            else logging.INFO
        ),
        format=(
            "%(asctime)s "
            "%(levelname)-8s "
            "%(message)s"
        )
    )

    engine = EmpireConfigurationEngine(
        settings=Settings(),
        dry_run=not args.apply
    )

    result = engine.run(
        company_id=args.company_id,
        endpoint_name=args.endpoint,
        companies_only=args.companies_only,
        validate_watermarks=(
            not args.skip_watermark_validation
        )
    )

    print()
    print("=" * 80)
    print("SYNCHRONIZATION RESULT")
    print("=" * 80)

    print(
        json.dumps(
            result,
            indent=2,
            ensure_ascii=False
        )
    )

# Execute:

#
# kubectl port-forward \
#     -n trino \
#     svc/trino \
#     8083:8080





if __name__ == "__main__":

    main()
