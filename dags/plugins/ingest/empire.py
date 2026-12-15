import base64
import logging
import time
import json

import requests
import pyarrow as pa

from decimal import Decimal
from datetime import date, datetime
from urllib.parse import urljoin, urlsplit
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from plugins.ingest import config
from .config import (
    EMPIRE_WATERMARK_TEST_DATE,
)
logger = logging.getLogger(__name__)


class EmpireODataError(RuntimeError):

    def __init__(self, status_code, response_body):

        self.status_code = status_code
        self.response_body = response_body

        super().__init__(
            f"Empire OData request failed: HTTP {status_code}\n"
            f"Response body: {response_body[:4000]}"
        )

class EmpireIngestEngine:

    def __init__(
        self,
        api_url: str = config.EMPIRE_CONNECTION_URL,
        client_id: str = config.EMPIRE_CLIENT_ID,
        client_secret: str = config.EMPIRE_CLIENT_SECRET,
        authority_url: str = config.EMPIRE_AUTHORITY_URL,
        scope: str = config.EMPIRE_SCOPE,
        username: str = config.EMPIRE_USERNAME,
        password: str = config.EMPIRE_PASSWORD,
        company: str = config.EMPIRE_COMPANY,
        tenant: str = config.EMPIRE_ODATA_TENANT,
        page_size: int = config.EMPIRE_PAGE_SIZE,
        batch_size: int = 50000,
        max_retries: int = 5,
    ):

        if not all([
            api_url, client_id, client_secret,
            authority_url, scope, username, password
        ]):
            raise ValueError(
                "Missing required Empire configuration"
            )

        if batch_size <= 0 or page_size <= 0:
            raise ValueError("Invalid batch or page size")

        self.api_url = api_url.rstrip("/") + "/"
        self.client_id = client_id
        self.client_secret = client_secret
        self.authority_url = authority_url.rstrip("/")
        self.scope = scope
        self.username = username
        self.password = password

        self.company = company
        self.tenant = tenant
        self.page_size = page_size
        self.batch_size = batch_size

        self.access_token = None
        self.token_expires_at = 0

        self.session = requests.Session()

        retry = Retry(
            total=max_retries,
            connect=max_retries,
            read=max_retries,
            backoff_factor=2,
            status_forcelist=[
                429, 500, 502, 503, 504
            ],
            allowed_methods=["GET"],
            respect_retry_after_header=True
        )

        adapter = HTTPAdapter(
            max_retries=retry,
            pool_connections=4,
            pool_maxsize=4
        )

        self.session.mount("https://", adapter)

    # -------------------------
    # Connection / authentication
    # -------------------------

    def _connect(self, force=False):

        if (
            not force
            and self.access_token
            and time.time() < self.token_expires_at
        ):
            return self.access_token

        token_url = (
            f"{self.authority_url}/oauth2/v2.0/token"
        )

        basic_auth = base64.b64encode(
            f"{self.client_id}:{self.client_secret}"
            .encode()
        ).decode()

        headers = {
            "Authorization": f"Basic {basic_auth}",
            "Content-Type": (
                "application/x-www-form-urlencoded"
            )
        }

        data = {
            "grant_type": "password",
            "scope": (
                self.scope
                if isinstance(self.scope, str)
                else " ".join(self.scope)
            ),
            "username": self.username,
            "password": self.password
        }

        with self.session.post(
            token_url,
            headers=headers,
            data=data,
            timeout=(30, 120),
            allow_redirects=False
        ) as response:

            if response.status_code != 200:
                raise RuntimeError(
                    "Empire authentication failed: "
                    f"HTTP {response.status_code}"
                )

            token_data = response.json()

        self.access_token = token_data["access_token"]

        self.token_expires_at = (
            time.time()
            + int(token_data.get("expires_in", 3600))
            - 60
        )

        return self.access_token

    # -------------------------
    # HTTP request
    # -------------------------

    def _get_page(self, url, params=None):

        parsed_url = urlsplit(url)

        if parsed_url.scheme != "https":
            raise RuntimeError(
                "Empire API requires HTTPS"
            )

        if parsed_url.hostname not in config.EMPIRE_ALLOWED_HOSTS:
            raise RuntimeError(
                f"Unexpected Empire API hostname: "
                f"{parsed_url.hostname}"
            )

        if (
            parsed_url.port not in (None, 443)
            or parsed_url.username is not None
            or parsed_url.password is not None
        ):
            raise RuntimeError(
                "Unexpected Empire API URL configuration"
            )
        for attempt in range(2):

            token = self._connect(
                force=(attempt > 0)
            )

            headers = {
                "Authorization": f"Bearer {token}",
                "Accept": "application/json",
                "Accept-Language": "nl-NL",
                "Prefer": (
                    f"odata.maxpagesize={self.page_size}"
                )
            }

            with self.session.get(
                url,
                headers=headers,
                params=params,
                timeout=(30, 300),
                allow_redirects=False
            ) as response:

                if (
                    response.status_code == 401
                    and attempt == 0
                ):
                    continue

                if response.status_code != 200:
                    raise EmpireODataError(
                        status_code=response.status_code,
                        response_body=response.text
                    )

                # Preserve decimal precision
                return response.json(
                    parse_float=Decimal
                )

        raise RuntimeError(
            "Empire authentication refresh failed"
        )

    # -------------------------
    # OData pagination
    # -------------------------

    def _stream_pages(self, url, params=None):

        page_number = 0
        total_rows = 0
        seen_urls = set()

        while url:

            if url in seen_urls:
                raise RuntimeError(
                    "OData pagination loop detected"
                )

            seen_urls.add(url)

            data = self._get_page(
                url,
                params=params
            )

            records = data["value"]

            if not isinstance(records, list):
                raise ValueError(
                    "Invalid OData response"
                )

            page_number += 1
            total_rows += len(records)

            logger.info(
                "Empire page %s: %s rows, total %s",
                page_number,
                len(records),
                total_rows
            )

            if records:
                yield records

            next_link = data.get("@odata.nextLink")

            if next_link:
                url = urljoin(url, next_link)
            else:
                url = None

            # nextLink already contains the parameters
            params = None

        logger.info(
            "Empire extraction completed: "
            "%s pages, %s rows",
            page_number,
            total_rows
        )

    # -------------------------
    # Arrow schema helpers
    # -------------------------

    def _infer_schema(self, records):

        columns = dict.fromkeys(
            key
            for record in records
            for key in record
            if not key.startswith("@odata.")
        )

        fields = []

        for column in columns:

            values = [
                record.get(column)
                for record in records
            ]

            inferred_type = pa.array(values).type

            if pa.types.is_null(inferred_type):
                inferred_type = pa.string()

            elif pa.types.is_decimal(inferred_type):
                inferred_type = pa.decimal128(
                    38,
                    inferred_type.scale
                )

            fields.append(
                pa.field(
                    column,
                    inferred_type,
                    nullable=True
                )
            )

        return pa.schema(fields)

    def _convert_value(self, value, arrow_type):

        if value is None:
            return None

        if pa.types.is_decimal(arrow_type):
            return Decimal(str(value))

        if pa.types.is_date(arrow_type):
            if isinstance(value, str):
                return date.fromisoformat(value)

        if pa.types.is_timestamp(arrow_type):
            if isinstance(value, str):
                return datetime.fromisoformat(
                    value.replace("Z", "+00:00")
                )

        if pa.types.is_string(arrow_type):

            if isinstance(value, (dict, list)):
                return json.dumps(
                    value,
                    default=str,
                    ensure_ascii=False
                )

            return str(value)

        return value

    def _records_to_batch(self, records, schema):

        known_columns = set(schema.names)

        incoming_columns = {
            key
            for record in records
            for key in record
            if not key.startswith("@odata.")
        }

        unknown_columns = (
            incoming_columns - known_columns
        )

        if unknown_columns:
            raise ValueError(
                f"Unexpected OData columns: "
                f"{sorted(unknown_columns)}"
            )

        arrays = []

        for field in schema:

            values = [
                self._convert_value(
                    record.get(field.name),
                    field.type
                )
                for record in records
            ]

            arrays.append(
                pa.array(
                    values,
                    type=field.type
                )
            )

        return pa.RecordBatch.from_arrays(
            arrays,
            schema=schema
        )

    # -------------------------
    # Core streaming extract
    # -------------------------

    def _stream_query_to_arrow(
        self,
        url,
        params=None,
        arrow_schema=None
    ):

        buffer = []
        target_schema = arrow_schema

        def create_batch(records):

            nonlocal target_schema

            if target_schema is None:
                target_schema = self._infer_schema(
                    records
                )

            return self._records_to_batch(
                records,
                target_schema
            )

        for records in self._stream_pages(
            url,
            params=params
        ):

            buffer.extend(records)

            while len(buffer) >= self.batch_size:

                chunk = buffer[:self.batch_size]
                del buffer[:self.batch_size]

                yield create_batch(chunk)

        if buffer:
            yield create_batch(buffer)

        elif target_schema is not None:

            # Valid empty batch for an empty source
            # or after an exact multiple of batch_size.
            yield pa.RecordBatch.from_arrays(
                [
                    pa.array([], type=field.type)
                    for field in target_schema
                ],
                schema=target_schema
            )

    # -------------------------
    # Public API
    # -------------------------

    def get_metadata(self, source, schema):

        url = urljoin(
            self.api_url,
            f"api/{source}/{schema}/$metadata"
        )

        headers = {
            "Authorization": f"Bearer {self._connect()}",
            "Accept": "application/xml"
        }

        with self.session.get(
            url,
            headers=headers,
            params={
                "tenant": self.tenant,
                "company": self.company
            },
            timeout=(30, 120),
            allow_redirects=False
        ) as response:

            if response.status_code != 200:
                raise RuntimeError(
                    f"Metadata request failed: "
                    f"HTTP {response.status_code}"
                )

            return response.text

    def ingest_full_table(
        self,
        source,
        schema,
        table,
        arrow_schema=None,
        odata_filter=None,
        select_columns=None
    ):

        # Example:
        # source = zig
        # schema = tablesHousing/v2.1
        # table = propertyValuationHeaders

        endpoint = (
            f"api/{source.strip('/')}/"
            f"{schema.strip('/')}/"
            f"{table.strip('/')}"
        )

        url = urljoin(
            self.api_url,
            endpoint
        )

        params = {
            "tenant": self.tenant,
            "company": self.company
        }

        if odata_filter:
            params["$filter"] = odata_filter

        if select_columns:
            params["$select"] = ",".join(
                select_columns
            )

        return self._stream_query_to_arrow(
            url,
            params=params,
            arrow_schema=arrow_schema
        )

    def close(self):
        self.session.close()

    def __enter__(self):
        return self

    def __exit__(
        self,
        exc_type,
        exc_value,
        traceback
    ):
        self.close()

    def test_watermark_filter(
        self,
        source,
        schema,
        table,
        column,
        edm_type,
        test_date=EMPIRE_WATERMARK_TEST_DATE
    ):

        if edm_type == "Edm.Date":

            filter_value = test_date

        elif edm_type == "Edm.DateTimeOffset":

            filter_value = f"{test_date}T00:00:00Z"

        elif edm_type == "Edm.DateTime":

            filter_value = f"{test_date}T00:00:00"

        else:

            return {
                "column": column,
                "type": edm_type,
                "status": "unsupported_type",
                "filterable": None,
                "error": f"Unsupported type: {edm_type}"
            }

        url = urljoin(
            self.api_url,
            f"api/{source}/{schema}/{table}"
        )

        filter_expression = (
            f"{column} ge {filter_value}"
        )

        params = {
            "tenant": self.tenant,
            "company": self.company,
            "$top": 1,
            "$select": column,
            "$filter": filter_expression
        }
        try:

            data = self._get_page(
                url=url,
                params=params
            )

            return {
                "column": column,
                "type": edm_type,
                "status": "supported",
                "filterable": True,
                "filter": filter_expression,
                "rows_returned": len(data.get("value", [])),
                "error": None
            }

        except EmpireODataError as exc:

            message = exc.response_body.lower()

            unsupported_messages = (
                "not available for filtering",
                "not supported for filtering",
                "cannot be used in a filter",
                "cannot be filtered",
                "not filterable",
                "not allowed in a filter",
            )

            if (
                exc.status_code == 400
                and any(
                    phrase in message
                    for phrase in unsupported_messages
                )
            ):

                status = "not_filterable"
                filterable = False

            else:

                status = "validation_error"
                filterable = None

            return {
                "column": column,
                "type": edm_type,
                "status": status,
                "filterable": filterable,
                "http_status": exc.status_code,
                "filter": filter_expression,
                "error": exc.response_body[:2000]
            }

        except requests.RequestException as exc:

            return {
                "column": column,
                "type": edm_type,
                "status": "connection_error",
                "filterable": None,
                "error": type(exc).__name__
            }


    def test_watermark_candidates(
        self,
        source,
        schema,
        table,
        candidates
    ):

        results = []

        for candidate in candidates:

            result = self.test_watermark_filter(
                source=source,
                schema=schema,
                table=table,
                column=candidate["name"],
                edm_type=candidate["type"]
            )

            results.append(result)

        selected = next(
            (
                result["column"]
                for result in results
                if result["filterable"] is True
            ),
            None
        )

        return {
            "source": source,
            "schema": schema,
            "table": table,
            "selected_watermark": selected,
            "results": results
        }

    def get_entity_definitions(
        self,
        source: str,
        schema: str
    ) -> dict:

        url = urljoin(
            self.api_url,
            f"api/{source}/{schema}/entityDefinitions"
        )

        params = {
            "tenant": self.tenant,
            "company": self.company
        }

        records = []

        for page in self._stream_pages(
            url=url,
            params=params
        ):

            records.extend(page)

        records.sort(
            key=lambda item: (
                item.get("entitySetName") or "",
                item.get("entityName") or ""
            )
        )

        return {
            "value": records
        }

    def get_companies(
        self,
        source: str = config.EMPIRE_COMPANIES_SOURCE,
        schema: str = config.EMPIRE_COMPANIES_SCHEMA
    ) -> list[dict]:

        url = urljoin(
            self.api_url,
            f"api/{source}/{schema}/companies"
        )

        params = {
            "tenant": self.tenant
        }

        companies = []

        for page in self._stream_pages(
            url=url,
            params=params
        ):

            companies.extend(page)

        companies.sort(
            key=lambda company: (
                company.get("name") or ""
            )
        )

        return companies