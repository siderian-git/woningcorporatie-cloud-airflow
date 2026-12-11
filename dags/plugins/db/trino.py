
from __future__ import annotations

from contextlib import closing

from trino.dbapi import connect

from plugins.db.settings import Settings


class TrinoSqlExecutor:

    name = "trino"

    def execute(
        self,
        sql: str,
        *,
        settings: Settings,
        params: list | tuple | None = None
    ):

        t = settings.trino

        try:

            with closing(
                connect(
                    host=t.host,
                    port=t.port,
                    user=t.user,
                    http_scheme=t.http_scheme,
                    catalog=t.catalog,
                    schema=t.schema_name,
                )
            ) as conn:

                with closing(conn.cursor()) as cur:

                    if params is None:
                        cur.execute(sql)
                    else:
                        cur.execute(sql, params)

                    rows = cur.fetchall()

                    cols = [
                        d[0]
                        for d in (cur.description or [])
                    ]

                    return cols, rows

        except Exception as e:

            raise RuntimeError(
                f"Trino execution failed: {e}"
            ) from e
