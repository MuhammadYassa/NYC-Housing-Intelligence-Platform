"""One streaming COPY implementation for both HPD extractors."""

from collections.abc import Iterable

import psycopg
from psycopg import sql

from .source import STAGING_COLUMNS


def copy_rows(
    conn: psycopg.Connection, records: Iterable[tuple[str | None, ...]]
) -> int:
    """Caller owns the HPD lock and transaction; count rows actually submitted."""
    statement = sql.SQL("COPY staging.hpd_violations ({}) FROM STDIN").format(
        sql.SQL(", ").join(map(sql.Identifier, STAGING_COLUMNS))
    )
    count = 0
    with conn.cursor() as cursor, cursor.copy(statement) as copy:
        for record in records:
            if len(record) != len(STAGING_COLUMNS):
                raise ValueError("HPD record does not match staging column count")
            copy.write_row(record)
            count += 1
    return count
