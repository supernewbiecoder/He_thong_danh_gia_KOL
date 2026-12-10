from __future__ import annotations

from contextlib import contextmanager
from typing import Any, Iterator

import psycopg
from fastapi import HTTPException, Request
from psycopg.rows import dict_row


@contextmanager
def get_connection(request: Request) -> Iterator[psycopg.Connection[Any]]:
    """Borrow a connection for one repository operation."""
    try:
        with request.app.state.database_pool.connection() as connection:
            yield connection
    except psycopg.Error as exc:
        raise HTTPException(status_code=503, detail="Database unavailable") from exc
