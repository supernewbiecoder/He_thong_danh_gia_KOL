from fastapi import APIRouter, Request

from ....core.database import get_connection

router = APIRouter()


@router.get("/health")
def health(request: Request) -> dict[str, str]:
    with get_connection(request) as connection:
        connection.execute("SELECT 1")
    return {"status": "ok"}
