from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

from .api.v1.router import api_router
from .core.config import settings
from .services.avatars import KOLAvatars


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    with ConnectionPool(
        settings.database_url,
        kwargs={"row_factory": dict_row, "autocommit": True},
        min_size=1,
        max_size=4,
        timeout=5,
        open=False,
    ) as pool:
        app.state.database_pool = pool
        app.state.kol_avatars = KOLAvatars(settings.youtube_api_key)
        try:
            yield
        finally:
            app.state.kol_avatars.close()


app = FastAPI(title="KOL Dashboard API", version="1.0.0", lifespan=lifespan)
app.add_middleware(
    CORSMiddleware,
    allow_origins=list(settings.cors_allow_origins),
    allow_credentials=False,
    allow_methods=["GET"],
    allow_headers=["*"],
)
app.include_router(api_router, prefix=settings.api_prefix)
