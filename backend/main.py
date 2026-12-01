from __future__ import annotations

from contextlib import asynccontextmanager
from typing import AsyncGenerator

from fastapi import Depends, FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from sqlalchemy.engine import Engine

from backend.db import create_database_engine, create_session_factory
from backend.dependencies import require_roles
from backend.models import Base
from backend.routers import auth, tower
from backend.settings import Settings


def create_app(settings: Settings | None = None, engine: Engine | None = None) -> FastAPI:
    app_settings = settings or Settings()
    injected_engine = engine

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
        active_engine = injected_engine or create_database_engine(app_settings)
        app.state.engine = active_engine
        app.state.session_factory = create_session_factory(active_engine)
        Base.metadata.create_all(active_engine)
        try:
            yield
        finally:
            if injected_engine is None:
                active_engine.dispose()

    app = FastAPI(title="ChurnGuard API", debug=False, lifespan=lifespan)
    app.state.settings = app_settings

    if app_settings.cors_origin_list:
        app.add_middleware(
            CORSMiddleware,
            allow_origins=app_settings.cors_origin_list,
            allow_credentials="*" not in app_settings.cors_origin_list,
            allow_methods=["GET", "POST", "PATCH"],
            allow_headers=["Authorization", "Content-Type"],
        )

    @app.exception_handler(RequestValidationError)
    async def validation_error_handler(
        _request: Request,
        exc: RequestValidationError,
    ) -> JSONResponse:
        safe_errors = [
            {"loc": error["loc"], "msg": error["msg"], "type": error["type"]}
            for error in exc.errors()
        ]
        return JSONResponse(status_code=422, content={"detail": safe_errors})

    @app.get(
        "/api/health",
        dependencies=[Depends(require_roles("field", "retention", "management"))],
    )
    def health() -> dict[str, str]:
        return {"status": "ok"}

    app.include_router(auth.router)
    app.include_router(tower.router)
    return app


app = create_app()
