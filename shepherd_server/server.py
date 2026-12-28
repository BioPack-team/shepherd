"""Shepherd ARA."""

import asyncio
import json
import logging
import time
import uuid
from contextlib import asynccontextmanager

from fastapi import Body, FastAPI, Response, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.openapi.docs import (
    get_swagger_ui_html,
)
from fastapi.staticfiles import StaticFiles
from starlette.responses import HTMLResponse

from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor

from shepherd_server.aras.aragorn import ARAGORN
from shepherd_server.aras.arax import ARAX, arax_background_tasks
from shepherd_server.aras.ars import ARS
from shepherd_server.aras.bte import BTE
from shepherd_server.aras.sipr import SIPR
from shepherd_server.base_routes import base_router
from shepherd_server.openapi import set_open_api_schema
from shepherd_utils.broker import add_task
from shepherd_utils.config import settings
from shepherd_utils.db import (
    initialize_db,
    monitor_event_loop_lag,
    shutdown_db,
)
from shepherd_utils.logger import QueryLogger, setup_logging
from shepherd_utils.otel import setup_tracer

setup_logging()
tracer = setup_tracer("shepherd-server")


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Handle db connection, and the ARAX API's background work."""
    await initialize_db()
    # Logs EVENT_LOOP_LAG when inline CPU work stalls this process -- the
    # counterpart to the PG_SLOW lines when telling a slow database apart from
    # a busy server during pool exhaustion.
    lag_monitor = asyncio.create_task(
        monitor_event_loop_lag(logging.getLogger("shepherd.server"))
    )
    arax_tasks = None
    if settings.arax_background_tasks:
        arax_tasks = asyncio.create_task(arax_background_tasks())
    yield
    lag_monitor.cancel()
    if arax_tasks is not None:
        arax_tasks.cancel()
    await shutdown_db()


APP = FastAPI(
    title="BioPack Shepherd",
    lifespan=lifespan,
    docs_url=None,
)

APP.include_router(base_router, prefix="")

# Each of these is created with telemetry={"tracing": False}. FastAPI 0.142 and
# later trace requests themselves. They leave APP to FastAPIInstrumentor (below)
# but not a mounted app, so its requests would get a second server span. Older
# versions ignore the argument.
APP.mount("/aragorn", ARAGORN)
APP.mount("/arax", ARAX)
# The Translator ARS surface (hosted port of NCATSTranslator/Relay)
APP.mount("/ars", ARS)
APP.mount("/bte", BTE)
APP.mount("/sipr", SIPR)

# Any origin may call the API, but without credentials: with credentials
# allowed, a wildcard origin makes the middleware echo back whatever Origin
# asked, letting any site make credentialed requests. Nothing here uses
# cookies; the token-gated routes take an Authorization header.
APP.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)

APP.mount("/static", StaticFiles(directory="shepherd_server/static"), name="static")

FastAPIInstrumentor.instrument_app(
    APP,
    excluded_urls="docs,openapi.json",
    # Drop the per-ASGI-message receive/send spans.
    # They represent individual events that are part of a larger message
    # and can flood the OTEL backend with traces that aren't interesting.
    exclude_spans=["receive", "send"],
)


@APP.get("/docs", include_in_schema=False)
async def custom_swagger_ui_html(req: Request) -> HTMLResponse:
    """Customize Swagger UI."""
    root_path = req.scope.get("root_path", "").rstrip("/")
    openapi_url = root_path + APP.openapi_url
    swagger_favicon_url = root_path + "/static/favicon.png"
    return get_swagger_ui_html(
        openapi_url=openapi_url,
        title=APP.title + " - Swagger UI",
        swagger_favicon_url=swagger_favicon_url,
    )


set_open_api_schema(
    APP,
    infores="infores:shepherd",
)
