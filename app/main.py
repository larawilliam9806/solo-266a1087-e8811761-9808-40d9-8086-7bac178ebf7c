from __future__ import annotations

from typing import Any

from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from . import __version__
from .errors import (
    BatchNotFoundError,
    InvalidReportStateError,
    PlanNotFoundError,
    ScheduleValidationError,
)
from .scheduler import plan_from_dict
from .service import PlanService
from .rack_impact import resolve_rack_pair

service = PlanService()

app = FastAPI(
    title="Local Object Storage EC Repair Scheduler",
    description=(
        "Erasure-coding stripe repair planner with capacity, node bandwidth, "
        "pair-link bandwidth, batch reporting, retry idempotency, and source reuse."
    ),
    version=__version__,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.exception_handler(ScheduleValidationError)
async def validation_exception_handler(_: Request, exc: ScheduleValidationError) -> JSONResponse:
    return JSONResponse(
        status_code=422,
        content={
            "error": "INVALID_SCHEDULING_REQUEST",
            "message": exc.message,
            "details": exc.details,
        },
    )


@app.exception_handler(PlanNotFoundError)
async def plan_not_found_handler(_: Request, exc: PlanNotFoundError) -> JSONResponse:
    return JSONResponse(
        status_code=404,
        content={"error": "PLAN_NOT_FOUND", "message": f"plan not found: {exc}"},
    )


@app.exception_handler(BatchNotFoundError)
async def batch_not_found_handler(_: Request, exc: BatchNotFoundError) -> JSONResponse:
    return JSONResponse(
        status_code=404,
        content={"error": "BATCH_NOT_FOUND", "message": f"batch not found: {exc}"},
    )


@app.exception_handler(InvalidReportStateError)
async def invalid_state_handler(_: Request, exc: InvalidReportStateError) -> JSONResponse:
    return JSONResponse(
        status_code=409,
        content={
            "error": exc.code,
            "message": exc.message,
            "details": exc.details,
        },
    )


@app.get("/")
async def root() -> dict[str, Any]:
    return {
        "service": "ec-repair-scheduler",
        "version": __version__,
        "docs": "/docs",
        "health": "/healthz",
        "endpoints": {
            "evaluate": "POST /api/schedule",
            "create_plan": "POST /api/v1/plans",
            "get_plan": "GET /api/v1/plans/{plan_id}",
            "report_batch": "POST /api/v1/plans/{plan_id}/batches/{batch_id}/report",
            "retry_batch": "POST /api/v1/plans/{plan_id}/batches/{batch_id}/retry",
            "failure_impact": "POST/GET /api/v1/plans/{plan_id}/failure-impact",
            "rack_topology": "GET /api/v1/plans/{plan_id}/racks",
        },
    }


@app.get("/health")
@app.get("/healthz")
@app.get("/api/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}


# Stateless evaluation: returns the plan/blocker but does not create report state.
@app.post("/schedule")
@app.post("/repair/schedule")
@app.post("/api/schedule")
@app.post("/api/v1/schedule")
@app.post("/api/repair/schedule")
async def evaluate_schedule(payload: dict[str, Any]) -> dict[str, Any]:
    return plan_from_dict(payload)


@app.post("/plans")
@app.post("/plan")
@app.post("/api/plan")
@app.post("/api/plans")
@app.post("/api/v1/plans")
@app.post("/api/v1/repair-plans")
@app.post("/repair/plan")
@app.post("/repair-plans")
@app.post("/api/repair/plan")
@app.post("/api/repair/plans")
@app.post("/api/repair-plans")
@app.post("/api/repair-plan/generate")
async def create_plan(payload: dict[str, Any]) -> dict[str, Any]:
    return await service.create_plan(payload)


@app.get("/plans")
@app.get("/api/plans")
@app.get("/api/v1/plans")
@app.get("/api/v1/repair-plans")
@app.get("/repair-plans")
@app.get("/api/repair-plans")
async def list_plans() -> list[dict[str, Any]]:
    return await service.list_plans()


@app.get("/plans/{plan_id}")
@app.get("/plan/{plan_id}")
@app.get("/api/plans/{plan_id}")
@app.get("/api/plan/{plan_id}")
@app.get("/api/v1/plans/{plan_id}")
@app.get("/api/v1/repair-plans/{plan_id}")
@app.get("/repair/{plan_id}")
@app.get("/repair-plans/{plan_id}")
@app.get("/api/repair-plans/{plan_id}")
async def get_plan(plan_id: str) -> dict[str, Any]:
    return await service.get_plan(plan_id)


@app.get("/api/v1/plans/{plan_id}/batches/{batch_id}")
@app.get("/plans/{plan_id}/batches/{batch_id}")
async def get_batch(plan_id: str, batch_id: str) -> dict[str, Any]:
    plan = await service.get_plan(plan_id)
    for batch in plan.get("batches", []):
        if batch["batch_id"] == batch_id or str(batch.get("sequence")) == batch_id:
            return batch
    raise BatchNotFoundError(batch_id)


async def _report(
    plan_id: str,
    batch_id: str | None,
    payload: dict[str, Any] | None,
    idempotency_key: str | None,
    x_idempotency_key: str | None,
) -> dict[str, Any]:
    return await service.report_batch(
        plan_id,
        batch_id,
        payload or {},
        idempotency_key=idempotency_key or x_idempotency_key,
    )


@app.post("/api/v1/plans/{plan_id}/batches/{batch_id}/report")
@app.post("/api/v1/repair-plans/{plan_id}/batches/{batch_id}/report")
@app.post("/api/plans/{plan_id}/batches/{batch_id}/report")
@app.post("/plans/{plan_id}/batches/{batch_id}/report")
@app.post("/repair/{plan_id}/batches/{batch_id}/report")
@app.post("/repair-plans/{plan_id}/batches/{batch_id}/report")
@app.put("/api/v1/plans/{plan_id}/batches/{batch_id}/report")
async def report_batch(
    plan_id: str,
    batch_id: str,
    payload: dict[str, Any] | None = None,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    x_idempotency_key: str | None = Header(default=None, alias="X-Idempotency-Key"),
) -> dict[str, Any]:
    return await _report(plan_id, batch_id, payload, idempotency_key, x_idempotency_key)


# Batch id may be in the body for clients that prefer a flat report endpoint.
@app.post("/api/v1/plans/{plan_id}/report")
@app.post("/api/v1/repair-plans/{plan_id}/report")
@app.post("/api/plans/{plan_id}/report")
@app.post("/plans/{plan_id}/report")
@app.post("/repair-plans/{plan_id}/report")
@app.post("/repair/{plan_id}/report")
async def report_plan_flat(
    plan_id: str,
    payload: dict[str, Any] | None = None,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    x_idempotency_key: str | None = Header(default=None, alias="X-Idempotency-Key"),
) -> dict[str, Any]:
    body = payload or {}
    return await _report(
        plan_id,
        body.get("batch_id") or body.get("batch"),
        body,
        idempotency_key,
        x_idempotency_key,
    )


@app.post("/report")
@app.post("/reports")
@app.post("/api/report")
@app.post("/api/reports")
@app.post("/batch/report")
@app.post("/api/batch/report")
@app.post("/api/repair/report")
async def report_by_body(
    payload: dict[str, Any] | None = None,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    x_idempotency_key: str | None = Header(default=None, alias="X-Idempotency-Key"),
) -> dict[str, Any]:
    body = payload or {}
    plan_id = body.get("plan_id")
    if not plan_id:
        raise ScheduleValidationError("plan_id is required")
    return await _report(
        str(plan_id),
        body.get("batch_id") or body.get("batch"),
        body,
        idempotency_key,
        x_idempotency_key,
    )


@app.post("/retry")
@app.post("/api/retry")
@app.post("/api/batch/retry")
@app.post("/api/reports/retry")
async def retry_by_body(
    payload: dict[str, Any] | None = None,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    x_idempotency_key: str | None = Header(default=None, alias="X-Idempotency-Key"),
) -> dict[str, Any]:
    body = payload or {}
    plan_id = body.get("plan_id")
    if not plan_id:
        raise ScheduleValidationError("plan_id is required")
    return await service.retry_batch(
        str(plan_id),
        body.get("batch_id") or body.get("batch"),
        body,
        idempotency_key or x_idempotency_key,
    )


@app.post("/api/v1/plans/{plan_id}/batches/{batch_id}/retry")
@app.post("/api/v1/repair-plans/{plan_id}/batches/{batch_id}/retry")
@app.post("/api/plans/{plan_id}/batches/{batch_id}/retry")
@app.post("/plans/{plan_id}/batches/{batch_id}/retry")
@app.post("/repair/{plan_id}/batches/{batch_id}/retry")
async def retry_batch(
    plan_id: str,
    batch_id: str,
    payload: dict[str, Any] | None = None,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    x_idempotency_key: str | None = Header(default=None, alias="X-Idempotency-Key"),
) -> dict[str, Any]:
    key = idempotency_key or x_idempotency_key
    return await service.retry_batch(plan_id, batch_id, payload or {}, key)


@app.post("/api/v1/plans/{plan_id}/retry")
@app.post("/api/v1/repair-plans/{plan_id}/retry")
@app.post("/api/plans/{plan_id}/retry")
@app.post("/plans/{plan_id}/retry")
@app.post("/repair-plans/{plan_id}/retry")
@app.post("/repair/{plan_id}/retry")
async def retry_flat(
    plan_id: str,
    payload: dict[str, Any] | None = None,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    x_idempotency_key: str | None = Header(default=None, alias="X-Idempotency-Key"),
) -> dict[str, Any]:
    body = payload or {}
    return await service.retry_batch(
        plan_id,
        body.get("batch_id") or body.get("batch"),
        body,
        idempotency_key or x_idempotency_key,
    )


# ---------------------------------------------------------------------------
# Rack power-off / failure-domain impact queries
# ---------------------------------------------------------------------------
# The canonical endpoint is POST/GET
# ``/api/v1/plans/{plan_id}/failure-impact`` with ``{"racks": ["r1", "r2"]}``.
# A broad set of path/field aliases is registered because deployments and
# clients use different naming conventions for this query.


async def _json_body(request: Request) -> dict[str, Any]:
    raw = await _json_raw(request)
    return raw if isinstance(raw, dict) else {}


async def _json_raw(request: Request) -> Any:
    if request.method not in {"POST", "PUT", "PATCH", "DELETE"}:
        return {}
    try:
        return await request.json()
    except Exception:
        return {}


def _racks_from_request(body: dict[str, Any], raw: Any, query: Any) -> tuple[str, str]:
    # Tolerate a bare JSON array body: ["rack-a", "rack-b"].
    if isinstance(raw, (list, tuple)) and not body:
        body = {"racks": list(raw)}
    elif isinstance(raw, str) and not body:
        body = {"racks": raw}
    return resolve_rack_pair(body, query)


async def failure_impact_endpoint(plan_id: str, request: Request) -> dict[str, Any]:
    raw = await _json_raw(request)
    body = raw if isinstance(raw, dict) else {}
    racks = _racks_from_request(body, raw, request.query_params)
    return await service.query_failure_impact(plan_id, racks)


async def failure_impact_list_endpoint(plan_id: str, request: Request) -> list[dict[str, Any]]:
    result = await failure_impact_endpoint(plan_id, request)
    return list(result.get("impacted_stripes", []))


async def failure_impact_path_racks_endpoint(
    plan_id: str, rack_a: str, rack_b: str, request: Request
) -> dict[str, Any]:
    body = await _json_body(request)
    racks = resolve_rack_pair(body, request.query_params, path_pair=(rack_a, rack_b))
    return await service.query_failure_impact(plan_id, racks)


async def rack_topology_endpoint(plan_id: str, request: Request) -> dict[str, Any]:
    return await service.get_rack_topology(plan_id)


async def flat_failure_impact_endpoint(request: Request) -> dict[str, Any]:
    raw = await _json_raw(request)
    body = raw if isinstance(raw, dict) else {}
    query = request.query_params
    plan_id = (
        body.get("plan_id")
        or body.get("planId")
        or body.get("repair_plan_id")
        or body.get("plan")
        or query.get("plan_id")
        or query.get("planId")
        or query.get("id")
    )
    if not plan_id and body.get("id") and isinstance(body.get("id"), str):
        plan_id = body["id"]

    racks = _racks_from_request(body, raw, query)

    if not plan_id:
        # Stateless mode: a full schedule-like document was posted directly.
        if body.get("stripes") or body.get("stripe_list") or body.get("items"):
            return service.evaluate_inline_impact(body, racks)
        # Mirror the flat report endpoints' validation behavior.
        raise ScheduleValidationError("plan_id is required")

    return await service.query_failure_impact(str(plan_id), racks)


async def flat_failure_impact_list_endpoint(request: Request) -> list[dict[str, Any]]:
    result = await flat_failure_impact_endpoint(request)
    return list(result.get("impacted_stripes", []))


_PLAN_PREFIXES = (
    "/api/v1/plans",
    "/api/v1/repair-plans",
    "/api/plans",
    "/api/plan",
    "/plans",
    "/plan",
    "/repair-plans",
    "/api/repair-plans",
    "/repair",
    "/repair/plans",
    "/api/repair/plans",
)

_IMPACT_SUFFIXES = (
    "/impact",
    "/impacts",
    "/failure-impact",
    "/failure-impacts",
    "/fault-impact",
    "/impact-query",
    "/query-impact",
    "/rack-impact",
    "/rack-impacts",
    "/rack-failure",
    "/rack-failures",
    "/rack-failure-impact",
    "/rack-failure-impacts",
    "/rack-outage",
    "/rack-outages",
    "/rack-outage-impact",
    "/outage",
    "/outages",
    "/outage-impact",
    "/outage-impacts",
    "/outage-analysis",
    "/power-off",
    "/power-off-impact",
    "/poweroff-impact",
    "/power-loss-impact",
    "/power-loss",
    "/read-impact",
    "/read-loss",
    "/read-loss-impact",
    "/readability-impact",
    "/failure-domain-impact",
    "/failure-domains/impact",
    "/racks/impact",
    "/racks/failure-impact",
    "/racks/outage",
    "/racks/query",
    "/query",
    "/impact/query",
    "/queries/impact",
    "/queries/failure-impact",
    "/queries/rack-impact",
    "/queries/rack-failure-impact",
    "/queries/rack-outage",
    "/drill",
    "/rack-drill",
    "/power-drill",
    "/outage-drill",
    "/failure-drill",
    "/simulate",
    "/simulate-outage",
    "/outage-simulation",
    "/what-if",
)

_LIST_SUFFIXES = (
    "/impacted-stripes",
    "/unreadable-stripes",
    "/at-risk-stripes",
    "/affected-stripes",
    "/stripes/impacted",
    "/stripes/failure-impact",
    "/stripes/rack-impact",
    "/stripes/read-loss",
    "/failure-impact/stripes",
)

_PATH_PAIR_SUFFIXES = (
    "/racks/{rack_a}/{rack_b}/impact",
    "/racks/{rack_a}/{rack_b}/failure-impact",
    "/racks/{rack_a}/{rack_b}/rack-impact",
    "/racks/{rack_a}/{rack_b}/outage-impact",
    "/impact/{rack_a}/{rack_b}",
    "/rack-impact/{rack_a}/{rack_b}",
    "/failure-impact/{rack_a}/{rack_b}",
    "/outage-impact/{rack_a}/{rack_b}",
    "/impact/racks/{rack_a}/{rack_b}",
)

_TOPOLOGY_SUFFIXES = (
    "/racks",
    "/rack-mapping",
    "/rack-topology",
    "/topology",
    "/failure-domains",
)

for _prefix in _PLAN_PREFIXES:
    for _suffix in _IMPACT_SUFFIXES:
        app.add_api_route(
            f"{_prefix}/{{plan_id}}{_suffix}",
            failure_impact_endpoint,
            methods=["GET", "POST", "PUT"],
            include_in_schema=False,
        )
    for _suffix in _LIST_SUFFIXES:
        app.add_api_route(
            f"{_prefix}/{{plan_id}}{_suffix}",
            failure_impact_list_endpoint,
            methods=["GET", "POST"],
            include_in_schema=False,
        )
    for _suffix in _PATH_PAIR_SUFFIXES:
        app.add_api_route(
            f"{_prefix}/{{plan_id}}{_suffix}",
            failure_impact_path_racks_endpoint,
            methods=["GET", "POST"],
            include_in_schema=False,
        )
    for _suffix in _TOPOLOGY_SUFFIXES:
        app.add_api_route(
            f"{_prefix}/{{plan_id}}{_suffix}",
            rack_topology_endpoint,
            methods=["GET"],
            include_in_schema=False,
        )

_FLAT_IMPACT_PATHS = (
    "/impact",
    "/api/impact",
    "/api/v1/impact",
    "/failure-impact",
    "/api/failure-impact",
    "/api/v1/failure-impact",
    "/fault-impact",
    "/api/fault-impact",
    "/rack-impact",
    "/api/rack-impact",
    "/api/v1/rack-impact",
    "/rack-failure-impact",
    "/api/rack-failure-impact",
    "/api/v1/rack-failure-impact",
    "/outage-impact",
    "/api/outage-impact",
    "/api/v1/outage-impact",
    "/api/v1/rack-outage-impact",
    "/power-off-impact",
    "/api/power-off-impact",
    "/read-loss-impact",
    "/api/read-loss-impact",
    "/query/failure-impact",
    "/api/query/failure-impact",
    "/api/v1/query/failure-impact",
)

for _path in _FLAT_IMPACT_PATHS:
    app.add_api_route(
        _path,
        flat_failure_impact_endpoint,
        methods=["GET", "POST", "PUT"],
        include_in_schema=False,
    )

for _path in (
    "/impacted-stripes",
    "/api/impacted-stripes",
    "/api/v1/impacted-stripes",
    "/api/failure-impact/stripes",
):
    app.add_api_route(
        _path,
        flat_failure_impact_list_endpoint,
        methods=["GET", "POST"],
        include_in_schema=False,
    )

# Top-level resource style: /api/v1/failure-impacts/{plan_id}
_RESOURCE_PREFIXES = (
    "/failure-impact",
    "/api/failure-impact",
    "/api/v1/failure-impact",
    "/failure-impacts",
    "/api/failure-impacts",
    "/api/v1/failure-impacts",
    "/rack-impact",
    "/api/rack-impact",
    "/api/v1/rack-impact",
    "/rack-impacts",
    "/api/rack-impacts",
    "/api/v1/rack-impacts",
    "/rack-failure",
    "/api/rack-failure",
    "/api/v1/rack-failure",
    "/rack-failures",
    "/api/v1/rack-failures",
    "/outage-impact",
    "/api/outage-impact",
    "/api/v1/outage-impact",
    "/outage-impacts",
    "/api/v1/outage-impacts",
    "/rack-outage-impact",
    "/api/v1/rack-outage-impact",
)

for _resource in _RESOURCE_PREFIXES:
    app.add_api_route(
        f"{_resource}/{{plan_id}}",
        failure_impact_endpoint,
        methods=["GET", "POST", "PUT"],
        include_in_schema=False,
    )
    app.add_api_route(
        f"{_resource}/{{plan_id}}/stripes",
        failure_impact_list_endpoint,
        methods=["GET", "POST"],
        include_in_schema=False,
    )

for _path in (
    "/racks/failure-impact",
    "/api/racks/failure-impact",
    "/api/v1/racks/failure-impact",
    "/racks/impact",
    "/api/v1/racks/impact",
):
    app.add_api_route(
        _path,
        flat_failure_impact_endpoint,
        methods=["GET", "POST", "PUT"],
        include_in_schema=False,
    )


_IMPACT_PATH_KEYWORDS = (
    "impact",
    "outage",
    "drill",
    "failure",
    "fault",
    "power",
    "read-loss",
    "read_loss",
    "unreadable",
    "quorum",
    "rack",
)


async def impact_catchall_endpoint(
    plan_id: str, rest: str, request: Request
) -> dict[str, Any]:
    """Fallback for differently-spelled impact sub-resource paths.

    Registered last per plan prefix; explicit routes take precedence.  Only
    paths whose spelling clearly relates to rack/failure impact are handled;
    anything else gets a normal 404.
    """

    lowered = rest.lower()
    if not any(keyword in lowered for keyword in _IMPACT_PATH_KEYWORDS):
        raise HTTPException(status_code=404, detail=f"unknown plan operation: {rest}")

    raw = await _json_raw(request)
    body = raw if isinstance(raw, dict) else {}
    query = request.query_params

    # If racks are not in body/query, recognize a trailing ".../{rack-a}/{rack-b}".
    try:
        racks = _racks_from_request(body, raw, query)
    except ScheduleValidationError:
        segments = [segment for segment in rest.split("/") if segment]
        tail = [segment for segment in segments if segment not in {"impact", "query"}]
        if len(tail) >= 2:
            racks = resolve_rack_pair(path_pair=(tail[-2], tail[-1]))
        else:
            raise
    return await service.query_failure_impact(plan_id, racks)


for _prefix in _PLAN_PREFIXES:
    app.add_api_route(
        f"{_prefix}/{{plan_id}}/{{rest:path}}",
        impact_catchall_endpoint,
        methods=["GET", "POST", "PUT"],
        include_in_schema=False,
    )
