"""Control-plane JSON and streaming uplink traffic for the configured lab role."""
import asyncio
import json
import math
import os
import re
import time
import uuid
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Request as IncomingRequest
from pydantic import BaseModel, Field
from starlette.requests import ClientDisconnect
from starlette.responses import JSONResponse

import httpx

from app import upf

ROLE = os.environ["ROLE"]
NAME = os.getenv("COMPONENT", ROLE)
SLICE = os.getenv("SLICE_ID")
POD = os.getenv("HOSTNAME", NAME)
UPF_URL = os.getenv("UPF_URL", "http://upf-a.slice-a.svc.cluster.local:8080")


UPLOAD_MAX_BYTES = int(os.getenv("UPLOAD_MAX_BYTES", str(1024 ** 3)))
UPLOAD_MAX_ACTIVE = int(os.getenv("UPLOAD_MAX_ACTIVE", "0"))
UPLOAD_TIMEOUT = float(os.getenv("UPLOAD_TIMEOUT_SECONDS", "120"))
UPLOAD_LOG = os.getenv("UPLOAD_LOG", "0") == "1"
UPLOAD_PATHS = {"/upload", "/forward-upload", "/receive-upload"}


@asynccontextmanager
async def lifespan(instance):
    if UPLOAD_MAX_BYTES <= 0 or UPLOAD_MAX_ACTIVE < 0 or not math.isfinite(UPLOAD_TIMEOUT) or UPLOAD_TIMEOUT <= 0:
        raise ValueError("Invalid upload safety settings")
    instance.state.uploads = 0
    if ROLE == "upf":
        instance.state.session_key = os.environ["UPF_SESSION_KEY"].encode()
        instance.state.cpu_pool = upf.process_pool()
        instance.state.cpu_jobs = 0
    async with httpx.AsyncClient(
        trust_env=False, limits=httpx.Limits(max_connections=None, max_keepalive_connections=32),
        timeout=httpx.Timeout(UPLOAD_TIMEOUT, connect=10),
    ) as client:
        instance.state.client = client
        try:
            yield
        finally:
            if ROLE == "upf":
                instance.state.cpu_pool.shutdown(wait=True, cancel_futures=True)


app = FastAPI(title=f"5G lab | {NAME}", lifespan=lifespan)


class Registration(BaseModel):
    ue_id: str = Field(min_length=1, max_length=80)
    slice_id: str = Field(min_length=1, max_length=32)


class Traffic(Registration):
    session_id: str = Field(min_length=1, max_length=64)
    payload: str = Field(default="hello", max_length=1024)
    work_iterations: int = Field(default=0, ge=0, le=300_000)


@app.middleware("http")
async def trace(request, call_next):
    request_id = request.headers.get("X-Request-ID", "")
    if not re.fullmatch(r"[a-zA-Z0-9._-]{1,80}", request_id):
        request_id = uuid.uuid4().hex
    request.state.request_id = request_id
    started = time.perf_counter()
    status = 500
    try:
        response = await call_next(request)
        status = response.status_code
        response.headers["X-Request-ID"] = request_id
        return response
    finally:
        if request.url.path not in {"/healthz", "/readyz"} and (
            UPLOAD_LOG or request.url.path not in UPLOAD_PATHS
        ):
            print(json.dumps({
                "component": NAME, "pod": POD, "request_id": request_id,
                "method": request.method, "path": request.url.path, "status": status,
                "duration_ms": round((time.perf_counter() - started) * 1000, 2),
                "time_unix": time.time(),
            }), flush=True)


async def post(url, path, body, request):
    try:
        response = await app.state.client.post(
            url + path, json=body, headers={"X-Request-ID": request.state.request_id}, timeout=8,
        )
    except httpx.RequestError as error:
        raise HTTPException(503, f"Downstream unavailable: {url}") from error
    result = response.json()
    if response.is_error:
        raise HTTPException(response.status_code, result.get("detail", "Downstream request failed"))
    return result


def upload_headers(request):
    if request.headers.get("content-type", "").split(";", 1)[0].strip().lower() != "application/octet-stream":
        raise HTTPException(415, "Use application/octet-stream")
    headers = {name: request.headers.get(name, "") for name in ("X-UE-ID", "X-Slice-ID", "X-Session-ID")}
    for name, width in (("X-UE-ID", 80), ("X-Slice-ID", 32), ("X-Session-ID", 64)):
        if not re.fullmatch(r"[!-~]{1," + str(width) + r"}", headers[name]):
            raise HTTPException(400, f"Missing or invalid {name}")
    size = request.headers.get("content-length")
    if size is not None:
        if not size.isascii() or not size.isdecimal():
            raise HTTPException(400, "Invalid Content-Length")
        if int(size) > UPLOAD_MAX_BYTES:
            raise HTTPException(413, "Upload exceeds the byte limit")
    return {**headers, "X-Request-ID": request.state.request_id, "Content-Type": "application/octet-stream"}


async def chunks(request):
    received = 0
    async for chunk in request.stream():
        received += len(chunk)
        if received > UPLOAD_MAX_BYTES:
            raise HTTPException(413, "Upload exceeds the byte limit")
        if chunk:
            yield chunk


async def transfer(request, headers, target=None):
    result_headers = {"X-Lab-Stage": ROLE}
    if ROLE == "upf":
        result_headers.update({"X-UPF-Pod": POD, "X-UPF-Admitted": "0"})
    if UPLOAD_MAX_ACTIVE and app.state.uploads >= UPLOAD_MAX_ACTIVE:
        if ROLE == "ue":
            result_headers["X-UPF-Admitted"] = "0"
        return JSONResponse({"detail": f"{ROLE} upload capacity reached"}, 503, headers=result_headers)
    app.state.uploads += 1
    if ROLE == "upf":
        result_headers.update({"X-UPF-Admitted": "1", "X-UPF-Active": str(app.state.uploads)})
    try:
        async with asyncio.timeout(UPLOAD_TIMEOUT):
            if target is None:
                received = 0
                async for chunk in chunks(request):
                    received += len(chunk)
                return JSONResponse({
                    "application": NAME, "application_pod": POD, "bytes_received": received,
                    "request_id": request.state.request_id, "ue_id": headers["X-UE-ID"],
                }, headers=result_headers)

            # Pull the next inbound chunk only as the downstream HTTP client sends it.
            response = await app.state.client.post(target, content=chunks(request), headers=headers)
            if ROLE == "ue":
                result_headers.update({key: response.headers[key] for key in (
                    "X-UPF-Pod", "X-UPF-Admitted", "X-UPF-Active", "X-Lab-Stage",
                ) if key in response.headers})
            elif "X-Lab-Stage" in response.headers:
                result_headers["X-Lab-Stage"] = response.headers["X-Lab-Stage"]
            return JSONResponse(response.json(), response.status_code, headers=result_headers)
    except HTTPException as error:
        result_headers["X-Lab-Stage"] = ROLE
        return JSONResponse({"detail": error.detail}, error.status_code, headers=result_headers)
    except (TimeoutError, httpx.TimeoutException):
        return JSONResponse({"detail": f"{ROLE} upload timed out"}, 504, headers=result_headers)
    except ClientDisconnect:
        return JSONResponse({"detail": "Upload client disconnected"}, 499, headers=result_headers)
    except httpx.RequestError as error:
        message = f"{ROLE} downstream upload failed ({type(error).__name__}): {error}"[:512]
        return JSONResponse({"detail": message}, 502, headers=result_headers)
    except ValueError:
        return JSONResponse({"detail": f"{ROLE} downstream returned invalid JSON"}, 502, headers=result_headers)
    finally:
        app.state.uploads -= 1


def select_upf(slice_id):
    if slice_id != "slice-a":
        raise HTTPException(400, "slice_id must be slice-a")
    return UPF_URL


@app.get("/healthz")
@app.get("/readyz")
async def health():
    return {"component": NAME, "pod": POD}


if ROLE == "ue":
    @app.post("/register")
    async def ue_register(body: Registration, request: IncomingRequest):
        return await post(os.environ["AMF_URL"], "/register", body.model_dump(), request)

    @app.post("/traffic")
    async def ue_traffic(body: Traffic, request: IncomingRequest):
        return await post(select_upf(body.slice_id), "/forward", body.model_dump(), request)


    @app.post("/upload")
    async def ue_upload(request: IncomingRequest):
        try:
            headers = upload_headers(request)
            target = select_upf(headers["X-Slice-ID"]) + "/forward-upload"
        except HTTPException as error:
            return JSONResponse({"detail": error.detail}, error.status_code,
                                headers={"X-UPF-Admitted": "0", "X-Lab-Stage": ROLE})
        return await transfer(request, headers, target)


elif ROLE == "amf":
    @app.post("/register")
    async def amf_register(body: Registration, request: IncomingRequest):
        session = await post(os.environ["SMF_URL"], "/sessions", body.model_dump(), request)
        return {"registered": True, "amf": NAME, "request_id": request.state.request_id, **session}


elif ROLE == "smf":
    @app.post("/sessions")
    async def smf_session(body: Registration, request: IncomingRequest):
        upf_url = select_upf(body.slice_id)
        session = await post(upf_url, "/sessions", body.model_dump(), request)
        return {"smf": NAME, "upf_url": upf_url, **session}


elif ROLE == "upf":
    @app.post("/sessions", status_code=201)
    async def upf_session(body: Registration):
        if body.slice_id != SLICE:
            raise HTTPException(409, "Slice mismatch")
        session_id = upf.issue(app.state.session_key, body.ue_id, body.slice_id)
        return {**body.model_dump(), "session_id": session_id, "upf": NAME, "upf_pod": POD}

    @app.post("/forward")
    async def upf_forward(body: Traffic, request: IncomingRequest):
        if body.slice_id != SLICE:
            raise HTTPException(409, "Slice mismatch")
        if not upf.valid(app.state.session_key, body.session_id, body.ue_id, body.slice_id):
            raise HTTPException(404, "Unknown or expired session. Register again.")
        worker = None
        if body.work_iterations:
            if app.state.cpu_jobs >= 64:
                raise HTTPException(503, "Synthetic CPU queue capacity reached")
            app.state.cpu_jobs += 1
            try:
                worker = await asyncio.get_running_loop().run_in_executor(
                    app.state.cpu_pool, upf.hash_work, body.work_iterations,
                )
            finally:
                app.state.cpu_jobs -= 1
        result = await post(os.environ["APP_URL"], "/receive", body.model_dump(), request)
        return {**result, "upf": NAME, "upf_pod": POD,
                "work_iterations": body.work_iterations, "worker": worker}

    @app.post("/forward-upload")
    async def upf_upload(request: IncomingRequest):
        rejected = {"X-UPF-Pod": POD, "X-UPF-Admitted": "0", "X-Lab-Stage": ROLE}
        try:
            headers = upload_headers(request)
            if headers["X-Slice-ID"] != SLICE or not upf.valid(
                app.state.session_key, headers["X-Session-ID"], headers["X-UE-ID"], headers["X-Slice-ID"],
            ):
                raise HTTPException(401, "Unknown or expired session. Register again.")
        except HTTPException as error:
            return JSONResponse({"detail": error.detail}, error.status_code, headers=rejected)
        return await transfer(request, headers, os.environ["APP_URL"] + "/receive-upload")


elif ROLE == "application":
    @app.post("/receive")
    async def receive(body: Traffic, request: IncomingRequest):
        if body.slice_id != SLICE:
            raise HTTPException(409, "Slice mismatch")
        return {
            "application": NAME, "application_pod": POD, "slice_id": SLICE,
            "ue_id": body.ue_id, "session_id": body.session_id, "payload": body.payload,
            "request_id": request.state.request_id,
        }
    @app.post("/receive-upload")
    async def app_upload(request: IncomingRequest):
        headers = upload_headers(request)
        if headers["X-Slice-ID"] != SLICE:
            raise HTTPException(409, "Slice mismatch")
        return await transfer(request, headers)


else:
    raise RuntimeError(f"Unknown service role: {ROLE}")
