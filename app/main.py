"""HTTP/JSON emulator. Each process exposes only the routes for its configured role."""
import hashlib
import json
import os
import re
import threading
import time
import uuid
from collections import OrderedDict
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from fastapi import FastAPI, HTTPException, Request as IncomingRequest
from pydantic import BaseModel, Field

ROLE = os.environ["ROLE"]
NAME = os.getenv("COMPONENT", ROLE)
SLICE = os.getenv("SLICE_ID")
POD = os.getenv("HOSTNAME", NAME)
ROUTES = {
    slice_id: os.getenv(f"UPF_{suffix}_URL", f"http://upf-{suffix.lower()}.{slice_id}.svc.cluster.local:8080")
    for slice_id, suffix in (("slice-a", "A"), ("slice-b", "B"))
}
app = FastAPI(title=f"5G lab | {NAME}")
sessions = OrderedDict()
session_lock = threading.Lock()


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
        if request.url.path not in {"/healthz", "/readyz"}:
            print(json.dumps({
                "component": NAME, "pod": POD, "request_id": request_id,
                "method": request.method, "path": request.url.path, "status": status,
                "duration_ms": round((time.perf_counter() - started) * 1000, 2),
                "time_unix": time.time(),
            }), flush=True)


def post(url, path, body, request):
    outbound = Request(url + path, json.dumps(body).encode(), {
        "Content-Type": "application/json", "X-Request-ID": request.state.request_id,
    })
    try:
        with urlopen(outbound, timeout=8) as response:
            return json.load(response)
    except HTTPError as error:
        with error:
            detail = json.load(error).get("detail", "Downstream request failed")
        raise HTTPException(error.code, detail) from error
    except (URLError, TimeoutError, OSError) as error:
        raise HTTPException(503, f"Downstream unavailable: {url}") from error


def select_upf(slice_id):
    if slice_id not in ROUTES:
        raise HTTPException(400, "slice_id must be slice-a or slice-b")
    return ROUTES[slice_id]


@app.get("/healthz")
@app.get("/readyz")
def health():
    return {"component": NAME, "pod": POD}


if ROLE == "ue":
    @app.post("/register")
    def ue_register(body: Registration, request: IncomingRequest):
        return post(os.environ["AMF_URL"], "/register", body.model_dump(), request)

    @app.post("/traffic")
    def ue_traffic(body: Traffic, request: IncomingRequest):
        return post(select_upf(body.slice_id), "/forward", body.model_dump(), request)


elif ROLE == "amf":
    @app.post("/register")
    def amf_register(body: Registration, request: IncomingRequest):
        session = post(os.environ["SMF_URL"], "/sessions", body.model_dump(), request)
        return {"registered": True, "amf": NAME, "request_id": request.state.request_id, **session}


elif ROLE == "smf":
    @app.post("/sessions")
    def smf_session(body: Registration, request: IncomingRequest):
        upf_url = select_upf(body.slice_id)
        session = post(upf_url, "/sessions", body.model_dump(), request)
        return {"smf": NAME, "upf_url": upf_url, **session}


elif ROLE == "upf":
    @app.post("/sessions", status_code=201)
    def upf_session(body: Registration):
        if body.slice_id != SLICE:
            raise HTTPException(409, "Slice mismatch")
        session_id = uuid.uuid4().hex
        with session_lock:
            sessions[session_id] = body.ue_id
            if len(sessions) > 4096:
                sessions.popitem(last=False)
        return {**body.model_dump(), "session_id": session_id, "upf": NAME, "upf_pod": POD}

    @app.post("/forward")
    def forward(body: Traffic, request: IncomingRequest):
        if body.slice_id != SLICE:
            raise HTTPException(409, "Slice mismatch")
        with session_lock:
            if sessions.get(body.session_id) != body.ue_id:
                raise HTTPException(404, "Unknown session. Register again.")
        digest = b"5g-lab"
        for _ in range(body.work_iterations):
            digest = hashlib.sha256(digest).digest()
        result = post(os.environ["APP_URL"], "/receive", body.model_dump(), request)
        return {**result, "upf": NAME, "upf_pod": POD, "work_iterations": body.work_iterations}


elif ROLE == "application":
    @app.post("/receive")
    def receive(body: Traffic, request: IncomingRequest):
        if body.slice_id != SLICE:
            raise HTTPException(409, "Slice mismatch")
        return {
            "application": NAME, "application_pod": POD, "slice_id": SLICE,
            "ue_id": body.ue_id, "session_id": body.session_id, "payload": body.payload,
            "request_id": request.state.request_id,
        }
else:
    raise RuntimeError(f"Unknown service role: {ROLE}")
