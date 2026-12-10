"""Shared session tickets and process-based CPU work for the UPF."""
import base64
import hashlib
import hmac
import os
import time
import uuid
from concurrent.futures import ProcessPoolExecutor
from multiprocessing import get_context


def encode(raw):
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def signature(key, ticket, ue_id, slice_id):
    message = f"{ticket}:{slice_id}:{ue_id}".encode()
    return encode(hmac.digest(key, message, "sha256")[:16])


def issue(key, ue_id, slice_id):
    ticket = f"{int(time.time()) + 3600}.{encode(uuid.uuid4().bytes)}"
    return f"{ticket}.{signature(key, ticket, ue_id, slice_id)}"


def valid(key, session_id, ue_id, slice_id):
    try:
        expires, nonce, supplied = session_id.split(".")
        if not supplied.isascii() or int(expires) <= time.time():
            return False
    except ValueError:
        return False
    return hmac.compare_digest(supplied, signature(key, f"{expires}.{nonce}", ue_id, slice_id))


def hash_work(iterations):
    started = time.monotonic_ns()
    cpu_started = time.process_time_ns()
    digest = b"5g-lab"
    for _ in range(iterations):
        digest = hashlib.sha256(digest).digest()
    return {
        "pid": os.getpid(),
        "start_ns": started,
        "end_ns": time.monotonic_ns(),
        "cpu_ns": time.process_time_ns() - cpu_started,
    }


def process_pool():
    return ProcessPoolExecutor(max_workers=2, mp_context=get_context("spawn"))
