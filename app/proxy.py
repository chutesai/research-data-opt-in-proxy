from __future__ import annotations

import asyncio
import hashlib
import logging
from datetime import datetime, timezone
from uuid import uuid4

import httpx
from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse, Response, StreamingResponse

from app.anonymizer import build_usage_trace_candidate, parse_json_bytes
from app.client_ip import extract_client_ip
from app.chutes_trace import (
    StreamingTraceMetadataBuilder,
    TraceSSEUnwrapper,
    extract_chutes_trace_metadata,
    unwrap_chutes_non_stream_body,
)
from app.models import RawHTTPRecord, StreamErrorRecord
from app.response_storage import (
    StreamingResponseJsonBuilder,
    normalize_request_for_storage,
    normalize_response_for_storage,
)


logger = logging.getLogger(__name__)

_HOP_BY_HOP_HEADERS = {
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailers",
    "transfer-encoding",
    "upgrade",
    # httpx transparently decompresses response content; forwarding this header
    # would make downstream clients attempt a second decompression.
    "content-encoding",
}

_BLOCKED_PROXY_PATH_PREFIXES = ("/internal/export", "/internal/archive")
_INTERNAL_HEADER_PREFIXES = ("x-chutes-",)

# Inbound proxy/forwarding headers describing OUR ingress chain (Vercel ->
# this proxy). They must never leak to the upstream Chutes gateway: the gateway
# routes `*.chutes.ai` by the forwarded host, so passing
# `X-Forwarded-Host: research-data-opt-in-proxy.chutes.ai` upstream makes it try
# to resolve this proxy's own hostname as a chute and respond
# `404 No matching chute found!`. The real client IP is already conveyed to
# upstream via the managed `X-Chutes-RealIP` header, so dropping these is safe.
_STRIPPED_FORWARD_HEADERS = {
    "forwarded",
    "x-forwarded-host",
    "x-forwarded-proto",
    "x-forwarded-port",
    "x-forwarded-for",
    "x-forwarded-server",
    "x-real-ip",
}
# Vercel-internal request headers that should never be forwarded to upstream.
_STRIPPED_FORWARD_HEADER_PREFIXES = ("x-vercel-",)



def create_proxy_router() -> APIRouter:
    router = APIRouter()

    @router.get("/health")
    @router.get("/healthz")
    async def healthz(request: Request):
        container = request.app.state.container
        return {
            "status": "ok",
            "service": container.settings.service_name,
            "environment": container.settings.environment,
            "recording": {
                "raw_http": container.settings.enable_raw_http_recording,
                "qwen_trace": container.settings.enable_qwen_trace_recording,
            },
        }

    @router.api_route(
        "/",
        methods=["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS", "HEAD"],
        include_in_schema=False,
    )
    @router.api_route(
        "/{full_path:path}",
        methods=["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS", "HEAD"],
        include_in_schema=False,
    )
    async def proxy_request(request: Request, full_path: str = ""):
        container = request.app.state.container
        settings = container.settings

        if request.url.path.startswith(_BLOCKED_PROXY_PATH_PREFIXES):
            return JSONResponse(
                status_code=404,
                content={"error": "not_found", "detail": "Not found"},
            )

        started_at = datetime.now(timezone.utc)
        request_id = uuid4()
        correlation_id = uuid4()

        body = await request.body()

        max_body = settings.max_request_body_bytes
        if max_body > 0 and len(body) > max_body:
            return JSONResponse(
                status_code=413,
                content={
                    "error": "request_too_large",
                    "detail": f"Request body exceeds {max_body} bytes limit",
                },
            )

        request_payload = parse_json_bytes(body)
        request_json, request_body_format = normalize_request_for_storage(body)
        client_ip = extract_client_ip(request)

        query_string = request.url.query or ""
        path_segment = full_path.lstrip("/")
        upstream_url = f"{settings.normalized_upstream_base_url}/{path_segment}"

        forward_headers = _build_forward_headers(
            request=request,
            managed_headers=settings.managed_upstream_header_set,
        )
        if (
            settings.upstream_trace_header_name
            and settings.upstream_trace_header_value is not None
        ):
            forward_headers.append(
                (
                    settings.upstream_trace_header_name,
                    settings.upstream_trace_header_value,
                )
            )
        if settings.upstream_correlation_id_header_name:
            forward_headers.append(
                (
                    settings.upstream_correlation_id_header_name,
                    str(correlation_id),
                )
            )
        if settings.upstream_real_ip_header_name and client_ip:
            forward_headers.append(
                (
                    settings.upstream_real_ip_header_name,
                    client_ip,
                )
            )
        if (
            settings.upstream_discount_header_name
            and settings.upstream_discount_header_value is not None
        ):
            forward_headers.append(
                (
                    settings.upstream_discount_header_name,
                    settings.upstream_discount_header_value,
                )
            )

        try:
            upstream_request = container.http_client.build_request(
                method=request.method,
                url=upstream_url,
                headers=forward_headers,
                content=body,
                params=request.query_params.multi_items(),
            )
            upstream_response = await container.http_client.send(upstream_request, stream=True)
        except httpx.RequestError as exc:
            _spawn_stream_error_record(
                request=request,
                started_at=started_at,
                completed_at=datetime.now(timezone.utc),
                request_id=request_id,
                correlation_id=correlation_id,
                request_json=request_json,
                client_ip=client_ip,
                path=request.url.path,
                upstream_url=upstream_url,
                is_stream=bool(isinstance(request_payload, dict) and request_payload.get("stream") is True),
                failure_kind="upstream_unreachable",
                error=str(exc),
                response_status=None,
                bytes_received=None,
                trace_metadata=None,
            )
            return JSONResponse(
                status_code=502,
                content={
                    "error": "upstream_request_failed",
                    "detail": str(exc),
                },
            )

        response_content_type = upstream_response.headers.get("content-type", "")
        stream_requested = bool(
            isinstance(request_payload, dict) and request_payload.get("stream") is True
        )
        is_stream = "text/event-stream" in response_content_type.lower() and stream_requested

        if is_stream:
            return _build_streaming_response(
                request=request,
                request_id=request_id,
                request_payload=request_payload,
                request_body=body,
                started_at=started_at,
                correlation_id=correlation_id,
                client_ip=client_ip,
                query_string=query_string,
                upstream_url=upstream_url,
                upstream_response=upstream_response,
            )

        response_body = await upstream_response.aread()
        completed_at = datetime.now(timezone.utc)
        await upstream_response.aclose()
        trace_metadata = extract_chutes_trace_metadata(
            response_body,
            response_content_type,
            upstream_response.headers,
        )
        client_response_body = response_body
        client_response_content_type = response_content_type
        if unwrapped := unwrap_chutes_non_stream_body(response_body):
            client_response_body, client_response_content_type = unwrapped

        normalized_response = normalize_response_for_storage(
            response_body,
            response_content_type,
            observed_at=completed_at,
        )

        strip_headers = settings.stripped_header_set
        raw_record = RawHTTPRecord(
            request_id=request_id,
            correlation_id=correlation_id,
            created_at=started_at,
            method=request.method,
            path=request.url.path,
            query_string=query_string,
            upstream_url=upstream_url,
            request_headers=_headers_to_multimap(
                request.headers,
                strip_keys=strip_headers,
                strip_prefixes=_INTERNAL_HEADER_PREFIXES,
            ),
            request_body=body,
            request_json=request_json,
            request_body_format=request_body_format,
            stored_request_content_type=request.headers.get("content-type"),
            response_status=upstream_response.status_code,
            response_headers=_headers_to_multimap(
                upstream_response.headers,
                strip_keys=strip_headers,
                strip_prefixes=_INTERNAL_HEADER_PREFIXES,
            ),
            response_body=response_body,
            response_json=(
                normalized_response.json_payload if normalized_response is not None else None
            ),
            response_body_format=(
                normalized_response.storage_format
                if normalized_response is not None
                else ("empty" if not response_body else "bytes")
            ),
            stored_response_content_type=(
                normalized_response.content_type if normalized_response is not None else None
            ),
            duration_ms=_duration_ms(started_at, completed_at),
            client_ip=client_ip,
            is_stream=False,
            upstream_invocation_id=_as_optional_str(trace_metadata.get("upstream_invocation_id")),
            chutes_trace=trace_metadata,
            error=None,
        )

        trace_candidate = build_usage_trace_candidate(
            request_id=request_id,
            request_payload=request_payload,
            response_body=(
                normalized_response.body_bytes
                if normalized_response is not None
                else client_response_body
            ),
            response_content_type=(
                normalized_response.content_type
                if normalized_response is not None
                else client_response_content_type
            ),
            observed_at=completed_at,
            anonymization_hash_salt=settings.anonymization_hash_salt,
            correlation_id=correlation_id,
            trace_metadata=trace_metadata,
        )
        if _should_record_upstream_result(upstream_response.status_code):
            _spawn_record_task(
                request=request,
                recorder=container.recorder,
                raw_record=raw_record,
                trace_candidate=trace_candidate,
            )
        else:
            # Upstream returned a non-2xx; not stored in raw_http_records, so
            # capture it as a failure for the error-rate analysis.
            _spawn_stream_error_record(
                request=request,
                started_at=started_at,
                completed_at=completed_at,
                request_id=request_id,
                correlation_id=correlation_id,
                request_json=request_json,
                client_ip=client_ip,
                path=request.url.path,
                upstream_url=upstream_url,
                is_stream=False,
                failure_kind="upstream_error_status",
                error=None,
                response_status=upstream_response.status_code,
                bytes_received=len(response_body),
                trace_metadata=trace_metadata,
            )

        response_headers = _filter_response_headers(
            upstream_response.headers,
            drop_content_type=True,
            strip_prefixes=_INTERNAL_HEADER_PREFIXES,
        )

        return Response(
            content=client_response_body,
            status_code=upstream_response.status_code,
            media_type=client_response_content_type or None,
            headers=response_headers,
        )

    return router


def _build_streaming_response(
    *,
    request: Request,
    request_id,
    request_payload,
    request_body: bytes,
    started_at: datetime,
    correlation_id,
    client_ip: str | None,
    query_string: str,
    upstream_url: str,
    upstream_response: httpx.Response,
):
    container = request.app.state.container
    settings = container.settings
    response_content_type = upstream_response.headers.get("content-type", "text/event-stream")
    unwrapper = TraceSSEUnwrapper()
    trace_builder = StreamingTraceMetadataBuilder(upstream_response.headers)
    storage_builder = StreamingResponseJsonBuilder()
    request_json, request_body_format = normalize_request_for_storage(request_body)
    response_body_sha256 = hashlib.sha256()
    response_body_size_bytes = 0

    async def _iterator():
        nonlocal response_body_size_bytes
        stream_error: str | None = None
        try:
            async for chunk in upstream_response.aiter_bytes():
                trace_builder.feed(chunk)
                storage_builder.feed(chunk)
                response_body_sha256.update(chunk)
                response_body_size_bytes += len(chunk)
                outgoing_chunk = unwrapper.feed(chunk)
                if outgoing_chunk:
                    yield outgoing_chunk

            remaining = unwrapper.finalize()
            if remaining:
                yield remaining
        except Exception as exc:  # pragma: no cover - network interruption path
            stream_error = str(exc)
            raise
        finally:
            completed_at = datetime.now(timezone.utc)
            await upstream_response.aclose()
            trace_metadata = trace_builder.finalize()
            normalized_response = storage_builder.finalize(observed_at=completed_at)

            strip_headers = settings.stripped_header_set
            if (
                stream_error is None
                and normalized_response is not None
                and _should_record_upstream_result(upstream_response.status_code)
            ):
                raw_record = RawHTTPRecord(
                    request_id=request_id,
                    correlation_id=correlation_id,
                    created_at=started_at,
                    method=request.method,
                    path=request.url.path,
                    query_string=query_string,
                    upstream_url=upstream_url,
                    request_headers=_headers_to_multimap(
                        request.headers,
                        strip_keys=strip_headers,
                        strip_prefixes=_INTERNAL_HEADER_PREFIXES,
                    ),
                    request_body=request_body,
                    request_json=request_json,
                    request_body_format=request_body_format,
                    stored_request_content_type=request.headers.get("content-type"),
                    response_status=upstream_response.status_code,
                    response_headers=_headers_to_multimap(
                        upstream_response.headers,
                        strip_keys=strip_headers,
                        strip_prefixes=_INTERNAL_HEADER_PREFIXES,
                    ),
                    response_body=b"",
                    response_json=normalized_response.json_payload,
                    response_body_format=normalized_response.storage_format,
                    stored_response_content_type=normalized_response.content_type,
                    duration_ms=_duration_ms(started_at, completed_at),
                    client_ip=client_ip,
                    is_stream=True,
                    upstream_invocation_id=_as_optional_str(
                        trace_metadata.get("upstream_invocation_id")
                    ),
                    chutes_trace=trace_metadata,
                    response_body_size_bytes=response_body_size_bytes,
                    response_body_sha256=response_body_sha256.hexdigest(),
                    error=stream_error,
                )

                trace_candidate = build_usage_trace_candidate(
                    request_id=request_id,
                    request_payload=request_payload,
                    response_body=normalized_response.body_bytes,
                    response_content_type=normalized_response.content_type,
                    observed_at=completed_at,
                    anonymization_hash_salt=settings.anonymization_hash_salt,
                    correlation_id=correlation_id,
                    trace_metadata=trace_metadata,
                )
                _spawn_record_task(
                    request=request,
                    recorder=container.recorder,
                    raw_record=raw_record,
                    trace_candidate=trace_candidate,
                )
            else:
                # The exchange was intentionally NOT stored in raw_http_records
                # (aborted/incomplete stream, or upstream non-2xx). Capture it
                # separately so the failures OpenRouter counts become visible.
                if stream_error is not None:
                    failure_kind = "stream_aborted"
                elif not _should_record_upstream_result(upstream_response.status_code):
                    failure_kind = "upstream_error_status"
                else:
                    failure_kind = "incomplete_no_payload"
                _spawn_stream_error_record(
                    request=request,
                    started_at=started_at,
                    completed_at=completed_at,
                    request_id=request_id,
                    correlation_id=correlation_id,
                    request_json=request_json,
                    client_ip=client_ip,
                    path=request.url.path,
                    upstream_url=upstream_url,
                    is_stream=True,
                    failure_kind=failure_kind,
                    error=stream_error,
                    response_status=upstream_response.status_code,
                    bytes_received=response_body_size_bytes,
                    trace_metadata=trace_metadata,
                )

    response_headers = _filter_response_headers(
        upstream_response.headers,
        drop_content_type=True,
        strip_prefixes=_INTERNAL_HEADER_PREFIXES,
    )

    return StreamingResponse(
        _iterator(),
        status_code=upstream_response.status_code,
        media_type=response_content_type,
        headers=response_headers,
    )


def _build_forward_headers(
    request: Request,
    *,
    managed_headers: frozenset[str],
) -> list[tuple[str, str]]:
    headers: list[tuple[str, str]] = []
    for key_bytes, value_bytes in request.headers.raw:
        key = key_bytes.decode("latin-1")
        value = value_bytes.decode("latin-1")
        key_lower = key.lower()
        if key_lower in _HOP_BY_HOP_HEADERS:
            continue
        if key_lower in {"host", "content-length"}:
            continue
        if key_lower in _STRIPPED_FORWARD_HEADERS:
            continue
        if any(
            key_lower.startswith(prefix)
            for prefix in _STRIPPED_FORWARD_HEADER_PREFIXES
        ):
            continue
        if key_lower in managed_headers:
            continue
        headers.append((key, value))
    return headers


def _filter_response_headers(
    headers: httpx.Headers,
    *,
    drop_content_type: bool,
    strip_prefixes: tuple[str, ...] = (),
) -> dict[str, str]:
    filtered: dict[str, str] = {}
    for key, value in headers.multi_items():
        key_lower = key.lower()
        if key_lower in _HOP_BY_HOP_HEADERS:
            continue
        if any(key_lower.startswith(prefix) for prefix in strip_prefixes):
            continue
        if key_lower == "content-length":
            continue
        if drop_content_type and key_lower == "content-type":
            continue
        filtered[key] = value
    return filtered


def _headers_to_multimap(
    headers,
    *,
    strip_keys: frozenset[str] | None = None,
    strip_prefixes: tuple[str, ...] = (),
) -> dict[str, list[str]]:
    output: dict[str, list[str]] = {}

    raw = getattr(headers, "raw", None)
    if raw is not None:
        for key_bytes, value_bytes in raw:
            key = key_bytes.decode("latin-1").lower()
            if strip_keys and key in strip_keys:
                continue
            if any(key.startswith(prefix) for prefix in strip_prefixes):
                continue
            value = value_bytes.decode("latin-1")
            output.setdefault(key, []).append(value)
        return output

    for key, value in headers.multi_items():
        key_lower = key.lower()
        if strip_keys and key_lower in strip_keys:
            continue
        if any(key_lower.startswith(prefix) for prefix in strip_prefixes):
            continue
        output.setdefault(key_lower, []).append(value)
    return output
def _duration_ms(started_at: datetime, completed_at: datetime) -> int:
    return max(0, int((completed_at - started_at).total_seconds() * 1000))


def _should_record_upstream_result(status_code: int) -> bool:
    return status_code < 400


async def _safe_record(recorder, raw_record, trace_candidate) -> None:
    try:
        await recorder.record(raw_record, trace_candidate)
    except Exception as exc:  # pragma: no cover - defensive path
        logger.exception("Failed to record usage data: %s", exc)


def _spawn_record_task(*, request: Request, recorder, raw_record, trace_candidate) -> None:
    task = asyncio.create_task(_safe_record(recorder, raw_record, trace_candidate))
    pending_tasks = request.app.state.container.pending_tasks
    pending_tasks.add(task)
    task.add_done_callback(pending_tasks.discard)


def _as_optional_str(value) -> str | None:
    if isinstance(value, str):
        return value
    return None


def _as_optional_int(value) -> int | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    return None


def _request_summary(request_json) -> dict | None:
    """Non-sensitive request params for failure diagnostics. Deliberately omits
    prompt/messages content — only shapes/knobs useful to characterise which
    requests fail."""
    if not isinstance(request_json, dict):
        return None
    messages = request_json.get("messages")
    tools = request_json.get("tools")
    max_tokens = request_json.get("max_tokens")
    temperature = request_json.get("temperature")
    top_p = request_json.get("top_p")
    return {
        "model": request_json.get("model") if isinstance(request_json.get("model"), str) else None,
        "stream": bool(request_json.get("stream")),
        "message_count": len(messages) if isinstance(messages, list) else None,
        "has_tools": bool(tools),
        "tool_count": len(tools) if isinstance(tools, list) else None,
        "max_tokens": max_tokens if isinstance(max_tokens, int) and not isinstance(max_tokens, bool) else None,
        "temperature": temperature if isinstance(temperature, (int, float)) and not isinstance(temperature, bool) else None,
        "top_p": top_p if isinstance(top_p, (int, float)) and not isinstance(top_p, bool) else None,
    }


async def _safe_record_error(recorder, error_record) -> None:
    try:
        await recorder.record_stream_error(error_record)
    except Exception as exc:  # pragma: no cover - defensive path
        logger.exception("Failed to record stream error: %s", exc)


def _spawn_stream_error_record(
    *,
    request: Request,
    started_at: datetime,
    completed_at: datetime,
    request_id,
    correlation_id,
    request_json,
    client_ip: str | None,
    path: str,
    upstream_url: str,
    is_stream: bool,
    failure_kind: str,
    error: str | None,
    response_status: int | None,
    bytes_received: int | None,
    trace_metadata: dict | None,
) -> None:
    """Best-effort capture of an upstream failure into stream_error_records.
    Never raises into the request path: any failure is swallowed so the client
    response and the existing recording flow are completely unaffected."""
    try:
        container = request.app.state.container
        if not container.settings.enable_stream_error_recording:
            return
        trace = trace_metadata if isinstance(trace_metadata, dict) else {}
        model = (
            request_json.get("model")
            if isinstance(request_json, dict) and isinstance(request_json.get("model"), str)
            else None
        )
        error_record = StreamErrorRecord(
            request_id=request_id,
            correlation_id=correlation_id,
            created_at=started_at,
            method=request.method,
            path=path,
            upstream_url=upstream_url,
            model=model,
            is_stream=is_stream,
            response_status=response_status,
            failure_kind=failure_kind,
            error=error[:4000] if isinstance(error, str) else None,
            duration_ms=_duration_ms(started_at, completed_at),
            client_ip=client_ip,
            bytes_received=bytes_received,
            upstream_invocation_id=_as_optional_str(trace.get("upstream_invocation_id")),
            target_instance_id=_as_optional_str(trace.get("target_instance_id")),
            target_uid=_as_optional_int(trace.get("target_uid")),
            target_hotkey=_as_optional_str(trace.get("target_hotkey")),
            target_coldkey=_as_optional_str(trace.get("target_coldkey")),
            chutes_trace=trace,
            request_summary=_request_summary(request_json),
        )
        task = asyncio.create_task(_safe_record_error(container.recorder, error_record))
        pending_tasks = container.pending_tasks
        pending_tasks.add(task)
        task.add_done_callback(pending_tasks.discard)
    except Exception as exc:  # pragma: no cover - defensive path
        logger.exception("Failed to spawn stream error record: %s", exc)
