"""FastAPI application for the MT5 Historical Data API Service."""

from __future__ import annotations

import io
import json
import logging
import time
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Any, Optional

import pandas as pd
from fastapi import Depends, FastAPI, HTTPException, Query, Request, Response, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import PlainTextResponse, StreamingResponse

from server import __version__
from server.auth import APIKeyRecord, APIKeyStore, AuthManager
from server.cache import HotQueryLRU, ParquetRatesCache
from server.config import AppConfig, load_config
from server.models import (
    BatchRatesRequest,
    BatchRatesResponse,
    HealthResponse,
    OutputFormat,
    QualityReport,
    RateBar,
    RatesResponse,
    SymbolSummary,
    TIMEFRAME_SECONDS,
    TickFlags,
    TickRecord,
    TicksResponse,
    TimeframeEnum,
    validate_symbol_name,
)
from server.mt5_worker import MT5DisconnectedError, MT5Worker, SymbolNotFoundError
from server.quality import clean_and_validate_rates
from server.sync_job import SyncManager
from server.timeutil import format_utc_unix, parse_datetime_param, resolve_tz


def _setup_logging(cfg: AppConfig) -> logging.Logger:
    log_dir = Path(cfg.server.log_dir)
    log_dir.mkdir(parents=True, exist_ok=True)
    log_file = log_dir / "mt5data_server.log"

    root = logging.getLogger("mt5data")
    root.setLevel(getattr(logging, cfg.server.log_level.upper(), logging.INFO))
    if not root.handlers:
        fmt = logging.Formatter(
            '{"ts":"%(asctime)s","level":"%(levelname)s","logger":"%(name)s","msg":"%(message)s"}'
        )
        fh = RotatingFileHandler(log_file, maxBytes=10 * 1024 * 1024, backupCount=5, encoding="utf-8")
        fh.setFormatter(fmt)
        sh = logging.StreamHandler()
        sh.setFormatter(fmt)
        root.addHandler(fh)
        root.addHandler(sh)
    return root


class AppState:
    def __init__(self, cfg: AppConfig) -> None:
        self.cfg = cfg
        self.logger = _setup_logging(cfg)
        self.worker = MT5Worker(cfg.mt5)
        self.parquet_cache = ParquetRatesCache(cfg.cache.data_dir)
        self.lru_cache = HotQueryLRU(cfg.cache.lru_max_entries)
        self.key_store = APIKeyStore(
            db_path=cfg.security.key_db_path,
            pepper=cfg.security.api_key_pepper,
            default_rate_limit=cfg.security.default_rate_limit_per_min,
        )
        if cfg.security.bootstrap_api_key:
            self.key_store.register_known_key(
                "owner",
                cfg.security.bootstrap_api_key,
                rate_limit_per_min=cfg.security.default_rate_limit_per_min,
            )
        self.auth_manager = AuthManager(
            key_store=self.key_store,
            security_cfg=cfg.security,
            ip_allowlist=cfg.server.ip_allowlist,
        )
        self.sync_manager = SyncManager(
            config=cfg,
            worker=self.worker,
            parquet_cache=self.parquet_cache,
            lru_cache=self.lru_cache,
        )
        self.metrics: dict[str, int] = {"requests_total": 0, "cache_hits": 0, "cache_misses": 0}


def create_app(config: Optional[AppConfig] = None) -> FastAPI:
    cfg = config or load_config()
    state = AppState(cfg)

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        state.worker.start()
        state.sync_manager.start()
        try:
            yield
        finally:
            state.sync_manager.stop()
            state.worker.stop()

    app = FastAPI(
        title="TickVault — MT5 Historical Data API",
        version=__version__,
        docs_url="/docs",
        redoc_url=None,
        lifespan=lifespan,
    )
    app.state.ctx = state

    # GZip compression for large responses
    app.add_middleware(GZipMiddleware, minimum_size=1024)

    # CORS disabled by default
    if cfg.server.cors_enabled and cfg.server.cors_origins:
        app.add_middleware(
            CORSMiddleware,
            allow_origins=cfg.server.cors_origins,
            allow_methods=["GET", "POST"],
            allow_headers=["X-API-Key", "Content-Type"],
        )

    @app.middleware("http")
    async def request_logging_middleware(request: Request, call_next):
        t0 = time.monotonic()
        state.metrics["requests_total"] += 1
        response = await call_next(request)
        elapsed_ms = (time.monotonic() - t0) * 1000.0
        key_name = getattr(request.state, "api_key_name", "anonymous")
        # Never log X-API-Key header value; only log key_name
        state.logger.info(
            "method=%s path=%s status=%d key=%s duration_ms=%.1f",
            request.method,
            request.url.path,
            response.status_code,
            key_name,
            elapsed_ms,
        )
        return response

    def require_auth(request: Request) -> APIKeyRecord:
        return state.auth_manager.authenticate(request)

    def _validate_tz(tz: str) -> str:
        try:
            resolve_tz(tz)
            return tz
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    def _validate_sym(symbol: str) -> str:
        try:
            return validate_symbol_name(symbol, cfg.security.symbol_whitelist)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    def _stream_dataframe(
        df: pd.DataFrame,
        fmt: OutputFormat,
        filename_stem: str,
        etag: Optional[str] = None,
    ) -> Response:
        headers: dict[str, str] = {}
        if etag:
            headers["ETag"] = etag
            headers["Cache-Control"] = "private, max-age=15"

        if fmt == OutputFormat.parquet:
            buf = io.BytesIO()
            df.to_parquet(buf, index=False, compression="snappy")
            buf.seek(0)
            headers["Content-Disposition"] = f'attachment; filename="{filename_stem}.parquet"'
            return StreamingResponse(
                iter([buf.getvalue()]),
                media_type="application/vnd.apache.parquet",
                headers=headers,
            )

        if fmt == OutputFormat.csv:
            def _csv_iter():
                chunk_size = 5000
                if df.empty:
                    yield df.to_csv(index=False).encode("utf-8")
                    return
                for start_idx in range(0, len(df), chunk_size):
                    chunk = df.iloc[start_idx : start_idx + chunk_size]
                    yield chunk.to_csv(index=False, header=(start_idx == 0)).encode("utf-8")

            headers["Content-Disposition"] = f'attachment; filename="{filename_stem}.csv"'
            return StreamingResponse(_csv_iter(), media_type="text/csv; charset=utf-8", headers=headers)

        raise HTTPException(status_code=400, detail=f"Unsupported streaming format: {fmt}")

    def _fetch_rates_df(
        symbol: str,
        timeframe: TimeframeEnum,
        start_dt: Optional[datetime],
        end_dt: Optional[datetime],
        count: Optional[int],
    ) -> tuple[pd.DataFrame, bool]:
        """Fetch rates using Parquet cache first, falling back to MT5Worker on cache miss."""
        now_utc = int(datetime.now(timezone.utc).timestamp())
        tf_sec = TIMEFRAME_SECONDS[timeframe]

        if count is not None:
            if count > cfg.limits.max_rates_rows:
                raise HTTPException(
                    status_code=400,
                    detail=f"count exceeds max_rates_rows ({cfg.limits.max_rates_rows})",
                )
            cached_df = state.parquet_cache.get_latest(symbol, timeframe, count)
            last_sync = state.sync_manager.last_sync_utc or 0
            # Use cache if it has enough rows and was synced within 2*sync_interval
            if (
                len(cached_df) >= count
                and (now_utc - last_sync) <= max(120, cfg.cache.sync_interval_sec * 2)
            ):
                state.metrics["cache_hits"] += 1
                return cached_df, True

            state.metrics["cache_misses"] += 1
            try:
                df = state.worker.copy_rates_from_pos(symbol, timeframe, 0, count)
            except SymbolNotFoundError as exc:
                raise HTTPException(status_code=404, detail=str(exc)) from exc
            except MT5DisconnectedError as exc:
                raise HTTPException(status_code=503, detail=str(exc)) from exc
            if not df.empty:
                state.parquet_cache.upsert(symbol, timeframe, df)
            return df, False

        # Date-range mode
        if start_dt is None:
            raise HTTPException(status_code=400, detail="Either 'start' or 'count' must be provided")
        if end_dt is None:
            end_dt = datetime.now(timezone.utc)
        if end_dt < start_dt:
            raise HTTPException(status_code=400, detail="'end' must be >= 'start'")

        max_days = cfg.limits.max_date_range_days
        if (end_dt - start_dt).days > max_days:
            raise HTTPException(
                status_code=400,
                detail=f"Date range exceeds max_date_range_days ({max_days})",
            )

        start_unix = int(start_dt.timestamp())
        end_unix = int(end_dt.timestamp())

        min_cached, max_cached, _ = state.parquet_cache.get_bounds(symbol, timeframe)
        if (
            min_cached is not None
            and max_cached is not None
            and min_cached <= start_unix + tf_sec
            and max_cached >= min(end_unix, now_utc - tf_sec * 2)
        ):
            cached_df = state.parquet_cache.get_range(symbol, timeframe, start_unix, end_unix)
            if not cached_df.empty:
                state.metrics["cache_hits"] += 1
                return cached_df, True

        # Cache miss -> fetch from MT5 in chunks if needed
        state.metrics["cache_misses"] += 1
        max_bars = max(500, cfg.mt5.max_bars_per_call)
        chunk_span = timedelta(seconds=tf_sec * max_bars)
        cur = start_dt
        frames: list[pd.DataFrame] = []
        try:
            while cur < end_dt:
                nxt = min(cur + chunk_span, end_dt)
                part = state.worker.copy_rates_range(symbol, timeframe, cur, nxt)
                if not part.empty:
                    frames.append(part)
                cur = nxt
        except SymbolNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except MT5DisconnectedError as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from exc

        df = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=ParquetRatesCache.COLUMNS)
        if not df.empty:
            state.parquet_cache.upsert(symbol, timeframe, df)
        return df, False

    def _df_to_rate_bars(df: pd.DataFrame, tz: str) -> list[RateBar]:
        if df.empty:
            return []
        records = df.to_dict(orient="records")
        return [
            RateBar(
                time=format_utc_unix(int(r["time_unix"]), tz),
                time_unix=int(r["time_unix"]),
                open=float(r["open"]),
                high=float(r["high"]),
                low=float(r["low"]),
                close=float(r["close"]),
                tick_volume=int(r["tick_volume"]),
                spread=int(r["spread"]),
                real_volume=int(r["real_volume"]),
                is_complete=bool(r.get("is_complete", True)),
            )
            for r in records
        ]

    # -----------------------------------------------------------------------
    # Endpoints
    # -----------------------------------------------------------------------

    @app.get("/health", response_model=HealthResponse)
    def health() -> HealthResponse:
        st = state.worker.health()
        last_tick = st.get("last_tick_utc")
        return HealthResponse(
            status="ok" if st.get("terminal_connected") else "degraded",
            backend=st.get("backend", cfg.mt5.backend),
            terminal_connected=bool(st.get("terminal_connected")),
            account_server=st.get("account_server"),
            last_tick_time=format_utc_unix(last_tick, "UTC") if last_tick else None,
            uptime_sec=float(st.get("uptime_sec", 0.0)),
            version=__version__,
            reconnect_count=int(st.get("reconnect_count", 0)),
            last_error=st.get("last_error"),
        )

    @app.get("/metrics", response_class=PlainTextResponse)
    def metrics(_auth: APIKeyRecord = Depends(require_auth)) -> str:
        st = state.worker.health()
        connected = 1 if st.get("terminal_connected") else 0
        lines = [
            "# HELP mt5data_terminal_connected Whether MT5 terminal is connected (1/0)",
            "# TYPE mt5data_terminal_connected gauge",
            f"mt5data_terminal_connected {connected}",
            "# HELP mt5data_uptime_seconds Server uptime in seconds",
            "# TYPE mt5data_uptime_seconds gauge",
            f"mt5data_uptime_seconds {st.get('uptime_sec', 0.0)}",
            "# HELP mt5data_reconnects_total Total MT5 reconnect attempts",
            "# TYPE mt5data_reconnects_total counter",
            f"mt5data_reconnects_total {st.get('reconnect_count', 0)}",
            "# HELP mt5data_requests_total Total HTTP requests served",
            "# TYPE mt5data_requests_total counter",
            f"mt5data_requests_total {state.metrics['requests_total']}",
            "# HELP mt5data_cache_hits_total Total Parquet cache hits",
            "# TYPE mt5data_cache_hits_total counter",
            f"mt5data_cache_hits_total {state.metrics['cache_hits']}",
            "# HELP mt5data_cache_misses_total Total Parquet cache misses",
            "# TYPE mt5data_cache_misses_total counter",
            f"mt5data_cache_misses_total {state.metrics['cache_misses']}",
        ]
        return "\n".join(lines) + "\n"

    @app.get("/symbols", response_model=list[SymbolSummary])
    def list_symbols(
        group: Optional[str] = Query(default=None, description="Wildcard filter e.g. *USD*"),
        only_visible: bool = Query(default=False),
        _auth: APIKeyRecord = Depends(require_auth),
    ) -> list[SymbolSummary]:
        try:
            raw = state.worker.symbols_get(group=group, only_visible=only_visible)
        except MT5DisconnectedError as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from exc
        return [SymbolSummary(**item) for item in raw]

    @app.get("/symbol/{symbol}")
    def get_symbol_info(
        symbol: str,
        _auth: APIKeyRecord = Depends(require_auth),
    ) -> dict[str, Any]:
        sym = _validate_sym(symbol)
        try:
            return state.worker.symbol_info(sym)
        except SymbolNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except MT5DisconnectedError as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from exc

    @app.get("/rates")
    def get_rates(
        request: Request,
        response: Response,
        symbol: str = Query(...),
        timeframe: TimeframeEnum = Query(default=TimeframeEnum.H1),
        start: Optional[str] = Query(default=None),
        end: Optional[str] = Query(default=None),
        count: Optional[int] = Query(default=None, ge=1),
        tz: str = Query(default="UTC"),
        format: OutputFormat = Query(default=OutputFormat.json),
        include_quality: bool = Query(default=False),
        _auth: APIKeyRecord = Depends(require_auth),
    ):
        sym = _validate_sym(symbol)
        tz_clean = _validate_tz(tz)

        start_dt = parse_datetime_param(start) if start else None
        end_dt = parse_datetime_param(end) if end else None

        lru_key = f"rates:{sym}:{timeframe.value}:{start}:{end}:{count}:{tz_clean}:{format.value}:{include_quality}"
        if format == OutputFormat.json:
            cached_lru = state.lru_cache.get(lru_key)
            if cached_lru is not None:
                etag, payload = cached_lru
                if request.headers.get("if-none-match") == etag:
                    return Response(status_code=status.HTTP_304_NOT_MODIFIED, headers={"ETag": etag})
                response.headers["ETag"] = etag
                return payload

        raw_df, from_cache = _fetch_rates_df(sym, timeframe, start_dt, end_dt, count)
        if len(raw_df) > cfg.limits.max_rates_rows:
            raw_df = raw_df.iloc[-cfg.limits.max_rates_rows :].reset_index(drop=True)

        cleaned_df, report = clean_and_validate_rates(raw_df, timeframe, compute_report=include_quality)

        if format in (OutputFormat.csv, OutputFormat.parquet):
            out_df = cleaned_df.copy()
            out_df.insert(0, "time", [format_utc_unix(int(t), tz_clean) for t in out_df["time_unix"]])
            return _stream_dataframe(out_df, format, f"{sym}_{timeframe.value}")

        bars = _df_to_rate_bars(cleaned_df, tz_clean)
        resp_obj = RatesResponse(
            symbol=sym,
            timeframe=timeframe,
            timezone=tz_clean,
            count=len(bars),
            cached=from_cache,
            quality=report if include_quality else None,
            data=bars,
        )
        etag = HotQueryLRU.compute_etag(
            json.dumps(
                {
                    "s": sym,
                    "tf": timeframe.value,
                    "n": len(bars),
                    "last": bars[-1].time_unix if bars else 0,
                    "last_c": bars[-1].close if bars else 0,
                },
                sort_keys=True,
            ).encode("utf-8")
        )
        state.lru_cache.put(lru_key, etag, resp_obj)
        if request.headers.get("if-none-match") == etag:
            return Response(status_code=status.HTTP_304_NOT_MODIFIED, headers={"ETag": etag})
        response.headers["ETag"] = etag
        return resp_obj

    @app.get("/latest")
    def get_latest(
        symbol: str = Query(...),
        timeframe: TimeframeEnum = Query(default=TimeframeEnum.M1),
        count: int = Query(default=100, ge=1, le=5000),
        tz: str = Query(default="UTC"),
        format: OutputFormat = Query(default=OutputFormat.json),
        _auth: APIKeyRecord = Depends(require_auth),
    ):
        sym = _validate_sym(symbol)
        tz_clean = _validate_tz(tz)
        try:
            raw_df = state.worker.copy_rates_from_pos(sym, timeframe, 0, count)
        except SymbolNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except MT5DisconnectedError as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from exc

        cleaned_df, _ = clean_and_validate_rates(raw_df, timeframe, compute_report=False)
        if format in (OutputFormat.csv, OutputFormat.parquet):
            out_df = cleaned_df.copy()
            out_df.insert(0, "time", [format_utc_unix(int(t), tz_clean) for t in out_df["time_unix"]])
            return _stream_dataframe(out_df, format, f"{sym}_{timeframe.value}_latest")

        bars = _df_to_rate_bars(cleaned_df, tz_clean)
        return RatesResponse(
            symbol=sym,
            timeframe=timeframe,
            timezone=tz_clean,
            count=len(bars),
            cached=False,
            data=bars,
        )

    @app.get("/ticks")
    def get_ticks(
        symbol: str = Query(...),
        start: str = Query(...),
        end: Optional[str] = Query(default=None),
        flags: TickFlags = Query(default=TickFlags.ALL),
        limit: Optional[int] = Query(default=None, ge=1),
        cursor: Optional[str] = Query(default=None, description="Pagination cursor (time_msc)"),
        tz: str = Query(default="UTC"),
        format: OutputFormat = Query(default=OutputFormat.json),
        _auth: APIKeyRecord = Depends(require_auth),
    ):
        sym = _validate_sym(symbol)
        tz_clean = _validate_tz(tz)
        effective_limit = min(
            limit or cfg.limits.default_ticks_limit,
            cfg.limits.max_ticks_rows,
        )

        start_dt = parse_datetime_param(start)
        end_dt = parse_datetime_param(end) if end else datetime.now(timezone.utc)
        if cursor is not None:
            try:
                cursor_msc = int(cursor)
                start_dt = datetime.fromtimestamp(cursor_msc / 1000.0, tz=timezone.utc)
            except ValueError as exc:
                raise HTTPException(status_code=400, detail="Invalid cursor") from exc

        if end_dt < start_dt:
            raise HTTPException(status_code=400, detail="'end' must be >= 'start'")

        try:
            df = state.worker.copy_ticks_range(sym, start_dt, end_dt, flags)
        except SymbolNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except MT5DisconnectedError as exc:
            raise HTTPException(status_code=503, detail=str(exc)) from exc

        if cursor is not None and not df.empty:
            df = df[df["time_msc"] >= int(cursor)].reset_index(drop=True)

        has_more = len(df) > effective_limit
        if has_more:
            df = df.iloc[:effective_limit].reset_index(drop=True)
            next_cursor: Optional[str] = str(int(df["time_msc"].iloc[-1]) + 1)
        else:
            next_cursor = None

        if format in (OutputFormat.csv, OutputFormat.parquet):
            out_df = df.copy()
            out_df.insert(0, "time", [format_utc_unix(int(t), tz_clean) for t in out_df["time_unix"]])
            return _stream_dataframe(out_df, format, f"{sym}_ticks")

        records = [
            TickRecord(
                time=format_utc_unix(int(r["time_unix"]), tz_clean),
                time_unix=int(r["time_unix"]),
                time_msc=int(r["time_msc"]),
                bid=float(r["bid"]),
                ask=float(r["ask"]),
                last=float(r["last"]),
                volume=int(r["volume"]),
                flags=int(r["flags"]),
                volume_real=float(r.get("volume_real", 0.0)),
            )
            for r in df.to_dict(orient="records")
        ]
        return TicksResponse(
            symbol=sym,
            timezone=tz_clean,
            flags=flags,
            count=len(records),
            has_more=has_more,
            next_cursor=next_cursor,
            data=records,
        )

    @app.get("/rates/multi")
    def get_rates_multi(
        symbols: str = Query(..., description="Comma-separated symbols, e.g. EURUSD,GBPUSD,XAUUSD"),
        timeframe: TimeframeEnum = Query(default=TimeframeEnum.D1),
        start: str = Query(...),
        end: Optional[str] = Query(default=None),
        tz: str = Query(default="UTC"),
        format: OutputFormat = Query(default=OutputFormat.json),
        _auth: APIKeyRecord = Depends(require_auth),
    ):
        tz_clean = _validate_tz(tz)
        sym_list = [_validate_sym(s) for s in symbols.split(",") if s.strip()]
        if not sym_list or len(sym_list) > cfg.limits.max_multi_symbols:
            raise HTTPException(
                status_code=400,
                detail=f"Provide between 1 and {cfg.limits.max_multi_symbols} symbols",
            )

        start_dt = parse_datetime_param(start)
        end_dt = parse_datetime_param(end) if end else datetime.now(timezone.utc)

        merged: Optional[pd.DataFrame] = None
        for sym in sym_list:
            df, _ = _fetch_rates_df(sym, timeframe, start_dt, end_dt, None)
            cleaned, _ = clean_and_validate_rates(df, timeframe, compute_report=False)
            sub = cleaned[["time_unix", "close"]].rename(columns={"close": sym})
            if merged is None:
                merged = sub
            else:
                merged = pd.merge(merged, sub, on="time_unix", how="outer")

        assert merged is not None
        merged = merged.sort_values("time_unix", ascending=True).reset_index(drop=True)
        merged.insert(0, "time", [format_utc_unix(int(t), tz_clean) for t in merged["time_unix"]])

        if format in (OutputFormat.csv, OutputFormat.parquet):
            return _stream_dataframe(merged, format, f"multi_{timeframe.value}")

        # Convert NaN to None for valid JSON
        rows = json.loads(merged.to_json(orient="records"))
        return {
            "symbols": sym_list,
            "timeframe": timeframe.value,
            "timezone": tz_clean,
            "count": len(rows),
            "data": rows,
        }

    @app.post("/rates/batch", response_model=BatchRatesResponse)
    def post_rates_batch(
        body: BatchRatesRequest,
        _auth: APIKeyRecord = Depends(require_auth),
    ) -> BatchRatesResponse:
        if len(body.items) > cfg.limits.max_batch_items:
            raise HTTPException(
                status_code=400,
                detail=f"Batch exceeds max_batch_items ({cfg.limits.max_batch_items})",
            )
        tz_clean = _validate_tz(body.tz)
        results: list[RatesResponse] = []
        for item in body.items:
            sym = _validate_sym(item.symbol)
            start_dt = parse_datetime_param(item.start) if item.start else None
            end_dt = parse_datetime_param(item.end) if item.end else None
            raw_df, from_cache = _fetch_rates_df(sym, item.timeframe, start_dt, end_dt, item.count)
            cleaned_df, report = clean_and_validate_rates(
                raw_df, item.timeframe, compute_report=body.include_quality
            )
            bars = _df_to_rate_bars(cleaned_df, tz_clean)
            results.append(
                RatesResponse(
                    symbol=sym,
                    timeframe=item.timeframe,
                    timezone=tz_clean,
                    count=len(bars),
                    cached=from_cache,
                    quality=report if body.include_quality else None,
                    data=bars,
                )
            )
        return BatchRatesResponse(timezone=tz_clean, results=results)

    return app


app = create_app()
