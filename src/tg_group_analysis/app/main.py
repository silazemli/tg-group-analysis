from __future__ import annotations

import hmac
import os
import re
import threading
import time
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import urlsplit

from fastapi import Depends, FastAPI, Form, HTTPException, Query, Request, Response
from fastapi.responses import HTMLResponse, PlainTextResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from itsdangerous import BadSignature, TimestampSigner
from prometheus_client import (
    CONTENT_TYPE_LATEST,
    Counter,
    Gauge,
    Histogram,
    generate_latest,
)
from sqlalchemy import func, or_
from sqlalchemy.exc import IntegrityError, SQLAlchemyError
from sqlalchemy.orm import Session

from ..classification import load_config
from ..database import database_available, db_session, get_db
from ..demo import seed_demo
from ..logging_setup import configure_logging
from ..models import (
    AnalysisResult,
    Category,
    CollectionRun,
    GroupAccess,
    Membership,
    RunStatus,
    TelegramAccount,
    TelegramGroup,
    User,
    UserRole,
)
from ..redis_queue import RedisQueue, RedisQueueError
from ..security import hash_password, verify_password

BASE_DIR = Path(__file__).parent
SECRET = os.environ["SESSION_SECRET"]
signer = TimestampSigner(SECRET)
logger = configure_logging()
COOKIE_SECURE = os.getenv("COOKIE_SECURE", "true").lower() == "true"
MAX_PARTICIPANT_PAGE = 10_000
TELEGRAM_ACCOUNTS_CACHE_TTL = 60
_telegram_accounts_cache_lock = threading.Lock()
_telegram_accounts_cache_updated_at = 0.0

HTTP_REQUESTS = Counter(
    "http_requests_total", "HTTP requests", ["method", "path", "status"]
)
HTTP_DURATION = Histogram("http_request_duration_seconds", "HTTP request duration")
TELEGRAM_ACCOUNTS = Gauge("telegram_accounts_total", "Unique Telegram accounts")
DATABASE_UP = Gauge("database_up", "Database connection status")
TELEGRAM_GROUPS = Gauge("telegram_groups_total", "Telegram groups")
GROUP_MEMBERSHIPS = Gauge(
    "telegram_group_memberships", "Observed group memberships", ["group_id", "group"]
)
ACCOUNTS_BY_CATEGORY = Gauge(
    "telegram_accounts_by_category", "Analyzed accounts by category and group", ["group_id", "group", "category"]
)
MANUAL_ACCOUNTS = Gauge("telegram_manual_accounts", "Manually observed accounts")
ACTIVE_OBSERVATIONS = Gauge(
    "telegram_active_observations", "Accounts with active observation"
)
COLLECTION_RUNS = Gauge(
    "collection_runs_total", "Collection runs by status", ["status"]
)
COLLECTION_DURATION = Gauge(
    "collection_duration_seconds", "Average collection duration by group", ["group_id", "group"]
)
COLLECTION_NEW_RECORDS = Gauge("collection_new_records_total", "New records from collection")
COLLECTION_UPDATED_RECORDS = Gauge(
    "collection_updated_records_total", "Updated records from collection"
)
COLLECTION_MESSAGES = Gauge("collection_processed_messages_total", "Processed messages")
COLLECTION_CLASSIFICATIONS = Gauge(
    "collection_classifications_total", "Classifications performed"
)
TELEGRAM_ERRORS = Gauge("telegram_api_errors_total", "Telegram API errors")
TELEGRAM_FLOOD_WAITS = Gauge("telegram_flood_waits_total", "Telegram FloodWait events")
COLLECTION_QUEUE = Gauge(
    "collection_queue_runs", "Queued and running collection jobs", ["status"]
)
LAST_SUCCESSFUL_COLLECTION = Gauge(
    "collection_last_success_timestamp_seconds", "Unix time of last successful collection"
)


USERNAME_PATTERN = re.compile(r"[A-Za-z][A-Za-z0-9_]{2,31}")
LINK_PREFIX = re.compile(r"^(?:https?://)?(?:www\.)?(?:t|telegram)\.me/", re.IGNORECASE)


def parse_telegram_ref(value: str) -> tuple[str | None, str | None]:
    ref = value.strip().split("?", 1)[0].split("#", 1)[0].rstrip("/")
    ref = LINK_PREFIX.sub("", ref) if LINK_PREFIX.match(ref) else ref
    ref = ref.removeprefix("@")
    if re.fullmatch(r"https?:/*(?:www\.)?(?:t|telegram)\.me", ref, re.IGNORECASE) or not ref:
        raise ValueError("Telegram reference cannot be empty")
    private_link = re.fullmatch(r"c/(\d+)(?:/\d+)*", ref)
    if private_link:
        return f"-100{private_link.group(1)}", None
    digits = ref.removeprefix("-")
    if digits.isascii() and digits.isdigit():
        return ref, None
    if not USERNAME_PATTERN.fullmatch(ref):
        raise ValueError("Unsupported Telegram reference; use an ID, @username or public link")
    return None, ref.lower()

def _refresh_telegram_accounts_metric() -> None:
    global _telegram_accounts_cache_updated_at
    now = time.monotonic()
    if now - _telegram_accounts_cache_updated_at < TELEGRAM_ACCOUNTS_CACHE_TTL:
        return
    with _telegram_accounts_cache_lock:
        now = time.monotonic()
        if now - _telegram_accounts_cache_updated_at < TELEGRAM_ACCOUNTS_CACHE_TTL:
            return
        try:
            with db_session() as db:
                TELEGRAM_ACCOUNTS.set(db.query(TelegramAccount).count())
                DATABASE_UP.set(1)
                TELEGRAM_GROUPS.set(db.query(TelegramGroup).count())
                MANUAL_ACCOUNTS.set(
                    db.query(TelegramAccount).filter(TelegramAccount.manual_source.is_(True)).count()
                )
                ACTIVE_OBSERVATIONS.set(
                    db.query(Membership).filter(Membership.active_observation.is_(True)).count()
                )
                category_rows = (
                    db.query(
                        TelegramGroup.id,
                        TelegramGroup.title,
                        AnalysisResult.category,
                        func.count(func.distinct(AnalysisResult.account_id)),
                    )
                    .select_from(TelegramGroup)
                    .outerjoin(AnalysisResult, AnalysisResult.group_id == TelegramGroup.id)
                    .group_by(TelegramGroup.id, TelegramGroup.title, AnalysisResult.category)
                    .all()
                )
                # Labelled gauges keep old label sets until cleared (deleted groups, drained queues).
                ACCOUNTS_BY_CATEGORY.clear()
                for group_id, title, category, count in category_rows:
                    if category is not None:
                        ACCOUNTS_BY_CATEGORY.labels(str(group_id), title[:80], category.value).set(count)
                group_rows = (
                    db.query(TelegramGroup.id, TelegramGroup.title, func.count(Membership.id))
                    .outerjoin(Membership, Membership.group_id == TelegramGroup.id)
                    .group_by(TelegramGroup.id, TelegramGroup.title)
                    .all()
                )
                GROUP_MEMBERSHIPS.clear()
                for group_id, title, count in group_rows:
                    GROUP_MEMBERSHIPS.labels(str(group_id), title[:80]).set(count)
                runs = db.query(CollectionRun.status, func.count(CollectionRun.id)).group_by(CollectionRun.status).all()
                COLLECTION_RUNS.clear()
                for status in (RunStatus.queued, RunStatus.running):
                    COLLECTION_QUEUE.labels(status.value).set(0)
                for status, count in runs:
                    COLLECTION_RUNS.labels(status.value).set(count)
                    if status in (RunStatus.queued, RunStatus.running):
                        COLLECTION_QUEUE.labels(status.value).set(count)
                duration_rows = (
                    db.query(
                        TelegramGroup.id,
                        TelegramGroup.title,
                        func.avg(CollectionRun.duration_seconds),
                    )
                    .join(CollectionRun, CollectionRun.group_id == TelegramGroup.id)
                    .group_by(TelegramGroup.id, TelegramGroup.title)
                    .all()
                )
                COLLECTION_DURATION.clear()
                for group_id, title, duration in duration_rows:
                    COLLECTION_DURATION.labels(str(group_id), title[:80]).set(duration or 0)
                aggregate = db.query(
                    func.coalesce(func.sum(CollectionRun.new_records), 0),
                    func.coalesce(func.sum(CollectionRun.updated_records), 0),
                    func.coalesce(func.sum(CollectionRun.processed_messages), 0),
                    func.coalesce(func.sum(CollectionRun.classifications), 0),
                    func.coalesce(func.sum(CollectionRun.telegram_errors), 0),
                    func.coalesce(func.sum(CollectionRun.flood_waits), 0),
                ).one()
                COLLECTION_NEW_RECORDS.set(aggregate[0])
                COLLECTION_UPDATED_RECORDS.set(aggregate[1])
                COLLECTION_MESSAGES.set(aggregate[2])
                COLLECTION_CLASSIFICATIONS.set(aggregate[3])
                TELEGRAM_ERRORS.set(aggregate[4])
                TELEGRAM_FLOOD_WAITS.set(aggregate[5])
                last_success = (
                    db.query(func.max(CollectionRun.finished_at))
                    .filter(CollectionRun.status == RunStatus.completed)
                    .scalar()
                )
                LAST_SUCCESSFUL_COLLECTION.set(last_success.timestamp() if last_success else 0)
        except SQLAlchemyError as exc:
            DATABASE_UP.set(0)
            logger.error(
                "Could not refresh business metrics (%s)",
                type(exc).__name__,
                extra={"event": "database.error"},
            )
            return
        _telegram_accounts_cache_updated_at = now


def create_app() -> FastAPI:
    classification_config = load_config()
    demo_mode = os.getenv("DEMO_MODE", "false").lower() == "true"

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncGenerator[None]:
        _ = app
        logger.info("Application started", extra={"event": "application.started"})
        if demo_mode:
            with db_session() as db:
                seed_demo(db, classification_config)
        try:
            yield
        finally:
            logger.info("Application stopped", extra={"event": "application.stopped"})

    app = FastAPI(title="Telegram Group Analysis", lifespan=lifespan)
    app.mount("/static", StaticFiles(directory=BASE_DIR / "static"), name="static")
    templates = Jinja2Templates(directory=str(BASE_DIR / "templates"))

    @app.exception_handler(SQLAlchemyError)
    async def database_error_handler(request: Request, exc: SQLAlchemyError):
        logger.error(
            "Database error (%s) on %s %s",
            type(exc).__name__,
            request.method,
            request.scope.get("route").path if request.scope.get("route") else "unmatched",
            extra={"event": "database.error"},
        )
        return PlainTextResponse("Database error", status_code=503)

    @app.exception_handler(Exception)
    async def unhandled_error_handler(request: Request, exc: Exception):
        logger.error(
            "Unhandled exception (%s) on %s",
            type(exc).__name__,
            request.method,
            extra={"event": "app.unhandled_exception"},
        )
        return PlainTextResponse("Internal Server Error", status_code=500)

    @app.middleware("http")
    async def same_origin_for_writes(request: Request, call_next):
        if request.method in {"POST", "PUT", "PATCH", "DELETE"}:
            origin = request.headers.get("origin") or request.headers.get("referer")
            if origin and urlsplit(origin).netloc != request.headers.get("host", ""):
                logger.warning(
                    "Cross-origin write rejected",
                    extra={"event": "security.cross_origin_rejected"},
                )
                return PlainTextResponse("Cross-origin request rejected", status_code=403)
        return await call_next(request)

    @app.middleware("http")
    async def metrics(request: Request, call_next):
        started = time.perf_counter()
        status_code = "500"
        try:
            response = await call_next(request)
            status_code = str(response.status_code)
            if not request.url.path.startswith("/static/"):
                response.headers.setdefault("Cache-Control", "no-store")
            return response
        finally:
            elapsed = time.perf_counter() - started
            route = request.scope.get("route")
            path = getattr(route, "path", "unmatched")
            HTTP_REQUESTS.labels(request.method, path, status_code).inc()
            HTTP_DURATION.observe(elapsed)

    def current_user(request: Request, db: Session = Depends(get_db)) -> User:
        cookie = request.cookies.get("session")
        if not cookie:
            raise HTTPException(status_code=401)
        try:
            user_id = int(signer.unsign(cookie, max_age=60 * 60 * 12).decode())
        except (BadSignature, ValueError):
            raise HTTPException(status_code=401)
        user = db.get(User, user_id)
        if not user or not user.is_active:
            raise HTTPException(status_code=401)
        return user

    def available_group_ids(db: Session, user: User) -> list[int]:
        if user.role == UserRole.admin:
            return [row.id for row in db.query(TelegramGroup.id).all()]
        return [
            row.group_id
            for row in db.query(GroupAccess.group_id)
            .filter(GroupAccess.user_id == user.id)
            .all()
        ]

    def require_group(db: Session, user: User, group_id: int) -> TelegramGroup:
        group = db.get(TelegramGroup, group_id)
        if not group:
            raise HTTPException(status_code=404)
        if user.role != UserRole.admin and group_id not in available_group_ids(
            db, user
        ):
            raise HTTPException(status_code=404)
        return group

    @app.get("/health")
    def health():
        if not database_available():
            logger.error(
                "Health check failed: database unavailable",
                extra={"event": "health.database_error"},
            )
            raise HTTPException(status_code=503, detail="Database unavailable")
        try:
            RedisQueue().ping()
        except RedisQueueError as exc:
            logger.error(
                "Health check failed: Redis unavailable (%s)",
                type(exc).__name__,
                extra={"event": "health.redis_error"},
            )
            raise HTTPException(status_code=503, detail="Redis unavailable") from exc
        return {"status": "ok", "database": "ok", "redis": "ok"}

    @app.get("/health/live")
    def liveness():
        return {"status": "ok"}

    @app.get("/health/ready")
    def readiness():
        return health()

    @app.api_route(
        "/grafana/{grafana_path:path}",
        methods=["GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"],
        include_in_schema=False,
    )
    async def grafana_proxy(
        grafana_path: str,
        request: Request,
        db: Session = Depends(get_db),
    ):
        cookie = request.cookies.get("session")
        if not cookie:
            raise HTTPException(status_code=401)
        try:
            user_id = int(signer.unsign(cookie, max_age=60 * 60 * 12).decode())
        except (BadSignature, ValueError):
            raise HTTPException(status_code=401)
        user = db.get(User, user_id)
        if not user or not user.is_active:
            raise HTTPException(status_code=401)
        if user.role != UserRole.admin:
            raise HTTPException(status_code=403)

        from httpx import AsyncClient, HTTPError

        upstream_path = f"/grafana/{grafana_path}"
        if request.url.query:
            upstream_path += f"?{request.url.query}"
        try:
            async with AsyncClient(
                base_url="http://grafana:3000", timeout=30.0
            ) as client:
                upstream = await client.request(
                    request.method,
                    upstream_path,
                    content=await request.body(),
                    headers={
                        name: value
                        for name, value in request.headers.items()
                        if name.lower()
                        in {"content-type", "accept", "accept-encoding"}
                    },
                )
        except HTTPError as exc:
            logger.error(
                "Grafana proxy request failed (%s)",
                type(exc).__name__,
                extra={"event": "monitoring.grafana_proxy_error"},
            )
            raise HTTPException(status_code=502, detail="Grafana unavailable") from exc

        response_headers = {
            name: value
            for name, value in upstream.headers.items()
            if name.lower()
            in {"content-type", "cache-control", "location", "set-cookie"}
        }
        return Response(
            content=upstream.content,
            status_code=upstream.status_code,
            headers=response_headers,
        )

    @app.get("/metrics")
    def metrics_endpoint(request: Request):
        metrics_token = os.getenv("METRICS_TOKEN")
        token_file = os.getenv("METRICS_TOKEN_FILE")
        if token_file:
            try:
                metrics_token = Path(token_file).read_text(encoding="utf-8").strip()
            except OSError:
                metrics_token = None
        if not metrics_token:
            raise HTTPException(
                status_code=503, detail="Metrics authentication is not configured"
            )
        scheme, separator, supplied_token = request.headers.get(
            "authorization", ""
        ).partition(" ")
        if (
            not separator
            or scheme.lower() != "bearer"
            or not hmac.compare_digest(supplied_token, metrics_token)
        ):
            raise HTTPException(
                status_code=401,
                detail="Invalid metrics token",
                headers={"WWW-Authenticate": "Bearer"},
            )
        _refresh_telegram_accounts_metric()
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    @app.get("/", response_class=HTMLResponse)
    def index(request: Request, db: Session = Depends(get_db)):
        user = None
        cookie = request.cookies.get("session")
        if cookie:
            try:
                user_id = int(signer.unsign(cookie, max_age=60 * 60 * 12).decode())
                user = db.get(User, user_id)
            except (BadSignature, ValueError):
                pass
        if not user or not user.is_active:
            return RedirectResponse("/login", status_code=303)
        return RedirectResponse("/participants", status_code=303)

    @app.get("/login", response_class=HTMLResponse)
    def login_page(request: Request):
        return templates.TemplateResponse(request, "login.html")

    @app.post("/login")
    def login(
        username: str = Form(),
        password: str = Form(),
        db: Session = Depends(get_db),
    ):
        user = db.query(User).filter(User.username == username).first()
        if (
            not user
            or not user.is_active
            or not verify_password(password, user.password_hash)
        ):
            logger.warning(
                "Failed site login attempt",
                extra={"event": "auth.login_failed"},
            )
            raise HTTPException(
                status_code=401, detail="Неверное имя пользователя или пароль"
            )
        logger.info("Site user authenticated", extra={"event": "auth.login_succeeded"})
        cookie = signer.sign(str(user.id).encode()).decode()
        redirect = RedirectResponse("/participants", status_code=303)
        redirect.set_cookie(
            "session",
            cookie,
            httponly=True,
            secure=COOKIE_SECURE,
            samesite="lax",
            max_age=60 * 60 * 12,
        )
        return redirect

    @app.post("/logout")
    def logout():
        response = RedirectResponse("/login", status_code=303)
        response.delete_cookie("session", secure=COOKIE_SECURE, samesite="lax")
        return response

    @app.get("/participants", response_class=HTMLResponse)
    def participants(
        request: Request,
        groups: list[int] = Query(default=[]),
        categories: list[Category] = Query(default=[]),
        search: str = "",
        page: int = Query(default=1, ge=1, le=MAX_PARTICIPANT_PAGE),
        db: Session = Depends(get_db),
        user: User = Depends(current_user),
    ):
        allowed = available_group_ids(db, user)
        requested_groups = groups
        if requested_groups and set(requested_groups).difference(allowed):
            raise HTTPException(status_code=404)
        query = (
            db.query(AnalysisResult, TelegramAccount, TelegramGroup, Membership)
            .join(TelegramAccount, AnalysisResult.account_id == TelegramAccount.id)
            .join(TelegramGroup, AnalysisResult.group_id == TelegramGroup.id)
            .outerjoin(
                Membership,
                (Membership.account_id == AnalysisResult.account_id)
                & (Membership.group_id == AnalysisResult.group_id),
            )
            .filter(TelegramGroup.id.in_(allowed) if allowed else False)
        )
        if requested_groups:
            query = query.filter(TelegramGroup.id.in_(requested_groups))
        if categories:
            query = query.filter(AnalysisResult.category.in_(categories))
        if search:
            term = f"%{search.strip()}%"
            query = query.filter(
                or_(
                    TelegramAccount.telegram_id.ilike(term),
                    TelegramAccount.username.ilike(term),
                    TelegramAccount.first_name.ilike(term),
                    TelegramAccount.last_name.ilike(term),
                )
            )
        total = query.count()
        per_page = 20
        rows = (
            query.order_by(TelegramAccount.telegram_id, TelegramGroup.title)
            .offset((page - 1) * per_page)
            .limit(per_page)
            .all()
        )
        all_groups = (
            db.query(TelegramGroup)
            .filter(TelegramGroup.id.in_(allowed))
            .order_by(TelegramGroup.title)
            .all()
            if allowed
            else []
        )
        return templates.TemplateResponse(
            request,
            "participants.html",
            {
                "user": user,
                "rows": rows,
                "groups": all_groups,
                "selected_groups": requested_groups,
                "categories": [
                    Category.user,
                    Category.bot,
                    Category.userbot,
                    Category.unknown,
                ],
                "selected_categories": categories,
                "search": search,
                "page": page,
                "pages": max(1, (total + per_page - 1) // per_page),
                "total": total,
            },
        )

    @app.get("/groups", response_class=HTMLResponse)
    def groups(
        request: Request,
        db: Session = Depends(get_db),
        user: User = Depends(current_user),
    ):
        allowed = available_group_ids(db, user)
        rows = (
            db.query(
                TelegramGroup,
                func.count(Membership.id).label("member_count"),
            )
            .outerjoin(Membership, Membership.group_id == TelegramGroup.id)
            .filter(TelegramGroup.id.in_(allowed))
            .group_by(TelegramGroup.id)
            .order_by(TelegramGroup.title)
            .all()
            if allowed
            else []
        )
        return templates.TemplateResponse(
            request, "groups.html", {"user": user, "rows": rows}
        )

    @app.get("/groups/{group_id}", response_class=HTMLResponse)
    def group_detail(
        group_id: int,
        request: Request,
        db: Session = Depends(get_db),
        user: User = Depends(current_user),
    ):
        group = require_group(db, user, group_id)
        assigned_users: list[User] = []
        site_users: list[User] = []
        if user.role == UserRole.admin:
            assigned_users = (
                db.query(User)
                .join(GroupAccess, GroupAccess.user_id == User.id)
                .filter(GroupAccess.group_id == group.id)
                .order_by(User.username)
                .all()
            )
            site_users = db.query(User).order_by(User.username).all()
        rows = (
            db.query(AnalysisResult, TelegramAccount, Membership)
            .join(TelegramAccount, AnalysisResult.account_id == TelegramAccount.id)
            .join(
                Membership,
                (Membership.account_id == AnalysisResult.account_id)
                & (Membership.group_id == AnalysisResult.group_id),
            )
            .filter(AnalysisResult.group_id == group.id)
            .all()
        )
        latest_run = (
            db.query(CollectionRun)
            .filter(CollectionRun.group_id == group.id)
            .order_by(CollectionRun.id.desc())
            .first()
        )
        return templates.TemplateResponse(
            request,
            "group_detail.html",
            {
                "user": user,
                "group": group,
                "rows": rows,
                "latest_run": latest_run,
                "assigned_users": assigned_users,
                "site_users": site_users,
            },
        )

    @app.post("/admin/groups")
    def add_group(
        title: str = Form(),
        telegram_ref: str = Form(),
        db: Session = Depends(get_db),
        user: User = Depends(current_user),
    ):
        if user.role != UserRole.admin:
            raise HTTPException(status_code=403)
        try:
            telegram_id, username = parse_telegram_ref(telegram_ref)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
        identity = (
            TelegramGroup.telegram_id == telegram_id
            if telegram_id is not None
            else TelegramGroup.username == username
        )
        if db.query(TelegramGroup).filter(identity).first():
            raise HTTPException(status_code=409, detail="Группа уже добавлена")
        group = TelegramGroup(title=title, telegram_id=telegram_id, username=username)
        db.add(group)
        try:
            db.commit()
        except IntegrityError as exc:
            db.rollback()
            raise HTTPException(status_code=409, detail="Группа уже добавлена") from exc
        logger.info("Group added", extra={"event": "group.created"})
        return RedirectResponse("/groups", status_code=303)

    @app.post("/admin/groups/{group_id}/delete")
    def delete_group(
        group_id: int,
        db: Session = Depends(get_db),
        user: User = Depends(current_user),
    ):
        if user.role != UserRole.admin:
            raise HTTPException(status_code=403)
        group = require_group(db, user, group_id)
        db.delete(group)
        db.commit()
        logger.info("Group deleted", extra={"event": "group.deleted"})
        return RedirectResponse("/groups", status_code=303)

    @app.post("/admin/groups/{group_id}/collect")
    def start_collection(
        group_id: int,
        db: Session = Depends(get_db),
        user: User = Depends(current_user),
    ):
        if user.role != UserRole.admin:
            raise HTTPException(status_code=403)
        group = require_group(db, user, group_id)
        run = CollectionRun(group_id=group.id, status=RunStatus.queued)
        db.add(run)
        group.last_run_status = RunStatus.queued.value
        db.commit()
        try:
            RedisQueue().enqueue(run.id)
        except RedisQueueError as exc:
            run.status = RunStatus.failed
            run.error_message = "Collection queue is unavailable"
            run.finished_at = datetime.now(UTC)
            group.last_run_status = RunStatus.failed.value
            group.last_run_at = run.finished_at
            db.commit()
            logger.error(
                "Could not enqueue collection (%s)",
                type(exc).__name__,
                extra={"event": "collection.enqueue_error", "task_id": run.id},
            )
            raise HTTPException(status_code=503, detail="Очередь сбора недоступна")
        logger.info(
            "Collection queued",
            extra={"event": "collection.queued", "task_id": run.id},
        )
        return RedirectResponse(f"/groups/{group.id}", status_code=303)

    @app.post("/admin/groups/{group_id}/access")
    def grant_access(
        group_id: int,
        user_id: int = Form(),
        db: Session = Depends(get_db),
        user: User = Depends(current_user),
    ):
        if user.role != UserRole.admin:
            raise HTTPException(status_code=403)
        require_group(db, user, group_id)
        target = db.get(User, user_id)
        if not target:
            raise HTTPException(status_code=404)
        if (
            not db.query(GroupAccess)
            .filter_by(user_id=user_id, group_id=group_id)
            .first()
        ):
            db.add(GroupAccess(user_id=user_id, group_id=group_id))
            db.commit()
            logger.info(
                "Group access granted",
                extra={"event": "access.granted"},
            )
        return RedirectResponse(f"/groups/{group_id}", status_code=303)

    @app.post("/admin/groups/{group_id}/access/{user_id}/revoke")
    def revoke_access(
        group_id: int,
        user_id: int,
        db: Session = Depends(get_db),
        user: User = Depends(current_user),
    ):
        if user.role != UserRole.admin:
            raise HTTPException(status_code=403)
        require_group(db, user, group_id)
        assignment = (
            db.query(GroupAccess).filter_by(user_id=user_id, group_id=group_id).first()
        )
        if assignment:
            db.delete(assignment)
            db.commit()
            logger.info("Group access revoked", extra={"event": "access.revoked"})
        return RedirectResponse(f"/groups/{group_id}", status_code=303)

    @app.post("/admin/users")
    def create_user(
        username: str = Form(),
        password: str = Form(default=""),
        role: UserRole = Form(),
        db: Session = Depends(get_db),
        user: User = Depends(current_user),
    ):
        if user.role != UserRole.admin:
            raise HTTPException(status_code=403)
        if db.query(User).filter_by(username=username).first():
            raise HTTPException(status_code=409)
        try:
            password_hash = hash_password(password)
        except ValueError as exc:
            raise HTTPException(
                status_code=400,
                detail="Пароль должен содержать от 1 до 1024 байт UTF-8",
            ) from exc
        db.add(User(username=username, password_hash=password_hash, role=role))
        try:
            db.commit()
        except IntegrityError as exc:
            db.rollback()
            raise HTTPException(status_code=409) from exc
        logger.info("Site user created", extra={"event": "user.created"})
        return RedirectResponse("/groups", status_code=303)

    @app.post("/admin/accounts/{account_id}/groups/{group_id}/stop")
    def stop_observation(
        account_id: int,
        group_id: int,
        db: Session = Depends(get_db),
        user: User = Depends(current_user),
    ):
        if user.role != UserRole.admin:
            raise HTTPException(status_code=403)
        require_group(db, user, group_id)
        membership = db.query(Membership).filter_by(
            account_id=account_id, group_id=group_id
        ).first()
        if membership is None:
            raise HTTPException(status_code=404)
        membership.active_observation = False
        db.commit()
        logger.info(
            "Account observation stopped",
            extra={"event": "account.observation_stopped"},
        )
        return RedirectResponse(f"/groups/{group_id}", status_code=303)

    @app.post("/admin/accounts")
    def add_observed_account(
        telegram_id: str = Form(),
        first_name: str = Form(default=""),
        username: str = Form(default=""),
        group_id: int = Form(),
        db: Session = Depends(get_db),
        user: User = Depends(current_user),
    ):
        if user.role != UserRole.admin:
            raise HTTPException(status_code=403)
        require_group(db, user, group_id)
        normalized_id = telegram_id.strip()
        if (
            not normalized_id.isascii()
            or not normalized_id.isdigit()
            or int(normalized_id) <= 0
        ):
            raise HTTPException(status_code=400, detail="Некорректный Telegram ID")
        normalized_first_name = first_name.strip() or None
        normalized_username = username.strip().removeprefix("@") or None
        account = db.query(TelegramAccount).filter_by(telegram_id=normalized_id).first()
        if not account:
            account = TelegramAccount(
                telegram_id=normalized_id,
                first_name=normalized_first_name,
                username=normalized_username,
                manual_source=True,
                active_observation=True,
                is_bot_api=None,
                unavailable_reason="Требуется проверка через Telegram API",
            )
            db.add(account)
            db.flush()
        else:
            account.manual_source = True
            account.active_observation = True
            account.first_name = normalized_first_name or account.first_name
            account.username = normalized_username or account.username
        membership = (
            db.query(Membership)
            .filter_by(account_id=account.id, group_id=group_id)
            .first()
        )
        if not membership:
            membership = Membership(
                account_id=account.id,
                group_id=group_id,
                manual_source=True,
                active_observation=True,
            )
            db.add(membership)
        else:
            membership.manual_source = True
            membership.active_observation = True
        if (
            not db.query(AnalysisResult)
            .filter_by(account_id=account.id, group_id=group_id)
            .first()
        ):
            db.add(
                AnalysisResult(
                    account_id=account.id,
                    group_id=group_id,
                    category=Category.unknown,
                    reasons=["Наблюдения ещё не получены из Telegram API"],
                    observations=0,
                    official_bot=None,
                )
            )
        db.flush()
        run = CollectionRun(
            group_id=group_id,
            status=RunStatus.queued,
            manual_account_id=account.id,
            manual_group_id=group_id,
        )
        db.add(run)
        db.commit()
        try:
            RedisQueue().enqueue(run.id)
        except RedisQueueError as exc:
            run.status = RunStatus.failed
            run.error_message = "Observation queue is unavailable"
            run.finished_at = datetime.now(UTC)
            db.commit()
            logger.error(
                "Could not enqueue manual observation (%s)",
                type(exc).__name__,
                extra={"event": "observation.enqueue_error", "task_id": run.id},
            )
        logger.info(
            "Account observation queued",
            extra={"event": "account.manual_added", "task_id": run.id},
        )
        return RedirectResponse(f"/groups/{group_id}", status_code=303)

    return app
