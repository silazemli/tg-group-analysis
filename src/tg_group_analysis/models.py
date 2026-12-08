from __future__ import annotations

import enum
from datetime import UTC, datetime

from sqlalchemy import (
    JSON,
    Boolean,
    DateTime,
    Enum,
    Float,
    ForeignKey,
    Integer,
    String,
    UniqueConstraint,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship


def utcnow() -> datetime:
    return datetime.now(UTC)


class Base(DeclarativeBase):
    pass


class UserRole(str, enum.Enum):
    admin = "admin"
    user = "user"


class Category(str, enum.Enum):
    user = "Пользователь"
    bot = "Бот"
    userbot = "Userbot"
    unknown = "Неизвестно"


class RunStatus(str, enum.Enum):
    running = "Выполняется"
    completed = "Завершён"
    partial = "Частично"
    failed = "Ошибка"
    queued = "Ожидает"


class User(Base):
    __tablename__ = "site_users"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    username: Mapped[str] = mapped_column(String(100), unique=True, index=True)
    password_hash: Mapped[str] = mapped_column(String(255))
    role: Mapped[UserRole] = mapped_column(Enum(UserRole), default=UserRole.user)
    is_active: Mapped[bool] = mapped_column(Boolean, default=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utcnow
    )

    group_access: Mapped[list[GroupAccess]] = relationship(
        back_populates="user", cascade="all, delete-orphan"
    )


class TelegramGroup(Base):
    __tablename__ = "telegram_groups"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    telegram_id: Mapped[str | None] = mapped_column(
        String(100), unique=True, nullable=True
    )
    title: Mapped[str] = mapped_column(String(255))
    username: Mapped[str | None] = mapped_column(String(255), nullable=True)
    last_run_status: Mapped[str | None] = mapped_column(String(30), nullable=True)
    last_run_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utcnow
    )

    access: Mapped[list[GroupAccess]] = relationship(
        back_populates="group", cascade="all, delete-orphan"
    )
    memberships: Mapped[list[Membership]] = relationship(
        back_populates="group", cascade="all, delete-orphan"
    )
    runs: Mapped[list[CollectionRun]] = relationship(
        back_populates="group",
        cascade="all, delete-orphan",
        foreign_keys="CollectionRun.group_id",
    )


class GroupAccess(Base):
    __tablename__ = "group_access"
    __table_args__ = (UniqueConstraint("user_id", "group_id", name="uq_group_access"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    user_id: Mapped[int] = mapped_column(
        ForeignKey("site_users.id", ondelete="CASCADE"), index=True
    )
    group_id: Mapped[int] = mapped_column(
        ForeignKey("telegram_groups.id", ondelete="CASCADE"), index=True
    )

    user: Mapped[User] = relationship(back_populates="group_access")
    group: Mapped[TelegramGroup] = relationship(back_populates="access")


class TelegramAccount(Base):
    __tablename__ = "telegram_accounts"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    telegram_id: Mapped[str] = mapped_column(String(100), unique=True, index=True)
    first_name: Mapped[str | None] = mapped_column(String(255), nullable=True)
    last_name: Mapped[str | None] = mapped_column(String(255), nullable=True)
    username: Mapped[str | None] = mapped_column(String(255), nullable=True)
    is_bot_api: Mapped[bool | None] = mapped_column(Boolean, nullable=True)
    manual_source: Mapped[bool] = mapped_column(Boolean, default=False)
    automatic_source: Mapped[bool] = mapped_column(Boolean, default=False)
    active_observation: Mapped[bool] = mapped_column(Boolean, default=True)
    unavailable_reason: Mapped[str | None] = mapped_column(String(500), nullable=True)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utcnow, onupdate=utcnow
    )

    memberships: Mapped[list[Membership]] = relationship(
        back_populates="account", cascade="all, delete-orphan"
    )
    analyses: Mapped[list[AnalysisResult]] = relationship(
        back_populates="account", cascade="all, delete-orphan"
    )


class Membership(Base):
    __tablename__ = "memberships"
    __table_args__ = (UniqueConstraint("account_id", "group_id", name="uq_membership"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    account_id: Mapped[int] = mapped_column(
        ForeignKey("telegram_accounts.id", ondelete="CASCADE"), index=True
    )
    group_id: Mapped[int] = mapped_column(
        ForeignKey("telegram_groups.id", ondelete="CASCADE"), index=True
    )
    added_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    active_observation: Mapped[bool] = mapped_column(Boolean, default=True)
    manual_source: Mapped[bool] = mapped_column(Boolean, default=False)
    automatic_source: Mapped[bool] = mapped_column(Boolean, default=False)

    account: Mapped[TelegramAccount] = relationship(back_populates="memberships")
    group: Mapped[TelegramGroup] = relationship(back_populates="memberships")


class AnalysisResult(Base):
    __tablename__ = "analysis_results"
    __table_args__ = (UniqueConstraint("account_id", "group_id", name="uq_analysis"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    account_id: Mapped[int] = mapped_column(
        ForeignKey("telegram_accounts.id", ondelete="CASCADE"), index=True
    )
    group_id: Mapped[int] = mapped_column(
        ForeignKey("telegram_groups.id", ondelete="CASCADE"), index=True
    )
    category: Mapped[Category] = mapped_column(Enum(Category), default=Category.unknown)
    reasons: Mapped[list] = mapped_column(JSON, default=list)
    observations: Mapped[int] = mapped_column(Integer, default=0)
    behavioral_signals: Mapped[dict] = mapped_column(JSON, default=dict)
    official_bot: Mapped[bool | None] = mapped_column(Boolean, nullable=True)
    analyzed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utcnow
    )

    account: Mapped[TelegramAccount] = relationship(back_populates="analyses")


class CollectionRun(Base):
    __tablename__ = "collection_runs"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    group_id: Mapped[int] = mapped_column(
        ForeignKey("telegram_groups.id", ondelete="CASCADE"), index=True
    )
    status: Mapped[RunStatus] = mapped_column(Enum(RunStatus), default=RunStatus.queued)
    started_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    finished_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    duration_seconds: Mapped[float] = mapped_column(Float, default=0)
    attempt_count: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    new_accounts: Mapped[int] = mapped_column(Integer, default=0)
    new_memberships: Mapped[int] = mapped_column(Integer, default=0)
    updated_accounts: Mapped[int] = mapped_column(Integer, default=0)
    new_records: Mapped[int] = mapped_column(Integer, default=0)
    updated_records: Mapped[int] = mapped_column(Integer, default=0)
    processed_messages: Mapped[int] = mapped_column(Integer, default=0)
    classifications: Mapped[int] = mapped_column(Integer, default=0)
    telegram_errors: Mapped[int] = mapped_column(Integer, default=0)
    flood_waits: Mapped[int] = mapped_column(Integer, default=0)
    error_message: Mapped[str | None] = mapped_column(String(1000), nullable=True)
    manual_account_id: Mapped[int | None] = mapped_column(
        Integer, nullable=True, index=True
    )
    manual_group_id: Mapped[int | None] = mapped_column(Integer, nullable=True, index=True)
    group: Mapped[TelegramGroup] = relationship(
        back_populates="runs", foreign_keys="CollectionRun.group_id"
    )
