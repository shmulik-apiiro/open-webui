import logging
import re
import string
import time
import uuid
from typing import Optional
from urllib.parse import urlparse

from pydantic import BaseModel, ConfigDict, field_validator, model_validator
from sqlalchemy import BigInteger, Column, String, Text, select
from sqlalchemy.ext.asyncio import AsyncSession

from open_webui.internal.db import Base, JSONField, get_async_db_context

log = logging.getLogger(__name__)

####################
# Report DB Schema
####################


class Report(Base):
    __tablename__ = "report"

    id = Column(String, primary_key=True, unique=True)
    owner_id = Column(String, nullable=False)
    name = Column(Text, nullable=False)
    definition = Column(JSONField, nullable=True)
    created_at = Column(BigInteger)
    updated_at = Column(BigInteger)


####################
# Pydantic Models
####################

# Computed column names must be valid Python identifiers and not dunder names.
_SAFE_COL_NAME_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]{0,63}$")


class ComputedColumnDef(BaseModel):
    """A single derived-metric definition stored in a report's ``computed_columns`` list."""

    name: str
    formula: str

    @field_validator("name")
    @classmethod
    def _validate_name(cls, v: str) -> str:
        if not _SAFE_COL_NAME_RE.match(v) or v.startswith("__"):
            raise ValueError(
                "computed column name must be a valid identifier "
                "(1–64 alphanumeric/underscore chars, no leading dunders)"
            )
        return v


class ReportModel(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: str
    owner_id: str
    name: str
    definition: Optional[dict] = None
    computed_columns: list[ComputedColumnDef] = []
    created_at: int
    updated_at: int

    @model_validator(mode="after")
    def _populate_computed_columns(self) -> "ReportModel":
        """Deserialise ``definition["computed_columns"]`` into typed objects."""
        if self.definition and "computed_columns" in self.definition:
            raw = self.definition.get("computed_columns", [])
            if isinstance(raw, list):
                try:
                    self.computed_columns = [
                        ComputedColumnDef.model_validate(c) for c in raw
                    ]
                except Exception:
                    pass
        return self


class ReportForm(BaseModel):
    name: str
    definition: Optional[dict] = None
    computed_columns: list[ComputedColumnDef] = []


####################
# Alert registration model
####################

_ALERT_TEMPLATE_MAX_LEN = 2000

# Mention allowlist: @channel, @here, or a Slack/Teams-style <@USERID> reference.
# User IDs are 4–20 alphanumeric characters so we cover common platform formats
# (Slack's U-prefixed IDs, Teams object IDs trimmed to alphanumerics, etc.).
_MENTION_RE = re.compile(r"^(@channel|@here|<@[A-Za-z0-9]{4,20}>)$")

# Only these three variables may appear in an alert template.
_ALERT_TEMPLATE_ALLOWED_VARS = frozenset({"report_name", "row_count", "generated_at"})


class AlertRegistration(BaseModel):
    """A single chat-channel webhook alert stored in ``report.definition.alerts``."""

    channel_url: str
    mention: Optional[str] = None
    template: str

    @field_validator("channel_url")
    @classmethod
    def _validate_channel_url(cls, v: str) -> str:
        try:
            parsed = urlparse(v)
        except Exception:
            raise ValueError("channel_url is not a valid URL.")
        if parsed.scheme != "https":
            raise ValueError("channel_url must use the https scheme.")
        if not parsed.netloc:
            raise ValueError("channel_url must include a valid hostname.")
        return v

    @field_validator("mention")
    @classmethod
    def _validate_mention(cls, v: Optional[str]) -> Optional[str]:
        if v is None:
            return v
        if not _MENTION_RE.match(v):
            raise ValueError(
                "mention must be @channel, @here, or a user ID in <@USERID> format."
            )
        return v

    @field_validator("template")
    @classmethod
    def _validate_template(cls, v: str) -> str:
        if len(v) > _ALERT_TEMPLATE_MAX_LEN:
            raise ValueError(
                f"template must not exceed {_ALERT_TEMPLATE_MAX_LEN} characters."
            )
        fmt = string.Formatter()
        try:
            for _, field_name, _, _ in fmt.parse(v):
                if field_name is None:
                    continue
                # Reject attribute access (.) and item access ([) to prevent
                # arbitrary object traversal via str.format_map.
                if "." in field_name or "[" in field_name:
                    raise ValueError(
                        "template variables must not use attribute or item access."
                    )
                # Reject positional/anonymous references: {0}, {1}, {}.
                if field_name == "" or field_name.isdigit():
                    raise ValueError(
                        "positional template references are not allowed."
                    )
                if field_name not in _ALERT_TEMPLATE_ALLOWED_VARS:
                    raise ValueError(
                        f"template variable '{{{field_name}}}' is not allowed; "
                        "permitted: {report_name}, {row_count}, {generated_at}."
                    )
        except (ValueError, KeyError) as exc:
            raise ValueError(str(exc)) from exc
        return v


####################
# Reports Access
####################


class ReportsTable:
    async def insert(
        self,
        owner_id: str,
        form: ReportForm,
        db: Optional[AsyncSession] = None,
    ) -> Optional[ReportModel]:
        async with get_async_db_context(db) as session:
            now = int(time.time())
            # Merge computed_columns into definition so they are persisted together.
            definition: Optional[dict] = dict(form.definition) if form.definition else {}
            if form.computed_columns:
                definition["computed_columns"] = [
                    c.model_dump() for c in form.computed_columns
                ]
            report = Report(
                id=str(uuid.uuid4()),
                owner_id=owner_id,
                name=form.name,
                definition=definition or None,
                created_at=now,
                updated_at=now,
            )
            session.add(report)
            await session.commit()
            await session.refresh(report)
            return ReportModel.model_validate(report)

    async def list_by_owner(
        self,
        owner_id: str,
        skip: int = 0,
        limit: int = 20,
        db: Optional[AsyncSession] = None,
    ) -> list[ReportModel]:
        async with get_async_db_context(db) as session:
            result = await session.execute(
                select(Report)
                .where(Report.owner_id == owner_id)
                .order_by(Report.created_at.desc())
                .offset(skip)
                .limit(limit)
            )
            rows = result.scalars().all()
            return [ReportModel.model_validate(r) for r in rows]

    async def get_by_id(
        self,
        report_id: str,
        db: Optional[AsyncSession] = None,
    ) -> Optional[ReportModel]:
        async with get_async_db_context(db) as session:
            result = await session.execute(
                select(Report).where(Report.id == report_id)
            )
            row = result.scalar_one_or_none()
            if row is None:
                return None
            return ReportModel.model_validate(row)

    async def update_alerts(
        self,
        report_id: str,
        alerts: list["AlertRegistration"],
        db: Optional[AsyncSession] = None,
    ) -> Optional["ReportModel"]:
        """Replace the alert registrations for *report_id* with *alerts*."""
        async with get_async_db_context(db) as session:
            result = await session.execute(
                select(Report).where(Report.id == report_id)
            )
            row = result.scalar_one_or_none()
            if row is None:
                return None
            now = int(time.time())
            definition: dict = dict(row.definition) if row.definition else {}
            definition["alerts"] = [a.model_dump() for a in alerts]
            row.definition = definition
            row.updated_at = now
            await session.commit()
            await session.refresh(row)
            return ReportModel.model_validate(row)


Reports = ReportsTable()
