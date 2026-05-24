import logging
import re
import time
import uuid
from typing import Optional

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


Reports = ReportsTable()
