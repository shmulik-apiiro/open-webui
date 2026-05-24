import time
import uuid
from typing import Optional

from pydantic import BaseModel, ConfigDict
from sqlalchemy import BigInteger, Column, String, Text, JSON, select
from sqlalchemy.ext.asyncio import AsyncSession

from open_webui.internal.db import Base, get_async_db_context

####################
# Report DB Schema
####################


class Report(Base):
    __tablename__ = "report"

    id = Column(String, primary_key=True, unique=True)
    owner_id = Column(String, nullable=False)
    name = Column(Text, nullable=False)
    definition = Column(JSON, nullable=True)
    created_at = Column(BigInteger, nullable=False)
    updated_at = Column(BigInteger, nullable=False)


####################
# Pydantic Models
####################


class ComputedColumn(BaseModel):
    """A single admin-defined derived metric for a report.

    ``formula`` is a Python expression that may reference any column already
    present in the aggregate result row by name, e.g.::

        tokens_per_message: total_tokens / max(message_count, 1)

    Only a small set of safe math builtins (``abs``, ``max``, ``min``,
    ``round``, ``sum``) are available inside the formula.
    """

    name: str
    formula: str


class ReportDefinition(BaseModel):
    """Structured schema for the JSON stored in the ``definition`` column.

    ``extra="allow"`` preserves any additional keys that admins may have
    placed in the definition blob so that unrecognised fields are never
    silently dropped on read-back.
    """

    model_config = ConfigDict(extra="allow")

    computed_columns: list[ComputedColumn] = []


class ReportModel(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: str
    owner_id: str
    name: str
    definition: Optional[ReportDefinition] = None
    created_at: int
    updated_at: int


class ReportForm(BaseModel):
    name: str
    definition: Optional[ReportDefinition] = None


####################
# Reports Access Class
####################


class ReportsTable:
    async def insert(
        self,
        owner_id: str,
        form_data: ReportForm,
        db: Optional[AsyncSession] = None,
    ) -> Optional[ReportModel]:
        async with get_async_db_context(db) as db:
            report = ReportModel(
                **{
                    "id": str(uuid.uuid4()),
                    "owner_id": owner_id,
                    "name": form_data.name,
                    "definition": form_data.definition,
                    "created_at": int(time.time()),
                    "updated_at": int(time.time()),
                }
            )
            row = Report(**report.model_dump())
            db.add(row)
            await db.commit()
            await db.refresh(row)
            return ReportModel.model_validate(row) if row else None

    async def list_by_owner(
        self,
        owner_id: str,
        skip: int = 0,
        limit: int = 50,
        db: Optional[AsyncSession] = None,
    ) -> list[ReportModel]:
        async with get_async_db_context(db) as db:
            stmt = (
                select(Report)
                .filter_by(owner_id=owner_id)
                .order_by(Report.created_at.desc())
                .offset(skip)
                .limit(limit)
            )
            result = await db.execute(stmt)
            rows = result.scalars().all()
            return [ReportModel.model_validate(r) for r in rows]

    async def get_by_id(
        self,
        id: str,
        db: Optional[AsyncSession] = None,
    ) -> Optional[ReportModel]:
        async with get_async_db_context(db) as db:
            result = await db.execute(select(Report).filter_by(id=id))
            row = result.scalars().first()
            return ReportModel.model_validate(row) if row else None


Reports = ReportsTable()
