import logging
import time
import uuid
from typing import Optional

from pydantic import BaseModel, ConfigDict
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


class ReportModel(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: str
    owner_id: str
    name: str
    definition: Optional[dict] = None
    created_at: int
    updated_at: int


class ReportForm(BaseModel):
    name: str
    definition: Optional[dict] = None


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
            report = Report(
                id=str(uuid.uuid4()),
                owner_id=owner_id,
                name=form.name,
                definition=form.definition,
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
