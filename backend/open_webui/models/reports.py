import time
import uuid
from typing import Optional

from pydantic import BaseModel, ConfigDict
from sqlalchemy import BigInteger, Column, JSON, Text

from open_webui.internal.db import Base, get_async_db_context


####################
# ReportDefinition DB Schema
####################


class ReportDefinition(Base):
    __tablename__ = 'report_definition'

    id = Column(Text, primary_key=True)
    user_id = Column(Text, nullable=False)
    name = Column(Text, nullable=False)
    where_clause = Column(Text, nullable=True)
    columns = Column(JSON, nullable=True)
    webhook_url = Column(Text, nullable=True)
    recipients = Column(JSON, nullable=True)
    created_at = Column(BigInteger, nullable=False)


class ReportDefinitionModel(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: Optional[str] = None
    user_id: Optional[str] = None
    name: str
    where_clause: Optional[str] = None
    columns: Optional[list[str]] = None
    webhook_url: Optional[str] = None
    recipients: Optional[list[str]] = None
    created_at: Optional[int] = None


####################
# ReportDefinition Table Helpers
####################


class ReportDefinitionTable:
    async def insert(
        self, user_id: str, form: 'ReportDefinitionModel', db=None
    ) -> Optional['ReportDefinitionModel']:
        async with get_async_db_context(db) as session:
            row = ReportDefinition(
                id=str(uuid.uuid4()),
                user_id=user_id,
                name=form.name,
                where_clause=form.where_clause,
                columns=form.columns,
                webhook_url=form.webhook_url,
                recipients=form.recipients,
                created_at=int(time.time()),
            )
            session.add(row)
            await session.commit()
            await session.refresh(row)
            return ReportDefinitionModel.model_validate(row)

    async def get_by_id(
        self, report_id: str, db=None
    ) -> Optional['ReportDefinitionModel']:
        from sqlalchemy import select

        async with get_async_db_context(db) as session:
            result = await session.execute(
                select(ReportDefinition).where(ReportDefinition.id == report_id)
            )
            row = result.scalar_one_or_none()
            return ReportDefinitionModel.model_validate(row) if row else None


ReportDefinitions = ReportDefinitionTable()
