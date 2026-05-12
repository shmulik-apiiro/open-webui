import time
import uuid
from typing import Optional

from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import BigInteger, Column, Text, JSON, select
from sqlalchemy.ext.asyncio import AsyncSession

from open_webui.internal.db import Base, get_async_db_context


####################
# ReportDefinition DB Schema
####################

class ReportDefinition(Base):
    __tablename__ = "report_definition"

    id = Column(Text, primary_key=True, unique=True)
    user_id = Column(Text, nullable=False)
    name = Column(Text, nullable=False)
    where_clause = Column(Text, nullable=True)
    columns = Column(JSON, nullable=True)
    webhook_url = Column(Text, nullable=True)
    created_at = Column(BigInteger, nullable=False)


####################
# Pydantic Models
####################

class ReportDefinitionModel(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: str
    user_id: str
    name: str
    where_clause: Optional[str] = None
    columns: Optional[list[str]] = None
    webhook_url: Optional[str] = None
    created_at: int


class ReportDefinitionForm(BaseModel):
    name: str
    where_clause: Optional[str] = None
    columns: Optional[list[str]] = None
    webhook_url: Optional[str] = None


####################
# Table Operations
####################

class ReportDefinitionTable:
    async def insert(
        self,
        user_id: str,
        form_data: ReportDefinitionForm,
        db: Optional[AsyncSession] = None,
    ) -> Optional[ReportDefinitionModel]:
        async with get_async_db_context(db) as db:
            record = ReportDefinitionModel(
                id=str(uuid.uuid4()),
                user_id=user_id,
                name=form_data.name,
                where_clause=form_data.where_clause,
                columns=form_data.columns,
                webhook_url=form_data.webhook_url,
                created_at=int(time.time()),
            )
            row = ReportDefinition(**record.model_dump())
            db.add(row)
            await db.commit()
            await db.refresh(row)
            return ReportDefinitionModel.model_validate(row)

    async def get_by_id(
        self, id: str, db: Optional[AsyncSession] = None
    ) -> Optional["ReportDefinitionModel"]:
        async with get_async_db_context(db) as db:
            result = await db.execute(select(ReportDefinition).filter_by(id=id))
            row = result.scalars().first()
            return ReportDefinitionModel.model_validate(row) if row else None


ReportDefinitions = ReportDefinitionTable()
