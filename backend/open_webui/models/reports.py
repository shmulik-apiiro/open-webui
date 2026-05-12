import base64
import hashlib
import json
import time
import uuid
from typing import Optional

from cryptography.fernet import Fernet
from pydantic import BaseModel, ConfigDict
from sqlalchemy import BigInteger, Column, Text, JSON, select
from sqlalchemy import update as sa_update
from sqlalchemy.ext.asyncio import AsyncSession

from open_webui.env import WEBUI_SECRET_KEY
from open_webui.internal.db import Base, get_async_db_context


####################
# Encryption helpers for recipients
####################

def _recipients_fernet() -> Fernet:
    key = WEBUI_SECRET_KEY or ""
    if len(key) != 44:
        key = base64.urlsafe_b64encode(hashlib.sha256(key.encode()).digest())
    else:
        key = key.encode()
    return Fernet(key)


def _encrypt_recipients(mails: list[str]) -> str:
    return _recipients_fernet().encrypt(json.dumps(mails).encode()).decode()


def _decrypt_recipients(encrypted: str) -> Optional[list[str]]:
    try:
        return json.loads(_recipients_fernet().decrypt(encrypted.encode()))
    except Exception:
        return None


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
    recipients = Column(Text, nullable=True)
    computed_columns = Column(JSON, nullable=True)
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
    recipients: Optional[list[str]] = None
    computed_columns: Optional[list[dict]] = None
    created_at: int


class ReportDefinitionForm(BaseModel):
    name: str
    where_clause: Optional[str] = None
    columns: Optional[list[str]] = None
    webhook_url: Optional[str] = None
    computed_columns: Optional[list[dict]] = None


####################
# Table Operations
####################

def _to_model(row: ReportDefinition) -> ReportDefinitionModel:
    return ReportDefinitionModel(
        id=row.id,
        user_id=row.user_id,
        name=row.name,
        where_clause=row.where_clause,
        columns=row.columns,
        webhook_url=row.webhook_url,
        recipients=_decrypt_recipients(row.recipients) if row.recipients else None,
        computed_columns=row.computed_columns,
        created_at=row.created_at,
    )


class ReportDefinitionTable:
    async def insert(
        self,
        user_id: str,
        form_data: ReportDefinitionForm,
        db: Optional[AsyncSession] = None,
    ) -> Optional[ReportDefinitionModel]:
        async with get_async_db_context(db) as db:
            row = ReportDefinition(
                id=str(uuid.uuid4()),
                user_id=user_id,
                name=form_data.name,
                where_clause=form_data.where_clause,
                columns=form_data.columns,
                webhook_url=form_data.webhook_url,
                recipients=None,
                computed_columns=form_data.computed_columns,
                created_at=int(time.time()),
            )
            db.add(row)
            await db.commit()
            await db.refresh(row)
            return _to_model(row)

    async def get_by_id(
        self, id: str, db: Optional[AsyncSession] = None
    ) -> Optional[ReportDefinitionModel]:
        async with get_async_db_context(db) as db:
            result = await db.execute(select(ReportDefinition).filter_by(id=id))
            row = result.scalars().first()
            return _to_model(row) if row else None

    async def update_recipients(
        self, id: str, mails: list[str], db: Optional[AsyncSession] = None
    ) -> None:
        async with get_async_db_context(db) as db:
            await db.execute(
                sa_update(ReportDefinition)
                .where(ReportDefinition.id == id)
                .values(recipients=_encrypt_recipients(mails))
            )
            await db.commit()


ReportDefinitions = ReportDefinitionTable()


####################
# ReportImportFile DB Schema
####################

class ReportImportFile(Base):
    __tablename__ = "report_import_files"

    id = Column(Text, primary_key=True, unique=True)
    import_id = Column(Text, nullable=False, index=True)
    report_definition_id = Column(Text, nullable=True)
    original_filename = Column(Text, nullable=False)
    stored_path = Column(Text, nullable=False)
    created_at = Column(BigInteger, nullable=False)


class ReportImportFileModel(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: str
    import_id: str
    report_definition_id: Optional[str] = None
    original_filename: str
    stored_path: str
    created_at: int


class ReportImportFileTable:
    async def insert(
        self,
        import_id: str,
        original_filename: str,
        stored_path: str,
        report_definition_id: Optional[str] = None,
        db: Optional[AsyncSession] = None,
    ) -> ReportImportFileModel:
        async with get_async_db_context(db) as db:
            row = ReportImportFile(
                id=str(uuid.uuid4()),
                import_id=import_id,
                report_definition_id=report_definition_id,
                original_filename=original_filename,
                stored_path=stored_path,
                created_at=int(time.time()),
            )
            db.add(row)
            await db.commit()
            await db.refresh(row)
            return ReportImportFileModel.model_validate(row)


ReportImportFiles = ReportImportFileTable()
