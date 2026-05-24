import time
import uuid
from typing import Optional

from pydantic import BaseModel, ConfigDict
from sqlalchemy import BigInteger, Column, String, Text, JSON, select, update as sa_update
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


class AlertRegistration(BaseModel):
    """A single channel-webhook alert registered on a saved report.

    When the report's aggregate run finishes, ``channel_url`` is POSTed a
    ``{"text": <rendered>}`` payload built from ``template`` — an f-string-style
    string that may reference ``{report_name}``, ``{row_count}``, and
    ``{generated_at}``.

    ``mention`` is an optional token (e.g. ``@channel``, ``@here``, a Slack
    user-id like ``U012AB3CD``) that is prepended to the rendered text so the
    right people get pinged.  Leave it empty to omit any mention.
    """

    channel_url: str
    mention: Optional[str] = None
    template: str


class ReportDefinition(BaseModel):
    """Structured schema for the JSON stored in the ``definition`` column.

    ``extra="allow"`` preserves any additional keys that admins may have
    placed in the definition blob so that unrecognised fields are never
    silently dropped on read-back.
    """

    model_config = ConfigDict(extra="allow")

    computed_columns: list[ComputedColumn] = []
    alerts: list[AlertRegistration] = []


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

    async def update_definition(
        self,
        id: str,
        definition: dict,
        db: Optional[AsyncSession] = None,
    ) -> Optional["ReportModel"]:
        """Replace the ``definition`` JSON for report *id* and return the updated model.

        Uses an explicit UPDATE statement so SQLAlchemy's JSON mutation-detection
        quirks cannot silently drop changes to nested structures.  Returns
        ``None`` when no row with *id* exists.

        Parameters
        ----------
        id:
            Primary key of the report to update.
        definition:
            Complete replacement definition dict (must be JSON-serialisable).
        db:
            Optional external session; a new session is opened when omitted.
        """
        async with get_async_db_context(db) as db:
            await db.execute(
                sa_update(Report)
                .where(Report.id == id)
                .values(definition=definition, updated_at=int(time.time()))
            )
            await db.commit()
            result = await db.execute(select(Report).filter_by(id=id))
            row = result.scalars().first()
            return ReportModel.model_validate(row) if row else None


Reports = ReportsTable()
