from sqlalchemy import JSON, Column, DateTime, Integer, String
from sqlalchemy.orm import declarative_base

Base = declarative_base()


class EngineStateRecord(Base):
    __tablename__ = "engine_state"
    id = Column(Integer, primary_key=True, index=True)
    timestamp = Column(DateTime, nullable=False)
    status = Column(String(20), nullable=False)
    mode = Column(String(16), nullable=False, default="demo", index=True)
    payload = Column(JSON, nullable=False)


class EventRecord(Base):
    __tablename__ = "engine_events"
    id = Column(Integer, primary_key=True, index=True)
    timestamp = Column(DateTime, nullable=False)
    event_type = Column(String(50), nullable=False)
    message = Column(String(255), nullable=False)
    mode = Column(String(16), nullable=False, default="demo", index=True)
    metadata_json = Column("metadata", JSON, nullable=True)


class CommandRecord(Base):
    __tablename__ = "commands"
    id = Column(Integer, primary_key=True, index=True)
    created_at = Column(DateTime, nullable=False)
    raw_text = Column(String(255), nullable=False)
    status = Column(String(30), nullable=False)
    mode = Column(String(16), nullable=False, default="demo", index=True)
    parsed = Column(JSON, nullable=True)
    error = Column(String(255), nullable=True)


class ControlRecord(Base):
    __tablename__ = "controls"
    id = Column(Integer, primary_key=True, index=True)
    created_at = Column(DateTime, nullable=False)
    mode = Column(String(16), nullable=False, default="demo", index=True)
    payload = Column(JSON, nullable=False)
