from __future__ import annotations

import json
import base64
import hashlib
import hmac
import os
import re
import secrets
import sqlite3
import time
import urllib.error
import urllib.parse
import urllib.request
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from threading import Lock
from typing import Any, Iterator

from fastapi import FastAPI, Header, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from pydantic import BaseModel, Field
from sqlalchemy import Boolean, Column, Float, ForeignKey, Integer, LargeBinary, String, Text, create_engine, event, func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import declarative_base, joinedload, relationship, selectinload, sessionmaker


ROOT_DIR = Path(__file__).resolve().parent.parent
DATABASE_PATH = Path(os.environ.get("AGRO_DATABASE_PATH", Path(__file__).with_name("agro.db")))
engine = create_engine(
    "sqlite:///" + DATABASE_PATH.resolve().as_posix(),
    connect_args={"check_same_thread": False, "timeout": 10},
)
SessionLocal = sessionmaker(bind=engine, expire_on_commit=False)
Base = declarative_base()


@event.listens_for(engine, "connect")
def _enable_foreign_keys(connection: Any, _: Any) -> None:
    cursor = connection.cursor()
    cursor.execute("PRAGMA foreign_keys=ON")
    cursor.close()


class User(Base):
    __tablename__ = "users"

    id = Column(Integer, primary_key=True)
    role = Column(String, nullable=False)
    name = Column(String, nullable=False)
    email = Column(String, nullable=False, index=True)
    password_hash = Column(String, nullable=False)
    phone = Column(String, nullable=False)
    state = Column(String, nullable=False)
    district = Column(String, nullable=False)
    taluk = Column(String, nullable=False)
    village = Column(String, nullable=False)
    pincode = Column(String, nullable=False)
    organization = Column(String, nullable=False)
    location_override = Column(String, nullable=False, default="")
    created_at = Column(String, nullable=False)
    farmer_profile = relationship("FarmerProfile", back_populates="user", uselist=False, cascade="all, delete-orphan")
    buyer_profile = relationship("BuyerProfile", back_populates="user", uselist=False, cascade="all, delete-orphan")


class FarmerProfile(Base):
    __tablename__ = "farmer_profiles"

    farmer_id = Column(String(40), primary_key=True)
    user_id = Column(Integer, ForeignKey("users.id", ondelete="CASCADE"), nullable=False, unique=True)
    address = Column(Text, nullable=False)
    profile_image = Column(Text, nullable=True)
    farm_size = Column(String(80), nullable=False, default="")
    crops_grown = Column(Text, nullable=False, default="[]")
    registered_at = Column(String, nullable=False)
    user = relationship("User", back_populates="farmer_profile")


class BuyerProfile(Base):
    __tablename__ = "buyer_profiles"

    buyer_id = Column(String(40), primary_key=True)
    user_id = Column(Integer, ForeignKey("users.id", ondelete="CASCADE"), nullable=False, unique=True)
    company_name = Column(String(150), nullable=False)
    address = Column(Text, nullable=False)
    profile_image = Column(Text, nullable=True)
    requirements = Column(Text, nullable=False, default="")
    required_crops = Column(Text, nullable=False, default="[]")
    required_quantity = Column(String(100), nullable=False, default="")
    registered_at = Column(String, nullable=False)
    user = relationship("User", back_populates="buyer_profile")


class ProduceListing(Base):
    __tablename__ = "produce_listings"

    id = Column(Integer, primary_key=True)
    owner_id = Column(Integer, ForeignKey("users.id", ondelete="CASCADE"), nullable=False, index=True)
    name = Column(String(100), nullable=False)
    category = Column(String(40), nullable=False, default="")
    variety = Column(String(100), nullable=False, default="")
    description = Column(Text, nullable=False)
    quantity = Column(Float, nullable=False)
    unit = Column(String(30), nullable=False)
    price_per_unit = Column(Float, nullable=False)
    quality = Column(String(100), nullable=False, default="")
    location = Column(String(300), nullable=False)
    harvest_date = Column(String(10), nullable=False, default="")
    available = Column(Boolean, nullable=False, default=True)
    created_at = Column(String, nullable=False)
    media = relationship("ProduceListingMedia", back_populates="listing", cascade="all, delete-orphan")


class ProduceListingMedia(Base):
    __tablename__ = "produce_listing_media"

    id = Column(Integer, primary_key=True)
    listing_id = Column(Integer, ForeignKey("produce_listings.id", ondelete="CASCADE"), nullable=False, index=True)
    file_name = Column(String(200), nullable=False)
    content_type = Column(String(80), nullable=False)
    data = Column(LargeBinary, nullable=False)
    listing = relationship("ProduceListing", back_populates="media")


class AuthSession(Base):
    __tablename__ = "sessions"

    token_hash = Column(String, primary_key=True)
    user_id = Column(Integer, ForeignKey("users.id", ondelete="CASCADE"), nullable=False)
    expires_at = Column(String, nullable=False)


class Conversation(Base):
    __tablename__ = "conversations"

    id = Column(Integer, primary_key=True)
    user_id = Column(Integer, ForeignKey("users.id", ondelete="CASCADE"), nullable=False, index=True)
    role = Column(String(10), nullable=False)
    created_at = Column(String, nullable=False)
    messages = relationship("ChatMessage", back_populates="conversation", cascade="all, delete-orphan", order_by="ChatMessage.id")


class ChatMessage(Base):
    __tablename__ = "chat_messages"

    id = Column(Integer, primary_key=True)
    conversation_id = Column(Integer, ForeignKey("conversations.id", ondelete="CASCADE"), nullable=False, index=True)
    sender = Column(String(10), nullable=False)
    content = Column(Text, nullable=False)
    created_at = Column(String, nullable=False)
    conversation = relationship("Conversation", back_populates="messages")


def _field(name: str, label: str, kind: str = "text", required: bool = False) -> dict[str, Any]:
    return {"name": name, "label": label, "type": kind, "required": required}


FARMER_AGENTS = [
    {
        "id": "crop-disease-detection",
        "name": "Crop Disease Detection Agent",
        "description": "Review crop symptoms and get cautious next steps. No image classifier is connected.",
        "fields": [_field("crop", "Crop", required=True), _field("symptoms", "Observed symptoms", "textarea", True)],
    },
    {
        "id": "smart-irrigation",
        "name": "Smart Irrigation Agent",
        "description": "Estimate weekly irrigation from crop, field area, and recent rainfall.",
        "fields": [
            _field("crop", "Crop", required=True), _field("area_acres", "Field area (acres)", "number", True),
            _field("rainfall_mm", "Recent/forecast rainfall (mm)", "number"),
            _field("soil_moisture", "Soil moisture (%)", "number"),
        ],
    },
    {
        "id": "soil-analysis",
        "name": "Soil Analysis Agent",
        "description": "Assess pH, NPK, organic matter, and moisture; save a report to SQLite.",
        "fields": [
            _field("ph", "Soil pH", "number", True), _field("nitrogen", "Nitrogen (mg/kg)", "number", True),
            _field("phosphorus", "Phosphorus (mg/kg)", "number", True), _field("potassium", "Potassium (mg/kg)", "number", True),
            _field("organic_matter", "Organic matter (%)", "number"), _field("moisture", "Soil moisture (%)", "number"),
            _field("crop", "Planned/current crop"),
        ],
    },
    {
        "id": "crop-recommendation",
        "name": "Crop Recommendation Agent",
        "description": "Suggest candidate crops from soil type and season; verify with local agronomy advice.",
        "fields": [_field("soil_type", "Soil type", required=True), _field("season", "Season", required=True), _field("location", "Location")],
    },
    {
        "id": "weather-prediction",
        "name": "Weather Prediction Agent",
        "description": "Turn weather observations you provide into basic farming alerts; no forecast provider is connected.",
        "fields": [
            _field("location", "Farm location"), _field("rainfall_mm", "Expected rainfall (mm)", "number"),
            _field("temperature_c", "Temperature (°C)", "number"),
        ],
    },
    {
        "id": "market-price-intelligence",
        "name": "Market Price Intelligence Agent",
        "description": "Query official Agmarknet prices when the server is configured; no fallback prices are generated.",
        "fields": [_field("crop", "Crop/commodity", required=True), _field("location", "Mandi/location")],
    },
    {
        "id": "government-scheme",
        "name": "Government Scheme Agent",
        "description": "Show common Indian agriculture schemes and where to verify current eligibility.",
        "fields": [_field("location", "State/location"), _field("question", "What support are you looking for?")],
    },
    {
        "id": "fertilizer-recommendation",
        "name": "Fertilizer Recommendation Agent",
        "description": "Prioritize nutrients from soil test results; does not prescribe a dose without a lab-based plan.",
        "fields": [
            _field("crop", "Crop", required=True), _field("ph", "Soil pH", "number", True),
            _field("nitrogen", "Nitrogen (mg/kg)", "number", True),
            _field("phosphorus", "Phosphorus (mg/kg)", "number", True),
            _field("potassium", "Potassium (mg/kg)", "number", True),
        ],
    },
    {
        "id": "harvest-prediction",
        "name": "Harvest Prediction Agent",
        "description": "Estimate a harvest window from planting date and user-provided crop duration.",
        "fields": [
            _field("crop", "Crop", required=True), _field("planting_date", "Planting date", "date", True),
            _field("growth_days", "Expected crop duration (days)", "number", True),
        ],
    },
    {
        "id": "farmer-ai-chatbot",
        "name": "Farmer AI Chatbot",
        "description": "General English and Kannada guidance using your profile crop and location as context; verify field decisions locally.",
        "fields": [
            _field("question", "Your farming question", "textarea", True),
            _field("language", "Language (en/kn/hi/te)"),
        ],
    },
]

BUYER_AGENTS = [
    {
        "id": "smart-crop-search",
        "name": "Smart Crop Search Agent",
        "description": "Find current produce listed by farmers in the SQLite marketplace.",
        "fields": [_field("crop", "Crop/commodity"), _field("quantity_kg", "Quantity needed (kg)", "number"), _field("location", "Delivery location")],
    },
    {
        "id": "crop-quality-analysis",
        "name": "Crop Quality Analysis Agent",
        "description": "Use your observations for a quality checklist; no image classifier is connected.",
        "fields": [_field("crop", "Crop", required=True), _field("observations", "Appearance/quality observations", "textarea", True)],
    },
    {
        "id": "price-comparison",
        "name": "Price Comparison Agent",
        "description": "Compare current farmer listings; compare like units and confirm terms with suppliers.",
        "fields": [_field("crop", "Crop/commodity", required=True), _field("quantity_kg", "Quantity needed (kg)", "number")],
    },
    {
        "id": "logistics",
        "name": "Logistics Agent",
        "description": "Estimate a sample road-delivery cost using a clearly stated planning rate.",
        "fields": [_field("distance_km", "Approx. one-way distance (km)", "number", True), _field("quantity_kg", "Shipment weight (kg)", "number", True)],
    },
    {
        "id": "supplier-recommendation",
        "name": "Smart Supplier Recommendation Agent",
        "description": "Find farmers with matching active SQLite produce listings; no independent supplier verification is implied.",
        "fields": [_field("crop", "Crop/commodity", required=True), _field("location", "Preferred location")],
    },
    {
        "id": "demand-prediction",
        "name": "Demand Prediction Agent",
        "description": "Give a seasonal planning heuristic, not a forecast trained on historical sales.",
        "fields": [_field("crop", "Crop/commodity", required=True), _field("horizon_days", "Planning horizon (days)", "number")],
    },
    {
        "id": "order-management",
        "name": "Order Management Agent",
        "description": "Explain a supplied order status; orders are not connected to a live order system.",
        "fields": [_field("order_id", "Order ID", required=True), _field("order_status", "Current status")],
    },
    {
        "id": "buyer-ai-chatbot",
        "name": "Buyer AI Chatbot",
        "description": "English and Kannada guidance using active farmer listings and official prices when available.",
        "fields": [
            _field("question", "Your buying question", "textarea", True),
            _field("language", "Language (en/kn/hi/te)"),
        ],
    },
]

AGENTS = {agent["id"]: agent for agent in FARMER_AGENTS + BUYER_AGENTS}

@contextmanager
def get_connection() -> Iterator[sqlite3.Connection]:
    DATABASE_PATH.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(DATABASE_PATH, timeout=10)
    connection.execute("PRAGMA foreign_keys = ON")
    connection.row_factory = sqlite3.Row
    try:
        yield connection
        connection.commit()
    except Exception:
        connection.rollback()
        raise
    finally:
        connection.close()


def initialize_database() -> None:
    with get_connection() as connection:
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS soil_analyses (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id INTEGER REFERENCES users(id),
                created_at TEXT NOT NULL,
                inputs_json TEXT NOT NULL,
                result_json TEXT NOT NULL
            )
            """
        )
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS agent_runs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id INTEGER REFERENCES users(id),
                agent_id TEXT NOT NULL,
                created_at TEXT NOT NULL,
                inputs_json TEXT NOT NULL,
                result_json TEXT NOT NULL
            )
            """
        )
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS users (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                role TEXT NOT NULL CHECK (role IN ('farmer', 'buyer')),
                name TEXT NOT NULL,
                email TEXT NOT NULL,
                password_hash TEXT NOT NULL,
                phone TEXT NOT NULL,
                state TEXT NOT NULL,
                district TEXT NOT NULL,
                taluk TEXT NOT NULL,
                village TEXT NOT NULL,
                pincode TEXT NOT NULL,
                organization TEXT NOT NULL,
                location_override TEXT NOT NULL DEFAULT '',
                created_at TEXT NOT NULL,
                UNIQUE (role, email)
            )
            """
        )
        user_columns = {row["name"] for row in connection.execute("PRAGMA table_info(users)")}
        if "location_override" not in user_columns:
            connection.execute(
                "ALTER TABLE users ADD COLUMN location_override TEXT NOT NULL DEFAULT ''"
            )
        for table in ("soil_analyses", "agent_runs"):
            columns = {row["name"] for row in connection.execute(f"PRAGMA table_info({table})")}
            if "user_id" not in columns:
                connection.execute(f"ALTER TABLE {table} ADD COLUMN user_id INTEGER REFERENCES users(id)")
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS sessions (
                token_hash TEXT PRIMARY KEY,
                user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
                expires_at TEXT NOT NULL
            )
            """
        )
        connection.execute(
            """
            CREATE TRIGGER IF NOT EXISTS unique_user_email_insert
            BEFORE INSERT ON users
            WHEN EXISTS (SELECT 1 FROM users WHERE lower(email) = lower(NEW.email))
            BEGIN
                SELECT RAISE(ABORT, 'email already registered');
            END
            """
        )
        connection.execute(
            """
            CREATE TRIGGER IF NOT EXISTS unique_user_email_update
            BEFORE UPDATE OF email ON users
            WHEN EXISTS (SELECT 1 FROM users WHERE lower(email) = lower(NEW.email) AND id != NEW.id)
            BEGIN
                SELECT RAISE(ABORT, 'email already registered');
            END
            """
        )

    Base.metadata.create_all(engine)
    with SessionLocal() as session:
        for user in session.scalars(select(User)).all():
            if user.role == "farmer" and user.farmer_profile is None:
                session.add(
                    FarmerProfile(
                        farmer_id="FAR-" + secrets.token_hex(8).upper(),
                        user_id=user.id,
                        address="",
                        farm_size="",
                        crops_grown="[]",
                        registered_at=user.created_at,
                    )
                )
            elif user.role == "buyer" and user.buyer_profile is None:
                session.add(
                    BuyerProfile(
                        buyer_id="BUY-" + secrets.token_hex(8).upper(),
                        user_id=user.id,
                        company_name=user.organization,
                        address="",
                        requirements="",
                        required_crops="[]",
                        required_quantity="",
                        registered_at=user.created_at,
                    )
                )
        session.commit()


app = FastAPI(title="Agro Tech API", version="1.0.0")
app.add_middleware(
    CORSMiddleware,
    allow_origin_regex=r"^https?://(localhost|127\.0\.0\.1)(:\d+)?$",
    allow_methods=["GET", "POST", "PUT", "DELETE", "OPTIONS"],
    allow_headers=["Authorization", "Content-Type"],
)


@app.on_event("startup")
def startup() -> None:
    initialize_database()


@app.get("/", include_in_schema=False)
def home() -> FileResponse:
    return FileResponse(ROOT_DIR / "index.html")


@app.get("/api/health")
def health() -> dict[str, str]:
    return {"status": "ok", "database": "sqlite"}


PASSWORD_ITERATIONS = 310_000
SESSION_DAYS = 30


def _password_hash(password: str) -> str:
    salt = secrets.token_bytes(16)
    derived = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, PASSWORD_ITERATIONS)
    return f"pbkdf2_sha256${PASSWORD_ITERATIONS}${salt.hex()}${derived.hex()}"


def _verify_password(password: str, stored_hash: str) -> bool:
    try:
        algorithm, iterations, salt_hex, expected = stored_hash.split("$", 3)
        if algorithm != "pbkdf2_sha256":
            return False
        derived = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), bytes.fromhex(salt_hex), int(iterations))
        return hmac.compare_digest(derived.hex(), expected)
    except (ValueError, TypeError):
        return False


def _value(row: sqlite3.Row | User, key: str) -> Any:
    return row[key] if isinstance(row, sqlite3.Row) else getattr(row, key)


def _public_user(row: sqlite3.Row | User) -> dict[str, Any]:
    location = ", ".join(part for part in (_value(row, "village"), _value(row, "taluk"), _value(row, "district"), _value(row, "state")) if part)
    return {
        "id": _value(row, "id"),
        "role": _value(row, "role"),
        "name": _value(row, "name"),
        "organization": _value(row, "organization"),
        "location": _value(row, "location_override") or location or "Location not provided",
        "created_at": _value(row, "created_at"),
    }


def _private_user(row: sqlite3.Row | User) -> dict[str, Any]:
    user = _public_user(row)
    user.update(
        {
            "email": _value(row, "email"),
            "phone": _value(row, "phone"),
            "state": _value(row, "state"),
            "district": _value(row, "district"),
            "taluk": _value(row, "taluk"),
            "village": _value(row, "village"),
            "pincode": _value(row, "pincode"),
            "location": _value(row, "location_override") or ", ".join(part for part in (_value(row, "village"), _value(row, "taluk"), _value(row, "district"), _value(row, "state")) if part),
        }
    )
    if isinstance(row, User):
        if row.role == "farmer" and row.farmer_profile:
            profile = row.farmer_profile
            user.update(
                {
                    "farmer_id": profile.farmer_id,
                    "address": profile.address,
                    "profile_image": profile.profile_image,
                    "farm_size": profile.farm_size,
                    "crops_grown": json.loads(profile.crops_grown),
                    "registered_at": profile.registered_at,
                }
            )
        elif row.role == "buyer" and row.buyer_profile:
            profile = row.buyer_profile
            user.update(
                {
                    "buyer_id": profile.buyer_id,
                    "company_name": profile.company_name,
                    "address": profile.address,
                    "profile_image": profile.profile_image,
                    "requirements": profile.requirements,
                    "required_crops": json.loads(profile.required_crops),
                    "required_quantity": profile.required_quantity,
                    "registered_at": profile.registered_at,
                }
            )
    return user


def _new_session(connection: sqlite3.Connection, user_id: int) -> str:
    token = secrets.token_urlsafe(32)
    token_hash = hashlib.sha256(token.encode("utf-8")).hexdigest()
    expires_at = (datetime.now(timezone.utc) + timedelta(days=SESSION_DAYS)).isoformat()
    connection.execute(
        "INSERT INTO sessions (token_hash, user_id, expires_at) VALUES (?, ?, ?)",
        (token_hash, user_id, expires_at),
    )
    return token


def _authenticated_user(authorization: str | None) -> sqlite3.Row:
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="Please sign in to continue.")
    token = authorization[7:].strip()
    if not token:
        raise HTTPException(status_code=401, detail="Please sign in to continue.")
    token_hash = hashlib.sha256(token.encode("utf-8")).hexdigest()
    now = datetime.now(timezone.utc).isoformat()
    with get_connection() as connection:
        row = connection.execute(
            """
            SELECT users.* FROM sessions
            JOIN users ON users.id = sessions.user_id
            WHERE sessions.token_hash = ? AND sessions.expires_at > ?
            """,
            (token_hash, now),
        ).fetchone()
    if not row:
        raise HTTPException(status_code=401, detail="Your session expired. Please sign in again.")
    return row


class RegisterRequest(BaseModel):
    role: str = Field(pattern="^(farmer|buyer)$")
    name: str = Field(min_length=2, max_length=100)
    email: str = Field(min_length=5, max_length=254)
    password: str = Field(min_length=8, max_length=256)
    phone: str = Field(min_length=5, max_length=30)
    state: str = Field(min_length=1, max_length=100)
    district: str = Field(min_length=1, max_length=100)
    taluk: str = Field(min_length=1, max_length=100)
    village: str = Field(min_length=1, max_length=100)
    pincode: str = Field(pattern=r"^[0-9]{6}$")
    organization: str = Field(min_length=2, max_length=150)


class RegistrationBase(BaseModel):
    name: str = Field(min_length=2, max_length=100)
    email: str = Field(min_length=5, max_length=254)
    password: str = Field(min_length=8, max_length=256)
    phone: str = Field(min_length=5, max_length=30)
    address: str = Field(min_length=1, max_length=500)
    state: str = Field(min_length=1, max_length=100)
    district: str = Field(min_length=1, max_length=100)
    taluk: str = Field(default="", max_length=100)
    village: str = Field(min_length=1, max_length=100)
    pincode: str = Field(default="", pattern=r"^$|^[0-9]{6}$")
    profile_image: str | None = Field(default=None, max_length=2_800_000)


class FarmerRegistrationRequest(RegistrationBase):
    farm_name: str = Field(min_length=2, max_length=150)
    farm_size: str = Field(min_length=1, max_length=80)
    crops_grown: list[str] = Field(min_length=1, max_length=50)


class BuyerRegistrationRequest(RegistrationBase):
    company_name: str = Field(min_length=2, max_length=150)
    requirements: str = Field(default="", max_length=2000)
    required_crops: list[str] = Field(min_length=1, max_length=50)
    required_quantity: str = Field(min_length=1, max_length=100)


class LoginRequest(BaseModel):
    role: str = Field(pattern="^(farmer|buyer)$")
    email: str = Field(min_length=5, max_length=254)
    password: str = Field(min_length=1, max_length=256)


class ProfileUpdateRequest(BaseModel):
    name: str = Field(min_length=2, max_length=100)
    email: str = Field(min_length=5, max_length=254)
    organization: str = Field(min_length=2, max_length=150)
    location: str = Field(min_length=2, max_length=300)
    phone: str | None = Field(default=None, min_length=5, max_length=30)
    address: str | None = Field(default=None, max_length=500)
    state: str | None = Field(default=None, max_length=100)
    district: str | None = Field(default=None, max_length=100)
    taluk: str | None = Field(default=None, max_length=100)
    village: str | None = Field(default=None, max_length=100)
    pincode: str | None = Field(default=None, pattern=r"^$|^[0-9]{6}$")
    farm_size: str | None = Field(default=None, max_length=80)
    crops_grown: list[str] | None = Field(default=None, max_length=50)
    requirements: str | None = Field(default=None, max_length=2000)
    required_crops: list[str] | None = Field(default=None, max_length=50)
    required_quantity: str | None = Field(default=None, max_length=100)
    profile_image: str | None = Field(default=None, max_length=2_800_000)


class DirectoryUpdateRequest(BaseModel):
    name: str | None = Field(default=None, min_length=2, max_length=100)
    email: str | None = Field(default=None, min_length=5, max_length=254)
    phone: str | None = Field(default=None, min_length=5, max_length=30)
    address: str | None = Field(default=None, min_length=1, max_length=500)
    state: str | None = Field(default=None, min_length=1, max_length=100)
    district: str | None = Field(default=None, min_length=1, max_length=100)
    taluk: str | None = Field(default=None, max_length=100)
    village: str | None = Field(default=None, min_length=1, max_length=100)
    pincode: str | None = Field(default=None, pattern=r"^$|^[0-9]{6}$")
    profile_image: str | None = Field(default=None, max_length=2_800_000)


class FarmerUpdateRequest(DirectoryUpdateRequest):
    farm_name: str | None = Field(default=None, min_length=2, max_length=150)
    farm_size: str | None = Field(default=None, min_length=1, max_length=80)
    crops_grown: list[str] | None = Field(default=None, min_length=1, max_length=50)


class BuyerUpdateRequest(DirectoryUpdateRequest):
    company_name: str | None = Field(default=None, min_length=2, max_length=150)
    requirements: str | None = Field(default=None, max_length=2000)
    required_crops: list[str] | None = Field(default=None, min_length=1, max_length=50)
    required_quantity: str | None = Field(default=None, min_length=1, max_length=100)


class ListingMediaRequest(BaseModel):
    file_name: str = Field(min_length=1, max_length=200)
    content_type: str = Field(min_length=1, max_length=80)
    data_url: str = Field(min_length=1, max_length=11_200_000)


class ListingCreateRequest(BaseModel):
    name: str = Field(min_length=2, max_length=100)
    category: str = Field(default="", max_length=40)
    variety: str = Field(default="", max_length=100)
    description: str = Field(min_length=1, max_length=2000)
    quantity: float = Field(gt=0, le=1_000_000_000)
    unit: str = Field(min_length=1, max_length=30)
    price_per_unit: float = Field(ge=0, le=1_000_000_000)
    quality: str = Field(default="", max_length=100)
    location: str = Field(min_length=1, max_length=300)
    harvest_date: str = Field(default="", max_length=10)
    available: bool = True
    media: list[ListingMediaRequest] = Field(min_length=2, max_length=4)


class ListingUpdateRequest(BaseModel):
    name: str | None = Field(default=None, min_length=2, max_length=100)
    category: str | None = Field(default=None, max_length=40)
    variety: str | None = Field(default=None, max_length=100)
    description: str | None = Field(default=None, min_length=1, max_length=2000)
    quantity: float | None = Field(default=None, gt=0, le=1_000_000_000)
    unit: str | None = Field(default=None, min_length=1, max_length=30)
    price_per_unit: float | None = Field(default=None, ge=0, le=1_000_000_000)
    quality: str | None = Field(default=None, max_length=100)
    location: str | None = Field(default=None, min_length=1, max_length=300)
    harvest_date: str | None = Field(default=None, max_length=10)
    available: bool | None = None


class ListingMediaUpdateRequest(BaseModel):
    media: list[ListingMediaRequest] = Field(min_length=2, max_length=4)


def _validated_email(email: str) -> str:
    normalized = email.strip().lower()
    if not re.fullmatch(r"[^@\s]+@[^@\s]+\.[^@\s]+", normalized):
        raise HTTPException(status_code=422, detail="Enter a valid email address.")
    return normalized


def _validated_profile_image(image: str | None) -> str | None:
    if image is not None and not re.fullmatch(r"data:image/(?:png|jpeg|webp);base64,[A-Za-z0-9+/]+={0,2}", image):
        raise HTTPException(status_code=422, detail="Profile image must be a PNG, JPEG, or WebP data URL.")
    return image


def _register_user(role: str, values: dict[str, Any], require_crops: bool = True) -> dict[str, Any]:
    email = _validated_email(values["email"])
    crop_field = "crops_grown" if role == "farmer" else "required_crops"
    if require_crops and not any(isinstance(crop, str) and crop.strip() for crop in values[crop_field]):
        raise HTTPException(status_code=422, detail="At least one crop is required.")
    now = datetime.now(timezone.utc).isoformat()
    token = secrets.token_urlsafe(32)
    profile_image = _validated_profile_image(values.get("profile_image")) or None

    with SessionLocal() as session:
        if session.scalar(select(User.id).where(func.lower(User.email) == email)):
            raise HTTPException(status_code=409, detail="An account with this email is already registered.")
        try:
            is_farmer = role == "farmer"
            organization = values["farm_name"] if is_farmer else values["company_name"]
            user = User(
                role=role,
                name=values["name"].strip(),
                email=email,
                password_hash=_password_hash(values["password"]),
                phone=values["phone"].strip(),
                state=values["state"].strip(),
                district=values["district"].strip(),
                taluk=values.get("taluk", "").strip(),
                village=values["village"].strip(),
                pincode=values.get("pincode", "").strip(),
                organization=organization.strip(),
                location_override="",
                created_at=now,
            )
            session.add(user)
            session.flush()
            if is_farmer:
                session.add(
                    FarmerProfile(
                        farmer_id="FAR-" + secrets.token_hex(8).upper(),
                        user_id=user.id,
                        address=values["address"].strip(),
                        profile_image=profile_image,
                        farm_size=values["farm_size"].strip(),
                        crops_grown=json.dumps([crop.strip() for crop in values["crops_grown"] if crop.strip()], ensure_ascii=False),
                        registered_at=now,
                    )
                )
            else:
                session.add(
                    BuyerProfile(
                        buyer_id="BUY-" + secrets.token_hex(8).upper(),
                        user_id=user.id,
                        company_name=organization.strip(),
                        address=values["address"].strip(),
                        profile_image=profile_image,
                        requirements=values.get("requirements", "").strip(),
                        required_crops=json.dumps([crop.strip() for crop in values["required_crops"] if crop.strip()], ensure_ascii=False),
                        required_quantity=values["required_quantity"].strip(),
                        registered_at=now,
                    )
                )
            session.add(
                AuthSession(
                    token_hash=hashlib.sha256(token.encode("utf-8")).hexdigest(),
                    user_id=user.id,
                    expires_at=(datetime.now(timezone.utc) + timedelta(days=SESSION_DAYS)).isoformat(),
                )
            )
            session.commit()
            return {"access_token": token, "user": _private_user(user)}
        except IntegrityError:
            session.rollback()
            raise HTTPException(status_code=409, detail="An account with this email is already registered.")


@app.post("/api/auth/register")
def register(request: RegisterRequest) -> dict[str, Any]:
    values = request.model_dump()
    role = values.pop("role")
    values["address"] = ", ".join(part for part in (values["village"], values["district"], values["state"]) if part)
    values["profile_image"] = None
    if role == "farmer":
        values["farm_name"] = values.pop("organization")
        values["farm_size"] = ""
        values["crops_grown"] = []
    else:
        values["company_name"] = values.pop("organization")
        values["requirements"] = ""
        values["required_crops"] = []
        values["required_quantity"] = ""
    return _register_user(role, values, require_crops=False)


@app.post("/api/register/farmer")
def register_farmer(request: FarmerRegistrationRequest) -> dict[str, Any]:
    return _register_user("farmer", request.model_dump())


@app.post("/api/register/buyer")
def register_buyer(request: BuyerRegistrationRequest) -> dict[str, Any]:
    return _register_user("buyer", request.model_dump())


@app.post("/api/auth/login")
def login(request: LoginRequest) -> dict[str, Any]:
    email = request.email.strip().lower()
    with get_connection() as connection:
        row = connection.execute(
            "SELECT * FROM users WHERE role = ? AND email = ?",
            (request.role, email),
        ).fetchone()
        if not row or not _verify_password(request.password, row["password_hash"]):
            raise HTTPException(status_code=401, detail="Email or password is incorrect.")
        token = _new_session(connection, row["id"])
    with SessionLocal() as session:
        user = session.get(User, row["id"])
        return {"access_token": token, "user": _private_user(user)}


@app.get("/api/auth/me")
def auth_me(authorization: str | None = Header(default=None)) -> dict[str, Any]:
    current = _authenticated_user(authorization)
    with SessionLocal() as session:
        user = session.get(User, current["id"])
        if not user:
            raise HTTPException(status_code=404, detail="Account not found.")
        return {"user": _private_user(user)}


@app.get("/api/profile")
def get_profile(authorization: str | None = Header(default=None)) -> dict[str, Any]:
    return auth_me(authorization)


@app.put("/api/auth/profile")
def update_profile(
    request: ProfileUpdateRequest,
    authorization: str | None = Header(default=None),
) -> dict[str, Any]:
    current = _authenticated_user(authorization)
    email = _validated_email(request.email)
    updates = request.model_dump(exclude_unset=True)
    profile_image = _validated_profile_image(request.profile_image) if "profile_image" in updates else None
    with SessionLocal() as session:
        updated = session.get(User, current["id"])
        if not updated:
            raise HTTPException(status_code=404, detail="Account not found.")
        if session.scalar(select(User.id).where(func.lower(User.email) == email, User.id != updated.id)):
            raise HTTPException(status_code=409, detail="An account with this email is already registered.")
        updated.name = request.name.strip()
        updated.email = email
        updated.organization = request.organization.strip()
        updated.location_override = request.location.strip()
        for field in ("phone", "state", "district", "taluk", "village", "pincode"):
            if field in updates:
                setattr(updated, field, (updates[field] or "").strip())
        if updated.role == "farmer":
            profile = updated.farmer_profile
            if profile is None:
                raise HTTPException(status_code=404, detail="Account profile not found.")
            if "address" in updates:
                profile.address = (updates["address"] or "").strip()
            if "farm_size" in updates:
                profile.farm_size = (updates["farm_size"] or "").strip()
            if "crops_grown" in updates:
                crops = [crop.strip() for crop in (updates["crops_grown"] or []) if crop.strip()]
                profile.crops_grown = json.dumps(crops, ensure_ascii=False)
            if "profile_image" in updates:
                profile.profile_image = profile_image
        else:
            profile = updated.buyer_profile
            if profile is None:
                raise HTTPException(status_code=404, detail="Account profile not found.")
            profile.company_name = updated.organization
            if "address" in updates:
                profile.address = (updates["address"] or "").strip()
            if "requirements" in updates:
                profile.requirements = (updates["requirements"] or "").strip()
            if "required_crops" in updates:
                crops = [crop.strip() for crop in (updates["required_crops"] or []) if crop.strip()]
                profile.required_crops = json.dumps(crops, ensure_ascii=False)
            if "required_quantity" in updates:
                profile.required_quantity = (updates["required_quantity"] or "").strip()
            if "profile_image" in updates:
                profile.profile_image = profile_image
        try:
            session.commit()
        except IntegrityError:
            session.rollback()
            raise HTTPException(status_code=409, detail="An account with this email is already registered.")
        return {"user": _private_user(updated)}


@app.post("/api/auth/logout")
def logout(authorization: str | None = Header(default=None)) -> dict[str, bool]:
    if authorization and authorization.startswith("Bearer "):
        token_hash = hashlib.sha256(authorization[7:].strip().encode("utf-8")).hexdigest()
        with get_connection() as connection:
            connection.execute("DELETE FROM sessions WHERE token_hash = ?", (token_hash,))
    return {"ok": True}


@app.get("/api/profiles/{role}")
def list_profiles(role: str, authorization: str | None = Header(default=None)) -> dict[str, list[dict[str, Any]]]:
    user = _authenticated_user(authorization)
    if role not in ("farmer", "buyer"):
        raise HTTPException(status_code=404, detail="Unknown profile directory.")
    if user["role"] == role:
        raise HTTPException(status_code=403, detail="This directory is available in the opposite role portal.")
    with SessionLocal() as session:
        rows = session.execute(
            _directory_query(role).where(User.role == role).order_by(func.lower(User.name))
        ).all()
        profiles = [_directory_record(role, profile_user, role_profile) for profile_user, role_profile in rows]
    return {"profiles": profiles}


def _directory_record(role: str, user: User, profile: FarmerProfile | BuyerProfile) -> dict[str, Any]:
    record = {
        "id": profile.farmer_id if role == "farmer" else profile.buyer_id,
        "user_id": user.id,
        "role": role,
        "name": user.name,
        "organization": user.organization,
        "email": user.email,
        "phone": user.phone,
        "profile_image": profile.profile_image,
        "address": profile.address,
        "village": user.village,
        "taluk": user.taluk,
        "district": user.district,
        "state": user.state,
        "pincode": user.pincode,
        "registered_at": profile.registered_at,
    }
    if role == "farmer" and isinstance(profile, FarmerProfile):
        record.update(
            {
                "farmer_id": profile.farmer_id,
                "farm_name": user.organization,
                "farm_size": profile.farm_size,
                "crops_grown": json.loads(profile.crops_grown),
            }
        )
    elif role == "buyer" and isinstance(profile, BuyerProfile):
        record.update(
            {
                "buyer_id": profile.buyer_id,
                "company_name": profile.company_name,
                "requirements": profile.requirements,
                "required_crops": json.loads(profile.required_crops),
                "required_quantity": profile.required_quantity,
            }
        )
    return record


def _directory_query(role: str):
    profile_model = FarmerProfile if role == "farmer" else BuyerProfile
    return select(User, profile_model).join(profile_model, profile_model.user_id == User.id)


def _assert_directory_access(user: sqlite3.Row, target_role: str, owner_id: int | None = None) -> None:
    if user["role"] != target_role and user["role"] != ("buyer" if target_role == "farmer" else "farmer"):
        raise HTTPException(status_code=403, detail="This directory is not available to your account.")
    if owner_id is None and user["role"] == target_role:
        raise HTTPException(status_code=403, detail="This directory is available in the opposite role portal.")
    if owner_id is not None and user["role"] == target_role and user["id"] != owner_id:
        raise HTTPException(status_code=403, detail="You may only view your own profile.")


def _list_directory(
    role: str,
    authorization: str | None,
    search: str | None,
    district: str | None,
    village: str | None,
    crop: str | None,
) -> dict[str, list[dict[str, Any]]]:
    current = _authenticated_user(authorization)
    _assert_directory_access(current, role)
    statement = _directory_query(role).where(User.role == role)
    if search and search.strip():
        statement = statement.where(func.lower(User.name).contains(search.strip().lower(), autoescape=True))
    if district and district.strip():
        statement = statement.where(func.lower(User.district) == district.strip().lower())
    if village and village.strip():
        statement = statement.where(func.lower(User.village) == village.strip().lower())
    with SessionLocal() as session:
        rows = session.execute(statement.order_by(func.lower(User.name))).all()
        records = [_directory_record(role, profile_user, profile) for profile_user, profile in rows]
    if crop and crop.strip():
        wanted = crop.strip().casefold()
        crop_key = "crops_grown" if role == "farmer" else "required_crops"
        records = [record for record in records if any(item.casefold() == wanted for item in record[crop_key])]
    key = "farmers" if role == "farmer" else "buyers"
    return {key: records}


@app.get("/api/farmers")
def list_farmers(
    search: str | None = None,
    district: str | None = None,
    village: str | None = None,
    crop: str | None = None,
    authorization: str | None = Header(default=None),
) -> dict[str, list[dict[str, Any]]]:
    return _list_directory("farmer", authorization, search, district, village, crop)


@app.get("/api/buyers")
def list_buyers(
    search: str | None = None,
    district: str | None = None,
    village: str | None = None,
    crop: str | None = None,
    authorization: str | None = Header(default=None),
) -> dict[str, list[dict[str, Any]]]:
    return _list_directory("buyer", authorization, search, district, village, crop)


def _get_directory_profile(role: str, profile_id: str, authorization: str | None) -> dict[str, Any]:
    current = _authenticated_user(authorization)
    profile_model = FarmerProfile if role == "farmer" else BuyerProfile
    id_column = profile_model.farmer_id if role == "farmer" else profile_model.buyer_id
    with SessionLocal() as session:
        match = session.execute(_directory_query(role).where(id_column == profile_id, User.role == role)).first()
        if not match:
            raise HTTPException(status_code=404, detail="Profile not found.")
        profile_user, profile = match
        _assert_directory_access(current, role, profile_user.id)
        return {role: _directory_record(role, profile_user, profile)}


@app.get("/api/farmers/{farmer_id}")
def get_farmer(farmer_id: str, authorization: str | None = Header(default=None)) -> dict[str, Any]:
    return _get_directory_profile("farmer", farmer_id, authorization)


@app.get("/api/buyers/{buyer_id}")
def get_buyer(buyer_id: str, authorization: str | None = Header(default=None)) -> dict[str, Any]:
    return _get_directory_profile("buyer", buyer_id, authorization)


def _update_directory_profile(
    role: str,
    profile_id: str,
    request: DirectoryUpdateRequest,
    authorization: str | None,
) -> dict[str, Any]:
    current = _authenticated_user(authorization)
    if current["role"] != role:
        raise HTTPException(status_code=403, detail="Only the account owner can update this profile.")
    profile_model = FarmerProfile if role == "farmer" else BuyerProfile
    id_column = profile_model.farmer_id if role == "farmer" else profile_model.buyer_id
    updates = {key: value for key, value in request.model_dump(exclude_unset=True).items() if value is not None}
    if not updates:
        raise HTTPException(status_code=422, detail="Provide at least one profile field to update.")
    if "email" in updates:
        updates["email"] = _validated_email(updates["email"])
    if "profile_image" in updates:
        updates["profile_image"] = _validated_profile_image(updates["profile_image"])
    for key, value in list(updates.items()):
        if isinstance(value, str):
            updates[key] = value.strip()
    with SessionLocal() as session:
        match = session.execute(_directory_query(role).where(id_column == profile_id, User.role == role)).first()
        if not match:
            raise HTTPException(status_code=404, detail="Profile not found.")
        user, profile = match
        if user.id != current["id"]:
            raise HTTPException(status_code=403, detail="Only the account owner can update this profile.")
        if "email" in updates and session.scalar(
            select(User.id).where(func.lower(User.email) == updates["email"], User.id != user.id)
        ):
            raise HTTPException(status_code=409, detail="An account with this email is already registered.")
        try:
            for key in ("name", "email", "phone", "state", "district", "taluk", "village", "pincode"):
                if key in updates:
                    setattr(user, key, updates[key])
            if role == "farmer":
                if "farm_name" in updates:
                    user.organization = updates["farm_name"]
                for key in ("address", "profile_image", "farm_size"):
                    if key in updates:
                        setattr(profile, key, updates[key])
                if "crops_grown" in updates:
                    profile.crops_grown = json.dumps(updates["crops_grown"], ensure_ascii=False)
            else:
                if "company_name" in updates:
                    profile.company_name = updates["company_name"]
                    user.organization = updates["company_name"]
                for key in ("address", "profile_image", "requirements", "required_quantity"):
                    if key in updates:
                        setattr(profile, key, updates[key])
                if "required_crops" in updates:
                    profile.required_crops = json.dumps(updates["required_crops"], ensure_ascii=False)
            session.commit()
            return {role: _directory_record(role, user, profile)}
        except IntegrityError:
            session.rollback()
            raise HTTPException(status_code=409, detail="An account with this email is already registered.")


@app.put("/api/farmers/{farmer_id}")
def update_farmer(
    farmer_id: str,
    request: FarmerUpdateRequest,
    authorization: str | None = Header(default=None),
) -> dict[str, Any]:
    return _update_directory_profile("farmer", farmer_id, request, authorization)


@app.put("/api/buyers/{buyer_id}")
def update_buyer(
    buyer_id: str,
    request: BuyerUpdateRequest,
    authorization: str | None = Header(default=None),
) -> dict[str, Any]:
    return _update_directory_profile("buyer", buyer_id, request, authorization)


def _decode_listing_media(media: list[ListingMediaRequest]) -> list[tuple[str, str, bytes]]:
    photos = [item for item in media if item.content_type in ("image/png", "image/jpeg", "image/webp")]
    videos = [item for item in media if item.content_type in ("video/mp4", "video/webm")]
    if len(photos) < 2 or len(photos) > 3 or len(videos) > 1 or len(photos) + len(videos) != len(media):
        raise HTTPException(status_code=422, detail="Add 2–3 PNG, JPEG, or WebP photos and at most one MP4 or WebM video.")
    decoded: list[tuple[str, str, bytes]] = []
    total_size = 0
    for item in media:
        prefix = f"data:{item.content_type};base64,"
        if not item.data_url.startswith(prefix):
            raise HTTPException(status_code=422, detail="A listing media item has an invalid data URL.")
        try:
            data = base64.b64decode(item.data_url[len(prefix):], validate=True)
        except (ValueError, base64.binascii.Error):
            raise HTTPException(status_code=422, detail="A listing media item is not valid base64 data.")
        is_photo = item.content_type.startswith("image/")
        max_size = 3 * 1024 * 1024 if is_photo else 8 * 1024 * 1024
        valid_signature = (
            (item.content_type == "image/png" and data.startswith(b"\x89PNG\r\n\x1a\n"))
            or (item.content_type == "image/jpeg" and data.startswith(b"\xff\xd8\xff"))
            or (item.content_type == "image/webp" and len(data) >= 12 and data[8:12] == b"WEBP")
            or (item.content_type == "video/mp4" and len(data) >= 12 and data[4:8] == b"ftyp")
            or (item.content_type == "video/webm" and data.startswith(b"\x1a\x45\xdf\xa3"))
        )
        if not data or len(data) > max_size or not valid_signature:
            raise HTTPException(status_code=422, detail="A listing media file is empty, too large, or does not match its format.")
        total_size += len(data)
        decoded.append((item.file_name.strip(), item.content_type, data))
    if total_size > 16 * 1024 * 1024:
        raise HTTPException(status_code=413, detail="Combined listing media must be 16 MB or smaller.")
    return decoded


def _listing_record(
    listing: ProduceListing,
    owner: User,
    include_media: bool = False,
) -> dict[str, Any]:
    result: dict[str, Any] = {
        "id": listing.id,
        "owner_id": owner.id,
        "farmer_id": owner.farmer_profile.farmer_id if owner.farmer_profile else None,
        "farmer_name": owner.name,
        "farm_name": owner.organization,
        "name": listing.name,
        "category": listing.category,
        "variety": listing.variety,
        "description": listing.description,
        "quantity": listing.quantity,
        "unit": listing.unit,
        "price_per_unit": listing.price_per_unit,
        "quality": listing.quality,
        "location": listing.location,
        "harvest_date": listing.harvest_date,
        "available": listing.available,
        "created_at": listing.created_at,
        "photo_count": sum(1 for item in listing.media if item.content_type.startswith("image/")),
        "video_count": sum(1 for item in listing.media if item.content_type.startswith("video/")),
    }
    if include_media:
        result["media"] = [
            {
                "id": item.id,
                "file_name": item.file_name,
                "content_type": item.content_type,
                "data_url": f"data:{item.content_type};base64,{base64.b64encode(item.data).decode('ascii')}",
            }
            for item in sorted(listing.media, key=lambda value: value.id)
        ]
    return result


def _validate_harvest_date(value: str) -> str:
    if not value:
        return ""
    try:
        return date.fromisoformat(value).isoformat()
    except ValueError:
        raise HTTPException(status_code=422, detail="Harvest date must use YYYY-MM-DD format.")


@app.get("/api/listings")
def list_produce_listings(
    search: str | None = None,
    mine: bool = False,
    owner_id: int | None = None,
    limit: int = 50,
    offset: int = 0,
    authorization: str | None = Header(default=None),
) -> dict[str, Any]:
    current = _authenticated_user(authorization)
    if current["role"] not in ("farmer", "buyer"):
        raise HTTPException(status_code=403, detail="This marketplace is only available to farmers and buyers.")
    if limit < 1 or limit > 100 or offset < 0:
        raise HTTPException(status_code=422, detail="Use a limit from 1 to 100 and a non-negative offset.")
    statement = (
        select(ProduceListing, User)
        .join(User, User.id == ProduceListing.owner_id)
        .options(selectinload(ProduceListing.media), joinedload(User.farmer_profile))
        .where(ProduceListing.available.is_(True))
    )
    if mine:
        statement = statement.where(ProduceListing.owner_id == current["id"])
    if owner_id is not None:
        if owner_id < 1:
            raise HTTPException(status_code=422, detail="Owner ID must be positive.")
        statement = statement.where(ProduceListing.owner_id == owner_id)
    if search and search.strip():
        term = search.strip().lower()
        statement = statement.where(
            func.lower(ProduceListing.name).contains(term, autoescape=True)
            | func.lower(ProduceListing.variety).contains(term, autoescape=True)
        )
    with SessionLocal() as session:
        rows = session.execute(
            statement.order_by(ProduceListing.created_at.desc(), ProduceListing.id.desc()).offset(offset).limit(limit)
        ).all()
        return {"listings": [_listing_record(listing, owner) for listing, owner in rows], "limit": limit, "offset": offset}


@app.post("/api/listings", status_code=201)
def create_produce_listing(
    request: ListingCreateRequest,
    authorization: str | None = Header(default=None),
) -> dict[str, Any]:
    current = _authenticated_user(authorization)
    if current["role"] != "farmer":
        raise HTTPException(status_code=403, detail="Only farmer accounts can create produce listings.")
    media_files = _decode_listing_media(request.media)
    harvest_date = _validate_harvest_date(request.harvest_date)
    now = datetime.now(timezone.utc).isoformat()
    with SessionLocal() as session:
        owner = session.get(User, current["id"])
        if owner is None or owner.farmer_profile is None:
            raise HTTPException(status_code=404, detail="Farmer account profile not found.")
        listing = ProduceListing(
            owner_id=owner.id,
            name=request.name.strip(),
            category=request.category.strip(),
            variety=request.variety.strip(),
            description=request.description.strip(),
            quantity=request.quantity,
            unit=request.unit.strip(),
            price_per_unit=request.price_per_unit,
            quality=request.quality.strip(),
            location=request.location.strip(),
            harvest_date=harvest_date,
            available=request.available,
            created_at=now,
        )
        listing.media = [
            ProduceListingMedia(file_name=name, content_type=content_type, data=data)
            for name, content_type, data in media_files
        ]
        session.add(listing)
        session.commit()
        session.refresh(listing)
        return {"listing": _listing_record(listing, owner)}


@app.get("/api/listings/{listing_id}")
def get_produce_listing(
    listing_id: int,
    authorization: str | None = Header(default=None),
) -> dict[str, Any]:
    _authenticated_user(authorization)
    with SessionLocal() as session:
        match = session.execute(
            select(ProduceListing, User)
            .join(User, User.id == ProduceListing.owner_id)
            .options(selectinload(ProduceListing.media), joinedload(User.farmer_profile))
            .where(ProduceListing.id == listing_id)
        ).first()
        if match is None:
            raise HTTPException(status_code=404, detail="Produce listing not found.")
        listing, owner = match
        return {"listing": _listing_record(listing, owner, include_media=True)}


@app.put("/api/listings/{listing_id}")
def update_produce_listing(
    listing_id: int,
    request: ListingUpdateRequest,
    authorization: str | None = Header(default=None),
) -> dict[str, Any]:
    current = _authenticated_user(authorization)
    if current["role"] != "farmer":
        raise HTTPException(status_code=403, detail="Only the farmer who owns this listing can update it.")
    updates = request.model_dump(exclude_unset=True)
    if not updates:
        raise HTTPException(status_code=422, detail="Provide at least one listing field to update.")
    with SessionLocal() as session:
        listing = session.get(ProduceListing, listing_id)
        if listing is None:
            raise HTTPException(status_code=404, detail="Produce listing not found.")
        if listing.owner_id != current["id"]:
            raise HTTPException(status_code=403, detail="Only the farmer who owns this listing can update it.")
        owner = session.get(User, listing.owner_id)
        for field, value in updates.items():
            if field == "harvest_date":
                value = _validate_harvest_date(value or "")
            elif isinstance(value, str):
                value = value.strip()
            setattr(listing, field, value)
        session.commit()
        return {"listing": _listing_record(listing, owner, include_media=True)}


@app.delete("/api/listings/{listing_id}")
def delete_produce_listing(
    listing_id: int,
    authorization: str | None = Header(default=None),
) -> dict[str, bool]:
    current = _authenticated_user(authorization)
    if current["role"] != "farmer":
        raise HTTPException(status_code=403, detail="Only the farmer who owns this listing can delete it.")
    with SessionLocal() as session:
        listing = session.get(ProduceListing, listing_id)
        if listing is None:
            raise HTTPException(status_code=404, detail="Produce listing not found.")
        if listing.owner_id != current["id"]:
            raise HTTPException(status_code=403, detail="Only the farmer who owns this listing can delete it.")
        session.delete(listing)
        session.commit()
    return {"deleted": True}


MARKET_RESOURCE_ID = "9ef84268-d588-465a-a308-a864a43d0070"
MARKET_API_URL = f"https://api.data.gov.in/resource/{MARKET_RESOURCE_ID}"
MARKET_CACHE_SECONDS = 300
_market_cache: dict[tuple[str, ...], tuple[float, dict[str, Any]]] = {}
_market_cache_lock = Lock()


def _market_number(value: Any) -> float | None:
    if value is None:
        return None
    try:
        result = float(str(value).replace(",", "").strip())
    except (TypeError, ValueError):
        return None
    return result if result >= 0 and result < float("inf") else None


def _market_date(value: Any) -> str:
    text = str(value or "").strip()
    for pattern in ("%d/%m/%Y", "%Y-%m-%d", "%d-%m-%Y"):
        try:
            return datetime.strptime(text, pattern).date().isoformat()
        except ValueError:
            pass
    return text


@app.get("/api/market/prices")
def get_market_prices(
    state: str | None = None,
    district: str | None = None,
    market: str | None = None,
    crop: str | None = None,
) -> dict[str, Any]:
    filters = tuple((value or "").strip() for value in (state, district, market, crop))
    if any(len(value) > 100 for value in filters):
        raise HTTPException(status_code=422, detail="Market filters must be 100 characters or fewer.")
    api_key = os.environ.get("AGMARKNET_API_KEY", "").strip()
    if not api_key:
        raise HTTPException(
            status_code=503,
            detail="Live market prices are unavailable because AGMARKNET_API_KEY is not configured on the backend.",
        )
    now = time.monotonic()
    with _market_cache_lock:
        cached = _market_cache.get(filters)
        if cached and now - cached[0] < MARKET_CACHE_SECONDS:
            return cached[1]

    params: dict[str, str] = {"api-key": api_key, "format": "json", "limit": "100", "offset": "0"}
    for key, value in zip(("state", "district", "market", "commodity"), filters):
        if value:
            params[f"filters[{key}]"] = value
    url = MARKET_API_URL + "?" + urllib.parse.urlencode(params)
    outbound = urllib.request.Request(url, headers={"Accept": "application/json"})
    try:
        with urllib.request.urlopen(outbound, timeout=12) as response:
            payload = json.loads(response.read(5_000_001).decode("utf-8"))
    except (urllib.error.URLError, TimeoutError, OSError, UnicodeDecodeError, json.JSONDecodeError):
        raise HTTPException(status_code=502, detail="The official market-price service could not be reached. Please try again later.")
    if not isinstance(payload, dict) or not isinstance(payload.get("records"), list):
        raise HTTPException(status_code=502, detail="The official market-price service returned an unexpected response.")

    prices = []
    for row in payload["records"]:
        if not isinstance(row, dict):
            continue
        minimum = _market_number(row.get("min_price"))
        maximum = _market_number(row.get("max_price"))
        modal = _market_number(row.get("modal_price"))
        if minimum is None or maximum is None or modal is None:
            continue
        prices.append(
            {
                "state": str(row.get("state", "")).strip(),
                "district": str(row.get("district", "")).strip(),
                "market": str(row.get("market", "")).strip(),
                "commodity": str(row.get("commodity", "")).strip(),
                "variety": str(row.get("variety", "")).strip(),
                "arrival_date": _market_date(row.get("arrival_date")),
                "min_price": minimum,
                "max_price": maximum,
                "modal_price": modal,
                "unit": "₹/quintal",
            }
        )
    result = {
        "available": True,
        "source": "data.gov.in Agmarknet",
        "updated_at": datetime.now(timezone.utc).isoformat(),
        "prices": prices,
        "message": "No official records matched these filters." if not prices else "",
    }
    with _market_cache_lock:
        if len(_market_cache) >= 128:
            _market_cache.pop(next(iter(_market_cache)))
        _market_cache[filters] = (now, result)
    return result


def _delete_directory_profile(role: str, profile_id: str, authorization: str | None) -> dict[str, bool]:
    current = _authenticated_user(authorization)
    if current["role"] != role:
        raise HTTPException(status_code=403, detail="Only the account owner can delete this profile.")
    profile_model = FarmerProfile if role == "farmer" else BuyerProfile
    id_column = profile_model.farmer_id if role == "farmer" else profile_model.buyer_id
    with SessionLocal() as session:
        match = session.execute(_directory_query(role).where(id_column == profile_id, User.role == role)).first()
        if not match:
            raise HTTPException(status_code=404, detail="Profile not found.")
        user, _ = match
        if user.id != current["id"]:
            raise HTTPException(status_code=403, detail="Only the account owner can delete this profile.")
        session.connection().exec_driver_sql("DELETE FROM soil_analyses WHERE user_id = ?", (user.id,))
        session.connection().exec_driver_sql("DELETE FROM agent_runs WHERE user_id = ?", (user.id,))
        session.delete(user)
        session.commit()
    return {"deleted": True}


@app.delete("/api/farmers/{farmer_id}")
def delete_farmer(farmer_id: str, authorization: str | None = Header(default=None)) -> dict[str, bool]:
    return _delete_directory_profile("farmer", farmer_id, authorization)


@app.delete("/api/buyers/{buyer_id}")
def delete_buyer(buyer_id: str, authorization: str | None = Header(default=None)) -> dict[str, bool]:
    return _delete_directory_profile("buyer", buyer_id, authorization)


@app.get("/api/agents")
def list_agents() -> dict[str, list[dict[str, Any]]]:
    return {"farmer": FARMER_AGENTS, "buyer": BUYER_AGENTS}


def _number(inputs: dict[str, Any], key: str, label: str, minimum: float | None = None, maximum: float | None = None) -> float:
    value = inputs.get(key)
    try:
        result = float(value)
    except (TypeError, ValueError):
        raise HTTPException(status_code=422, detail=f"{label} must be a number.")
    if result != result or result in (float("inf"), float("-inf")):
        raise HTTPException(status_code=422, detail=f"{label} must be finite.")
    if minimum is not None and result < minimum:
        raise HTTPException(status_code=422, detail=f"{label} must be at least {minimum}.")
    if maximum is not None and result > maximum:
        raise HTTPException(status_code=422, detail=f"{label} must be no more than {maximum}.")
    return result


def _required_text(inputs: dict[str, Any], key: str, label: str) -> str:
    value = inputs.get(key)
    if not isinstance(value, str) or not value.strip():
        raise HTTPException(status_code=422, detail=f"{label} is required.")
    return value.strip()


def _soil_result(inputs: dict[str, Any]) -> dict[str, Any]:
    ph = _number(inputs, "ph", "Soil pH", 3, 10)
    nitrogen = _number(inputs, "nitrogen", "Nitrogen", 0, 5000)
    phosphorus = _number(inputs, "phosphorus", "Phosphorus", 0, 5000)
    potassium = _number(inputs, "potassium", "Potassium", 0, 5000)
    organic_matter = _number(inputs, "organic_matter", "Organic matter", 0, 20) if inputs.get("organic_matter") not in (None, "") else None
    moisture = _number(inputs, "moisture", "Soil moisture", 0, 100) if inputs.get("moisture") not in (None, "") else None

    ph_status = "optimal" if 6.0 <= ph <= 7.5 else "acidic" if ph < 6.0 else "alkaline"
    nutrient_status = {
        "nitrogen": "low" if nitrogen < 40 else "moderate" if nitrogen < 80 else "adequate",
        "phosphorus": "low" if phosphorus < 20 else "moderate" if phosphorus < 50 else "adequate",
        "potassium": "low" if potassium < 80 else "moderate" if potassium < 150 else "adequate",
    }

    recommendations: list[str] = []
    if ph < 6.0:
        recommendations.append("Soil is acidic by this screening range. Confirm with a local soil laboratory before considering lime.")
    elif ph > 7.5:
        recommendations.append("Soil is alkaline by this screening range. Confirm pH and salinity with a soil laboratory before amending.")
    if nutrient_status["nitrogen"] == "low":
        recommendations.append("Nitrogen is below the screening reference; use a crop-specific soil-test fertilizer plan and split applications where appropriate.")
    if nutrient_status["phosphorus"] == "low":
        recommendations.append("Phosphorus is below the screening reference; confirm availability and placement with a soil test before applying fertilizer.")
    if nutrient_status["potassium"] == "low":
        recommendations.append("Potassium is below the screening reference; confirm with a soil test before selecting a potassium source.")
    if organic_matter is not None and organic_matter < 2:
        recommendations.append("Organic matter is low in this screening; consider mature compost or residue return where locally suitable.")
    if moisture is not None and moisture < 25:
        recommendations.append("Measured moisture is low; check the crop root zone before irrigating and account for recent rainfall.")
    elif moisture is not None and moisture > 80:
        recommendations.append("Measured moisture is high; check drainage and avoid irrigation until the root zone is assessed.")
    if not recommendations:
        recommendations.append("No major issue is indicated by these screening ranges. Continue periodic soil testing and crop-specific monitoring.")

    components = [100 if ph_status == "optimal" else 55]
    components.extend(100 if status == "adequate" else 70 if status == "moderate" else 40 for status in nutrient_status.values())
    if organic_matter is not None:
        components.append(min(100, max(40, organic_matter * 25)))
    if moisture is not None:
        components.append(100 if 30 <= moisture <= 70 else 60)
    score = round(sum(components) / len(components))
    return {
        "score": score,
        "classification": "Healthy range" if score >= 80 else "Needs attention" if score >= 60 else "Priority follow-up",
        "inputs": {
            "ph": ph,
            "nitrogen": nitrogen,
            "phosphorus": phosphorus,
            "potassium": potassium,
            "organic_matter": organic_matter,
            "moisture": moisture,
            "crop": inputs.get("crop"),
        },
        "ph_status": ph_status,
        "nutrient_status": nutrient_status,
        "recommendations": recommendations,
        "disclaimer": "Screening guidance only, not a laboratory diagnosis or fertilizer prescription. Reference ranges vary by crop, soil, test method, and region; consult a local soil laboratory or extension officer.",
    }


def _record_agent_run(user_id: int, agent_id: str, inputs: dict[str, Any], result: dict[str, Any]) -> None:
    with get_connection() as connection:
        connection.execute(
            "INSERT INTO agent_runs (user_id, agent_id, created_at, inputs_json, result_json) VALUES (?, ?, ?, ?, ?)",
            (
                user_id,
                agent_id,
                datetime.now(timezone.utc).isoformat(),
                json.dumps(inputs, ensure_ascii=False),
                json.dumps(result, ensure_ascii=False),
            ),
        )


def _legacy_farmer_chat(question: str, language: str) -> str:
    message = question.lower()
    topic = "general"
    if any(word in message for word in ("soil", "ಮಣ್ಣು", "मिट्टी", "నేల")):
        topic = "soil"
    elif any(word in message for word in ("water", "irrigat", "ನೀರು", "सिंचाई", "నీరు")):
        topic = "water"
    elif any(word in message for word in ("fertiliz", "ಗೊಬ್ಬರ", "खाद", "ఎరువు")):
        topic = "fertilizer"
    elif any(word in message for word in ("disease", "pest", "ರೋಗ", "रोग", "తెగులు")):
        topic = "disease"
    replies = {
        "en": {
            "soil": "For soil health, test pH and nutrients, add suitable organic matter, rotate crops, and avoid over-tilling. Use local lab results for amendments.",
            "water": "Check moisture in the crop root zone and recent rainfall before irrigating. Schedule water for the crop and soil; avoid waterlogging.",
            "fertilizer": "Base fertilizer choices and rates on a current soil test and crop recommendations. Avoid applying nutrients without a measured need.",
            "disease": "Record the crop and symptoms, inspect affected and healthy plants, and seek local extension advice. This assistant cannot diagnose leaf images.",
            "general": "I can offer general guidance about soil, irrigation, fertilizer, and crop symptoms. Share the crop, location, and what you observe; confirm important decisions with a local extension officer.",
        },
        "kn": {
            "soil": "ಮಣ್ಣಿನ ಆರೋಗ್ಯಕ್ಕಾಗಿ pH ಮತ್ತು ಪೋಷಕಾಂಶಗಳನ್ನು ಪರೀಕ್ಷಿಸಿ, ಸೂಕ್ತ ಸಾವಯವ ಪದಾರ್ಥ ಸೇರಿಸಿ, ಬೆಳೆ ಪರಿವರ್ತನೆ ಮಾಡಿ. ತಿದ್ದುಪಡಿ ಮಾಡುವ ಮೊದಲು ಸ್ಥಳೀಯ ಮಣ್ಣಿನ ಪರೀಕ್ಷಾ ವರದಿಯನ್ನು ಪರಿಶೀಲಿಸಿ.",
            "water": "ನೀರಾವರಿಗೆ ಮೊದಲು ಬೇರು ವಲಯದ ತೇವಾಂಶ ಮತ್ತು ಇತ್ತೀಚಿನ ಮಳೆಯನ್ನು ಪರಿಶೀಲಿಸಿ. ನೀರು ನಿಲ್ಲದಂತೆ ಬೆಳೆ ಮತ್ತು ಮಣ್ಣಿಗೆ ಅನುಗುಣವಾಗಿ ನೀರು ನೀಡಿ.",
            "fertilizer": "ಪ್ರಸ್ತುತ ಮಣ್ಣಿನ ಪರೀಕ್ಷೆ ಮತ್ತು ಬೆಳೆ ಶಿಫಾರಸಿನ ಆಧಾರದ ಮೇಲೆ ಮಾತ್ರ ಗೊಬ್ಬರ ಮತ್ತು ಪ್ರಮಾಣವನ್ನು ಆಯ್ಕೆಮಾಡಿ.",
            "disease": "ಬೆಳೆ ಮತ್ತು ಲಕ್ಷಣಗಳನ್ನು ದಾಖಲಿಸಿ, ಬಾಧಿತ ಹಾಗೂ ಆರೋಗ್ಯಕರ ಗಿಡಗಳನ್ನು ಪರಿಶೀಲಿಸಿ, ಸ್ಥಳೀಯ ಕೃಷಿ ತಜ್ಞರನ್ನು ಸಂಪರ್ಕಿಸಿ. ಚಿತ್ರದಿಂದ ರೋಗ ಪತ್ತೆ ಈ ಸಹಾಯಕದಲ್ಲಿ ಲಭ್ಯವಿಲ್ಲ.",
            "general": "ಮಣ್ಣು, ನೀರಾವರಿ, ಗೊಬ್ಬರ ಮತ್ತು ಬೆಳೆ ಲಕ್ಷಣಗಳ ಬಗ್ಗೆ ಸಾಮಾನ್ಯ ಮಾಹಿತಿ ನೀಡಬಹುದು. ಮುಖ್ಯ ನಿರ್ಧಾರಗಳನ್ನು ಸ್ಥಳೀಯ ಕೃಷಿ ಅಧಿಕಾರಿಯೊಂದಿಗೆ ದೃಢಪಡಿಸಿ.",
        },
        "hi": {
            "soil": "मिट्टी के स्वास्थ्य के लिए pH और पोषक तत्वों की जांच करें, उपयुक्त जैविक पदार्थ डालें और फसल चक्र अपनाएं। सुधार से पहले स्थानीय मिट्टी जांच रिपोर्ट देखें।",
            "water": "सिंचाई से पहले जड़ क्षेत्र की नमी और हाल की वर्षा जांचें। फसल और मिट्टी के अनुसार पानी दें और जलभराव से बचें।",
            "fertilizer": "उर्वरक और मात्रा का चयन वर्तमान मिट्टी जांच और फसल की सिफारिश के आधार पर करें।",
            "disease": "फसल और लक्षण लिखें, प्रभावित तथा स्वस्थ पौधों की जांच करें और स्थानीय कृषि अधिकारी से सलाह लें। यहां पत्ती की तस्वीर का निदान उपलब्ध नहीं है।",
            "general": "मैं मिट्टी, सिंचाई, उर्वरक और फसल के लक्षणों पर सामान्य जानकारी दे सकता हूं। महत्वपूर्ण निर्णय स्थानीय कृषि विशेषज्ञ से सत्यापित करें।",
        },
        "te": {
            "soil": "నేల ఆరోగ్యానికి pH, పోషకాలను పరీక్షించండి, తగిన సేంద్రియ పదార్థాన్ని జోడించండి, పంట మార్పిడి చేయండి. మార్పులు చేసే ముందు స్థానిక నేల పరీక్ష నివేదికను చూడండి.",
            "water": "నీరు పెట్టే ముందు వేర్ల ప్రాంతంలోని తేమ, ఇటీవల కురిసిన వర్షాన్ని పరిశీలించండి. పంట, నేల పరిస్థితులకు అనుగుణంగా నీరు పెట్టి నీరు నిల్వ ఉండకుండా చూడండి.",
            "fertilizer": "ప్రస్తుత నేల పరీక్ష, పంట సిఫారసుల ఆధారంగా మాత్రమే ఎరువు, మోతాదును ఎంచుకోండి.",
            "disease": "పంట, లక్షణాలను నమోదు చేసి, ప్రభావిత మరియు ఆరోగ్యకరమైన మొక్కలను పరిశీలించి స్థానిక వ్యవసాయ అధికారిని సంప్రదించండి. ఇక్కడ ఆకు చిత్రాల నిర్ధారణ అందుబాటులో లేదు.",
            "general": "నేల, నీటిపారుదల, ఎరువులు, పంట లక్షణాలపై సాధారణ సమాచారం ఇవ్వగలను. ముఖ్యమైన నిర్ణయాలను స్థానిక వ్యవసాయ నిపుణుడితో నిర్ధారించండి.",
        },
    }
    return replies.get(language, replies["en"])[topic]


def _legacy_buyer_chat(question: str, language: str) -> str:
    normalized = question.lower()
    if _agriculture_chat_topic(question) == "market":
        replies = {
            "en": "Live official prices are shown on the Market Prices page only when the official feed responds; no price is estimated.",
            "kn": "ಅಧಿಕೃತ ಸೇವೆ ಪ್ರತಿಕ್ರಿಯಿಸಿದಾಗ ಮಾತ್ರ Market Prices ಪುಟದಲ್ಲಿ ನೈಜ ಬೆಲೆಗಳು ಕಾಣುತ್ತವೆ; ಬೆಲೆಯನ್ನು ಊಹಿಸುವುದಿಲ್ಲ.",
            "hi": "आधिकारिक कीमतें केवल Market Prices पेज पर डेटा उपलब्ध होने पर दिखेंगी; कोई अनुमानित कीमत नहीं दी जाएगी।",
            "te": "అధికారిక ఫీడ్ అందుబాటులో ఉన్నప్పుడు మాత్రమే Market Prices పేజీలో ధరలు కనిపిస్తాయి; అంచనా ధర ఇవ్వము.",
        }
        return replies.get(language, replies["en"])
    replies = {
        "en": "Tell me a crop, quantity, and delivery location to check active farmer listings. Confirm availability and terms directly with the seller.",
        "kn": "ಸಕ್ರಿಯ ರೈತ ಪಟ್ಟಿಗಳನ್ನು ಪರಿಶೀಲಿಸಲು ಬೆಳೆ, ಪ್ರಮಾಣ ಮತ್ತು ವಿತರಣಾ ಸ್ಥಳವನ್ನು ತಿಳಿಸಿ. ಲಭ್ಯತೆ ಮತ್ತು ಷರತ್ತುಗಳನ್ನು ಮಾರಾಟಗಾರರೊಂದಿಗೆ ದೃಢಪಡಿಸಿ.",
        "hi": "नमूना सूची खोजने के लिए फसल, मात्रा और डिलीवरी स्थान बताएं। ये लाइव ऑफर नहीं हैं।",
        "te": "నమూనా జాబితాలను వెతకడానికి పంట, పరిమాణం, డెలివరీ ప్రాంతం చెప్పండి. ఇవి ప్రత్యక్ష ఆఫర్లు కావు.",
    }
    return replies.get(language, replies["en"])


AGRICULTURE_CHAT_GUIDANCE = {
    "soil": {
        "en": "For soil health, use a representative sample and a current soil-lab test. Check pH, organic carbon, and locally recommended nutrients; base lime, gypsum, and fertilizer rates on that report and local crop guidance. Share your crop, district, pH, and test results if you want help interpreting them.",
        "kn": "ಮಣ್ಣಿನ ಆರೋಗ್ಯಕ್ಕಾಗಿ ಸರಿಯಾದ ರೀತಿಯಲ್ಲಿ ಮಾದರಿ ತೆಗೆದು ಮಣ್ಣಿನ ಪರೀಕ್ಷೆ ಮಾಡಿಸಿ. pH, ಸಾವಯವ ಕಾರ್ಬನ್ ಮತ್ತು ಶಿಫಾರಸು ಮಾಡಿದ ಪೋಷಕಾಂಶಗಳನ್ನು ಪರಿಶೀಲಿಸಿ. ಸುಣ್ಣ, ಜಿಪ್ಸಂ ಅಥವಾ ಗೊಬ್ಬರದ ಪ್ರಮಾಣವನ್ನು ಪರೀಕ್ಷಾ ವರದಿ ಮತ್ತು ಸ್ಥಳೀಯ ಬೆಳೆ ಶಿಫಾರಸಿನ ಆಧಾರದಲ್ಲಿ ಮಾತ್ರ ನಿಗದಿಪಡಿಸಿ. ಬೆಳೆ, ಜಿಲ್ಲೆ, pH ಮತ್ತು ವರದಿಯನ್ನು ಹಂಚಿದರೆ ಅರ್ಥಮಾಡಿಕೊಳ್ಳಲು ಸಹಾಯ ಮಾಡುತ್ತೇನೆ.",
    },
    "irrigation": {
        "en": "Water need depends on crop, growth stage, soil, irrigation method, and recent rain. Check moisture in the root zone, follow local weather alerts, and avoid waterlogging. Share the crop, stage, soil type, irrigation method, and recent rainfall for a more useful schedule; I cannot calculate a reliable amount without those details.",
        "kn": "ನೀರಿನ ಅಗತ್ಯವು ಬೆಳೆ, ಬೆಳವಣಿಗೆಯ ಹಂತ, ಮಣ್ಣು, ನೀರಾವರಿ ವಿಧಾನ ಮತ್ತು ಇತ್ತೀಚಿನ ಮಳೆಯ ಮೇಲೆ ಅವಲಂಬಿತವಾಗಿದೆ. ಬೇರು ವಲಯದ ತೇವಾಂಶ ಪರಿಶೀಲಿಸಿ, ಸ್ಥಳೀಯ ಹವಾಮಾನ ಎಚ್ಚರಿಕೆಗಳನ್ನು ಗಮನಿಸಿ ಮತ್ತು ನೀರು ನಿಲ್ಲದಂತೆ ನೋಡಿಕೊಳ್ಳಿ. ವೇಳಾಪಟ್ಟಿಗೆ ಬೆಳೆ, ಹಂತ, ಮಣ್ಣಿನ ಪ್ರಕಾರ, ನೀರಾವರಿ ವಿಧಾನ ಮತ್ತು ಇತ್ತೀಚಿನ ಮಳೆಯ ವಿವರ ನೀಡಿ.",
    },
    "fertilizer": {
        "en": "Choose fertilizer and dose from a current soil test and the crop-specific recommendation for your area and growth stage. Do not guess a dose or mix products without label or extension guidance. Share the crop, district, stage, and soil-test values (including units) for help interpreting them.",
        "kn": "ಗೊಬ್ಬರ ಮತ್ತು ಪ್ರಮಾಣವನ್ನು ಪ್ರಸ್ತುತ ಮಣ್ಣಿನ ಪರೀಕ್ಷೆ ಹಾಗೂ ನಿಮ್ಮ ಪ್ರದೇಶದ ಬೆಳೆ-ಹಂತದ ಶಿಫಾರಸಿನ ಆಧಾರದಲ್ಲಿ ಆಯ್ಕೆಮಾಡಿ. ಲೇಬಲ್ ಅಥವಾ ಕೃಷಿ ತಜ್ಞರ ಮಾರ್ಗದರ್ಶನವಿಲ್ಲದೆ ಪ್ರಮಾಣ ಊಹಿಸಬೇಡಿ ಅಥವಾ ಉತ್ಪನ್ನಗಳನ್ನು ಮಿಶ್ರಣ ಮಾಡಬೇಡಿ. ಸಹಾಯಕ್ಕಾಗಿ ಬೆಳೆ, ಜಿಲ್ಲೆ, ಹಂತ ಮತ್ತು ಘಟಕಗಳೊಂದಿಗೆ ಮಣ್ಣಿನ ಪರೀಕ್ಷಾ ಮೌಲ್ಯಗಳನ್ನು ನೀಡಿ.",
    },
    "seeds": {
        "en": "Use quality or certified seed of a variety recommended for your district and sowing season. Check the package label, lot, expiry, and seed quality details; follow only the seed-treatment directions on the label or from a local extension officer. Seed rate and spacing depend on crop, variety, and sowing method.",
        "kn": "ನಿಮ್ಮ ಜಿಲ್ಲೆ ಮತ್ತು ಬಿತ್ತನೆ ಕಾಲಕ್ಕೆ ಶಿಫಾರಸು ಮಾಡಿದ ತಳಿಯ ಗುಣಮಟ್ಟದ ಅಥವಾ ಪ್ರಮಾಣೀಕೃತ ಬೀಜ ಬಳಸಿ. ಪ್ಯಾಕೆಟ್‌ನ ಲೇಬಲ್, ಲಾಟ್, ಅವಧಿ ಮತ್ತು ಬೀಜದ ಗುಣಮಟ್ಟದ ವಿವರಗಳನ್ನು ಪರಿಶೀಲಿಸಿ. ಲೇಬಲ್ ಅಥವಾ ಸ್ಥಳೀಯ ಕೃಷಿ ಅಧಿಕಾರಿಯ ಸೂಚನೆಯಂತೆ ಮಾತ್ರ ಬೀಜೋಪಚಾರ ಮಾಡಿ. ಬೀಜದ ಪ್ರಮಾಣ ಮತ್ತು ಅಂತರವು ಬೆಳೆ, ತಳಿ ಹಾಗೂ ಬಿತ್ತನೆ ವಿಧಾನಕ್ಕೆ ಅನುಗುಣವಾಗಿರುತ್ತದೆ.",
    },
    "disease": {
        "en": "I cannot confirm a plant-disease diagnosis from a text description alone. Note the crop and variety, affected plant part, symptom pattern, crop stage, when it began, and recent weather; compare affected and healthy plants and contact your local KVK or agriculture officer. Do not apply or mix pesticides until the cause is identified and the product label is checked.",
        "kn": "ಪಠ್ಯ ವಿವರಣೆಯಿಂದ ಮಾತ್ರ ಸಸ್ಯರೋಗವನ್ನು ಖಚಿತವಾಗಿ ಪತ್ತೆಹಚ್ಚಲು ಸಾಧ್ಯವಿಲ್ಲ. ಬೆಳೆ ಮತ್ತು ತಳಿ, ಬಾಧಿತ ಭಾಗ, ಲಕ್ಷಣಗಳ ಮಾದರಿ, ಬೆಳವಣಿಗೆಯ ಹಂತ, ಆರಂಭವಾದ ಸಮಯ ಮತ್ತು ಇತ್ತೀಚಿನ ಹವಾಮಾನವನ್ನು ದಾಖಲಿಸಿ; ಬಾಧಿತ ಮತ್ತು ಆರೋಗ್ಯಕರ ಗಿಡಗಳನ್ನು ಹೋಲಿಸಿ ಸ್ಥಳೀಯ KVK ಅಥವಾ ಕೃಷಿ ಅಧಿಕಾರಿಯನ್ನು ಸಂಪರ್ಕಿಸಿ. ಕಾರಣ ತಿಳಿದು ಉತ್ಪನ್ನದ ಲೇಬಲ್ ಪರಿಶೀಲಿಸುವ ಮೊದಲು ಕೀಟನಾಶಕ ಬಳಸಬೇಡಿ ಅಥವಾ ಮಿಶ್ರಣ ಮಾಡಬೇಡಿ.",
    },
    "weather": {
        "en": "I do not have a live weather feed. Check the India Meteorological Department (IMD) forecast and warnings for your district before field operations. Share your location, crop stage, and the forecast values if you want help thinking through a farm plan; forecasts can change.",
        "kn": "ನನ್ನ ಬಳಿ ನೈಜ-ಸಮಯದ ಹವಾಮಾನ ಮಾಹಿತಿ ಇಲ್ಲ. ಕೃಷಿ ಕೆಲಸಗಳ ಮೊದಲು ನಿಮ್ಮ ಜಿಲ್ಲೆಯ ಭಾರತ ಹವಾಮಾನ ಇಲಾಖೆ (IMD) ಮುನ್ಸೂಚನೆ ಮತ್ತು ಎಚ್ಚರಿಕೆಗಳನ್ನು ಪರಿಶೀಲಿಸಿ. ಯೋಜನೆಗೆ ಸಹಾಯ ಬೇಕಾದರೆ ಸ್ಥಳ, ಬೆಳೆಯ ಹಂತ ಮತ್ತು ಮುನ್ಸೂಚನೆಯ ಮೌಲ್ಯಗಳನ್ನು ಹಂಚಿಕೊಳ್ಳಿ; ಮುನ್ಸೂಚನೆ ಬದಲಾಗಬಹುದು.",
    },
    "market": {
        "en": "Live official mandi prices are available in the Market Prices page only when the server is configured and the official service responds. If no records are returned, I will not estimate or invent a price. Compare the same crop, grade, unit, market, and arrival date, and account for transport, fees, and quality deductions.",
        "kn": "ಸರ್ವರ್‌ನಲ್ಲಿ ಅಧಿಕೃತ ಸೇವೆಯ ಕೀ ಹೊಂದಿಸಿ ಸೇವೆ ಪ್ರತಿಕ್ರಿಯಿಸಿದಾಗ ಮಾತ್ರ Market Prices ಪುಟದಲ್ಲಿ ನೈಜ ಅಧಿಕೃತ ಮಾರುಕಟ್ಟೆ ಬೆಲೆಗಳು ಲಭ್ಯವಾಗುತ್ತವೆ. ದಾಖಲೆಗಳು ಸಿಗದಿದ್ದರೆ ಬೆಲೆಯನ್ನು ಊಹಿಸುವುದಿಲ್ಲ. ಒಂದೇ ಬೆಳೆ, ಗ್ರೇಡ್, ಅಳತೆ, ಮಾರುಕಟ್ಟೆ ಮತ್ತು ಆಗಮನ ದಿನಾಂಕವನ್ನು ಹೋಲಿಸಿ; ಸಾಗಣೆ, ಶುಲ್ಕ ಮತ್ತು ಗುಣಮಟ್ಟದ ಕಡಿತಗಳನ್ನು ಪರಿಗಣಿಸಿ.",
    },
    "quality": {
        "en": "Quality checks depend on the crop and agreed grade. Compare representative samples for maturity, size, color, visible damage or disease, moisture, and foreign matter; use the buyer's written specification or applicable grade standard. I cannot verify quality from a text description or an unprovided photo. Share the crop and the specific quality concern.",
        "kn": "ಗುಣಮಟ್ಟದ ಪರಿಶೀಲನೆ ಬೆಳೆ ಮತ್ತು ಒಪ್ಪಿಕೊಂಡ ಗ್ರೇಡ್‌ಗೆ ಅನುಗುಣವಾಗಿರುತ್ತದೆ. ಪ್ರತಿನಿಧಿ ಮಾದರಿಗಳಲ್ಲಿ ಪಕ್ವತೆ, ಗಾತ್ರ, ಬಣ್ಣ, ಕಾಣುವ ಹಾನಿ ಅಥವಾ ರೋಗ, ತೇವಾಂಶ ಮತ್ತು ಅನ್ಯ ವಸ್ತುಗಳನ್ನು ಹೋಲಿಸಿ; ಖರೀದಿದಾರರ ಲಿಖಿತ ನಿರ್ದಿಷ್ಟತೆ ಅಥವಾ ಅನ್ವಯಿಸುವ ಗ್ರೇಡ್ ಮಾನದಂಡ ಬಳಸಿ. ಪಠ್ಯ ವಿವರಣೆ ಅಥವಾ ಇಲ್ಲಿ ನೀಡದ ಚಿತ್ರದಿಂದ ಗುಣಮಟ್ಟ ದೃಢಪಡಿಸಲು ಸಾಧ್ಯವಿಲ್ಲ. ಬೆಳೆ ಮತ್ತು ಗುಣಮಟ್ಟದ ಸಮಸ್ಯೆಯನ್ನು ತಿಳಿಸಿ.",
    },
    "scheme": {
        "en": "Scheme names, eligibility, benefits, and application dates can change by state and season, so I will not guess eligibility. Check the latest notice on the official state Agriculture Department or scheme portal, and confirm with your local agriculture office. Share the scheme name and state if you want help interpreting its published rules; do not post Aadhaar or bank details here.",
        "kn": "ಯೋಜನೆಯ ಹೆಸರು, ಅರ್ಹತೆ, ಲಾಭ ಮತ್ತು ಅರ್ಜಿ ದಿನಾಂಕಗಳು ರಾಜ್ಯ ಹಾಗೂ ಅವಧಿಗೆ ಅನುಗುಣವಾಗಿ ಬದಲಾಗಬಹುದು; ಆದ್ದರಿಂದ ಅರ್ಹತೆಯನ್ನು ಊಹಿಸುವುದಿಲ್ಲ. ರಾಜ್ಯ ಕೃಷಿ ಇಲಾಖೆಯ ಅಧಿಕೃತ ತಾಣ ಅಥವಾ ಯೋಜನೆಯ ಇತ್ತೀಚಿನ ಪ್ರಕಟಣೆಯನ್ನು ಪರಿಶೀಲಿಸಿ, ಸ್ಥಳೀಯ ಕೃಷಿ ಕಚೇರಿಯಲ್ಲಿ ದೃಢಪಡಿಸಿ. ಪ್ರಕಟಿತ ನಿಯಮಗಳನ್ನು ಅರ್ಥಮಾಡಿಕೊಳ್ಳಲು ಯೋಜನೆಯ ಹೆಸರು ಮತ್ತು ರಾಜ್ಯವನ್ನು ಹಂಚಿಕೊಳ್ಳಿ; ಆಧಾರ್ ಅಥವಾ ಬ್ಯಾಂಕ್ ವಿವರಗಳನ್ನು ಇಲ್ಲಿ ಹಾಕಬೇಡಿ.",
    },
    "cultivation": {
        "en": "A useful cultivation plan depends on crop and variety, district, season, sowing date, soil test, water availability, and crop stage. Follow the local KVK or state agricultural-university package of practices for timing, spacing, and field operations. Share those details and the step you are planning, and I can help organize general guidance without guessing a local rate.",
        "kn": "ಉಪಯುಕ್ತ ಬೆಳೆ ಯೋಜನೆಯು ಬೆಳೆ ಮತ್ತು ತಳಿ, ಜಿಲ್ಲೆ, ಕಾಲ, ಬಿತ್ತನೆ ದಿನಾಂಕ, ಮಣ್ಣಿನ ಪರೀಕ್ಷೆ, ನೀರಿನ ಲಭ್ಯತೆ ಮತ್ತು ಬೆಳೆಯ ಹಂತದ ಮೇಲೆ ಅವಲಂಬಿತವಾಗಿದೆ. ಸಮಯ, ಅಂತರ ಮತ್ತು ಕೃಷಿ ಕಾರ್ಯಗಳಿಗೆ ಸ್ಥಳೀಯ KVK ಅಥವಾ ರಾಜ್ಯ ಕೃಷಿ ವಿಶ್ವವಿದ್ಯಾಲಯದ ಬೆಳೆ ಮಾರ್ಗಸೂಚಿ ಅನುಸರಿಸಿ. ವಿವರಗಳು ಮತ್ತು ನೀವು ಯೋಜಿಸಿರುವ ಕೆಲಸವನ್ನು ಹಂಚಿದರೆ ಸ್ಥಳೀಯ ಪ್ರಮಾಣಗಳನ್ನು ಊಹಿಸದೆ ಸಾಮಾನ್ಯ ಮಾರ್ಗದರ್ಶನ ನೀಡುತ್ತೇನೆ.",
    },
    "general": {
        "en": "I can help with general crop, cultivation, seed, soil, irrigation, fertilizer, disease, weather, market, and scheme questions. I do not have live weather, market, or scheme records, and cannot diagnose a disease from text alone. Tell me your crop, district, growth stage, and the exact question; verify decisions with your local KVK or agriculture officer.",
        "kn": "ಬೆಳೆ, ಕೃಷಿ, ಬೀಜ, ಮಣ್ಣು, ನೀರಾವರಿ, ಗೊಬ್ಬರ, ರೋಗ, ಹವಾಮಾನ, ಮಾರುಕಟ್ಟೆ ಮತ್ತು ಯೋಜನೆಗಳ ಬಗ್ಗೆ ಸಾಮಾನ್ಯ ಮಾಹಿತಿ ನೀಡಬಹುದು. ನೈಜ-ಸಮಯದ ಹವಾಮಾನ, ಮಾರುಕಟ್ಟೆ ಅಥವಾ ಯೋಜನಾ ದಾಖಲೆಗಳು ನನ್ನಲ್ಲಿಲ್ಲ; ಪಠ್ಯದಿಂದ ಮಾತ್ರ ರೋಗ ಪತ್ತೆ ಸಾಧ್ಯವಿಲ್ಲ. ಬೆಳೆ, ಜಿಲ್ಲೆ, ಬೆಳವಣಿಗೆಯ ಹಂತ ಮತ್ತು ಪ್ರಶ್ನೆಯನ್ನು ತಿಳಿಸಿ; ನಿರ್ಧಾರಗಳನ್ನು ಸ್ಥಳೀಯ KVK ಅಥವಾ ಕೃಷಿ ಅಧಿಕಾರಿಯೊಂದಿಗೆ ದೃಢಪಡಿಸಿ.",
    },
}


def _agriculture_chat_language(question: str, language: str) -> str:
    if re.search(r"[\u0c80-\u0cff]", question) or language.lower() in ("kn", "kannada"):
        return "kn"
    return "en"


def _agriculture_chat_topic(question: str) -> str:
    message = question.casefold()
    if re.search(r"\bp\s*\.?\s*h\b", message):
        return "soil"
    topic_terms = (
        ("weather", ("weather", "forecast", "temperature", "ಮುನ್ಸೂಚನೆ", "ಹವಾಮಾನ", "ಮಳೆ ಎಚ್ಚರಿಕೆ")),
        ("scheme", ("government scheme", "scheme", "subsidy", "eligibility", "ಯೋಜನೆ", "ಸಬ್ಸಿಡಿ", "ಅರ್ಹತೆ")),
        ("market", ("market price", "price", "mandi", "market", "sell", "ಮಾರುಕಟ್ಟೆ", "ಬೆಲೆ", "ಮಾರಾಟ")),
        ("disease", ("disease", "pest", "infection", "symptom", "spots", "yellowing", "fungus", "ರೋಗ", "ಕೀಟ", "ಮಚ್ಚೆ", "ಹಳದಿ")),
        ("quality", ("quality", "grade", "freshness", "damaged", "defect", "ಗುಣಮಟ್ಟ", "ಗ್ರೇಡ್", "ಹಾನಿ")),
        ("seeds", ("seed", "germination", "seedling", "ಬೀಜ", "ಬಿತ್ತನೆ")),
        ("fertilizer", ("fertilizer", "fertiliser", "manure", "compost", "urea", "npk", "ಗೊಬ್ಬರ", "ರಸಗೊಬ್ಬರ")),
        ("irrigation", ("irrigation", "water", "drip", "watering", "ನೀರಾವರಿ", "ನೀರು")),
        ("soil", ("soil", "nutrient", "soil health", "ಮಣ್ಣು", "ಪೋಷಕಾಂಶ")),
        ("cultivation", ("cultivation", "cultivate", "grow", "growing", "crop", "variety", "spacing", "yield", "ಬೆಳೆ", "ಕೃಷಿ", "ತಳಿ")),
    )
    return next(
        (topic for topic, terms in topic_terms if any(term in message for term in terms)),
        "general",
    )


def _farmer_chat(question: str, language: str) -> str:
    if language.lower() in ("hi", "te") and not re.search(r"[\u0c80-\u0cff]", question):
        return _legacy_farmer_chat(question, language)
    response_language = _agriculture_chat_language(question, language)
    return AGRICULTURE_CHAT_GUIDANCE[_agriculture_chat_topic(question)][response_language]


def _buyer_chat(question: str, language: str) -> str:
    if language.lower() in ("hi", "te") and not re.search(r"[\u0c80-\u0cff]", question):
        return _legacy_buyer_chat(question, language)

    response_language = _agriculture_chat_language(question, language)
    normalized = question.casefold()
    topic = _agriculture_chat_topic(question)
    buyer_search_terms = (
        "buy", "purchase", "find", "looking for", "available", "supplier", "source",
        "listing", "offer", "quote", "need", "have", "how much", "cost", "ಖರೀದಿ", "ಲಭ್ಯ", "ಮಾರಾಟಗಾರ",
    )
    is_buyer_search = any(term in normalized for term in buyer_search_terms)
    if topic == "market" or (topic == "general" and is_buyer_search):
        if topic == "market":
            return AGRICULTURE_CHAT_GUIDANCE["market"][response_language]
        if response_language == "kn":
            return "ಮಾರುಕಟ್ಟೆ ಹುಡುಕಾಟಕ್ಕೆ ಬೆಳೆ, ಬೇಕಾದ ಪ್ರಮಾಣ ಮತ್ತು ವಿತರಣಾ ಸ್ಥಳವನ್ನು ತಿಳಿಸಿ. ಲಭ್ಯವಿರುವ ನೈಜ ರೈತರ ಪಟ್ಟಿಗಳನ್ನು ಪರಿಶೀಲಿಸಿ; ಪ್ರಮಾಣ, ಗುಣಮಟ್ಟ ಮತ್ತು ಅಂತಿಮ ಬೆಲೆಯನ್ನು ಮಾರಾಟಗಾರರೊಂದಿಗೆ ದೃಢಪಡಿಸಿ."
        return "For a marketplace search, share the crop, quantity, and delivery location. I can check active farmer listings saved in this app; confirm current availability, grade, and final price with the seller."
    return AGRICULTURE_CHAT_GUIDANCE[topic][response_language]


CHAT_CROPS = ("wheat", "rice", "maize", "tomato", "cotton", "onion", "mango", "banana", "sorghum", "millet", "groundnut")


def _chat_number(text: str, labels: str) -> float | None:
    number = r"-?\d+(?:\.\d+)?"
    match = re.search(
        rf"(?:\b(?:{labels})\b\s*[:=]?\s*({number})|(?<![\d-])({number})\s*(?:{labels})\b)",
        text,
        re.IGNORECASE,
    )
    if not match:
        return None
    return float(match.group(1) or match.group(2))


def _account_chat_context(user_id: int) -> dict[str, Any]:
    with SessionLocal() as session:
        user = session.get(User, user_id)
        if user is None:
            return {}
        profile = user.farmer_profile if user.role == "farmer" else user.buyer_profile
        crops = []
        if user.role == "farmer" and user.farmer_profile:
            crops = json.loads(user.farmer_profile.crops_grown)
        elif user.role == "buyer" and user.buyer_profile:
            crops = json.loads(user.buyer_profile.required_crops)
        return {
            "role": user.role,
            "crops": crops,
            "state": user.state,
            "district": user.district,
            "location": user.location_override or ", ".join(
                item for item in (user.village, user.taluk, user.district, user.state) if item
            ),
            "profile": profile,
        }


def _buyer_listing_chat_answer(crop: str | None, language: str) -> str:
    if not crop:
        return "Share a crop name and I can check active farmer listings. Listings are not official mandi quotations." if language != "kn" else "ಬೆಳೆ ಹೆಸರನ್ನು ತಿಳಿಸಿ; ಸಕ್ರಿಯ ರೈತ ಪಟ್ಟಿಗಳನ್ನು ಪರಿಶೀಲಿಸುತ್ತೇನೆ. ಪಟ್ಟಿಗಳು ಅಧಿಕೃತ ಮಾರುಕಟ್ಟೆ ದರಗಳಲ್ಲ."
    matches = _search_active_listings(crop)
    if not matches:
        return f"No active farmer listings matched {crop}. Try the Marketplace page or another crop." if language != "kn" else f"{crop}ಗೆ ಹೊಂದುವ ಸಕ್ರಿಯ ರೈತ ಪಟ್ಟಿಗಳು ಇಲ್ಲ. Marketplace ಪುಟದಲ್ಲಿ ಅಥವಾ ಬೇರೆ ಬೆಳೆ ಹೆಸರಿನಿಂದ ಪರಿಶೀಲಿಸಿ."
    details = "; ".join(
        f"{listing.name} — {owner.name}, {listing.location}: {listing.quantity:g} {listing.unit} at ₹{listing.price_per_unit:g}/{listing.unit}"
        for listing, owner in matches
    )
    if language == "kn":
        return f"ಆ್ಯಪ್‌ನ ಸಕ್ರಿಯ ರೈತ ಪಟ್ಟಿಗಳು (ಅಧಿಕೃತ ಮಾರುಕಟ್ಟೆ ಉಲ್ಲೇಖಗಳಲ್ಲ): {details}. ಲಭ್ಯತೆ, ಗುಣಮಟ್ಟ ಮತ್ತು ಅಂತಿಮ ಬೆಲೆಯನ್ನು ಮಾರಾಟಗಾರರೊಂದಿಗೆ ದೃಢಪಡಿಸಿ."
    return f"Active farmer listings in this app (not official market quotations): {details}. Confirm availability, quality, and final price with the seller."


def _search_active_listings(
    crop: str | None,
    location: str = "",
    quantity_kg: float | None = None,
) -> list[tuple[ProduceListing, User]]:
    with SessionLocal() as session:
        rows = session.execute(
            select(ProduceListing, User)
            .join(User, User.id == ProduceListing.owner_id)
            .where(ProduceListing.available.is_(True))
            .order_by(ProduceListing.created_at.desc())
            .limit(100)
        ).all()
    matches = []
    location_terms = [part.strip().casefold() for part in location.split(",") if part.strip()]
    for listing, owner in rows:
        if crop and crop.casefold() not in listing.name.casefold() and crop.casefold() not in listing.variety.casefold():
            continue
        if location_terms and not any(term in listing.location.casefold() for term in location_terms):
            continue
        unit = listing.unit.casefold()
        kg_multiplier = 1 if unit in ("kg", "kilogram", "kilograms") else 100 if unit in ("quintal", "quintals") else 1000 if unit in ("tonne", "tonnes", "ton") else None
        if quantity_kg is not None and kg_multiplier is not None and listing.quantity * kg_multiplier < quantity_kg:
            continue
        matches.append((listing, owner))
    return matches


def _live_market_chat_answer(crop: str | None, state: str, district: str, language: str) -> str:
    if not crop:
        return "Tell me the crop or commodity name first, then I can query the official price feed." if language != "kn" else "ಮೊದಲು ಬೆಳೆ ಅಥವಾ ಸರಕಿನ ಹೆಸರನ್ನು ತಿಳಿಸಿ; ನಂತರ ಅಧಿಕೃತ ಬೆಲೆ ಮಾಹಿತಿಯನ್ನು ಪರಿಶೀಲಿಸುತ್ತೇನೆ."
    try:
        result = get_market_prices(state=state or None, district=district or None, crop=crop)
    except HTTPException as error:
        if language == "kn":
            return "ಈಗ ಅಧಿಕೃತ ನೈಜ ಮಾರುಕಟ್ಟೆ ದರ ಲಭ್ಯವಿಲ್ಲ. Market Prices ಪುಟದಲ್ಲಿ ರಾಜ್ಯ, ಜಿಲ್ಲೆ, ಮಾರುಕಟ್ಟೆ ಮತ್ತು ಬೆಳೆಯನ್ನು ಆಯ್ಕೆಮಾಡಿ ಮತ್ತೆ ಪ್ರಯತ್ನಿಸಿ; ಯಾವುದೇ ಅಂದಾಜು ಬೆಲೆಯನ್ನು ತೋರಿಸುವುದಿಲ್ಲ."
        return f"Official live prices are unavailable: {error.detail} No estimated price is shown."
    prices = result["prices"][:5]
    if not prices:
        return result["message"] or "No official market records matched." if language != "kn" else "ಆಯ್ಕೆ ಮಾಡಿದ ಸ್ಥಳ ಮತ್ತು ಬೆಳೆಗೆ ಅಧಿಕೃತ ದಾಖಲೆಗಳು ಸಿಗಲಿಲ್ಲ."
    details = "; ".join(
        f"{item['market']}, {item['district']} ({item['arrival_date']}): modal ₹{item['modal_price']:g}/quintal, min ₹{item['min_price']:g}, max ₹{item['max_price']:g}"
        for item in prices
    )
    if language == "kn":
        return f"data.gov.in Agmarknet ಅಧಿಕೃತ ದಾಖಲೆಗಳು: {details}. ಗುಣಮಟ್ಟ, ಅಳತೆ ಮತ್ತು ಆಗಮನ ದಿನಾಂಕವನ್ನು ಹೋಲಿಸಿ; ಮಾರಾಟದ ಮೊದಲು ಮಾರುಕಟ್ಟೆಯಲ್ಲಿ ದೃಢಪಡಿಸಿ."
    return f"Official data.gov.in Agmarknet records: {details}. Match grade, unit, and arrival date, and confirm with the mandi before selling."


def _agent_chat(agent_id: str, inputs: dict[str, Any], user_id: int) -> dict[str, Any]:
    question = _required_text(inputs, "question", "Message")
    history = inputs.get("history", [])
    previous_messages = [
        item.get("content", "")
        for item in history
        if isinstance(item, dict) and item.get("role") == "user" and isinstance(item.get("content"), str)
    ] if isinstance(history, list) else []
    context = " ".join((previous_messages + [question])[-12:])
    lower = context.lower()
    account_context = _account_chat_context(user_id)
    profile_crops = [item.strip() for item in account_context.get("crops", []) if isinstance(item, str) and item.strip()]
    selected_crop = inputs.get("crop") if isinstance(inputs.get("crop"), str) else None
    crop_candidates = [selected_crop] if selected_crop else []
    crop_candidates.extend(CHAT_CROPS)
    crop_candidates.extend(profile_crops)
    crop = next(
        (name for name in crop_candidates if name and re.search(rf"\b{re.escape(name)}\b", lower)),
        profile_crops[0] if profile_crops else None,
    )
    state = str(inputs.get("state") or account_context.get("state") or "").strip()
    district = str(inputs.get("district") or account_context.get("district") or "").strip()
    location = str(inputs.get("location") or account_context.get("location") or "").strip()
    parsed: dict[str, Any] = {}
    if crop:
        parsed["crop"] = crop.strip().title()
    if location:
        parsed["location"] = location

    ph = _chat_number(context, r"p\s*\.?\s*h")
    nitrogen = _chat_number(context, "nitrogen|\\bn")
    phosphorus = _chat_number(context, "phosphorus|\\bp")
    potassium = _chat_number(context, "potassium|\\bk")
    organic_matter = _chat_number(context, "organic\\s+matter")
    moisture = _chat_number(context, "moisture")
    if ph is not None:
        parsed["ph"] = ph
    if nitrogen is not None:
        parsed["nitrogen"] = nitrogen
    if phosphorus is not None:
        parsed["phosphorus"] = phosphorus
    if potassium is not None:
        parsed["potassium"] = potassium
    if organic_matter is not None:
        parsed["organic_matter"] = organic_matter
    if moisture is not None:
        parsed["moisture"] = moisture

    area = _chat_number(context, "acres?|acre")
    quantity = _chat_number(context, "kg|kilograms?")
    rainfall = _chat_number(context, "rainfall|rain|mm")
    temperature = _chat_number(context, "temperature|temp|°?c")
    distance = _chat_number(context, "km|kilometers?|kilometres?")
    duration = _chat_number(context, "days?|duration")
    horizon = _chat_number(context, "days?|horizon")
    if area is not None:
        parsed["area_acres"] = area
    if quantity is not None:
        parsed["quantity_kg"] = quantity
    if rainfall is not None:
        parsed["rainfall_mm"] = rainfall
    if temperature is not None:
        parsed["temperature_c"] = temperature
    if distance is not None:
        parsed["distance_km"] = distance
    if duration is not None:
        parsed["growth_days"] = duration
        parsed["horizon_days"] = duration

    date_match = re.search(r"\b(20\d{2}-\d{2}-\d{2})\b", context)
    if date_match:
        parsed["planting_date"] = date_match.group(1)
    if "loam" in lower:
        parsed["soil_type"] = "loam"
    elif "clay" in lower:
        parsed["soil_type"] = "clay"
    elif "sandy" in lower or "sand" in lower:
        parsed["soil_type"] = "sandy"
    elif "black soil" in lower:
        parsed["soil_type"] = "black"
    elif "red soil" in lower:
        parsed["soil_type"] = "red"
    season = next((name for name in ("kharif", "rabi", "zaid", "summer", "monsoon") if name in lower), None)
    if season:
        parsed["season"] = season.title()
    order_match = re.search(r"\bORD[- ]?\d+\b", context, re.IGNORECASE)
    if order_match:
        parsed["order_id"] = order_match.group(0).replace(" ", "-").upper()
    statuses = ("confirmed", "in transit", "delivered", "pending", "cancelled")
    order_status = next((value.title() for value in statuses if value in lower), None)
    if order_status:
        parsed["order_status"] = order_status
    parsed["symptoms"] = question
    parsed["observations"] = question

    requirements = {
        "crop-disease-detection": (("crop", "crop name"),),
        "smart-irrigation": (("crop", "crop"), ("area_acres", "field area in acres")),
        "soil-analysis": (("ph", "soil pH"), ("nitrogen", "nitrogen (N)"), ("phosphorus", "phosphorus (P)"), ("potassium", "potassium (K)")),
        "crop-recommendation": (("soil_type", "soil type"), ("season", "season")),
        "weather-prediction": (),
        "market-price-intelligence": (("crop", "crop or commodity"),),
        "government-scheme": (),
        "fertilizer-recommendation": (("crop", "crop"), ("ph", "soil pH"), ("nitrogen", "nitrogen (N)"), ("phosphorus", "phosphorus (P)"), ("potassium", "potassium (K)")),
        "harvest-prediction": (("crop", "crop"), ("planting_date", "planting date in YYYY-MM-DD format"), ("growth_days", "expected crop duration in days")),
        "farmer-ai-chatbot": (),
        "smart-crop-search": (("crop", "crop or commodity"),),
        "crop-quality-analysis": (("crop", "crop"),),
        "price-comparison": (("crop", "crop or commodity"),),
        "logistics": (("distance_km", "distance in km"), ("quantity_kg", "shipment weight in kg")),
        "supplier-recommendation": (("crop", "crop"),),
        "demand-prediction": (("crop", "crop"),),
        "order-management": (("order_id", "order ID, such as ORD-1042"),),
        "buyer-ai-chatbot": (),
    }
    missing = [label for key, label in requirements[agent_id] if key not in parsed]
    if missing:
        return {
            "summary": "To help with that, please reply with " + ", ".join(missing) + ".",
            "disclaimer": "You can provide the details naturally in your next message; this chat keeps the current conversation context.",
        }

    if agent_id == "crop-recommendation":
        parsed["season"] = season
    if agent_id == "weather-prediction" and not any(key in parsed for key in ("rainfall_mm", "temperature_c")):
        return {"summary": "Please include an observed or forecast rainfall amount in mm or a temperature in °C. I can only give planning alerts from values you provide."}
    if agent_id == "government-scheme":
        result = _run_agent(agent_id, parsed, user_id)
    elif agent_id in ("farmer-ai-chatbot", "buyer-ai-chatbot"):
        language = str(inputs.get("language", "en")).lower()
        response_language = _agriculture_chat_language(context, language)
        topic = _agriculture_chat_topic(context)
        buyer_search_terms = (
            "buy", "purchase", "find", "looking for", "available", "supplier", "source",
            "listing", "offer", "quote", "need", "have", "how much", "cost", "ಖರೀದಿ", "ಲಭ್ಯ", "ಮಾರಾಟಗಾರ",
        )
        is_buyer_search = any(term in context.casefold() for term in buyer_search_terms)
        if topic == "market":
            answer = _live_market_chat_answer(crop, state, district, response_language)
        elif agent_id == "buyer-ai-chatbot" and is_buyer_search:
            answer = _buyer_listing_chat_answer(crop, response_language)
        else:
            answer = _buyer_chat(context, language) if agent_id == "buyer-ai-chatbot" else _farmer_chat(context, language)
        if crop and location:
            if response_language == "kn":
                answer = f"ನಿಮ್ಮ ಪ್ರೊಫೈಲ್ ಸಂದರ್ಭ: {crop}, {location}. ಸ್ಥಳೀಯ ಶಿಫಾರಸುಗಳನ್ನು KVK ಅಥವಾ ಕೃಷಿ ಅಧಿಕಾರಿಯೊಂದಿಗೆ ದೃಢಪಡಿಸಿ.\n\n{answer}"
            else:
                answer = f"Profile context: {crop} near {location}. Confirm local recommendations with your KVK or agriculture officer.\n\n{answer}"
        disclaimer = (
            "General guidance only. App listings come from farmer accounts; live market data is shown only when the official feed responds."
            if agent_id == "buyer-ai-chatbot"
            else "General guidance only; verify local recommendations with a qualified agriculture professional."
        )
        result = {"summary": answer, "disclaimer": disclaimer}
    else:
        result = _run_agent(agent_id, parsed, user_id)

    lines = [result.get("summary", "")]
    for key in ("recommendations", "offers", "suppliers", "schemes"):
        values = result.get(key)
        if not isinstance(values, list) or not values:
            continue
        for item in values:
            if isinstance(item, dict):
                detail = "; ".join(f"{name.replace('_', ' ')}: {value}" for name, value in item.items())
                lines.append(f"- {detail}")
            else:
                lines.append(f"- {item}")
    if result.get("disclaimer"):
        lines.append(result["disclaimer"])
    return {"summary": "\n".join(line for line in lines if line)}


def _run_agent(agent_id: str, inputs: dict[str, Any], user_id: int) -> dict[str, Any]:
    if "question" in inputs:
        return _agent_chat(agent_id, inputs, user_id)
    if agent_id == "soil-analysis":
        soil = _soil_result(inputs)
        with get_connection() as connection:
            cursor = connection.execute(
                "INSERT INTO soil_analyses (user_id, created_at, inputs_json, result_json) VALUES (?, ?, ?, ?)",
                (
                    user_id,
                    datetime.now(timezone.utc).isoformat(),
                    json.dumps(inputs, ensure_ascii=False),
                    json.dumps(soil, ensure_ascii=False),
                ),
            )
            soil["analysis_id"] = cursor.lastrowid
        return {"summary": f"Soil screening score: {soil['score']}/100 ({soil['classification']}).", **soil}

    if agent_id == "crop-disease-detection":
        crop = _required_text(inputs, "crop", "Crop")
        symptoms = _required_text(inputs, "symptoms", "Observed symptoms")
        return {
            "summary": f"Symptom notes recorded for {crop}.",
            "recommendations": [
                f"Document where and when these symptoms appeared: {symptoms[:240]}",
                "Inspect several plants and both leaf surfaces; note whether symptoms are spreading.",
                "Take a clear sample/photo to a local agricultural extension service before choosing treatment.",
            ],
            "disclaimer": "This prototype does not classify uploaded images or confirm a disease. Do not apply pesticides solely from this response.",
        }

    if agent_id == "smart-irrigation":
        crop = _required_text(inputs, "crop", "Crop")
        area = _number(inputs, "area_acres", "Field area", 0.01, 100000)
        rainfall = _number(inputs, "rainfall_mm", "Rainfall", 0, 1000) if inputs.get("rainfall_mm") not in (None, "") else 0
        moisture = _number(inputs, "soil_moisture", "Soil moisture", 0, 100) if inputs.get("soil_moisture") not in (None, "") else None
        weekly_mm = {"rice": 35, "wheat": 25, "maize": 30, "tomato": 25, "cotton": 30}.get(crop.lower(), 25)
        net_mm = max(0, weekly_mm - rainfall)
        liters = round(net_mm * area * 4046.86)
        recommendations = [
            f"Planning estimate: about {weekly_mm} mm/week for {crop}; rainfall input offsets {rainfall:g} mm.",
            f"Estimated net water for {area:g} acre(s): {liters:,} liters this week.",
            "Split irrigation into suitable intervals and check root-zone moisture; adjust for soil, crop stage, and local weather.",
        ]
        if moisture is not None and moisture > 80:
            recommendations.insert(0, "Moisture reading is high; check for waterlogging before irrigating.")
        return {"summary": f"Estimated net irrigation: {liters:,} liters per week.", "recommendations": recommendations, "disclaimer": "Illustrative planning estimate, not a sensor reading or guaranteed crop water prescription."}

    if agent_id == "crop-recommendation":
        soil_type = _required_text(inputs, "soil_type", "Soil type").lower()
        season = _required_text(inputs, "season", "Season")
        mapping = {
            "loam": ["maize", "pulses", "vegetables"],
            "clay": ["rice", "sugarcane", "pulses (where drainage permits)"],
            "sandy": ["groundnut", "millets", "watermelon (with irrigation)"],
            "black": ["cotton", "sorghum", "pulses"],
            "red": ["millets", "groundnut", "pulses"],
        }
        crops = next((items for key, items in mapping.items() if key in soil_type), ["millets", "pulses", "locally adapted vegetables"])
        return {"summary": f"Candidate crops for {soil_type} soil in {season}: {', '.join(crops)}.", "recommendations": ["Check local sowing calendars, water availability, soil-test results, and district advisories before planting."]}

    if agent_id == "weather-prediction":
        rainfall = _number(inputs, "rainfall_mm", "Rainfall", 0, 2000) if inputs.get("rainfall_mm") not in (None, "") else None
        temperature = _number(inputs, "temperature_c", "Temperature", -30, 60) if inputs.get("temperature_c") not in (None, "") else None
        recommendations = []
        if rainfall is not None and rainfall >= 25:
            recommendations.append("Heavy-rain planning alert: check drainage and postpone irrigation if the root zone is wet.")
        if temperature is not None and temperature >= 35:
            recommendations.append("Heat planning alert: monitor crop stress and soil moisture; follow local advisories.")
        if not recommendations:
            recommendations.append("No alert can be inferred from the supplied observations. Check a current local forecast before field operations.")
        return {"summary": "Weather alerts based only on the values you entered.", "recommendations": recommendations, "disclaimer": "This agent is not connected to a forecast service and does not provide a weather prediction."}

    if agent_id == "market-price-intelligence":
        crop = _required_text(inputs, "crop", "Crop").lower()
        account = _account_chat_context(user_id)
        summary = _live_market_chat_answer(crop, account.get("state", ""), account.get("district", ""), "en")
        return {"summary": summary, "disclaimer": "Official data.gov.in records only; no estimated prices are generated."}

    if agent_id == "government-scheme":
        return {
            "summary": "Common schemes to check for current eligibility.",
            "schemes": [
                {"name": "PM-KISAN", "purpose": "Income support for eligible landholding farmer families.", "verify": "Check current rules and status on the official PM-KISAN portal."},
                {"name": "Kisan Credit Card (KCC)", "purpose": "Institutional credit for eligible agricultural needs.", "verify": "Ask a participating bank or cooperative about current criteria."},
                {"name": "Pradhan Mantri Fasal Bima Yojana (PMFBY)", "purpose": "Crop insurance subject to notified crops, areas, and enrollment windows.", "verify": "Check your state notification and current enrollment dates."},
            ],
            "disclaimer": "Eligibility, benefits, and application windows change. Only official government and bank sources can confirm eligibility.",
        }

    if agent_id == "fertilizer-recommendation":
        crop = _required_text(inputs, "crop", "Crop")
        soil = _soil_result(inputs)
        priorities = [f"Review {key.title()} based on the provided soil test ({value})." for key, value in soil["nutrient_status"].items()]
        return {"summary": f"Nutrient priorities for {crop} based on screening values.", "recommendations": priorities + soil["recommendations"], "disclaimer": "No fertilizer product or application rate is prescribed. Use a current lab report and locally approved crop recommendations."}

    if agent_id == "harvest-prediction":
        crop = _required_text(inputs, "crop", "Crop")
        planting_date_text = _required_text(inputs, "planting_date", "Planting date")
        days = int(_number(inputs, "growth_days", "Crop duration", 1, 1500))
        try:
            planting_date = date.fromisoformat(planting_date_text)
        except ValueError:
            raise HTTPException(status_code=422, detail="Planting date must use YYYY-MM-DD format.")
        expected = planting_date + timedelta(days=days)
        return {"summary": f"Estimated {crop} harvest window begins around {expected.isoformat()}.", "recommendations": [f"Planning estimate: {days} days after planting ({planting_date.isoformat()}).", "Confirm maturity using crop-specific field indicators and local conditions; growth duration varies with variety, weather, and management."]}

    if agent_id in ("farmer-ai-chatbot", "buyer-ai-chatbot"):
        question = _required_text(inputs, "question", "Question")
        language = str(inputs.get("language", "en")).lower()
        if _agriculture_chat_topic(question) == "market":
            account = _account_chat_context(user_id)
            return {
                "summary": _live_market_chat_answer(
                    str(inputs.get("crop") or "") or None,
                    account.get("state", ""),
                    account.get("district", ""),
                    _agriculture_chat_language(question, language),
                ),
                "disclaimer": "Official data.gov.in records only; no estimated prices are generated.",
            }
        if agent_id == "buyer-ai-chatbot":
            return {"summary": _buyer_chat(question, language), "disclaimer": "Farmer listings come from the SQLite marketplace; confirm availability, quality, and final price with the seller."}
        return {"summary": _farmer_chat(question, language), "disclaimer": "Rule-based general information; verify important decisions with qualified local experts."}

    if agent_id in ("smart-crop-search", "price-comparison"):
        crop = str(inputs.get("crop", "")).strip()
        quantity = _number(inputs, "quantity_kg", "Quantity", 0, 100000000) if inputs.get("quantity_kg") not in (None, "") else None
        location = str(inputs.get("location", "")).strip()
        offers = _search_active_listings(crop or None, location, quantity)
        offers.sort(key=lambda pair: (pair[0].unit.casefold(), pair[0].price_per_unit))
        records = [
            {
                "listing_id": listing.id,
                "crop": listing.name,
                "supplier": owner.name,
                "location": listing.location,
                "price": listing.price_per_unit,
                "unit": listing.unit,
                "available_quantity": listing.quantity,
                "quality": listing.quality,
            }
            for listing, owner in offers
        ]
        return {
            "summary": f"Found {len(records)} active SQLite listing(s).",
            "offers": records,
            "disclaimer": "Compare like units and quality grades; the seller must confirm current availability and final terms.",
        }

    if agent_id == "crop-quality-analysis":
        crop = _required_text(inputs, "crop", "Crop")
        observations = _required_text(inputs, "observations", "Observations")
        return {"summary": f"Quality observations recorded for {crop}: {observations[:240]}", "recommendations": ["Check representative samples for uniform size, visible damage, pests, mold, and freshness.", "Agree a grade and acceptance criteria with the supplier before purchase."], "disclaimer": "No image analysis or formal quality certification is performed."}

    if agent_id == "logistics":
        distance = _number(inputs, "distance_km", "Distance", 0, 100000)
        quantity = _number(inputs, "quantity_kg", "Shipment weight", 0.1, 100000000)
        tonnes = quantity / 1000
        estimate = round(distance * tonnes * 18, 2)
        return {"summary": f"Illustrative one-way transport estimate: ₹{estimate:,.2f}.", "recommendations": [f"Estimate uses {distance:g} km × {tonnes:g} tonne(s) × ₹18 per tonne-km.", "Request a carrier quote; actual costs depend on vehicle, route, loading, tolls, and return trip."], "disclaimer": "Planning estimate only; no shipment is booked or tracked."}

    if agent_id == "supplier-recommendation":
        crop = _required_text(inputs, "crop", "Crop")
        location = str(inputs.get("location", "")).strip()
        matches = _search_active_listings(crop, location)[:10]
        suppliers = [
            {
                "farmer": owner.name,
                "farm": owner.organization,
                "location": listing.location,
                "crop": listing.name,
                "quantity": listing.quantity,
                "unit": listing.unit,
                "price_per_unit": listing.price_per_unit,
            }
            for listing, owner in matches
        ]
        return {"summary": f"Found {len(suppliers)} active farmer listing(s) for {crop}.", "suppliers": suppliers, "disclaimer": "This list reflects current app records, not independent supplier verification."}

    if agent_id == "demand-prediction":
        crop = _required_text(inputs, "crop", "Crop")
        horizon = int(_number(inputs, "horizon_days", "Planning horizon", 1, 365)) if inputs.get("horizon_days") not in (None, "") else 30
        return {"summary": f"Demand outlook for {crop}: insufficient connected sales history for a data-based forecast over {horizon} days.", "recommendations": ["Use recent purchase orders, local seasonal calendars, and confirmed buyer commitments to plan volumes.", "Review this estimate weekly as market conditions change."], "disclaimer": "No historical sales dataset or forecasting model is connected."}

    if agent_id == "order-management":
        order_id = _required_text(inputs, "order_id", "Order ID")
        status = str(inputs.get("order_status", "")).strip() or "not provided"
        return {"summary": f"Order {order_id}: supplied status is '{status}'.", "recommendations": ["Contact the seller or carrier to confirm the latest status.", "This demo does not connect to a live order or delivery system."], "disclaimer": "No order was changed, placed, or tracked."}

    raise HTTPException(status_code=404, detail="Unknown agent.")


class AgentRunRequest(BaseModel):
    inputs: dict[str, Any] = Field(default_factory=dict)


class ChatRequest(BaseModel):
    question: str = Field(min_length=1, max_length=2000)
    language: str = Field(default="en", max_length=8)
    role: str = Field(default="farmer", pattern="^(farmer|buyer)$")


class SoilAnalysisRequest(BaseModel):
    ph: float = Field(ge=3, le=10)
    nitrogen: float = Field(ge=0, le=5000)
    phosphorus: float = Field(ge=0, le=5000)
    potassium: float = Field(ge=0, le=5000)
    organic_matter: float | None = Field(default=None, ge=0, le=20)
    moisture: float | None = Field(default=None, ge=0, le=100)
    crop: str | None = Field(default=None, max_length=100)


@app.post("/api/soil/analyze")
def analyze_soil(request: SoilAnalysisRequest, authorization: str | None = Header(default=None)) -> dict[str, Any]:
    user = _authenticated_user(authorization)
    inputs = request.model_dump(exclude_none=True)
    result = _soil_result(inputs)
    created_at = datetime.now(timezone.utc).isoformat()
    with get_connection() as connection:
        cursor = connection.execute(
            "INSERT INTO soil_analyses (user_id, created_at, inputs_json, result_json) VALUES (?, ?, ?, ?)",
            (user["id"], created_at, json.dumps(inputs), json.dumps(result, ensure_ascii=False)),
        )
        result["analysis_id"] = cursor.lastrowid
        result["created_at"] = created_at
    result["created_at"] = created_at
    return result


@app.get("/api/soil/history")
def soil_history(limit: int = 10, authorization: str | None = Header(default=None)) -> dict[str, list[dict[str, Any]]]:
    if not 1 <= limit <= 100:
        raise HTTPException(status_code=422, detail="Limit must be between 1 and 100.")
    user = _authenticated_user(authorization)
    with get_connection() as connection:
        rows = connection.execute(
            "SELECT id, created_at, inputs_json, result_json FROM soil_analyses WHERE user_id = ? ORDER BY id DESC LIMIT ?",
            (user["id"], limit),
        ).fetchall()
    return {
        "analyses": [
            {
                "id": row["id"],
                "created_at": row["created_at"],
                "inputs": json.loads(row["inputs_json"]),
                "result": json.loads(row["result_json"]),
            }
            for row in rows
        ]
    }


@app.post("/api/agents/{agent_id}/run")
def run_agent(
    agent_id: str,
    request: AgentRunRequest,
    authorization: str | None = Header(default=None),
) -> dict[str, Any]:
    user = _authenticated_user(authorization)
    if agent_id not in AGENTS:
        raise HTTPException(status_code=404, detail="Unknown agent.")
    required_role = "farmer" if agent_id in {agent["id"] for agent in FARMER_AGENTS} else "buyer"
    if user["role"] != required_role:
        raise HTTPException(status_code=403, detail="This AI agent is not available to your account.")
    result = _run_agent(agent_id, request.inputs, user["id"])
    _record_agent_run(user["id"], agent_id, request.inputs, result)
    if agent_id in ("farmer-ai-chatbot", "buyer-ai-chatbot"):
        question = str(request.inputs.get("question", "")).strip()
        _save_chat_exchange(user["id"], user["role"], question, result["summary"])
    return result


def _save_chat_exchange(user_id: int, role: str, question: str, answer: str) -> None:
    now = datetime.now(timezone.utc).isoformat()
    with SessionLocal() as session:
        conversation = session.scalar(
            select(Conversation)
            .where(Conversation.user_id == user_id, Conversation.role == role)
            .order_by(Conversation.id.desc())
            .limit(1)
        )
        if conversation is None:
            conversation = Conversation(user_id=user_id, role=role, created_at=now)
            session.add(conversation)
            session.flush()
        session.add_all(
            [
                ChatMessage(conversation_id=conversation.id, sender="user", content=question, created_at=now),
                ChatMessage(conversation_id=conversation.id, sender="assistant", content=answer, created_at=now),
            ]
        )
        session.commit()


@app.post("/api/chat")
def chat(request: ChatRequest, authorization: str | None = Header(default=None)) -> dict[str, str]:
    user = _authenticated_user(authorization)
    if user["role"] != request.role:
        raise HTTPException(status_code=403, detail="Chat role must match the signed-in account.")
    agent_id = "farmer-ai-chatbot" if request.role == "farmer" else "buyer-ai-chatbot"
    result = _run_agent(agent_id, {"question": request.question, "language": request.language}, user["id"])
    _record_agent_run(user["id"], agent_id, {"question": request.question, "language": request.language}, result)
    _save_chat_exchange(user["id"], request.role, request.question.strip(), result["summary"])
    return {"answer": result["summary"]}


@app.get("/api/chat/history")
def chat_history(
    role: str,
    authorization: str | None = Header(default=None),
) -> dict[str, Any]:
    if role not in ("farmer", "buyer"):
        raise HTTPException(status_code=422, detail="Role must be farmer or buyer.")
    user = _authenticated_user(authorization)
    if user["role"] != role:
        raise HTTPException(status_code=403, detail="Chat role must match the signed-in account.")
    with SessionLocal() as session:
        conversation = session.scalar(
            select(Conversation)
            .where(Conversation.user_id == user["id"], Conversation.role == role)
            .order_by(Conversation.id.desc())
            .limit(1)
        )
        if conversation is None:
            return {"conversation_id": None, "messages": []}
        return {
            "conversation_id": conversation.id,
            "messages": [
                {"sender": message.sender, "content": message.content, "created_at": message.created_at}
                for message in conversation.messages
            ],
        }


if __name__ == "__main__":
    import uvicorn

    uvicorn.run("backend.main:app", host="127.0.0.1", port=8010, reload=True)
