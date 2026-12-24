"""
TailorBooking: Cloud-Based Tailoring Appointment, Order Management,
and Delivery Scheduling System Using Flask and AWS.

Single-file Flask backend supporting two clearly separated runtime modes:
  1. AWS Mode  : Amazon DynamoDB (persistent storage) + Amazon SNS (notifications)
                 authenticated exclusively via Boto3's default credential chain
                 (IAM Roles / EC2 Instance Profiles). Zero hardcoded credentials.
  2. Local Mode: Persistent thread-safe JSON storage in instance/demo_data.json
                 plus local SNS simulation with full audit logging.
"""

from __future__ import annotations

import json
import logging
import os
import secrets
import tempfile
import threading
import uuid
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from functools import wraps
from pathlib import Path
from typing import Any

from flask import (
    Flask,
    jsonify,
    redirect,
    render_template,
    request,
    session,
    url_for,
)
from werkzeug.security import check_password_hash, generate_password_hash

try:
    import boto3
    from boto3.dynamodb.conditions import Key
    from botocore.config import Config as BotoConfig
    from botocore.exceptions import (
        BotoCoreError,
        ClientError,
        EndpointConnectionError,
        NoCredentialsError,
    )

    BOTO3_AVAILABLE = True
except ImportError:
    BOTO3_AVAILABLE = False
    Key = None
    BotoConfig = None
    BotoCoreError = Exception
    ClientError = Exception
    EndpointConnectionError = Exception
    NoCredentialsError = Exception


# ---------------------------------------------------------------------------
# Paths, Logging & Non-Secret Configuration
# ---------------------------------------------------------------------------

BASE_DIR = Path(__file__).resolve().parent
INSTANCE_DIR = BASE_DIR / "instance"
INSTANCE_DIR.mkdir(parents=True, exist_ok=True)

DEMO_DATA_PATH = Path(
    os.environ.get("LOCAL_DATA_PATH", str(INSTANCE_DIR / "demo_data.json"))
)
SECRET_KEY_PATH = INSTANCE_DIR / ".secret_key"

logging.basicConfig(
    level=os.environ.get("LOG_LEVEL", "INFO"),
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("TailorBooking")

# Non-secret AWS configuration (never hardcode access keys or secrets)
AWS_REGION = os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION") or "us-east-1"
SNS_TOPIC_ARN = os.environ.get("SNS_TOPIC_ARN", "").strip()
REQUESTED_APP_MODE = os.environ.get("APP_MODE", "auto").strip().lower()

TABLE_CONFIG = {
    "users": os.environ.get("DDB_USERS_TABLE", "TailorBooking_Users"),
    "services": os.environ.get("DDB_SERVICES_TABLE", "TailorBooking_Services"),
    "measurements": os.environ.get("DDB_MEASUREMENTS_TABLE", "TailorBooking_Measurements"),
    "appointments": os.environ.get("DDB_APPOINTMENTS_TABLE", "TailorBooking_Appointments"),
    "orders": os.environ.get("DDB_ORDERS_TABLE", "TailorBooking_Orders"),
    "deliveries": os.environ.get("DDB_DELIVERIES_TABLE", "TailorBooking_Deliveries"),
    "feedback": os.environ.get("DDB_FEEDBACK_TABLE", "TailorBooking_Feedback"),
    "notifications": os.environ.get("DDB_NOTIFICATIONS_TABLE", "TailorBooking_Notifications"),
}

TIME_SLOTS = [
    "09:30 AM",
    "11:00 AM",
    "12:30 PM",
    "02:30 PM",
    "04:00 PM",
    "05:30 PM",
    "07:00 PM",
]

APPOINTMENT_TYPES = [
    "Measurement",
    "First Fitting",
    "Alteration Drop-off",
    "Final Pickup",
    "Design Consultation",
]

APPOINTMENT_STATUSES = [
    "Pending",
    "Confirmed",
    "Completed",
    "Rescheduled",
    "Cancelled",
]

ORDER_STAGES = [
    "Order Placed",
    "Measured",
    "Cutting",
    "Stitching",
    "Trial Ready",
    "Finishing",
    "Ready for Delivery",
    "Delivered",
    "Cancelled",
]

ORDER_PRIORITIES = ["Standard", "Express", "Urgent"]
PAYMENT_STATUSES = ["Unpaid", "Deposit Paid", "Paid"]

DELIVERY_METHODS = ["Store Pickup", "Home Delivery"]
DELIVERY_WINDOWS = [
    "10:00 AM - 01:00 PM",
    "01:00 PM - 04:00 PM",
    "04:00 PM - 07:00 PM",
    "07:00 PM - 09:00 PM",
]
DELIVERY_STATUSES = [
    "Scheduled",
    "Ready for Pickup",
    "Dispatched",
    "Delivered",
    "Rescheduled",
    "Cancelled",
]

FEEDBACK_TYPES = ["Review", "Issue", "Alteration Request", "Delivery Delay"]
FEEDBACK_STATUSES = ["Open", "In Progress", "Resolved"]

MEASUREMENT_FIELDS = [
    "chest",
    "waist",
    "hips",
    "shoulder",
    "sleeve_length",
    "neck",
    "shirt_length",
    "inseam",
    "outseam",
    "thigh",
    "cuff",
]

SHOP_CAPACITY_PER_SLOT = int(os.environ.get("SHOP_CAPACITY_PER_SLOT", "3"))


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def today_str(offset_days: int = 0) -> str:
    return (date.today() + timedelta(days=offset_days)).isoformat()


def _load_or_create_secret_key() -> str:
    env_key = os.environ.get("FLASK_SECRET_KEY", "").strip()
    if env_key:
        return env_key
    if SECRET_KEY_PATH.exists():
        stored = SECRET_KEY_PATH.read_text(encoding="utf-8").strip()
        if stored:
            return stored
    generated = secrets.token_hex(32)
    try:
        SECRET_KEY_PATH.write_text(generated, encoding="utf-8")
    except OSError:
        logger.warning("Could not persist local session key; using ephemeral key.")
    return generated


def _generate_id(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:6].upper()}"


def _to_dynamodb(value: Any) -> Any:
    """Recursively convert floats to Decimal for DynamoDB serialization."""
    if isinstance(value, bool) or value is None:
        return value
    if isinstance(value, float):
        return Decimal(str(round(value, 2)))
    if isinstance(value, dict):
        return {k: _to_dynamodb(v) for k, v in value.items() if v is not None}
    if isinstance(value, list):
        return [_to_dynamodb(item) for item in value]
    return value


def _from_dynamodb(value: Any) -> Any:
    """Recursively convert DynamoDB Decimal values back to int/float."""
    if isinstance(value, Decimal):
        return int(value) if value % 1 == 0 else float(value)
    if isinstance(value, dict):
        return {k: _from_dynamodb(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_from_dynamodb(item) for item in value]
    return value


def _sanitize_user(user: dict[str, Any] | None) -> dict[str, Any] | None:
    if not user:
        return None
    return {k: v for k, v in user.items() if k != "password_hash"}


def _safe_float(value: Any, default: float = 0.0) -> float:
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _safe_int(value: Any, default: int = 0) -> int:
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return default


def _validate_date(value: str) -> bool:
    try:
        datetime.strptime(value, "%Y-%m-%d")
        return True
    except (TypeError, ValueError):
        return False


def _validate_email(value: str) -> bool:
    return bool(value and "@" in value and "." in value.split("@")[-1] and len(value) <= 120)


def _validate_phone(value: str) -> bool:
    digits = "".join(ch for ch in str(value or "") if ch.isdigit())
    return 7 <= len(digits) <= 15


# ---------------------------------------------------------------------------
# Realistic Domain Seed Data (Local Demo Mode)
# ---------------------------------------------------------------------------

def build_seed_data() -> dict[str, list[dict[str, Any]]]:
    """Generate realistic TailorBooking sample data for local demo persistence."""
    now = utc_now_iso()

    users = [
        {
            "user_id": "USR-ADMIN-01",
            "email": "admin@tailorbooking.local",
            "password_hash": generate_password_hash("Admin@123"),
            "full_name": "Kavita Nair",
            "phone": "+91 98201 10001",
            "role": "admin",
            "address": "Atelier House, MG Road, Bengaluru",
            "created_at": now,
        },
        {
            "user_id": "USR-TLR-01",
            "email": "aarav@tailorbooking.local",
            "password_hash": generate_password_hash("Tailor@123"),
            "full_name": "Aarav Kulkarni",
            "phone": "+91 98201 20001",
            "role": "tailor",
            "specialty": "Bespoke Suits & Formalwear",
            "experience_years": 14,
            "bio": "Savile-trained master cutter specializing in full-canvas three-piece suits, tuxedos, and structured blazers.",
            "availability_status": "Available",
            "rating": 4.9,
            "created_at": now,
        },
        {
            "user_id": "USR-TLR-02",
            "email": "meera@tailorbooking.local",
            "password_hash": generate_password_hash("Tailor@123"),
            "full_name": "Meera Deshmukh",
            "phone": "+91 98201 20002",
            "role": "tailor",
            "specialty": "Bridal & Ethnic Couture",
            "experience_years": 11,
            "bio": "Specialist in hand-finished bridal lehengas, zardozi blouses, silk sarees, and celebratory sherwanis.",
            "availability_status": "Available",
            "rating": 4.9,
            "created_at": now,
        },
        {
            "user_id": "USR-TLR-03",
            "email": "rohan@tailorbooking.local",
            "password_hash": generate_password_hash("Tailor@123"),
            "full_name": "Rohan Verma",
            "phone": "+91 98201 20003",
            "role": "tailor",
            "specialty": "Alterations & Express Tailoring",
            "experience_years": 8,
            "bio": "Precision alteration specialist handling dress reshaping, denim hemming, sleeve tapering, and 48-hour shirt tailoring.",
            "availability_status": "Available",
            "rating": 4.7,
            "created_at": now,
        },
        {
            "user_id": "USR-CST-01",
            "email": "ananya@tailorbooking.local",
            "password_hash": generate_password_hash("Customer@123"),
            "full_name": "Ananya Sharma",
            "phone": "+91 98450 31001",
            "role": "customer",
            "address": "42 Indiranagar 12th Main, Bengaluru",
            "created_at": now,
        },
        {
            "user_id": "USR-CST-02",
            "email": "vikram@tailorbooking.local",
            "password_hash": generate_password_hash("Customer@123"),
            "full_name": "Vikram Mehta",
            "phone": "+91 98450 31002",
            "role": "customer",
            "address": "18 Koramangala 4th Block, Bengaluru",
            "created_at": now,
        },
    ]

    services = [
        {
            "service_id": "SRV-001",
            "name": "Bespoke Two-Piece Suit",
            "category": "Bespoke",
            "description": "Custom drafted pattern with basted fitting, hand-rolled lapels, Italian horn buttons, and personalized lining.",
            "base_price": 18500,
            "duration_days": 14,
            "appointment_minutes": 60,
            "fabric_options": ["Super 120s Wool", "Charcoal Flannel", "Navy Tropical Wool", "Customer Fabric"],
            "image": "/static/images/bespoke-suit.jpg",
            "active": True,
            "created_at": now,
        },
        {
            "service_id": "SRV-002",
            "name": "Custom Tailored Dress Shirt",
            "category": "Formalwear",
            "description": "Precision collar, cuff, and yoke tailoring with single-needle French seams and mother-of-pearl buttons.",
            "base_price": 2400,
            "duration_days": 5,
            "appointment_minutes": 30,
            "fabric_options": ["Egyptian Cotton Poplin", "Giza Oxford", "Pure Linen", "Customer Fabric"],
            "image": "/static/images/alterations-fabric.jpg",
            "active": True,
            "created_at": now,
        },
        {
            "service_id": "SRV-003",
            "name": "Bridal Lehenga & Blouse Couture",
            "category": "Ethnic & Bridal",
            "description": "Sculpted blouse and flared lehenga tailoring with can-can layering, concealed zippers, and delicate hand finishing.",
            "base_price": 12500,
            "duration_days": 16,
            "appointment_minutes": 60,
            "fabric_options": ["Raw Silk", "Banarasi Brocade", "Velvet & Organza", "Customer Fabric"],
            "image": "/static/images/ethnic-bridal.jpg",
            "active": True,
            "created_at": now,
        },
        {
            "service_id": "SRV-004",
            "name": "Royal Sherwani & Kurta Set",
            "category": "Ethnic & Bridal",
            "description": "Tailored ceremonial sherwani with mandarin collar, embroidered cuffs, and matching churidar or tailored trousers.",
            "base_price": 15000,
            "duration_days": 14,
            "appointment_minutes": 60,
            "fabric_options": ["Matka Silk", "Chanderi Silk", "Jacquard Brocade", "Customer Fabric"],
            "image": "/static/images/ethnic-bridal.jpg",
            "active": True,
            "created_at": now,
        },
        {
            "service_id": "SRV-005",
            "name": "Pleated or Slim Dress Trousers",
            "category": "Formalwear",
            "description": "High-rise or modern slim trousers with side adjusters, extended waistband tab, and custom cuff break.",
            "base_price": 3200,
            "duration_days": 6,
            "appointment_minutes": 30,
            "fabric_options": ["Worsted Wool", "Cotton Twill", "Linen Blend", "Customer Fabric"],
            "image": "/static/images/bespoke-suit.jpg",
            "active": True,
            "created_at": now,
        },
        {
            "service_id": "SRV-006",
            "name": "Jacket & Blazer Restyling",
            "category": "Alterations",
            "description": "Shoulder refinement, waist suppression, sleeve shortening with working buttons, and lining repair.",
            "base_price": 1800,
            "duration_days": 4,
            "appointment_minutes": 30,
            "fabric_options": ["Existing Garment", "Matching Lining"],
            "image": "/static/images/hero-atelier.jpg",
            "active": True,
            "created_at": now,
        },
        {
            "service_id": "SRV-007",
            "name": "Dress & Evening Gown Alteration",
            "category": "Alterations",
            "description": "Precision hemming, bodice tapering, strap adjustment, and invisible zipper replacement for gowns and dresses.",
            "base_price": 1400,
            "duration_days": 3,
            "appointment_minutes": 30,
            "fabric_options": ["Existing Garment"],
            "image": "/static/images/alterations-fabric.jpg",
            "active": True,
            "created_at": now,
        },
        {
            "service_id": "SRV-008",
            "name": "Express 48-Hour Hem & Taper",
            "category": "Express",
            "description": "Priority turnaround for urgent trousers hemming, shirt waist tapering, and seam repairs.",
            "base_price": 950,
            "duration_days": 2,
            "appointment_minutes": 20,
            "fabric_options": ["Existing Garment"],
            "image": "/static/images/alterations-fabric.jpg",
            "active": True,
            "created_at": now,
        },
    ]

    measurements = [
        {
            "customer_id": "USR-CST-01",
            "profile_id": "MSR-101",
            "profile_name": "Evening & Bridal Blouse Fit",
            "garment_type": "Ethnic & Bridal",
            "unit": "in",
            "measurements": {
                "chest": 34.5,
                "waist": 28.0,
                "hips": 37.0,
                "shoulder": 14.5,
                "sleeve_length": 11.5,
                "neck": 13.5,
                "shirt_length": 15.0,
                "inseam": 0,
                "outseam": 40.5,
                "thigh": 0,
                "cuff": 10.5,
            },
            "notes": "Prefers padded silk lining and comfortable armhole ease.",
            "recorded_by": "Meera Deshmukh",
            "updated_at": now,
        },
        {
            "customer_id": "USR-CST-02",
            "profile_id": "MSR-102",
            "profile_name": "Classic Bespoke Suit Fit",
            "garment_type": "Bespoke",
            "unit": "in",
            "measurements": {
                "chest": 40.5,
                "waist": 33.5,
                "hips": 40.0,
                "shoulder": 18.2,
                "sleeve_length": 25.0,
                "neck": 15.8,
                "shirt_length": 30.0,
                "inseam": 31.5,
                "outseam": 41.5,
                "thigh": 23.0,
                "cuff": 8.5,
            },
            "notes": "Slight right shoulder slope; prefers minimal trouser break.",
            "recorded_by": "Aarav Kulkarni",
            "updated_at": now,
        },
    ]

    appointments = [
        {
            "appointment_id": "APT-2001",
            "customer_id": "USR-CST-01",
            "customer_name": "Ananya Sharma",
            "customer_phone": "+91 98450 31001",
            "customer_email": "ananya@tailorbooking.local",
            "service_id": "SRV-003",
            "service_name": "Bridal Lehenga & Blouse Couture",
            "appointment_type": "First Fitting",
            "appointment_date": today_str(1),
            "time_slot": "11:00 AM",
            "tailor_id": "USR-TLR-02",
            "tailor_name": "Meera Deshmukh",
            "status": "Confirmed",
            "notes": "Bring bridal footwear to verify lehenga hem height.",
            "linked_order_id": "ORD-1001",
            "delivery_preference": "Home Delivery",
            "delivery_address": "42 Indiranagar 12th Main, Bengaluru",
            "created_at": now,
            "updated_at": now,
        },
        {
            "appointment_id": "APT-2002",
            "customer_id": "USR-CST-02",
            "customer_name": "Vikram Mehta",
            "customer_phone": "+91 98450 31002",
            "customer_email": "vikram@tailorbooking.local",
            "service_id": "SRV-001",
            "service_name": "Bespoke Two-Piece Suit",
            "appointment_type": "Measurement",
            "appointment_date": today_str(2),
            "time_slot": "04:00 PM",
            "tailor_id": "USR-TLR-01",
            "tailor_name": "Aarav Kulkarni",
            "status": "Confirmed",
            "notes": "Navy wool swatch selected for boardroom suit.",
            "linked_order_id": "ORD-1002",
            "delivery_preference": "Store Pickup",
            "delivery_address": "",
            "created_at": now,
            "updated_at": now,
        },
        {
            "appointment_id": "APT-2003",
            "customer_id": "USR-CST-01",
            "customer_name": "Ananya Sharma",
            "customer_phone": "+91 98450 31001",
            "customer_email": "ananya@tailorbooking.local",
            "service_id": "SRV-007",
            "service_name": "Dress & Evening Gown Alteration",
            "appointment_type": "Alteration Drop-off",
            "appointment_date": today_str(3),
            "time_slot": "02:30 PM",
            "tailor_id": "",
            "tailor_name": "Unassigned",
            "status": "Pending",
            "notes": "Silk cocktail dress hem needs raising by 1.5 inches.",
            "linked_order_id": "",
            "delivery_preference": "Home Delivery",
            "delivery_address": "42 Indiranagar 12th Main, Bengaluru",
            "created_at": now,
            "updated_at": now,
        },
    ]

    orders = [
        {
            "order_id": "ORD-1001",
            "appointment_id": "APT-2001",
            "customer_id": "USR-CST-01",
            "customer_name": "Ananya Sharma",
            "customer_phone": "+91 98450 31001",
            "customer_email": "ananya@tailorbooking.local",
            "tailor_id": "USR-TLR-02",
            "tailor_name": "Meera Deshmukh",
            "service_id": "SRV-003",
            "service_name": "Bridal Lehenga & Blouse Couture",
            "garment_title": "Burgundy Raw Silk Bridal Lehenga",
            "fabric_choice": "Raw Silk",
            "color_notes": "Deep Burgundy with Antique Gold Zari",
            "quantity": 1,
            "total_price": 12500,
            "payment_status": "Deposit Paid",
            "measurement_profile_id": "MSR-101",
            "measurement_snapshot": measurements[0]["measurements"],
            "stage": "Trial Ready",
            "priority": "Express",
            "estimated_delivery_date": today_str(5),
            "stage_history": [
                {"stage": "Order Placed", "note": "Booking confirmed with silk swatch reservation.", "updated_by": "Kavita Nair", "timestamp": now},
                {"stage": "Measured", "note": "Bridal blouse & lehenga measurements locked.", "updated_by": "Meera Deshmukh", "timestamp": now},
                {"stage": "Cutting", "note": "Panel cutting complete with border alignment.", "updated_by": "Meera Deshmukh", "timestamp": now},
                {"stage": "Stitching", "note": "Blouse assembly and can-can skirt stitched.", "updated_by": "Meera Deshmukh", "timestamp": now},
                {"stage": "Trial Ready", "note": "Ready for customer's first fitting session.", "updated_by": "Meera Deshmukh", "timestamp": now},
            ],
            "created_at": now,
            "updated_at": now,
        },
        {
            "order_id": "ORD-1002",
            "appointment_id": "APT-2002",
            "customer_id": "USR-CST-02",
            "customer_name": "Vikram Mehta",
            "customer_phone": "+91 98450 31002",
            "customer_email": "vikram@tailorbooking.local",
            "tailor_id": "USR-TLR-01",
            "tailor_name": "Aarav Kulkarni",
            "service_id": "SRV-001",
            "service_name": "Bespoke Two-Piece Suit",
            "garment_title": "Midnight Navy Two-Piece Suit",
            "fabric_choice": "Super 120s Wool",
            "color_notes": "Midnight Navy with Bemberg Burgundy Lining",
            "quantity": 1,
            "total_price": 18500,
            "payment_status": "Deposit Paid",
            "measurement_profile_id": "MSR-102",
            "measurement_snapshot": measurements[1]["measurements"],
            "stage": "Stitching",
            "priority": "Standard",
            "estimated_delivery_date": today_str(9),
            "stage_history": [
                {"stage": "Order Placed", "note": "Order logged for bespoke canvas suit.", "updated_by": "Kavita Nair", "timestamp": now},
                {"stage": "Measured", "note": "Full posture and drape measurements captured.", "updated_by": "Aarav Kulkarni", "timestamp": now},
                {"stage": "Cutting", "note": "Wool panels chalked and hand-cut.", "updated_by": "Aarav Kulkarni", "timestamp": now},
                {"stage": "Stitching", "note": "Horsehair canvas basting in progress.", "updated_by": "Aarav Kulkarni", "timestamp": now},
            ],
            "created_at": now,
            "updated_at": now,
        },
        {
            "order_id": "ORD-1003",
            "appointment_id": "",
            "customer_id": "USR-CST-02",
            "customer_name": "Vikram Mehta",
            "customer_phone": "+91 98450 31002",
            "customer_email": "vikram@tailorbooking.local",
            "tailor_id": "USR-TLR-03",
            "tailor_name": "Rohan Verma",
            "service_id": "SRV-002",
            "service_name": "Custom Tailored Dress Shirt",
            "garment_title": "Crisp White Egyptian Cotton Shirt (x2)",
            "fabric_choice": "Egyptian Cotton Poplin",
            "color_notes": "Optic White, Semi-Spread Collar",
            "quantity": 2,
            "total_price": 4800,
            "payment_status": "Paid",
            "measurement_profile_id": "MSR-102",
            "measurement_snapshot": measurements[1]["measurements"],
            "stage": "Ready for Delivery",
            "priority": "Standard",
            "estimated_delivery_date": today_str(1),
            "stage_history": [
                {"stage": "Order Placed", "note": "Repeat order from Classic Fit profile.", "updated_by": "Kavita Nair", "timestamp": now},
                {"stage": "Stitching", "note": "Single-needle stitching completed.", "updated_by": "Rohan Verma", "timestamp": now},
                {"stage": "Finishing", "note": "Steam pressed and collar stays inserted.", "updated_by": "Rohan Verma", "timestamp": now},
                {"stage": "Ready for Delivery", "note": "Packed in breathable garment bag.", "updated_by": "Rohan Verma", "timestamp": now},
            ],
            "created_at": now,
            "updated_at": now,
        },
    ]

    deliveries = [
        {
            "delivery_id": "DEL-3001",
            "order_id": "ORD-1003",
            "customer_id": "USR-CST-02",
            "customer_name": "Vikram Mehta",
            "customer_phone": "+91 98450 31002",
            "method": "Home Delivery",
            "scheduled_date": today_str(1),
            "time_window": "04:00 PM - 07:00 PM",
            "address": "18 Koramangala 4th Block, Bengaluru",
            "courier_name": "Atelier Courier - Suresh",
            "status": "Scheduled",
            "customer_confirmed": True,
            "notes": "Garment hanger bag; call 15 mins prior to arrival.",
            "updated_at": now,
        },
        {
            "delivery_id": "DEL-3002",
            "order_id": "ORD-1001",
            "customer_id": "USR-CST-01",
            "customer_name": "Ananya Sharma",
            "customer_phone": "+91 98450 31001",
            "method": "Home Delivery",
            "scheduled_date": today_str(5),
            "time_window": "01:00 PM - 04:00 PM",
            "address": "42 Indiranagar 12th Main, Bengaluru",
            "courier_name": "Pending Assignment",
            "status": "Scheduled",
            "customer_confirmed": False,
            "notes": "Tentative post-trial delivery date.",
            "updated_at": now,
        },
    ]

    feedback = [
        {
            "feedback_id": "FBK-4001",
            "customer_id": "USR-CST-02",
            "customer_name": "Vikram Mehta",
            "order_id": "ORD-1003",
            "appointment_id": "",
            "type": "Review",
            "rating": 5,
            "subject": "Impeccable shirt collar finish",
            "message": "The collar roll and cuff sizing on my previous Giza shirt order were spotless. Excited for the navy suit next!",
            "status": "Resolved",
            "admin_response": "Thank you Vikram! We saved your exact collar note in your Classic Bespoke profile.",
            "resolved_by": "Kavita Nair",
            "created_at": now,
            "updated_at": now,
        },
        {
            "feedback_id": "FBK-4002",
            "customer_id": "USR-CST-01",
            "customer_name": "Ananya Sharma",
            "order_id": "ORD-1001",
            "appointment_id": "APT-2001",
            "type": "Alteration Request",
            "rating": None,
            "subject": "Extra tassel finish on lehenga drawstring",
            "message": "Could we include handmade silk latkans matching the antique gold border before final finishing?",
            "status": "Open",
            "admin_response": "",
            "resolved_by": "",
            "created_at": now,
            "updated_at": now,
        },
    ]

    notifications = [
        {
            "notification_id": "NTF-5001",
            "event_type": "APPOINTMENT_CONFIRMED",
            "recipient_id": "USR-CST-01",
            "recipient_name": "Ananya Sharma",
            "recipient_contact": "ananya@tailorbooking.local",
            "subject": "TailorBooking: Fitting Confirmed (APT-2001)",
            "message": f"Hello Ananya Sharma, your First Fitting for Bridal Lehenga & Blouse Couture with Meera Deshmukh is confirmed for {today_str(1)} at 11:00 AM.",
            "related_entity_id": "APT-2001",
            "channel": "LOCAL_SIMULATED_SNS",
            "sns_message_id": "SIM-SNS-SEED-001",
            "delivery_status": "SIMULATED",
            "created_at": now,
        },
        {
            "notification_id": "NTF-5002",
            "event_type": "ORDER_STAGE_UPDATED",
            "recipient_id": "USR-CST-02",
            "recipient_name": "Vikram Mehta",
            "recipient_contact": "vikram@tailorbooking.local",
            "subject": "TailorBooking: Order Ready for Delivery (ORD-1003)",
            "message": f"Great news Vikram Mehta! Your order Crisp White Egyptian Cotton Shirt (x2) is now Ready for Delivery. Scheduled delivery window: {today_str(1)}, 04:00 PM - 07:00 PM.",
            "related_entity_id": "ORD-1003",
            "channel": "LOCAL_SIMULATED_SNS",
            "sns_message_id": "SIM-SNS-SEED-002",
            "delivery_status": "SIMULATED",
            "created_at": now,
        },
    ]

    return {
        "users": users,
        "services": services,
        "measurements": measurements,
        "appointments": appointments,
        "orders": orders,
        "deliveries": deliveries,
        "feedback": feedback,
        "notifications": notifications,
    }


# ---------------------------------------------------------------------------
# Data Store Abstraction (DynamoDB AWS Mode vs Local JSON Demo Mode)
# ---------------------------------------------------------------------------

class DataStoreError(Exception):
    """Raised when persistent storage encounters an operational error."""

    def __init__(self, message: str, status_code: int = 500, code: str = "STORAGE_ERROR"):
        super().__init__(message)
        self.message = message
        self.status_code = status_code
        self.code = code


class TailorBookingStore:
    """Unified repository layer separating AWS DynamoDB/SNS and Local Demo JSON."""

    KEY_SCHEMAS = {
        "users": ("user_id", None),
        "services": ("service_id", None),
        "measurements": ("customer_id", "profile_id"),
        "appointments": ("appointment_id", None),
        "orders": ("order_id", None),
        "deliveries": ("delivery_id", None),
        "feedback": ("feedback_id", None),
        "notifications": ("notification_id", None),
    }

    def __init__(self) -> None:
        self.lock = threading.RLock()
        self.mode = "local"  # "aws" or "local"
        self.mode_reason = "Running in Local Demo Mode with persistent JSON storage."
        self.dynamodb = None
        self.sns_client = None
        self.tables: dict[str, Any] = {}
        self._init_backend()

    def _init_backend(self) -> None:
        explicit_aws_env = any(
            [
                os.environ.get("DDB_USERS_TABLE"),
                os.environ.get("SNS_TOPIC_ARN"),
                os.environ.get("USE_AWS_IN_AUTO", "").lower() == "true",
            ]
        )

        if REQUESTED_APP_MODE == "local":
            self._activate_local("APP_MODE=local explicitly configured.")
            return

        if REQUESTED_APP_MODE == "aws" or (REQUESTED_APP_MODE == "auto" and explicit_aws_env):
            if not BOTO3_AVAILABLE:
                if REQUESTED_APP_MODE == "aws":
                    logger.error("APP_MODE=aws requested, but boto3 is not installed.")
                self._activate_local("boto3 package unavailable; falling back to Local Demo Mode.")
                return
            try:
                cfg = BotoConfig(
                    region_name=AWS_REGION,
                    connect_timeout=3,
                    read_timeout=5,
                    retries={"max_attempts": 2, "mode": "standard"},
                )
                dynamodb = boto3.resource("dynamodb", region_name=AWS_REGION, config=cfg)
                sns_client = boto3.client("sns", region_name=AWS_REGION, config=cfg)

                # Verify IAM credentials and table accessibility on primary table
                primary_table = dynamodb.Table(TABLE_CONFIG["users"])
                primary_table.load()

                self.dynamodb = dynamodb
                self.sns_client = sns_client
                self.tables = {
                    name: dynamodb.Table(tbl_name) for name, tbl_name in TABLE_CONFIG.items()
                }
                self.mode = "aws"
                self.mode_reason = (
                    f"Connected to Amazon DynamoDB in {AWS_REGION} via Boto3 default IAM chain."
                )
                logger.info(self.mode_reason)
                return
            except (NoCredentialsError, EndpointConnectionError, ClientError, BotoCoreError) as exc:
                if REQUESTED_APP_MODE == "aws":
                    # Stay in AWS mode when explicitly forced so misconfiguration is transparent
                    self.mode = "aws"
                    self.mode_reason = f"AWS Mode configured but unreachable: {exc}"
                    logger.error(self.mode_reason)
                    return
                logger.warning("AWS auto-detection failed (%s). Using Local Demo Mode.", exc)
                self._activate_local(
                    "AWS credentials or DynamoDB tables not reachable; running in Local Demo Mode."
                )
                return

        self._activate_local(
            "Local Demo Mode active (set APP_MODE=aws on EC2 with an IAM role to use DynamoDB & SNS)."
        )

    def _activate_local(self, reason: str) -> None:
        self.mode = "local"
        self.mode_reason = reason
        self._ensure_local_file()
        logger.info("Local Demo Mode initialized at %s (%s)", DEMO_DATA_PATH, reason)

    def _ensure_local_file(self) -> None:
        with self.lock:
            DEMO_DATA_PATH.parent.mkdir(parents=True, exist_ok=True)
            if not DEMO_DATA_PATH.exists():
                self._write_local(build_seed_data())
                return
            try:
                data = self._read_local()
                changed = False
                for col in self.KEY_SCHEMAS:
                    if col not in data or not isinstance(data[col], list):
                        data[col] = []
                        changed = True
                if changed:
                    self._write_local(data)
            except (OSError, json.JSONDecodeError):
                logger.warning("Local demo data corrupted; re-seeding %s", DEMO_DATA_PATH)
                self._write_local(build_seed_data())

    def _read_local(self) -> dict[str, list[dict[str, Any]]]:
        with DEMO_DATA_PATH.open("r", encoding="utf-8") as handle:
            return json.load(handle)

    def _write_local(self, data: dict[str, list[dict[str, Any]]]) -> None:
        DEMO_DATA_PATH.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_path = tempfile.mkstemp(
            dir=str(DEMO_DATA_PATH.parent), prefix=".tailorbooking_", suffix=".tmp"
        )
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                json.dump(data, handle, indent=2, ensure_ascii=False)
            os.replace(tmp_path, DEMO_DATA_PATH)
        finally:
            if os.path.exists(tmp_path):
                try:
                    os.remove(tmp_path)
                except OSError:
                    pass

    def _aws_table(self, collection: str):
        if not self.tables or collection not in self.tables:
            raise DataStoreError(
                "Amazon DynamoDB is not initialized. Check IAM instance profile, region, and table names.",
                status_code=503,
                code="AWS_NOT_READY",
            )
        return self.tables[collection]

    def _handle_aws_error(self, exc: Exception, operation: str, collection: str) -> None:
        logger.error("DynamoDB %s failed on %s: %s", operation, collection, exc)
        if isinstance(exc, NoCredentialsError):
            raise DataStoreError(
                "AWS credentials not available. Attach an IAM instance profile to the EC2 instance.",
                status_code=503,
                code="AWS_NO_CREDENTIALS",
            ) from exc
        if isinstance(exc, ClientError):
            err_code = exc.response.get("Error", {}).get("Code", "ClientError")
            if err_code in {"AccessDenied", "AccessDeniedException", "UnauthorizedOperation"}:
                raise DataStoreError(
                    f"AWS IAM permission denied for {operation} on {TABLE_CONFIG[collection]}.",
                    status_code=403,
                    code="AWS_ACCESS_DENIED",
                ) from exc
            if err_code == "ResourceNotFoundException":
                raise DataStoreError(
                    f"DynamoDB table '{TABLE_CONFIG[collection]}' not found in {AWS_REGION}.",
                    status_code=503,
                    code="DDB_TABLE_NOT_FOUND",
                ) from exc
        raise DataStoreError(
            f"AWS DynamoDB error during {operation} on {TABLE_CONFIG[collection]}.",
            status_code=502,
            code="DDB_ERROR",
        ) from exc

    # ---- Generic CRUD ----

    def list_all(self, collection: str) -> list[dict[str, Any]]:
        if self.mode == "aws":
            table = self._aws_table(collection)
            try:
                items: list[dict[str, Any]] = []
                resp = table.scan()
                items.extend(resp.get("Items", []))
                while "LastEvaluatedKey" in resp:
                    resp = table.scan(ExclusiveStartKey=resp["LastEvaluatedKey"])
                    items.extend(resp.get("Items", []))
                return [_from_dynamodb(item) for item in items]
            except (NoCredentialsError, ClientError, BotoCoreError) as exc:
                self._handle_aws_error(exc, "scan", collection)
        with self.lock:
            return list(self._read_local().get(collection, []))

    def get_item(
        self, collection: str, pk_value: str, sk_value: str | None = None
    ) -> dict[str, Any] | None:
        pk_name, sk_name = self.KEY_SCHEMAS[collection]
        if self.mode == "aws":
            table = self._aws_table(collection)
            key = {pk_name: pk_value}
            if sk_name and sk_value is not None:
                key[sk_name] = sk_value
            try:
                resp = table.get_item(Key=key)
                item = resp.get("Item")
                return _from_dynamodb(item) if item else None
            except (NoCredentialsError, ClientError, BotoCoreError) as exc:
                self._handle_aws_error(exc, "get_item", collection)
        with self.lock:
            for item in self._read_local().get(collection, []):
                if item.get(pk_name) == pk_value:
                    if sk_name is None or item.get(sk_name) == sk_value:
                        return dict(item)
            return None

    def query_by_pk(self, collection: str, pk_value: str) -> list[dict[str, Any]]:
        pk_name, _ = self.KEY_SCHEMAS[collection]
        if self.mode == "aws":
            table = self._aws_table(collection)
            try:
                resp = table.query(KeyConditionExpression=Key(pk_name).eq(pk_value))
                return [_from_dynamodb(item) for item in resp.get("Items", [])]
            except (NoCredentialsError, ClientError, BotoCoreError) as exc:
                self._handle_aws_error(exc, "query", collection)
        with self.lock:
            return [
                dict(item)
                for item in self._read_local().get(collection, [])
                if item.get(pk_name) == pk_value
            ]

    def put_item(self, collection: str, item: dict[str, Any]) -> dict[str, Any]:
        pk_name, sk_name = self.KEY_SCHEMAS[collection]
        if self.mode == "aws":
            table = self._aws_table(collection)
            try:
                table.put_item(Item=_to_dynamodb(item))
                return item
            except (NoCredentialsError, ClientError, BotoCoreError) as exc:
                self._handle_aws_error(exc, "put_item", collection)
        with self.lock:
            data = self._read_local()
            items = data.setdefault(collection, [])
            replaced = False
            for idx, existing in enumerate(items):
                if existing.get(pk_name) == item.get(pk_name) and (
                    sk_name is None or existing.get(sk_name) == item.get(sk_name)
                ):
                    items[idx] = item
                    replaced = True
                    break
            if not replaced:
                items.append(item)
            self._write_local(data)
            return item

    def delete_item(self, collection: str, pk_value: str, sk_value: str | None = None) -> bool:
        pk_name, sk_name = self.KEY_SCHEMAS[collection]
        if self.mode == "aws":
            table = self._aws_table(collection)
            key = {pk_name: pk_value}
            if sk_name and sk_value is not None:
                key[sk_name] = sk_value
            try:
                table.delete_item(Key=key)
                return True
            except (NoCredentialsError, ClientError, BotoCoreError) as exc:
                self._handle_aws_error(exc, "delete_item", collection)
        with self.lock:
            data = self._read_local()
            items = data.get(collection, [])
            new_items = [
                item
                for item in items
                if not (
                    item.get(pk_name) == pk_value
                    and (sk_name is None or item.get(sk_name) == sk_value)
                )
            ]
            deleted = len(new_items) != len(items)
            if deleted:
                data[collection] = new_items
                self._write_local(data)
            return deleted

    def find_user_by_email(self, email: str) -> dict[str, Any] | None:
        normalized = email.strip().lower()
        for user in self.list_all("users"):
            if user.get("email", "").strip().lower() == normalized:
                return user
        return None

    # ---- SNS Notifications ----

    def publish_notification(
        self,
        event_type: str,
        recipient_id: str,
        recipient_name: str,
        recipient_contact: str,
        subject: str,
        message: str,
        related_entity_id: str = "",
    ) -> dict[str, Any]:
        """Publish notification via Amazon SNS in AWS mode, or simulate locally."""
        notification_id = _generate_id("NTF")
        channel = "LOCAL_SIMULATED_SNS"
        delivery_status = "SIMULATED"
        sns_message_id = f"SIM-SNS-{uuid.uuid4().hex[:10].upper()}"

        if self.mode == "aws" and SNS_TOPIC_ARN and self.sns_client is not None:
            channel = "SNS"
            try:
                resp = self.sns_client.publish(
                    TopicArn=SNS_TOPIC_ARN,
                    Subject=subject[:100],
                    Message=f"{message}\n\nEvent: {event_type}\nRef: {related_entity_id}\nRecipient: {recipient_name} ({recipient_contact})",
                    MessageAttributes={
                        "event_type": {"DataType": "String", "StringValue": event_type},
                        "entity_id": {
                            "DataType": "String",
                            "StringValue": related_entity_id or "GENERAL",
                        },
                    },
                )
                sns_message_id = resp.get("MessageId", "SNS-UNKNOWN")
                delivery_status = "SENT"
                logger.info("SNS notification sent [%s] MessageId=%s", event_type, sns_message_id)
            except (NoCredentialsError, ClientError, BotoCoreError) as exc:
                delivery_status = "FAILED"
                sns_message_id = f"ERR-{type(exc).__name__}"
                logger.error("SNS publish failed for %s: %s", event_type, exc)
        else:
            logger.info(
                "[SIMULATED SNS] %s -> %s (%s) | %s | %s",
                event_type,
                recipient_name,
                recipient_contact,
                subject,
                message,
            )

        record = {
            "notification_id": notification_id,
            "event_type": event_type,
            "recipient_id": recipient_id,
            "recipient_name": recipient_name,
            "recipient_contact": recipient_contact,
            "subject": subject,
            "message": message,
            "related_entity_id": related_entity_id,
            "channel": channel,
            "sns_message_id": sns_message_id,
            "delivery_status": delivery_status,
            "created_at": utc_now_iso(),
        }
        try:
            self.put_item("notifications", record)
        except DataStoreError as exc:
            logger.error("Could not persist notification log: %s", exc.message)
        return record

    def status_summary(self) -> dict[str, Any]:
        local_path = None
        if self.mode == "local":
            try:
                local_path = str(DEMO_DATA_PATH.relative_to(BASE_DIR))
            except ValueError:
                local_path = str(DEMO_DATA_PATH)
        return {
            "mode": self.mode,
            "mode_label": "AWS Mode (DynamoDB + SNS)" if self.mode == "aws" else "Local Demo Mode",
            "mode_reason": self.mode_reason,
            "aws_region": AWS_REGION,
            "sns_configured": bool(SNS_TOPIC_ARN),
            "sns_topic_configured_label": "Configured" if SNS_TOPIC_ARN else "Local Simulation",
            "dynamodb_tables": TABLE_CONFIG,
            "local_storage_path": local_path,
            "boto3_available": BOTO3_AVAILABLE,
            "auth_method": "IAM Instance Profile / Boto3 Default Chain"
            if self.mode == "aws"
            else "Local Demo Persistence (No AWS Credentials Required)",
        }


# ---------------------------------------------------------------------------
# Flask App Initialization
# ---------------------------------------------------------------------------

app = Flask(__name__)
app.config["SECRET_KEY"] = _load_or_create_secret_key()
app.config["SESSION_COOKIE_HTTPONLY"] = True
app.config["SESSION_COOKIE_SAMESITE"] = "Lax"

store = TailorBookingStore()


# ---------------------------------------------------------------------------
# Auth Helpers & Context Processor
# ---------------------------------------------------------------------------

def get_current_user() -> dict[str, Any] | None:
    user_id = session.get("user_id")
    if not user_id:
        return None
    try:
        user = store.get_item("users", user_id)
        return _sanitize_user(user)
    except DataStoreError:
        return None


def login_required(fn):
    @wraps(fn)
    def wrapper(*args, **kwargs):
        user = get_current_user()
        if not user:
            if request.path.startswith("/api/"):
                return jsonify({"error": "Authentication required."}), 401
            return redirect(url_for("auth_page", next=request.path))
        return fn(*args, **kwargs)

    return wrapper


def roles_required(*allowed_roles: str):
    def decorator(fn):
        @wraps(fn)
        def wrapper(*args, **kwargs):
            user = get_current_user()
            if not user:
                if request.path.startswith("/api/"):
                    return jsonify({"error": "Authentication required."}), 401
                return redirect(url_for("auth_page", next=request.path))
            if user.get("role") not in allowed_roles:
                if request.path.startswith("/api/"):
                    return (
                        jsonify({"error": "You do not have permission to perform this action."}),
                        403,
                    )
                return redirect(url_for("dashboard_redirect"))
            return fn(*args, **kwargs)

        return wrapper

    return decorator


@app.context_processor
def inject_globals() -> dict[str, Any]:
    return {
        "current_user": get_current_user(),
        "app_status": store.status_summary(),
        "time_slots": TIME_SLOTS,
        "appointment_types": APPOINTMENT_TYPES,
        "order_stages": ORDER_STAGES,
        "delivery_windows": DELIVERY_WINDOWS,
        "delivery_methods": DELIVERY_METHODS,
    }


@app.errorhandler(DataStoreError)
def handle_datastore_error(exc: DataStoreError):
    if request.path.startswith("/api/"):
        return jsonify({"error": exc.message, "code": exc.code}), exc.status_code
    return render_template("index.html", banner_error=exc.message), exc.status_code


@app.errorhandler(404)
def handle_404(exc):
    if request.path.startswith("/api/"):
        return jsonify({"error": "API endpoint not found."}), 404
    return (
        render_template("track.html", not_found_message="The page you requested was not found."),
        404,
    )


@app.errorhandler(500)
def handle_500(exc):
    logger.exception("Unhandled server error: %s", exc)
    if request.path.startswith("/api/"):
        return jsonify({"error": "An unexpected internal server error occurred."}), 500
    return render_template("index.html", banner_error="An unexpected error occurred."), 500


# ---------------------------------------------------------------------------
# Business Logic Helpers
# ---------------------------------------------------------------------------

def check_slot_availability(
    target_date: str, time_slot: str, tailor_id: str = "", exclude_apt_id: str = ""
) -> tuple[bool, str]:
    """Prevent double-booking a tailor or exceeding shop capacity for a slot."""
    appointments = store.list_all("appointments")
    active_same_slot = [
        apt
        for apt in appointments
        if apt.get("appointment_date") == target_date
        and apt.get("time_slot") == time_slot
        and apt.get("status") != "Cancelled"
        and apt.get("appointment_id") != exclude_apt_id
    ]
    if tailor_id:
        for apt in active_same_slot:
            if apt.get("tailor_id") == tailor_id:
                return (
                    False,
                    f"Selected tailor is already booked on {target_date} at {time_slot}.",
                )
    if len(active_same_slot) >= SHOP_CAPACITY_PER_SLOT:
        return (
            False,
            f"All {SHOP_CAPACITY_PER_SLOT} studio fitting stations are booked on {target_date} at {time_slot}.",
        )
    return True, "Slot is available."


def sort_by_recent(items: list[dict[str, Any]], key: str = "updated_at") -> list[dict[str, Any]]:
    return sorted(items, key=lambda x: x.get(key) or x.get("created_at") or "", reverse=True)


# ---------------------------------------------------------------------------
# Frontend Page Routes
# ---------------------------------------------------------------------------

@app.route("/")
def index():
    services = [s for s in store.list_all("services") if s.get("active", True)]
    tailors = [
        _sanitize_user(u) for u in store.list_all("users") if u.get("role") == "tailor"
    ]
    reviews = [
        f
        for f in store.list_all("feedback")
        if f.get("type") == "Review" and f.get("rating")
    ]
    orders = store.list_all("orders")
    stats = {
        "total_orders": len(orders),
        "delivered_orders": sum(1 for o in orders if o.get("stage") == "Delivered"),
        "master_tailors": len(tailors),
        "active_services": len(services),
    }
    return render_template(
        "index.html",
        featured_services=services[:4],
        tailors=tailors,
        reviews=sort_by_recent(reviews, "created_at")[:3],
        stats=stats,
    )


@app.route("/services")
def services_page():
    services = [s for s in store.list_all("services") if s.get("active", True)]
    categories = sorted({s.get("category", "General") for s in services})
    return render_template("services.html", services=services, categories=categories)


@app.route("/book")
def book_page():
    services = [s for s in store.list_all("services") if s.get("active", True)]
    tailors = [
        _sanitize_user(u) for u in store.list_all("users") if u.get("role") == "tailor"
    ]
    selected_service_id = request.args.get("service_id", "")
    return render_template(
        "book.html",
        services=services,
        tailors=tailors,
        selected_service_id=selected_service_id,
        default_date=today_str(1),
        min_date=today_str(0),
    )


@app.route("/track")
def track_page():
    return render_template("track.html", query_id=request.args.get("id", ""))


@app.route("/auth")
@app.route("/login")
@app.route("/register")
def auth_page():
    user = get_current_user()
    if user:
        return redirect(url_for("dashboard_redirect"))
    mode = "register" if request.path == "/register" else request.args.get("mode", "login")
    return render_template(
        "auth.html",
        initial_mode=mode,
        next_url=request.args.get("next", ""),
    )


@app.route("/dashboard")
@login_required
def dashboard_redirect():
    user = get_current_user()
    role = user.get("role") if user else "customer"
    if role == "admin":
        return redirect(url_for("admin_dashboard"))
    if role == "tailor":
        return redirect(url_for("tailor_dashboard"))
    return redirect(url_for("customer_dashboard"))


@app.route("/customer")
@roles_required("customer", "admin")
def customer_dashboard():
    return render_template("customer_dashboard.html")


@app.route("/tailor")
@roles_required("tailor", "admin")
def tailor_dashboard():
    return render_template("tailor_dashboard.html")


@app.route("/admin")
@roles_required("admin")
def admin_dashboard():
    return render_template("admin_dashboard.html")


# ---------------------------------------------------------------------------
# System & Health APIs
# ---------------------------------------------------------------------------

@app.route("/api/health")
def api_health():
    return jsonify({"status": "ok", "service": "TailorBooking", "timestamp": utc_now_iso()})


@app.route("/api/status")
def api_status():
    return jsonify(store.status_summary())


# ---------------------------------------------------------------------------
# Authentication APIs
# ---------------------------------------------------------------------------

@app.route("/api/auth/me")
def api_auth_me():
    user = get_current_user()
    return jsonify({"authenticated": bool(user), "user": user})


@app.route("/api/auth/register", methods=["POST"])
def api_register():
    payload = request.get_json(silent=True) or {}
    full_name = str(payload.get("full_name", "")).strip()
    email = str(payload.get("email", "")).strip().lower()
    phone = str(payload.get("phone", "")).strip()
    password = str(payload.get("password", ""))
    address = str(payload.get("address", "")).strip()

    if len(full_name) < 2:
        return jsonify({"error": "Please enter your full name."}), 400
    if not _validate_email(email):
        return jsonify({"error": "Please enter a valid email address."}), 400
    if not _validate_phone(phone):
        return jsonify({"error": "Please enter a valid phone number."}), 400
    if len(password) < 6:
        return jsonify({"error": "Password must be at least 6 characters long."}), 400
    if store.find_user_by_email(email):
        return jsonify({"error": "An account with this email already exists."}), 409

    user = {
        "user_id": _generate_id("USR"),
        "email": email,
        "password_hash": generate_password_hash(password),
        "full_name": full_name,
        "phone": phone,
        "role": "customer",
        "address": address,
        "created_at": utc_now_iso(),
    }
    store.put_item("users", user)
    session["user_id"] = user["user_id"]

    store.publish_notification(
        event_type="CUSTOMER_REGISTERED",
        recipient_id=user["user_id"],
        recipient_name=full_name,
        recipient_contact=email,
        subject="Welcome to TailorBooking Atelier",
        message=f"Hello {full_name}, your TailorBooking account is ready. Book fittings, save measurements, and track bespoke orders anytime.",
        related_entity_id=user["user_id"],
    )
    return jsonify({"message": "Account created successfully.", "user": _sanitize_user(user)}), 201


@app.route("/api/auth/login", methods=["POST"])
def api_login():
    payload = request.get_json(silent=True) or {}
    email = str(payload.get("email", "")).strip().lower()
    password = str(payload.get("password", ""))

    if not email or not password:
        return jsonify({"error": "Email and password are required."}), 400

    user = store.find_user_by_email(email)
    if not user or not check_password_hash(user.get("password_hash", ""), password):
        return jsonify({"error": "Invalid email or password."}), 401

    session["user_id"] = user["user_id"]
    return jsonify({"message": "Signed in successfully.", "user": _sanitize_user(user)})


@app.route("/api/auth/logout", methods=["POST"])
def api_logout():
    session.clear()
    return jsonify({"message": "Signed out successfully."})


# ---------------------------------------------------------------------------
# Services & Tailors APIs
# ---------------------------------------------------------------------------

@app.route("/api/services", methods=["GET"])
def api_list_services():
    category = request.args.get("category", "").strip()
    search = request.args.get("q", "").strip().lower()
    include_inactive = request.args.get("all") == "true"

    user = get_current_user()
    if include_inactive and (not user or user.get("role") != "admin"):
        include_inactive = False

    services = store.list_all("services")
    if not include_inactive:
        services = [s for s in services if s.get("active", True)]
    if category and category.lower() != "all":
        services = [s for s in services if s.get("category", "").lower() == category.lower()]
    if search:
        services = [
            s
            for s in services
            if search in s.get("name", "").lower() or search in s.get("description", "").lower()
        ]
    return jsonify({"services": sorted(services, key=lambda x: x.get("service_id", ""))})


@app.route("/api/services", methods=["POST"])
@roles_required("admin")
def api_create_service():
    payload = request.get_json(silent=True) or {}
    name = str(payload.get("name", "")).strip()
    category = str(payload.get("category", "Bespoke")).strip()
    description = str(payload.get("description", "")).strip()
    base_price = _safe_float(payload.get("base_price"), -1)
    duration_days = _safe_int(payload.get("duration_days"), 7)
    appointment_minutes = _safe_int(payload.get("appointment_minutes"), 30)
    fabric_options = payload.get("fabric_options", ["Customer Fabric"])
    if isinstance(fabric_options, str):
        fabric_options = [f.strip() for f in fabric_options.split(",") if f.strip()]

    if len(name) < 3:
        return jsonify({"error": "Service name must be at least 3 characters."}), 400
    if base_price <= 0:
        return jsonify({"error": "Base price must be greater than zero."}), 400

    image_map = {
        "Bespoke": "/static/images/bespoke-suit.jpg",
        "Formalwear": "/static/images/bespoke-suit.jpg",
        "Ethnic & Bridal": "/static/images/ethnic-bridal.jpg",
        "Alterations": "/static/images/alterations-fabric.jpg",
        "Express": "/static/images/alterations-fabric.jpg",
    }

    service = {
        "service_id": _generate_id("SRV"),
        "name": name,
        "category": category,
        "description": description or "Custom tailoring service crafted in our studio.",
        "base_price": round(base_price, 2),
        "duration_days": max(1, duration_days),
        "appointment_minutes": max(15, appointment_minutes),
        "fabric_options": fabric_options or ["Customer Fabric"],
        "image": str(payload.get("image") or image_map.get(category, "/static/images/hero-atelier.jpg")),
        "active": bool(payload.get("active", True)),
        "created_at": utc_now_iso(),
    }
    store.put_item("services", service)
    return jsonify({"message": "Service added.", "service": service}), 201


@app.route("/api/services/<service_id>", methods=["PUT", "PATCH"])
@roles_required("admin")
def api_update_service(service_id: str):
    existing = store.get_item("services", service_id)
    if not existing:
        return jsonify({"error": "Service not found."}), 404
    payload = request.get_json(silent=True) or {}

    if "name" in payload:
        name = str(payload["name"]).strip()
        if len(name) < 3:
            return jsonify({"error": "Service name must be at least 3 characters."}), 400
        existing["name"] = name
    if "category" in payload:
        existing["category"] = str(payload["category"]).strip()
    if "description" in payload:
        existing["description"] = str(payload["description"]).strip()
    if "base_price" in payload:
        price = _safe_float(payload["base_price"], -1)
        if price <= 0:
            return jsonify({"error": "Base price must be greater than zero."}), 400
        existing["base_price"] = round(price, 2)
    if "duration_days" in payload:
        existing["duration_days"] = max(1, _safe_int(payload["duration_days"], 7))
    if "appointment_minutes" in payload:
        existing["appointment_minutes"] = max(15, _safe_int(payload["appointment_minutes"], 30))
    if "fabric_options" in payload:
        opts = payload["fabric_options"]
        if isinstance(opts, str):
            opts = [o.strip() for o in opts.split(",") if o.strip()]
        existing["fabric_options"] = opts
    if "active" in payload:
        existing["active"] = bool(payload["active"])

    store.put_item("services", existing)
    return jsonify({"message": "Service updated.", "service": existing})


@app.route("/api/services/<service_id>", methods=["DELETE"])
@roles_required("admin")
def api_delete_service(service_id: str):
    if not store.get_item("services", service_id):
        return jsonify({"error": "Service not found."}), 404
    store.delete_item("services", service_id)
    return jsonify({"message": "Service deleted."})


@app.route("/api/tailors", methods=["GET"])
def api_list_tailors():
    users = store.list_all("users")
    appointments = store.list_all("appointments")
    orders = store.list_all("orders")
    tailors = []
    for u in users:
        if u.get("role") == "tailor":
            sanitized = _sanitize_user(u)
            tid = u["user_id"]
            sanitized["active_orders_count"] = sum(
                1
                for o in orders
                if o.get("tailor_id") == tid and o.get("stage") not in {"Delivered", "Cancelled"}
            )
            sanitized["upcoming_appointments_count"] = sum(
                1
                for a in appointments
                if a.get("tailor_id") == tid and a.get("status") in {"Pending", "Confirmed", "Rescheduled"}
            )
            tailors.append(sanitized)
    return jsonify({"tailors": sorted(tailors, key=lambda x: x.get("full_name", ""))})


@app.route("/api/tailors", methods=["POST"])
@roles_required("admin")
def api_create_tailor():
    payload = request.get_json(silent=True) or {}
    full_name = str(payload.get("full_name", "")).strip()
    email = str(payload.get("email", "")).strip().lower()
    phone = str(payload.get("phone", "")).strip()
    specialty = str(payload.get("specialty", "General Tailoring")).strip()
    password = str(payload.get("password", "Tailor@123"))

    if len(full_name) < 2 or not _validate_email(email) or not _validate_phone(phone):
        return jsonify({"error": "Valid name, email, and phone are required."}), 400
    if len(password) < 6:
        return jsonify({"error": "Password must be at least 6 characters."}), 400
    if store.find_user_by_email(email):
        return jsonify({"error": "A user with this email already exists."}), 409

    tailor = {
        "user_id": _generate_id("USR-TLR"),
        "email": email,
        "password_hash": generate_password_hash(password),
        "full_name": full_name,
        "phone": phone,
        "role": "tailor",
        "specialty": specialty,
        "experience_years": max(0, _safe_int(payload.get("experience_years"), 5)),
        "bio": str(payload.get("bio", "Dedicated TailorBooking craftsperson.")).strip(),
        "availability_status": str(payload.get("availability_status", "Available")).strip(),
        "rating": 4.8,
        "created_at": utc_now_iso(),
    }
    store.put_item("users", tailor)
    return jsonify({"message": "Tailor added to roster.", "tailor": _sanitize_user(tailor)}), 201


@app.route("/api/tailors/<tailor_id>", methods=["PUT", "PATCH"])
@roles_required("admin", "tailor")
def api_update_tailor(tailor_id: str):
    user = get_current_user()
    if user.get("role") == "tailor" and user.get("user_id") != tailor_id:
        return jsonify({"error": "Tailors can only update their own profile."}), 403
    existing = store.get_item("users", tailor_id)
    if not existing or existing.get("role") != "tailor":
        return jsonify({"error": "Tailor not found."}), 404
    payload = request.get_json(silent=True) or {}
    for field in ("specialty", "bio", "availability_status", "phone"):
        if field in payload:
            existing[field] = str(payload[field]).strip()
    if "experience_years" in payload and user.get("role") == "admin":
        existing["experience_years"] = max(0, _safe_int(payload["experience_years"], 0))
    store.put_item("users", existing)
    return jsonify({"message": "Tailor profile updated.", "tailor": _sanitize_user(existing)})


# ---------------------------------------------------------------------------
# Slot Availability & Public Tracking APIs
# ---------------------------------------------------------------------------

@app.route("/api/slots", methods=["GET"])
def api_check_slots():
    target_date = request.args.get("date", today_str(1)).strip()
    tailor_id = request.args.get("tailor_id", "").strip()
    if not _validate_date(target_date):
        return jsonify({"error": "Invalid date format. Use YYYY-MM-DD."}), 400

    slots = []
    for slot in TIME_SLOTS:
        available, reason = check_slot_availability(target_date, slot, tailor_id)
        slots.append({"time_slot": slot, "available": available, "reason": reason})
    return jsonify({"date": target_date, "tailor_id": tailor_id, "slots": slots})


@app.route("/api/track/<entity_id>", methods=["GET"])
def api_track_entity(entity_id: str):
    code = entity_id.strip().upper()
    if code.startswith("ORD-"):
        order = store.get_item("orders", code)
        if not order:
            return jsonify({"error": f"No order found with ID '{code}'."}), 404
        deliveries = [d for d in store.list_all("deliveries") if d.get("order_id") == code]
        return jsonify(
            {
                "type": "order",
                "record": {
                    "order_id": order.get("order_id"),
                    "garment_title": order.get("garment_title"),
                    "service_name": order.get("service_name"),
                    "tailor_name": order.get("tailor_name"),
                    "stage": order.get("stage"),
                    "priority": order.get("priority"),
                    "estimated_delivery_date": order.get("estimated_delivery_date"),
                    "stage_history": order.get("stage_history", []),
                    "updated_at": order.get("updated_at"),
                },
                "deliveries": [
                    {
                        "delivery_id": d.get("delivery_id"),
                        "method": d.get("method"),
                        "scheduled_date": d.get("scheduled_date"),
                        "time_window": d.get("time_window"),
                        "status": d.get("status"),
                        "customer_confirmed": d.get("customer_confirmed"),
                    }
                    for d in deliveries
                ],
            }
        )
    if code.startswith("APT-"):
        apt = store.get_item("appointments", code)
        if not apt:
            return jsonify({"error": f"No appointment found with ID '{code}'."}), 404
        return jsonify(
            {
                "type": "appointment",
                "record": {
                    "appointment_id": apt.get("appointment_id"),
                    "service_name": apt.get("service_name"),
                    "appointment_type": apt.get("appointment_type"),
                    "appointment_date": apt.get("appointment_date"),
                    "time_slot": apt.get("time_slot"),
                    "tailor_name": apt.get("tailor_name"),
                    "status": apt.get("status"),
                    "linked_order_id": apt.get("linked_order_id"),
                    "updated_at": apt.get("updated_at"),
                },
            }
        )
    return jsonify({"error": "Enter a valid Order ID (ORD-...) or Appointment ID (APT-...)."}), 400


# ---------------------------------------------------------------------------
# Measurements CRUD APIs
# ---------------------------------------------------------------------------

@app.route("/api/measurements", methods=["GET"])
@login_required
def api_list_measurements():
    user = get_current_user()
    role = user["role"]
    customer_id_filter = request.args.get("customer_id", "").strip()

    if role == "customer":
        items = store.query_by_pk("measurements", user["user_id"])
    elif customer_id_filter:
        items = store.query_by_pk("measurements", customer_id_filter)
    else:
        items = store.list_all("measurements")

    return jsonify({"measurements": sort_by_recent(items, "updated_at")})


@app.route("/api/measurements", methods=["POST"])
@login_required
def api_save_measurement():
    user = get_current_user()
    payload = request.get_json(silent=True) or {}

    target_customer_id = (
        str(payload.get("customer_id") or "").strip()
        if user["role"] in {"admin", "tailor"}
        else user["user_id"]
    ) or user["user_id"]

    profile_name = str(payload.get("profile_name", "")).strip()
    if len(profile_name) < 2:
        return jsonify({"error": "Please provide a profile name (e.g., Formal Suit Fit)."}), 400

    raw_measurements = payload.get("measurements") or {}
    cleaned_measurements = {
        field: round(_safe_float(raw_measurements.get(field), 0.0), 2)
        for field in MEASUREMENT_FIELDS
    }

    profile_id = str(payload.get("profile_id") or "").strip() or _generate_id("MSR")
    profile = {
        "customer_id": target_customer_id,
        "profile_id": profile_id,
        "profile_name": profile_name,
        "garment_type": str(payload.get("garment_type", "General")).strip(),
        "unit": "cm" if payload.get("unit") == "cm" else "in",
        "measurements": cleaned_measurements,
        "notes": str(payload.get("notes", "")).strip(),
        "recorded_by": user["full_name"],
        "updated_at": utc_now_iso(),
    }
    store.put_item("measurements", profile)
    return jsonify({"message": "Measurement profile saved.", "profile": profile}), 201


@app.route("/api/measurements/<profile_id>", methods=["DELETE"])
@login_required
def api_delete_measurement(profile_id: str):
    user = get_current_user()
    customer_id = (
        request.args.get("customer_id", user["user_id"])
        if user["role"] in {"admin", "tailor"}
        else user["user_id"]
    )
    existing = store.get_item("measurements", customer_id, profile_id)
    if not existing:
        return jsonify({"error": "Measurement profile not found."}), 404
    store.delete_item("measurements", customer_id, profile_id)
    return jsonify({"message": "Measurement profile deleted."})


# ---------------------------------------------------------------------------
# Appointments CRUD & Workflow APIs
# ---------------------------------------------------------------------------

@app.route("/api/appointments", methods=["GET"])
@login_required
def api_list_appointments():
    user = get_current_user()
    role = user["role"]
    status_filter = request.args.get("status", "").strip()
    appointments = store.list_all("appointments")

    if role == "customer":
        appointments = [a for a in appointments if a.get("customer_id") == user["user_id"]]
    elif role == "tailor":
        appointments = [a for a in appointments if a.get("tailor_id") == user["user_id"]]

    if status_filter and status_filter.lower() != "all":
        appointments = [
            a for a in appointments if a.get("status", "").lower() == status_filter.lower()
        ]
    return jsonify({"appointments": sort_by_recent(appointments, "updated_at")})


@app.route("/api/appointments", methods=["POST"])
def api_create_appointment():
    """Allow logged-in customers/admins and guest bookings (with contact info) to book."""
    user = get_current_user()
    payload = request.get_json(silent=True) or {}

    service_id = str(payload.get("service_id", "")).strip()
    service = store.get_item("services", service_id)
    if not service:
        return jsonify({"error": "Please select a valid tailoring service."}), 400

    appointment_type = str(payload.get("appointment_type", "Measurement")).strip()
    if appointment_type not in APPOINTMENT_TYPES:
        appointment_type = "Measurement"

    appointment_date = str(payload.get("appointment_date", "")).strip()
    time_slot = str(payload.get("time_slot", "")).strip()
    if not _validate_date(appointment_date):
        return jsonify({"error": "Please choose a valid appointment date."}), 400
    if appointment_date < today_str(0):
        return jsonify({"error": "Appointment date cannot be in the past."}), 400
    if time_slot not in TIME_SLOTS:
        return jsonify({"error": "Please choose a valid time slot."}), 400

    customer_name = str(payload.get("customer_name") or (user["full_name"] if user else "")).strip()
    customer_email = str(payload.get("customer_email") or (user["email"] if user else "")).strip().lower()
    customer_phone = str(payload.get("customer_phone") or (user["phone"] if user else "")).strip()
    customer_id = user["user_id"] if (user and user["role"] == "customer") else str(payload.get("customer_id") or "")

    if not customer_id and customer_email:
        existing_user = store.find_user_by_email(customer_email)
        customer_id = existing_user["user_id"] if existing_user else f"GUEST-{uuid.uuid4().hex[:6].upper()}"

    if len(customer_name) < 2:
        return jsonify({"error": "Customer name is required."}), 400
    if not _validate_email(customer_email):
        return jsonify({"error": "A valid email address is required for confirmation."}), 400
    if not _validate_phone(customer_phone):
        return jsonify({"error": "A valid phone number is required."}), 400

    tailor_id = str(payload.get("tailor_id", "")).strip()
    tailor_name = "Unassigned"
    if tailor_id:
        tailor = store.get_item("users", tailor_id)
        if not tailor or tailor.get("role") != "tailor":
            return jsonify({"error": "Selected tailor not found."}), 400
        tailor_name = tailor.get("full_name", "Tailor")

    available, reason = check_slot_availability(appointment_date, time_slot, tailor_id)
    if not available:
        return jsonify({"error": reason}), 409

    delivery_preference = str(payload.get("delivery_preference", "Store Pickup")).strip()
    if delivery_preference not in DELIVERY_METHODS:
        delivery_preference = "Store Pickup"
    delivery_address = str(payload.get("delivery_address", "")).strip()
    if delivery_preference == "Home Delivery" and not delivery_address:
        return jsonify({"error": "Delivery address is required for Home Delivery."}), 400

    now = utc_now_iso()
    appointment_id = _generate_id("APT")
    initial_status = "Confirmed" if tailor_id else "Pending"

    appointment = {
        "appointment_id": appointment_id,
        "customer_id": customer_id,
        "customer_name": customer_name,
        "customer_phone": customer_phone,
        "customer_email": customer_email,
        "service_id": service_id,
        "service_name": service["name"],
        "appointment_type": appointment_type,
        "appointment_date": appointment_date,
        "time_slot": time_slot,
        "tailor_id": tailor_id,
        "tailor_name": tailor_name,
        "status": initial_status,
        "notes": str(payload.get("notes", "")).strip(),
        "linked_order_id": "",
        "delivery_preference": delivery_preference,
        "delivery_address": delivery_address,
        "created_at": now,
        "updated_at": now,
    }
    store.put_item("appointments", appointment)

    # Optionally save inline measurements submitted with booking
    inline_measurements = payload.get("measurements")
    saved_profile = None
    if isinstance(inline_measurements, dict) and any(
        _safe_float(v, 0) > 0 for v in inline_measurements.values()
    ):
        saved_profile = {
            "customer_id": customer_id,
            "profile_id": _generate_id("MSR"),
            "profile_name": f"{service['name']} ({appointment_date})",
            "garment_type": service.get("category", "General"),
            "unit": "cm" if payload.get("measurement_unit") == "cm" else "in",
            "measurements": {
                field: round(_safe_float(inline_measurements.get(field), 0.0), 2)
                for field in MEASUREMENT_FIELDS
            },
            "notes": "Submitted during appointment booking.",
            "recorded_by": customer_name,
            "updated_at": now,
        }
        store.put_item("measurements", saved_profile)

    # Trigger SNS Notification (real in AWS mode, simulated in Local Demo mode)
    notification = store.publish_notification(
        event_type="APPOINTMENT_BOOKED",
        recipient_id=customer_id,
        recipient_name=customer_name,
        recipient_contact=customer_email,
        subject=f"TailorBooking Confirmation: {appointment_id}",
        message=(
            f"Hello {customer_name}, your {appointment_type} appointment ({appointment_id}) "
            f"for {service['name']} is scheduled on {appointment_date} at {time_slot}. "
            f"Assigned Tailor: {tailor_name}. Status: {initial_status}."
        ),
        related_entity_id=appointment_id,
    )

    return (
        jsonify(
            {
                "message": "Appointment booked successfully!",
                "appointment": appointment,
                "measurement_profile": saved_profile,
                "notification": notification,
            }
        ),
        201,
    )


@app.route("/api/appointments/<appointment_id>", methods=["PUT", "PATCH"])
@login_required
def api_update_appointment(appointment_id: str):
    user = get_current_user()
    apt = store.get_item("appointments", appointment_id)
    if not apt:
        return jsonify({"error": "Appointment not found."}), 404

    if user["role"] == "customer" and apt.get("customer_id") != user["user_id"]:
        return jsonify({"error": "Not authorized to modify this appointment."}), 403
    if user["role"] == "tailor" and apt.get("tailor_id") != user["user_id"]:
        return jsonify({"error": "Not authorized to modify this appointment."}), 403

    payload = request.get_json(silent=True) or {}
    new_date = str(payload.get("appointment_date") or apt["appointment_date"]).strip()
    new_slot = str(payload.get("time_slot") or apt["time_slot"]).strip()
    new_tailor_id = apt.get("tailor_id", "")

    if user["role"] == "admin" and "tailor_id" in payload:
        new_tailor_id = str(payload.get("tailor_id") or "").strip()

    schedule_changed = (
        new_date != apt["appointment_date"]
        or new_slot != apt["time_slot"]
        or new_tailor_id != apt.get("tailor_id", "")
    )
    if schedule_changed and payload.get("status") != "Cancelled":
        if not _validate_date(new_date) or new_slot not in TIME_SLOTS:
            return jsonify({"error": "Invalid date or time slot."}), 400
        available, reason = check_slot_availability(
            new_date, new_slot, new_tailor_id, exclude_apt_id=appointment_id
        )
        if not available:
            return jsonify({"error": reason}), 409

    apt["appointment_date"] = new_date
    apt["time_slot"] = new_slot
    if "notes" in payload:
        apt["notes"] = str(payload["notes"]).strip()

    event_type = ""
    if user["role"] == "admin" and "tailor_id" in payload:
        if new_tailor_id:
            tailor = store.get_item("users", new_tailor_id)
            if not tailor or tailor.get("role") != "tailor":
                return jsonify({"error": "Selected tailor not found."}), 400
            apt["tailor_id"] = new_tailor_id
            apt["tailor_name"] = tailor["full_name"]
            if apt["status"] == "Pending":
                apt["status"] = "Confirmed"
            event_type = "TAILOR_ASSIGNED"
        else:
            apt["tailor_id"] = ""
            apt["tailor_name"] = "Unassigned"

    if "status" in payload:
        new_status = str(payload["status"]).strip()
        if new_status not in APPOINTMENT_STATUSES:
            return jsonify({"error": "Invalid appointment status."}), 400
        if user["role"] == "customer" and new_status not in {"Cancelled", "Rescheduled"}:
            return jsonify({"error": "Customers can only cancel or reschedule appointments."}), 403
        apt["status"] = new_status
        event_type = f"APPOINTMENT_{new_status.upper()}"
    elif schedule_changed and not event_type:
        apt["status"] = "Rescheduled"
        event_type = "APPOINTMENT_RESCHEDULED"

    apt["updated_at"] = utc_now_iso()
    store.put_item("appointments", apt)

    notification = None
    if event_type:
        notification = store.publish_notification(
            event_type=event_type,
            recipient_id=apt.get("customer_id", ""),
            recipient_name=apt.get("customer_name", "Customer"),
            recipient_contact=apt.get("customer_email", ""),
            subject=f"TailorBooking Update: {appointment_id} ({apt['status']})",
            message=(
                f"Hello {apt['customer_name']}, appointment {appointment_id} for {apt['service_name']} "
                f"is now {apt['status']}. Date: {apt['appointment_date']} at {apt['time_slot']}. "
                f"Tailor: {apt['tailor_name']}."
            ),
            related_entity_id=appointment_id,
        )

    return jsonify(
        {
            "message": "Appointment updated.",
            "appointment": apt,
            "notification": notification,
        }
    )


@app.route("/api/appointments/<appointment_id>/convert-order", methods=["POST"])
@roles_required("admin", "tailor")
def api_convert_appointment_to_order(appointment_id: str):
    """Create a tailoring order directly from a confirmed/completed appointment."""
    user = get_current_user()
    apt = store.get_item("appointments", appointment_id)
    if not apt:
        return jsonify({"error": "Appointment not found."}), 404
    if apt.get("linked_order_id"):
        return (
            jsonify({"error": f"Appointment is already linked to order {apt['linked_order_id']}."}),
            409,
        )

    service = store.get_item("services", apt["service_id"]) or {}
    payload = request.get_json(silent=True) or {}
    quantity = max(1, _safe_int(payload.get("quantity"), 1))
    unit_price = _safe_float(payload.get("total_price"), service.get("base_price", 2000) * quantity)
    duration_days = max(1, _safe_int(service.get("duration_days"), 7))
    est_delivery = str(payload.get("estimated_delivery_date") or today_str(duration_days))

    now = utc_now_iso()
    order_id = _generate_id("ORD")
    order = {
        "order_id": order_id,
        "appointment_id": appointment_id,
        "customer_id": apt["customer_id"],
        "customer_name": apt["customer_name"],
        "customer_phone": apt["customer_phone"],
        "customer_email": apt["customer_email"],
        "tailor_id": apt.get("tailor_id") or (user["user_id"] if user["role"] == "tailor" else ""),
        "tailor_name": apt.get("tailor_name") if apt.get("tailor_id") else (user["full_name"] if user["role"] == "tailor" else "Unassigned"),
        "service_id": apt["service_id"],
        "service_name": apt["service_name"],
        "garment_title": str(payload.get("garment_title") or apt["service_name"]).strip(),
        "fabric_choice": str(payload.get("fabric_choice") or "Customer Fabric").strip(),
        "color_notes": str(payload.get("color_notes") or "").strip(),
        "quantity": quantity,
        "total_price": round(unit_price, 2),
        "payment_status": str(payload.get("payment_status") or "Unpaid"),
        "measurement_profile_id": "",
        "measurement_snapshot": {},
        "stage": "Order Placed",
        "priority": str(payload.get("priority") or "Standard"),
        "estimated_delivery_date": est_delivery,
        "stage_history": [
            {
                "stage": "Order Placed",
                "note": f"Converted from appointment {appointment_id}.",
                "updated_by": user["full_name"],
                "timestamp": now,
            }
        ],
        "created_at": now,
        "updated_at": now,
    }
    store.put_item("orders", order)

    apt["linked_order_id"] = order_id
    apt["status"] = "Completed"
    apt["updated_at"] = now
    store.put_item("appointments", apt)

    # Auto-schedule initial delivery record
    delivery = {
        "delivery_id": _generate_id("DEL"),
        "order_id": order_id,
        "customer_id": apt["customer_id"],
        "customer_name": apt["customer_name"],
        "customer_phone": apt["customer_phone"],
        "method": apt.get("delivery_preference", "Store Pickup"),
        "scheduled_date": est_delivery,
        "time_window": "04:00 PM - 07:00 PM",
        "address": apt.get("delivery_address", ""),
        "courier_name": "Pending Assignment"
        if apt.get("delivery_preference") == "Home Delivery"
        else "Atelier Front Desk",
        "status": "Scheduled",
        "customer_confirmed": False,
        "notes": "Auto-scheduled from appointment conversion.",
        "updated_at": now,
    }
    store.put_item("deliveries", delivery)

    notification = store.publish_notification(
        event_type="ORDER_CREATED",
        recipient_id=order["customer_id"],
        recipient_name=order["customer_name"],
        recipient_contact=order["customer_email"],
        subject=f"TailorBooking Order Created: {order_id}",
        message=(
            f"Hello {order['customer_name']}, order {order_id} ({order['garment_title']}) "
            f"has been created from appointment {appointment_id}. Estimated delivery: {est_delivery}."
        ),
        related_entity_id=order_id,
    )
    return (
        jsonify(
            {
                "message": f"Order {order_id} created and delivery scheduled.",
                "order": order,
                "delivery": delivery,
                "notification": notification,
            }
        ),
        201,
    )


@app.route("/api/appointments/<appointment_id>", methods=["DELETE"])
@roles_required("admin")
def api_delete_appointment(appointment_id: str):
    if not store.get_item("appointments", appointment_id):
        return jsonify({"error": "Appointment not found."}), 404
    store.delete_item("appointments", appointment_id)
    return jsonify({"message": "Appointment deleted."})


# ---------------------------------------------------------------------------
# Orders CRUD & Progress Workflow APIs
# ---------------------------------------------------------------------------

@app.route("/api/orders", methods=["GET"])
@login_required
def api_list_orders():
    user = get_current_user()
    role = user["role"]
    stage_filter = request.args.get("stage", "").strip()
    orders = store.list_all("orders")

    if role == "customer":
        orders = [o for o in orders if o.get("customer_id") == user["user_id"]]
    elif role == "tailor":
        orders = [o for o in orders if o.get("tailor_id") == user["user_id"]]

    if stage_filter and stage_filter.lower() != "all":
        orders = [o for o in orders if o.get("stage", "").lower() == stage_filter.lower()]
    return jsonify({"orders": sort_by_recent(orders, "updated_at")})


@app.route("/api/orders", methods=["POST"])
@roles_required("admin")
def api_create_order():
    user = get_current_user()
    payload = request.get_json(silent=True) or {}

    customer_id = str(payload.get("customer_id", "")).strip()
    customer_name = str(payload.get("customer_name", "")).strip()
    customer_email = str(payload.get("customer_email", "")).strip().lower()
    customer_phone = str(payload.get("customer_phone", "")).strip()
    if customer_id:
        customer = store.get_item("users", customer_id)
        if customer:
            customer_name = customer_name or customer.get("full_name", "")
            customer_email = customer_email or customer.get("email", "")
            customer_phone = customer_phone or customer.get("phone", "")
    else:
        customer_id = f"GUEST-{uuid.uuid4().hex[:6].upper()}"

    service_id = str(payload.get("service_id", "")).strip()
    service = store.get_item("services", service_id)
    if not service:
        return jsonify({"error": "Please select a valid service."}), 400
    if len(customer_name) < 2:
        return jsonify({"error": "Customer name is required."}), 400

    tailor_id = str(payload.get("tailor_id", "")).strip()
    tailor_name = "Unassigned"
    if tailor_id:
        tailor = store.get_item("users", tailor_id)
        if not tailor or tailor.get("role") != "tailor":
            return jsonify({"error": "Selected tailor not found."}), 400
        tailor_name = tailor["full_name"]

    quantity = max(1, _safe_int(payload.get("quantity"), 1))
    total_price = _safe_float(payload.get("total_price"), service["base_price"] * quantity)
    est_date = str(payload.get("estimated_delivery_date") or today_str(service.get("duration_days", 7)))
    now = utc_now_iso()
    order_id = _generate_id("ORD")

    order = {
        "order_id": order_id,
        "appointment_id": str(payload.get("appointment_id", "")).strip(),
        "customer_id": customer_id,
        "customer_name": customer_name,
        "customer_phone": customer_phone,
        "customer_email": customer_email,
        "tailor_id": tailor_id,
        "tailor_name": tailor_name,
        "service_id": service_id,
        "service_name": service["name"],
        "garment_title": str(payload.get("garment_title") or service["name"]).strip(),
        "fabric_choice": str(payload.get("fabric_choice") or "Customer Fabric").strip(),
        "color_notes": str(payload.get("color_notes") or "").strip(),
        "quantity": quantity,
        "total_price": round(total_price, 2),
        "payment_status": str(payload.get("payment_status") or "Unpaid"),
        "measurement_profile_id": str(payload.get("measurement_profile_id") or ""),
        "measurement_snapshot": {},
        "stage": "Order Placed",
        "priority": str(payload.get("priority") or "Standard"),
        "estimated_delivery_date": est_date,
        "stage_history": [
            {
                "stage": "Order Placed",
                "note": "Order created by administrator.",
                "updated_by": user["full_name"],
                "timestamp": now,
            }
        ],
        "created_at": now,
        "updated_at": now,
    }
    store.put_item("orders", order)

    notification = store.publish_notification(
        event_type="ORDER_CREATED",
        recipient_id=customer_id,
        recipient_name=customer_name,
        recipient_contact=customer_email or customer_phone,
        subject=f"TailorBooking Order Created: {order_id}",
        message=f"Hello {customer_name}, your tailoring order {order_id} ({order['garment_title']}) has been placed. Estimated delivery: {est_date}.",
        related_entity_id=order_id,
    )
    return jsonify({"message": "Order created.", "order": order, "notification": notification}), 201


@app.route("/api/orders/<order_id>", methods=["PUT", "PATCH"])
@roles_required("admin", "tailor")
def api_update_order(order_id: str):
    user = get_current_user()
    order = store.get_item("orders", order_id)
    if not order:
        return jsonify({"error": "Order not found."}), 404
    if user["role"] == "tailor" and order.get("tailor_id") != user["user_id"]:
        return jsonify({"error": "Tailors can only update assigned orders."}), 403

    payload = request.get_json(silent=True) or {}
    now = utc_now_iso()
    notify_event = ""
    stage_note = str(payload.get("note", "")).strip()

    if user["role"] == "admin":
        if "tailor_id" in payload:
            tid = str(payload["tailor_id"] or "").strip()
            if tid:
                tailor = store.get_item("users", tid)
                if not tailor or tailor.get("role") != "tailor":
                    return jsonify({"error": "Selected tailor not found."}), 400
                order["tailor_id"] = tid
                order["tailor_name"] = tailor["full_name"]
                notify_event = "TAILOR_ASSIGNED"
            else:
                order["tailor_id"] = ""
                order["tailor_name"] = "Unassigned"
        if "payment_status" in payload and payload["payment_status"] in PAYMENT_STATUSES:
            order["payment_status"] = payload["payment_status"]
        if "priority" in payload and payload["priority"] in ORDER_PRIORITIES:
            order["priority"] = payload["priority"]
        if "total_price" in payload:
            order["total_price"] = max(0.0, round(_safe_float(payload["total_price"], order["total_price"]), 2))

    if "estimated_delivery_date" in payload and _validate_date(str(payload["estimated_delivery_date"])):
        order["estimated_delivery_date"] = str(payload["estimated_delivery_date"])

    if "measurement_snapshot" in payload and isinstance(payload["measurement_snapshot"], dict):
        order["measurement_snapshot"] = {
            field: round(_safe_float(payload["measurement_snapshot"].get(field), 0.0), 2)
            for field in MEASUREMENT_FIELDS
        }

    if "stage" in payload:
        new_stage = str(payload["stage"]).strip()
        if new_stage not in ORDER_STAGES:
            return jsonify({"error": "Invalid order stage."}), 400
        if new_stage != order.get("stage"):
            order["stage"] = new_stage
            history = list(order.get("stage_history", []))
            history.append(
                {
                    "stage": new_stage,
                    "note": stage_note or f"Moved to {new_stage}.",
                    "updated_by": user["full_name"],
                    "timestamp": now,
                }
            )
            order["stage_history"] = history
            notify_event = "ORDER_STAGE_UPDATED"

    order["updated_at"] = now
    store.put_item("orders", order)

    notification = None
    if notify_event:
        notification = store.publish_notification(
            event_type=notify_event,
            recipient_id=order.get("customer_id", ""),
            recipient_name=order.get("customer_name", "Customer"),
            recipient_contact=order.get("customer_email") or order.get("customer_phone", ""),
            subject=f"TailorBooking Order {order_id}: {order['stage']}",
            message=(
                f"Hello {order['customer_name']}, your order {order_id} ({order['garment_title']}) "
                f"is now in stage '{order['stage']}'. "
                f"{('Note: ' + stage_note + ' ') if stage_note else ''}"
                f"Estimated delivery: {order['estimated_delivery_date']}."
            ),
            related_entity_id=order_id,
        )

    return jsonify({"message": "Order updated.", "order": order, "notification": notification})


@app.route("/api/orders/<order_id>", methods=["DELETE"])
@roles_required("admin")
def api_delete_order(order_id: str):
    if not store.get_item("orders", order_id):
        return jsonify({"error": "Order not found."}), 404
    store.delete_item("orders", order_id)
    return jsonify({"message": "Order deleted."})


# ---------------------------------------------------------------------------
# Deliveries CRUD & Scheduling APIs
# ---------------------------------------------------------------------------

@app.route("/api/deliveries", methods=["GET"])
@login_required
def api_list_deliveries():
    user = get_current_user()
    role = user["role"]
    deliveries = store.list_all("deliveries")

    if role == "customer":
        deliveries = [d for d in deliveries if d.get("customer_id") == user["user_id"]]
    elif role == "tailor":
        my_order_ids = {
            o["order_id"] for o in store.list_all("orders") if o.get("tailor_id") == user["user_id"]
        }
        deliveries = [d for d in deliveries if d.get("order_id") in my_order_ids]

    return jsonify({"deliveries": sort_by_recent(deliveries, "updated_at")})


@app.route("/api/deliveries", methods=["POST"])
@roles_required("admin")
def api_create_delivery():
    payload = request.get_json(silent=True) or {}
    order_id = str(payload.get("order_id", "")).strip()
    order = store.get_item("orders", order_id)
    if not order:
        return jsonify({"error": "Valid order ID is required."}), 400

    scheduled_date = str(payload.get("scheduled_date", "")).strip()
    if not _validate_date(scheduled_date):
        return jsonify({"error": "Valid scheduled date is required."}), 400

    method = str(payload.get("method", "Home Delivery")).strip()
    if method not in DELIVERY_METHODS:
        method = "Home Delivery"

    delivery_id = _generate_id("DEL")
    delivery = {
        "delivery_id": delivery_id,
        "order_id": order_id,
        "customer_id": order["customer_id"],
        "customer_name": order["customer_name"],
        "customer_phone": order["customer_phone"],
        "method": method,
        "scheduled_date": scheduled_date,
        "time_window": str(payload.get("time_window") or DELIVERY_WINDOWS[2]),
        "address": str(payload.get("address") or "").strip(),
        "courier_name": str(payload.get("courier_name") or "Pending Assignment").strip(),
        "status": str(payload.get("status") or "Scheduled"),
        "customer_confirmed": False,
        "notes": str(payload.get("notes") or "").strip(),
        "updated_at": utc_now_iso(),
    }
    store.put_item("deliveries", delivery)

    notification = store.publish_notification(
        event_type="DELIVERY_SCHEDULED",
        recipient_id=order["customer_id"],
        recipient_name=order["customer_name"],
        recipient_contact=order.get("customer_email") or order.get("customer_phone", ""),
        subject=f"TailorBooking Delivery Scheduled: {delivery_id}",
        message=(
            f"Hello {order['customer_name']}, {method} for order {order_id} is scheduled on "
            f"{scheduled_date} ({delivery['time_window']}). Status: {delivery['status']}."
        ),
        related_entity_id=delivery_id,
    )
    return (
        jsonify({"message": "Delivery scheduled.", "delivery": delivery, "notification": notification}),
        201,
    )


@app.route("/api/deliveries/<delivery_id>", methods=["PUT", "PATCH"])
@login_required
def api_update_delivery(delivery_id: str):
    user = get_current_user()
    delivery = store.get_item("deliveries", delivery_id)
    if not delivery:
        return jsonify({"error": "Delivery record not found."}), 404

    payload = request.get_json(silent=True) or {}

    if user["role"] == "customer":
        if delivery.get("customer_id") != user["user_id"]:
            return jsonify({"error": "Not authorized to update this delivery."}), 403
        if "customer_confirmed" in payload:
            delivery["customer_confirmed"] = bool(payload["customer_confirmed"])
        if "notes" in payload:
            delivery["notes"] = str(payload["notes"]).strip()
        if "address" in payload and delivery.get("method") == "Home Delivery":
            delivery["address"] = str(payload["address"]).strip()
        delivery["updated_at"] = utc_now_iso()
        store.put_item("deliveries", delivery)
        return jsonify({"message": "Delivery preferences confirmed.", "delivery": delivery})

    if user["role"] not in {"admin", "tailor"}:
        return jsonify({"error": "Not authorized."}), 403

    old_status = delivery.get("status")
    for field in ("scheduled_date", "time_window", "address", "courier_name", "notes", "method"):
        if field in payload:
            delivery[field] = str(payload[field]).strip()
    if "status" in payload and payload["status"] in DELIVERY_STATUSES:
        delivery["status"] = payload["status"]
    if "customer_confirmed" in payload:
        delivery["customer_confirmed"] = bool(payload["customer_confirmed"])

    delivery["updated_at"] = utc_now_iso()
    store.put_item("deliveries", delivery)

    notification = None
    if delivery.get("status") != old_status or "scheduled_date" in payload:
        # Sync order stage to Delivered if delivery marked Delivered
        order = store.get_item("orders", delivery["order_id"])
        if order and delivery["status"] == "Delivered" and order.get("stage") != "Delivered":
            order["stage"] = "Delivered"
            history = list(order.get("stage_history", []))
            history.append(
                {
                    "stage": "Delivered",
                    "note": f"Completed via delivery {delivery_id}.",
                    "updated_by": user["full_name"],
                    "timestamp": utc_now_iso(),
                }
            )
            order["stage_history"] = history
            order["updated_at"] = utc_now_iso()
            store.put_item("orders", order)

        notification = store.publish_notification(
            event_type=f"DELIVERY_{delivery['status'].upper().replace(' ', '_')}",
            recipient_id=delivery.get("customer_id", ""),
            recipient_name=delivery.get("customer_name", "Customer"),
            recipient_contact=delivery.get("customer_phone", ""),
            subject=f"TailorBooking Delivery Update: {delivery_id}",
            message=(
                f"Hello {delivery['customer_name']}, delivery {delivery_id} for order "
                f"{delivery['order_id']} is now '{delivery['status']}' "
                f"({delivery['scheduled_date']}, {delivery['time_window']})."
            ),
            related_entity_id=delivery_id,
        )

    return jsonify({"message": "Delivery updated.", "delivery": delivery, "notification": notification})


# ---------------------------------------------------------------------------
# Feedback & Issue Resolution APIs
# ---------------------------------------------------------------------------

@app.route("/api/feedback", methods=["GET"])
@login_required
def api_list_feedback():
    user = get_current_user()
    items = store.list_all("feedback")
    if user["role"] == "customer":
        items = [f for f in items if f.get("customer_id") == user["user_id"]]
    return jsonify({"feedback": sort_by_recent(items, "updated_at")})


@app.route("/api/feedback", methods=["POST"])
@login_required
def api_create_feedback():
    user = get_current_user()
    payload = request.get_json(silent=True) or {}
    fb_type = str(payload.get("type", "Review")).strip()
    if fb_type not in FEEDBACK_TYPES:
        fb_type = "Issue"
    subject = str(payload.get("subject", "")).strip()
    message = str(payload.get("message", "")).strip()
    if len(subject) < 3 or len(message) < 5:
        return jsonify({"error": "Please enter both a subject and a detailed message."}), 400

    rating = None
    if payload.get("rating") not in (None, ""):
        r = _safe_int(payload.get("rating"), 0)
        if 1 <= r <= 5:
            rating = r

    now = utc_now_iso()
    record = {
        "feedback_id": _generate_id("FBK"),
        "customer_id": user["user_id"],
        "customer_name": user["full_name"],
        "order_id": str(payload.get("order_id", "")).strip().upper(),
        "appointment_id": str(payload.get("appointment_id", "")).strip().upper(),
        "type": fb_type,
        "rating": rating,
        "subject": subject,
        "message": message,
        "status": "Open",
        "admin_response": "",
        "resolved_by": "",
        "created_at": now,
        "updated_at": now,
    }
    store.put_item("feedback", record)
    return jsonify({"message": "Feedback submitted. Thank you!", "feedback": record}), 201


@app.route("/api/feedback/<feedback_id>/resolve", methods=["PUT", "PATCH", "POST"])
@roles_required("admin")
def api_resolve_feedback(feedback_id: str):
    user = get_current_user()
    item = store.get_item("feedback", feedback_id)
    if not item:
        return jsonify({"error": "Feedback record not found."}), 404
    payload = request.get_json(silent=True) or {}
    status = str(payload.get("status", "Resolved")).strip()
    if status not in FEEDBACK_STATUSES:
        return jsonify({"error": "Invalid feedback status."}), 400

    item["status"] = status
    item["admin_response"] = str(payload.get("admin_response", "")).strip()
    item["resolved_by"] = user["full_name"]
    item["updated_at"] = utc_now_iso()
    store.put_item("feedback", item)

    notification = store.publish_notification(
        event_type="FEEDBACK_RESOLVED",
        recipient_id=item.get("customer_id", ""),
        recipient_name=item.get("customer_name", "Customer"),
        recipient_contact=item.get("customer_id", ""),
        subject=f"TailorBooking Support Update: {feedback_id}",
        message=(
            f"Hello {item['customer_name']}, your {item['type']} '{item['subject']}' "
            f"has been updated to '{status}'. Response: {item['admin_response'] or 'Marked as addressed by our team.'}"
        ),
        related_entity_id=feedback_id,
    )
    return jsonify({"message": "Feedback updated.", "feedback": item, "notification": notification})


# ---------------------------------------------------------------------------
# Notifications & Analytics APIs
# ---------------------------------------------------------------------------

@app.route("/api/notifications", methods=["GET"])
@login_required
def api_list_notifications():
    user = get_current_user()
    items = store.list_all("notifications")
    if user["role"] == "customer":
        items = [n for n in items if n.get("recipient_id") == user["user_id"]]
    return jsonify({"notifications": sort_by_recent(items, "created_at")[:60]})


@app.route("/api/notifications/test", methods=["POST"])
@roles_required("admin")
def api_test_notification():
    user = get_current_user()
    payload = request.get_json(silent=True) or {}
    subject = str(payload.get("subject", "TailorBooking SNS Test Alert")).strip()
    message = str(
        payload.get(
            "message",
            "This is a verification alert confirming TailorBooking notification routing.",
        )
    ).strip()
    record = store.publish_notification(
        event_type="SYSTEM_TEST_NOTIFICATION",
        recipient_id=user["user_id"],
        recipient_name=user["full_name"],
        recipient_contact=user["email"],
        subject=subject,
        message=message,
        related_entity_id="TEST-SNS",
    )
    return jsonify({"message": "Test notification dispatched.", "notification": record})


@app.route("/api/analytics/summary", methods=["GET"])
@login_required
def api_analytics_summary():
    user = get_current_user()
    appointments = store.list_all("appointments")
    orders = store.list_all("orders")
    deliveries = store.list_all("deliveries")
    feedback = store.list_all("feedback")
    notifications = store.list_all("notifications")
    users = store.list_all("users")

    if user["role"] == "customer":
        uid = user["user_id"]
        appointments = [a for a in appointments if a.get("customer_id") == uid]
        orders = [o for o in orders if o.get("customer_id") == uid]
        deliveries = [d for d in deliveries if d.get("customer_id") == uid]
        feedback = [f for f in feedback if f.get("customer_id") == uid]
        notifications = [n for n in notifications if n.get("recipient_id") == uid]
    elif user["role"] == "tailor":
        uid = user["user_id"]
        appointments = [a for a in appointments if a.get("tailor_id") == uid]
        orders = [o for o in orders if o.get("tailor_id") == uid]
        order_ids = {o["order_id"] for o in orders}
        deliveries = [d for d in deliveries if d.get("order_id") in order_ids]

    stage_counts: dict[str, int] = {}
    revenue = 0.0
    for o in orders:
        stg = o.get("stage", "Order Placed")
        stage_counts[stg] = stage_counts.get(stg, 0) + 1
        if o.get("stage") != "Cancelled":
            revenue += _safe_float(o.get("total_price"), 0.0)

    return jsonify(
        {
            "role": user["role"],
            "total_appointments": len(appointments),
            "pending_appointments": sum(1 for a in appointments if a.get("status") == "Pending"),
            "confirmed_appointments": sum(1 for a in appointments if a.get("status") == "Confirmed"),
            "total_orders": len(orders),
            "active_orders": sum(
                1 for o in orders if o.get("stage") not in {"Delivered", "Cancelled"}
            ),
            "delivered_orders": sum(1 for o in orders if o.get("stage") == "Delivered"),
            "scheduled_deliveries": sum(
                1 for d in deliveries if d.get("status") in {"Scheduled", "Ready for Pickup", "Dispatched"}
            ),
            "open_issues": sum(1 for f in feedback if f.get("status") != "Resolved"),
            "total_notifications": len(notifications),
            "total_customers": sum(1 for u in users if u.get("role") == "customer"),
            "total_tailors": sum(1 for u in users if u.get("role") == "tailor"),
            "estimated_revenue": round(revenue, 2),
            "stage_breakdown": stage_counts,
            "system": store.status_summary(),
        }
    )


@app.route("/api/customers", methods=["GET"])
@roles_required("admin")
def api_list_customers():
    customers = [_sanitize_user(u) for u in store.list_all("users") if u.get("role") == "customer"]
    return jsonify({"customers": customers})


# ---------------------------------------------------------------------------
# Entry Point
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    host = os.environ.get("HOST", "127.0.0.1")
    port = int(os.environ.get("PORT", "5000"))
    debug = os.environ.get("FLASK_DEBUG", "false").lower() == "true"
    logger.info(
        "Starting TailorBooking on http://%s:%s | Mode: %s",
        host,
        port,
        store.mode.upper(),
    )
    app.run(host=host, port=port, debug=debug)
