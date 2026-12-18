"""Movie Magic: Smart Movie Ticket Booking System.

Single-file Flask backend integrated with Amazon DynamoDB and Amazon SNS,
designed for deployment on Amazon EC2 using an IAM instance profile.
"""

from __future__ import annotations

import base64
import copy
import hmac
import json
import logging
import os
import re
import secrets
import threading
import uuid
from datetime import datetime, timezone
from decimal import Decimal
from functools import wraps
from typing import Optional
from urllib.parse import urlparse

import boto3
from boto3.dynamodb.conditions import Key
from boto3.dynamodb.types import TypeSerializer
from botocore.exceptions import BotoCoreError, ClientError, NoCredentialsError
import click
from dotenv import load_dotenv
from flask import (
    Flask,
    abort,
    flash,
    jsonify,
    redirect,
    render_template,
    request,
    session,
    url_for,
)
from werkzeug.security import check_password_hash, generate_password_hash

# Load variables from .env if present (production systemd uses EnvironmentFile).
load_dotenv()

# ---------------------------------------------------------------------------
# Logging Configuration (never log secrets, passwords, or full PII)
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=os.environ.get("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("moviemagic")

# ---------------------------------------------------------------------------
# Flask Application & Configuration
# ---------------------------------------------------------------------------
app = Flask(__name__)

_secret_key = os.environ.get("FLASK_SECRET_KEY", "").strip()
if not _secret_key:
    # Fallback ephemeral key for syntax checks or temporary local runs only;
    # production deployments MUST set FLASK_SECRET_KEY in environment config.
    _secret_key = secrets.token_hex(32)
    logger.warning(
        "FLASK_SECRET_KEY is not set; using an ephemeral key. "
        "Sessions will reset on restart."
    )

app.config.update(
    SECRET_KEY=_secret_key,
    SESSION_COOKIE_HTTPONLY=True,
    SESSION_COOKIE_SAMESITE="Lax",
    SESSION_COOKIE_SECURE=(
        os.environ.get("SESSION_COOKIE_SECURE", "false").strip().lower() == "true"
    ),
)

AWS_REGION = os.environ.get("AWS_REGION", "us-east-1").strip()
USERS_TABLE_NAME = os.environ.get("USERS_TABLE", "MovieMagicUsers").strip()
MOVIES_TABLE_NAME = os.environ.get("MOVIES_TABLE", "MovieMagicMovies").strip()
BOOKINGS_TABLE_NAME = os.environ.get("BOOKINGS_TABLE", "MovieMagicBookings").strip()
BOOKINGS_USER_GSI = os.environ.get("BOOKINGS_USER_GSI", "user_email-index").strip()
SNS_TOPIC_ARN = os.environ.get("SNS_TOPIC_ARN", "").strip()
_raw_currency = os.environ.get("CURRENCY_SYMBOL", "INR ").strip()
CURRENCY_SYMBOL = f"{_raw_currency} " if _raw_currency.isalpha() else _raw_currency

SEAT_ROWS = ["A", "B", "C", "D", "E"]
SEAT_COLS = list(range(1, 9))
VALID_SEATS = {f"{row}{col}" for row in SEAT_ROWS for col in SEAT_COLS}
MAX_SEATS_PER_BOOKING = 6
EMAIL_REGEX = re.compile(r"^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$")

_type_serializer = TypeSerializer()

# ---------------------------------------------------------------------------
# AWS SDK Clients & Local Fallback Store (when AWS credentials are absent)
# ---------------------------------------------------------------------------
USE_LOCAL_STORE_SETTING = os.environ.get("USE_LOCAL_STORE", "auto").strip().lower()
_local_mode_cached: Optional[bool] = None
_local_store_lock = threading.Lock()
LOCAL_STORE_PATH = os.path.join(app.instance_path, "local_store.json")

_dynamodb_resource = None
_dynamodb_client = None
_sns_client = None


class DuplicateUserError(Exception):
    """Raised when registering an email that already exists."""


class SeatConflictError(Exception):
    """Raised when one or more requested seats are already booked."""


class BookingConflictError(Exception):
    """Raised when a booking cannot be updated due to a state conflict."""


def is_local_mode() -> bool:
    """Return True when running with the local JSON store instead of AWS."""
    global _local_mode_cached
    if USE_LOCAL_STORE_SETTING in {"true", "1", "yes"}:
        return True
    if USE_LOCAL_STORE_SETTING in {"false", "0", "no"}:
        return False
    if _local_mode_cached is None:
        has_creds = boto3.Session().get_credentials() is not None
        _local_mode_cached = not has_creds
        if _local_mode_cached:
            logger.warning(
                "AWS credentials were not found; using local JSON store at %s. "
                "Configure AWS credentials and restart to switch to DynamoDB/SNS.",
                LOCAL_STORE_PATH,
            )
    return _local_mode_cached


def _to_json_compatible(value):
    """Recursively convert Decimal values to int for JSON persistence."""
    if isinstance(value, Decimal):
        return int(value)
    if isinstance(value, dict):
        return {k: _to_json_compatible(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_to_json_compatible(v) for v in value]
    return value


def _load_local_store_unlocked() -> dict:
    """Load the local JSON store, auto-seeding sample movies on first run."""
    os.makedirs(app.instance_path, exist_ok=True)
    if not os.path.exists(LOCAL_STORE_PATH):
        initial_data = {
            "users": {},
            "movies": {
                m["movie_id"]: _to_json_compatible(copy.deepcopy(m))
                for m in SYNTHETIC_MOVIES
            },
            "bookings": {},
        }
        _save_local_store_unlocked(initial_data)
        return initial_data
    with open(LOCAL_STORE_PATH, "r", encoding="utf-8") as fh:
        data = json.load(fh)
    data.setdefault("users", {})
    data.setdefault("movies", {})
    data.setdefault("bookings", {})
    return data


def _save_local_store_unlocked(data: dict) -> None:
    """Persist the local JSON store atomically inside instance_path."""
    os.makedirs(app.instance_path, exist_ok=True)
    tmp_path = f"{LOCAL_STORE_PATH}.tmp"
    with open(tmp_path, "w", encoding="utf-8") as fh:
        json.dump(_to_json_compatible(data), fh, indent=2)
    os.replace(tmp_path, LOCAL_STORE_PATH)


def get_dynamodb_resource():
    """Return a cached DynamoDB Boto3 resource."""
    global _dynamodb_resource
    if _dynamodb_resource is None:
        _dynamodb_resource = boto3.resource("dynamodb", region_name=AWS_REGION)
    return _dynamodb_resource


def get_dynamodb_client():
    """Return a cached low-level DynamoDB client for atomic transactions."""
    global _dynamodb_client
    if _dynamodb_client is None:
        _dynamodb_client = boto3.client("dynamodb", region_name=AWS_REGION)
    return _dynamodb_client


def get_sns_client():
    """Return a cached Amazon SNS Boto3 client."""
    global _sns_client
    if _sns_client is None:
        _sns_client = boto3.client("sns", region_name=AWS_REGION)
    return _sns_client


def serialize_dynamodb_item(item: dict) -> dict:
    """Convert a Python dictionary into low-level DynamoDB AttributeValue format."""
    return {key: _type_serializer.serialize(value) for key, value in item.items()}


# ---------------------------------------------------------------------------
# Security Helpers: CSRF Protection, Safe Redirects, Auth Decorator
# ---------------------------------------------------------------------------
def get_csrf_token() -> str:
    """Return or create the per-session CSRF token."""
    token = session.get("_csrf_token")
    if not token:
        token = secrets.token_urlsafe(32)
        session["_csrf_token"] = token
    return token


@app.context_processor
def inject_template_globals():
    """Expose CSRF token and common UI globals to all Jinja2 templates."""
    return {
        "csrf_token": get_csrf_token,
        "current_user": {
            "email": session.get("user_email"),
            "name": session.get("user_name"),
            "city": session.get("user_city"),
        }
        if session.get("user_email")
        else None,
        "currency_symbol": CURRENCY_SYMBOL,
        "aws_region": AWS_REGION,
    }


@app.before_request
def verify_csrf_on_post():
    """Validate CSRF token on every POST request."""
    if request.method == "POST":
        session_token = session.get("_csrf_token", "")
        submitted_token = request.form.get("csrf_token", "")
        if not session_token or not submitted_token:
            logger.warning("CSRF validation failed (missing token) on %s", request.path)
            abort(403, description="Security token missing. Please refresh and try again.")
        if not hmac.compare_digest(session_token, submitted_token):
            logger.warning("CSRF validation failed (token mismatch) on %s", request.path)
            abort(403, description="Invalid security token. Please refresh and try again.")


def is_safe_redirect_url(target: str) -> bool:
    """Ensure redirect targets stay within this application."""
    if not target:
        return False
    parsed = urlparse(target)
    return parsed.scheme == "" and parsed.netloc == "" and target.startswith("/") and not target.startswith("//")


def login_required(view_func):
    """Require an authenticated user session before accessing a route."""
    @wraps(view_func)
    def wrapped_view(*args, **kwargs):
        if not session.get("user_email"):
            flash("Please log in to continue.", "warning")
            return redirect(url_for("login", next=request.path))
        return view_func(*args, **kwargs)
    return wrapped_view


# ---------------------------------------------------------------------------
# Helper Functions for Formatting, Pagination, and AWS Error Messages
# ---------------------------------------------------------------------------
def utc_now_iso() -> str:
    """Return current UTC timestamp in ISO-8601 format."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def mask_display_name(full_name: str) -> str:
    """Return a non-PII display label (first name + last initial) for SNS fan-out."""
    parts = [part for part in (full_name or "").strip().split() if part]
    if not parts:
        return "Guest"
    if len(parts) == 1:
        return parts[0]
    return f"{parts[0]} {parts[-1][0].upper()}."


def encode_cursor(last_key: Optional[dict]) -> Optional[str]:
    """Encode DynamoDB LastEvaluatedKey safely as a URL-safe base64 token."""
    if not last_key:
        return None
    raw = json.dumps(last_key, separators=(",", ":")).encode("utf-8")
    return base64.urlsafe_b64encode(raw).decode("ascii")


def decode_cursor(cursor_token: Optional[str]) -> Optional[dict]:
    """Decode a pagination cursor token back into ExclusiveStartKey."""
    if not cursor_token:
        return None
    try:
        raw = base64.urlsafe_b64decode(cursor_token.encode("ascii"))
        parsed = json.loads(raw.decode("utf-8"))
        if isinstance(parsed, dict) and all(isinstance(k, str) for k in parsed.keys()):
            return parsed
    except Exception:
        return None
    return None


def describe_aws_error(exc: Exception) -> str:
    """Map Boto3 exceptions to clear, safe, student-friendly messages."""
    if isinstance(exc, NoCredentialsError):
        return (
            "AWS credentials were not found. Ensure the EC2 IAM Instance Profile "
            "is attached and active."
        )
    if isinstance(exc, ClientError):
        code = exc.response.get("Error", {}).get("Code", "ClientError")
        if code == "AccessDeniedException":
            return (
                "AWS IAM permission denied (AccessDeniedException). Verify the "
                "EC2 IAM role policy allows the required DynamoDB/SNS actions."
            )
        if code == "ResourceNotFoundException":
            return (
                "Required AWS resource was not found (ResourceNotFoundException). "
                "Verify DynamoDB table names, GSI name, and AWS_REGION."
            )
        if code == "ProvisionedThroughputExceededException":
            return "Database is temporarily busy. Please retry in a few seconds."
        return f"AWS service error ({code}). Check application logs for details."
    if isinstance(exc, BotoCoreError):
        return "Could not connect to AWS service endpoint. Check network and AWS_REGION."
    return "An unexpected server error occurred."


def scan_all_movies() -> list[dict]:
    """Scan all movies from DynamoDB or the local store."""
    if is_local_mode():
        with _local_store_lock:
            data = _load_local_store_unlocked()
            items = [copy.deepcopy(m) for m in data["movies"].values()]
    else:
        table = get_dynamodb_resource().Table(MOVIES_TABLE_NAME)
        items = []
        scan_kwargs: dict = {}

        while True:
            response = table.scan(**scan_kwargs)
            items.extend(response.get("Items", []))
            last_key = response.get("LastEvaluatedKey")
            if not last_key:
                break
            scan_kwargs["ExclusiveStartKey"] = last_key

    # Normalize numeric fields for template rendering
    for movie in items:
        movie["ticket_price_num"] = int(movie.get("ticket_price", 0))
        movie["available_seats_num"] = int(movie.get("available_seats", 0))
        movie["total_seats_num"] = int(movie.get("total_seats", len(VALID_SEATS)))
        movie["booked_seats"] = movie.get("booked_seats") or {}

    items.sort(key=lambda m: (m.get("show_date", ""), m.get("show_time", ""), m.get("title", "")))
    return items


def db_get_user(email: str) -> Optional[dict]:
    """Fetch a user record by email from DynamoDB or the local store."""
    if is_local_mode():
        with _local_store_lock:
            data = _load_local_store_unlocked()
            user = data["users"].get(email)
            return copy.deepcopy(user) if user else None
    users_table = get_dynamodb_resource().Table(USERS_TABLE_NAME)
    resp = users_table.get_item(Key={"email": email})
    return resp.get("Item")


def db_create_user(user_item: dict) -> None:
    """Create a user record if the email does not already exist."""
    if is_local_mode():
        email = user_item["email"]
        with _local_store_lock:
            data = _load_local_store_unlocked()
            if email in data["users"]:
                raise DuplicateUserError()
            data["users"][email] = _to_json_compatible(copy.deepcopy(user_item))
            _save_local_store_unlocked(data)
        return
    users_table = get_dynamodb_resource().Table(USERS_TABLE_NAME)
    try:
        users_table.put_item(
            Item=user_item,
            ConditionExpression="attribute_not_exists(email)",
        )
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") == "ConditionalCheckFailedException":
            raise DuplicateUserError() from exc
        raise


def db_get_movie(movie_id: str) -> Optional[dict]:
    """Fetch a single movie show by movie_id from DynamoDB or the local store."""
    if is_local_mode():
        with _local_store_lock:
            data = _load_local_store_unlocked()
            movie = data["movies"].get(movie_id)
            return copy.deepcopy(movie) if movie else None
    movies_table = get_dynamodb_resource().Table(MOVIES_TABLE_NAME)
    return movies_table.get_item(Key={"movie_id": movie_id}).get("Item")


def db_book_seats(movie_id: str, selected_seats: list[str], booking_item: dict) -> None:
    """Atomically reserve seats on a movie show and insert the booking record."""
    seat_count = len(selected_seats)
    booking_id = booking_item["booking_id"]

    if is_local_mode():
        with _local_store_lock:
            data = _load_local_store_unlocked()
            movie = data["movies"].get(movie_id)
            if not movie or int(movie.get("available_seats", 0)) < seat_count:
                raise SeatConflictError()
            booked_seats = movie.setdefault("booked_seats", {})
            if any(seat in booked_seats for seat in selected_seats):
                raise SeatConflictError()
            if booking_id in data["bookings"]:
                raise SeatConflictError()
            for seat in selected_seats:
                booked_seats[seat] = booking_id
            movie["available_seats"] = int(movie.get("available_seats", 0)) - seat_count
            data["bookings"][booking_id] = _to_json_compatible(copy.deepcopy(booking_item))
            _save_local_store_unlocked(data)
        return

    expr_attr_names = {
        "#booked_seats": "booked_seats",
        "#avail": "available_seats",
    }
    set_clauses = []
    cond_clauses = ["attribute_exists(movie_id)", "#avail >= :qty"]

    for idx, seat in enumerate(selected_seats):
        placeholder = f"#s{idx}"
        expr_attr_names[placeholder] = seat
        set_clauses.append(f"#booked_seats.{placeholder} = :bid")
        cond_clauses.append(f"attribute_not_exists(#booked_seats.{placeholder})")

    set_clauses.append("#avail = #avail - :qty")

    try:
        get_dynamodb_client().transact_write_items(
            TransactItems=[
                {
                    "Update": {
                        "TableName": MOVIES_TABLE_NAME,
                        "Key": {"movie_id": {"S": movie_id}},
                        "UpdateExpression": "SET " + ", ".join(set_clauses),
                        "ConditionExpression": " AND ".join(cond_clauses),
                        "ExpressionAttributeNames": expr_attr_names,
                        "ExpressionAttributeValues": {
                            ":bid": {"S": booking_id},
                            ":qty": {"N": str(seat_count)},
                        },
                    }
                },
                {
                    "Put": {
                        "TableName": BOOKINGS_TABLE_NAME,
                        "Item": serialize_dynamodb_item(booking_item),
                        "ConditionExpression": "attribute_not_exists(booking_id)",
                    }
                },
            ]
        )
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") == "TransactionCanceledException":
            raise SeatConflictError() from exc
        raise


def db_update_booking_sns(booking_id: str, sns_status: str, sns_message_id: Optional[str]) -> None:
    """Persist SNS delivery status onto an existing booking record."""
    if is_local_mode():
        with _local_store_lock:
            data = _load_local_store_unlocked()
            booking = data["bookings"].get(booking_id)
            if booking:
                booking["sns_status"] = sns_status
                booking["sns_message_id"] = sns_message_id or ""
                _save_local_store_unlocked(data)
        return
    bookings_table = get_dynamodb_resource().Table(BOOKINGS_TABLE_NAME)
    bookings_table.update_item(
        Key={"booking_id": booking_id},
        UpdateExpression="SET sns_status = :st, sns_message_id = :mid",
        ExpressionAttributeValues={
            ":st": sns_status,
            ":mid": sns_message_id or "",
        },
    )


def db_query_user_bookings(
    user_email: str, limit: int, start_key: Optional[dict]
) -> tuple[list[dict], Optional[dict]]:
    """Query a user's bookings sorted newest-first with cursor pagination."""
    if is_local_mode():
        with _local_store_lock:
            data = _load_local_store_unlocked()
            matched = [
                copy.deepcopy(b)
                for b in data["bookings"].values()
                if b.get("user_email") == user_email
            ]
        matched.sort(key=lambda b: (b.get("created_at", ""), b.get("booking_id", "")), reverse=True)
        offset = int(start_key.get("offset", 0)) if isinstance(start_key, dict) else 0
        page = matched[offset : offset + limit]
        next_key = {"offset": offset + limit} if offset + limit < len(matched) else None
        return page, next_key

    bookings_table = get_dynamodb_resource().Table(BOOKINGS_TABLE_NAME)
    query_kwargs = {
        "IndexName": BOOKINGS_USER_GSI,
        "KeyConditionExpression": Key("user_email").eq(user_email),
        "ScanIndexForward": False,
        "Limit": limit,
    }
    if start_key:
        query_kwargs["ExclusiveStartKey"] = start_key
    resp = bookings_table.query(**query_kwargs)
    return resp.get("Items", []), resp.get("LastEvaluatedKey")


def db_get_booking(booking_id: str) -> Optional[dict]:
    """Fetch a single booking record by booking_id."""
    if is_local_mode():
        with _local_store_lock:
            data = _load_local_store_unlocked()
            booking = data["bookings"].get(booking_id)
            return copy.deepcopy(booking) if booking else None
    bookings_table = get_dynamodb_resource().Table(BOOKINGS_TABLE_NAME)
    return bookings_table.get_item(Key={"booking_id": booking_id}).get("Item")


def db_cancel_booking(
    booking_id: str,
    user_email: str,
    movie_id: str,
    seats: list[str],
    cancelled_at: str,
) -> None:
    """Atomically cancel a confirmed booking and release its seats."""
    if is_local_mode():
        with _local_store_lock:
            data = _load_local_store_unlocked()
            booking = data["bookings"].get(booking_id)
            if (
                not booking
                or booking.get("user_email") != user_email
                or booking.get("status") != "CONFIRMED"
            ):
                raise BookingConflictError()
            movie = data["movies"].get(movie_id)
            if not movie:
                raise BookingConflictError()
            booking["status"] = "CANCELLED"
            booking["cancelled_at"] = cancelled_at
            booked_seats = movie.setdefault("booked_seats", {})
            for seat in seats:
                booked_seats.pop(seat, None)
            movie["available_seats"] = int(movie.get("available_seats", 0)) + len(seats)
            _save_local_store_unlocked(data)
        return

    expr_attr_names = {"#booked_seats": "booked_seats", "#avail": "available_seats"}
    remove_clauses = []
    for idx, seat in enumerate(seats):
        placeholder = f"#s{idx}"
        expr_attr_names[placeholder] = seat
        remove_clauses.append(f"#booked_seats.{placeholder}")

    movie_update_expr = "SET #avail = #avail + :qty"
    if remove_clauses:
        movie_update_expr += " REMOVE " + ", ".join(remove_clauses)

    try:
        get_dynamodb_client().transact_write_items(
            TransactItems=[
                {
                    "Update": {
                        "TableName": BOOKINGS_TABLE_NAME,
                        "Key": {"booking_id": {"S": booking_id}},
                        "UpdateExpression": "SET #st = :cancelled, cancelled_at = :now",
                        "ConditionExpression": (
                            "attribute_exists(booking_id) AND #st = :confirmed AND user_email = :email"
                        ),
                        "ExpressionAttributeNames": {"#st": "status"},
                        "ExpressionAttributeValues": {
                            ":cancelled": {"S": "CANCELLED"},
                            ":confirmed": {"S": "CONFIRMED"},
                            ":email": {"S": user_email},
                            ":now": {"S": cancelled_at},
                        },
                    }
                },
                {
                    "Update": {
                        "TableName": MOVIES_TABLE_NAME,
                        "Key": {"movie_id": {"S": movie_id}},
                        "UpdateExpression": movie_update_expr,
                        "ConditionExpression": "attribute_exists(movie_id)",
                        "ExpressionAttributeNames": expr_attr_names,
                        "ExpressionAttributeValues": {":qty": {"N": str(len(seats))}},
                    }
                },
            ]
        )
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") == "TransactionCanceledException":
            raise BookingConflictError() from exc
        raise


def publish_booking_sns(
    booking_id: str,
    attendee_label: str,
    movie: dict,
    seats: list[str],
    total_amount: int,
    event_type: str = "CONFIRMED",
) -> tuple[str, Optional[str], Optional[str]]:
    """Publish a non-PII booking notification to the configured SNS topic.

    Returns a tuple: (sns_status, message_id, error_note).
    """
    if is_local_mode():
        logger.info("Running in local mode without AWS credentials; skipping SNS publish for %s.", booking_id)
        return (
            "NOT_CONFIGURED",
            None,
            "Running in local mode without AWS credentials; SNS publish skipped.",
        )

    if not SNS_TOPIC_ARN:
        logger.warning("SNS_TOPIC_ARN is not configured; skipping SNS publish for %s.", booking_id)
        return (
            "NOT_CONFIGURED",
            None,
            "SNS_TOPIC_ARN is not configured in environment variables.",
        )

    subject = (
        f"Movie Magic Booking {event_type}: {booking_id} - {movie.get('title', 'Show')}"
    )[:100]

    message_lines = [
        f"Movie Magic Ticket {event_type}",
        "----------------------------------------",
        f"Booking Reference : {booking_id}",
        f"Attendee          : {attendee_label}",
        f"Movie             : {movie.get('title', '')}",
        f"Theater           : {movie.get('theater', '')} ({movie.get('city', '')})",
        f"Showtime          : {movie.get('show_date', '')} at {movie.get('show_time', '')}",
        f"Seats             : {', '.join(seats)}",
        f"Total Amount      : {CURRENCY_SYMBOL}{total_amount}",
        f"Status            : {event_type}",
        f"Timestamp (UTC)   : {utc_now_iso()}",
        "",
        "Note: This message was published to an Amazon SNS Topic. Actual inbox "
        "delivery applies only to confirmed topic subscribers.",
    ]

    try:
        response = get_sns_client().publish(
            TopicArn=SNS_TOPIC_ARN,
            Subject=subject,
            Message="\n".join(message_lines),
        )
        message_id = response.get("MessageId")
        logger.info(
            "SNS publish accepted for booking_id=%s event=%s message_id=%s",
            booking_id,
            event_type,
            message_id,
        )
        return ("ACCEPTED_BY_SNS", message_id, None)
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        logger.error("SNS publish failed for booking_id=%s: %s", booking_id, exc)
        return ("FAILED", None, describe_aws_error(exc))


# ---------------------------------------------------------------------------
# Web Routes
# ---------------------------------------------------------------------------
@app.route("/")
def index():
    """Home page: browse and filter movie shows by city, genre, date, or keyword."""
    selected_city = request.args.get("city", "").strip()
    selected_genre = request.args.get("genre", "").strip()
    selected_date = request.args.get("show_date", "").strip()
    search_query = request.args.get("q", "").strip()

    movies: list[dict] = []
    cities: list[str] = []
    genres: list[str] = []
    dates: list[str] = []
    db_error = None

    try:
        all_movies = scan_all_movies()
        cities = sorted({m.get("city", "") for m in all_movies if m.get("city")})
        genres = sorted({m.get("genre", "") for m in all_movies if m.get("genre")})
        dates = sorted({m.get("show_date", "") for m in all_movies if m.get("show_date")})

        q_lower = search_query.lower()
        for movie in all_movies:
            if selected_city and movie.get("city", "").lower() != selected_city.lower():
                continue
            if selected_genre and movie.get("genre", "").lower() != selected_genre.lower():
                continue
            if selected_date and movie.get("show_date", "") != selected_date:
                continue
            if q_lower:
                haystack = " ".join(
                    [
                        movie.get("title", ""),
                        movie.get("genre", ""),
                        movie.get("city", ""),
                        movie.get("theater", ""),
                        movie.get("language", ""),
                    ]
                ).lower()
                if q_lower not in haystack:
                    continue
            movies.append(movie)
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        logger.error("Failed to load movies from DynamoDB: %s", exc)
        db_error = describe_aws_error(exc)

    return render_template(
        "index.html",
        movies=movies,
        cities=cities,
        genres=genres,
        dates=dates,
        selected_city=selected_city,
        selected_genre=selected_genre,
        selected_date=selected_date,
        search_query=search_query,
        db_error=db_error,
    )


@app.route("/register", methods=["GET", "POST"])
def register():
    """Register a new user account in DynamoDB using conditional put."""
    if session.get("user_email"):
        return redirect(url_for("index"))

    form_data = {"full_name": "", "email": "", "city": "Hyderabad"}

    if request.method == "POST":
        full_name = request.form.get("full_name", "").strip()
        email = request.form.get("email", "").strip().lower()
        city = request.form.get("city", "").strip() or "Hyderabad"
        password = request.form.get("password", "")
        confirm_password = request.form.get("confirm_password", "")

        form_data = {"full_name": full_name, "email": email, "city": city}

        errors = []
        if len(full_name) < 2 or len(full_name) > 80:
            errors.append("Full name must be between 2 and 80 characters.")
        if not EMAIL_REGEX.match(email):
            errors.append("Please enter a valid email address.")
        if len(password) < 8:
            errors.append("Password must be at least 8 characters long.")
        if password != confirm_password:
            errors.append("Passwords do not match.")

        if errors:
            for msg in errors:
                flash(msg, "danger")
            return render_template("register.html", form_data=form_data), 400

        user_id = f"USR-{uuid.uuid4().hex[:10].upper()}"
        user_item = {
            "email": email,
            "user_id": user_id,
            "full_name": full_name,
            "city": city,
            "password_hash": generate_password_hash(password),
            "created_at": utc_now_iso(),
        }

        try:
            db_create_user(user_item)
        except DuplicateUserError:
            flash("An account with that email already exists. Please log in.", "warning")
            return render_template("register.html", form_data=form_data), 409
        except (ClientError, BotoCoreError, NoCredentialsError) as exc:
            logger.error("User registration AWS error: %s", exc)
            flash(describe_aws_error(exc), "danger")
            return render_template("register.html", form_data=form_data), 500

        session.clear()
        session["user_email"] = email
        session["user_id"] = user_id
        session["user_name"] = full_name
        session["user_city"] = city
        session["_csrf_token"] = secrets.token_urlsafe(32)
        logger.info("Registered new user user_id=%s", user_id)

        flash(f"Welcome to Movie Magic, {full_name}! Your account is ready.", "success")
        return redirect(url_for("index"))

    return render_template("register.html", form_data=form_data)


@app.route("/login", methods=["GET", "POST"])
def login():
    """Authenticate an existing user against MovieMagicUsers."""
    if session.get("user_email"):
        return redirect(url_for("index"))

    next_url = request.args.get("next", "") or request.form.get("next", "")
    email_prefill = ""

    if request.method == "POST":
        email = request.form.get("email", "").strip().lower()
        password = request.form.get("password", "")
        email_prefill = email

        if not EMAIL_REGEX.match(email) or not password:
            flash("Please provide a valid email and password.", "danger")
            return render_template("login.html", email=email_prefill, next_url=next_url), 400

        try:
            user = db_get_user(email)
        except (ClientError, BotoCoreError, NoCredentialsError) as exc:
            logger.error("Login DynamoDB error: %s", exc)
            flash(describe_aws_error(exc), "danger")
            return render_template("login.html", email=email_prefill, next_url=next_url), 500

        if not user or not check_password_hash(user.get("password_hash", ""), password):
            flash("Invalid email or password.", "danger")
            return render_template("login.html", email=email_prefill, next_url=next_url), 401

        session.clear()
        session["user_email"] = user["email"]
        session["user_id"] = user.get("user_id", "")
        session["user_name"] = user.get("full_name", "Moviegoer")
        session["user_city"] = user.get("city", "")
        session["_csrf_token"] = secrets.token_urlsafe(32)
        logger.info("User logged in user_id=%s", session["user_id"])

        flash(f"Welcome back, {session['user_name']}!", "success")
        if is_safe_redirect_url(next_url):
            return redirect(next_url)
        return redirect(url_for("index"))

    return render_template("login.html", email=email_prefill, next_url=next_url)


@app.route("/logout", methods=["POST"])
def logout():
    """Log out the current user safely via CSRF-protected POST."""
    user_id = session.get("user_id", "unknown")
    session.clear()
    logger.info("User logged out user_id=%s", user_id)
    flash("You have been logged out.", "info")
    return redirect(url_for("index"))


@app.route("/movies/<movie_id>/book", methods=["GET", "POST"])
@login_required
def book_movie(movie_id: str):
    """Display interactive seat map and execute atomic DynamoDB booking."""
    try:
        movie = db_get_movie(movie_id)
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        logger.error("Failed to fetch movie_id=%s: %s", movie_id, exc)
        flash(describe_aws_error(exc), "danger")
        return redirect(url_for("index"))

    if not movie:
        abort(404, description="The requested movie show was not found.")

    movie["ticket_price_num"] = int(movie.get("ticket_price", 0))
    movie["available_seats_num"] = int(movie.get("available_seats", 0))
    movie["booked_seats"] = movie.get("booked_seats") or {}

    if request.method == "POST":
        raw_seats = request.form.getlist("seats")
        selected_seats = sorted({s.strip().upper() for s in raw_seats if s.strip()})

        if not selected_seats:
            flash("Please select at least 1 seat to proceed.", "warning")
            return render_template(
                "book.html",
                movie=movie,
                seat_rows=SEAT_ROWS,
                seat_cols=SEAT_COLS,
                max_seats=MAX_SEATS_PER_BOOKING,
            ), 400

        if len(selected_seats) > MAX_SEATS_PER_BOOKING:
            flash(f"You can book at most {MAX_SEATS_PER_BOOKING} seats per transaction.", "warning")
            return render_template(
                "book.html",
                movie=movie,
                seat_rows=SEAT_ROWS,
                seat_cols=SEAT_COLS,
                max_seats=MAX_SEATS_PER_BOOKING,
            ), 400

        if any(seat not in VALID_SEATS for seat in selected_seats):
            flash("One or more selected seat codes are invalid.", "danger")
            return render_template(
                "book.html",
                movie=movie,
                seat_rows=SEAT_ROWS,
                seat_cols=SEAT_COLS,
                max_seats=MAX_SEATS_PER_BOOKING,
            ), 400

        booking_id = f"BKG-{datetime.now(timezone.utc).strftime('%Y%m%d')}-{uuid.uuid4().hex[:6].upper()}"
        seat_count = len(selected_seats)
        ticket_price = int(movie.get("ticket_price", 0))
        total_amount = seat_count * ticket_price
        created_at = utc_now_iso()
        user_email = session["user_email"]
        user_name = session.get("user_name", "Moviegoer")

        booking_item = {
            "booking_id": booking_id,
            "user_email": user_email,
            "user_name": user_name,
            "movie_id": movie_id,
            "movie_title": movie.get("title", ""),
            "theater": movie.get("theater", ""),
            "city": movie.get("city", ""),
            "show_date": movie.get("show_date", ""),
            "show_time": movie.get("show_time", ""),
            "seats": selected_seats,
            "seat_count": Decimal(seat_count),
            "ticket_price": Decimal(ticket_price),
            "total_amount": Decimal(total_amount),
            "status": "CONFIRMED",
            "sns_status": "PENDING",
            "sns_message_id": "",
            "created_at": created_at,
        }

        try:
            db_book_seats(movie_id, selected_seats, booking_item)
            logger.info(
                "Booking confirmed booking_id=%s movie_id=%s seats=%s mode=%s",
                booking_id,
                movie_id,
                ",".join(selected_seats),
                "local" if is_local_mode() else "aws",
            )
        except SeatConflictError:
            logger.warning(
                "Seat conflict on booking attempt movie_id=%s seats=%s",
                movie_id,
                ",".join(selected_seats),
            )
            flash(
                "Sorry, one or more selected seats were just booked by another user. "
                "The seat map has been refreshed—please choose available seats.",
                "warning",
            )
            return redirect(url_for("book_movie", movie_id=movie_id))
        except (ClientError, BotoCoreError, NoCredentialsError) as exc:
            logger.error("AWS error during booking transaction: %s", exc)
            flash(describe_aws_error(exc), "danger")
            return redirect(url_for("book_movie", movie_id=movie_id))

        # Publish non-PII notification to Amazon SNS
        sns_status, sns_message_id, sns_error = publish_booking_sns(
            booking_id=booking_id,
            attendee_label=mask_display_name(user_name),
            movie=movie,
            seats=selected_seats,
            total_amount=total_amount,
            event_type="CONFIRMED",
        )

        # Record SNS acceptance metadata on the booking record (best effort)
        try:
            db_update_booking_sns(booking_id, sns_status, sns_message_id)
        except (ClientError, BotoCoreError, NoCredentialsError) as exc:
            logger.warning("Could not update sns_status on booking_id=%s: %s", booking_id, exc)

        if is_local_mode():
            flash("Booking confirmed and saved locally!", "success")
        elif sns_status == "ACCEPTED_BY_SNS":
            flash(
                "Booking confirmed and saved to DynamoDB! Notification accepted by Amazon SNS.",
                "success",
            )
        else:
            flash(
                f"Booking confirmed and saved to DynamoDB, but SNS alert did not send ({sns_error}).",
                "warning",
            )

        return redirect(url_for("booking_detail", booking_id=booking_id))

    return render_template(
        "book.html",
        movie=movie,
        seat_rows=SEAT_ROWS,
        seat_cols=SEAT_COLS,
        max_seats=MAX_SEATS_PER_BOOKING,
    )


@app.route("/bookings")
@login_required
def my_bookings():
    """List the authenticated user's bookings using the DynamoDB GSI with pagination."""
    cursor_param = request.args.get("cursor", "").strip()
    start_key = decode_cursor(cursor_param) if cursor_param else None

    bookings: list[dict] = []
    next_cursor = None
    db_error = None

    try:
        bookings, last_key = db_query_user_bookings(session["user_email"], 10, start_key)
        for item in bookings:
            item["total_amount_num"] = int(item.get("total_amount", 0))
            item["seat_count_num"] = int(item.get("seat_count", len(item.get("seats", []))))
        next_cursor = encode_cursor(last_key)
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        logger.error("Failed to query bookings for user_id=%s: %s", session.get("user_id"), exc)
        db_error = describe_aws_error(exc)

    return render_template(
        "bookings.html",
        bookings=bookings,
        next_cursor=next_cursor,
        has_prev=bool(start_key),
        db_error=db_error,
    )


@app.route("/booking/<booking_id>")
@login_required
def booking_detail(booking_id: str):
    """Display ticket pass and SNS status for a specific booking owned by the user."""
    try:
        booking = db_get_booking(booking_id)
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        logger.error("Failed to read booking_id=%s: %s", booking_id, exc)
        flash(describe_aws_error(exc), "danger")
        return redirect(url_for("my_bookings"))

    if not booking:
        abort(404, description="Booking reference not found.")

    if booking.get("user_email") != session.get("user_email"):
        logger.warning(
            "Unauthorized booking access attempt booking_id=%s by user_id=%s",
            booking_id,
            session.get("user_id"),
        )
        abort(403, description="You do not have permission to view this booking.")

    booking["total_amount_num"] = int(booking.get("total_amount", 0))
    booking["ticket_price_num"] = int(booking.get("ticket_price", 0))
    return render_template("booking_confirmation.html", booking=booking)


@app.route("/booking/<booking_id>/cancel", methods=["POST"])
@login_required
def cancel_booking(booking_id: str):
    """Atomically cancel a confirmed booking and release its seats in DynamoDB."""
    user_email = session["user_email"]

    try:
        booking = db_get_booking(booking_id)
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        logger.error("Cancel lookup failed booking_id=%s: %s", booking_id, exc)
        flash(describe_aws_error(exc), "danger")
        return redirect(url_for("my_bookings"))

    if not booking:
        abort(404, description="Booking reference not found.")

    if booking.get("user_email") != user_email:
        abort(403, description="You do not have permission to cancel this booking.")

    if booking.get("status") != "CONFIRMED":
        flash("This booking has already been cancelled.", "info")
        return redirect(url_for("booking_detail", booking_id=booking_id))

    seats = [s.strip().upper() for s in booking.get("seats", []) if s.strip()]
    movie_id = booking.get("movie_id", "")
    cancelled_at = utc_now_iso()

    try:
        db_cancel_booking(booking_id, user_email, movie_id, seats, cancelled_at)
        logger.info("Booking cancelled booking_id=%s movie_id=%s", booking_id, movie_id)
    except BookingConflictError:
        flash("Booking could not be cancelled (it may already be cancelled).", "warning")
        return redirect(url_for("booking_detail", booking_id=booking_id))
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        logger.error("AWS error during cancel booking_id=%s: %s", booking_id, exc)
        flash(describe_aws_error(exc), "danger")
        return redirect(url_for("booking_detail", booking_id=booking_id))

    publish_booking_sns(
        booking_id=booking_id,
        attendee_label=mask_display_name(session.get("user_name", "")),
        movie={
            "title": booking.get("movie_title", ""),
            "theater": booking.get("theater", ""),
            "city": booking.get("city", ""),
            "show_date": booking.get("show_date", ""),
            "show_time": booking.get("show_time", ""),
        },
        seats=seats,
        total_amount=int(booking.get("total_amount", 0)),
        event_type="CANCELLED",
    )

    flash("Booking cancelled and seats released back to inventory.", "success")
    return redirect(url_for("booking_detail", booking_id=booking_id))


@app.route("/health")
def health():
    """Lightweight health-check endpoint for EC2/Nginx verification."""
    return jsonify(
        {
            "status": "ok",
            "service": "movie-magic",
            "region": AWS_REGION,
            "sns_configured": bool(SNS_TOPIC_ARN),
            "storage_mode": "local" if is_local_mode() else "aws",
        }
    )


# ---------------------------------------------------------------------------
# Error Handlers
# ---------------------------------------------------------------------------
@app.errorhandler(403)
def forbidden_error(error):
    return render_template("error.html", code=403, title="Access Denied", message=error.description), 403


@app.errorhandler(404)
def not_found_error(error):
    return render_template("error.html", code=404, title="Page Not Found", message=error.description), 404


@app.errorhandler(500)
def internal_error(_error):
    return (
        render_template(
            "error.html",
            code=500,
            title="Server Error",
            message="An unexpected error occurred. Check server logs for details.",
        ),
        500,
    )


# ---------------------------------------------------------------------------
# Flask CLI Command: Seed Synthetic Sample Movie Shows
# ---------------------------------------------------------------------------
SYNTHETIC_MOVIES = [
    {
        "movie_id": "MOV-001",
        "title": "Orbital Horizon",
        "genre": "Sci-Fi",
        "city": "Hyderabad",
        "theater": "Aurora Cineplex, HITEC City",
        "show_date": "2026-12-20",
        "show_time": "18:30",
        "language": "English",
        "duration_mins": Decimal("142"),
        "ticket_price": Decimal("280"),
        "rating": "U/A",
        "synopsis": "A deep-space rescue crew races a solar storm to recover a stranded lunar relay.",
        "total_seats": Decimal("40"),
        "available_seats": Decimal("40"),
        "booked_seats": {},
    },
    {
        "movie_id": "MOV-002",
        "title": "Monsoon Express",
        "genre": "Thriller",
        "city": "Hyderabad",
        "theater": "SilverScreen IMAX, Banjara Hills",
        "show_date": "2026-12-20",
        "show_time": "21:15",
        "language": "Hindi",
        "duration_mins": Decimal("128"),
        "ticket_price": Decimal("250"),
        "rating": "U/A",
        "synopsis": "An overnight coastal train hides a courier carrying encrypted ledger keys.",
        "total_seats": Decimal("40"),
        "available_seats": Decimal("40"),
        "booked_seats": {},
    },
    {
        "movie_id": "MOV-003",
        "title": "Code Name: Meridian",
        "genre": "Action",
        "city": "Bengaluru",
        "theater": "Starlight Multiplex, Indiranagar",
        "show_date": "2026-12-20",
        "show_time": "19:00",
        "language": "English",
        "duration_mins": Decimal("135"),
        "ticket_price": Decimal("320"),
        "rating": "U/A",
        "synopsis": "Two cybersecurity analysts uncover a rogue satellite takeover across three time zones.",
        "total_seats": Decimal("40"),
        "available_seats": Decimal("40"),
        "booked_seats": {},
    },
    {
        "movie_id": "MOV-004",
        "title": "Café Cloud Nine",
        "genre": "Comedy",
        "city": "Bengaluru",
        "theater": "Velvet Dome Screens, Koramangala",
        "show_date": "2026-12-21",
        "show_time": "16:45",
        "language": "Kannada",
        "duration_mins": Decimal("118"),
        "ticket_price": Decimal("210"),
        "rating": "U",
        "synopsis": "Three startup founders accidentally turn their failing coffee shop into a viral film set.",
        "total_seats": Decimal("40"),
        "available_seats": Decimal("40"),
        "booked_seats": {},
    },
    {
        "movie_id": "MOV-005",
        "title": "The Brass Violin",
        "genre": "Drama",
        "city": "Mumbai",
        "theater": "Regal Heritage Hall, Colaba",
        "show_date": "2026-12-20",
        "show_time": "20:00",
        "language": "Hindi",
        "duration_mins": Decimal("131"),
        "ticket_price": Decimal("300"),
        "rating": "U",
        "synopsis": "A retired orchestra restorer mentors a young street musician before a national gala.",
        "total_seats": Decimal("40"),
        "available_seats": Decimal("40"),
        "booked_seats": {},
    },
    {
        "movie_id": "MOV-006",
        "title": "Pixel Paws",
        "genre": "Animation",
        "city": "Mumbai",
        "theater": "Harbor View Cinemas, Bandra",
        "show_date": "2026-12-21",
        "show_time": "11:30",
        "language": "English",
        "duration_mins": Decimal("98"),
        "ticket_price": Decimal("220"),
        "rating": "U",
        "synopsis": "A curious shelter dog leaps inside an arcade cabinet to rescue lost game sprites.",
        "total_seats": Decimal("40"),
        "available_seats": Decimal("40"),
        "booked_seats": {},
    },
    {
        "movie_id": "MOV-007",
        "title": "Winter at Pangong",
        "genre": "Drama",
        "city": "New Delhi",
        "theater": "Capital Grand Multiplex, Connaught Place",
        "show_date": "2026-12-21",
        "show_time": "18:00",
        "language": "Hindi",
        "duration_mins": Decimal("140"),
        "ticket_price": Decimal("270"),
        "rating": "U/A",
        "synopsis": "A meteorologist and a local archivist document fading winter folk songs in Ladakh.",
        "total_seats": Decimal("40"),
        "available_seats": Decimal("40"),
        "booked_seats": {},
    },
    {
        "movie_id": "MOV-008",
        "title": "Neon Velocity",
        "genre": "Action",
        "city": "New Delhi",
        "theater": "MetroDome Laser 4K, Saket",
        "show_date": "2026-12-22",
        "show_time": "21:00",
        "language": "English",
        "duration_mins": Decimal("124"),
        "ticket_price": Decimal("310"),
        "rating": "U/A",
        "synopsis": "An electric motorsport engineer enters a midnight endurance race to save her team.",
        "total_seats": Decimal("40"),
        "available_seats": Decimal("40"),
        "booked_seats": {},
    },
]


@app.cli.command("seed-movies")
@click.option(
    "--reset",
    is_flag=True,
    default=False,
    help="Overwrite existing sample movies and reset their seat maps.",
)
def seed_movies_command(reset: bool):
    """Seed synthetic movie showtimes into DynamoDB or the local JSON store."""
    inserted = 0
    skipped = 0

    if is_local_mode():
        with _local_store_lock:
            data = _load_local_store_unlocked()
            for movie in SYNTHETIC_MOVIES:
                mid = movie["movie_id"]
                if reset or mid not in data["movies"]:
                    data["movies"][mid] = _to_json_compatible(copy.deepcopy(movie))
                    inserted += 1
                else:
                    skipped += 1
            _save_local_store_unlocked(data)
        click.echo(
            f"Seed complete for local store '{LOCAL_STORE_PATH}': "
            f"{inserted} inserted/updated, {skipped} already existed."
        )
        return

    movies_table = get_dynamodb_resource().Table(MOVIES_TABLE_NAME)

    for movie in SYNTHETIC_MOVIES:
        try:
            if reset:
                movies_table.put_item(Item=movie)
                inserted += 1
            else:
                movies_table.put_item(
                    Item=movie,
                    ConditionExpression="attribute_not_exists(movie_id)",
                )
                inserted += 1
        except ClientError as exc:
            code = exc.response.get("Error", {}).get("Code")
            if code == "ConditionalCheckFailedException":
                skipped += 1
                continue
            click.echo(f"Error seeding {movie['movie_id']}: {describe_aws_error(exc)}", err=True)
            raise SystemExit(1)
        except (BotoCoreError, NoCredentialsError) as exc:
            click.echo(f"AWS error: {describe_aws_error(exc)}", err=True)
            raise SystemExit(1)

    click.echo(
        f"Seed complete for table '{MOVIES_TABLE_NAME}': "
        f"{inserted} inserted/updated, {skipped} already existed."
    )


if __name__ == "__main__":
    port = int(os.environ.get("APP_PORT", "5000"))
    debug_mode = os.environ.get("FLASK_DEBUG", "false").strip().lower() == "true"
    app.run(host="127.0.0.1", port=port, debug=debug_mode)
