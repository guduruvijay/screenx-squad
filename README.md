# Movie Magic — Smart Movie Ticket Booking System

[![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![Flask](https://img.shields.io/badge/Flask-3.0.3-000000?logo=flask&logoColor=white)](https://flask.palletsprojects.com/)
[![AWS DynamoDB](https://img.shields.io/badge/AWS-DynamoDB-4053D6?logo=amazondynamodb&logoColor=white)](https://aws.amazon.com/dynamodb/)
[![AWS SNS](https://img.shields.io/badge/AWS-SNS-FF4F8B?logo=amazonsimpleemailservice&logoColor=white)](https://aws.amazon.com/sns/)
[![Amazon EC2](https://img.shields.io/badge/AWS-EC2%20%7C%20Nginx%20%7C%20Gunicorn-FF9900?logo=amazonec2&logoColor=white)](https://aws.amazon.com/ec2/)
[![Live Demo](https://img.shields.io/badge/Live%20Demo-3.26.197.40-10B981?logo=googlechrome&logoColor=white)](http://3.26.197.40/)

**Movie Magic** is a cloud-native movie ticket booking web application built with **Python (Flask)** and **AWS SDK for Python (Boto3)**. It supports both **zero-config local development** (via an automatic local JSON fallback store) and **production deployment on Amazon EC2** behind **Nginx + Gunicorn**, backed by **Amazon DynamoDB** transactions, **Amazon SNS** booking alerts, and least-privilege **IAM Instance Profile** authentication.

## Live URL

- **Live App:** [http://3.26.197.40/](http://3.26.197.40/)
- **Health Check:** [http://3.26.197.40/health](http://3.26.197.40/health)
- **AWS Region:** `ap-southeast-2` (Amazon EC2 + DynamoDB + SNS + IAM Role)

---

## Architecture Overview

```mermaid
flowchart LR
    U["User Browser"] -->|HTTP :80| N["Nginx Reverse Proxy"]
    N -->|Proxy :8000| G["Gunicorn + Flask (app.py) on EC2"]
    G -.->|Assumes Role| IAM["IAM Instance Profile (MovieMagicEC2Role)"]
    G -->|GetItem / PutItem / Scan / Query / TransactWriteItems| DDB["Amazon DynamoDB (Users, Movies, Bookings)"]
    G -->|Publish non-PII alert| SNS["Amazon SNS Topic (MovieMagicBookingNotifications)"]
    SNS -->|Confirmed Subscribers Only| E["Subscriber Email Inbox"]
    G -->|stdout / stderr| CW["systemd journald / CloudWatch"]
```

---

## Key Features

- **User Authentication (`/register`, `/login`, `/logout`)**
  - Password hashing with Werkzeug (`generate_password_hash` / `check_password_hash`).
  - Duplicate-account prevention using DynamoDB conditional writes (`attribute_not_exists(email)`).
  - HTTPOnly + `SameSite=Lax` session cookies and per-session HMAC-verified CSRF protection on all `POST` endpoints.
- **Show Discovery & Filtering (`/`)**
  - Paginated scan of `MovieMagicMovies` with live filtering by **City**, **Genre**, **Show Date**, and **Keyword** (title, theater, language, genre).
- **Interactive Seat Selection & Atomic Booking (`/movies/<movie_id>/book`)**
  - `5 x 8` interactive seat map (`A1`–`E8`, max 6 seats per booking).
  - Uses DynamoDB `TransactWriteItems` with `ConditionExpression` checks on every selected seat to guarantee zero double-booking under concurrent traffic.
- **Ticket Pass, Ownership Checks & SNS Alerts (`/booking/<booking_id>`)**
  - Displays booking reference, theater, showtime, seats, total price, and SNS acceptance status (`MessageId`).
  - Strict server-side ownership validation (`403 Forbidden` if another user requests the booking).
  - Privacy-preserving SNS fan-out: publishes only booking reference, masked attendee label (first name + last initial), show details, seats, and total amount—never passwords or email addresses.
- **Booking History & Atomic Cancellation (`/bookings`, `/booking/<booking_id>/cancel`)**
  - Queries the `user_email-index` Global Secondary Index sorted newest-first with base64 cursor pagination.
  - Atomically marks the booking `CANCELLED` and releases seats back to the movie's `available_seats` and `booked_seats` map.
- **Automatic Local Fallback Mode**
  - When `USE_LOCAL_STORE=auto` (default) and no AWS credentials are present, the app automatically persists users, shows, and bookings to `instance/local_store.json` (pre-seeded with 8 sample shows) so you can run and test locally without an AWS account.
- **Database Seeding & Health Endpoint**
  - CLI command `flask --app app seed-movies` (`--reset` to overwrite) idempotently populates 8 sample shows across Hyderabad, Bengaluru, Mumbai, and New Delhi.
  - `GET /health` returns JSON service readiness, configured region, SNS status, and active storage mode (`local` or `aws`).

---

## Routes Reference

| Method | Path | Auth Required | Description |
|---|---|---|---|
| `GET` | `/` | No | Browse and filter movie shows |
| `GET`, `POST` | `/register` | No | Register a new user account |
| `GET`, `POST` | `/login` | No | Authenticate an existing user |
| `POST` | `/logout` | Yes | Clear session (CSRF-protected) |
| `GET`, `POST` | `/movies/<movie_id>/book` | Yes | Interactive seat map and atomic booking |
| `GET` | `/bookings` | Yes | Paginated list of the current user's bookings |
| `GET` | `/booking/<booking_id>` | Yes | Ticket confirmation pass and SNS status |
| `POST` | `/booking/<booking_id>/cancel` | Yes | Atomically cancel booking and release seats |
| `GET` | `/health` | No | JSON readiness & storage mode check |

---

## Project Structure

```text
MovieMagic/
├── templates/
│   ├── base.html
│   ├── index.html
│   ├── register.html
│   ├── login.html
│   ├── book.html
│   ├── bookings.html
│   ├── booking_confirmation.html
│   └── error.html
├── app.py                   # Flask app, DynamoDB/SNS integration, local fallback, CLI seeder
├── requirements.txt         # Python dependencies
├── .env.example             # Sample environment configuration
├── .gitignore
├── iam-policy.json          # Least-privilege IAM policy for EC2 instance profile
├── moviemagic.service       # systemd unit file for Gunicorn (127.0.0.1:8000)
├── nginx-moviemagic.conf    # Nginx reverse proxy config (port 80 -> 8000)
└── README.md
```

---

## Local Development Quick Start

### 1. Clone and Install Dependencies

```bash
git clone https://github.com/guduruvijay/screenx-squad.git
cd screenx-squad
python -m venv .venv
```

Activate the virtual environment and install dependencies:

- **Windows (PowerShell):**
  ```powershell
  .\.venv\Scripts\Activate.ps1
  pip install -r requirements.txt
  ```
- **macOS / Linux:**
  ```bash
  source .venv/bin/activate
  pip install -r requirements.txt
  ```

### 2. Configure Environment (Optional for Local Mode)

```bash
cp .env.example .env
```

- **Without AWS credentials:** Leave `USE_LOCAL_STORE=auto` (default). The app runs immediately using `instance/local_store.json` with 8 sample shows pre-loaded.
- **With AWS credentials:** Provide credentials via `~/.aws/credentials`, environment variables, or an IAM Role, and set `SNS_TOPIC_ARN` and `FLASK_SECRET_KEY` in `.env`.

### 3. Run the Application

```bash
python app.py
```

Open `http://127.0.0.1:5000` in your browser and verify `http://127.0.0.1:5000/health`.

---

## Environment Variables

| Variable | Default | Description |
|---|---|---|
| `AWS_REGION` | `us-east-1` | AWS Region for DynamoDB and SNS |
| `USERS_TABLE` | `MovieMagicUsers` | DynamoDB users table name |
| `MOVIES_TABLE` | `MovieMagicMovies` | DynamoDB movies table name |
| `BOOKINGS_TABLE` | `MovieMagicBookings` | DynamoDB bookings table name |
| `BOOKINGS_USER_GSI` | `user_email-index` | GSI name on bookings table |
| `SNS_TOPIC_ARN` | `""` | ARN of your SNS topic (`arn:aws:sns:<REGION>:<ACCOUNT_ID>:MovieMagicBookingNotifications`) |
| `FLASK_SECRET_KEY` | Ephemeral fallback | 64-char random hex secret (`python -c "import secrets; print(secrets.token_hex(32))"`) |
| `SESSION_COOKIE_SECURE` | `false` | `false` for HTTP testing, `true` behind HTTPS/TLS |
| `CURRENCY_SYMBOL` | `INR ` | Currency prefix shown in UI |
| `LOG_LEVEL` | `INFO` | Python logging level |
| `APP_PORT` | `5000` | Port used by `python app.py` |
| `FLASK_DEBUG` | `false` | Enable/disable Flask debug mode locally |
| `USE_LOCAL_STORE` | `auto` | `auto` (local JSON if no AWS creds), `true` (force local), or `false` (force AWS) |

---

## AWS Infrastructure Setup

Keep all AWS resources in the **same Region** (default: `us-east-1`).

### 1. Amazon DynamoDB Tables

1. **`MovieMagicUsers`** — Partition Key: `email` (`String`)
2. **`MovieMagicMovies`** — Partition Key: `movie_id` (`String`)
3. **`MovieMagicBookings`** — Partition Key: `booking_id` (`String`)
   - **Global Secondary Index (GSI):** `user_email-index`
   - Partition Key: `user_email` (`String`), Sort Key: `created_at` (`String`), Projection: `ALL`

### 2. Amazon SNS Topic & Email Subscription

1. Create a **Standard** SNS topic named `MovieMagicBookingNotifications`.
2. Add an **Email** subscription to the topic and enter your recipient email address.
3. Click **"Confirm subscription"** in the AWS confirmation email within 48 hours (unconfirmed subscriptions will not receive messages).

### 3. IAM Policy & EC2 Instance Profile

1. Create a custom IAM policy using [iam-policy.json](iam-policy.json), replacing `<REGION>` and `<ACCOUNT_ID>` in all resource ARNs.
2. Create an IAM Role named `MovieMagicEC2Role` with trusted entity **AWS service → EC2** and attach the policy.
3. Attach `MovieMagicEC2Role` to your EC2 instance.

---

## Production Deployment on Amazon EC2 (Amazon Linux 2023)

1. Launch an Amazon Linux 2023 EC2 instance with `MovieMagicEC2Role` attached and inbound security group rules for **SSH (22)** and **HTTP (80)**.
2. Connect via SSH and install system dependencies:
   ```bash
   sudo dnf update -y
   sudo dnf install -y git python3 python3-pip nginx
   ```
3. Clone the repository and set up the virtual environment:
   ```bash
   cd /home/ec2-user
   git clone https://github.com/guduruvijay/screenx-squad.git MovieMagic
   cd MovieMagic
   python3 -m venv .venv
   source .venv/bin/activate
   pip install --upgrade pip
   pip install -r requirements.txt
   ```
4. Create `/etc/moviemagic.env` from `.env.example`, set `SNS_TOPIC_ARN` and `FLASK_SECRET_KEY`, and lock down permissions:
   ```bash
   sudo cp .env.example /etc/moviemagic.env
   sudo nano /etc/moviemagic.env
   sudo chmod 600 /etc/moviemagic.env
   sudo chown ec2-user:ec2-user /etc/moviemagic.env
   ```
5. Seed the sample movies into DynamoDB:
   ```bash
   set -a && source /etc/moviemagic.env && set +a
   flask --app app seed-movies
   ```
6. Install and start the `systemd` service and Nginx:
   ```bash
   sudo cp moviemagic.service /etc/systemd/system/moviemagic.service
   sudo cp nginx-moviemagic.conf /etc/nginx/conf.d/moviemagic.conf
   sudo systemctl daemon-reload
   sudo systemctl enable --now moviemagic
   sudo systemctl enable --now nginx
   ```
7. Verify the deployment:
   ```bash
   curl -s http://127.0.0.1/health
   ```

---

## Troubleshooting

- **`502 Bad Gateway` from Nginx**: Run `sudo systemctl status moviemagic` and `sudo journalctl -u moviemagic -n 50 --no-pager`. Confirm `/etc/moviemagic.env` exists and Gunicorn is bound to `127.0.0.1:8000`.
- **`AccessDeniedException`**: Verify `MovieMagicEC2Role` is attached to the EC2 instance and `<REGION>` / `<ACCOUNT_ID>` placeholders in `iam-policy.json` were replaced.
- **`ResourceNotFoundException`**: Confirm all three DynamoDB tables and the `user_email-index` GSI exist in the exact `AWS_REGION` configured in `/etc/moviemagic.env`.
- **SNS Email Not Arriving**: Verify the subscription status is `Confirmed` (not `PendingConfirmation`) in the AWS SNS Console, check Spam/Junk, and verify `SNS_TOPIC_ARN`.
