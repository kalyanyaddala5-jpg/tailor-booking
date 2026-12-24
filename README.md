# TailorBooking: Cloud-Based Tailoring Appointment, Order Management, and Delivery Scheduling System

## 1. Project Overview

**TailorBooking** is a full-stack cloud-based web application built with **Python (Flask)**, **Boto3**, **HTML5/CSS3/JavaScript**, and **AWS Services** (**Amazon EC2**, **Amazon DynamoDB**, **AWS IAM**, and **Amazon SNS**). It centralizes tailoring appointment scheduling, live conflict detection, reusable body measurement profiles, garment order tracking, delivery scheduling, customer feedback/issue resolution, and automated notifications.

The application supports two strictly separated runtime modes:
- **AWS Mode** (`APP_MODE=aws`): Persists data to **Amazon DynamoDB** and sends live notifications via **Amazon SNS**, authenticated exclusively via Boto3's default credential chain (EC2 **IAM Instance Profile**). Zero hardcoded credentials.
- **Local Demo Mode** (`APP_MODE=local`, or automatic fallback when AWS is unreachable): Persists data in `instance/demo_data.json` with atomic, thread-safe writes and simulates SNS notifications with full audit logging.

---

## 2. Problem Statement

Local tailoring businesses often manage customer appointments, measurements, order progress, and delivery schedules manually, resulting in communication gaps, scheduling conflicts, delayed updates, and difficulty tracking customer orders. Customers may not receive timely booking confirmations or clear information about their order status, while tailors and administrators lack a centralized platform to coordinate appointments, manage service requests, and resolve customer issues efficiently. TailorBooking addresses these challenges through a unified Flask and AWS platform.

---

## 3. Key Features

### Customer Portal (`/customer`)
- Browse and search tailoring services by category (`Bespoke`, `Formalwear`, `Ethnic & Bridal`, `Alterations`, `Express`).
- Book measurement, fitting, design consultation, alteration drop-off, or pickup appointments with **live slot conflict detection**.
- Optionally submit initial body measurements during booking.
- Track orders across an 8-stage progress stepper (`Order Placed` → `Measured` → `Cutting` → `Stitching` → `Trial Ready` → `Finishing` → `Ready for Delivery` → `Delivered`).
- Maintain reusable **Body Measurement Profiles** (create, edit, delete).
- Reschedule or cancel upcoming appointments.
- View and confirm delivery slots (`Store Pickup` or `Home Delivery`).
- Submit reviews, alteration requests, delivery delays, or complaints and view atelier responses.
- Inspect automated confirmation & status notification history.

### Master Tailor Workspace (`/tailor`)
- View assigned appointments and mark sessions completed.
- Convert appointments directly into active tailoring orders (auto-scheduling an initial delivery record).
- Record and update order-specific body measurements.
- Advance order stages with progress notes and estimated delivery date updates (automatically notifying customers via SNS).
- View delivery handoffs linked to assigned orders.

### Admin Command Center (`/admin`)
- Analytics KPI dashboard & order stage distribution chart.
- Manage all appointments, assign tailors (with double-booking prevention), confirm pending requests, or convert appointments to orders.
- Create direct orders, reassign tailors, update stages and payment status.
- Schedule and update deliveries (`Scheduled`, `Ready for Pickup`, `Dispatched`, `Delivered`, `Rescheduled`).
- Full CRUD for the **Tailoring Service Catalog** and **Master Tailor Roster**.
- Resolve customer feedback, issues, and alteration requests with automated notification replies.
- Inspect the **AWS/SNS Notification Audit Log** and send test alerts.

### Public Order & Appointment Tracking (`/track`)
- Lookup sanitized live status using an Order ID (`ORD-...`) or Appointment ID (`APT-...`).

---

## 4. Technology Stack

| Layer | Technology |
| --- | --- |
| Backend | Python 3.10+, Flask 3.x, Werkzeug |
| AWS SDK | Boto3, Botocore |
| Frontend | HTML5, CSS3, Vanilla JavaScript (Fetch API) |
| Database (AWS Mode) | Amazon DynamoDB (8 tables) |
| Database (Local Mode) | Persistent JSON (`instance/demo_data.json`) |
| Cloud Hosting | Amazon EC2 + Gunicorn |
| Access Management | AWS IAM Roles & EC2 Instance Profiles |
| Notifications | Amazon SNS (simulated locally in demo mode) |

---

## 5. Project Folder Structure

```text
AWS PROJECT/
├── app.py                     # Complete single-file Flask backend + DynamoDB/SNS + Local JSON store
├── requirements.txt           # Python dependencies (Flask, boto3, botocore, Werkzeug, gunicorn)
├── iam-policy.json            # Least-privilege IAM policy for EC2 instance profile
├── .gitignore                 # Ignores .venv, secrets, logs, __pycache__
├── README.md                  # Architecture, DynamoDB schema, IAM, SNS & EC2 deployment guide
├── templates/
│   ├── base.html              # Shared layout, navbar, mode indicator, footer
│   ├── index.html             # Atelier landing page
│   ├── services.html          # Filterable service catalog
│   ├── book.html              # Appointment booking with live conflict detection
│   ├── track.html             # Public Order/Appointment tracker
│   ├── auth.html              # Sign in & customer registration
│   ├── customer_dashboard.html
│   ├── tailor_dashboard.html
│   └── admin_dashboard.html
├── static/
│   ├── css/style.css          # Responsive bespoke atelier design system
│   ├── js/script.js           # Shared Fetch API client, toasts, modals, stepper renderer
│   └── images/                # Generated tailoring photography
└── instance/
    └── demo_data.json         # Persistent local demo store (auto-seeded on first run)
```

---

## 6. Application Architecture

```text
Customer / Tailor / Admin Browser
            │
            ▼ HTTPS / HTTP
   Amazon EC2 Instance (Ubuntu / Amazon Linux 2023)
   ├── Gunicorn WSGI Server ──► Flask Application (app.py)
   ├── Attached IAM Instance Profile (TailorBookingEC2Role)
   │        │
   │        ├──► Amazon DynamoDB (8 Tables, Pay-Per-Request)
   │        └──► Amazon SNS Topic (TailorBooking-Notifications)
```

**Security Principles**
- No AWS access keys or secret keys are hardcoded or requested anywhere.
- No AWS credentials appear in HTML, CSS, or JavaScript.
- Boto3 relies exclusively on the default credential provider chain (EC2 IAM instance profile in production).
- Environment variables store only non-secret configuration (`AWS_REGION`, table names, `SNS_TOPIC_ARN`, `APP_MODE`).

---

## 7. DynamoDB Table Design

Create these 8 tables in your chosen AWS region (`us-east-1` default) with **On-Demand (`PAY_PER_REQUEST`)** billing:

| Env Var | Table Name | Partition Key (PK) | Sort Key (SK) | Purpose |
| --- | --- | --- | --- | --- |
| `DDB_USERS_TABLE` | `TailorBooking_Users` | `user_id` (S) | — | Customers, tailors, and admins |
| `DDB_SERVICES_TABLE` | `TailorBooking_Services` | `service_id` (S) | — | Tailoring catalog, pricing & turnaround days |
| `DDB_MEASUREMENTS_TABLE` | `TailorBooking_Measurements` | `customer_id` (S) | `profile_id` (S) | Reusable customer measurement profiles |
| `DDB_APPOINTMENTS_TABLE` | `TailorBooking_Appointments` | `appointment_id` (S) | — | Fitting bookings, slots & tailor assignments |
| `DDB_ORDERS_TABLE` | `TailorBooking_Orders` | `order_id` (S) | — | Orders, measurements snapshot & stage history |
| `DDB_DELIVERIES_TABLE` | `TailorBooking_Deliveries` | `delivery_id` (S) | — | Pickup/delivery schedule & confirmation status |
| `DDB_FEEDBACK_TABLE` | `TailorBooking_Feedback` | `feedback_id` (S) | — | Reviews, issues, alteration requests & replies |
| `DDB_NOTIFICATIONS_TABLE` | `TailorBooking_Notifications` | `notification_id` (S) | — | SNS notification audit log |

### AWS CLI Commands to Create All Tables

```bash
export AWS_REGION=us-east-1

aws dynamodb create-table --region $AWS_REGION --table-name TailorBooking_Users \
  --attribute-definitions AttributeName=user_id,AttributeType=S \
  --key-schema AttributeName=user_id,KeyType=HASH --billing-mode PAY_PER_REQUEST

aws dynamodb create-table --region $AWS_REGION --table-name TailorBooking_Services \
  --attribute-definitions AttributeName=service_id,AttributeType=S \
  --key-schema AttributeName=service_id,KeyType=HASH --billing-mode PAY_PER_REQUEST

aws dynamodb create-table --region $AWS_REGION --table-name TailorBooking_Measurements \
  --attribute-definitions AttributeName=customer_id,AttributeType=S AttributeName=profile_id,AttributeType=S \
  --key-schema AttributeName=customer_id,KeyType=HASH AttributeName=profile_id,KeyType=RANGE --billing-mode PAY_PER_REQUEST

aws dynamodb create-table --region $AWS_REGION --table-name TailorBooking_Appointments \
  --attribute-definitions AttributeName=appointment_id,AttributeType=S \
  --key-schema AttributeName=appointment_id,KeyType=HASH --billing-mode PAY_PER_REQUEST

aws dynamodb create-table --region $AWS_REGION --table-name TailorBooking_Orders \
  --attribute-definitions AttributeName=order_id,AttributeType=S \
  --key-schema AttributeName=order_id,KeyType=HASH --billing-mode PAY_PER_REQUEST

aws dynamodb create-table --region $AWS_REGION --table-name TailorBooking_Deliveries \
  --attribute-definitions AttributeName=delivery_id,AttributeType=S \
  --key-schema AttributeName=delivery_id,KeyType=HASH --billing-mode PAY_PER_REQUEST

aws dynamodb create-table --region $AWS_REGION --table-name TailorBooking_Feedback \
  --attribute-definitions AttributeName=feedback_id,AttributeType=S \
  --key-schema AttributeName=feedback_id,KeyType=HASH --billing-mode PAY_PER_REQUEST

aws dynamodb create-table --region $AWS_REGION --table-name TailorBooking_Notifications \
  --attribute-definitions AttributeName=notification_id,AttributeType=S \
  --key-schema AttributeName=notification_id,KeyType=HASH --billing-mode PAY_PER_REQUEST
```

---

## 8. IAM Role and Least-Privilege Policy

1. Replace `<AWS_REGION>` and `<AWS_ACCOUNT_ID>` inside [`iam-policy.json`](iam-policy.json).
2. Create an IAM Policy named `TailorBookingAppPolicy` using that JSON document.
3. Create an IAM Role named `TailorBookingEC2Role` with trusted entity **AWS Service → EC2**.
4. Attach `TailorBookingAppPolicy` to `TailorBookingEC2Role`.
5. Attach `TailorBookingEC2Role` as the **Instance Profile** on your EC2 instance.

---

## 9. Amazon SNS Topic Configuration

```bash
# 1. Create standard SNS topic
aws sns create-topic --region $AWS_REGION --name TailorBooking-Notifications

# 2. Subscribe an email endpoint (confirm subscription from inbox)
aws sns subscribe --region $AWS_REGION \
  --topic-arn arn:aws:sns:$AWS_REGION:<AWS_ACCOUNT_ID>:TailorBooking-Notifications \
  --protocol email \
  --notification-endpoint your-email@example.com
```

### SNS Events Triggered by TailorBooking
- `CUSTOMER_REGISTERED` — Welcome message on signup.
- `APPOINTMENT_BOOKED` — Instant booking confirmation with date, slot, and ID.
- `TAILOR_ASSIGNED` — When an admin assigns a master tailor.
- `APPOINTMENT_CONFIRMED` / `APPOINTMENT_RESCHEDULED` / `APPOINTMENT_CANCELLED`
- `ORDER_CREATED` — Order creation with estimated delivery date.
- `ORDER_STAGE_UPDATED` — Milestone alerts (`Measured`, `Trial Ready`, `Ready for Delivery`, `Delivered`, etc.).
- `DELIVERY_SCHEDULED` / `DELIVERY_DISPATCHED` / `DELIVERY_DELIVERED`
- `FEEDBACK_RESOLVED` — Notification when an admin replies/resolves an issue.
- `SYSTEM_TEST_NOTIFICATION` — Manual connectivity check from the Admin portal.

---

## 10. Local Installation Instructions

```powershell
# Create virtual environment
python -m venv .venv

# Activate virtual environment (Windows PowerShell)
.\.venv\Scripts\Activate.ps1

# Install dependencies
pip install -r requirements.txt
```

---

## 11. Running the Application Locally

```powershell
python app.py
```

Open `http://127.0.0.1:5000` in your browser.

### Local Demo Accounts (Local Demo Mode Only)
| Role | Email | Password |
| --- | --- | --- |
| Admin | `admin@tailorbooking.local` | `Admin@123` |
| Master Tailor | `aarav@tailorbooking.local` | `Tailor@123` |
| Master Tailor | `meera@tailorbooking.local` | `Tailor@123` |
| Master Tailor | `rohan@tailorbooking.local` | `Tailor@123` |
| Customer | `ananya@tailorbooking.local` | `Customer@123` |
| Customer | `vikram@tailorbooking.local` | `Customer@123` |

*(Quick-fill buttons are shown on `/auth` when running in Local Demo Mode.)*

---

## 12. AWS EC2 Deployment Steps

1. **Launch EC2 Instance:** Amazon Linux 2023 or Ubuntu 22.04 (`t3.micro` / `t2.micro`).
2. **Security Group Inbound Rules:**
   - SSH (`22`) from your IP only.
   - HTTP (`80`) or Custom TCP (`5000`) from `0.0.0.0/0`.
3. **Attach IAM Role:** Attach `TailorBookingEC2Role` to the instance.
4. **Install dependencies on EC2:**
   ```bash
   sudo apt update && sudo apt install -y python3-venv python3-pip git
   git clone <your-repo-url> tailorbooking && cd tailorbooking
   python3 -m venv .venv
   source .venv/bin/activate
   pip install -r requirements.txt
   ```
5. **Configure Environment Variables (non-secret):**
   ```bash
   export APP_MODE=aws
   export AWS_REGION=us-east-1
   export SNS_TOPIC_ARN=arn:aws:sns:us-east-1:<AWS_ACCOUNT_ID>:TailorBooking-Notifications
   export FLASK_SECRET_KEY=$(python3 -c "import secrets; print(secrets.token_hex(32))")
   ```
6. **Run with Gunicorn:**
   ```bash
   gunicorn -w 2 -b 0.0.0.0:5000 app:app
   ```
7. *(Optional)* Configure **Nginx** as a reverse proxy on port 80 and a `systemd` service so TailorBooking restarts automatically on reboot.

> **Important Note on Initial AWS Seeding:** In AWS mode, DynamoDB starts empty until you create records via the UI/API or run an admin seed import. Before switching to `APP_MODE=aws`, create your initial admin user item in `TailorBooking_Users` or register a customer account.

---

## 13. Environment Variable Configuration

| Variable | Default | Description |
| --- | --- | --- |
| `APP_MODE` | `auto` | `local`, `aws`, or `auto` |
| `AWS_REGION` | `us-east-1` | AWS region for DynamoDB and SNS |
| `SNS_TOPIC_ARN` | `""` | ARN of the TailorBooking SNS topic |
| `DDB_USERS_TABLE` | `TailorBooking_Users` | Users table name |
| `DDB_SERVICES_TABLE` | `TailorBooking_Services` | Services table name |
| `DDB_MEASUREMENTS_TABLE` | `TailorBooking_Measurements` | Measurements table name |
| `DDB_APPOINTMENTS_TABLE` | `TailorBooking_Appointments` | Appointments table name |
| `DDB_ORDERS_TABLE` | `TailorBooking_Orders` | Orders table name |
| `DDB_DELIVERIES_TABLE` | `TailorBooking_Deliveries` | Deliveries table name |
| `DDB_FEEDBACK_TABLE` | `TailorBooking_Feedback` | Feedback table name |
| `DDB_NOTIFICATIONS_TABLE` | `TailorBooking_Notifications` | Notifications table name |
| `FLASK_SECRET_KEY` | persistent local file | Session signing key |
| `HOST` | `127.0.0.1` | Bind host (`0.0.0.0` on EC2) |
| `PORT` | `5000` | Server listening port |
| `SHOP_CAPACITY_PER_SLOT` | `3` | Max concurrent fittings per time slot |

---

## 14. Testing Instructions

Run automated verification against a running local server:
- Confirm `GET /api/health` returns `{"status": "ok"}`.
- Verify all pages (`/`, `/services`, `/book`, `/track`, `/auth`) return HTTP `200`.
- Verify static assets (`/static/css/style.css`, `/static/js/script.js`, `/static/images/*`) load cleanly.
- Book an appointment via `POST /api/appointments` and confirm slot conflict rejection (`409`) on duplicate tailor/slot.
- Verify simulated SNS notification logging (`SIM-SNS-...`).
- Sign in as Admin, Tailor, and Customer; verify role-based access control and full CRUD operations.
- Restart the server and confirm newly created records persist in `instance/demo_data.json`.
