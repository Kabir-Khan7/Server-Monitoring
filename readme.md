# 🚀 Server Monitoring Agent & Simplified Dashboard

This repository contains a robust, multi-threaded **Python Server Monitoring Agent** and a corresponding **Simplified Streamlit Dashboard** for real-time visualization.

The system is designed for **domain-only (HTTP/HTTPS) checks** and provides debounced alerting, statistical analysis, and SLO (Service Level Objective) burn rate tracking. The dashboard offers a non-technical, high-level view of server health, focusing only on the essential "Alive or Not" status, ideal for presentations.

---

## ⚙️ Key Features

* **Multi-Threaded Monitoring:** Concurrent checks for high-efficiency monitoring of multiple targets.
* **Persistent Data Storage:** Checks are written to daily CSV files for events and minute summaries. Failed writes are safely managed using a disk-backed queue (`spill.ndjson`).
* **Debounced Alerting:** Uses a configurable consecutive failure threshold (default: 3) to prevent alert spam from transient network issues.
* **SLO Burn Rate Tracking:** Monitors the consumption of the configured error budget to proactively alert on potential SLO breaches.
* **Simplified Dashboard (`presentation_dashboard.py`):**
    * **Real-Time Status** (last 5 seconds).
    * **Last Minute Health Summary** (Uptime-based status).
    * Server filtering for focused analysis.

---

## 🛠️ Setup and Installation

### 1. Prerequisites

You must have **Python 3.9+** installed.

### 2. Install Dependencies

You will need the following Python packages. You can create a `requirements.txt` file and run `pip install -r requirements.txt`.

## Configuration
# --- General Agent Settings ---
CHECK_INTERVAL=1                      # Frequency of checks (seconds)
CONSECUTIVE_FAILS_THRESHOLD=3         # Fails before a DOWN alert is triggered

# --- Email Alerting (Optional) ---
EMAIL_ENABLED=True                    # Set to True or False
SMTP_HOST=smtp.gmail.com
SMTP_PORT=587
SMTP_USERNAME=your_sender_email@gmail.com
SMTP_PASSWORD=your_app_password       # Use an App Password if using Gmail/O365
TO_EMAILS=alert_recipient_1@example.com,alert_recipient_2@example.com

## File Structure
/Server_Monitoring
├── monitor_agent.py          # The core monitoring logic
├── presentation_dashboard.py # The simplified Streamlit dashboard
├── .env                      # Configuration file
└── monitor_agent_data/       # (Automatically generated data directory)

## Running the system
python monitor_agent.py

## Launch the dashboard
streamlit run dashboard.py

## Dashboard Viewing Modes
Section,Time Window,Health Status Definition
⚡ Real-Time Status,Last 5 seconds,The absolute latest status reported for the server.
⏱️ Last Minute Health,Last 60 seconds,The overall health summary based on the uptime percentage over the last minute.

```bash
# Recommended contents for requirements.txt
requests
pandas
streamlit
python-dotenv

pip install requests pandas streamlit python-dotenv
