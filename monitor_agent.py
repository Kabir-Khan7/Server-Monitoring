import os
import csv
import json
import time
import queue
import threading
from datetime import datetime, timezone, timedelta
import statistics
from collections import deque
import smtplib
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart

# External libraries
import requests
import pandas as pd
from dotenv import load_dotenv

# --- CONFIGURATION (Loaded from .env or default) ---
load_dotenv() # Load environment variables from .env file

BASE_DIR = os.path.join(os.getcwd(), "monitor_agent_data")
os.makedirs(BASE_DIR, exist_ok=True)

EVENTS_DIR = os.path.join(BASE_DIR, "events")
SUMMARIES_DIR = os.path.join(BASE_DIR, "summaries")
SPILL_FILE = os.path.join(BASE_DIR, "spill.ndjson")

# Core Agent Settings
CHECK_INTERVAL: int = int(os.getenv("CHECK_INTERVAL", 1)) 
SPILL_FLUSH_INTERVAL: int = 10
SUMMARY_FLUSH_INTERVAL: int = 15 
CONSECUTIVE_FAILS_THRESHOLD: int = int(os.getenv("CONSECUTIVE_FAILS_THRESHOLD", 3)) 

# Email Settings (Securely loaded)
EMAIL_ENABLED: bool = os.getenv("EMAIL_ENABLED", 'False').lower() == 'true'
SMTP_HOST: str = os.getenv("SMTP_HOST", "smtp.gmail.com")
SMTP_PORT: int = int(os.getenv("SMTP_PORT", 587))
SMTP_USERNAME: str = os.getenv("SMTP_USERNAME") 
SMTP_PASSWORD: str = os.getenv("SMTP_PASSWORD") 
FROM_EMAIL: str = SMTP_USERNAME
TO_EMAILS: list[str] = [e.strip() for e in os.getenv("TO_EMAILS", "").split(",") if e.strip()]

# Servers to monitor (Domain/HTTP Check ONLY)
SERVERS: list[dict] = [
    {
        "server_id": "Google-Homepage",
        "domain": "https://www.google.com", 
    },
    {
        "server_id": "Python-Foundation",
        "domain": "https://www.python.org", 
    },
    {
        # A deliberately failing domain for testing DOWN state/Alerts
        "server_id": "Failing-Domain-Test",
        "domain": "https://nonexistent-server-test-12345.com",
    }
]

# Ensure directories
os.makedirs(EVENTS_DIR, exist_ok=True)
os.makedirs(SUMMARIES_DIR, exist_ok=True)

# Queues and shared state
event_q = queue.Queue(maxsize=10000)
stop_event = threading.Event()
STATE_LOCK = threading.Lock() # Lock for status tracking (last_status, failure_counters, slo_states)

# State tracking (protected by STATE_LOCK)
last_status: dict[tuple[str, str], str] = {}
failure_counters: dict[tuple[str, str], int] = {}
slo_states: dict[tuple[str, str], dict] = {} 

# Aggregator (protected by aggregator_lock)
aggregator_lock = threading.Lock()
aggregator: dict[str, dict] = {}

historical_normals: dict = {}

# Use lowercase snake_case for consistency across the agent
EVENTS_HEADER = ["ts","server_id","check_type","target","status","rtt_ms","error"]
SUMMARY_HEADER = ["minute_ts", "server_id", "check_type", "count", "up", "down", "p50_ms", "p90_ms", "mean_ms", "stddev_ms"]

# --- HELPERS ---

def now_iso() -> str:
    """Returns current UTC time in ISO format."""
    return datetime.now(timezone.utc).isoformat()

def minute_bucket_key(dt: datetime = None) -> str:
    """Returns a minute-resolution key (YYYYMMDDTHHMM)."""
    dt = dt or datetime.now()
    return dt.strftime("%Y%m%dT%H%M")

def events_csv_path(date: str = None) -> str:
    """Returns the daily events CSV path."""
    date = date or datetime.now().strftime("%Y%m%d")
    return os.path.join(EVENTS_DIR, f"events_{date}.csv")

def summary_csv_path(date: str = None) -> str:
    """Returns the daily summary CSV path."""
    date = date or datetime.now().strftime("%Y%m%d")
    return os.path.join(SUMMARIES_DIR, f"summary_minute_{date}.csv")

# --- SECURE EMAIL SENDER ---

def send_email(subject: str, body: str) -> None:
    """Sends an email alert using configured SMTP server."""
    if not EMAIL_ENABLED or not SMTP_USERNAME or not SMTP_PASSWORD:
        return
    
    try:
        server = smtplib.SMTP(SMTP_HOST, SMTP_PORT, timeout=10)
        server.starttls()
        server.login(SMTP_USERNAME, SMTP_PASSWORD)
        
        msg = MIMEMultipart()
        msg['From'] = FROM_EMAIL
        msg['To'] = ", ".join(TO_EMAILS)
        msg['Subject'] = subject
        msg.attach(MIMEText(body, 'plain'))
        
        server.sendmail(FROM_EMAIL, TO_EMAILS, msg.as_string())
        server.quit()
        print(f"[{now_iso()}] [email] Sent: {subject}")
    except Exception as e:
        print(f"[{now_iso()}] [email] Failed to send: {e}")

# --- LOW-LEVEL CHECKS (HTTP Check Only) ---

def check_domain_http(domain_url: str, timeout: int = 3) -> tuple[str, float | None, str]:
    """HTTP GET check. Returns (status, rtt_ms, error_str)"""
    try:
        t0 = time.time()
        url = domain_url if domain_url.lower().startswith(('http://', 'https://')) else f"https://{domain_url}"
        
        r = requests.get(url, timeout=timeout, allow_redirects=True)
        rtt = (time.time() - t0) * 1000.0
        
        if 200 <= r.status_code < 400:
              status = "UP"
        elif 400 <= r.status_code < 500:
              status = "DOWN (Client Error)"
        else: # 5xx 
              status = "DOWN (Server Error)"
              
        return status, round(rtt, 2), ""
    except requests.exceptions.Timeout:
        return "DOWN (Timeout)", None, "Request timed out"
    except Exception as e:
        return "DOWN (Exception)", None, str(e)

# --- PRODUCER (CHECKER) THREAD ---

def producer_worker():
    """Performs checks and puts events into the queue."""
    print(f"[{now_iso()}] [producer] started. Check interval: {CHECK_INTERVAL}s")
    try:
        while not stop_event.is_set():
            loop_start = time.time()
            for s in SERVERS:
                sid = s["server_id"]
                domain = s.get("domain")

                # DOMAIN check (HTTP)
                if domain:
                    status, rtt, err = check_domain_http(domain, timeout=2)
                    event_q.put({
                        "ts": now_iso(), "server_id": sid, "check_type": "domain",
                        "target": domain, "status": status, "rtt_ms": rtt, "error": err
                    })

            # Sleep accounting for check time
            elapsed = time.time() - loop_start
            to_sleep = max(0, CHECK_INTERVAL - elapsed)
            stop_event.wait(to_sleep)
    except Exception as e:
        print(f"[{now_iso()}] [producer] exception: {e}")
    finally:
        print(f"[{now_iso()}] [producer] exiting")


# --- DISK SPILL HELPERS ---

spill_lock = threading.Lock()

def spill_event(event: dict) -> None:
    """Append a JSON line to spill file (disk-backed queue)."""
    try:
        with spill_lock:
            with open(SPILL_FILE, "a", encoding="utf-8") as f:
                f.write(json.dumps(event, ensure_ascii=False) + "\n")
    except Exception as e:
        print(f"[{now_iso()}] [spill_event] failed: {e}")

# --- CSV WRITE HELPERS ---

def write_event_to_daily_csv(event: dict) -> None:
    """Append single event dict to today's events CSV, ensuring header presence."""
    path = events_csv_path()
    file_exists = os.path.exists(path)
    
    if not file_exists:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "w", newline="", encoding="utf-8") as f:
            csv.writer(f).writerow(EVENTS_HEADER)
            file_exists = True
            
    with open(path, "a", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        # Ensure row order matches EVENTS_HEADER
        row = [event.get(h) for h in EVENTS_HEADER]
        writer.writerow(row)
        f.flush()
        os.fsync(f.fileno())

# --- STATISTICAL HELPERS ---

def percentile(data: list[float], pct: int) -> float | None:
    """Return percentile value."""
    if not data:
        return None
    data_sorted = sorted(data)
    k = (len(data_sorted) - 1) * (pct / 100)
    if k.is_integer():
        return data_sorted[int(k)]
    f = int(k)
    c = min(f + 1, len(data_sorted) - 1)
    d0 = data_sorted[f] * (c - k)
    d1 = data_sorted[c] * (k - f)
    return d0 + d1

# --- AGGREGATION & SUMMARY ---

def add_to_aggregator(event: dict) -> None:
    """Accumulates event data for minute summaries."""
    key = minute_bucket_key()
    status = event["status"]
    
    with aggregator_lock:
        server_map = aggregator.setdefault(key, {})
        sid = event["server_id"]
        type_map = server_map.setdefault(sid, {})
        ctype = event["check_type"]
        entry = type_map.setdefault(ctype, {"count":0, "up":0, "down":0, "rtts":[]})
        
        entry["count"] += 1
        if "UP" in status:
            entry["up"] += 1
        else:
            entry["down"] += 1
            
        if rtt := event.get("rtt_ms"):
            try:
                entry["rtts"].append(float(rtt))
            except:
                pass

def write_summary_for_minute(minute_key: str) -> None:
    """Produces summary rows for a specific minute and appends to CSV."""
    date = minute_key[:8]
    path = summary_csv_path(date)
    rows = []
    
    with aggregator_lock:
        server_map = aggregator.get(minute_key, {})
        for sid, types in server_map.items():
            for ctype, stats in types.items():
                rtts = stats.get("rtts", [])
                p50 = p90 = mean = stddev = None
                
                if rtts:
                    try:
                        p50 = round(statistics.median(rtts), 2)
                        p90 = round(percentile(rtts, 90) or 0, 2)
                        mean = round(statistics.mean(rtts), 2)
                        stddev = round(statistics.pstdev(rtts), 2)
                    except Exception:
                        pass
                        
                # Ensure row order matches SUMMARY_HEADER
                rows.append([minute_key, sid, ctype, stats["count"], stats["up"], stats["down"], p50, p90, mean, stddev])
                
    # Append to file
    os.makedirs(os.path.dirname(path), exist_ok=True)
    file_exists = os.path.exists(path)
    with open(path, "a", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        if not file_exists:
            writer.writerow(SUMMARY_HEADER)
        writer.writerows(rows)
        
    print(f"[{now_iso()}] [summary] Flushed minute summary for: {minute_key}")

def flush_minute_summaries():
    """Writes all complete minute buckets, excluding the current one."""
    now_key = minute_bucket_key()
    to_flush = []
    with aggregator_lock:
        for k in list(aggregator.keys()):
            if k < now_key:
                to_flush.append(k)
                
    for k in to_flush:
        write_summary_for_minute(k)
        with aggregator_lock:
            aggregator.pop(k, None)

# --- HISTORICAL NORMALS ---

def update_historical_normals() -> None:
    """Loads past summary data to calculate rolling performance norms."""
    dfs = []
    today = datetime.now()
    # Load last 7 days summaries
    for i in range(7):
        date = today - timedelta(days=i)
        date_str = date.strftime("%Y%m%d")
        path = summary_csv_path(date_str)
        if os.path.exists(path):
            try:
                df = pd.read_csv(path)
                
                # IMPORTANT: Use 'server_id' column if it exists, otherwise use the dashboard's convention
                if 'server_id' in df.columns:
                    df.rename(columns={'server_id': 'Server ID'}, inplace=True)
                    
                dfs.append(df)
            except Exception as e:
                print(f"[{now_iso()}] [norms] Failed to read CSV {path}: {e}")
                
    if not dfs:
        return
        
    hist_df = pd.concat(dfs)
    
    # Calculate P95 RTT for the 'domain' check type
    ctype = 'domain'
    rtts = hist_df[hist_df['check_type'] == ctype]['p90_ms'].dropna()
    if len(rtts) >= 10:
        historical_normals[ctype] = {
            'p95_rtt': rtts.quantile(0.95),
            'mean_rtt': rtts.mean(),
            'std_rtt': rtts.std()
        }
    print(f"[{now_iso()}] [norms] Updated historical normals.")

# --- CONSUMER (WRITER) THREAD ---

def writer_worker():
    """Drains queue, applies debounce, writes to CSV, aggregates, and alerts."""
    print(f"[{now_iso()}] [writer] started")
    last_summary_flush = time.time()
    last_norm_update = time.time()
    
    # Perform initial norms update
    update_historical_normals()
    
    try:
        while not stop_event.is_set():
            try:
                ev = event_q.get(timeout=0.1) 
            except queue.Empty:
                ev = None

            if ev:
                key = (ev["server_id"], ev["check_type"])
                alert_msg = None
                
                # --- STATE DEBOUNCE LOGIC ---
                with STATE_LOCK:
                    prev = last_status.get(key, "UNKNOWN")
                    is_fail = "DOWN" in ev["status"]
                    
                    failure_counters[key] = failure_counters.get(key, 0) + 1 if is_fail else 0

                    effective_state = prev
                    if failure_counters.get(key,0) >= CONSECUTIVE_FAILS_THRESHOLD and prev != "DOWN":
                        effective_state = "DOWN"
                    elif not is_fail and prev != "UP":
                        effective_state = "UP"

                    # Alert on state change
                    if effective_state != prev:
                        last_status[key] = effective_state
                        if effective_state == "DOWN":
                            print(f"[{ev['ts']}] [ALERT] {ev['server_id']} {ev['check_type']} -> DOWN (Reason: {ev.get('error') or ev['status']})")
                            alert_msg = f"Server DOWN: {ev['server_id']} ({ev['check_type']}). Fails: {failure_counters.get(key, 0)}"
                        elif effective_state == "UP":
                            print(f"[{ev['ts']}] [RECOVERY] {ev['server_id']} {ev['check_type']} -> UP")
                            alert_msg = f"Server RECOVERY: {ev['server_id']} ({ev['check_type']})."

                # --- PERSISTENCE & AGGREGATION ---
                try:
                    write_event_to_daily_csv(ev)
                except Exception as e:
                    print(f"[{ev['ts']}] [writer] write to CSV failed, spilling: {e}")
                    spill_event(ev)

                add_to_aggregator(ev)

                # --- ENHANCED ALERTING (SLO and Anomaly) ---
                
                # SLO Burn Rate Check
                with STATE_LOCK:
                    slo_entry = slo_states.setdefault(key, {'uptime_window': deque(maxlen=60)})
                    is_up = 1 if "UP" in ev["status"] else 0
                    slo_entry['uptime_window'].append(is_up)
                    window = list(slo_entry['uptime_window'])
                    if len(window) == 60:
                        uptime = sum(window) / 60 * 100
                        slo_target = 99.0 
                        downtime_pct = 100 - uptime
                        burn_rate = downtime_pct / (100 - slo_target) if downtime_pct > 0 else 0
                        
                        if burn_rate > 1.5 and burn_rate > slo_entry.get('last_burn_rate', 0):
                            print(f"[{ev['ts']}] [ALERT-SLO] {ev['server_id']} {ev['check_type']} Burn Rate: {burn_rate:.2f}x")
                            alert_msg = alert_msg or f"SLO Alert: {ev['server_id']} ({ev['check_type']}) Burn Rate {burn_rate:.2f}x"
                        slo_entry['last_burn_rate'] = burn_rate

                # Statistical RTT Check
                norm = historical_normals.get(ev['check_type'], {})
                if (rtt := ev.get('rtt_ms')) is not None and norm.get('p95_rtt'):
                    if rtt > norm['p95_rtt'] * 1.5:
                        print(f"[{ev['ts']}] [ALERT-STAT] {ev['server_id']} {ev['check_type']} RTT spike: {rtt:.0f}ms")
                        alert_msg = alert_msg or f"Stat Alert: {ev['server_id']} ({ev['check_type']}) High RTT {rtt:.2f}ms"

                # Send email if any alert triggered
                if alert_msg:
                    send_email("Server Monitoring Alert", alert_msg)
            
            # --- PERIODIC TASKS ---
            now = time.time()
            if now - last_summary_flush >= SUMMARY_FLUSH_INTERVAL:
                flush_minute_summaries()
                last_summary_flush = now

            if now - last_norm_update >= 3600: # Hourly update
                update_historical_normals()
                last_norm_update = now

    except Exception as e:
        print(f"[{now_iso()}] [writer] exception: {e}")
    finally:
        print(f"[{now_iso()}] [writer] exiting")

# --- SPILL FLUSHER THREAD ---

def flush_spill_file_to_csv() -> None:
    """Attempts to write spilled events back to daily CSV."""
    if not os.path.exists(SPILL_FILE):
        return
        
    with spill_lock:
        tmp = SPILL_FILE + ".processing"
        try:
            os.replace(SPILL_FILE, tmp) 
        except FileNotFoundError:
            return
        except Exception as e:
            print(f"[{now_iso()}] [flush_spill] rotate failed: {e}")
            return

    new_spills = []
    try:
        with open(tmp, "r", encoding="utf-8") as f:
            for line in f:
                try:
                    ev = json.loads(line.strip())
                except:
                    continue
                
                try:
                    write_event_to_daily_csv(ev)
                    add_to_aggregator(ev)
                except Exception:
                    new_spills.append(ev)
                    
        if new_spills:
            with open(SPILL_FILE, "a", encoding="utf-8") as f:
                for ev in new_spills:
                    f.write(json.dumps(ev, ensure_ascii=False) + "\n")
            print(f"[{now_iso()}] [flush_spill] Re-spilled {len(new_spills)} events.")

        os.remove(tmp)
        if not new_spills:
            print(f"[{now_iso()}] [flush_spill] Successfully flushed all spilled events.")

    except Exception as e:
        print(f"[{now_iso()}] [flush_spill] exception during flush: {e}")
        try:
            if os.path.exists(tmp):
                os.replace(tmp, SPILL_FILE)
        except Exception:
            print(f"[{now_iso()}] [flush_spill] failed to restore spill file")

def spill_flusher_worker():
    """Worker thread dedicated to periodically flushing the spill file."""
    print(f"[{now_iso()}] [spill_flusher] started")
    while not stop_event.is_set():
        flush_spill_file_to_csv()
        stop_event.wait(SPILL_FLUSH_INTERVAL)
    print(f"[{now_iso()}] [spill_flusher] exiting")

# --- STARTUP & LIFECYCLE ---

def start_agent():
    """Initializes and starts all agent components."""
    
    prod = threading.Thread(target=producer_worker, daemon=True)
    cons = threading.Thread(target=writer_worker, daemon=True)
    spill = threading.Thread(target=spill_flusher_worker, daemon=True)
    
    prod.start()
    cons.start()
    spill.start()

    print(f"[{now_iso()}] Agent started. Monitoring {len(SERVERS)} servers. Press Ctrl+C to stop.")
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print(f"[{now_iso()}] Stopping agent...")
        stop_event.set()
        
        # Wait for threads to finish with timeout
        prod.join(timeout=5)
        cons.join(timeout=5)
        spill.join(timeout=5)
        
        # Final cleanup flushes (synchronous)
        flush_minute_summaries()
        flush_spill_file_to_csv()
        print(f"[{now_iso()}] Stopped cleanly.")

if __name__ == "__main__":
    start_agent()