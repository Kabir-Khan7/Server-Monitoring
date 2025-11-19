import os
import time
import pandas as pd
import streamlit as st
from datetime import datetime, timedelta

# --- CONFIGURATION (Must match agent setup) ---
BASE_DIR = os.path.join(os.getcwd(), "monitor_agent_data") 
EVENTS_DIR = os.path.join(BASE_DIR, "events")
SUMMARIES_DIR = os.path.join(BASE_DIR, "summaries")

# Define color-mapping for user-friendly status
STATUS_COLOR_MAP = {
    'ALIVE': '#d4edda',      # Light Green
    'OK': '#d4edda',         # Light Green
    'ISSUE': '#fff3cd',      # Light Yellow
    'DOWN': '#f5c6cb'        # Red
}

# --- CACHING AND DATA LOADING ---

@st.cache_data(ttl=1) # High refresh rate for near real-time events
def load_events(date_str: str) -> pd.DataFrame:
    """Loads today's events for real-time tracking."""
    path = os.path.join(EVENTS_DIR, f"events_{date_str}.csv")
    if os.path.exists(path):
        try:
            df = pd.read_csv(path)
            df['ts'] = pd.to_datetime(df['ts'], errors='coerce')
            
            # **FIX: Rename 'server_id' to 'Server ID' for display and filtering**
            if 'server_id' in df.columns:
                 df.rename(columns={'server_id': 'Server ID'}, inplace=True)
                 
            return df.dropna(subset=['ts']).sort_values(by='ts')
        except Exception as e:
            st.error(f"Error loading events: {e}")
            return pd.DataFrame()
    return pd.DataFrame()

@st.cache_data(ttl=10) # Lower refresh rate for summaries
def load_summaries(date_str: str) -> pd.DataFrame:
    """Loads today's minute summaries."""
    path = os.path.join(SUMMARIES_DIR, f"summary_minute_{date_str}.csv")
    if os.path.exists(path):
        try:
            df = pd.read_csv(path)
            
            # **FIX: Rename 'server_id' to 'Server ID' for display and filtering**
            if 'server_id' in df.columns:
                df.rename(columns={'server_id': 'Server ID'}, inplace=True)
                
            df['datetime'] = df['minute_ts'].apply(lambda x: datetime.strptime(str(x), "%Y%m%dT%H%M"))
            return df.dropna(subset=['datetime'])
        except Exception as e:
            st.error(f"Error loading summaries: {e}")
            return pd.DataFrame()
    return pd.DataFrame()

# --- STATUS CALCULATION LOGIC (Simplified) ---

def get_real_time_status(events_df: pd.DataFrame, seconds: int = 5) -> pd.DataFrame:
    """Gets the latest status for each server in the last N seconds."""
    if events_df.empty:
        return pd.DataFrame()
        
    now = events_df['ts'].max()
    recent_events = events_df[events_df['ts'] >= (now - timedelta(seconds=seconds))]
    
    if recent_events.empty:
        # Fallback to the very last recorded event if nothing in the last 5s
        recent_events = events_df[recent_events['ts'] == now] # Use 'events_events' which should be 'events_df'

    # Map the detailed status to a simple 'ALIVE' or 'DOWN'
    # Score 0 for UP/ALIVE, 1 for DOWN/ISSUE
    recent_events['is_up'] = recent_events['status'].apply(lambda s: 0 if 'UP' in s or 'OPEN' in s else 1)
    
    # Group by server ID, find the maximum 'is_up' (1=DOWN/Worst Case)
    worst_status = recent_events.groupby('Server ID')['is_up'].max().reset_index()
    
    worst_status['Status'] = worst_status['is_up'].apply(lambda val: "ALIVE" if val == 0 else "DOWN")
    worst_status['Timestamp'] = now # Use the latest overall timestamp

    result = worst_status[['Server ID', 'Timestamp', 'Status']]
    
    # Format timestamp for better presentation
    result['Timestamp'] = result['Timestamp'].dt.strftime('%Y-%m-%d %H:%M:%S')

    return result

def get_minute_summary(summary_df: pd.DataFrame, minutes: int = 1) -> pd.DataFrame:
    """Calculates a simple uptime summary for the last minute(s)."""
    if summary_df.empty:
        return pd.DataFrame()
    
    latest_ts = summary_df['datetime'].max()
    
    # Filter for the last N minutes
    recent_summaries = summary_df[summary_df['datetime'] >= (latest_ts - timedelta(minutes=minutes))]

    # Aggregate uptime across all checks for each server
    agg_df = recent_summaries.groupby('Server ID').agg(
        total_checks=('count', 'sum'),
        total_up=('up', 'sum')
    ).reset_index()

    agg_df['Uptime (%)'] = (agg_df['total_up'] / agg_df['total_checks'] * 100).fillna(100.0)

    # Determine simple status based on uptime
    agg_df['Server Status'] = agg_df['Uptime (%)'].apply(
        lambda up: "ALIVE" if up > 99.0 else "ISSUE" if up > 95.0 else "DOWN"
    )

    result = agg_df[['Server ID', 'Server Status']].rename(
        columns={'Server ID': 'Server ID'}
    )
    result['Time Window'] = f"Last {minutes} Minute{'s' if minutes > 1 else ''}"
    
    return result

def color_status(val):
    """Applies color formatting to the status column."""
    color = STATUS_COLOR_MAP.get(val, 'white')
    return f'background-color: {color}; font-weight: bold'

# --- DASHBOARD LAYOUT ---
st.set_page_config(page_title="Simple Monitoring Presentation", layout="wide")

st.title("Server Monitoring Status: Simple View")
st.markdown("A non-technical overview of server health.")

# --- DATA LOADING ---
today_str = datetime.now().strftime("%Y%m%d")
today_events = load_events(today_str)
today_summaries = load_summaries(today_str)

if today_events.empty and today_summaries.empty:
    st.info("Awaiting data from the monitoring agent...")
    time.sleep(5)
    st.experimental_rerun()
    st.stop()

# Get all unique server IDs (Now uses 'Server ID' which is guaranteed to exist)
all_servers = set(today_events['Server ID'].unique())
if not today_summaries.empty:
    all_servers.update(today_summaries['Server ID'].unique())
all_servers = sorted(list(all_servers))

# --- SIDEBAR FILTER ---

with st.sidebar:
    st.header("⚙️ Server Filter")
    selected_servers = st.multiselect(
        "Select Servers to Display", 
        options=all_servers, 
        default=all_servers
    )
    refresh_interval = st.slider("Refresh Every (seconds)", 5, 30, 5)

if not selected_servers:
    st.warning("Please select at least one server to visualize.")
    st.stop()

# --- FILTER DATA ---

# **FIX:** Filtering now uses the guaranteed 'Server ID' column name
filtered_events = today_events[today_events['Server ID'].isin(selected_servers)]
filtered_summaries = today_summaries[today_summaries['Server ID'].isin(selected_servers)]

# --- Section 1: Real-Time Status (Last 5 Seconds) ---

st.subheader("⚡ Real-Time Status (Last 5 Seconds)")
st.markdown("Shows the absolute latest status reported by the agent.")

last_sec_status_df = get_real_time_status(filtered_events, seconds=5)

if not last_sec_status_df.empty:
    st.dataframe(
        last_sec_status_df.style.applymap(color_status, subset=['Status']),
        hide_index=True,
        column_order=('Server ID', 'Timestamp', 'Status')
    )
else:
    st.info("No recent events found for the selected servers.")

# --- Section 2: Last Minute Health Summary ---

st.subheader("⏱️ Last Minute Health Summary")
st.markdown("Shows the overall health based on checks in the **last minute**.")

minute_summary_df = get_minute_summary(filtered_summaries, minutes=1)

if not minute_summary_df.empty:
    # Use only the simplified columns for the presentation view
    display_df = minute_summary_df[['Server ID', 'Server Status', 'Time Window']].rename(
        columns={'Server Status': 'Status'}
    )
    st.dataframe(
        display_df.style.applymap(color_status, subset=['Status']),
        hide_index=True,
    )
else:
    st.info("No minute summary data found for the selected servers. Please wait for the agent to flush summaries.")

# --- AUTO-REFRESH LOGIC ---

# Use Streamlit's session state to manage automatic re-running
if 'last_refresh' not in st.session_state:
    st.session_state['last_refresh'] = time.time()
if time.time() - st.session_state['last_refresh'] >= refresh_interval:
    st.session_state['last_refresh'] = time.time()
    st.experimental_rerun() 

st.caption(f"Last dashboard refresh: {datetime.now().strftime('%H:%M:%S')}")