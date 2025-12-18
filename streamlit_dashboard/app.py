"""
app.py - Real-Time Banking Fraud Detection Dashboard (FIXED)
"""
import streamlit as st
import pandas as pd
import time
from datetime import datetime
import plotly.express as px
import plotly.graph_objects as go
from streamlit_autorefresh import st_autorefresh

from hbase_reader import read_fraud_stats
from kafka_consumer import consume_latest_transactions


# ==================================================
# PAGE CONFIGURATION
# ==================================================
st.set_page_config(
    page_title="Banking Fraud Detection Dashboard",
    page_icon="🏦",
    layout="wide",
    initial_sidebar_state="expanded"
)

# Custom CSS
st.markdown("""
<style>
    .main-header {
        font-size: 48px;
        font-weight: bold;
        text-align: center;
        color: #1f77b4;
        margin-bottom: 30px;
    }
    .metric-card {
        background-color: #f0f2f6;
        padding: 20px;
        border-radius: 10px;
        box-shadow: 2px 2px 5px rgba(0,0,0,0.1);
    }
    .stDataFrame {
        font-size: 14px;
    }
</style>
""", unsafe_allow_html=True)


# ==================================================
# SIDEBAR CONFIGURATION
# ==================================================
with st.sidebar:
    st.image("https://via.placeholder.com/200x100/1f77b4/FFFFFF?text=Fraud+Detection", use_container_width=True)
    st.title("⚙️ Configuration")
    
    refresh_interval = st.slider(
        "Refresh Interval (seconds)",
        min_value=1,
        max_value=30,
        value=5,
        step=1
    )
    
    max_transactions = st.slider(
        "Max Transactions Displayed",
        min_value=10,
        max_value=100,
        value=50,
        step=10
    )
    
    st.markdown("---")
    st.info("📊 Real-time monitoring of banking transactions")
    st.success("✅ System Status: Active")
    st.caption(f"Auto-refresh: Every {refresh_interval}s")


# ==================================================
# AUTO-REFRESH MECHANISM
# ==================================================
# This triggers a rerun every N seconds
count = st_autorefresh(interval=refresh_interval * 1000, key="fraud_dashboard_refresh")


# ==================================================
# MAIN DASHBOARD HEADER
# ==================================================
st.markdown('<p class="main-header">🏦 Banking Fraud Detection Dashboard</p>', unsafe_allow_html=True)
st.markdown("---")


# ==================================================
# KPI SECTION
# ==================================================
st.subheader("📊 Key Performance Indicators")

try:
    stats = read_fraud_stats()
    
    col1, col2, col3, col4 = st.columns(4)
    
    with col1:
        st.metric(
            label="Total Transactions",
            value=f"{stats['total_txn']:,}",
            delta=None
        )
    
    with col2:
        st.metric(
            label="Fraudulent",
            value=f"{stats['total_fraud']:,}",
            delta=None,
            delta_color="inverse"
        )
    
    with col3:
        st.metric(
            label="Legitimate",
            value=f"{stats['total_non_fraud']:,}",
            delta=None
        )
    
    with col4:
        fraud_rate = stats['fraud_rate']
        st.metric(
            label="Fraud Rate",
            value=f"{fraud_rate:.2f}%",
            delta=None,
            delta_color="inverse"
        )

except Exception as e:
    st.error(f"❌ Error loading KPIs: {e}")
    stats = {
        'total_txn': 0,
        'total_fraud': 0,
        'total_non_fraud': 0,
        'fraud_rate': 0.0,
        'daily_df': pd.DataFrame()
    }

st.markdown("---")


# ==================================================
# CHARTS SECTION
# ==================================================
col_chart1, col_chart2 = st.columns(2)

with col_chart1:
    st.subheader("📈 Transaction Distribution")
    
    try:
        if stats['total_txn'] > 0:
            fig_pie = go.Figure(data=[go.Pie(
                labels=['Legitimate', 'Fraudulent'],
                values=[stats['total_non_fraud'], stats['total_fraud']],
                marker=dict(colors=['#2ecc71', '#e74c3c']),
                hole=0.4,
                textinfo='label+percent',
                textfont_size=14
            )])
            
            fig_pie.update_layout(
                height=350,
                margin=dict(t=30, b=30, l=30, r=30),
                showlegend=True,
                legend=dict(
                    orientation="h",
                    yanchor="bottom",
                    y=-0.2,
                    xanchor="center",
                    x=0.5
                )
            )
            
            st.plotly_chart(fig_pie, use_container_width=True, key=f"pie_chart_{count}")
        else:
            st.info("No data available yet")
    
    except Exception as e:
        st.error(f"Error rendering pie chart: {e}")

with col_chart2:
    st.subheader("📊 Fraud Trend Over Time")
    
    try:
        if not stats['daily_df'].empty:
            # Ensure the data is properly formatted
            daily_df = stats['daily_df'].copy()
            daily_df['date'] = pd.to_datetime(daily_df['date'])
            
            # Create animated line chart
            fig_line = go.Figure()
            
            # Add total transactions line
            fig_line.add_trace(go.Scatter(
                x=daily_df['date'],
                y=daily_df['total'],
                mode='lines+markers',
                name='Total Transactions',
                line=dict(color='#3498db', width=3),
                marker=dict(size=8)
            ))
            
            # Add fraud transactions line
            fig_line.add_trace(go.Scatter(
                x=daily_df['date'],
                y=daily_df['frauds'],
                mode='lines+markers',
                name='Fraudulent',
                line=dict(color='#e74c3c', width=3),
                marker=dict(size=8)
            ))
            
            fig_line.update_layout(
                height=350,
                margin=dict(t=30, b=30, l=30, r=30),
                xaxis_title="Date",
                yaxis_title="Count",
                hovermode='x unified',
                legend=dict(
                    orientation="h",
                    yanchor="bottom",
                    y=-0.3,
                    xanchor="center",
                    x=0.5
                ),
                # Animation settings
                updatemenus=[{
                    'type': 'buttons',
                    'showactive': False,
                    'buttons': [{
                        'label': 'Play',
                        'method': 'animate',
                        'args': [None, {
                            'frame': {'duration': 500, 'redraw': True},
                            'fromcurrent': True
                        }]
                    }]
                }]
            )
            
            st.plotly_chart(fig_line, use_container_width=True, key=f"line_chart_{count}")
        else:
            st.info("No trend data available yet")
    
    except Exception as e:
        st.error(f"Error rendering line chart: {e}")

st.markdown("---")


# ==================================================
# LIVE TRANSACTION FEED
# ==================================================
st.subheader("🔴 Live Transaction Feed")

try:
    # Consume latest transactions from Kafka
    df_live = consume_latest_transactions(
        topic='classifiedTransactions',
        bootstrap_servers='localhost:29092',  # Use host port
        max_records=max_transactions,
        timeout_ms=2000
    )
    
    if not df_live.empty:
        # Format the dataframe for display
        display_df = df_live.copy()
        
        # Convert fraud probability to percentage
        if 'fraud_prob' in display_df.columns:
            display_df['fraud_prob'] = display_df['fraud_prob'].apply(
                lambda x: f"{float(x)*100:.2f}%" if pd.notna(x) else "N/A"
            )
        
        # Add status column with emoji
        if 'is_fraud' in display_df.columns:
            display_df['status'] = display_df['is_fraud'].apply(
                lambda x: '🚨 FRAUD' if str(x) in ['1', '1.0', 'True'] else '✅ LEGIT'
            )
        
        # Format amount
        if 'amount' in display_df.columns:
            display_df['amount'] = display_df['amount'].apply(
                lambda x: f"${float(x):,.2f}" if pd.notna(x) else "N/A"
            )
        
        # Select and reorder columns for display
        display_columns = []
        for col in ['transaction_id', 'customer_id', 'amount', 'fraud_prob', 'status', 'merchant', 'location', 'timestamp']:
            if col in display_df.columns:
                display_columns.append(col)
        
        display_df = display_df[display_columns]
        
        # Style the dataframe
        def highlight_fraud(row):
            if 'status' in row and '🚨 FRAUD' in str(row['status']):
                return ['background-color: #ffcccb'] * len(row)
            return [''] * len(row)
        
        styled_df = display_df.style.apply(highlight_fraud, axis=1)
        
        # Display with unique key to avoid duplication
        st.dataframe(styled_df, use_container_width=True, height=400, key=f"live_feed_{count}")
        
        # Show summary stats
        col1, col2, col3 = st.columns(3)
        with col1:
            st.metric("Transactions Shown", len(display_df))
        with col2:
            fraud_in_feed = display_df['status'].str.contains('FRAUD').sum() if 'status' in display_df.columns else 0
            st.metric("Fraudulent in Feed", fraud_in_feed)
        with col3:
            legit_in_feed = len(display_df) - fraud_in_feed
            st.metric("Legitimate in Feed", legit_in_feed)
    
    else:
        st.info("⏳ Waiting for transactions from Kafka...")
        st.caption("Make sure:")
        st.caption("• Kafka producer is running")
        st.caption("• Spark streaming job is active")
        st.caption("• Topic 'classifiedTransactions' exists")

except Exception as e:
    st.warning(f"⚠️ Could not load live transactions: {e}")
    st.caption("Troubleshooting:")
    st.code("""
    # Check Kafka is accessible
    docker exec kafka kafka-topics --list --bootstrap-server localhost:9092
    
    # Check if Spark is publishing to the topic
    docker exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic classifiedTransactions --max-messages 5
    """)

st.markdown("---")


# ==================================================
# FOOTER WITH TIMESTAMP
# ==================================================
current_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
st.caption(f"🕐 Last updated: {current_time} | Refresh #{count} | Auto-refresh every {refresh_interval}s")
st.caption(f"💾 Data persistence: HBase | 📡 Streaming: Kafka + Spark")