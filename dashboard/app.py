import json
import os
from datetime import datetime

import pandas as pd
import plotly.express as px
import streamlit as st
from streamlit_autorefresh import st_autorefresh

# PAGE CONFIGURATION
st.set_page_config(
    page_title="Wikipedia Real-Time Analytics",
    page_icon="🌍",
    layout="wide"
)

st_autorefresh(interval=5000, key="refresh")

DATA_DIR = "data/dashboard"


# LOAD JSON DATA
def load_data(filename):
    path = os.path.join(DATA_DIR, filename)

    if not os.path.exists(path):
        return []

    try:
        with open(path, "r", encoding="utf-8") as file:
            return json.load(file)
    except (json.JSONDecodeError, OSError):
        return []


trending = load_data("trending.json")
anomalies = load_data("anomalies.json")
topics = load_data("topics.json")
activity = load_data("activity.json")


# HEADER
st.title("🌍 Wikipedia Real-Time Trend & Anomaly Detection")
st.markdown(
    "Live analytics powered by **Apache Kafka, Apache Spark and Hadoop**"
)
st.caption(f"Last dashboard refresh: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")

st.divider()


# METRICS
trending_pages = len(set(row.get("title") for row in trending))
peak_edits = max(
    (row.get("edits", 0) for row in trending),
    default=0
)
alert_pages = len(set(row.get("title") for row in anomalies))
active_wikis = len(set(row.get("wiki") for row in activity))

col1, col2, col3, col4 = st.columns(4)

col1.metric("Trending Pages", trending_pages)
col2.metric("Peak Editing Activity", peak_edits)
col3.metric("Unusual Activity Alerts", alert_pages)
col4.metric("Active Wiki Projects", active_wikis)


# TRENDING PAGES
st.subheader("🔥 Live Trending Wikipedia Pages")

if trending:
    df = pd.json_normalize(trending)

    df["Page"] = df["title"]
    df["Edits"] = df["edits"]

    st.dataframe(
        df[["Page", "Edits"]],
        use_container_width=True,
        hide_index=True
    )
else:
    st.info("Waiting for trending data...")


# ANOMALIES
st.subheader("🚨 Unusual Editing Activity")

if anomalies:
    df = pd.json_normalize(anomalies)

    st.dataframe(
        df[["title", "edits"]],
        use_container_width=True,
        hide_index=True
    )

    st.warning(
        "These pages have unusually high editing activity. "
        "This is an activity alert, not proof of vandalism."
    )
else:
    st.success("No unusual activity detected in the latest results.")


st.divider()


# TOPICS
st.subheader("📊 Emerging Topics")

if topics:
    df = pd.json_normalize(topics)

    df = df.groupby("topic", as_index=False)["count"].max()

    fig = px.bar(
        df,
        x="topic",
        y="count",
        title="Wikipedia Topic Activity",
        labels={"topic": "Topic", "count": "Events"}
    )

    st.plotly_chart(fig, use_container_width=True)
else:
    st.info("Waiting for topic data...")


# WIKI AND EDITOR ACTIVITY
st.subheader("🌐 Wikipedia Project & Editor Activity")

if activity:
    df = pd.json_normalize(activity)

    df = df.groupby(
        ["wiki", "editor_type"],
        as_index=False
    )["count"].max()

    fig = px.bar(
        df,
        x="wiki",
        y="count",
        color="editor_type",
        barmode="group",
        title="Bot vs Human Activity by Wikipedia Project"
    )

    st.plotly_chart(fig, use_container_width=True)

    st.dataframe(
        df.sort_values("count", ascending=False),
        use_container_width=True,
        hide_index=True
    )
else:
    st.info("Waiting for wiki activity data...")


# FOOTER
st.divider()

st.markdown(
    "**Big Data Engineering Project** | "
    "Wikipedia Live EventStream + Kafka + Hadoop HDFS + "
    "Spark Structured Streaming + Streamlit"
)
