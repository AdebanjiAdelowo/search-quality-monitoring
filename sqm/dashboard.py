import json

import pandas as pd
import streamlit as st

from sqm.pipeline import root_directory

SCIENTIFIC = {
    name: st.column_config.NumberColumn(format="scientific") for name in ("p_value", "adjusted_p")
}
st.set_page_config(page_title="Search quality monitoring", layout="wide")
st.title("Search quality monitoring")
paths = sorted((root_directory() / "reports").glob("????-??-??.json"))
if not paths:
    st.info("Generate a daily report with python -m sqm.pipeline run YYYY-MM-DD.")
    st.stop()

reports = {p.stem: json.loads(p.read_text()) for p in paths}
report = reports[st.selectbox("Report date (UTC)", list(reversed(reports)))]
online, offline, drift, experiments = st.tabs(
    ["Synthetic behavior", "Offline relevance", "Drift", "Simulated experiments"]
)
with online:
    st.caption("Simulated search impressions and attributed outcomes.")
    history = pd.DataFrame(
        [dict(day=day, **data["behavioral"][0]) for day, data in reports.items()]
    ).set_index("day")
    st.line_chart(
        history[
            ["ctr", "conversion_rate", "zero_result_rate", "error_rate", "missing_attribute_rate"]
        ]
    )
    st.line_chart(history[["p50_ms", "p95_ms", "p99_ms"]])
    st.dataframe(report["behavioral"])
with offline:
    relevance = report["relevance"]
    if relevance:
        st.caption(f"{relevance['source']} · Recall@{relevance['k']} and NDCG@{relevance['k']}")
        overall = []
        for day, data in reports.items():
            history_relevance = data["relevance"] or {}
            if history_relevance.get("profile") != relevance["profile"]:
                continue
            for row in history_relevance["rankings"]:
                if row["dimension"] == "overall":
                    overall.append(dict(day=day, **row))
        frame = pd.DataFrame(overall)
        for metric in ("recall", "ndcg"):
            st.line_chart(frame.pivot(index="day", columns="variant", values=metric))
        st.dataframe(relevance["rankings"])
        if relevance.get("paired_difference"):
            st.caption("Weighted minus overlap per query, with 95% bootstrap intervals")
            st.dataframe(pd.DataFrame(relevance["paired_difference"]).T)
        st.caption(f"Ranking profile · {relevance['profile']}")
        if relevance["catalogue_missing"] is not None:
            st.json(relevance["catalogue_missing"])
        else:
            st.info("Catalogue completeness requires the official products file.")
    else:
        st.info("ESCI files are missing for this report.")
with drift:
    detection = report["drift"]
    if detection["status"] == "evaluated":
        reference = detection["reference_days"]
        st.caption(
            f"Reference {reference[0]} to {reference[-1]} · "
            "control limits and CUSUM track mean latency only"
        )
        raised = [name for name, flag in detection["alerts"].items() if flag]
        if raised:
            st.warning("Alerts raised by " + ", ".join(raised))
        else:
            st.success("No alerts raised")
        st.dataframe(pd.DataFrame(detection["distributions"]).T, column_config=SCIENTIFIC)
    else:
        st.info("Drift checks need at least three earlier days.")
with experiments:
    scenario = st.selectbox("Scenario", list(report["experiments"]))
    experiment = report["experiments"][scenario]
    decision = report["decisions"][scenario]
    st.subheader(f"{decision['recommendation']} · advisory simulation")
    st.caption(f"{experiment['description']} · SRM p = {experiment['srm_p']:.3g}")
    if decision.get("blockers"):
        st.error("Blocked by " + ", ".join(decision["blockers"]))
    unmet = [name for name in decision["failed"] if name not in decision.get("blockers", [])]
    if unmet:
        st.info("Evidence not sufficient for " + ", ".join(unmet))
    st.caption(
        "GO needs the whole conversion interval above the practical threshold of "
        f"{100 * report['policy']['min_conversion_gain']:.1f} points. "
        "Excluding zero is not enough."
    )
    st.dataframe(pd.DataFrame(experiment["metrics"]).T, column_config=SCIENTIFIC)
    st.dataframe(pd.DataFrame(experiment["segment_conversion"]).T, column_config=SCIENTIFIC)
    st.dataframe(pd.Series(decision["checks"], name="passed").to_frame())
