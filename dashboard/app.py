"""MetroMart | Streamlit front end for the six shared SQL views."""
import sys
from pathlib import Path

import duckdb
import plotly.express as px
import streamlit as st

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from dashboard import monitoring
from src.analytics import build, metrics
from src.catalog import register
from src.security_validation import evidence

st.set_page_config(page_title="MetroMart | Operations", layout="wide", initial_sidebar_state="collapsed")
st.html("""<style>
[data-testid="stMainBlockContainer"]{padding:2.6rem 4.5% 3rem; max-width:1680px}
[data-testid="stHeader"]{background:transparent;height:2rem}
[data-testid="stMetric"]{border:1px solid #d7e4e4;padding:13px 17px;border-radius:12px;background:#f6faf9;color:#102f40}
[data-testid="stMetricValue"]{font-size:clamp(19px,2.1vw,34px);font-weight:640;letter-spacing:-1px}
[data-testid="stMetricLabel"] p{color:#44616a;font-size:14px}
.brand{color:#087969;font-size:13px;letter-spacing:2px;font-weight:700}
.hero{font-size:34px;letter-spacing:-1.2px;font-weight:700;line-height:1.3}
[data-baseweb="tab-list"]{gap:2rem}
</style>""")
heading, switch = st.columns([3, 1])
with heading:
    st.html('<div class="brand">METROMART &nbsp; / &nbsp; DAY 07</div><div class="hero">Retail operations</div>')
mode = switch.selectbox("Data source", ["Curated Parquet", "Batch + stream preview", "Batch preview"],
                        index=1 if "--preview" in sys.argv else 0)
mode = {"Curated Parquet": "curated", "Batch + stream preview": "preview", "Batch preview": "batch"}[mode]
colors = ["#087e71", "#2d5f99", "#d98a32", "#904f74", "#738695"]


def chart(fig, height=280):
    fig.update_layout(height=height, margin=dict(l=74, r=28, t=12, b=46),
                      font=dict(size=13), showlegend=False, separators=".,")
    fig.update_xaxes(title=None)
    fig.update_yaxes(title=None, gridcolor="rgba(140,160,160,0.18)")
    st.plotly_chart(fig, config={"displayModeBar": False}, theme=None, width="stretch")


def download(db, view):
    data = db.sql(f"select * from {view}").to_arrow_table()
    import pyarrow.csv as csv
    import pyarrow as pa
    buf = pa.BufferOutputStream()
    csv.write_csv(data, buf)
    st.download_button("Download " + view.replace("_", " "), buf.getvalue().to_pybytes(),
                       f"{mode}_{view}.csv", "text/csv")


def page(db):
    if mode != "curated":
        st.caption("PREVIEW   /   Synthetic inputs only. Operational figures come from recovery tests. Choose Curated Parquet for team results.")
    info = register(db, mode=mode)
    run_scope = "Pipeline runs"
    if info.get("run_log"):
        modes = db.execute("select distinct source from runs order by source").fetchall()
        run_scope = "Logged runs only · " + ", ".join(r[0] for r in modes)
    if mode == "curated" and info["missing"]:
        st.warning("Missing operational inputs — " + ", ".join(info["missing"]))
    limits = db.execute("select min(sale_date), max(sale_date) from sales").fetchone()
    if limits[0] is None:
        st.info("No confirmed orders in this source. Global reports remain available.")
    date, channel, city, product = st.columns([1.35, 1, 1, 1])
    days = date.date_input("Order dates · UTC", value=limits if limits[0] else (), key=mode)
    if len(days) == 1:
        st.info("Select the end date to continue.")
        return

    def choose(container, col, label):
        values = db.execute(f"select distinct {col} from sales order by 1").fetchall()
        return container.selectbox(label, [None] + [r[0] for r in values],
                                   format_func=lambda x: x or "All", key=mode+col)

    p = choose(product, "product_id", "Product")
    build(db, *(days or [None, None]), choose(channel, "channel", "Channel"),
          choose(city, "city", "City"), p)
    k = metrics(db)
    if not k["orders"]:
        st.info("No orders match. Adjust the dates or filters. Global measures stay visible.")
    tabs = st.tabs(["Overview", "Sales", "Payments", "Inventory & delivery", "Operations", "Governance"])
    query = lambda sql: db.execute(sql).df()

    def cards(labels):
        for col, (label, field) in zip(st.columns(4), labels):
            n = k[field]
            value = "Unavailable" if n is None else (f"{n:,.2f}%" if field.endswith("pct")
                                                    else f"{n:,.2f}" if field == "net_sales" else f"{n:,}")
            col.metric(label, value)

    with tabs[0]:
        cards([("Net sales", "net_sales"), ("Orders", "orders"), ("Unpaid orders", "unpaid"),
               ("Missing deliveries", "missing")])
        left, right = st.columns([1.8, 1])
        with left:
            st.subheader("Daily net sales")
            df = query("select sale_date,sum(net_sales) as sales from daily_sales group by 1 order by 1")
            fig = px.area(df, x="sale_date", y="sales", color_discrete_sequence=colors, markers=True)
            fig.update_traces(fillcolor="rgba(8,126,113,.10)", hovertemplate="%{x|%d %b} · %{y:,.2f}<extra></extra>")
            chart(fig, 240)
        with right:
            st.subheader("Sales by channel")
            chart(px.bar(query("select channel,sum(net) as sales from selected group by 1 order by 2"),
                         x="sales", y="channel", color="channel", orientation="h",
                         color_discrete_sequence=colors, text_auto=".3s"), 240)
        st.caption("GLOBAL   /   Master customers and orphan payments · " +
                   ("Recovery TEST METRIC · intentional failures, skips excluded" if mode != "curated" else run_scope))
        cards([("Customers", "customers"), ("Unmatched payments", "unmatched"),
               ("Rejected records", "rejection_pct"), ("Recovery · TEST METRIC" if mode != "curated" else "Run success", "success_pct")])
    with tabs[1]:
        st.subheader("Net sales by city")
        chart(px.bar(query("select city,sum(net) as sales from selected group by 1 order by 2 desc"),
                     x="city", y="sales", text_auto=".4s", color_discrete_sequence=colors), 200)
        for col, (rank, field, title) in zip(st.columns(2), [("sales_rank","net_sales","Top 10 by sales"),
                                                            ("unit_rank","units","Top 10 by units")]):
            col.subheader(title)
            col.dataframe(query(f"select {rank},product_id,{field} from top_products where {rank}<=10 order by 1"),
                          hide_index=True)
        download(db, "daily_sales")
        download(db, "top_products")
    with tabs[2]:
        st.subheader("Where payments differ")
        st.caption("Matched sales follow the order filters. Unmatched payments and excluded orders are global.")
        st.dataframe(query("""select outcome,count(*) as order_keys,sum(attempts) as attempts,
                           sum(due) as due,sum(paid) as paid,sum(difference) as difference
                           from reconciliation group by 1 order by 1"""), hide_index=True)
        st.dataframe(query("select * from reconciliation where outcome!='MATCHED' order by outcome,order_id limit 100"), hide_index=True)
        download(db, "reconciliation")
    with tabs[3]:
        st.subheader("Stock movement · all dates and locations")
        st.caption("Inventory follows product only. Net changes do not show closing stock.")
        frame = db.execute("""select location_id,sum(net_change) as net from movement
                              where ? is null or product_id=? group by 1 order by 2""", [p,p]).df()
        chart(px.bar(frame,x="location_id",y="net",color_discrete_sequence=colors),210)
        st.caption("Download includes all products.")
        download(db, "movement")
        st.subheader("Order age by latest delivery status")
        st.caption("Age stops at delivery or the latest observed timestamp. Over 72 hours is a review band, not an SLA.")
        st.dataframe(query("select delivery_status,age_band,count(*) as orders,max(as_of) as reference_utc from ageing group by 1,2 order by 1,2"), hide_index=True)
        download(db, "ageing")
    with tabs[4]:
        monitoring.show()
        st.subheader("Recovery test history" if mode != "curated" else "Pipeline history")
        if info.get("run_log"):
            st.caption(run_scope + ". Dataset PASS indicates quality checks. Run success counts only execution statuses.")
        st.caption("All runs · Lag requires a run-specific event timestamp. Blank means unknown. Skipped runs do not count toward success.")
        st.dataframe(query("select source,run_id,status,processed_at,total,accepted,rejected,reject_pct,lag_minutes,latest_event,duplicates from freshness"), hide_index=True)
        download(db, "freshness")
    with tabs[5]:
        st.subheader("Local access decisions")
        st.caption("Offline identity policy simulation · no AWS calls. Only customer ID and city enter the customer lookup.")
        st.dataframe([{key: r[key] for key in ('case','role','action','actual','control','result','resource')}
                      for r in evidence()], hide_index=True)


with duckdb.connect() as connection:
    try:
        page(connection)
    except (FileNotFoundError, ValueError) as exc:
        st.warning(str(exc))
        st.info("Choose a preview source to inspect the synthetic inputs.")
        monitoring.show()
    except duckdb.Error:
        st.error("Could not load the lake. Verify the column types and file formats.")
        monitoring.show()
