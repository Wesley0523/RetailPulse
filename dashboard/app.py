"""
app.py

Streamlit dashboard for RetailPulse — runs a few Athena queries against
the curated orders/events tables and renders the results. This is the
MVP "frontend": proof that the pipeline produces something a business
user could actually look at, not just files sitting in S3.

Run:
    pip install streamlit boto3 pandas
    streamlit run app.py

Requires AWS credentials configured locally and the Athena
database/tables already created via infra/athena_ddl.sql.
"""

import time

import boto3
import pandas as pd
import streamlit as st

ATHENA_DATABASE = "retailpulse"
ATHENA_OUTPUT_LOCATION = "s3://retailpulse-dev-yourname/athena-results/"  # <- update this
AWS_REGION = "us-east-1"  # <- update if different


def run_athena_query(query, database=ATHENA_DATABASE, output_location=ATHENA_OUTPUT_LOCATION):
    """Run a query against Athena and return the result as a DataFrame.

    Athena queries are asynchronous: submit, poll until finished, then
    fetch results. This wraps that whole cycle into one call.
    """
    client = boto3.client("athena", region_name=AWS_REGION)

    execution = client.start_query_execution(
        QueryString=query,
        QueryExecutionContext={"Database": database},
        ResultConfiguration={"OutputLocation": output_location},
    )
    query_id = execution["QueryExecutionId"]

    while True:
        status = client.get_query_execution(QueryExecutionId=query_id)
        state = status["QueryExecution"]["Status"]["State"]
        if state in ("SUCCEEDED", "FAILED", "CANCELLED"):
            break
        time.sleep(0.5)

    if state != "SUCCEEDED":
        reason = status["QueryExecution"]["Status"].get("StateChangeReason", "unknown error")
        raise RuntimeError(f"Athena query {state}: {reason}")

    result = client.get_query_results(QueryExecutionId=query_id)
    columns = [col["Label"] for col in result["ResultSet"]["ResultSetMetadata"]["ColumnInfo"]]
    rows = result["ResultSet"]["Rows"][1:]  # first row is the header
    data = [[field.get("VarCharValue") for field in row["Data"]] for row in rows]
    return pd.DataFrame(data, columns=columns)


st.set_page_config(page_title="RetailPulse", layout="wide")
st.title("RetailPulse")
st.caption("End-to-end AWS data platform — live view of curated batch + streaming data")

col1, col2, col3 = st.columns(3)

with st.spinner("Querying Athena..."):
    summary = run_athena_query("""
        SELECT
            COUNT(*) AS total_orders,
            SUM(line_total) AS total_revenue,
            SUM(CASE WHEN is_missing_customer THEN 1 ELSE 0 END) AS orders_missing_customer
        FROM orders
        WHERE status = 'completed'
    """)

col1.metric("Total Orders", summary["total_orders"].iloc[0])
col2.metric("Total Revenue", f"${float(summary['total_revenue'].iloc[0]):,.2f}")
col3.metric("Orders Missing Customer ID", summary["orders_missing_customer"].iloc[0])

st.subheader("Revenue by Day")
revenue_by_day = run_athena_query("""
    SELECT order_date, SUM(line_total) AS revenue
    FROM orders
    WHERE status = 'completed'
    GROUP BY order_date
    ORDER BY order_date
""")
revenue_by_day["revenue"] = revenue_by_day["revenue"].astype(float)
st.bar_chart(revenue_by_day.set_index("order_date"))

st.subheader("Top Products")
top_products = run_athena_query("""
    SELECT product_name, SUM(quantity) AS units_sold
    FROM orders
    WHERE status = 'completed'
    GROUP BY product_name
    ORDER BY units_sold DESC
    LIMIT 5
""")
top_products["units_sold"] = top_products["units_sold"].astype(int)
st.bar_chart(top_products.set_index("product_name"))

st.subheader("Clickstream Event Mix")
event_mix = run_athena_query("""
    SELECT event_type, COUNT(*) AS event_count
    FROM events
    GROUP BY event_type
    ORDER BY event_count DESC
""")
event_mix["event_count"] = event_mix["event_count"].astype(int)
st.bar_chart(event_mix.set_index("event_type"))
