from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import psycopg2
import csv
import os

DB_CONFIG = {
    "host":     "postgres",
    "port":     5432,
    "database": "traffic_db",
    "user":     "traffic_user",
    "password": "traffic_pass",
}

REPORT_DIR = "/opt/airflow/reports"

default_args = {
    "owner":            "traffic_team",
    "retries":          1,
    "retry_delay":      timedelta(minutes=5),
    "email_on_failure": False,
}

def calculate_peak_hours(**context):
    """Find peak traffic hour per junction from yesterday's data."""
    report_date = context["ds"]   # YYYY-MM-DD of the DAG run date
    conn = psycopg2.connect(**DB_CONFIG)
    cur  = conn.cursor()

    cur.execute("""
        INSERT INTO daily_peak_report
            (report_date, sensor_id, junction_name, peak_hour, max_vehicle_count, requires_police)
        SELECT
            %s::date                              AS report_date,
            sensor_id,
            junction_name,
            EXTRACT(HOUR FROM timestamp)::int     AS peak_hour,
            MAX(vehicle_count)                    AS max_vehicle_count,
            MAX(vehicle_count) > 80               AS requires_police
        FROM sensor_readings
        WHERE timestamp::date = %s::date - INTERVAL '1 day'
        GROUP BY sensor_id, junction_name, EXTRACT(HOUR FROM timestamp)
        ORDER BY sensor_id, max_vehicle_count DESC
        ON CONFLICT DO NOTHING;
    """, (report_date, report_date))

    conn.commit()
    cur.close()
    conn.close()
    print(f"[Airflow] Peak hours calculated for {report_date}")

def export_csv_report(**context):
    """Export the daily peak report to a CSV file."""
    report_date = context["ds"]
    os.makedirs(REPORT_DIR, exist_ok=True)
    filepath = os.path.join(REPORT_DIR, f"peak_report_{report_date}.csv")

    conn = psycopg2.connect(**DB_CONFIG)
    cur  = conn.cursor()

    cur.execute("""
        SELECT report_date, sensor_id, junction_name,
               peak_hour, max_vehicle_count, requires_police
        FROM daily_peak_report
        WHERE report_date = %s::date
        ORDER BY requires_police DESC, max_vehicle_count DESC;
    """, (report_date,))

    rows = cur.fetchall()
    headers = ["date", "sensor_id", "junction", "peak_hour",
               "max_vehicles", "needs_police"]

    with open(filepath, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(headers)
        writer.writerows(rows)

    cur.close()
    conn.close()
    print(f"[Airflow] Report exported to {filepath}")
    for row in rows:
        police_flag = "!! POLICE NEEDED" if row[5] else "OK"
        print(f"  {row[2]} | Peak Hour: {row[3]}:00 | Vehicles: {row[4]} | {police_flag}")

with DAG(
    dag_id="nightly_traffic_report",
    default_args=default_args,
    description="Nightly job: peak traffic hour per junction + police recommendation",
    schedule_interval="0 0 * * *",    # midnight every day
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["smart_city", "traffic"],
) as dag:

    t1 = PythonOperator(
        task_id="calculate_peak_hours",
        python_callable=calculate_peak_hours,
    )

    t2 = PythonOperator(
        task_id="export_csv_report",
        python_callable=export_csv_report,
    )

    t1 >> t2
