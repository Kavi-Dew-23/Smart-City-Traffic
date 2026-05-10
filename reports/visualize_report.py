import psycopg2
import pandas as pd
import matplotlib.pyplot as plt
import matplotlib.dates as mdates
import os

DB_CONFIG = {
    "host":     "localhost",
    "port":     5432,
    "database": "traffic_db",
    "user":     "traffic_user",
    "password": "traffic_pass",
}

os.makedirs("reports", exist_ok=True)

conn = psycopg2.connect(**DB_CONFIG)

# ── 1. Traffic Volume vs Time of Day (line chart) ───────────────
df = pd.read_sql("""
    SELECT date_trunc('hour', timestamp) AS hour,
           junction_name,
           AVG(vehicle_count)            AS avg_vehicles
    FROM sensor_readings
    GROUP BY 1, 2
    ORDER BY 1;
""", conn)

df["hour"] = pd.to_datetime(df["hour"])
pivot = df.pivot(index="hour", columns="junction_name", values="avg_vehicles")

fig, ax = plt.subplots(figsize=(14, 6))
for junction in pivot.columns:
    ax.plot(pivot.index, pivot[junction], marker="o", label=junction)

ax.xaxis.set_major_formatter(mdates.DateFormatter("%H:%M"))
plt.xticks(rotation=45)
ax.set_title("Traffic Volume vs Time of Day — All Junctions", fontsize=14)
ax.set_xlabel("Hour of Day")
ax.set_ylabel("Average Vehicle Count")
ax.legend()
ax.grid(True, alpha=0.3)
plt.tight_layout()
plt.savefig("reports/traffic_volume_by_hour.png", dpi=150)
print("[Report] Saved: reports/traffic_volume_by_hour.png")

# ── 2. Congestion Index per Junction (bar chart) ────────────────
congestion_df = pd.read_sql("""
    SELECT sensor_id,
           AVG(congestion_index) AS avg_congestion_index
    FROM congestion_windows
    GROUP BY sensor_id
    ORDER BY avg_congestion_index DESC;
""", conn)

fig2, ax2 = plt.subplots(figsize=(8, 5))
ax2.bar(congestion_df["sensor_id"], congestion_df["avg_congestion_index"], color="tomato")
ax2.set_title("Average Congestion Index per Sensor", fontsize=14)
ax2.set_xlabel("Sensor ID")
ax2.set_ylabel("Congestion Index")
ax2.grid(axis="y", alpha=0.3)
plt.tight_layout()
plt.savefig("reports/congestion_index_by_sensor.png", dpi=150)
print("[Report] Saved: reports/congestion_index_by_sensor.png")

# ── 3. Critical Alerts Summary (table + CSV) ────────────────────
alerts_df = pd.read_sql("""
    SELECT junction_name,
           COUNT(*)        AS alert_count,
           AVG(avg_speed)  AS mean_speed
    FROM critical_alerts
    GROUP BY junction_name
    ORDER BY alert_count DESC;
""", conn)

print("\n── Critical Alert Summary ──")
print(alerts_df.to_string(index=False))
alerts_df.to_csv("reports/critical_alerts_summary.csv", index=False)
print("[Report] Saved: reports/critical_alerts_summary.csv")

conn.close()
