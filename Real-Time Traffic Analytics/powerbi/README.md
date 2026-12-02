# Stage 5 — Power BI Dashboard (`powerbi/Project_Depi.pbix` & `Project_Depi.pbip`)

This folder holds the Power BI report (both packaged `.pbix` and version-controlled Power BI Project `.pbip` + `traffic_theme.json`) for the Traffic Flow Analytics pipeline:
- **Page 1**: Original REST API dashboard (`http://localhost:8000`)
- **Page 2 (`Executive Overview`)**: Widescreen 1920 × 1080 Star Schema dashboard powered directly by the PostgreSQL Data Warehouse (`traffic_dw`) with 5 DAX measures (`DW Total Vehicles`, `Weighted Avg Speed`, `Congestion Rate`, `DW Total Alerts`, `High & Critical Alerts`) and cross-filtering Road & Road Category slicers.

## Option A (Recommended): Connect Directly to PostgreSQL Data Warehouse (Stage 4.5)

Power BI Desktop includes a built-in native **PostgreSQL database** connector supporting both **Import** and **DirectQuery** modes — zero custom ODBC drivers required.

1. Start the Docker pipeline (`docker compose up -d --build`) and wait ~30 seconds for `warehouse-etl` to populate `traffic-warehouse`.
2. In Power BI Desktop, go to **Home -> Get data -> Database -> PostgreSQL database**.
3. Enter connection details:
   - **Server**: `localhost:5432`
   - **Database**: `traffic_dw`
   - **Data Connectivity mode**: `DirectQuery` (live SQL) or `Import`
4. Select **Database** credentials (read-only BI account):
   - **User name**: `bi_user`
   - **Password**: `bi_user_pass`
5. Select the pre-built analytical views (or the Star Schema tables in schema `dw`):
   - `dw.vw_gold_windows` — 1-minute road metrics with `road_category`, `time_of_day_bucket`, and `is_congested`
   - `dw.vw_gold_summary` — per-road KPIs (`total_vehicles`, `avg_speed`, `congested_windows`, modal counts)
   - `dw.vw_alerts` — all `CONGESTION`, `HIGH_SPEED`, and `NEAR_STANDSTILL` alerts
   - `dw.vw_hourly_traffic_trends` — hourly speed & congestion curves by `time_of_day_bucket`
   - `dw.vw_vehicle_mix` — unpivoted `(road, vehicle_type, total_count)` ready for donut/bar visuals

---

## Option B: Connect via FastAPI Serving Layer (`http://localhost:8000`)

The existing Web API endpoints continue to work unchanged and automatically query PostgreSQL first (falling back to MinIO DuckDB if PostgreSQL is offline):

| Power BI Query / Visual | Endpoint | Mode |
|---|---|---|
| Per-Road KPI Cards & Speed Matrix | `http://localhost:8000/gold/summary?format=csv` | Web (CSV/JSON) |
| Time-Series Windows | `http://localhost:8000/gold/windows?limit=5000&format=csv` | Web (CSV/JSON) |
| Live Alerts Table | `http://localhost:8000/alerts?limit=500&format=csv` | Web (CSV/JSON) |
| Hourly Traffic Trends | `http://localhost:8000/warehouse/hourly-trends?format=csv` | Web (CSV/JSON) |
| Vehicle Mix Breakdown | `http://localhost:8000/warehouse/vehicle-mix?format=csv` | Web (CSV/JSON) |
| Warehouse Row Stats | `http://localhost:8000/warehouse/stats` | Web (JSON) |
