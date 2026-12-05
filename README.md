# Retail Daily Orders Pipeline

## Architecture
Daily CSV files -> Landing Volume (S3 in production) -> Auto Loader
-> Bronze (raw) -> Silver (cleaned) -> Gold (daily sales)
Storage: Delta Lake. Code: GitHub. Deployment: Jenkins.

## Tables
| Layer  | Table              | Description                               |
|--------|--------------------|-------------------------------------------|
| Bronze | bronze_orders      | Raw data as received, with audit columns  |
| Silver | silver_orders      | Deduplicated, null IDs removed, typed     |
| Gold   | gold_daily_sales   | Orders, items, revenue per day            |
| Gold   | gold_product_sales | Units and revenue per product             |

## Schedule
Runs daily after the source file lands. Auto Loader processes only new files.

## Rollback
Delta Lake keeps versions of every table.
- View history: `DESCRIBE HISTORY workspace.default.silver_orders`
- Restore: `RESTORE TABLE workspace.default.silver_orders TO VERSION AS OF <n>`

## Access required
- Read access to the landing location (S3 bucket / Volume)
- Write access to the target schema
- Databricks token (stored as a Jenkins credential)
