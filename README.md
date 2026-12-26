# Spark E-commerce Project

My first hands-on Apache Spark learning project, based on a course repository: https://github.com/omarmohammed271/Project2-ecommerce.

This first release intentionally includes only three files:
- `README.md` — project overview, what I learned and fixed, and measured aggregate results
- `.gitignore` — excludes raw datasets, generated Parquet outputs, Python cache files, JAR binaries, and environment files
- `Ingestion/report_category_sales.py` — standalone, read-only PySpark category sales report

The original course code, Docker stack, raw CSV datasets, generated Parquet outputs, and JDBC JAR binary are **not included** in this repository. As a result, this repo **does not run on its own from a fresh clone**.

## What I Contributed & Learned

While working through my local copy of the course pipeline (Bronze → Silver → Gold → PostgreSQL), I investigated data quality issues and built standalone verification and reporting scripts:

1. **Multi-item order loss & decimal precision fix**
   - In the local Silver stage, deduplicating `order_items` on `order_id` alone dropped extra line items from multi-item orders (`112,650` Bronze rows reduced to `98,666` Silver rows). Changing the deduplication key to `(order_id, order_item_id)` preserved all `112,650` items.
   - In the local Gold stage, casting item prices to `DecimalType(18, 2)` before summing eliminated floating-point rounding drift (`numeric(28,2)` in PostgreSQL).
   - I separated the item-row count into `item_count` and kept `total_orders = 1` per order row, so `fact_orders` stayed at `98,666` rows (one row per order with at least one item; `775` Silver orders without matching items are excluded by the inner join).
   - On a verified 3-item sample order, summing all preserved items raised the item-price total (before freight) from `21.33` to `63.99` and `item_count` from `1` to `3`, while the overall `fact_orders` row count stayed unchanged.

2. **Pre-aggregated payment reconciliation (local check)**
   - To avoid join fan-out on orders with multiple items and multiple payment rows, I aggregated both `order_items` and `payments` to one row per `order_id` using decimal sums before joining.
   - A full outer join summary across all `99,441` orders (keeping missing values distinct from zero) measured:
     - `98,089` exact matches (`payment_total == item_price_total + freight_total`)
     - `576` amount differences *(causes not yet investigated)*
     - `1` order with items but no payment
     - `775` orders with payments but no items

3. **Reusable category sales report (`Ingestion/report_category_sales.py`)**
   - Built a standalone read-only PySpark CLI report with `--start`, `--end` (half-open `[start, end)` timestamp range), and `--top` arguments.
   - Filters to `order_status = 'delivered'` and sums `order_items.price` as `DecimalType(18, 2)` before freight (`freight_value` excluded).
   - Left-joins products so unmatched products or missing categories are grouped under `Unknown`.
   - Includes two fail-fast integrity checks:
     - The order join must not duplicate `(order_id, order_item_id)` keys.
     - The product left join must preserve both the item row count and the exact decimal item-price total.

## Running `Ingestion/report_category_sales.py`

This script requires an existing Apache Spark environment with PySpark and these **three Parquet inputs** present under the working directory (relative paths):
- `Ingestion/silver/order_items`
- `Ingestion/silver/orders`
- `Ingestion/bronze/products`

Because the course stack and generated Parquet data are not included here, place the script into an environment that already provides those inputs, then run from that project root:

```bash
spark-submit Ingestion/report_category_sales.py --start 2018-01-01 --end 2018-02-01 --top 5
```

### Measured January 2018 Result
For `[2018-01-01, 2018-02-01)` (`order_status = 'delivered'`, before freight):
- `7,069` delivered orders
- `8,037` item rows (passed uniqueness and join-preservation checks)
- `924,645.00` total item price before freight (`193` items in the `Unknown` bucket, totaling `20,993.63`)

| Rank | `category` | `item_price_total` | `item_count` |
| :---: | :--- | ---: | ---: |
| 1 | `esporte_lazer` | `86,172.83` | `642` |
| 2 | `informatica_acessorios` | `80,503.87` | `688` |
| 3 | `cama_mesa_banho` | `75,408.13` | `836` |
| 4 | `relogios_presentes` | `73,521.24` | `355` |
| 5 | `beleza_saude` | `71,405.60` | `619` |

## Notes
- The original course dataset and code remain in the upstream course repository linked above.
