# MetroEats star schema (ALY 6600 Final Project, Milestone 3)

dbt project on Google BigQuery that turns the raw MetroEats export into a
Kimball star schema at the grain of **one row per order line item**.

| Layer | Models | Materialization |
|---|---|---|
| Sources | `fp_orders`, `fp_customers`, `fp_restaurants`, `fp_meny_items`, `fp_drivers` in `aly6600-509804.final_project` | raw tables |
| Staging | `stg_order_lines`, `stg_customers`, `stg_restaurants`, `stg_menu_items`, `stg_drivers` | views |
| Intermediate | `int_orders` (one row per order) | view |
| Snapshot | `snap_customers` (SCD Type 2, check strategy on zip, city, state, loyalty_tier) | table |
| Marts | `fct_order_lines`, `fct_orders`, `dim_customer`, `dim_restaurant`, `dim_menu_item`, `dim_driver`, `dim_date`, `dim_order_profile` | tables |

## Run order

`dim_customer` reads the snapshot, and the snapshot reads `stg_customers`,
so the very first time run the layers in this order:

```
dbt debug
dbt run --select staging
dbt snapshot
dbt run
dbt test
```

(`dbt build` also works because it follows the DAG order automatically.)
After the first time, `dbt run` and `dbt test` can be run on their own.

**BigQuery Sandbox note:** run `dbt snapshot` only once. A second snapshot run
uses MERGE, which the Sandbox blocks. To rebuild the snapshot from scratch,
drop `metroeats_snapshots.snap_customers` in BigQuery first.

Requires dbt-core 1.10 or later (tests use the `arguments:` syntax).
