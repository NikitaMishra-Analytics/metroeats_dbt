# MetroEats Analytics Pipeline: Raw Export to Star Schema to Dashboard

**ALY 6600: Data Warehousing & Querying, Final Project (Milestones 1 to 4)**
Author: Nikita Mishra · Instructor: Shahram Sattar · Northeastern University, Fall 2026

This repository holds the dbt project that turns MetroEats' raw food-delivery export into a tested Kimball star schema on Google BigQuery, together with the documentation for the dashboard built on top of it. A new team member should be able to clone the repo, load the data, run the pipeline and reproduce every number in the dashboard using only this README.

---

## Contents

1. [Project overview](#1-project-overview)
2. [Data sources](#2-data-sources)
3. [Dimensional model](#3-dimensional-model)
4. [Slowly changing dimension decisions](#4-slowly-changing-dimension-decisions)
5. [dbt pipeline and DAG](#5-dbt-pipeline-and-dag)
6. [Testing strategy](#6-testing-strategy)
7. [Dashboard](#7-dashboard)
8. [Assumptions and limitations](#8-assumptions-and-limitations)
9. [Setup instructions](#9-setup-instructions)
10. [Repository structure](#10-repository-structure)
11. [Project history](#11-project-history)

---

## 1. Project overview

MetroEats is a food-delivery marketplace that connects customers with local restaurants through a fleet of delivery drivers. Operations exported five tables from the transactional system. The export is raw and deliberately imperfect: it contains mixed casing, duplicate lines, implausible quantities and order-level values repeated on every line.

**Business problem.** MetroEats managers want to know where revenue comes from (which restaurants, cuisines, cities and months), how customers behave (repeat ordering, loyalty tiers) and how the delivery fleet performs. The raw export cannot answer these questions reliably. In Milestone 2, every query had to re-apply the same three cleaning rules. A naive sum of tips also nearly doubled the true total, from $5,803.00 to $11,160.50.

**What this project delivers.**

- A **star schema** at the grain of one row per order line. It has a companion order-grain fact table, so tips are counted once.
- A **layered dbt pipeline**: sources → staging → intermediate → snapshot → marts. Every cleaning rule runs once, in staging.
- An **SCD Type 2 customer dimension**, built from a dbt snapshot, so historical sales stay credited to where customers lived and the tier they held when they ordered.
- **70 annotated dbt tests**, 5 of them custom business-rule tests.
- A **BI dashboard** that queries only the star schema (Section 7).

**Headline reconciliation.** The star schema reproduces the Milestone 2 figures with a single filter, `is_reportable_sale`:

| Measure | Value |
|---|---|
| Delivered (reportable) orders | 2,291 |
| Reportable gross sales | $86,168.20 |
| Reportable net sales | $81,744.20 |
| Delivered tips | $5,803.00 |

---

## 2. Data sources

Five CSV files supplied with the course were loaded into the BigQuery dataset `aly6600-509804.final_project`. They are declared as dbt sources in `models/staging/_sources.yml` under the source name `metroeats_raw`.

| dbt source table | BigQuery table | Grain | Raw rows | Notes |
|---|---|---|---|---|
| `orders` | `fp_orders` | one row per order line item | 5,011 | Denormalized. Customer, restaurant, item, payment, status and tip are repeated on every line. |
| `customers` | `fp_customers` | one row per customer | 200 | Address and loyalty tier |
| `restaurants` | `fp_restaurants` | one row per restaurant listing | 42 | Commission rate and active flag |
| `menu_items` | `fp_meny_items` | one row per menu item | 150 | Loaded under a misspelled name. The `identifier:` in `_sources.yml` points to it. |
| `drivers` | `fp_drivers` | one row per driver | 30 | Vehicle, region, hire date, status |

**Order dates:** January 1, 2024 to February 4, 2025. February 2025 is a partial month.

### Known data-quality issues

These issues come from profiling in Milestones 1 and 3. Section 5.2 shows where each one is handled.

| # | Issue | Scale |
|---|---|---|
| 1 | Exact duplicate order lines | 2 lines |
| 2 | `quantity = 99` (implausible) | 62 lines |
| 3 | Order status stored in 5 casings for 2 real values | all orders |
| 4 | Mixed casing in payment method (`PayPal`/`paypal`, `Card`/`card`) | all orders |
| 5 | 15 spellings of 5 item categories on `fp_orders` | all lines |
| 6 | Customer 5 appears with two cities on `fp_orders` (Austin and Round Rock) | 1 line |
| 7 | ZIP codes lose leading zeros (e.g., Boston 02108) | Boston rows |
| 8 | Tip recorded once per order but repeated on every line | about 1.93 lines per order |
| 9 | `signup_date` later than the order date | 2,262 of 5,009 lines |
| 10 | Orders delivered before the driver's `hire_date` | 714 orders, 13 of 30 drivers |
| 11 | `restaurant_id` on `fp_menu_items` disagrees with the order's restaurant | 4,881 of 5,009 lines |
| 12 | Restaurant listings 41 (`nonna's kitchen `) and 42 (`SAKURA HOUSE`) duplicate existing brands and have no orders | 2 listings |

---

## 3. Dimensional model

The model was designed with Kimball's four-step method.

1. **Business process:** customer food ordering and delivery fulfilment. This is the only revenue-generating event in the export.
2. **Grain:** one row per order line item, identified by `order_id` + `order_line_number`. A line number is needed because 21 orders contain the same item on two separate lines, so (`order_id`, `item_id`) is not unique.
3. **Dimensions:** customer, restaurant, menu item, driver, date, and a junk dimension for payment method × order status.
4. **Facts:** quantity, unit price, gross / discount / net line amounts. Tip is held at the order grain.

### Fact tables

| Table | Grain | Rows | Measures |
|---|---|---|---|
| `fct_order_lines` | one row per order line | 5,009 | `quantity` (additive), `unit_price` (non-additive), `gross_line_amount`, `discount_amount`, `net_line_amount` (all additive). Flags: `is_quantity_outlier`, `is_reportable_sale` |
| `fct_orders` | one row per order | 2,600 | `line_count`, `item_units`, `outlier_line_count`, `reportable_gross_amount`, `tip_amount` (all additive at order grain). Flag: `is_tip_recorded` |

`order_id` and `order_line_number` are **degenerate dimensions**. The two facts share five conformed dimensions, which makes the design a small fact constellation. They are combined by **drill-across** on conformed dimensions and never joined fact-to-fact.

**Why two fact tables?** Tip is an order-level fact. On the line grain it repeats about 1.93 times per order, so it would be summed wrongly. Allocating it across lines would invent cents, and moving everything to the order grain would lose item analysis. Keeping the line grain and adding `fct_orders` preserves both. The custom test `assert_tips_counted_once` enforces the rule.

### Dimension tables

| Dimension | Rows | Key attributes | SCD |
|---|---|---|---|
| `dim_customer` | 200 (first run) | `customer_key` (SK, one per version), `customer_id` (NK), name, email, phone, `zip`, `city`, `state`, `loyalty_tier`, `signup_date`, `version_number`, `effective_date`, `expiration_date`, `is_current` | Type 2 |
| `dim_restaurant` | 42 | `restaurant_key`, `restaurant_id`, `restaurant_name`, `brand_name`, `location_number`, `cuisine`, location, `commission_rate`, `is_active`, `is_duplicate_listing` | Type 1 |
| `dim_menu_item` | 150 | `menu_item_key`, `item_id`, `item_name`, `item_category`, `course_type`, `base_price`, `price_band` | Type 1 |
| `dim_driver` | 30 | `driver_key`, `driver_id`, `driver_name`, `vehicle_type`, `region`, `hire_date`, `driver_status`, `is_currently_active` | Type 1 |
| `dim_date` | 731 (2024 to 2025) | `date_key` (YYYYMMDD), `full_date`, year / quarter / month / week / day attributes, `is_weekend`, `is_complete_month` | Type 0 |
| `dim_order_profile` | 6 | `order_profile_key`, `payment_method`, `payment_method_label`, `payment_type`, `order_status`, `order_status_label`, `is_delivered` | Type 0 (junk) |

### Key departures from the Milestone 1 3NF design

- `locations_3nf` was **merged into `dim_customer`**. City and state now sit on the customer, so attaching a city to a sale takes one join instead of three.
- `orders_3nf` and `order_items_3nf` were **combined into `fct_order_lines`**. Payment and status moved into the junk dimension, and tip moved to `fct_orders`.
- The restaurant **brand → location hierarchy was flattened** into `brand_name` and `location_number`. For example, "Leafy Co #5" becomes brand "Leafy Co", location 5.
- A **date dimension** replaces `DATE_TRUNC` arithmetic. `is_complete_month` lets reports hide the partial February 2025.

**ERD:**

![Star schema ERD](docs/images/Mishra_ProjectMilestone3_ERD.png)

---

## 4. Slowly changing dimension decisions

| Dimension | Attribute(s) | Type | Reasoning |
|---|---|---|---|
| `dim_customer` | `customer_id` | 0 | Natural key, identifies the customer across every version |
| `dim_customer` | `first_name`, `last_name`, `email`, `phone` | 1 | Corrections overwrite; no revenue analysis depends on an old spelling or email |
| `dim_customer` | **`zip`, `city`, `state`** | **2** | If a customer moves, past orders must stay credited to the old city. Otherwise regional shares, such as Austin's 19.4% of sales, would be rewritten on every move. |
| `dim_customer` | **`loyalty_tier`** | **2** | Tier history is what allows a before/after comparison when a customer is upgraded. Tier does not track spending today, so measuring the effect of upgrades matters. |
| `dim_customer` | `signup_date` | 0 | Immutable. Kept as recorded even though it is unreliable (issue 9). |
| `dim_restaurant` | all descriptive attributes | 1 | A relocation appears in the source as a new listing with a new `restaurant_id`, so changes on an existing listing are corrections |
| `dim_restaurant` | `commission_rate`, `is_active` | 1 | No commission measure is modeled yet. This becomes Type 2 if commission revenue is added. |
| `dim_menu_item` | all, including `base_price` | 1 | The price actually charged is stored on each fact row as `unit_price`, so price history already lives in the fact |
| `dim_driver` | `driver_status` and descriptive attributes | 1 | The source holds only current status, so there is no history to rebuild. My Milestone 2 prediction of Type 2 was revised for this reason. |
| `dim_driver` | `hire_date` | 0 | Immutable, though unreliable (issue 10) |
| `dim_date`, `dim_order_profile` | all | 0 | Calendar facts and fixed combinations never change |

### How Type 2 is implemented

- `snapshots/snap_customers.sql` uses the **check strategy** on `zip`, `city`, `state`, `loyalty_tier`. The timestamp strategy was not possible because `fp_customers` has no reliable `updated_at` column.
- `dim_customer` reads the snapshot and renames `dbt_valid_from` / `dbt_valid_to` to `effective_date` / `expiration_date`. Open versions get `9999-12-31` and `is_current = 'Y'`. The surrogate key is `FARM_FINGERPRINT(dbt_scd_id)`.
- **The first version is back-dated to 1900-01-01.** The snapshot was first taken in 2026, but orders run from 2024 to 2025, and `signup_date` is later than many orders. Neither date can therefore mark the start of a customer's history.
- `fct_order_lines` and `fct_orders` attach the version valid on the order date through a **point-in-time join**: `order_date >= effective_date AND order_date < expiration_date`.

---

## 5. dbt pipeline and DAG

### 5.1 Layers

| Layer | Models | Materialization | Dataset created |
|---|---|---|---|
| Staging | `stg_order_lines`, `stg_customers`, `stg_restaurants`, `stg_menu_items`, `stg_drivers` | view | `metroeats_staging` |
| Intermediate | `int_orders` (one row per order) | view | `metroeats_intermediate` |
| Snapshot | `snap_customers` | snapshot table | `metroeats_snapshots` |
| Marts | 2 facts + 6 dimensions | table | `metroeats_marts` |

Staging models use `{{ source() }}` and every downstream model uses `{{ ref() }}`, so no table name is hard-coded.

### 5.2 Where each data-quality issue is handled

| Issue (Section 2) | Handling | Model |
|---|---|---|
| 1. Duplicate lines | `SELECT DISTINCT` (5,011 → 5,009) | `stg_order_lines` |
| 2. `quantity = 99` | Kept and flagged `is_quantity_outlier`; excluded via `is_reportable_sale` | `stg_order_lines`, `fct_order_lines` |
| 3, 4. Status / payment casing | `LOWER(TRIM())`, guarded by `accepted_values` tests | `stg_order_lines` |
| 5. Category spellings | Category taken from the clean menu master | `stg_menu_items` |
| 6. Customer 5's second city | Customer attributes come from `fp_customers` only | `stg_customers` |
| 7. Leading-zero ZIPs | `LPAD(CAST(zip AS STRING), 5, '0')` | `stg_customers`, `stg_restaurants` |
| 8. Repeated tip | Collapsed to one value per order | `int_orders`, `fct_orders` |
| 12. Duplicate listings | Casing repaired; flagged `is_duplicate_listing` | `stg_restaurants` |

`SAFE_CAST` is used for every type conversion, so the models work whether BigQuery auto-detected a column as text or as a number.

### 5.3 DAG

![dbt lineage graph (DAG)](docs/images/Mishra_ProjectMilestone3_DAG.png)

To view the live, interactive DAG:

```bash
dbt docs generate
dbt docs serve
```

The graph flows from 5 green source nodes → 5 staging views → `snap_customers` and `int_orders` → 8 mart tables → 5 custom tests.

---

## 6. Testing strategy

There are 70 tests in total. Every tested column has a description in `staging.yml`, `intermediate.yml` or `marts.yml` explaining why the test matters for MetroEats. Each custom test is annotated in `tests/tests.yml` and opens with a comment block giving its business reason.

| Test type | Count | What it protects |
|---|---|---|
| `unique` | 13 | Primary keys of both facts and all six dimensions; natural keys in staging. A duplicate dimension key would cause fan-out and double-count sales. |
| `not_null` | 33 | Every fact foreign key, `is_reportable_sale`, status, quantity. A NULL `customer_key` would mean a gap in the Type 2 date ranges, and the order would silently drop out of regional reports. |
| `accepted_values` | 7 | `order_status`, `payment_method`, `loyalty_tier`, `item_category`, `driver_status`, `is_current`. A new status such as "refunded" stops the build instead of disappearing from revenue. |
| `relationships` | 12 | All 11 fact → dimension foreign keys, plus `fct_order_lines.order_id` → `fct_orders` |
| Custom SQL | 5 | See below |

### Custom business-rule tests (`tests/`)

| Test | Fails when |
|---|---|
| `assert_line_amounts_are_valid` | Quantity or price is zero or negative, a discount exceeds its line, or an amount disagrees with the source `line_total` |
| `assert_tips_counted_once` | The tip total in `fct_orders` differs from a one-line-per-order recomputation. This guards against the $11,160.50 vs $5,803.00 double-count. |
| `assert_one_current_version_per_customer` | A customer has zero or two current versions, or versions overlap. Either would let one order match two customer rows. |
| `assert_fact_reconciles_to_staging` | Row count or gross sales differ between staging and the fact table. This catches fan-out or lost rows that key tests can miss. |
| `assert_order_attributes_consistent` | Customer, restaurant, driver, payment, status, date or tip differ within one order, which would invalidate the order grain of `fct_orders` |

**Latest result:** `dbt test`: PASS=70 WARN=0 ERROR=0.

---

## 7. Dashboard

**Tool:** Power BI Desktop · **File:** `dashboard/MetroEats_Dashboard.pbix`
**Connection:** Google BigQuery connector, **Import** mode, reading only the 8 tables in `aly6600-509804.metroeats_marts`. No raw `final_project`, staging or snapshot table is loaded.

### Semantic model

- **11 single-direction, many-to-one relationships:** `fct_order_lines` to all 6 dimensions, and `fct_orders` to every dimension except `dim_menu_item`. The two facts are **not** related to each other. They share conformed dimensions, so one filter on cuisine, tier or quarter filters both (drill-across).
- **Measures** live in a `_Measures` table, written in DAX:

| Measure | Definition | Value (all data) |
|---|---|---|
| Net Sales | `SUM(fct_order_lines[net_line_amount])` where `is_reportable_sale` | $81,744.20 |
| Gross Sales | `SUM(fct_order_lines[gross_line_amount])` where `is_reportable_sale` | $86,168.20 |
| Delivered Orders | `DISTINCTCOUNT(fct_order_lines[order_id])` where `is_reportable_sale` | 2,291 |
| Avg Basket | Net Sales ÷ Delivered Orders | $35.68 |
| Delivered Tips | `SUM(fct_orders[tip_amount])` where `dim_order_profile[is_delivered]` | $5,803.00 |
| Cancellation Rate | Cancelled orders ÷ all orders, from `fct_orders` | 11.42% |
| Active Customers | `DISTINCTCOUNT(dim_customer[customer_id])` on reportable lines | |
| Net Sales per Customer | Net Sales ÷ Active Customers | |
| % of Cuisine Sales | Net Sales ÷ Net Sales for the same cuisine | |
| Net Sales 3M Avg | Average of Net Sales over the current and two previous months | |

The KPI values match the Milestone 3 verification query (Section 9, Step 6) to the cent.

### Page layout

One page, **MetroEats Marketplace Overview**, with a filter panel on the left.

| View | Business question | Visual | Fields |
|---|---|---|---|
| KPI cards | How is the marketplace performing overall? | 5 cards | Net Sales, Delivered Orders, Avg Basket, Delivered Tips, Cancellation Rate |
| View 1 | Is demand growing, falling or stable? | Line chart | X: `dim_date[year_month]`; Y: Net Sales, Net Sales 3M Avg; visual filter: Jan 2024 to Jan 2025 |
| View 2 | Which customer cities drive revenue? | Bar chart | Y: `dim_customer[city]`; X: Net Sales; top city highlighted |
| View 3 | Which cuisines and restaurants sell the most? | Treemap | Category: `dim_restaurant[cuisine]`; Details: `dim_restaurant[restaurant_name]`; Values: Net Sales |
| Key insight | What should MetroEats act on? | Text box | — |

**Interactive filters:** a filter panel on the left with dropdown slicers on `dim_restaurant[cuisine]`, `dim_customer[loyalty_tier]` and `dim_date[quarter_name]`. Each slicer filters every card and chart. Because both fact tables share the conformed dimensions, a cuisine filter also changes Delivered Tips from `fct_orders` (drill-across). Clicking a bar or treemap box cross-filters the other visuals.

**Highlighted insight:** Austin brings in the most sales (19.4%) because it has the most customers (40 of 200), but each Austin customer spends less than average ($396 vs $409). Seattle ($465) and Miami ($460) customers spend the most each. August is the busiest month for orders (192). MetroEats should grow its customer base in high-spending cities such as Seattle and Miami, and work to raise spend per customer in Austin.

![MetroEats dashboard](docs/images/MetroEats_Dashboard.png)

A PDF export of the dashboard is in `docs/images/MetroEats_Dashboard.pdf`.
### Measure rules

- Sales measures use only reportable lines (`is_reportable_sale = TRUE`): delivered orders with quantity ≠ 99.
- Tips always come from `fct_orders`, never from the line fact, so each tip is counted once.
- Customers are counted by `customer_id`, not `customer_key`, so Type 2 versions do not inflate counts.
- The trend chart stops at January 2025, because February 2025 is a partial month.

---

## 8. Assumptions and limitations

**Assumptions**

- **Reportable sale** means a delivered order and a line where quantity ≠ 99. Cancelled orders and the 62 outlier lines stay in the facts but are filtered out of revenue. Of the 2,303 delivered orders, 12 contain only quantity-99 lines, so 2,291 orders count as reportable.
- **Gross sales** = `unit_price × quantity`. **Net sales** = gross − discount, with a missing discount treated as $0.
- A missing tip is stored as NULL, not $0, and flagged with `is_tip_recorded = FALSE`. 415 of 2,303 delivered orders have no recorded tip.
- The customer master (`fp_customers`) is the source of truth for customer attributes. Conflicting values on `fp_orders` are ignored.

**Limitations**

- **Type 2 history has not been exercised live.** The BigQuery Sandbox blocks the `MERGE` statement that a second `dbt snapshot` run needs. Every customer therefore currently has exactly one version. The change logic is scripted (Part C of the Milestone 3 `.sql` file) but was not executed. In a billed BigQuery project, running `dbt snapshot` again after a source change would create the second version.
- **First versions are back-dated to 1900-01-01.** This is a modeling assumption: every historical order is assumed to belong to the customer's first recorded state.
- **`signup_date` and `hire_date` are unreliable** (issues 9 and 10). They are kept as recorded and should not be used to calculate tenure.
- **Menu items cannot be placed under a restaurant**, because the `restaurant_id` on the menu master contradicts the orders (issue 11). Item analysis is therefore platform-wide.
- **One near-duplicate line is kept.** Order 101898 has two lines that differ only in "Drink" vs "drink". Deduplication runs before casing is fixed, so both lines survive. This was kept deliberately so totals match Milestone 2.
- **Restaurants and drivers have no history.** `commission_rate` and `driver_status` reflect only current values.
- **Partial final month.** The data ends on February 4, 2025.
- **No incremental models.** The data is small (about 5k lines), so every run rebuilds the marts in full.
- **The dashboard holds an imported copy of the data.** After `dbt run`, click **Refresh** in Power BI to load the latest marts.
- **`dim_date` is not marked as a date table in Power BI.** The 3-month average is written so it does not depend on Power BI time-intelligence settings.
- **The trend chart's month filter is fixed** to January 2024 – January 2025. If new data is loaded, that visual filter must be updated.

---

## 9. Setup instructions

### Prerequisites

- Python 3.9 or later
- A Google Cloud project with BigQuery enabled (the Sandbox works, with the snapshot caveat below)
- [Google Cloud CLI](https://cloud.google.com/sdk/docs/install) (`gcloud`)
- Git

### Step 1: Clone and install dbt

```bash
git clone https://github.com/NikitaMishra-Analytics/metroeats_dbt.git
cd metroeats_dbt

python -m venv .venv
# macOS/Linux:  source .venv/bin/activate
# Windows:      .venv\Scripts\activate

pip install dbt-core dbt-bigquery
dbt --version   # built and tested with dbt-core 1.12.7, dbt-bigquery 1.12.4 (1.10+ required)
```

### Step 2: Load the raw data into BigQuery

1. In the BigQuery console, create a dataset named `final_project` in location **US**.
2. Download the five course CSVs (`fp_orders.csv`, `fp_customers.csv`, `fp_restaurants.csv`, `fp_menu_items.csv`, `fp_drivers.csv`) from the ALY 6600 Canvas course (Final Project dataset). They are not stored in this repository because the dataset belongs to the course. Upload each CSV as a table. Use auto-detected schema and set header rows to skip to 1:

   | CSV | Table name |
   |---|---|
   | `fp_orders.csv` | `fp_orders` |
   | `fp_customers.csv` | `fp_customers` |
   | `fp_restaurants.csv` | `fp_restaurants` |
   | `fp_menu_items.csv` | `fp_meny_items`, *or* name it `fp_menu_items` and change the `identifier:` in `models/staging/_sources.yml` |
   | `fp_drivers.csv` | `fp_drivers` |

### Step 3: Point the project at your GCP project

If your project ID is not `aly6600-509804`:

- In `models/staging/_sources.yml`, change `database: aly6600-509804` to your project ID.
- In the profile (next step), change `project:` to your project ID.

### Step 4: Configure the dbt profile

```bash
gcloud auth application-default login
```

Copy the block from `profiles.yml.example` into `~/.dbt/profiles.yml` (Windows: `C:\Users\<you>\.dbt\profiles.yml`). Then confirm the connection:

```bash
dbt debug
```

### Step 5: Build the pipeline (first run)

`dim_customer` reads the snapshot, and the snapshot reads `stg_customers`, so the first run must follow this order:

```bash
dbt run --select staging
dbt snapshot
dbt run
dbt test
```

`dbt build` does the same in one command because it follows the DAG. After the first run, `dbt run` and `dbt test` can be run on their own.

> **BigQuery Sandbox:** run `dbt snapshot` only once. A second run uses `MERGE`, which the Sandbox blocks. To rebuild the snapshot from scratch, drop `metroeats_snapshots.snap_customers` first.

### Step 6: Verify the build

Run this in BigQuery. It should return **2,291 · 86168.20 · 81744.20 · 5803.00**.

```sql
SELECT
  (SELECT COUNT(DISTINCT order_id)
     FROM `aly6600-509804.metroeats_marts.fct_order_lines`
    WHERE is_reportable_sale)                                  AS reportable_orders,
  (SELECT ROUND(SUM(gross_line_amount), 2)
     FROM `aly6600-509804.metroeats_marts.fct_order_lines`
    WHERE is_reportable_sale)                                  AS reportable_gross_sales,
  (SELECT ROUND(SUM(net_line_amount), 2)
     FROM `aly6600-509804.metroeats_marts.fct_order_lines`
    WHERE is_reportable_sale)                                  AS reportable_net_sales,
  (SELECT ROUND(SUM(f.tip_amount), 2)
     FROM `aly6600-509804.metroeats_marts.fct_orders` AS f
     JOIN `aly6600-509804.metroeats_marts.dim_order_profile` AS p
       ON f.order_profile_key = p.order_profile_key
    WHERE p.is_delivered)                                      AS delivered_tips;
```

### Step 7: Open the dashboard

1. Install **Power BI Desktop** (free, Windows only, from the Microsoft Store).
2. Open `dashboard/MetroEats_Dashboard.pbix`.
3. When asked, sign in to Google with an account that can read the BigQuery project.
4. If your project ID is not `aly6600-509804`, go to **Home → Transform data → Data source settings**, select the BigQuery source and point it at your project.
5. Click **Home → Refresh**. The Net Sales card should show **$81.74K**, and Delivered Orders should show 2,291.

---

## 10. Repository structure

```
metroeats_dbt/
├── dbt_project.yml              # layer configs: staging/intermediate = view, marts = table
├── profiles.yml.example         # BigQuery profile template (real profiles.yml is git-ignored)
├── models/
│   ├── staging/
│   │   ├── _sources.yml         # 5 raw sources (metroeats_raw)
│   │   ├── staging.yml          # column docs + tests
│   │   └── stg_*.sql            # 5 staging views
│   ├── intermediate/
│   │   ├── intermediate.yml
│   │   └── int_orders.sql       # lines rolled up to one row per order
│   └── marts/
│       ├── marts.yml            # column docs + tests for facts and dims
│       ├── fct_order_lines.sql
│       ├── fct_orders.sql
│       └── dim_*.sql            # 6 dimensions
├── snapshots/
│   └── snap_customers.sql       # SCD Type 2, check strategy
├── tests/
│   ├── tests.yml                # annotations for custom tests
│   └── assert_*.sql             # 5 custom business-rule tests
├── dashboard/
│   └── MetroEats_Dashboard.pbix  # Power BI dashboard (1 page) on metroeats_marts
└── docs/
    └── images/                  # ERD, DAG, dashboard screenshots and PDF 
```

---

## 11. Project history

| Milestone | Focus | Key outcome |
|---|---|---|
| 1 | Profiling + 3NF normalization | 7 tables. Found duplicates, the quantity = 99 outliers, casing issues and customer 5's two cities. |
| 2 | Analytical SQL + 3NF vs flat comparison | 9 queries; exposed the tip double-count ($11,160.50 vs $5,803.00) and that loyalty tier doesn't track spending |
| 3 | Star schema + dbt + window functions | This pipeline; 70 passing tests; reproduces Milestone 2 totals with one filter |
| 4 | Dashboard + documentation + defense | One-page Power BI dashboard on the marts (Section 7); this README |

## References

- Kimball, R., & Ross, M. (2013). *The data warehouse toolkit: The definitive guide to dimensional modeling* (3rd ed.). Wiley.
- dbt Labs. (n.d.). *Snapshots*. https://docs.getdbt.com/docs/build/snapshots
- Google Cloud. (n.d.). *BigQuery documentation*. https://cloud.google.com/bigquery/docs
