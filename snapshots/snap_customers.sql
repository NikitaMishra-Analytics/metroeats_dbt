{% snapshot snap_customers %}

{#
    SCD Type 2 snapshot of the customer master.
    Strategy: CHECK. fp_customers has no reliable updated_at column, so dbt
    compares the tracked columns on every run and opens a new version when
    any of them changes:
      - zip, city, state : where the customer lived when each order was placed
                           (regional revenue, Milestone 2 Query 5)
      - loyalty_tier     : which tier the customer held when they ordered
                           (tier analysis, Milestone 2 Queries 3 and 8)
    Name, email, phone and signup_date are NOT tracked; dim_customer treats
    them as Type 1 / Type 0 and takes them from stg_customers.
#}

{{
    config(
        target_schema='metroeats_snapshots',
        unique_key='customer_id',
        strategy='check',
        check_cols=['zip', 'city', 'state', 'loyalty_tier']
    )
}}

SELECT
    customer_id,
    zip,
    city,
    state,
    loyalty_tier
FROM {{ ref('stg_customers') }}

{% endsnapshot %}
