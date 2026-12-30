-- Calendar for whole years, wide enough for every order, shipping, delivery and snapshot date.
{{ config(materialized='table', schema='MART', tags=['sdg_monthly_load', 'mart']) }}

{% call with_audit_columns(['DATE_DAY']) %}
WITH RECURSIVE used AS (
  SELECT O_ORDERDATE AS D FROM {{ ref('sat_order') }}
  UNION ALL SELECT L_SHIPDATE FROM {{ ref('sat_order_line') }}
  UNION ALL SELECT L_COMMITDATE FROM {{ ref('sat_order_line') }}
  UNION ALL SELECT L_RECEIPTDATE FROM {{ ref('sat_order_line') }}
  UNION ALL SELECT AS_OF_DATE FROM {{ ref('as_of_month') }}
),
bounds AS (
  SELECT DATE_TRUNC('YEAR', MIN(D))::DATE AS FIRST_DATE, DATEADD(DAY, -1, DATEADD(YEAR, 1, DATE_TRUNC('YEAR', MAX(D))))::DATE AS LAST_DATE
  FROM used
),
days AS (
  SELECT FIRST_DATE AS DATE_DAY, LAST_DATE FROM bounds
  UNION ALL
  SELECT DATEADD(DAY, 1, DATE_DAY)::DATE, LAST_DATE FROM days WHERE DATE_DAY < LAST_DATE
)
SELECT
  DATE_DAY,
  YEAR(DATE_DAY) AS YEAR_NUMBER,
  QUARTER(DATE_DAY) AS QUARTER_NUMBER,
  MONTH(DATE_DAY) AS MONTH_NUMBER,
  TO_CHAR(DATE_DAY, 'YYYY-MM') AS YEAR_MONTH,
  DATE_TRUNC('MONTH', DATE_DAY)::DATE AS MONTH_START,
  DAYOFWEEKISO(DATE_DAY) AS WEEKDAY_NUMBER,
  DAYOFWEEKISO(DATE_DAY) >= 6 AS IS_WEEKEND
FROM days
{% endcall %}
