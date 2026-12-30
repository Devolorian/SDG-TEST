PUT 'file:///opt/airflow/landing/{{ params.period }}/orders.csv' @SDG_DEV.RAW.LANDING/{{ params.period }} AUTO_COMPRESS = FALSE OVERWRITE = TRUE
