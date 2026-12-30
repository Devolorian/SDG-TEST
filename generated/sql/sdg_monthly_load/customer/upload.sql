PUT 'file:///opt/airflow/landing/{{ params.period }}/customer.csv' @SDG_DEV.RAW.LANDING/{{ params.period }} AUTO_COMPRESS = FALSE OVERWRITE = TRUE
