PUT 'file:///opt/airflow/landing/{{ params.period }}/customer.csv' @SDG_DEV.RAW_TPCH.LANDING/{{ params.period }} AUTO_COMPRESS = FALSE OVERWRITE = TRUE
