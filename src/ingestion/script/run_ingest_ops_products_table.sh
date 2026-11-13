
#!/bin/bash

START_DATE="2019-10-01"
END_DATE="2019-11-30"

PYTHON="/workspace/airflow/.venv/bin/python"
SCRIPT="/workspace/ingestion/ingest_ops_products_table.py"

current_date="$START_DATE"

while [[ "$current_date" < "$END_DATE" || "$current_date" == "$END_DATE" ]]; do
    echo "======================================"
    echo "Running ingestion for: $current_date"
    echo "======================================"

    "$PYTHON" "$SCRIPT" --ingest_date "$current_date"

    if [ $? -ne 0 ]; then
        echo "ERROR: Ingestion failed for $current_date"
        exit 1
    fi

    current_date=$(date -I -d "$current_date + 1 day")
done

echo "All ingestion jobs completed successfully!"

.\mc.exe mv --recursive local/bronze/customer-events local/bronze/ops/customer-events