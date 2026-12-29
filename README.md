# Live Sales Pipeline

A near-real-time data pipeline: fake orders go into Kafka, Spark cleans them, and a Streamlit dashboard shows sales.

## Status
Core pipeline complete and running in GitHub Codespaces.
Not included yet: Airflow, AWS, Grafana, automated tests.

## Flow
producer.py -> Kafka (topic `orders`) -> cleaner.py (Spark) -> Parquet files -> dashboard.py

## Files
| File | Job |
|---|---|
| docker-compose.yml | Starts one Kafka server |
| producer.py | Creates one order per second, about 5% with a bad price |
| cleaner.py | Removes duplicates and separates bad prices |
| dashboard.py | Shows order count and sales, refreshing every 10 seconds |
| requirements.txt | Python library for Kafka |

## Run it
Terminal 1:

    docker compose up -d
    pip install -r requirements.txt
    python producer.py

Terminal 2:

    docker run --rm -it --user root --network container:kafka -v "$PWD":/app -w /app apache/spark:3.5.3-python3 /opt/spark/bin/spark-submit --conf spark.jars.ivy=/tmp/.ivy2 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 cleaner.py

Terminal 3:

    pip install streamlit pandas pyarrow
    streamlit run dashboard.py

## Output
- data/clean: good orders
- data/bad: orders with price of zero or less
- data/checkpoint: where Spark got up to

## Limitations
- One Kafka server with no persistent volume, so removing the container loses its messages.
- If you recreate Kafka, delete data/checkpoint before restarting the cleaner.
- A retried Spark batch could save some rows twice.
