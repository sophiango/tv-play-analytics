from pyflink.datastream import StreamExecutionEnvironment
from pyflink.table import StreamTableEnvironment, EnvironmentSettings
import time

# Set up Flink environments
env = StreamExecutionEnvironment.create_remote_environment(
    host='jobmanager',  # container name in docker-compose
    port=8081,
    jar_files=["file:///opt/flink/lib/*"]
)
env.set_parallelism(1)
env.enable_checkpointing(10000)
settings = EnvironmentSettings.new_instance().in_streaming_mode().build()
table_env = StreamTableEnvironment.create(env, environment_settings=settings)

# Create Iceberg catalog
table_env.execute_sql("""
CREATE CATALOG local_iceberg WITH (
  'type' = 'iceberg',
  'catalog-type' = 'hadoop',
  'warehouse' = 'file:///opt/warehouse',
  'property-version' = '1'
)
""")

# Use the Iceberg catalog and TV database
table_env.execute_sql("USE CATALOG local_iceberg")
table_env.execute_sql("CREATE DATABASE IF NOT EXISTS tv")
table_env.execute_sql("USE tv")

# Define Kafka source
table_env.execute_sql("""
CREATE TABLE IF NOT EXISTS kafka_watch_events (
  user_id INT,
  show_id INT,
  event_time TIMESTAMP(3),
  duration_sec INT,
  device STRING
) WITH (
  'connector' = 'kafka',
  'topic' = 'tv_watch_events',
  'properties.bootstrap.servers' = 'kafka:29092',
  'scan.startup.mode' = 'earliest-offset',
  'format' = 'json',
  'json.timestamp-format.standard' = 'ISO-8601'
)
""")

# Define Iceberg sink
table_env.execute_sql("""
CREATE TABLE IF NOT EXISTS watch_events (
  user_id INT,
  show_id INT,
  event_time TIMESTAMP(3),
  duration_sec INT,
  device STRING
) WITH (
  'format-version' = '2',
  'write.format.default' = 'parquet'
)
""")

# Insert into Iceberg from Kafka stream — THIS STARTS THE STREAMING JOB
print("Submitting streaming job to Flink cluster...")

print(table_env.explain_sql("SELECT * FROM kafka_watch_events"))

result = table_env.execute_sql("""
INSERT INTO watch_events
SELECT * FROM kafka_watch_events
""")

job_client = result.get_job_client()

print("Submitted streaming job:", job_client.get_job_id())

# 🔁 Keep the job alive
print("Keeping job alive... Press Ctrl+C to stop.")
try:
    while True:
        time.sleep(60)
except KeyboardInterrupt:
    print("Shutting down...")
