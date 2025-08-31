# TV Watch Events Analytics with Flink, Kafka, and Iceberg

This project sets up a streaming data pipeline using:

- **Apache Kafka** for event ingestion
- **Apache Flink** for real-time stream processing
- **Apache Iceberg** for lakehouse-style storage

---

## 🔧 Components

### ✅ Kafka Topic
- `tv_watch_events`: receives user watch events in JSON format

### ✅ Flink Job
- Reads from `tv_watch_events` Kafka topic
- Writes to Iceberg table `watch_events` in catalog `local_iceberg`

---

## ✅ To Run (PyFlink/SQL CLI)

1. Start services:
```bash
   docker-compose up -d
```

2. Send test kafka event
```bash
    python3 data_generation/watch_event_generator.py
```

3. SQL client
```bash
    ./bin/sql-client.sh embedded
```

## ⚠️ Known Issues
- SQL CLI cannot persist checkpoint configs.
- PyFlink jobs are not visible in Flink UI unless explicitly submitted.
- Iceberg JAR version conflicts may cause runtime exceptions.

## 🔜 Next Steps
- Migrate to Scala-based Flink streaming job for better control.
- Package as fat JAR with connectors.
- Deploy via flink run to show in Flink UI and enable full checkpointing.

## 📂 Warehouse Path
Iceberg tables are written to: file:///opt/warehouse or /iceberg/warehouse. Make sure the path is writable and mounted if using Docker.

