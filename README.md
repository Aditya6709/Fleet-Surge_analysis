# Fleet Streaming Platform

A containerized, real-time data pipeline for fleet applications built using **Kafka, Spark Streaming, MySQL, Redis, and an API with a frontend**.

The project simulates fleet activity, processes events in real time, stores the results, and displays them on a dashboard.

## 🛠️ Tech Stack

- **Docker Compose** — Runs the services in containers.
- **Apache Kafka** — Receives and distributes fleet events.
- **Apache Spark Streaming** — Processes incoming events.
- **MySQL** — Stores processed data.
- **Redis** — Caches data for faster API responses.
- **API Service** — Fetches data from MySQL and Redis.
- **Frontend** — Displays the data on a dashboard.

## 🏗️ Architecture

The project contains 7 services working together:

1. **Producer:** Generates fleet events and sends them to Kafka.
2. **Kafka:** Receives events and distributes them across its partitions. It runs as a two-node KRaft cluster.
3. **Spark Streaming:** Reads events from Kafka and processes them continuously.
4. **MySQL:** Stores the data for long-term use.
5. **Redis:** Helps the API serve cached data faster.
6. **API:** Connects the database and cache to the frontend.
7. **Frontend:** Displays the data and refreshes it every 5 seconds.

### Data Flow

`Producer → Kafka → Spark Streaming → MySQL → API → Frontend`

Redis works alongside the API to provide caching.

## 📦 Persistent Storage

Docker volumes preserve important data even when containers are recreated.

| Volume | Purpose |
|---|---|
| `kafka1_data` | Stores Kafka node 1 data |
| `kafka2_data` | Stores Kafka node 2 data |
| `spark_checkpoint` | Stores Spark streaming checkpoint information |
| `mysql_data` | Stores MySQL database data |

## 🚀 How to Run the Project

### 1. Start the backend services

Open a terminal in the directory containing your `docker-compose.yml` file.

Build and start all the services:

```bash
docker compose up --build -d
```

This starts Kafka, Spark Streaming, MySQL, Redis, the producer, and the API.

To check whether the containers are running:

```bash
docker compose ps
```

### 2. Start the frontend

Open a **separate terminal** and navigate to the frontend folder:

```bash
cd frontend
npm install
npm start
```

Run `npm install` only when setting up the frontend or when its dependencies need to be installed.

Once the frontend starts, open the local URL shown in your terminal. It will typically be:

`http://localhost:3000`

The frontend polls the API every 5 seconds to display updated data.

### 3. View the MySQL database

You can use MySQL Workbench to connect to the database.

- **Hostname:** `127.0.0.1`
- **Port:** `3306`
- **Username:** `root`
- **Password:** The password configured in your Docker Compose file

Select the `fleet_surge` database and run:

```sql
USE fleet_surge;
SHOW TABLES;
```

To view the data in a table:

```sql
SELECT * FROM your_table_name;
```

Replace `your_table_name` with the actual table name returned by `SHOW TABLES;`.

### 4. Stop the project

Stop the Docker containers:

```bash
docker compose down
```

To start the project again later, run:

```bash
docker compose up -d
```

You may also need to restart the frontend separately with `npm start` in the `frontend` folder.

**Warning:** The following command deletes the named Docker volumes and their stored data:

```bash
docker compose down -v
```

Use it only when you intentionally want to reset the persisted data.

## 🔌 Available Ports

| Service | Port |
|---|---:|
| Kafka node 1 | `9092` |
| Kafka node 2 | `9094` |
| MySQL | `3306` |
| Redis | `6379` |
| Frontend | `3000` |

## 📝 Notes

- Make sure Docker Desktop is running before starting the backend.
- The frontend is started separately using `npm start`.
- The Kafka cluster has two nodes, four partitions, and a replication factor of two, as configured in this project.
- Spark checkpoints help it track streaming progress and recover from failures.
- Exact API endpoints and database table names depend on the implementation in the repository.

---

**Fleet Streaming Platform** — A real-time, containerized data pipeline built with Docker Compose, Kafka, Spark Streaming, MySQL, and Redis.
