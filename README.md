# Crypto Streaming Pipeline

Crypto prices and news, collected non-stop, stored on a three node cluster and turned into dashboards.

Every 5 seconds the prices of 20 pairs come in from Binance. Every 30 seconds we check 21 crypto news feeds. Kafka receives everything, Cassandra keeps it, Spark does the maths and Tableau shows the result.

School project made by a team of four during my MSc at Epitech (2025). It ran on Google Cloud: three VMs for the cluster and one to monitor it.

## How it works

```mermaid
flowchart LR
    A[Binance API] --> K[Kafka]
    B[News feeds] --> K
    G[Load generator] -.-> K
    K -->|Kafka Connect| R[(Cassandra<br/>ks_raw)]
    R --> S[Spark jobs]
    S --> C[(Cassandra<br/>ks_curated)]
    C --> T[Tableau]
```

Who does what on each machine:

| VM | Kafka | Connect | Cassandra | Spark | Monitoring |
|----|--------|------------|--------------|------------|--------------|
| **VM1** | ✔ Broker + Controller | ✔ Worker | ✔ Node | ✔ Master + Worker + History | — |
| **VM2** | ✔ Broker | ✔ Worker | ✔ Node | ✔ Worker | — |
| **VM3** | ✔ Broker | ✔ Worker | ✔ Node | ✔ Worker | — |
| **VM4** | — | — | — | — | ✔ Prometheus + Grafana |

VM1 is the main one, and also has the web interfaces. VM4 watches the others: Prometheus reads their metrics every 15 seconds, and a Grafana dashboard shows if a machine is down, if a Kafka partition is missing a copy, or if Cassandra cannot keep up.

- **Kafka** takes the data as it arrives, so nothing is lost if the database is slow.
- **Kafka Connect** copies the topics to Cassandra with a config file, no code to maintain.
- **Cassandra** handles a lot of writes. Each row is kept on the three nodes.
- **Spark** reads the raw tables and writes clean ones. The raw data stays untouched, so a job can be fixed and run again.

With the load generator, we pushed up to 7 million messages through Kafka.

## What it computes

| Job | Result |
|---|---|
| `moving_average.py` | 10 minute moving average of each price |
| `tick_returns.py` | price change from one minute to the next |
| `hourly_ohlc.py` | open, high, low and close price of each hour |
| `news_sentiment.py` | score of each article from -1 (negative) to 1 (positive), with VADER |

A few views from the Tableau dashboard, with data from November 2025.

Bitcoin price:

![Bitcoin price over one day](docs/bitcoin-price.png)

Price change per hour for nine pairs, green when it goes up. The white gaps are periods without data:

![Hourly price change for nine pairs](docs/hourly-returns.png)

Average news sentiment, hour by hour:

![Average news sentiment over ten days](docs/news-sentiment.png)

## Run it

You need four Linux VMs on the same private network, with Docker and this repository on each one. The cluster works without VM4, you only lose the monitoring.

**1. Prepare each VM**

```bash
sudo mkdir -p /data/{kafka,cassandra,spark-events}
sudo chown 1000 /data/kafka
sudo chown 185 /data/spark-events

cd cluster
cp .env.example .env
```

Fill in `.env`. `CLUSTER_ID` must be the same everywhere, create it once with:

```bash
docker run --rm apache/kafka:3.9.1 /opt/kafka/bin/kafka-storage.sh random-uuid
```

**2. Start the cluster**

```bash
docker compose -f main.yml up -d --build    # on VM1
docker compose -f node.yml up -d --build    # on VM2 and VM3
docker compose -f monitoring.yml up -d      # on VM4
```

Cassandra nodes have to join one at a time. Wait until `docker exec cassandra nodetool status` shows a node as `UN` before starting the next VM.

**3. Create the topics, tables and connectors**, from the main VM:

```bash
bash setup.sh
```

**4. Start collecting**, from any VM:

```bash
cd ../producers
docker compose --env-file ../cluster/.env up -d --build
```

Add `--profile load` before `up` to start the load generator too.

**5. Run a job**, from the main VM:

```bash
cd ../jobs
bash submit.sh moving_average.py
```

You can put these commands in a crontab to refresh the dashboards. Then connect Tableau to the `ks_curated` tables.

| Interface | Address |
|---|---|
| Kafka UI | `http://<main VM>:8080` |
| Cassandra UI | `http://<main VM>:3031` |
| Spark | `http://<main VM>:8085` |
| Spark history | `http://<main VM>:18080` |
| Grafana | `http://<VM4>:3000`, user `admin` |
| Prometheus | `http://<VM4>:9090` |

## Good to know

- There is no login on Kafka, Cassandra, Spark and Prometheus. Keep the ports closed to the internet.
- There is only one Kafka controller. If the main VM goes down, the data is safe but the cluster has to wait for it.
- Each job reads the whole raw table again. That was fine for a few days of data, not for a year.
- VADER was made for social media posts, so it misses some finance vocabulary.
- I cleaned up the code after the project: one config file instead of IPs everywhere, and a fix for the open and close prices, which were not always the first and last of the hour. The monitoring files had not been saved, so they were written again. This version was tested piece by piece on one computer, not on a new cluster.

## Files

```
cluster/      Docker services, Cassandra tables, connectors, monitoring
producers/    news, prices and load generator
jobs/         Spark jobs
```
