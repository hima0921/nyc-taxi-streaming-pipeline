# Real-Time NYC Taxi Streaming Pipeline

Course project for CSE 511: Data Processing at Scale (Arizona State University).

## Summary

In this project I built a small streaming pipeline on a local Kubernetes cluster. A Python script reads NYC yellow taxi trips and sends each one to Kafka as a JSON message. Kafka Connect picks up the messages and writes them into a Neo4j graph database, where each taxi zone is a node and each trip is a relationship. Everything except the Python producer runs inside Minikube on my laptop.

## Architecture

```mermaid
flowchart LR
    PR["Python producer<br/>(on the host)"] -->|"kubectl port-forward<br/>localhost:9092"| K
    subgraph MK["Minikube cluster"]
        direction LR
        Z["ZooKeeper<br/>port 2181"]
        K["Kafka<br/>topic: nyc_taxicab_data"]
        KC["Kafka Connect<br/>Neo4j sink connector"]
        N[("Neo4j<br/>with GDS plugin")]
        K <-->|"metadata"| Z
        K -->|"kafka-service:29092"| KC
        KC -->|"neo4j-service:7687<br/>Cypher MERGE"| N
    end
```

## Tech stack

- Kubernetes on Minikube (Docker driver), with `kubectl` and Helm
- Windows with WSL2 Ubuntu
- Apache Kafka (`confluentinc/cp-kafka:7.3.3`)
- ZooKeeper (`confluentinc/cp-zookeeper:7.3.3`)
- Kafka Connect 7.3.3 with the Neo4j Kafka connector plugin
- Neo4j (official Helm chart) with the Graph Data Science (GDS) plugin
- Python with `confluent-kafka`
- Data: NYC TLC yellow taxi trip records (parquet)

## What I built

**1. A local Kubernetes cluster**

Minikube with the Docker driver, running on Windows through WSL2 Ubuntu. The cluster was limited to about 5 GB of memory and 4 CPUs on an 8 GB laptop, so I tuned Java heap sizes and resource limits to make all the services fit.

**2. Kubernetes manifests**

- **ZooKeeper:** a Deployment and a ClusterIP Service on port 2181.
- **Kafka:** a Deployment and a Service with two listeners:
  - an external listener at `localhost:9092` for clients outside the cluster (through `kubectl port-forward`)
  - an internal listener at `kafka-service:29092` for pods inside the cluster

  It is a single broker with replication factor 1 and topic auto-creation turned on.
- **Neo4j:** installed with the official Helm chart in standalone mode. The password, the GDS plugin, and small heap and page cache settings are all set through the Helm values.
- **Kafka Connect:** a Deployment running a Neo4j sink connector. It reads the `nyc_taxicab_data` topic and runs a Cypher `MERGE` for each JSON message.

**3. A Python producer**

A script using `confluent-kafka` that reads the parquet file, filters it to Bronx trips, and streams each trip to Kafka as a JSON message.

## How it works, step by step

1. Minikube starts the cluster, and the manifests and the Helm chart bring up ZooKeeper, Kafka, Neo4j, and Kafka Connect.
2. `kubectl port-forward` makes Kafka reachable from the host at `localhost:9092`.
3. The Python producer reads the parquet file and keeps only the Bronx trips.
4. It sends each trip as a JSON message to the `nyc_taxicab_data` topic.
5. Kafka stores the messages. ZooKeeper keeps Kafka's metadata.
6. Kafka Connect reads the topic from inside the cluster at `kafka-service:29092`.
7. For each message, the Neo4j sink connector runs a Cypher `MERGE` that creates the pickup and dropoff `Location` nodes and a `TRIP` relationship with distance and fare.
8. The data ends up in Neo4j, reached inside the cluster at `neo4j-service:7687`.

## Results

- 42 `Location` nodes
- 1,460 `TRIP` relationships

  This is fewer than the 1,530 relationships in my [graph analytics project](https://github.com/hima0921/nyc-taxi-graph-analytics) on the same data, because the connector uses `MERGE`, so identical trips are combined into one relationship.
- Verified end to end on a fresh deployment.
- Passed all the provided tests.

## Challenges I worked through

- **Docker permissions in WSL2.** Docker gave "permission denied" on `docker.sock` until my user was added to the `docker` group.
- **Only 8 GB of RAM.** I limited WSL2 to 6 GB with a `.wslconfig` file and lowered the Java heap sizes for Kafka, Neo4j, and Kafka Connect so all four services could run together.
- **Two Kafka listeners.** Clients outside the cluster (through port-forward) and pods inside the cluster have to reach Kafka at different addresses, so Kafka needed two advertised listeners.
- **Startup order.** The Kafka Connect pod sometimes restarted once on startup because it came up before the services it depends on were fully ready. Kubernetes restarted it, and it then registered the sink connector successfully.
- **Stale port-forwards.** After redeploying everything, my old `kubectl port-forward` sessions still pointed at deleted pods, so they had to be restarted.

## What I learned

- How Kubernetes Deployments, Services, and labels connect pods together, and how Helm simplifies installing complex apps.
- How Kafka works as a message queue between a producer and a consumer, including listeners and topics.
- How to debug services using pod status, logs, and port-forwarding.

## Screenshots

![All pods running](screenshots/01-pods-running.png)

![Kubernetes services](screenshots/02-services.png)

![Producer streaming trips to Kafka](screenshots/03-producer-output.png)

![Node and relationship counts in Neo4j](screenshots/04-graph-counts.png)

![Graph view in Neo4j Browser](screenshots/05-graph-view.png)

---

Code is not included because this was a graded course assignment.
