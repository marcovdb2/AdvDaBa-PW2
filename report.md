# Laboratory 2 – Diving deeper with Neo4j
## Advanced Databases – MSE HES-SO – Spring 2026

---

## Group information

| Field       | Value                        |
|-------------|------------------------------|
| Group ID    | `VanderbeAdvDaBa26`          |
| Student 1   | Marco van der Ben            |

---

## Solution overview

### Architecture

The solution is composed of two Docker containers, also deployed as Kubernetes workloads:

1. **Neo4j** (`neo4j:4.4.15-community`) — graph database storing the DBLP data.
2. **DBLP Loader** (Python 3.11) — streams the JSONL dataset line-by-line over HTTP,
   parses each record, and inserts batches into Neo4j via the Bolt driver.

### Graph model

| Element          | Description                                        |
|------------------|----------------------------------------------------|
| `:Article` node  | `_id` (unique), `title`                            |
| `:Author` node   | `_id` (unique), `name`                             |
| `-[:AUTHORED]->` | Author → Article                                  |
| `-[:CITES]->`    | Article → cited Article                           |

### Loading strategy

The loader streams the dataset line-by-line from
`http://vmrum.isc.heia-fr.ch/files/DBLP-Citation-network-V18.jsonl`
without ever storing it locally inside the container, as required.

Records are accumulated into batches of `BATCH_SIZE` (500) and flushed to Neo4j using
`UNWIND … MERGE` Cypher queries. A single pass through the file handles:

- Upserting `:Article` nodes (with `title`).
- Upserting `:Author` nodes and creating `-[:AUTHORED]->` relationships.
- Creating `-[:CITES]->` relationships, cited articles not yet seen are created as
  stubs and filled in when their full record is later encountered.

Uniqueness constraints on `Article._id` and `Author._id` are created before loading,
automatically creating indexes for fast `MERGE` lookups.

### Memory management (3 GB limit)

| Container | Heap max | Page cache | Total limit |
|-----------|----------|------------|-------------|
| Neo4j     | 1 500 m  | 1 g        | 3 Gi        |
| Loader    | —        | —          | 1 Gi        |

---

## Steps followed

1. Wrote `loader/main.py` (Python streaming loader) and its `Dockerfile` from scratch.
2. Configured `docker-compose.yml` for local testing with memory limits.
3. Tested locally against `test.jsonl` confirmed correct creation of `:Article`,
   `:Author`, `-[:AUTHORED]->` and `-[:CITES]->` nodes and relationships.
4. Built and pushed the loader Docker image to Docker Hub
   (`marcovanderbe/advdaba-loader:latest`).
5. Applied Kubernetes manifests (PVC → Deployment → Service → Job).
6. Observed loading performance issues and attempted several optimisations
   (see Performance issues section below).

---

## Local testing

Before deploying to Kubernetes, the solution was tested locally using `docker-compose up --build`
against the small test dataset (`test.jsonl`, 7 records) with `MAX_NODES=10000`.

![Local terminal output](images/local_terminal.png)

The 33 article nodes include 7 main articles from the file plus 26 stub nodes created
automatically for cited articles referenced but not yet seen in the dataset. This confirms
that the graph model and all four relationship types are correctly created.

The following graph was obtained by running `MATCH (n)-[r]->(m) RETURN n,r,m LIMIT 50`
in the Neo4j Browser, showing the article and author nodes along with their relationships.

![Local graph view](images/graph.png)

---

## Kubernetes deployment

| Field              | Value                                |
|--------------------|--------------------------------------|
| Namespace          | `vande-adv-daba-26`                  |
| Neo4j pod ID       | `neo4j-8f8798df5-qplxk`              |
| Loader pod ID      | `dblp-loader-q6kql`                  |
| Neo4j credentials  | user `neo4j` / password `test`       |

### Applying the manifests

```bash
NS=vande-adv-daba-26
kubectl apply -f k8s/neo4j-pvc.yaml        -n $NS
kubectl apply -f k8s/neo4j-deployment.yaml -n $NS
kubectl apply -f k8s/neo4j-service.yaml    -n $NS
kubectl apply -f k8s/loader-job.yaml       -n $NS
```

### Checking status

```bash
kubectl get pods -n vande-adv-daba-26
kubectl logs -f job/dblp-loader -n vande-adv-daba-26
```

---

## Loading results

### How to read the loading time from the logs

The loader prints timestamped lines to stdout (visible via `kubectl logs`). The loading
started at the following log line:

```
2026-05-04T11:47:35 INFO LOADING STARTED
```

The job was manually stopped due to performance issues before natural completion.
The final node counts were retrieved directly from Neo4j via `cypher-shell`:

```
kubectl exec pod/neo4j-8f8798df5-qplxk -n vande-adv-daba-26 \
  -- cypher-shell -u neo4j -p test \
  "MATCH (n) RETURN labels(n)[0] AS type, count(n) AS total ORDER BY total DESC"
```

The loading time is computed as `end_time − start_time` in Python (`time.time()`) and
would appear on the `Loading time` line upon natural completion.

### Measured results

| Metric                   | Value                  |
|--------------------------|------------------------|
| Articles (N)             | 3,842,067              |
| Authors (K)              | 1,630,676              |
| Total nodes (N + K)      | 5,472,743              |
| Loading started (UTC)    | 2026-05-04T11:47:35    |
| Loading stopped (UTC)    | 2026-05-04T18:50:00    |
| Total elapsed            | ~25585 seconds (~7h)  |

---

## Performance issues encountered

### Issue 1: Neo4j page cache saturation

The Neo4j container was limited to 3 GB of RAM, with 1 GB allocated to the page cache.
As the database grew beyond approximately 4 million nodes, the page cache became saturated. Neo4j
began performing disk I/O for every `MERGE` index lookup, causing throughput to drop
from approximately 350 records/second initially to 16 records/second at 1.2 million records.

The combined size of the Article and Author indexes exceeded the 1 GB page cache, so every
`MERGE` statement that could previously be resolved in memory now required a disk read.

I attempted to mitigate this by tuning Neo4j heap and page cache ratios within the 3 GB constraint
(`heap_max=1500m`, `pagecache=1g`), but this did not sufficiently help at scale.

### Issue 2: HTTP connection drops during streaming

The school server (`vmrum.isc.heia-fr.ch`) closed the HTTP connection after approximately
2.94 GB of the 15.94 GB file had been consumed. Because the `MERGE` operations had become
very slow, the HTTP read rate dropped below the server inactivity threshold, causing the
connection to be terminated.

As a first fix, I added an automatic retry loop. When the connection drops, the loader waits
30 seconds and restarts the HTTP stream from the beginning, skipping already processed records.
This allowed forward progress but each retry required re-reading approximately 3.7 GB of
already-processed data before reaching new records, wasting significant time.

As a second fix (implemented but not deployed in time), I switched to chunked HTTP Range
requests of 100 MB each. Each chunk is downloaded fully into memory before processing begins,
eliminating the slow-reader timeout entirely. This approach is present in the final version
of `loader/main.py`.

### Summary

Despite the performance constraints, the solution is architecturally correct and the graph
model, streaming approach, Kubernetes deployment, and logging all meet the assignment
requirements. The 3 GB memory ceiling imposed on Neo4j is the primary limiting factor
preventing a complete load of the 18 GB dataset within the deadline.

---

## Data verification

The following screenshots confirm that data is correctly stored in Neo4j on the Kubernetes cluster.

**Node counts:**

![Node counts](images/total.png)

**Author → Article (AUTHORED relationships):**

![Author to Article](images/name_article.png)

**Article → Article (CITES relationships):**

![Article to Article](images/article_article.png)

---

## Repository

All code, descriptors, and this report are available at:

> `https://github.com/marcovdb2/AdvDaBa-PW2.git`

The large JSONL dataset is **not** committed (see `.gitignore`).
