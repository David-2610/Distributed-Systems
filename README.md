# Distributed Systems Lab: Hadoop MapReduce & Apache Spark

This repository runs a local two-node **Hadoop (HDFS + YARN + MapReduce)** and **Apache Spark (Standalone + PySpark + YARN)** cluster inside Docker containers on a single Linux laptop, built completely **offline** from local files in `cluster/vendor/`.

---

## Table of Contents

1. [How the System Works](#1-how-the-system-works)
2. [Prerequisites & Offline Build](#2-prerequisites--offline-build)
3. [Process 1: Hadoop Cluster, Worker Node & MapReduce WordCount](#3-process-1-hadoop-cluster-worker-node--mapreduce-wordcount)
4. [Process 2: Spark Session, Spark Worker & PySpark WordCount](#4-process-2-spark-session-spark-worker--pyspark-wordcount)
5. [Chrome Browser Links, Ports & Viewing Logs](#5-chrome-browser-links-ports--viewing-logs)
6. [Repository Structure & File Reference](#6-repository-structure--file-reference)
7. [Stopping & Resetting the Cluster](#7-stopping--resetting-the-cluster)

---

## 1. How the System Works

Both containers (`master` and `worker1`) are created from the **same Docker image** (`distributed-systems-lab:local`) defined in `cluster/Dockerfile` and orchestrated by `compose.yaml` and `./lab`:

```text
+-------------------------------------------------------------------+
| Host Laptop (Ubuntu)                                              |
|                                                                   |
|  Chrome Browser                                                   |
|   ├── http://localhost:9870                  (HDFS NameNode UI)   |
|   ├── http://localhost:8088                  (YARN Jobs & Logs)   |
|   └── http://127.0.0.1:9871/explorer.html#/lab (./lab browse)     |
|                                                                   |
|  Docker Bridge Network (distributed-systems-lab_default)          |
|   ├── Container: master (command: [master])                       |
|   │    ├── HDFS NameNode        (metadata, port 9000 / UI 9870)   |
|   │    ├── YARN ResourceManager (scheduler, UI 8088)              |
|   │    ├── Spark Master         (spark://master:7077, UI 8080)    |
|   │    ├── HDFS DataNode        (block storage)                   |
|   │    ├── YARN NodeManager     (task containers)                 |
|   │    └── Mounts: master-data:/data, ./data:/lab/data,           |
|   │                ./jobs:/lab/jobs                               |
|   │                                                               |
|   └── Container: worker1 (profile: worker, command: [worker1])    |
|        ├── Spark Worker         (2 cores, 1g RAM -> master:7077)  |
|        ├── HDFS DataNode        (block storage)                   |
|        ├── YARN NodeManager     (task containers)                 |
|        └── Mount: worker-data:/data                               |
+-------------------------------------------------------------------+
```

### WordCount Implementations (Important Distinction)

- **Hadoop MapReduce** (`./lab mapreduce`) runs the **pre-built Java WordCount class** bundled inside Hadoop (`/opt/hadoop/share/hadoop/mapreduce/hadoop-mapreduce-examples-3.3.6.jar`). It does **not** use `jobs/wordcount.py`.
- **Apache Spark** (`./lab spark`, `./lab spark-worker`, `./lab spark-yarn`) runs **PySpark** directly via `spark-submit` on `jobs/wordcount.py` (no JAR compilation needed).
- Both engines read the same input file (`data/words.txt`, uploaded by `./lab` to HDFS at `/lab/input/words.txt`) and write separate output directories under `/lab/results/` in HDFS.

---

## 2. Prerequisites & Offline Build

Verify Docker Engine and Compose v2 are installed and running:

```bash
cd "$HOME/Desktop/Distributed Systems"
docker compose version
sudo docker info
```

If Docker is missing on Ubuntu:

```bash
sudo apt update
sudo apt install -y docker.io docker-compose-v2
sudo systemctl enable --now docker
```

### Build the Docker Image Offline

Build `distributed-systems-lab:local` strictly from local files in `cluster/vendor/` (no internet access used):

```bash
sudo ./lab build
```

What `./lab build` does:
1. Verifies checksums of all local tarballs and `.deb` packages using `cluster/vendor/SHA256SUMS`.
2. Runs `docker build --network=none --pull=false --tag distributed-systems-lab:local cluster`.
3. Builds from `scratch` using `ubuntu-base-22.04.5-base-amd64.tar.gz`, installs all 55 offline `.deb` packages (`openjdk-11-jdk-headless`, `python3`, `curl`, `ca-certificates`, etc.) via `dpkg -i`, extracts Hadoop 3.3.6 and Spark 3.5.7 into `/opt/`, copies `cluster/conf/*.xml` and `cluster/start-node`, and creates the `lab` user.

---

## 3. Process 1: Hadoop Cluster, Worker Node & MapReduce WordCount

Follow these steps in order to start Hadoop, add a worker node, verify HDFS/YARN, and execute MapReduce WordCount.

### Step 1.1: Start the Hadoop Master

```bash
sudo ./lab start
```

What happens:
- Starts the `master` container (`docker compose up -d --no-build --pull never master`).
- On first run, `cluster/start-node` formats `/data/name` (`hdfs namenode -format -nonInteractive`).
- Launches **NameNode**, **ResourceManager**, **Spark Master**, **DataNode**, and **NodeManager** on `master`.
- Waits until at least 1 DataNode (`hdfs dfsadmin -report -live`) and 1 YARN node (`yarn node -list -states RUNNING`) register, and waits for HDFS to leave SafeMode (`hdfs dfsadmin -safemode wait`).

> [!NOTE]
> If HDFS previously stored blocks on `worker1` during a two-node session, `master` alone cannot reach the SafeMode block threshold and `./lab start` will time out waiting for SafeMode. In that case, proceed directly to **Step 1.2** (`sudo ./lab worker`) to reattach `worker1`'s stored blocks.

### Step 1.2: Create / Start the Worker Node (`worker1`)

```bash
sudo ./lab worker
```

What happens:
- Starts `worker1` alongside `master` using Docker Compose profile `worker` (`docker compose --profile worker up -d --no-build --pull never master worker1`).
- `cluster/start-node` on `worker1` launches its own **DataNode**, **NodeManager**, and **Spark Worker**.
- `./lab` polls until **2 live HDFS DataNodes** and **2 running YARN NodeManagers** are registered and HDFS exits SafeMode.

### Step 1.3: Verify Cluster Nodes & HDFS Replication (Optional)

Check both HDFS DataNodes and YARN NodeManagers:

```bash
sudo ./lab status
```

Expected: `Live datanodes (2)` and `Total Nodes:2` in `RUNNING` state (`master` and `worker1`).

Demonstrate HDFS block replication across the two nodes:

```bash
sudo ./lab replicate
```

This uploads a test file to `/lab/replication/`, inspects its blocks (`Live_repl=1`), requests replication factor `2` (`hdfs dfs -setrep -w 2`), and shows `Live_repl=2` stored on both `master` and `worker1`.

### Step 1.4: Execute Hadoop MapReduce WordCount

```bash
sudo ./lab mapreduce
```

What happens:
1. Waits for writable HDFS and ensures `/lab/input`, `/lab/results`, `/user/lab`, and `/tmp` exist.
2. Uploads `data/words.txt` to HDFS at `/lab/input/words.txt`.
3. Submits the MapReduce job to YARN:
   ```bash
   hadoop jar /opt/hadoop/share/hadoop/mapreduce/hadoop-mapreduce-examples-3.3.6.jar \
     wordcount /lab/input/words.txt /lab/results/mapreduce-<uuid>
   ```
4. Checks that `/lab/results/mapreduce-<uuid>/_SUCCESS` exists and prints the sorted word counts to the terminal.

---

## 4. Process 2: Spark Session, Spark Worker & PySpark WordCount

Once `master` and `worker1` are running (from Process 1, or by running `sudo ./lab worker`), run the Spark Standalone job on `worker1`.

### Step 2.1: Start the Spark Master & Spark Worker

If the two-node cluster is not already running:

```bash
sudo ./lab worker
```

How the Spark Standalone cluster is wired inside `cluster/start-node`:
- **`master` container** runs:
  `spark-class org.apache.spark.deploy.master.Master --host master --port 7077`
- **`worker1` container** runs:
  `spark-class org.apache.spark.deploy.worker.Worker --host worker1 --cores 2 --memory 1g --work-dir /home/lab/spark-work spark://master:7077`

### Step 2.2: Verify the Spark Worker Is Alive

Before submitting `spark-worker`, `./lab` checks the Spark Master JSON endpoint (`http://master:8080/json/`) to confirm `worker1` has state `ALIVE`. You can also verify manually from the host:

```bash
sudo docker compose exec master python3 -c 'import json, urllib.request; print(json.load(urllib.request.urlopen("http://master:8080/json/"))["workers"])'
```

### Step 2.3: Run the PySpark WordCount Job on `worker1`

```bash
sudo ./lab spark-worker
```

What happens:
1. Confirms `worker1` is `ALIVE` on the Spark Standalone Master (`spark://master:7077`).
2. Uploads `data/words.txt` to HDFS at `/lab/input/words.txt`.
3. Runs `spark-submit` from `master`:
   ```bash
   spark-submit \
     --master spark://master:7077 \
     --deploy-mode client \
     --total-executor-cores 2 \
     --executor-memory 768m \
     --conf spark.driver.host=master \
     /lab/jobs/wordcount.py \
     hdfs://master:9000/lab/input/words.txt \
     hdfs://master:9000/lab/results/spark-worker-<uuid> \
     worker1
   ```
4. Inside `jobs/wordcount.py`:
   - Creates a `SparkSession` (`RDD WordCount`) on the `master` driver.
   - Reads `/lab/input/words.txt` from HDFS and executes `flatMap(str.split)` → `map(lambda word: (word, 1))` → `reduceByKey(...)` → `sortByKey()` on the `worker1` executor.
   - `tag_worker()` checks `socket.gethostname() == "worker1"` inside each partition to prove execution happened on `worker1`.
   - Writes output files to HDFS at `/lab/results/spark-worker-<uuid>/` and prints `Driver on master received WordCount results:` with `(executor: worker1)` next to each word count.

### Step 2.4: Optional Spark Modes (`local[2]` and `YARN`)

- **Run Spark locally on `master` (2 threads)**:
  ```bash
  sudo ./lab spark
  ```
- **Run Spark with a YARN-managed executor**:
  ```bash
  sudo ./lab spark-yarn
  ```

---

## 5. Chrome Browser Links, Ports & Viewing Logs

Open these URLs in **Google Chrome** on your Ubuntu host while the cluster is running:

| Service / UI | Chrome URL | Port Mapping | What You Can Inspect |
| --- | --- | --- | --- |
| **YARN ResourceManager UI** | http://localhost:8088 | `127.0.0.1:8088 -> master:8088` | Running & finished MapReduce and `spark-yarn` applications, node status, application logs (`Logs` links) |
| **HDFS NameNode UI** | http://localhost:9870 | `127.0.0.1:9870 -> master:9870` | Live/Dead DataNodes (`master`, `worker1`), SafeMode status, HDFS storage capacity, block summary |
| **HDFS File Explorer Proxy** | http://127.0.0.1:9871/explorer.html#/lab | `127.0.0.1:9871` (`./lab browse`) | Browse `/lab/input` & `/lab/results` and click **Head the file** to preview `part-*` outputs |

> [!TIP]
> To use the HDFS File Explorer at `http://127.0.0.1:9871/explorer.html#/lab`, start the proxy in a second terminal and keep it open:
> ```bash
> ./lab browse
> ```
> `cluster/browse.py` rewrites WebHDFS DataNode redirect URLs to the container bridge IPs so Chrome on the host can preview HDFS files directly.

> [!NOTE]
> **Spark Standalone Master UI (`8080`) and Spark Worker UI (`8081`)** listen inside the Docker network (`master:8080`, `worker1:8081`) and are not mapped to `localhost` in `compose.yaml`. To inspect Spark executor logs and daemon output directly, use the container log commands below.

### Viewing Service & Execution Logs in the Terminal

```bash
# Live container logs (NameNode, DataNode, ResourceManager, NodeManager, Spark Master & Worker)
sudo docker compose --profile worker logs --tail=100 -f

# Hadoop daemon logs inside master and worker1
sudo docker compose exec master ls -la /opt/hadoop/logs
sudo docker compose exec worker1 ls -la /opt/hadoop/logs

# Spark Standalone worker & executor stdout/stderr logs inside worker1
sudo docker compose exec worker1 find /home/lab/spark-work -maxdepth 3

# Inspect HDFS output directories created by MapReduce and Spark
sudo docker compose exec master hdfs dfs -ls /lab/results
```

---

## 6. Repository Structure & File Reference

```text
Distributed Systems/
├── lab                              # Main CLI launcher for build, start, worker, jobs, browse, stop
├── compose.yaml                     # Docker Compose definition for master, worker1, ports & volumes
├── README.md                        # Complete documentation (this file)
├── README-Execution.md              # Concise demo presentation script
├── data/
│   └── words.txt                    # Input text file uploaded to HDFS /lab/input/words.txt
├── jobs/
│   └── wordcount.py                 # PySpark RDD WordCount application (used by Spark modes)
├── cluster/
│   ├── Dockerfile                   # Offline image build from scratch + Ubuntu base + debs + Hadoop + Spark
│   ├── start-node                   # Container entrypoint starting master or worker1 daemons
│   ├── browse.py                    # Local HTTP proxy (port 9871) for WebHDFS file previews in Chrome
│   ├── conf/
│   │   ├── core-site.xml            # Sets fs.defaultFS = hdfs://master:9000
│   │   ├── hdfs-site.xml            # Replication=1, /data/name & /data/blocks paths, DataNode address env
│   │   ├── yarn-site.xml            # ResourceManager host, mapreduce_shuffle, 3072 MB / 4 vCores per node
│   │   └── mapred-site.xml          # Sets mapreduce.framework.name = yarn and MapReduce classpath
│   └── vendor/                      # Local offline build dependencies (no internet fetch)
│       ├── SHA256SUMS               # SHA-256 checksums verified by ./lab build
│       ├── ubuntu-base-22.04.5-base-amd64.tar.gz  # Minimal Ubuntu 22.04 root filesystem
│       ├── hadoop-3.3.6.tar.gz      # Apache Hadoop 3.3.6 binary distribution
│       ├── spark-3.5.7-bin-hadoop3.tgz # Apache Spark 3.5.7 (pre-built for Hadoop 3)
│       └── debs/                    # 55 offline .deb packages (OpenJDK 11, Python 3.10, curl, certs, deps)
└── offline/                         # Optional pre-exported image tar directory (lab-runtime.tar)
```

### Where Files Come From & What Each File Does

| Path | Source / Origin | Purpose |
| --- | --- | --- |
| `lab` | Project script | Automates checksum check + offline build, container startup, readiness polling, HDFS upload, MapReduce/Spark job submission, replication demo, and shutdown. |
| `compose.yaml` | Project config | Defines `master` and `worker1` (`worker` profile), `pull_policy: never`, offline build context `./cluster`, host ports (`9870`, `8088`), and persistent volumes (`master-data`, `worker-data`). |
| `cluster/Dockerfile` | Project config | Builds `distributed-systems-lab:local` from `scratch` using `cluster/vendor/` artifacts only (`dpkg -i` for `.deb`s, untars Hadoop/Spark to `/opt/`). |
| `cluster/start-node` | Project script | Container `ENTRYPOINT` (`/usr/local/bin/start-node`). Formats NameNode if needed and starts HDFS, YARN, and Spark processes based on `master` or `worker1` argument. |
| `cluster/browse.py` | Project script | Host-side Python HTTP proxy (`127.0.0.1:9871`) forwarding to `127.0.0.1:9870` and rewriting WebHDFS `OPEN` redirects so Chrome can read DataNode blocks. |
| `cluster/conf/*.xml` | Project config | Hadoop XML configs copied into `/opt/hadoop-3.3.6/etc/hadoop/` at image build time. |
| `data/words.txt` | Project sample data | Input dataset (77 lines) copied to HDFS `/lab/input/words.txt` before each job run. |
| `jobs/wordcount.py` | Project Spark app | PySpark RDD WordCount job supporting local, Spark Standalone (`worker1` validation), and YARN modes. |
| `cluster/vendor/ubuntu-base-*.tar.gz` | Official Ubuntu Base 22.04.5 tarball | Base root filesystem extracted onto `FROM scratch`. |
| `cluster/vendor/debs/*.deb` | Ubuntu 22.04 APT packages | 55 pre-downloaded `.deb` packages providing `openjdk-11-jdk-headless`, `python3.10`, `curl`, `ca-certificates`, and all runtime dependencies. |
| `cluster/vendor/hadoop-3.3.6.tar.gz` | Apache Hadoop 3.3.6 release | Provides HDFS, YARN, MapReduce, and `hadoop-mapreduce-examples-3.3.6.jar`. |
| `cluster/vendor/spark-3.5.7-bin-hadoop3.tgz` | Apache Spark 3.5.7 release | Provides Spark Standalone Master/Worker, `spark-submit`, and PySpark. |
| `cluster/vendor/SHA256SUMS` | Local checksum manifest | Verified by `sha256sum --quiet -c SHA256SUMS` during `sudo ./lab build`. |

---

## 7. Stopping & Resetting the Cluster

Stop both `master` and `worker1` containers while **keeping** HDFS namespace and block volumes (`master-data`, `worker-data`):

```bash
sudo ./lab stop
```

To completely wipe all HDFS data and start with a fresh NameNode/DataNode state:

```bash
sudo docker compose --profile worker down -v
```
