# Deploying Ironledger on AWS

## Recommended Multi-AZ Topology

Run a **3-node** or **5-node** cluster across separate Availability Zones inside a private VPC subnet:
- **Compute:** 3x EC2 instances (e.g., `c7g.large` ARM64 or `c7i.large` x86_64 on Ubuntu 24.04 / Amazon Linux 2023) or Amazon EKS StatefulSet pods.
- **Storage:** Dedicated EBS `gp3` (3,000+ IOPS) or `io2` volume per node mounted at `/var/lib/ironledger` formatted as `ext4` or `xfs`. Keep `IRONLEDGER_FSYNC=every-write` enabled for bank-grade durability.
- **Security Groups:**
  - `6001/tcp`: Node-to-node Raft binary RPC — allow **only** between cluster nodes inside the private VPC security group.
  - `50051/tcp`: gRPC client API — allow from payment application subnets / internal NLB.
  - `9090/tcp`: HTTP `/healthz`, `/readyz`, `/metrics` — allow from NLB health checks and Prometheus / Grafana collector.

## Running a Node Directly on EC2 (Linux / Docker)

```bash
# Build image on Linux or CI runner
docker build -f deploy/Dockerfile -t ironledger:0.1.0 .

# Example on Node 1 (private IP 10.0.1.11)
docker run -d --name ironledger-node1 --restart unless-stopped \
  -p 50051:50051 -p 6001:6001 -p 9090:9090 \
  -v /var/lib/ironledger:/var/lib/ironledger \
  -e IRONLEDGER_NODE_ID=1 \
  -e IRONLEDGER_PEERS="1@10.0.1.11:6001@http://10.0.1.11:50051,2@10.0.2.12:6001@http://10.0.2.12:50051,3@10.0.3.13:6001@http://10.0.3.13:50051" \
  -e IRONLEDGER_FSYNC=every-write \
  -e IRONLEDGER_JSON_LOGS=true \
  ironledger:0.1.0
```

## Local 3-Node Smoke Cluster

```bash
cd deploy
docker compose up --build
# In another terminal:
cargo run --bin ironledger-cli -- --endpoints http://127.0.0.1:50051,http://127.0.0.1:50052,http://127.0.0.1:50053 status
cargo run --bin ironledger-cli -- --endpoints http://127.0.0.1:50051 load-gen --workers 4 --batch-size 50 --batches-per-worker 20
```
