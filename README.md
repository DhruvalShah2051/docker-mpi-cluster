# Docker MPI Cluster — Distributed File Server & Parallel Data Processing

A 4-container Docker cluster implementing two distributed systems: a multi-client file server and an MPI-based parallel data processing pipeline — developed as part of COMP6231 (Distributed Systems Design) at Concordia University. **Achieved full marks.**

## Overview

The cluster consists of 1 master/server container and 3 worker/client containers, all networked via Docker. Two independent tasks run within this cluster, demonstrating container orchestration for both network services and distributed computation.

## Task 1 — Containerized Distributed File Server

A multi-threaded client-server file system (originally built in Assignment 1) containerized and deployed across 4 Docker containers. The server runs in the master container; 3 client containers connect and interact with it concurrently.

**Capabilities:**
- File upload/download between containers (`ul`, `dl`)
- Remote directory navigation and management (`cd`, `mkdir`, `rm`)
- Text processing commands (`wordcount`, `wordsort`, `search`, `split`)
- Concurrent multi-client handling via server-side threading

**Stack:** Python, Docker, docker-compose

## Task 2 — MPI Parallel Data Processing in Docker

The parallel pandas pipeline from Assignment 2 (Q1–Q4) re-implemented as MPI-only (T3) and deployed across the 4-container cluster. The master node distributes dataset rows across 3 worker containers and aggregates results.

**Queries processed in parallel:**
- Q1: Count reviews with RScore < 4
- Q2: Count books with average RScore = 5 and price = 1
- Q3: User who reviewed the most books with average RScore = 5
- Q4: Top 10 highest-priced books with average RScore < 3

**Performance analysis:** Benchmarked MPI execution time with container count varying from 4 to 10, plotting time vs. containers across all 4 queries.

**Stack:** Python, mpi4py, pandas, Docker, Dockerfile

## Repository Structure

```
├── task1-file-server/
│   ├── docker-compose.yml   # Cluster definition — 1 server + 3 clients
│   ├── server.py            # Multi-threaded file server
│   └── client.py            # File system client
├── task2-parallel-pandas/
│   ├── Dockerfile            # MPI cluster image
│   ├── q1t3.py               # Q1 MPI implementation
│   ├── q2t3.py               # Q2 MPI implementation
│   ├── q3t3.py               # Q3 MPI implementation
│   └── q4t3.py               # Q4 MPI implementation
└── docs/
    ├── file_server_Commands_explanation.pdf   # Docker command walkthrough for Task 1
    ├── MPI_Commands_explanation.pdf           # Docker command walkthrough for Task 2
    └── MPI_Analysis.pdf                       # Performance benchmarking report (4–10 containers)
```

## Key Concepts Demonstrated

- Docker container orchestration (master/worker architecture)
- Inter-container networking and communication
- MPI-based distributed computation with mpi4py
- Parallel dataset partitioning and result aggregation
- Performance benchmarking across varying cluster sizes

## Documentation

- [`docs/file_server_Commands_explanation.pdf`](docs/file_server_Commands_explanation.pdf) — Step-by-step Docker command walkthrough for Task 1
- [`docs/MPI_Commands_explanation.pdf`](docs/MPI_Commands_explanation.pdf) — Step-by-step Docker command walkthrough for Task 2
- [`docs/MPI_Analysis.pdf`](docs/MPI_Analysis.pdf) — Performance benchmarking report: execution time vs. container count (4–10) across all 4 queries

## Notes

- Developed as part of COMP6231 Fall 2024 at Concordia University
- Full marks achieved on submission and live demo
- Dataset not included due to size; available on [Kaggle](https://www.kaggle.com)
- Bonus (multi-host overlay network across physical machines) not attempted
