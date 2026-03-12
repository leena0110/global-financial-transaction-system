# 💰 Distributed Financial Transaction System

A globally distributed financial transaction system built with **Node.js** and **Google Cloud Spanner**, demonstrating core distributed systems algorithms through a real-time banking application.

## 📌 Project Overview

This project simulates a multi-region banking system where multiple Node.js servers (representing Asia, Europe, and America regions) coordinate financial transactions over a globally consistent database. It demonstrates how distributed systems handle consistency, fault tolerance, and coordination challenges in real-world financial applications.

## 🏗️ Architecture

```
┌─────────────────────────────────────────────┐
│              CLIENTS (Web Dashboard)        │
└──────────────────┬──────────────────────────┘
                   │ HTTP / HTTPS
┌──────────────────▼──────────────────────────┐
│      DISTRIBUTED BACKEND NODES (Node.js)    │
│                                             │
│  • Lamport Logical Clocks                   │
│  • Bully Election Algorithm                 │
│  • Two-Phase Commit (2PC) Protocol          │
└──────────────────┬──────────────────────────┘
                   │ Spanner Client Calls
┌──────────────────▼──────────────────────────┐
│         SPANNER CLIENT LIBRARY              │
│         (@google-cloud/spanner)             │
└──────────────────┬──────────────────────────┘
                   │ gRPC over TLS
┌──────────────────▼──────────────────────────┐
│     GOOGLE CLOUD SPANNER INSTANCE           │
│  ┌──────────┐ ┌──────────┐ ┌──────────┐    │
│  │  Asia    │ │  Europe  │ │ America  │    │
│  │ (Leader) │ │ (Replica)│ │ (Replica)│    │
│  └──────────┘ └──────────┘ └──────────┘    │
│     TrueTime + Paxos Consensus              │
└─────────────────────────────────────────────┘
```

## 🧠 Distributed Algorithms Implemented

### 1. Lamport Logical Clocks
- Ensures **causal ordering** of distributed events across all nodes.
- **Rule 1 (Sender):** `clock = clock + 1`
- **Rule 3 (Receiver):** `clock = max(local_clock, message_timestamp) + 1`
- Every transaction updates the Lamport clock for both sender and receiver accounts.

### 2. Bully Election Algorithm
- Elects an **Application Coordinator** among distributed Node.js servers.
- The active node with the **highest numerical ID** becomes the leader.
- Nodes continuously exchange heartbeats (every 10 seconds) via the shared database.
- If the current leader crashes, the remaining nodes automatically detect the failure and trigger a new election.

### 3. Two-Phase Commit (2PC) Protocol
- Guarantees **atomic distributed transactions** — either all nodes commit, or all abort.
- **Phase 1 (Prepare):** Coordinator reads balances and each node votes YES/NO.
- **Phase 2 (Decision):** If all votes are YES → COMMIT. If any vote is NO → ABORT.
- Prevents partial state (e.g., money debited but not credited).

## 🛠️ Tech Stack

| Component          | Technology                          |
|--------------------|-------------------------------------|
| Backend            | Node.js, Express                   |
| Database           | Google Cloud Spanner                |
| Frontend           | HTML, CSS, JavaScript (Dashboard)  |
| Client Library     | @google-cloud/spanner              |

## 📊 Database Schema

### Accounts Table
| Column         | Type      | Description                       |
|----------------|-----------|-----------------------------------|
| account_id     | INT64     | Primary key                       |
| customer_name  | STRING    | Account holder name               |
| balance        | FLOAT64   | Current balance                   |
| branch         | STRING    | Region (Asia/Europe/America)      |
| version        | INT64     | OCC version counter               |
| lamport_clock  | INT64     | Logical clock value               |

### Transactions Table
| Column              | Type      | Description                    |
|---------------------|-----------|--------------------------------|
| transaction_id      | STRING    | Unique transaction identifier  |
| sender_account_id   | INT64     | Sender's account ID            |
| receiver_account_id | INT64     | Receiver's account ID          |
| amount              | FLOAT64   | Transfer amount                |
| status              | STRING    | COMPLETED / FAILED             |
| originating_region  | STRING    | Region where transaction started |
| lamport_clock       | INT64     | Logical timestamp at commit    |

### SystemNodes Table
| Column             | Type      | Description                     |
|--------------------|-----------|---------------------------------|
| node_id            | INT64     | Unique node identifier          |
| region             | STRING    | Geographic region               |
| hostname           | STRING    | Node display name               |
| status             | STRING    | ONLINE / OFFLINE                |
| last_heartbeat     | TIMESTAMP | Last heartbeat timestamp        |
| is_leader          | BOOL      | Whether node is current leader  |
| total_transactions | INT64     | Transaction count for this node |

## 🚀 Getting Started

### Prerequisites
- Node.js (v18+)
- Google Cloud account with Spanner enabled
- Google Cloud SDK configured with authentication

### Installation

```bash
# Clone the repository
git clone <repo-url>
cd financial-system

# Install dependencies
npm install
```

### Running the Nodes

Each team member runs a node from their own machine with a different region:

```bash
# Node 1 — Asia (ID: 1)
set REGION=Asia
node server.js

# Node 2 — America (ID: 2)
set REGION=America
node server.js

# Node 3 — Europe (ID: 3)
set REGION=Europe
node server.js
```

Then open `http://localhost:3000` in the browser to access the dashboard.

## 🧪 Demo Scenarios

### Demo 1: Successful 2PC Transfer
1. Enter Sender ID: `1`, Receiver ID: `3`, Amount: `200`
2. Click **Transfer**
3. Observe: Both nodes vote **YES** → Decision: **COMMIT**
4. Balances update, Lamport Clocks increment

### Demo 2: 2PC Abort (Insufficient Funds)
1. Enter Sender ID: `1`, Receiver ID: `3`, Amount: `99999`
2. Click **Transfer**
3. Observe: Sender Node votes **NO** → Decision: **ABORT**
4. Balances remain unchanged

### Demo 3: Bully Election (Leader Failover)
1. Start two nodes (Asia + Europe)
2. Europe (higher ID) becomes leader
3. Stop the Europe node (close terminal)
4. Asia automatically becomes the new leader

## 📁 Project Structure

```
financial-system/
├── server.js           # Backend — Express server, algorithms, API endpoints
├── public/
│   └── dashboard.html  # Frontend — Real-time dashboard with visualizations
├── package.json        # Dependencies and npm scripts
└── README.md           # Project documentation
```

## 👥 Team Members

- **Leena** — Asia Region
- **Sanjana** — Europe Region
- **Lavishka** — America Region

## 📜 License

ISC
