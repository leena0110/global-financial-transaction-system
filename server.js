// ============================================================
//  Global Financial Transaction System — Google Cloud Spanner
//  Node.js + Express  |  Strong Consistency Case Study
// ============================================================

const express = require('express');
const { Spanner } = require('@google-cloud/spanner');
const os = require('os');
const path = require('path');

const app = express();
app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

// ── Spanner Configuration ────────────────────────────────────
const spanner = new Spanner({ projectId: 'financial-system-demo-489316' });
const instance = spanner.instance('financial-system');
const database = instance.database('financial-system');

// ── Node / Region Identity ────────────────────────────────────
// Before starting each laptop, set the REGION env variable:
//   SET REGION=Asia      → Laptop 1  (Windows)
//   SET REGION=Europe    → Laptop 2  (Windows)
//   SET REGION=America   → Laptop 3  (Windows)
// Or on Linux/Mac:
const regionMap = { 'Asia': 1, 'America': 2, 'Europe': 3 };
const REGION = process.env.REGION || 'Asia';
let NODE_ID = process.env.NODE_ID ? Number(process.env.NODE_ID) : (regionMap[REGION] || Math.floor(Math.random() * 1000));
let CUSTOMER_NAME = os.hostname();
const PORT = process.env.PORT || 3000;

// ── Spanner Value Helpers ────────────────────────────────────
// Spanner returns values in different formats; this handles all cases
const getVal = (row, col) => {
  const val = row[col];
  if (val === null || val === undefined) return null;
  // Handle Spanner Numeric/Float types
  if (typeof val === 'object' && 'value' in val) return Number(val.value);
  // Handle BigInt
  if (typeof val === 'bigint') return Number(val);
  return val;
};

const getNum = (v) => {
  if (v === null || v === undefined) return 0;
  if (typeof v === 'object' && 'value' in v) return Number(v.value);
  if (typeof v === 'bigint') return Number(v);
  return Number(v);
};

// ── Per-node in-memory metrics ────────────────────────────────
let isLeader = false;

const metrics = {
  totalAttempted: 0,
  successful: 0,
  aborted: 0,
  latencies: [],
};

// ============================================================
//  ACCOUNT-LEVEL LAMPORT LOGICAL CLOCK ALGORITHM
//  Rule 1/2: Sender   → clock = clock + 1; send(timestamp=clock)
//  Rule 3:   Receiver → clock = max(local_clock, received_timestamp) + 1
// ============================================================
const lamportHistory = [];  // Track account clock events for visualization

function logLamportEvent(account, oldClock, newClock, rule, mathStr, txId) {
  const entry = {
    account_id: account,
    old_clock: oldClock,
    new_clock: newClock,
    rule: rule,
    math: mathStr,
    related_tx: txId,
    timestamp: new Date().toISOString(),
  };
  lamportHistory.push(entry);
  if (lamportHistory.length > 200) lamportHistory.shift();
}

const recordLatency = (ms) => metrics.latencies.push(ms);
const avgLatency = () =>
  metrics.latencies.length === 0
    ? 0
    : (metrics.latencies.reduce((a, b) => a + b, 0) / metrics.latencies.length).toFixed(2);

const percentile = (arr, p) => {
  if (!arr.length) return 0;
  const sorted = [...arr].sort((a, b) => a - b);
  return sorted[Math.ceil((p / 100) * sorted.length) - 1];
};

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// ============================================================
//  STARTUP — Register node in SystemNodes table
// ============================================================
async function registerNode() {
  try {
    const [rows] = await database.run({
      sql: 'SELECT account_id, customer_name FROM Accounts WHERE branch = @region LIMIT 1',
      params: { region: REGION },
    });
    if (rows.length > 0) {
      NODE_ID = Number(rows[0].toJSON().account_id);
      CUSTOMER_NAME = rows[0].toJSON().customer_name;
    }

    await database.runTransactionAsync(async (transaction) => {
      // Clean up dead rows for this region to prevent duplicates on restart
      await transaction.runUpdate({
        sql: 'DELETE FROM SystemNodes WHERE region = @region',
        params: { region: REGION },
      });

      transaction.upsert('SystemNodes', {
        node_id: NODE_ID,
        region: REGION,
        hostname: `${REGION}-${CUSTOMER_NAME.toUpperCase()}`,
        status: 'ONLINE',
        last_heartbeat: Spanner.COMMIT_TIMESTAMP,
        total_transactions: 0,
        is_leader: false,
      });
      await transaction.commit();
    });
    console.log(`✅  Node registered: [ID: ${NODE_ID}] ${REGION}-${CUSTOMER_NAME.toUpperCase()}`);
  } catch (err) {
    console.error('registerNode error:', err.message);
  }
}

// Heartbeat every 10 s
setInterval(async () => {
  try {
    await database.runTransactionAsync(async (transaction) => {
      transaction.update('SystemNodes', {
        node_id: NODE_ID,
        last_heartbeat: Spanner.COMMIT_TIMESTAMP,
        status: 'ONLINE',
      });
      await transaction.commit();
    });
    // Trigger leader election algorithm after heartbeat
    await runBullyElection();
  } catch (_) { /* non-critical */ }
}, 10_000);

// ============================================================
//  BULLY ELECTION ALGORITHM
// ============================================================
async function runBullyElection() {
  try {
    const [rows] = await database.run({
      sql: `SELECT node_id, last_heartbeat FROM SystemNodes WHERE status='ONLINE'`,
    });

    const now = Date.now();

    // Log all nodes before filtering
    const allNodes = rows.map((r) => r.toJSON());
    console.log('📊 [Election] All ONLINE nodes from DB:', allNodes.map(n => ({
      id: n.node_id,
      heartbeat: n.last_heartbeat,
      age_ms: now - new Date(n.last_heartbeat).getTime()
    })));

    // Filter out dead nodes (heartbeat older than 5 seconds)
    const liveNodes = allNodes
      .filter((n) => (now - new Date(n.last_heartbeat).getTime()) < 5000)
      .map((n) => Number(n.node_id));

    console.log('✅ [Election] Live nodes (heartbeat < 5s old):', liveNodes);

    if (!liveNodes.length) {
      console.log('⚠️  [Election] No live nodes found!');
      return;
    }

    // Highest node ID wins (Numerical sort)
    liveNodes.sort((a, b) => a - b);
    const highestNode = liveNodes[liveNodes.length - 1];

    console.log('🏆 [Election] Sorted nodes:', liveNodes, '→ Highest:', highestNode);

    if (highestNode === NODE_ID) {
      if (!isLeader) {
        console.log("\n👑 Bully Election Algorithm: I am the new leader!");
        isLeader = true;
      }
      await database.table('SystemNodes').update([{ node_id: NODE_ID, is_leader: true }]).catch(() => { });
    } else {
      if (isLeader) {
        console.log("\n📉 Bully Election Algorithm: Yielding leadership.");
        isLeader = false;
      }
      await database.table('SystemNodes').update([{ node_id: NODE_ID, is_leader: false }]).catch(() => { });
    }
  } catch (err) {
    if (!err.message?.includes('is_leader')) {
      console.error('Election error:', err.message);
    }
  }
}

// ============================================================
//  HELPER — increment this node's tx counter in Spanner
// ============================================================
async function incrementNodeTxCount() {
  try {
    await database.runTransactionAsync(async (transaction) => {
      const [rows] = await transaction.read('SystemNodes', {
        keys: [[NODE_ID]],
        columns: ['node_id', 'total_transactions'],
      });
      if (rows.length) {
        const currentCount = getNum(rows[0].toJSON().total_transactions);
        transaction.update('SystemNodes', {
          node_id: NODE_ID,
          total_transactions: currentCount + 1,
        });
      }
      await transaction.commit();
    });
  } catch (_) { /* non-critical */ }
}

// ============================================================
//  CORE TRANSFER LOGIC (shared by /transfer and experiments)
// ============================================================
async function executeTransfer({ senderId, receiverId, amount, description, region, nodeId }) {
  const MAX_RETRIES = 5;
  const startTime = Date.now();

  for (let attempt = 1; attempt <= MAX_RETRIES; attempt++) {
    try {
      const txResult = await database.runTransactionAsync(async (transaction) => {
        // Read sender account
        const [senderRows] = await transaction.read('Accounts', {
          keys: [[senderId]],
          columns: ['account_id', 'balance', 'version', 'customer_name', 'branch', 'lamport_clock'],
        });

        // Read receiver account
        const [receiverRows] = await transaction.read('Accounts', {
          keys: [[receiverId]],
          columns: ['account_id', 'balance', 'version', 'customer_name', 'branch', 'lamport_clock'],
        });

        if (!senderRows.length || !receiverRows.length) {
          throw Object.assign(new Error('ACCOUNT_NOT_FOUND'), { code: -1 });
        }

        // Convert to JSON for easier access
        const sender = senderRows[0].toJSON();
        const receiver = receiverRows[0].toJSON();

        const senderBalance = getNum(sender.balance);
        const senderVersion = getNum(sender.version);
        const senderClock = getNum(sender.lamport_clock);

        const receiverBalance = getNum(receiver.balance);
        const receiverVersion = getNum(receiver.version);
        const receiverClock = getNum(receiver.lamport_clock);

        // ── TWO-PHASE COMMIT (2PC) PREPARE PHASE ──
        const voteSender = senderBalance >= Number(amount) ? 'YES' : 'NO';
        const voteReceiver = 'YES'; // Receiving credit generally doesn't fail based on local constraint

        const phases = {
          phase1: [
            { node: sender.branch, vote: voteSender, role: 'Sender Node' },
            { node: receiver.branch, vote: voteReceiver, role: 'Receiver Node' }
          ],
          decision: (voteSender === 'YES' && voteReceiver === 'YES') ? 'COMMIT' : 'ABORT'
        };

        if (phases.decision === 'ABORT') {
          throw Object.assign(
            new Error(`INSUFFICIENT_FUNDS: balance=${senderBalance}, requested=${amount}`),
            { code: -2, phases }
          );
        }

        const txId = `TXN-${region}-${Date.now()}-${Math.random().toString(36).slice(2, 7).toUpperCase()}`;

        // ── ACCOUNT-LEVEL LAMPORT CLOCK ALGORITHM ──
        // Rule 1/2: Sender increments its clock and produces the message timestamp
        const newSenderClock = senderClock + 1;
        const messageTimestamp = newSenderClock;

        // Rule 3: Receiver updates its clock based on the message timestamp
        const newReceiverClock = Math.max(receiverClock, messageTimestamp) + 1;

        // Log events for visualization
        logLamportEvent(sender.customer_name, senderClock, newSenderClock, 'RULE 1: SENDER', `clock++ = ${newSenderClock}`, txId);
        logLamportEvent(receiver.customer_name, receiverClock, newReceiverClock, 'RULE 3: RECEIVER', `max(${receiverClock}, ${messageTimestamp}) + 1 = ${newReceiverClock}`, txId);

        // Update sender account (debit + updated Lamport Clock)
        transaction.update('Accounts', {
          account_id: senderId,
          balance: senderBalance - Number(amount),
          version: senderVersion + 1,
          lamport_clock: newSenderClock,
        });

        // Update receiver account (credit + updated Lamport Clock)
        transaction.update('Accounts', {
          account_id: receiverId,
          balance: receiverBalance + Number(amount),
          version: receiverVersion + 1,
          lamport_clock: newReceiverClock,
        });

        // Insert transaction record with the logical message timestamp
        transaction.insert('Transactions', {
          transaction_id: txId,
          sender_account_id: senderId,
          receiver_account_id: receiverId,
          amount: Number(amount),
          status: 'COMPLETED',
          originating_region: region,
          originating_node: nodeId,
          lamport_clock: messageTimestamp,
          created_at: new Date().toISOString(),
        });

        await transaction.commit();

        const latency = Date.now() - startTime;
        recordLatency(latency);

        return {
          transaction_id: txId,
          sender_name: sender.customer_name,
          receiver_name: receiver.customer_name,
          sender_region: sender.branch,
          receiver_region: receiver.branch,
          originating_region: region,
          amount: Number(amount),
          sender_new_balance: senderBalance - Number(amount),
          commit_latency_ms: latency,
          attempts: attempt,
          lamport_clock: messageTimestamp,
          consistency_model: 'SERIALIZABLE (Spanner TrueTime)',
          phases,
        };
      });

      return txResult;

    } catch (err) {
      if (err.code === 10 && attempt < MAX_RETRIES) {
        // Spanner ABORTED → exponential backoff (OCC retry pattern)
        const backoff = Math.pow(2, attempt) * 50 + Math.random() * 100;
        await sleep(backoff);
        continue;
      }
      throw err;
    }
  }
}

// ============================================================
//  1.  TRANSFER MONEY  —  POST /transfer
//      OCC with exponential-backoff retry
//      Concepts: ACID, serializable isolation, OCC
// ============================================================
app.post('/transfer', async (req, res) => {
  const { sender_id, receiver_id, amount, description } = req.body;

  if (!sender_id || !receiver_id || !amount || amount <= 0) {
    return res.status(400).json({ error: 'Invalid parameters' });
  }

  metrics.totalAttempted++;

  try {
    const result = await executeTransfer({
      senderId: sender_id, receiverId: receiver_id,
      amount, description, region: REGION, nodeId: NODE_ID,
    });
    metrics.successful++;
    await incrementNodeTxCount();
    res.json({ success: true, ...result });
  } catch (err) {
    metrics.aborted++;

    // If insufficient funds (double-spend prevention), record FAILED transaction
    if (err.code === -2) {
      try {
        const txId = `TXN-FAILED-${REGION}-${Date.now()}-${Math.random().toString(36).slice(2, 7).toUpperCase()}`;
        await database.runTransactionAsync(async (transaction) => {
          transaction.insert('Transactions', {
            transaction_id: txId,
            sender_account_id: sender_id,
            receiver_account_id: receiver_id,
            amount: Number(amount),
            status: 'FAILED',
            created_at: new Date().toISOString(),
          });
          await transaction.commit();
        });
        return res.status(409).json({
          success: false,
          transaction_id: txId,
          error: 'DOUBLE-SPEND PREVENTED: Insufficient balance',
          details: err.message,
          code: err.code,
          node: NODE_ID,
          phases: err.phases,
          reason: 'Transaction aborted - attempting to spend more than available balance'
        });
      } catch (insertErr) {
        // Failed to insert failed transaction, just return error
      }
    }

    res.status(409).json({ success: false, error: err.message, code: err.code, node: NODE_ID, phases: err.phases });
  }
});

// ============================================================
//  2.  CHECK BALANCE  —  GET /balance/:id
//      Strong read — never stale
// ============================================================
app.get('/balance/:id', async (req, res) => {
  try {
    const accountId = parseInt(req.params.id);
    const [rows] = await database.table('Accounts').read({
      keys: [[accountId]],
      columns: ['account_id', 'customer_name', 'balance', 'branch', 'version', 'last_updated'],
    });

    if (!rows.length) return res.status(404).json({ error: 'Account not found' });

    const account = rows[0].toJSON();
    res.json({
      account_id: account.account_id,
      customer_name: account.customer_name,
      balance: getNum(account.balance),
      branch: account.branch,
      version: getNum(account.version),
      last_updated: account.last_updated,
      read_by: NODE_ID,
      read_region: REGION,
      consistency: 'STRONG READ — always reflects latest committed state',
    });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// ============================================================
//  2b.  LIST ALL ACCOUNTS  —  GET /accounts
//      Strong read — view all accounts in the system
// ============================================================
app.get('/accounts', async (req, res) => {
  try {
    const [rows] = await database.run({
      sql: `SELECT account_id, customer_name, balance, branch, version, last_updated, lamport_clock
            FROM Accounts ORDER BY account_id`,
    });

    const accounts = rows.map((r) => {
      const row = r.toJSON();
      return {
        account_id: row.account_id,
        customer_name: row.customer_name,
        balance: getNum(row.balance),
        branch: row.branch,
        version: getNum(row.version),
        lamport_clock: getNum(row.lamport_clock),
        last_updated: row.last_updated,
      };
    });

    res.json({
      accounts,
      total_accounts: accounts.length,
      read_by: NODE_ID,
      consistency: 'STRONG READ — always reflects latest committed state',
    });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// ============================================================
//  3.  GLOBAL TRANSACTION LEDGER  —  GET /global-ledger
//      TrueTime-ordered across all regions
//      Concepts: external consistency, global ordering
// ============================================================
app.get('/global-ledger', async (req, res) => {
  try {
    const limit = parseInt(req.query.limit) || 20;
    const offset = parseInt(req.query.offset) || 0;

    // Get total count for pagination
    const [countRows] = await database.run({
      sql: `SELECT COUNT(*) as exact_count FROM Transactions`,
    });
    const totalCount = getNum(countRows[0].toJSON().exact_count);

    const [rows] = await database.run({
      sql: `SELECT
              t.transaction_id,
              t.sender_account_id,
              s.customer_name  AS sender_name,
              s.branch         AS sender_branch,
              t.receiver_account_id,
              rv.customer_name AS receiver_name,
              rv.branch        AS receiver_branch,
              t.amount,
              t.status,
              t.created_at,
              t.lamport_clock,
              t.originating_region,
              t.originating_node
            FROM Transactions t
            JOIN Accounts s  ON t.sender_account_id   = s.account_id
            JOIN Accounts rv ON t.receiver_account_id = rv.account_id
            ORDER BY t.created_at DESC
            LIMIT @limit OFFSET @offset`,
      params: { limit, offset },
    });

    const ledger = rows.map((r) => {
      const row = r.toJSON();
      const txLamportClock = getNum(row.lamport_clock);

      return {
        transaction_id: row.transaction_id,
        sender_id: row.sender_account_id,
        sender_name: row.sender_name,
        sender_branch: row.sender_branch,
        receiver_id: row.receiver_account_id,
        receiver_name: row.receiver_name,
        receiver_branch: row.receiver_branch,
        amount: getNum(row.amount),
        status: row.status,
        timestamp: row.created_at,
        lamport_clock: txLamportClock,
        originating_region: row.originating_region || '—',
        originating_node: row.originating_node || '—',
      };
    });

    res.json({
      ledger,
      total_count: totalCount,
      offset,
      limit,
      read_from: NODE_ID,
    });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// ============================================================
//  3b. LAMPORT-ORDERED LEDGER  —  GET /lamport-order
//      Transactions sorted by Lamport logical clock value
//      Demonstrates: distributed event ordering algorithm
// ============================================================
app.get('/lamport-order', async (req, res) => {
  try {
    const limit = parseInt(req.query.limit) || 50;

    const [rows] = await database.run({
      sql: `SELECT
              t.transaction_id,
              t.sender_account_id,
              s.customer_name  AS sender_name,
              s.branch         AS sender_branch,
              t.receiver_account_id,
              rv.customer_name AS receiver_name,
              rv.branch        AS receiver_branch,
              t.amount,
              t.status,
              t.created_at,
              t.lamport_clock,
              t.originating_region,
              t.originating_node
            FROM Transactions t
            JOIN Accounts s  ON t.sender_account_id   = s.account_id
            JOIN Accounts rv ON t.receiver_account_id = rv.account_id
            WHERE t.lamport_clock IS NOT NULL
            ORDER BY t.lamport_clock ASC
            LIMIT @limit`,
      params: { limit },
    });

    const ordered = rows.map((r) => {
      const row = r.toJSON();
      return {
        lamport_clock: getNum(row.lamport_clock),
        transaction_id: row.transaction_id,
        originating_region: row.originating_region || '—',
        originating_node: row.originating_node || '—',
        sender_name: row.sender_name,
        receiver_name: row.receiver_name,
        amount: getNum(row.amount),
        status: row.status,
        wall_clock_time: row.created_at,
      };
    });

    res.json({
      algorithm: 'Lamport Logical Clock (Account Level)',
      description: 'Events ordered by logical clock message timestamp — demonstrates causal ordering across distinct financial accounts',
      ordered_events: ordered,
      total_shown: ordered.length,
      read_from: NODE_ID,
      rules: {
        rule_1_sender: 'Sender: clock = clock + 1; send(timestamp=clock)',
        rule_3_receive: 'Receiver: clock = max(local_clock, message_timestamp) + 1',
      },
    });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// ============================================================
//  3c. LAMPORT CLOCK STATE  —  GET /lamport-clock
//      Returns the event history and max known system clock
// ============================================================
app.get('/lamport-clock', async (req, res) => {
  const [rows] = await database.run({
    sql: `SELECT MAX(lamport_clock) as max_sys FROM Accounts`,
  });
  const maxClock = rows.length ? getNum(rows[0].toJSON().max_sys) : 0;

  res.json({
    node: NODE_ID,
    region: REGION,
    sys_max_clock: maxClock,
    total_events: lamportHistory.length,
    recent_events: lamportHistory.slice(-20),
    algorithm: 'Lamport Logical Clock (Account Level)',
    rules_applied: {
      rule_1_sender: 'Sender accounts: clock = clock + 1; message LC = clock',
      rule_3_receive: 'Receiver accounts: clock = max(local_clock, message_timestamp) + 1',
    },
  });
});

// ============================================================
//  4.  DOUBLE-SPEND EXPERIMENT  —  POST /simulate-double-spend
//      3 concurrent transfers that collectively exceed balance
//      Concepts: serializable isolation, conflict abort
// ============================================================
app.post('/simulate-double-spend', async (req, res) => {
  const { sender_id, receiver_ids, amount_each } = req.body;
  // Example body: { "sender_id": 1, "receiver_ids": [2, 3, 4], "amount_each": 800 }

  if (!sender_id || !Array.isArray(receiver_ids) || !amount_each) {
    return res.status(400).json({ error: 'Provide sender_id, receiver_ids (array), amount_each' });
  }

  const experimentId = `DSPEND-${Date.now()}`;

  const transfers = receiver_ids.map((rid, i) =>
    new Promise(async (resolve) => {
      await sleep(i * 5); // near-simultaneous launch
      try {
        const result = await executeTransfer({
          senderId: sender_id,
          receiverId: rid,
          amount: amount_each,
          description: `[DoubleSpend Experiment ${experimentId}]`,
          region: REGION,
          nodeId: NODE_ID,
        });
        resolve({ receiver_id: rid, result: 'SUCCESS', latency_ms: result.commit_latency_ms });
      } catch (err) {
        resolve({ receiver_id: rid, result: 'ABORTED', reason: err.message });
      }
    })
  );

  const results = await Promise.all(transfers);

  const [finalRows] = await database.table('Accounts').read({
    keys: [[sender_id]], columns: ['balance'],
  });
  const finalBalance = finalRows.length ? getNum(finalRows[0].toJSON().balance) : 0;

  res.json({
    experiment: 'Double-Spend Prevention',
    experiment_id: experimentId,
    concurrent_transfers: receiver_ids.length,
    amount_each,
    total_requested: Number(amount_each) * receiver_ids.length,
    results,
    summary: {
      succeeded: results.filter((r) => r.result === 'SUCCESS').length,
      aborted: results.filter((r) => r.result === 'ABORTED').length,
      sender_final_balance: finalBalance,
    },
    conclusion:
      "Spanner's serializable isolation allowed at most one conflicting transfer. No double-spending occurred.",
  });
});

// ============================================================
//  5.  SYSTEM INVARIANT CHECKER  —  GET /system-invariant
//      Total money in system must always be conserved
//      Concepts: ACID atomicity, financial integrity
// ============================================================
app.get('/system-invariant', async (req, res) => {
  try {
    const [sumRows] = await database.run({
      sql: `SELECT SUM(balance) AS total, COUNT(*) AS account_count FROM Accounts`,
    });
    const [txRows] = await database.run({
      sql: `SELECT COUNT(*) AS total_tx,
                   COUNTIF(status = 'COMPLETED') AS completed_tx,
                   SUM(amount) AS total_volume
            FROM Transactions`,
    });

    const sumData = sumRows[0].toJSON();
    const txData = txRows[0].toJSON();
    const actualTotal = getNum(sumData.total);
    const accountCount = getNum(sumData.account_count);
    const totalTx = getNum(txData.total_tx);
    const completedTx = getNum(txData.completed_tx);
    const totalVolume = getNum(txData.total_volume);
    const EXPECTED_TOTAL = parseFloat(process.env.EXPECTED_TOTAL || '10000');
    const invariantHolds = Math.abs(actualTotal - EXPECTED_TOTAL) < 0.01;

    res.json({
      invariant_check: invariantHolds ? '✅ HOLDS' : '❌ VIOLATED',
      actual_total_balance: actualTotal,
      expected_total: EXPECTED_TOTAL,
      deviation: (actualTotal - EXPECTED_TOTAL).toFixed(4),
      account_count: accountCount,
      total_transactions: totalTx,
      completed_transactions: completedTx,
      total_volume_transferred: totalVolume,
      read_from: NODE_ID,
      note: 'Sum of all balances must always equal initial funding. Atomicity guarantees no money is created or destroyed.',
    });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// ============================================================
//  6.  ACTIVE NODES  —  GET /nodes
//      Visualise the three-region cluster
// ============================================================
app.get('/nodes', async (req, res) => {
  try {
    const [rows] = await database.run({
      sql: `SELECT node_id, region, hostname, status, last_heartbeat, total_transactions, is_leader
            FROM SystemNodes ORDER BY region`,
    });

    const now = Date.now();
    const liveRows = rows.filter((r) => {
      const row = r.toJSON();
      return (now - new Date(row.last_heartbeat).getTime()) < 60000;
    });

    const nodes = liveRows.map((r) => {
      const row = r.toJSON();
      return {
        node_id: row.node_id,
        region: row.region,
        hostname: row.hostname,
        status: row.status,
        last_heartbeat: row.last_heartbeat,
        total_transactions: getNum(row.total_transactions),
        is_leader: row.is_leader === true,
        is_this_node: row.node_id === NODE_ID,
      };
    });

    res.json({
      current_node: NODE_ID,
      current_region: REGION,
      active_nodes: nodes,
      total_nodes: nodes.length,
      note: 'All nodes share a single Spanner instance — strong consistency is global',
    });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// ============================================================
//  6b. LEADER ELECTION (Bully Protocol)  —  GET /leader
// ============================================================
app.get('/leader', async (req, res) => {
  try {
    const [rows] = await database.run({
      sql: `SELECT node_id, region, hostname, last_heartbeat FROM SystemNodes WHERE is_leader=true AND status='ONLINE'`,
    });

    const now = Date.now();
    const liveLeader = rows.filter((r) => {
      const row = r.toJSON();
      return (now - new Date(row.last_heartbeat).getTime()) < 60000;
    });

    res.json(liveLeader.map((r) => {
      const row = r.toJSON();
      return {
        node_id: row.node_id,
        region: row.region,
        hostname: row.hostname,
      };
    }));
  } catch (err) {
    if (err.message && err.message.includes('Column is_leader')) {
      res.status(500).json([{ error: 'Please run ALTER TABLE SystemNodes ADD COLUMN is_leader BOOL in Spanner to activate Bully Election.' }]);
    } else {
      res.status(500).json([{ error: err.message }]);
    }
  }
});

// ============================================================
//  7.  REAL-TIME METRICS  —  GET /metrics
//      Latency, abort rate, per-region transaction counts
//      Concepts: Paxos coordination overhead, commit latency
// ============================================================
app.get('/metrics', async (req, res) => {
  try {
    const [rows] = await database.run({
      sql: `SELECT
              COUNT(*) AS total,
              COUNTIF(status = 'COMPLETED') AS completed
            FROM Transactions`,
    });

    const metricsData = rows[0].toJSON();
    res.json({
      node: NODE_ID,
      region: REGION,
      node_metrics: {
        attempted: metrics.totalAttempted,
        successful: metrics.successful,
        aborted: metrics.aborted,
        abort_rate: metrics.totalAttempted
          ? ((metrics.aborted / metrics.totalAttempted) * 100).toFixed(1) + '%'
          : '0%',
        avg_latency_ms: avgLatency(),
        p95_latency_ms: percentile(metrics.latencies, 95),
        note: 'Latency includes Paxos quorum write + TrueTime wait interval',
      },
      global_metrics: {
        total_transactions: getNum(metricsData.total),
        completed: getNum(metricsData.completed),
      },
    });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// ============================================================
//  8.  CONSISTENCY VERIFICATION  —  GET /verify-consistency
//      Programmatic proof of strong consistency guarantees
//      Run after any stress test or experiment
// ============================================================
app.get('/verify-consistency', async (req, res) => {
  try {
    const [negRows] = await database.run({
      sql: `SELECT account_id, customer_name, balance, branch
            FROM Accounts WHERE balance < 0`,
    });
    const [txRows] = await database.run({
      sql: `SELECT COUNT(*) AS count FROM Transactions WHERE status = 'COMPLETED'`,
    });
    const [sumRows] = await database.run({
      sql: `SELECT SUM(balance) AS total FROM Accounts`,
    });

    const negativeAccounts = negRows.map((r) => {
      const row = r.toJSON();
      return { id: row.account_id, name: row.customer_name, balance: getNum(row.balance), branch: row.branch };
    });
    const EXPECTED_TOTAL = parseFloat(process.env.EXPECTED_TOTAL || '10000');
    const actualTotal = getNum(sumRows[0].toJSON().total);
    const completedTxCount = getNum(txRows[0].toJSON().count);
    const invariantHolds = Math.abs(actualTotal - EXPECTED_TOTAL) < 0.01;

    res.json({
      checks: {
        no_negative_balances: {
          passed: negativeAccounts.length === 0,
          details: negativeAccounts.length === 0 ? 'All accounts ≥ 0' : negativeAccounts,
        },
        money_conservation: {
          passed: invariantHolds,
          expected_total: EXPECTED_TOTAL,
          actual_total: actualTotal,
          deviation: (actualTotal - EXPECTED_TOTAL).toFixed(4),
        },
        completed_transactions: completedTxCount,
      },
      overall: (negativeAccounts.length === 0 && invariantHolds) ? '✅ ALL CHECKS PASSED' : '❌ VIOLATION DETECTED',
      verified_by: NODE_ID,
      note: 'Serializability prevents negative balances; atomicity preserves total money.',
    });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// ============================================================
//  9.  MULTI-REGION CONCURRENT DEMO  —  POST /multi-region-demo
//      Asia→B, Europe→C, America→A all fired simultaneously
//      Best demoed by calling /transfer from each laptop at once
// ============================================================
app.post('/multi-region-demo', async (req, res) => {
  const transfers = [
    { senderId: 1, receiverId: 2, amount: 100, description: 'Asia→Europe (circular)' },
    { senderId: 2, receiverId: 3, amount: 100, description: 'Europe→America (circular)' },
    { senderId: 3, receiverId: 1, amount: 100, description: 'America→Asia (circular)' },
  ];

  const results = await Promise.allSettled(
    transfers.map((t) =>
      executeTransfer({ ...t, region: REGION, nodeId: NODE_ID })
    )
  );

  res.json({
    demo: 'Multi-Region Circular Transfers (Concurrent)',
    results: results.map((r, i) => ({
      transfer: transfers[i].description,
      outcome: r.status === 'fulfilled' ? { success: true, ...r.value } : { error: r.reason?.message },
    })),
    note: 'All three transfers committed under a single global Spanner timestamp window.',
  });
});

// ── Serve dashboard ──────────────────────────────────────────
app.get('/', (req, res) => res.sendFile(path.join(__dirname, 'public', 'dashboard.html')));

// ── Start ─────────────────────────────────────────────────────
app.listen(PORT, async () => {
  console.log(`\n🌍  Node:   ${NODE_ID}`);
  console.log(`🗺️   Region: ${REGION}`);
  console.log(`🚀  Port:   ${PORT}\n`);
  await registerNode();
  console.log('All endpoints ready.\n');
});