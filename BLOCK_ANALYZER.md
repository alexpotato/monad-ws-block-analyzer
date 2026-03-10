# Block Performance Monitor

A real-time tool for monitoring Monad block production performance, identifying slow blocks, and analyzing the root causes of performance issues.

## Overview

The Block Performance Monitor streams blocks via WebSocket, calculates timing metrics, and performs deep analysis on blocks that exceed your performance threshold. It helps answer critical questions:

- How long does each block take to produce?
- Which blocks are slow and why?
- Is slowness due to many transactions or a few expensive ones?
- What are the patterns in block timing over time?

## Quick Start

```bash
# Basic usage (default 2.0s threshold)
pipenv run python block_performance_monitor.py

# Monitor with 1.0s threshold
pipenv run python block_performance_monitor.py --threshold 1.0

# Custom configuration
pipenv run python block_performance_monitor.py \
  --ws ws://localhost:8546 \
  --http http://localhost:8545 \
  --threshold 1.5 \
  --window 100
```

## Command-Line Options

| Option | Default | Description |
|--------|---------|-------------|
| `--ws` | `ws://localhost:8546` | WebSocket endpoint URL |
| `--http` | `http://localhost:8545` | HTTP RPC endpoint URL |
| `--threshold` | `2.0` | Slow block threshold in seconds |
| `--window` | `100` | Statistics window size (number of blocks) |

## Output Format

### Normal Block

When blocks are produced within the threshold:

```
✅ Block #123,456 | Time: 0.482s | Txs: 12 | Gas: 1,234,567 (4.1%) | Gas/Tx: 102,880
```

Fields:
- **Block number**: Sequential block height
- **Time**: Seconds since previous block
- **Txs**: Number of transactions in block
- **Gas**: Gas used and utilization percentage
- **Gas/Tx**: Average gas per transaction

### Slow Block Detection

When a block exceeds the threshold, the monitor performs deep analysis:

```
🐌 Block #123,457 | Time: 3.125s | Txs: 45 | Gas: 8,234,567 (27.4%) | Gas/Tx: 183,212

============================================================
🐌 SLOW BLOCK DETECTED: #123457
============================================================
Block time: 3.12s (threshold: 2.0s)
Gas used: 8,234,567 (27.4% utilization)
Transactions: 45
Gas per tx: 183,212

Fetching detailed block data...

🔍 Analysis:
Likely reasons: high_gas_usage (27.4%), concentrated_gas (top 3 txs: 78.2%)

📊 Top Gas Consumers:
  1. 0x1234abcd... → 0x5678efgh... | Gas: 3,456,789 (42.0%)
  2. 0x9012ijkl... → 0x3456mnop... | Gas: 2,123,456 (25.8%)
  3. 0x7890qrst... → 0x1234uvwx... | Gas: 876,543 (10.6%)
  4. 0x4567yzab... → 0x8901cdef... | Gas: 654,321 (7.9%)
  5. 0x2345ghij... → NEW_CONTRACT   | Gas: 543,210 (6.6%)
============================================================
```

## Slow Block Classification

The monitor categorizes slow blocks into four types:

### 1. High Transaction Count
**Trigger**: More than 50 transactions in a single block

**Interpretation**: The block is slow because it contains many transactions, even if individual transactions aren't particularly expensive.

**Example Scenario**: A burst of user activity or bot transactions flooding the network.

### 2. High Gas Usage
**Trigger**: Block utilization exceeds 50% of gas limit

**Interpretation**: The block consumed a significant portion of available gas, indicating heavy computational work.

**Example Scenario**: Multiple complex smart contract interactions in the same block.

### 3. Expensive Transaction
**Trigger**: Any single transaction uses more than 1,000,000 gas

**Interpretation**: At least one transaction performed very expensive computation or storage operations.

**Example Scenarios**:
- Complex DeFi operations (swaps with multiple hops)
- NFT batch minting
- Smart contract deployment
- Large-scale state updates

### 4. Concentrated Gas
**Trigger**: Top 3 transactions consume more than 75% of block's total gas

**Interpretation**: A few transactions dominate the block's computational resources, potentially blocking other transactions.

**Example Scenario**: A single user or contract performing multiple expensive operations.

## Statistics Report

Every 10 blocks, the monitor displays rolling statistics:

```
============================================================
📈 STATISTICS (last 100 blocks)
============================================================
Total blocks: 150
Slow blocks: 3 (2.0%)

Block Time Statistics:
  Average: 0.523s
  Median:  0.485s
  Min:     0.401s
  Max:     3.125s
  StdDev:  0.287s

Slow Block Reasons:
  high_gas_usage: 2 blocks
  concentrated_gas: 2 blocks
  expensive_tx: 1 blocks
  high_tx_count: 0 blocks
============================================================
```

### Interpreting Statistics

- **Average vs Median**: Large difference indicates outliers (slow blocks skewing average)
- **Standard Deviation**: High values indicate inconsistent block times
- **Slow Block Percentage**: Target <5% for healthy network performance
- **Slow Block Reasons**: Identifies dominant performance issues

## Use Cases

### 1. Network Performance Monitoring

Monitor production networks to ensure blocks are produced consistently:

```bash
# Alert on blocks slower than 1.5s
pipenv run python block_performance_monitor.py --threshold 1.5
```

### 2. Load Testing Analysis

During load tests, identify bottlenecks:

```bash
# Aggressive threshold to catch all anomalies
pipenv run python block_performance_monitor.py --threshold 0.8
```

### 3. Smart Contract Optimization

Identify expensive contract interactions:

```bash
# Monitor with detailed analysis
pipenv run python block_performance_monitor.py --threshold 1.0
```

Watch for "expensive_tx" classifications and note the contract addresses in the top gas consumers list.

### 4. Historical Analysis

Use statistics to understand block production patterns over time:

```bash
# Large window for long-term trends
pipenv run python block_performance_monitor.py --window 500
```

## Architecture

### Data Flow

1. **WebSocket Subscription**: Subscribes to `newHeads` events for real-time block headers
2. **Timing Calculation**: Compares current block arrival time with previous block
3. **Threshold Check**: Determines if block is slow based on configurable threshold
4. **Deep Analysis** (for slow blocks only):
   - Fetches full block data via HTTP RPC (`eth_getBlockByNumber`)
   - Batch fetches transaction receipts (`eth_getTransactionReceipt`)
   - Analyzes gas distribution and transaction patterns
5. **Classification**: Categorizes the slow block into one or more reason types
6. **Statistics**: Maintains rolling window of metrics

### Performance Considerations

The monitor is designed for minimal overhead:

- **Normal blocks**: Only processes header data (lightweight)
- **Slow blocks**: Performs additional RPC calls for deep analysis
- **Memory**: Uses `deque` with `maxlen` to prevent memory growth
- **Network**: Batch RPC requests to minimize round trips

### Code Structure

```python
@dataclass
class BlockTiming:
    """Timing and performance data for a block."""
    number: int
    timestamp: int
    arrival_time: float
    gas_used: int
    transaction_count: int
    block_time: Optional[float] = None  # Computed

    def is_slow(self, threshold: float) -> bool:
        return self.block_time is not None and self.block_time > threshold

class BlockPerformanceMonitor:
    """Main monitor class."""

    async def handle_block(self, block_header: Dict):
        """Process incoming block header."""
        # Calculate timing, detect slow blocks

    async def analyze_slow_block(self, block: BlockTiming):
        """Deep dive into why a block was slow."""
        # Fetch full data, analyze patterns

    def print_statistics(self):
        """Print rolling window statistics."""
```

## Customization

### Adjusting Thresholds

The default classifications use these thresholds:

```python
# In analyze_slow_block method
HIGH_TX_COUNT = 50          # transactions
HIGH_GAS_USAGE = 50         # percent
EXPENSIVE_TX = 1_000_000    # gas
CONCENTRATED_GAS = 75       # percent
```

To customize, edit `block_performance_monitor.py:188-200`.

### Adding Custom Event Handlers

You can extend the monitor with custom handlers:

```python
from block_performance_monitor import BlockPerformanceMonitor

monitor = BlockPerformanceMonitor(ws_url="ws://localhost:8546")

async def my_handler(block_header):
    block_num = int(block_header.get("number", "0x0"), 16)
    # Custom logic here (e.g., alert external system)

monitor.client.add_event_handler("newHeads", my_handler)
await monitor.monitor()
```

### Exporting Data

To save results for analysis:

```python
import json

# In your custom handler
results = []

async def collector(block_header):
    results.append({
        "block": int(block_header.get("number", "0x0"), 16),
        "timestamp": int(block_header.get("timestamp", "0x0"), 16),
        "gas_used": int(block_header.get("gasUsed", "0x0"), 16),
    })

# Save after monitoring
with open("block_timings.json", "w") as f:
    json.dump(results, f, indent=2)
```

## Troubleshooting

### No Blocks Appearing

1. Verify WebSocket connection:
   ```bash
   pipenv run python test_monad_connection.py --mode debug
   ```

2. Check if network has activity:
   ```bash
   curl -X POST http://localhost:8545 \
     -H "Content-Type: application/json" \
     -d '{"jsonrpc":"2.0","method":"eth_blockNumber","params":[],"id":1}'
   ```

### All Blocks Marked as Slow

- Your threshold may be too aggressive
- Try increasing: `--threshold 5.0`
- Check network performance with statistics mode

### Analysis Failing

If "Fetching detailed block data..." fails:

1. Verify HTTP RPC endpoint is accessible
2. Check that `eth_getBlockByNumber` and `eth_getTransactionReceipt` are enabled
3. Ensure sufficient RPC rate limits

### Memory Usage Growing

- Reduce window size: `--window 50`
- The `deque` should automatically limit memory, but very long-running sessions may accumulate data in event handlers

## Integration Examples

### Alert System

```python
import aiohttp

async def alert_on_slow_block(block_header):
    block_num = int(block_header.get("number", "0x0"), 16)

    if block_num in monitor.slow_blocks:
        # Send alert
        async with aiohttp.ClientSession() as session:
            await session.post(
                "https://alerts.example.com/webhook",
                json={"block": block_num, "type": "slow_block"}
            )

monitor.client.add_event_handler("newHeads", alert_on_slow_block)
```

### Database Storage

```python
import asyncpg

async def store_block_timing(block_header):
    block_num = int(block_header.get("number", "0x0"), 16)

    # Find our BlockTiming object
    for block in monitor.blocks:
        if block.number == block_num and block.block_time:
            conn = await asyncpg.connect(DATABASE_URL)
            await conn.execute(
                "INSERT INTO block_timings VALUES ($1, $2, $3)",
                block.number, block.timestamp, block.block_time
            )
            await conn.close()
            break
```

### Grafana/Prometheus Metrics

```python
from prometheus_client import Counter, Histogram, start_http_server

block_time_histogram = Histogram('block_production_time', 'Block production time in seconds')
slow_blocks_counter = Counter('slow_blocks_total', 'Total number of slow blocks')

async def export_metrics(block_header):
    block_num = int(block_header.get("number", "0x0"), 16)

    for block in monitor.blocks:
        if block.number == block_num and block.block_time:
            block_time_histogram.observe(block.block_time)
            if block.is_slow(monitor.slow_threshold):
                slow_blocks_counter.inc()
            break

# Start Prometheus HTTP server on port 8000
start_http_server(8000)
monitor.client.add_event_handler("newHeads", export_metrics)
```

## Best Practices

1. **Choose Appropriate Threshold**: Base it on your network's target block time (e.g., if target is 1s, use 1.5-2.0s threshold)

2. **Monitor Continuously**: Run as a long-term daemon to catch intermittent issues

3. **Correlate with Network Events**: Compare slow blocks with:
   - Network congestion periods
   - Large transaction batches
   - Smart contract deployments

4. **Use Statistics**: Focus on trends rather than individual anomalies

5. **Set Up Alerts**: Integrate with monitoring systems for production networks

6. **Archive Results**: Save statistics periodically for historical analysis

## Limitations

- **Clock Skew**: Block times are based on local arrival time, not on-chain timestamps
- **Network Latency**: WAN connections may show inflated block times
- **First Block**: No timing available for the initial block
- **Analysis Overhead**: Deep analysis of slow blocks adds RPC load

## See Also

- [README.md](README.md) - Main project documentation
- [monad_websocket_client.py](monad_websocket_client.py) - Core WebSocket client
- [test_monad_connection.py](test_monad_connection.py) - Connection diagnostics
- [example_event_filter.py](example_event_filter.py) - Event statistics collector
