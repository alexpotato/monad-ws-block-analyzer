# Monad RPC WebSocket Event Listener

A Python toolkit for connecting to Monad RPC nodes via WebSocket and subscribing to blockchain events. This includes tools for real-time event streaming, block analysis, and transaction inspection.

## Features

- **WebSocket Event Streaming**: Real-time subscription to blockchain events
- **Multiple Event Types**: Support for block headers, logs, pending transactions
- **Advanced Analysis**: Deep inspection of blocks, transactions, receipts, and traces
- **Automatic Reconnection**: Resilient connection handling with auto-reconnect
- **Custom Event Handlers**: Extensible architecture for custom event processing
- **Event Statistics**: Built-in analytics and reporting capabilities

## Installation

Using pipenv (recommended):

```bash
# Install pipenv if you haven't already
pip install pipenv

# Install dependencies
pipenv install

# Activate the virtual environment
pipenv shell
```

Or using pip:

```bash
pip install websockets aiohttp
```

## Configuration

Before running, configure your Monad node endpoints:

1. **WebSocket endpoint** (typically port 8546): `ws://localhost:8546` or `wss://your-node.monad.xyz/ws`
2. **HTTP RPC endpoint** (typically port 8545): `http://localhost:8545` or `https://your-node.monad.xyz`

Update these in the scripts:
- `monad_websocket_client.py`: Line ~261 (`WS_URL`)
- `monad_event_analyzer.py`: Line ~319 (`RPC_URL`)

## Usage

### Basic WebSocket Client

The main client for subscribing to events:

```bash
# Using pipenv
pipenv run client

# Or directly
python monad_websocket_client.py
```

This will:
1. Connect to your Monad node via WebSocket
2. Subscribe to new block headers and logs
3. Display real-time event information
4. Automatically reconnect if disconnected

### Event Analyzer

For advanced analysis and monitoring:

```bash
# Using pipenv
pipenv run analyzer

# Or directly
python monad_event_analyzer.py
```

This provides:
- Detailed block information with gas metrics
- Transaction receipt analysis
- Log pattern detection
- 30-second monitoring with statistics
- Results saved to `event_analysis_results.json`

## Subscription Types

### 1. New Block Headers (`newHeads`)
Subscribe to new blocks as they're produced:
```python
await client.subscribe_new_heads()
```

Returns block headers with:
- Block number and hash
- Parent hash
- Timestamp
- Gas used/limit
- Base fee per gas

### 2. Event Logs (`logs`)
Subscribe to contract events with optional filtering:
```python
# All logs
await client.subscribe_logs()

# Filtered logs (e.g., specific contract/event)
log_filter = {
    "address": "0x1234...",  # Contract address
    "topics": ["0xddf2..."]  # Event signature
}
await client.subscribe_logs(log_filter)
```

### 3. Pending Transactions (`newPendingTransactions`)
Subscribe to transactions entering the mempool:
```python
await client.subscribe_pending_transactions()
```

### 4. Monad-Specific Events
Enhanced events with additional Monad-specific information:
```python
await client.subscribe_monad_new_heads()  # Enhanced block headers
```

## Custom Event Handlers

Add your own event processing logic:

```python
async def my_block_handler(block_header):
    block_num = int(block_header.get("number", "0x0"), 16)
    print(f"Processing block #{block_num}")
    # Your custom logic here

client.add_event_handler("newHeads", my_block_handler)
```

## Examples

### Monitor Specific Contract Events

```python
# ERC-20 Transfer events
transfer_topic = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
log_filter = {
    "address": "0xYourTokenAddress",
    "topics": [transfer_topic]
}
await client.subscribe_logs(log_filter)
```

### Analyze Gas Usage Patterns

```python
analyzer = MonadEventAnalyzer(RPC_URL)
block_details = await analyzer.get_block_with_details(block_number)
print(f"Gas utilization: {block_details.gas_utilization:.2f}%")
```

### Trace Transaction Execution

```python
trace = await analyzer.trace_transaction(tx_hash)
if trace:
    print(json.dumps(trace, indent=2))
```

## Output Examples

### Block Header Event
```
2024-01-15 10:30:45 - INFO - New Block #1234567
  Hash: 0xabc123...
  Parent: 0xdef456...
  Timestamp: 2024-01-15 10:30:45 (1705318245)
  Gas Used: 15,234,567
  Gas Limit: 30,000,000
  Base Fee: 25.50 Gwei
  Transactions: 142
```

### Event Log
```
2024-01-15 10:30:46 - INFO - Event Log in Block #1234567 (Log Index: 42)
  Address: 0x123abc...
  Transaction: 0x456def...
  Topics: ['0xddf252...', '0x000000...']
  Data: 0x000000000000000000000000000000000000000000000000002386f26fc10000...
```

### Analysis Report
```
📊 Analysis Report (Duration: 30.0s)
  Blocks collected: 15
  Logs collected: 1,234
  Average block time: 2.0s
  Unique contract addresses: 87
  Top event emitters:
    0xabc123...: 245 events
    0xdef456...: 189 events
    0x789ghi...: 156 events
```

## Development

### Run tests
```bash
pipenv run pytest
```

### Format code
```bash
pipenv run format
```

### Lint code
```bash
pipenv run lint
```

## Troubleshooting

### Connection Issues
- Ensure your Monad node has WebSocket enabled
- Check firewall settings for ports 8545/8546
- Verify node is fully synced

### No Events Received
- Confirm subscriptions were successful (check logs)
- Verify the network has activity
- Check event filters aren't too restrictive

### High Memory Usage
- Reduce monitoring duration
- Add filters to limit events
- Implement data persistence instead of in-memory storage

## Architecture

The toolkit consists of two main components:

1. **WebSocket Client** (`monad_websocket_client.py`)
   - Manages WebSocket connection lifecycle
   - Handles subscriptions and unsubscriptions
   - Routes events to appropriate handlers
   - Implements automatic reconnection

2. **Event Analyzer** (`monad_event_analyzer.py`)
   - Provides RPC interaction utilities
   - Performs deep block/transaction analysis
   - Generates statistics and reports
   - Supports transaction tracing

## License

MIT