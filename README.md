# Monad RPC WebSocket Event Listener

A Python toolkit for connecting to Monad RPC nodes via WebSocket and subscribing to blockchain events. This includes tools for real-time event streaming, block analysis, and transaction inspection.

## Features

- **WebSocket Event Streaming**: Real-time subscription to blockchain events
- **Multiple Event Types**: Support for block headers, logs, pending transactions
- **Advanced Analysis**: Deep inspection of blocks, transactions, receipts, and traces
- **Automatic Reconnection**: Resilient connection handling with auto-reconnect
- **Custom Event Handlers**: Extensible architecture for custom event processing
- **Event Statistics**: Built-in analytics and reporting capabilities
- **SSH Tunnel Support**: Built-in scripts for secure remote node connections
- **Comprehensive Testing**: Unified diagnostic tool for connection troubleshooting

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

## Quick Start

### Local Node Connection

```bash
# Test connection
pipenv run python test_monad_connection.py

# Start listening to events
pipenv run python monad_websocket_client.py
```

### Remote Node via SSH Tunnel

1. **Configure SSH tunnel** (edit `setup_ssh_tunnel.sh`):
```bash
# Edit the configuration
nano setup_ssh_tunnel.sh

# Update these values:
SSH_USER="your-username"
SSH_HOST="your-node.example.com"
SSH_PORT=22
LOCAL_WS_PORT=8546
REMOTE_WS_PORT=8081  # Your node's WS port
```

2. **Start the tunnel**:
```bash
./setup_ssh_tunnel.sh
```

3. **Connect through the tunnel**:
```bash
# Test connection
pipenv run python test_monad_connection.py

# Start event listener
pipenv run python monad_websocket_client.py
```

## Configuration

Before running, configure your Monad node endpoints:

1. **WebSocket endpoint** (typically port 8546): `ws://localhost:8546` or `wss://your-node.monad.xyz/ws`
2. **HTTP RPC endpoint** (typically port 8545): `http://localhost:8545` or `https://your-node.monad.xyz`

Update these in the scripts:
- `monad_websocket_client.py`: Line ~413 (`WS_URL`)
- `monad_event_analyzer.py`: Line ~319 (`RPC_URL`)
- `test_monad_connection.py`: Use `--ws` and `--http` command-line arguments

## Usage

### Connection Testing

Test your connection with the comprehensive diagnostic tool:

```bash
# Quick connectivity test (default)
pipenv run python test_monad_connection.py

# Full test suite - tests WebSocket, HTTP RPC, and client
pipenv run python test_monad_connection.py --mode full

# Debug mode with verbose output
pipenv run python test_monad_connection.py --mode debug --verbosity DEBUG

# Test custom endpoints
pipenv run python test_monad_connection.py --ws ws://node:8546 --http http://node:8545
```

The test tool provides:
- **Quick mode**: Basic connectivity verification
- **Full mode**: Comprehensive testing of all features
- **Debug mode**: Detailed protocol-level debugging
- Tests both WebSocket and HTTP RPC endpoints
- Validates subscription support
- Counts received events
- Provides clear pass/fail summary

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

### Event Statistics

Collect and analyze event patterns:

```bash
python example_event_filter.py
```

This monitors events for 30 seconds and provides:
- Block processing statistics
- Top active contracts
- Most common event types
- Gas usage patterns
- Average block time

### Block Performance Monitor

Monitor block production performance in real-time:

```bash
# Basic usage
pipenv run python block_performance_monitor.py

# With custom threshold
pipenv run python block_performance_monitor.py --threshold 1.0

# Full configuration
pipenv run python block_performance_monitor.py \
  --ws ws://localhost:8546 \
  --http http://localhost:8545 \
  --threshold 1.5 \
  --window 100
```

This provides:
- Real-time block timing measurements
- Automatic detection of slow blocks (configurable threshold)
- Deep analysis of slow blocks: identifies if slowness is due to many transactions, expensive transactions, or concentrated gas usage
- Rolling statistics on block production (average, median, min, max, standard deviation)
- Classification of slow block types (high transaction count, high gas usage, expensive transactions, concentrated gas)

See [BLOCK_ANALYZER.md](BLOCK_ANALYZER.md) for detailed documentation, output examples, and integration patterns.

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

## Project Structure

```
├── Pipfile                        # Package dependencies for pipenv
├── README.md                      # This documentation
├── SSH_TUNNEL_GUIDE.md            # Detailed SSH tunneling guide
├── BLOCK_ANALYZER.md              # Block performance monitoring guide
├── monad_websocket_client.py     # Core WebSocket client library
├── monad_event_analyzer.py       # Advanced blockchain analysis tool
├── block_performance_monitor.py  # Real-time block performance analyzer
├── example_event_filter.py       # Event statistics collector
├── test_monad_connection.py      # Comprehensive connection tester
└── setup_ssh_tunnel.sh           # SSH tunnel setup script
```

## Files Description

### Core Components

- **`monad_websocket_client.py`**: The main WebSocket client that handles real-time event streaming. Features automatic reconnection, multiple subscription types, and custom event handlers.

- **`monad_event_analyzer.py`**: Advanced analysis tool for deep inspection of blocks, transactions, receipts, and traces. Includes batch RPC calls and transaction tracing.

- **`block_performance_monitor.py`**: Real-time block production performance analyzer. Monitors block timing, identifies slow blocks, and performs deep analysis to determine root causes (high transaction count, expensive transactions, gas concentration). See [BLOCK_ANALYZER.md](BLOCK_ANALYZER.md) for detailed documentation.

- **`example_event_filter.py`**: Statistical analyzer that collects and analyzes event patterns over time. Identifies top contracts, event types, and gas usage patterns.

### Utilities

- **`test_monad_connection.py`**: All-in-one diagnostic tool that tests WebSocket connectivity, HTTP RPC endpoints, and client functionality. Supports quick, full, and debug modes.

- **`setup_ssh_tunnel.sh`**: Bash script for establishing SSH tunnels to remote Monad nodes. Pre-configured with proper keepalive settings and port forwarding.

### Documentation

- **`SSH_TUNNEL_GUIDE.md`**: Comprehensive guide for SSH port forwarding, including examples for various scenarios and security best practices.

- **`BLOCK_ANALYZER.md`**: Complete guide to the block performance monitor tool, including usage examples, output interpretation, classification types, and integration patterns.

## Architecture

The toolkit follows a modular architecture:

1. **Connection Layer**
   - WebSocket protocol handling
   - HTTP RPC fallback
   - SSH tunnel support
   - Automatic reconnection logic

2. **Event Processing Layer**
   - Real-time event streaming
   - Custom event handlers
   - Event filtering and routing
   - Subscription management

3. **Analysis Layer**
   - Block and transaction analysis
   - Event pattern detection
   - Statistical aggregation
   - Transaction tracing

4. **Testing Layer**
   - Protocol-level debugging
   - Connection diagnostics
   - Performance metrics
   - Multi-mode testing

## Performance

Based on testing with Monad devnet:
- **Block time**: ~0.4-0.5 seconds
- **Events per block**: 15-25 average
- **Gas utilization**: 0.8-1.4% typical
- **Connection stability**: Automatic reconnection within 5 seconds
- **Event throughput**: 1,500+ events per 30 seconds

## Troubleshooting

### Connection Issues

If you can't connect to your node:

1. **Test connectivity**:
   ```bash
   pipenv run python test_monad_connection.py --mode debug
   ```

2. **Check SSH tunnel** (for remote nodes):
   ```bash
   # Verify tunnel is running
   ps aux | grep ssh | grep 8546

   # Check port is listening
   lsof -i :8546
   ```

3. **Verify node configuration**:
   - Ensure WebSocket is enabled on the node
   - Check firewall rules for ports 8545/8546
   - Confirm RPC methods are enabled

### No Events Received

1. **Verify subscriptions**:
   ```bash
   # Test in debug mode to see actual messages
   pipenv run python test_monad_connection.py --mode debug --verbosity DEBUG
   ```

2. **Check network activity**:
   - Ensure the network has active transactions
   - Verify your filters aren't too restrictive

3. **Test with different subscription types**:
   - Try `newHeads` first (simplest)
   - Then add `logs` without filters
   - Finally add specific filters if needed

## Contributing

Contributions are welcome! Please ensure:
- Code follows Python PEP 8 style guidelines
- New features include appropriate documentation
- Tests pass with `pipenv run python test_monad_connection.py --mode full`

## License

MIT