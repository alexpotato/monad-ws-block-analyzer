# SSH Tunnel Guide for Monad RPC WebSocket Connection

## Quick Start

### 1. Basic SSH Port Forwarding Command

```bash
# Forward remote WebSocket port to local machine
ssh -L 8546:localhost:8546 user@your-node.example.com

# With both WebSocket and HTTP RPC ports
ssh -L 8546:localhost:8546 -L 8545:localhost:8545 user@your-node.example.com

# Keep connection alive and run in background
ssh -N -f -L 8546:localhost:8546 user@your-node.example.com
```

### 2. Command Breakdown

- `-L 8546:localhost:8546` - Forward local port 8546 to remote localhost:8546
- `-N` - Don't execute remote command (just forward ports)
- `-f` - Run in background
- `-o ServerAliveInterval=60` - Send keepalive every 60 seconds
- `-o ServerAliveCountMax=3` - Disconnect after 3 failed keepalives

## Examples

### Example 1: Simple Forwarding

```bash
# Connect to your remote node
ssh -L 8546:localhost:8546 alice@node1.monad.xyz

# Now in another terminal, your Python script connects to localhost
# The WebSocket client will use ws://localhost:8546
```

### Example 2: Using Specific SSH Key

```bash
ssh -i ~/.ssh/monad_node_key \
    -L 8546:localhost:8546 \
    -L 8545:localhost:8545 \
    alice@node1.monad.xyz
```

### Example 3: Non-Standard SSH Port

```bash
# If SSH is on port 2222 instead of 22
ssh -p 2222 \
    -L 8546:localhost:8546 \
    alice@node1.monad.xyz
```

### Example 4: Forwarding from Docker Container

```bash
# If RPC is in a Docker container on the remote host
ssh -L 8546:172.17.0.2:8546 alice@node1.monad.xyz
```

### Example 5: Multiple Nodes

```bash
# Forward different local ports to different remote nodes
ssh -L 8546:localhost:8546 alice@testnet.monad.xyz &
ssh -L 8547:localhost:8546 alice@mainnet.monad.xyz &

# Now you can connect to:
# ws://localhost:8546 -> testnet
# ws://localhost:8547 -> mainnet
```

## Using with the Python Scripts

### 1. With Default Setup

After establishing the SSH tunnel with:
```bash
ssh -L 8546:localhost:8546 user@your-node.example.com
```

The scripts will work with default settings:
```bash
pipenv run python monad_websocket_client.py
```

### 2. With Custom Ports

If you forward to a different local port:
```bash
ssh -L 9546:localhost:8546 user@your-node.example.com
```

Update the script before running:
```python
# In monad_websocket_client.py, change:
WS_URL = "ws://localhost:9546"  # Instead of 8546
```

### 3. Programmatic Configuration

Create a config file for easy switching:

```python
# config.py
import os

# Use environment variable or default
WS_URL = os.getenv('MONAD_WS_URL', 'ws://localhost:8546')
RPC_URL = os.getenv('MONAD_RPC_URL', 'http://localhost:8545')
```

Then run with:
```bash
export MONAD_WS_URL="ws://localhost:8546"
export MONAD_RPC_URL="http://localhost:8545"
pipenv run python monad_websocket_client.py
```

## Advanced Setup Script

Use the provided `setup_ssh_tunnel.sh` script:

1. Edit the configuration:
```bash
nano setup_ssh_tunnel.sh
# Update SSH_USER, SSH_HOST, etc.
```

2. Make it executable:
```bash
chmod +x setup_ssh_tunnel.sh
```

3. Run it:
```bash
./setup_ssh_tunnel.sh
```

## Persistent Tunnel with autossh

For production use, consider `autossh` which automatically reconnects:

```bash
# Install autossh
brew install autossh  # macOS
sudo apt-get install autossh  # Ubuntu/Debian

# Run with autossh
autossh -M 0 -N \
    -o "ServerAliveInterval=60" \
    -o "ServerAliveCountMax=3" \
    -L 8546:localhost:8546 \
    user@your-node.example.com
```

## Security Considerations

1. **Use SSH Keys**: Prefer key-based authentication over passwords
   ```bash
   ssh-keygen -t ed25519 -C "monad-node-access"
   ssh-copy-id user@your-node.example.com
   ```

2. **Restrict Port Binding**: Only bind to localhost
   ```bash
   # Good - only accessible from your machine
   ssh -L 127.0.0.1:8546:localhost:8546 user@node

   # Bad - accessible from any interface
   ssh -L 0.0.0.0:8546:localhost:8546 user@node
   ```

3. **Use SSH Config**: Create `~/.ssh/config` entry:
   ```
   Host monad-node
       HostName your-node.example.com
       User alice
       IdentityFile ~/.ssh/monad_key
       LocalForward 8546 localhost:8546
       LocalForward 8545 localhost:8545
       ServerAliveInterval 60
       ServerAliveCountMax 3
   ```

   Then simply: `ssh monad-node`

## Troubleshooting

### Port Already in Use
```bash
# Check what's using the port
lsof -i :8546

# Kill the process if needed
kill -9 <PID>
```

### Connection Refused
- Verify the remote node has WebSocket enabled
- Check firewall rules on remote server
- Ensure the RPC is listening on localhost (not just 0.0.0.0)

### Testing the Tunnel
```bash
# Test WebSocket connection
curl -H "Connection: Upgrade" \
     -H "Upgrade: websocket" \
     http://localhost:8546

# Test with wscat (install: npm install -g wscat)
wscat -c ws://localhost:8546
```

### Monitoring Tunnel Status
```bash
# Check if tunnel is active
ps aux | grep ssh | grep 8546

# Monitor connection
ssh -v -L 8546:localhost:8546 user@node  # Verbose mode
```

## Complete Example Session

```bash
# Terminal 1: Setup tunnel
ssh -N -L 8546:localhost:8546 -L 8545:localhost:8545 \
    alice@monad-testnet.example.com

# Terminal 2: Run the client
cd ~/claudes/events
pipenv run python monad_websocket_client.py

# You should see:
# 2024-01-15 10:30:45 - INFO - Connecting to ws://localhost:8546...
# 2024-01-15 10:30:45 - INFO - WebSocket connection established successfully
# 2024-01-15 10:30:45 - INFO - Subscribed to newHeads with ID: 0x1234...
# 2024-01-15 10:30:47 - INFO - New Block #1234567
#   Hash: 0xabc123...
#   Parent: 0xdef456...
#   ...
```