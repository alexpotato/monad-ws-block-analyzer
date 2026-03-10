#!/bin/bash

# SSH Port Forwarding Setup for Monad RPC Node
# This script sets up SSH tunnels to forward RPC ports from a remote node to your local machine

# Configuration - UPDATE THESE VALUES
SSH_USER="aelliott"           # Your SSH username
SSH_HOST="devnet8"   # Your node's hostname or IP
SSH_PORT=9022                         # SSH port (default is 22)
SSH_KEY=""                          # Optional: path to SSH key (e.g., ~/.ssh/id_rsa)

# Port forwarding configuration
LOCAL_WS_PORT=8546                  # Local WebSocket port
REMOTE_WS_PORT=8081                 # Remote WebSocket port
LOCAL_HTTP_PORT=8545                # Local HTTP RPC port
REMOTE_HTTP_PORT=8080               # Remote HTTP RPC port

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

echo -e "${GREEN}Setting up SSH tunnel to Monad RPC node...${NC}"
echo "================================================"
echo "Remote host: ${SSH_HOST}"
echo "Local WebSocket: ws://localhost:${LOCAL_WS_PORT}"
echo "Local HTTP RPC: http://localhost:${LOCAL_HTTP_PORT}"
echo "================================================"

# Build SSH command
SSH_CMD="ssh -N"

# Add key if specified
if [ -n "$SSH_KEY" ]; then
    SSH_CMD="$SSH_CMD -i $SSH_KEY"
fi

# Add port forwarding
SSH_CMD="$SSH_CMD -L ${LOCAL_WS_PORT}:localhost:${REMOTE_WS_PORT}"
SSH_CMD="$SSH_CMD -L ${LOCAL_HTTP_PORT}:localhost:${REMOTE_HTTP_PORT}"

# Add SSH connection details
SSH_CMD="$SSH_CMD -p ${SSH_PORT} ${SSH_USER}@${SSH_HOST}"

# Optional: Add these flags for better stability
# -o ServerAliveInterval=60    # Send keepalive every 60 seconds
# -o ServerAliveCountMax=3      # Disconnect after 3 failed keepalives
# -o ExitOnForwardFailure=yes   # Exit if port forwarding fails

SSH_CMD="$SSH_CMD -o ServerAliveInterval=60 -o ServerAliveCountMax=3 -o ExitOnForwardFailure=yes"

echo -e "${YELLOW}Running command:${NC}"
echo "$SSH_CMD"
echo ""
echo -e "${GREEN}The tunnel is running. Press Ctrl+C to stop.${NC}"
echo -e "${GREEN}In another terminal, you can now run:${NC}"
echo "  pipenv run python monad_websocket_client.py"
echo ""

# Execute the SSH tunnel
eval $SSH_CMD

# This will only be reached when the tunnel is closed
echo -e "${RED}SSH tunnel closed.${NC}"
