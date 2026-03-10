#!/usr/bin/env python3
"""
Monad WebSocket Client for Event Streaming
Connects to a Monad RPC node via WebSocket and subscribes to various events.
"""

import asyncio
import json
import logging
from typing import Dict, Any, Optional, List, Callable
from datetime import datetime
import websockets
from websockets.client import WebSocketClientProtocol as WSClient  # Use alias to avoid deprecation warning
from websockets.exceptions import ConnectionClosed, WebSocketException

# For newer versions of websockets, use this instead:
try:
    from websockets.client import ClientConnection as WebSocketClientProtocol
except ImportError:
    WebSocketClientProtocol = WSClient

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class MonadWebSocketClient:
    """WebSocket client for connecting to Monad RPC nodes and subscribing to events."""

    def __init__(self, ws_url: str, reconnect_interval: int = 5):
        """
        Initialize the Monad WebSocket client.

        Args:
            ws_url: WebSocket URL (e.g., 'ws://localhost:8546' or 'wss://node.monad.xyz/ws')
            reconnect_interval: Seconds to wait before reconnection attempts
        """
        self.ws_url = ws_url
        self.reconnect_interval = reconnect_interval
        self.ws: Optional[WebSocketClientProtocol] = None
        self.subscriptions: Dict[str, str] = {}  # method -> subscription_id mapping
        self.request_id = 0
        self.pending_requests: Dict[int, asyncio.Future] = {}
        self.event_handlers: Dict[str, List[Callable]] = {}
        self.running = False

    async def connect(self):
        """Establish WebSocket connection to the Monad node."""
        try:
            logger.info(f"Connecting to {self.ws_url}...")
            self.ws = await websockets.connect(
                self.ws_url,
                ping_interval=20,  # Send ping every 20 seconds
                ping_timeout=10,   # Wait 10 seconds for pong
                max_size=10 * 1024 * 1024  # 10MB max message size
            )
            logger.info("WebSocket connection established successfully")
            self.running = True
            return True
        except Exception as e:
            logger.error(f"Failed to connect: {e}")
            return False

    async def disconnect(self):
        """Close the WebSocket connection."""
        self.running = False
        if self.ws:
            await self.ws.close()
            logger.info("WebSocket connection closed")

    def _get_next_request_id(self) -> int:
        """Get the next request ID for JSON-RPC calls."""
        self.request_id += 1
        return self.request_id

    async def send_request(self, method: str, params: List[Any]) -> Any:
        """
        Send a JSON-RPC request and wait for the response.

        Args:
            method: RPC method name
            params: Method parameters

        Returns:
            The result from the RPC response
        """
        if not self.ws:
            raise ConnectionError("WebSocket not connected")

        request_id = self._get_next_request_id()
        request = {
            "jsonrpc": "2.0",
            "method": method,
            "params": params,
            "id": request_id
        }

        # Create a future for this request
        future = asyncio.Future()
        self.pending_requests[request_id] = future

        # Send the request
        await self.ws.send(json.dumps(request))
        logger.debug(f"Sent request: {request}")

        # Wait for the response
        try:
            result = await asyncio.wait_for(future, timeout=30)
            return result
        except asyncio.TimeoutError:
            self.pending_requests.pop(request_id, None)
            raise TimeoutError(f"Request {request_id} timed out")

    async def subscribe_new_heads(self) -> Optional[str]:
        """
        Subscribe to new block headers.

        Returns:
            Subscription ID if successful, None otherwise
        """
        try:
            subscription_id = await self.send_request("eth_subscribe", ["newHeads"])
            self.subscriptions["newHeads"] = subscription_id
            logger.info(f"Subscribed to newHeads with ID: {subscription_id}")
            return subscription_id
        except Exception as e:
            logger.error(f"Failed to subscribe to newHeads: {e}")
            return None

    async def subscribe_logs(self, filter_params: Optional[Dict[str, Any]] = None) -> Optional[str]:
        """
        Subscribe to log events with optional filtering.

        Args:
            filter_params: Optional filter parameters including:
                - address: Contract address or list of addresses
                - topics: Array of topic filters

        Returns:
            Subscription ID if successful, None otherwise
        """
        try:
            params = ["logs"]
            if filter_params:
                params.append(filter_params)

            subscription_id = await self.send_request("eth_subscribe", params)
            self.subscriptions["logs"] = subscription_id
            logger.info(f"Subscribed to logs with ID: {subscription_id}")
            return subscription_id
        except Exception as e:
            logger.error(f"Failed to subscribe to logs: {e}")
            return None

    async def subscribe_pending_transactions(self) -> Optional[str]:
        """
        Subscribe to pending transactions.

        Returns:
            Subscription ID if successful, None otherwise
        """
        try:
            subscription_id = await self.send_request("eth_subscribe", ["newPendingTransactions"])
            self.subscriptions["newPendingTransactions"] = subscription_id
            logger.info(f"Subscribed to pending transactions with ID: {subscription_id}")
            return subscription_id
        except Exception as e:
            logger.error(f"Failed to subscribe to pending transactions: {e}")
            return None

    async def subscribe_monad_new_heads(self) -> Optional[str]:
        """
        Subscribe to Monad-specific new block headers (includes more detailed info).

        Returns:
            Subscription ID if successful, None otherwise
        """
        try:
            subscription_id = await self.send_request("eth_subscribe", ["monadNewHeads"])
            self.subscriptions["monadNewHeads"] = subscription_id
            logger.info(f"Subscribed to monadNewHeads with ID: {subscription_id}")
            return subscription_id
        except Exception as e:
            logger.error(f"Failed to subscribe to monadNewHeads: {e}")
            return None

    async def unsubscribe(self, subscription_id: str) -> bool:
        """
        Unsubscribe from a specific subscription.

        Args:
            subscription_id: The subscription ID to unsubscribe from

        Returns:
            True if successful, False otherwise
        """
        try:
            result = await self.send_request("eth_unsubscribe", [subscription_id])
            if result:
                # Remove from our tracking
                for key, sub_id in list(self.subscriptions.items()):
                    if sub_id == subscription_id:
                        del self.subscriptions[key]
                        logger.info(f"Unsubscribed from {key} (ID: {subscription_id})")
            return result
        except Exception as e:
            logger.error(f"Failed to unsubscribe: {e}")
            return False

    def add_event_handler(self, event_type: str, handler: Callable):
        """
        Add a custom event handler for specific event types.

        Args:
            event_type: Type of event ('block', 'log', 'pending_tx', etc.)
            handler: Callback function to handle the event
        """
        if event_type not in self.event_handlers:
            self.event_handlers[event_type] = []
        self.event_handlers[event_type].append(handler)
        logger.debug(f"Added handler for {event_type} events")

    async def _handle_subscription_message(self, data: Dict[str, Any]):
        """Handle incoming subscription messages."""
        if data.get("method") == "eth_subscription":
            params = data.get("params", {})
            subscription = params.get("subscription")
            result = params.get("result")

            # Determine the event type based on subscription ID
            event_type = None
            for key, sub_id in self.subscriptions.items():
                if sub_id == subscription:
                    event_type = key
                    break

            if event_type:
                logger.info(f"Received {event_type} event")
                logger.debug(f"Event data: {json.dumps(result, indent=2)}")

                # Call registered handlers
                if event_type in self.event_handlers:
                    for handler in self.event_handlers[event_type]:
                        try:
                            await handler(result) if asyncio.iscoroutinefunction(handler) else handler(result)
                        except Exception as e:
                            logger.error(f"Error in event handler: {e}")

                # Default logging for different event types
                if event_type == "newHeads" or event_type == "monadNewHeads":
                    self._log_block_header(result)
                elif event_type == "logs" or event_type == "monadLogs":
                    self._log_event(result)
                elif event_type == "newPendingTransactions":
                    logger.info(f"Pending transaction: {result}")

    def _log_block_header(self, header: Dict[str, Any]):
        """Log block header information."""
        block_num = int(header.get("number", "0x0"), 16) if header.get("number") else 0
        timestamp = int(header.get("timestamp", "0x0"), 16) if header.get("timestamp") else 0
        dt = datetime.fromtimestamp(timestamp) if timestamp else None

        logger.info(f"New Block #{block_num}")
        logger.info(f"  Hash: {header.get('hash')}")
        logger.info(f"  Parent: {header.get('parentHash')}")
        logger.info(f"  Timestamp: {dt} ({timestamp})")
        logger.info(f"  Gas Used: {int(header.get('gasUsed', '0x0'), 16):,}")
        logger.info(f"  Gas Limit: {int(header.get('gasLimit', '0x0'), 16):,}")
        logger.info(f"  Base Fee: {int(header.get('baseFeePerGas', '0x0'), 16) / 1e9:.2f} Gwei")

        if header.get('transactions'):
            logger.info(f"  Transactions: {len(header['transactions'])}")

    def _log_event(self, log: Dict[str, Any]):
        """Log event/log information."""
        block_num = int(log.get("blockNumber", "0x0"), 16) if log.get("blockNumber") else 0
        log_index = int(log.get("logIndex", "0x0"), 16) if log.get("logIndex") else 0

        logger.info(f"Event Log in Block #{block_num} (Log Index: {log_index})")
        logger.info(f"  Address: {log.get('address')}")
        logger.info(f"  Transaction: {log.get('transactionHash')}")
        logger.info(f"  Topics: {log.get('topics', [])}")
        if log.get('data') and log['data'] != '0x':
            logger.info(f"  Data: {log.get('data')[:66]}...")  # First 32 bytes

    async def _handle_response(self, data: Dict[str, Any]):
        """Handle JSON-RPC responses."""
        request_id = data.get("id")
        if request_id in self.pending_requests:
            future = self.pending_requests.pop(request_id)
            if "result" in data:
                future.set_result(data["result"])
            elif "error" in data:
                future.set_exception(Exception(f"RPC Error: {data['error']}"))

    async def listen(self):
        """
        Main loop for listening to WebSocket messages.
        This should be run in a separate task.
        """
        if not self.ws:
            raise ConnectionError("WebSocket not connected")

        try:
            async for message in self.ws:
                try:
                    data = json.loads(message)

                    # Handle different message types
                    if "method" in data:
                        await self._handle_subscription_message(data)
                    elif "id" in data:
                        await self._handle_response(data)
                    else:
                        logger.debug(f"Unknown message format: {data}")

                except json.JSONDecodeError as e:
                    logger.error(f"Failed to parse message: {e}")
                except Exception as e:
                    logger.error(f"Error handling message: {e}")

        except ConnectionClosed:
            logger.warning("WebSocket connection closed")
            self.running = False
        except Exception as e:
            logger.error(f"Error in listen loop: {e}")
            self.running = False

    async def _message_handler(self):
        """
        Internal message handler that processes messages and routes them appropriately.
        This runs concurrently with sending requests.
        """
        if not self.ws:
            return

        try:
            while self.running:
                try:
                    # Use wait_for to prevent blocking forever
                    message = await asyncio.wait_for(self.ws.recv(), timeout=0.1)
                    data = json.loads(message)

                    # First check if this is a response to a pending request
                    if "id" in data and data["id"] in self.pending_requests:
                        await self._handle_response(data)
                    # Then check if it's a subscription notification
                    elif "method" in data:
                        await self._handle_subscription_message(data)
                    else:
                        logger.debug(f"Unknown message: {data}")

                except asyncio.TimeoutError:
                    continue
                except json.JSONDecodeError as e:
                    logger.error(f"Failed to parse message: {e}")
                except ConnectionClosed:
                    logger.warning("Connection closed in message handler")
                    self.running = False
                    break
                except Exception as e:
                    logger.error(f"Error in message handler: {e}")

        except Exception as e:
            logger.error(f"Fatal error in message handler: {e}")
            self.running = False

    async def run_with_reconnect(self):
        """
        Run the client with automatic reconnection on disconnection.
        """
        while True:
            try:
                if await self.connect():
                    # Re-establish subscriptions after reconnection
                    if self.subscriptions:
                        logger.info("Re-establishing subscriptions...")
                        old_subs = list(self.subscriptions.keys())
                        self.subscriptions.clear()

                        for sub_type in old_subs:
                            if sub_type == "newHeads":
                                await self.subscribe_new_heads()
                            elif sub_type == "logs":
                                await self.subscribe_logs()
                            elif sub_type == "newPendingTransactions":
                                await self.subscribe_pending_transactions()
                            elif sub_type == "monadNewHeads":
                                await self.subscribe_monad_new_heads()

                    # Start listening
                    await self.listen()

            except Exception as e:
                logger.error(f"Connection error: {e}")

            if not self.running:
                break

            logger.info(f"Reconnecting in {self.reconnect_interval} seconds...")
            await asyncio.sleep(self.reconnect_interval)


async def main():
    """Example usage of the Monad WebSocket client."""

    # Configure your Monad node WebSocket endpoint
    # For local node: ws://localhost:8546
    # For remote node: wss://your-node.monad.xyz/ws
    WS_URL = "ws://localhost:8546"

    # Create client
    client = MonadWebSocketClient(WS_URL)

    # Optional: Add custom event handlers
    async def custom_block_handler(block_header):
        """Custom handler for processing block headers."""
        block_num = int(block_header.get("number", "0x0"), 16)
        print(f"\n🔷 Custom Handler: Processing block #{block_num}")
        # Add your custom logic here (e.g., store to database, trigger actions, etc.)

    def custom_log_handler(log):
        """Custom handler for processing logs."""
        print(f"\n📝 Custom Handler: Processing log from {log.get('address')}")
        # Add your custom logic here

    # Register custom handlers
    client.add_event_handler("newHeads", custom_block_handler)
    client.add_event_handler("logs", custom_log_handler)

    # Connect to the node
    if not await client.connect():
        logger.error("Failed to establish connection")
        return

    try:
        # Start the message handler in the background
        message_task = asyncio.create_task(client._message_handler())

        # Subscribe to different event types

        # 1. Subscribe to new block headers
        await client.subscribe_new_heads()

        # 2. Subscribe to logs with optional filtering
        # Example: Subscribe to Transfer events from a specific contract
        # log_filter = {
        #     "address": "0x1234567890123456789012345678901234567890",  # Contract address
        #     "topics": [
        #         "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"  # Transfer event topic
        #     ]
        # }
        # await client.subscribe_logs(log_filter)

        # Or subscribe to all logs (no filter)
        await client.subscribe_logs()

        # 3. Subscribe to pending transactions (optional - can be noisy)
        # Note: This might not be supported on all nodes
        # await client.subscribe_pending_transactions()

        # 4. Subscribe to Monad-specific events (if available)
        # These provide additional details not in standard Ethereum events
        # await client.subscribe_monad_new_heads()

        # Wait for the message handler to complete (it runs until connection closes)
        logger.info("Listening for events... Press Ctrl+C to stop")
        await message_task

    except KeyboardInterrupt:
        logger.info("\nShutting down...")
        client.running = False
    except Exception as e:
        logger.error(f"Unexpected error: {e}")
        client.running = False
    finally:
        # Unsubscribe from all subscriptions
        for sub_name, sub_id in list(client.subscriptions.items()):
            try:
                await client.unsubscribe(sub_id)
            except:
                pass  # Ignore errors during cleanup

        # Disconnect
        await client.disconnect()


if __name__ == "__main__":
    asyncio.run(main())