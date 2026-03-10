#!/usr/bin/env python3
"""
Example: Filtering and analyzing specific events from Monad RPC.
This shows how to track specific contracts, decode event data, and collect statistics.
"""

import asyncio
import json
import logging
from collections import defaultdict
from datetime import datetime
from monad_websocket_client import MonadWebSocketClient

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class EventAnalyzer:
    """Analyze and collect statistics on blockchain events."""

    def __init__(self):
        self.block_count = 0
        self.event_count = 0
        self.gas_used_total = 0
        self.contracts = defaultdict(int)
        self.event_topics = defaultdict(int)
        self.start_time = datetime.now()

    async def handle_block(self, block_header):
        """Process new block headers."""
        self.block_count += 1
        block_num = int(block_header.get("number", "0x0"), 16)
        gas_used = int(block_header.get("gasUsed", "0x0"), 16)
        gas_limit = int(block_header.get("gasLimit", "0x0"), 16)
        base_fee = int(block_header.get("baseFeePerGas", "0x0"), 16)

        self.gas_used_total += gas_used
        utilization = (gas_used / gas_limit * 100) if gas_limit > 0 else 0

        logger.info(f"Block #{block_num} | Gas: {gas_used:,}/{gas_limit:,} ({utilization:.1f}%) | Base Fee: {base_fee/1e9:.2f} Gwei")

    async def handle_log(self, log):
        """Process event logs."""
        self.event_count += 1
        address = log.get("address", "").lower()
        topics = log.get("topics", [])

        self.contracts[address] += 1

        if topics:
            event_sig = topics[0]
            self.event_topics[event_sig] += 1

            # Decode common event signatures
            known_events = {
                "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef": "Transfer",
                "0x8c5be1e5ebec7d5bd14f71427d1e84f3dd0314c0f7b2291e5b200ac8c7c3b925": "Approval",
                "0xe1fffcc4923d04b559f4d29a8bfc6cda04eb5b0d3c460751c2402c5c5cc9109c": "Deposit",
                "0x7fcf532c15f0a6db0bd6d0e038bea71d30d808c7d98cb3bf7268a95bf5081b65": "Withdrawal",
            }

            event_name = known_events.get(event_sig, event_sig[:10] + "...")

            # Only log interesting events (not every single one)
            if self.event_count % 10 == 0 or event_name in known_events:
                logger.debug(f"Event: {event_name} from {address[:10]}...")

    def print_statistics(self):
        """Print collected statistics."""
        elapsed = (datetime.now() - self.start_time).total_seconds()

        print("\n" + "="*60)
        print("📊 EVENT ANALYSIS STATISTICS")
        print("="*60)
        print(f"Duration: {elapsed:.1f} seconds")
        print(f"Blocks processed: {self.block_count}")
        print(f"Events processed: {self.event_count}")

        if self.block_count > 0:
            print(f"Average block time: {elapsed/self.block_count:.2f}s")
            print(f"Average gas used per block: {self.gas_used_total/self.block_count:,.0f}")
            print(f"Events per block: {self.event_count/self.block_count:.1f}")

        print(f"\nTop 5 Active Contracts:")
        for address, count in sorted(self.contracts.items(), key=lambda x: x[1], reverse=True)[:5]:
            percentage = (count / self.event_count * 100) if self.event_count > 0 else 0
            print(f"  {address}: {count} events ({percentage:.1f}%)")

        print(f"\nTop 5 Event Types:")
        for topic, count in sorted(self.event_topics.items(), key=lambda x: x[1], reverse=True)[:5]:
            percentage = (count / self.event_count * 100) if self.event_count > 0 else 0
            print(f"  {topic[:10]}...: {count} occurrences ({percentage:.1f}%)")

        print("="*60)


async def main():
    """Run the event filter and analyzer."""

    # Configuration
    WS_URL = "ws://localhost:8546"
    MONITOR_DURATION = 30  # seconds

    # Create analyzer
    analyzer = EventAnalyzer()

    # Create WebSocket client
    client = MonadWebSocketClient(WS_URL)

    # Register handlers
    client.add_event_handler("newHeads", analyzer.handle_block)
    client.add_event_handler("logs", analyzer.handle_log)

    logger.info(f"Connecting to Monad node at {WS_URL}")

    if not await client.connect():
        logger.error("Failed to connect to node")
        return

    try:
        # Start message handler
        message_task = asyncio.create_task(client._message_handler())

        # Subscribe to events
        logger.info("Subscribing to events...")

        # Subscribe to new blocks
        sub_id = await client.subscribe_new_heads()
        if sub_id:
            logger.info(f"✅ Subscribed to newHeads: {sub_id}")

        # Subscribe to logs with optional filtering
        # Example: Only events from specific contracts
        # log_filter = {
        #     "address": [
        #         "0xa2b0067002df61df015c11b2cf0be4f34fc41cf8",
        #         "0x873e0f8eec61fbea22561f5f33c656684caef998"
        #     ]
        # }
        # sub_id = await client.subscribe_logs(log_filter)

        # Or subscribe to all logs
        sub_id = await client.subscribe_logs()
        if sub_id:
            logger.info(f"✅ Subscribed to logs: {sub_id}")

        # Monitor for specified duration
        logger.info(f"Monitoring events for {MONITOR_DURATION} seconds...")
        logger.info("Press Ctrl+C to stop early\n")

        await asyncio.sleep(MONITOR_DURATION)

        logger.info("Monitoring period complete")

    except KeyboardInterrupt:
        logger.info("\nMonitoring interrupted by user")
    except Exception as e:
        logger.error(f"Error during monitoring: {e}")
    finally:
        # Stop the client
        client.running = False

        # Print statistics
        analyzer.print_statistics()

        # Clean up
        for sub_name, sub_id in list(client.subscriptions.items()):
            try:
                await client.unsubscribe(sub_id)
                logger.debug(f"Unsubscribed from {sub_name}")
            except:
                pass

        await client.disconnect()
        logger.info("Disconnected from node")


if __name__ == "__main__":
    asyncio.run(main())