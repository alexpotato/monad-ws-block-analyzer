#!/usr/bin/env python3
"""
Monad Block Performance Monitor
Tracks block production times and identifies slow blocks with detailed analysis.

Helps answer:
- How long does each block take to produce?
- Which blocks are slow and why?
- Is it due to many transactions or a few expensive ones?
- What are the patterns in block timing?
"""

import asyncio
import json
import logging
import statistics
from typing import Dict, List, Optional, Deque
from datetime import datetime, timedelta
from collections import deque, defaultdict
from dataclasses import dataclass, field
import aiohttp

from monad_websocket_client import MonadWebSocketClient

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


@dataclass
class BlockTiming:
    """Timing and performance data for a block."""
    number: int
    hash: str
    timestamp: int
    arrival_time: float  # When we received the block
    parent_hash: str
    gas_used: int
    gas_limit: int
    transaction_count: int
    base_fee: int

    # Computed fields
    block_time: Optional[float] = None  # Time since previous block
    gas_per_tx: Optional[float] = None
    utilization: Optional[float] = None

    # Detailed analysis (fetched later if slow)
    transactions: List[Dict] = field(default_factory=list)
    receipts: List[Dict] = field(default_factory=list)

    def __post_init__(self):
        if self.transaction_count > 0:
            self.gas_per_tx = self.gas_used / self.transaction_count
        if self.gas_limit > 0:
            self.utilization = (self.gas_used / self.gas_limit) * 100

    @property
    def datetime(self):
        return datetime.fromtimestamp(self.timestamp)

    def is_slow(self, threshold: float) -> bool:
        """Check if this block is slower than threshold."""
        return self.block_time is not None and self.block_time > threshold


class BlockPerformanceMonitor:
    """Monitor and analyze block production performance."""

    def __init__(
        self,
        ws_url: str = "ws://localhost:8546",
        http_url: str = "http://localhost:8545",
        slow_threshold: float = 2.0,  # Consider blocks > 2s as slow
        window_size: int = 100,  # Keep last 100 blocks for statistics
    ):
        self.ws_url = ws_url
        self.http_url = http_url
        self.slow_threshold = slow_threshold
        self.window_size = window_size

        self.client = MonadWebSocketClient(ws_url)
        self.blocks: Deque[BlockTiming] = deque(maxlen=window_size)
        self.previous_block: Optional[BlockTiming] = None

        # Statistics
        self.total_blocks = 0
        self.slow_blocks = 0
        self.block_times: Deque[float] = deque(maxlen=window_size)

        # Categorize slow blocks
        self.slow_reasons = defaultdict(int)  # high_tx_count, high_gas_per_tx, etc.

    async def fetch_block_details(self, block_number: int) -> Optional[Dict]:
        """Fetch full block details including transactions."""
        try:
            async with aiohttp.ClientSession() as session:
                payload = {
                    "jsonrpc": "2.0",
                    "method": "eth_getBlockByNumber",
                    "params": [hex(block_number), True],  # True = full tx objects
                    "id": 1
                }

                async with session.post(self.http_url, json=payload, timeout=5) as response:
                    data = await response.json()
                    return data.get("result")
        except Exception as e:
            logger.error(f"Failed to fetch block {block_number}: {e}")
            return None

    async def fetch_transaction_receipts(self, tx_hashes: List[str]) -> List[Dict]:
        """Fetch receipts for multiple transactions in batch."""
        try:
            async with aiohttp.ClientSession() as session:
                # Build batch request
                batch = [
                    {
                        "jsonrpc": "2.0",
                        "method": "eth_getTransactionReceipt",
                        "params": [tx_hash],
                        "id": i
                    }
                    for i, tx_hash in enumerate(tx_hashes)
                ]

                async with session.post(self.http_url, json=batch, timeout=10) as response:
                    results = await response.json()
                    return [r.get("result") for r in results if r.get("result")]
        except Exception as e:
            logger.error(f"Failed to fetch receipts: {e}")
            return []

    async def analyze_slow_block(self, block: BlockTiming):
        """Deep dive into why a block was slow."""
        logger.info(f"\n{'='*60}")
        logger.info(f"🐌 SLOW BLOCK DETECTED: #{block.number}")
        logger.info(f"{'='*60}")
        logger.info(f"Block time: {block.block_time:.2f}s (threshold: {self.slow_threshold}s)")
        logger.info(f"Gas used: {block.gas_used:,} ({block.utilization:.1f}% utilization)")
        logger.info(f"Transactions: {block.transaction_count}")

        if block.transaction_count > 0:
            logger.info(f"Gas per tx: {block.gas_per_tx:,.0f}")

        # Fetch full block details
        logger.info("\nFetching detailed block data...")
        block_data = await self.fetch_block_details(block.number)

        if not block_data or not block_data.get("transactions"):
            logger.warning("No transaction data available")
            return

        transactions = block_data["transactions"]
        block.transactions = transactions

        # Fetch receipts for gas usage
        tx_hashes = [tx["hash"] for tx in transactions]
        receipts = await self.fetch_transaction_receipts(tx_hashes)
        block.receipts = receipts

        # Analyze transactions
        tx_analysis = []
        for tx, receipt in zip(transactions, receipts):
            if receipt:
                tx_analysis.append({
                    "hash": tx["hash"],
                    "from": tx["from"],
                    "to": tx.get("to", "CONTRACT_CREATION"),
                    "value": int(tx["value"], 16),
                    "gas": int(tx["gas"], 16),
                    "gas_used": int(receipt["gasUsed"], 16),
                    "gas_price": int(tx.get("gasPrice", tx.get("maxFeePerGas", "0x0")), 16),
                })

        if not tx_analysis:
            return

        # Sort by gas used
        tx_analysis.sort(key=lambda x: x["gas_used"], reverse=True)

        # Identify the reason for slowness
        reasons = []

        # Check if many transactions
        if block.transaction_count > 50:
            reasons.append(f"high_tx_count ({block.transaction_count} txs)")
            self.slow_reasons["high_tx_count"] += 1

        # Check if high gas usage
        if block.utilization > 50:
            reasons.append(f"high_gas_usage ({block.utilization:.1f}%)")
            self.slow_reasons["high_gas_usage"] += 1

        # Check for expensive transactions
        top_gas_used = tx_analysis[0]["gas_used"]
        if top_gas_used > 1_000_000:
            reasons.append(f"expensive_tx ({top_gas_used:,} gas)")
            self.slow_reasons["expensive_tx"] += 1

        # Check gas concentration (are a few txs using most gas?)
        if len(tx_analysis) >= 3:
            top_3_gas = sum(tx["gas_used"] for tx in tx_analysis[:3])
            concentration = (top_3_gas / block.gas_used) * 100 if block.gas_used > 0 else 0

            if concentration > 75:
                reasons.append(f"concentrated_gas (top 3 txs: {concentration:.1f}%)")
                self.slow_reasons["concentrated_gas"] += 1

        logger.info(f"\n🔍 Analysis:")
        logger.info(f"Likely reasons: {', '.join(reasons) if reasons else 'unknown'}")

        # Show top gas consumers
        logger.info(f"\n📊 Top Gas Consumers:")
        for i, tx in enumerate(tx_analysis[:5], 1):
            pct = (tx["gas_used"] / block.gas_used * 100) if block.gas_used > 0 else 0
            logger.info(
                f"  {i}. {tx['hash'][:10]}... "
                f"→ {tx['to'][:10] if tx['to'] != 'CONTRACT_CREATION' else 'NEW_CONTRACT'}... "
                f"| Gas: {tx['gas_used']:,} ({pct:.1f}%)"
            )

        logger.info(f"{'='*60}\n")

    async def handle_block(self, block_header: Dict):
        """Process incoming block header."""
        try:
            # Extract block data
            block_num = int(block_header.get("number", "0x0"), 16)
            block_hash = block_header.get("hash", "")
            timestamp = int(block_header.get("timestamp", "0x0"), 16)
            arrival_time = asyncio.get_event_loop().time()
            parent_hash = block_header.get("parentHash", "")
            gas_used = int(block_header.get("gasUsed", "0x0"), 16)
            gas_limit = int(block_header.get("gasLimit", "0x0"), 16)
            base_fee = int(block_header.get("baseFeePerGas", "0x0"), 16)

            # Count transactions
            tx_count = 0
            if "transactions" in block_header:
                tx_count = len(block_header["transactions"])

            # Create timing object
            current_block = BlockTiming(
                number=block_num,
                hash=block_hash,
                timestamp=timestamp,
                arrival_time=arrival_time,
                parent_hash=parent_hash,
                gas_used=gas_used,
                gas_limit=gas_limit,
                transaction_count=tx_count,
                base_fee=base_fee,
            )

            # Calculate block time
            if self.previous_block:
                current_block.block_time = arrival_time - self.previous_block.arrival_time
                self.block_times.append(current_block.block_time)

            # Update statistics
            self.total_blocks += 1
            self.blocks.append(current_block)

            # Display block info
            if current_block.block_time is not None:
                time_str = f"{current_block.block_time:.3f}s"
                emoji = "🐌" if current_block.is_slow(self.slow_threshold) else "✅"

                gas_per_tx_str = f"{current_block.gas_per_tx:,.0f}" if current_block.gas_per_tx else "N/A"

                logger.info(
                    f"{emoji} Block #{block_num:,} | "
                    f"Time: {time_str} | "
                    f"Txs: {tx_count} | "
                    f"Gas: {gas_used:,} ({current_block.utilization:.1f}%) | "
                    f"Gas/Tx: {gas_per_tx_str}"
                )

                # Analyze if slow
                if current_block.is_slow(self.slow_threshold):
                    self.slow_blocks += 1
                    await self.analyze_slow_block(current_block)
            else:
                logger.info(f"✅ Block #{block_num:,} (first block, no timing)")

            self.previous_block = current_block

            # Print statistics every 10 blocks
            if self.total_blocks % 10 == 0:
                self.print_statistics()

        except Exception as e:
            logger.error(f"Error handling block: {e}")

    def print_statistics(self):
        """Print current statistics."""
        if not self.block_times:
            return

        avg_time = statistics.mean(self.block_times)
        median_time = statistics.median(self.block_times)
        min_time = min(self.block_times)
        max_time = max(self.block_times)

        if len(self.block_times) > 1:
            stdev = statistics.stdev(self.block_times)
        else:
            stdev = 0

        logger.info(f"\n{'='*60}")
        logger.info(f"📈 STATISTICS (last {len(self.blocks)} blocks)")
        logger.info(f"{'='*60}")
        logger.info(f"Total blocks: {self.total_blocks}")
        logger.info(f"Slow blocks: {self.slow_blocks} ({self.slow_blocks/self.total_blocks*100:.1f}%)")
        logger.info(f"\nBlock Time Statistics:")
        logger.info(f"  Average: {avg_time:.3f}s")
        logger.info(f"  Median:  {median_time:.3f}s")
        logger.info(f"  Min:     {min_time:.3f}s")
        logger.info(f"  Max:     {max_time:.3f}s")
        logger.info(f"  StdDev:  {stdev:.3f}s")

        if self.slow_reasons:
            logger.info(f"\nSlow Block Reasons:")
            for reason, count in sorted(self.slow_reasons.items(), key=lambda x: x[1], reverse=True):
                logger.info(f"  {reason}: {count} blocks")

        logger.info(f"{'='*60}\n")

    async def monitor(self):
        """Start monitoring block performance."""
        logger.info("🚀 Starting Block Performance Monitor")
        logger.info(f"Slow block threshold: {self.slow_threshold}s")
        logger.info(f"Monitoring window: {self.window_size} blocks\n")

        # Register handler
        self.client.add_event_handler("newHeads", self.handle_block)

        # Connect
        if not await self.client.connect():
            logger.error("Failed to connect to Monad node")
            return

        try:
            # Start message handler
            message_task = asyncio.create_task(self.client._message_handler())

            # Subscribe to new blocks
            sub_id = await self.client.subscribe_new_heads()
            if not sub_id:
                logger.error("Failed to subscribe to newHeads")
                return

            logger.info(f"✅ Subscribed to newHeads: {sub_id}")
            logger.info("Monitoring blocks... Press Ctrl+C to stop\n")

            # Wait for message handler
            await message_task

        except KeyboardInterrupt:
            logger.info("\n\n🛑 Stopping monitor...")
        finally:
            # Final statistics
            self.print_statistics()

            # Clean up
            self.client.running = False
            await self.client.disconnect()


async def main():
    """Main entry point."""
    import argparse

    parser = argparse.ArgumentParser(
        description="Monitor Monad block production performance",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )

    parser.add_argument(
        "--ws",
        default="ws://localhost:8546",
        help="WebSocket endpoint URL"
    )

    parser.add_argument(
        "--http",
        default="http://localhost:8545",
        help="HTTP RPC endpoint URL"
    )

    parser.add_argument(
        "--threshold",
        type=float,
        default=2.0,
        help="Slow block threshold in seconds (default: 2.0)"
    )

    parser.add_argument(
        "--window",
        type=int,
        default=100,
        help="Statistics window size (default: 100 blocks)"
    )

    args = parser.parse_args()

    monitor = BlockPerformanceMonitor(
        ws_url=args.ws,
        http_url=args.http,
        slow_threshold=args.threshold,
        window_size=args.window,
    )

    await monitor.monitor()


if __name__ == "__main__":
    asyncio.run(main())