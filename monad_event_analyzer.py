#!/usr/bin/env python3
"""
Monad Event Analyzer - Advanced event parsing and analysis
Provides utilities for deep inspection of blocks, transactions, receipts, and traces.
"""

import asyncio
import json
import logging
from typing import Dict, Any, List, Optional
from datetime import datetime
from dataclasses import dataclass, field
from collections import defaultdict
import websockets

logger = logging.getLogger(__name__)


@dataclass
class BlockSummary:
    """Summary of a block and its contents."""
    number: int
    hash: str
    timestamp: int
    gas_used: int
    gas_limit: int
    base_fee: int
    transaction_count: int
    log_count: int = 0
    receipts: List[Dict] = field(default_factory=list)
    traces: List[Dict] = field(default_factory=list)

    @property
    def datetime(self):
        return datetime.fromtimestamp(self.timestamp)

    @property
    def gas_utilization(self):
        return (self.gas_used / self.gas_limit * 100) if self.gas_limit > 0 else 0


class MonadEventAnalyzer:
    """Advanced analyzer for Monad blockchain events."""

    def __init__(self, rpc_url: str):
        """
        Initialize the analyzer with RPC endpoint.

        Args:
            rpc_url: HTTP/HTTPS RPC endpoint (e.g., 'http://localhost:8545')
        """
        self.rpc_url = rpc_url
        self.ws_url = rpc_url.replace("http", "ws").replace("8545", "8546")
        self.request_id = 0
        self.block_cache: Dict[int, BlockSummary] = {}
        self.event_statistics = defaultdict(int)

    async def rpc_call(self, method: str, params: List[Any] = None) -> Any:
        """
        Make an RPC call to the Monad node.

        Args:
            method: RPC method name
            params: Method parameters

        Returns:
            The result from the RPC response
        """
        import aiohttp

        self.request_id += 1
        payload = {
            "jsonrpc": "2.0",
            "method": method,
            "params": params or [],
            "id": self.request_id
        }

        async with aiohttp.ClientSession() as session:
            async with session.post(self.rpc_url, json=payload) as response:
                data = await response.json()
                if "error" in data:
                    raise Exception(f"RPC Error: {data['error']}")
                return data.get("result")

    async def get_block_with_details(self, block_number: int) -> Optional[BlockSummary]:
        """
        Get comprehensive block information including transactions and receipts.

        Args:
            block_number: Block number to fetch

        Returns:
            BlockSummary with all details
        """
        try:
            # Get block with full transaction objects
            block = await self.rpc_call("eth_getBlockByNumber", [hex(block_number), True])
            if not block:
                return None

            summary = BlockSummary(
                number=int(block['number'], 16),
                hash=block['hash'],
                timestamp=int(block['timestamp'], 16),
                gas_used=int(block['gasUsed'], 16),
                gas_limit=int(block['gasLimit'], 16),
                base_fee=int(block.get('baseFeePerGas', '0x0'), 16),
                transaction_count=len(block.get('transactions', []))
            )

            # Get receipts for all transactions
            if block.get('transactions'):
                receipt_batch = []
                for tx in block['transactions']:
                    receipt_batch.append(["eth_getTransactionReceipt", [tx['hash']]])

                # Batch request for all receipts
                receipts = await self._batch_rpc_call(receipt_batch)
                summary.receipts = [r for r in receipts if r]
                summary.log_count = sum(len(r.get('logs', [])) for r in summary.receipts)

            self.block_cache[block_number] = summary
            return summary

        except Exception as e:
            logger.error(f"Error fetching block {block_number}: {e}")
            return None

    async def _batch_rpc_call(self, calls: List[List]) -> List[Any]:
        """
        Make a batch RPC call.

        Args:
            calls: List of [method, params] pairs

        Returns:
            List of results
        """
        import aiohttp

        batch = []
        for i, (method, params) in enumerate(calls):
            batch.append({
                "jsonrpc": "2.0",
                "method": method,
                "params": params,
                "id": i + 1
            })

        async with aiohttp.ClientSession() as session:
            async with session.post(self.rpc_url, json=batch) as response:
                results = await response.json()
                # Sort by ID and return results
                results.sort(key=lambda x: x['id'])
                return [r.get('result') for r in results]

    async def trace_transaction(self, tx_hash: str) -> Optional[Dict]:
        """
        Get detailed trace of a transaction execution.

        Args:
            tx_hash: Transaction hash

        Returns:
            Transaction trace data
        """
        try:
            # Try different trace methods that might be available
            methods = [
                ("debug_traceTransaction", [tx_hash, {"tracer": "callTracer"}]),
                ("trace_transaction", [tx_hash]),
                ("debug_traceTransaction", [tx_hash])
            ]

            for method, params in methods:
                try:
                    trace = await self.rpc_call(method, params)
                    if trace:
                        return trace
                except:
                    continue

            logger.warning(f"No trace available for transaction {tx_hash}")
            return None

        except Exception as e:
            logger.error(f"Error tracing transaction {tx_hash}: {e}")
            return None

    async def analyze_logs(self, logs: List[Dict]) -> Dict[str, Any]:
        """
        Analyze a collection of logs to extract patterns and statistics.

        Args:
            logs: List of log entries

        Returns:
            Analysis results
        """
        analysis = {
            "total_logs": len(logs),
            "unique_addresses": set(),
            "topic_frequency": defaultdict(int),
            "address_frequency": defaultdict(int),
            "events_by_signature": defaultdict(list)
        }

        for log in logs:
            address = log.get('address', '').lower()
            analysis["unique_addresses"].add(address)
            analysis["address_frequency"][address] += 1

            topics = log.get('topics', [])
            if topics:
                # First topic is the event signature
                event_sig = topics[0]
                analysis["topic_frequency"][event_sig] += 1
                analysis["events_by_signature"][event_sig].append(log)

        # Convert sets to lists for JSON serialization
        analysis["unique_addresses"] = list(analysis["unique_addresses"])
        analysis["unique_address_count"] = len(analysis["unique_addresses"])

        # Sort by frequency
        analysis["top_addresses"] = sorted(
            analysis["address_frequency"].items(),
            key=lambda x: x[1],
            reverse=True
        )[:10]

        analysis["top_events"] = sorted(
            analysis["topic_frequency"].items(),
            key=lambda x: x[1],
            reverse=True
        )[:10]

        return analysis

    async def monitor_events_with_analysis(self, duration_seconds: int = 60):
        """
        Monitor events for a specified duration and provide analysis.

        Args:
            duration_seconds: How long to monitor events
        """
        from monad_websocket_client import MonadWebSocketClient

        client = MonadWebSocketClient(self.ws_url)
        collected_blocks = []
        collected_logs = []

        async def block_handler(block_header):
            """Collect block data."""
            block_num = int(block_header.get("number", "0x0"), 16)
            collected_blocks.append(block_header)
            logger.info(f"Collected block #{block_num}")

            # Fetch full block details
            details = await self.get_block_with_details(block_num)
            if details:
                logger.info(f"  Gas utilization: {details.gas_utilization:.2f}%")
                logger.info(f"  Transactions: {details.transaction_count}")
                logger.info(f"  Logs: {details.log_count}")

        async def log_handler(log):
            """Collect log data."""
            collected_logs.append(log)
            self.event_statistics[log.get('address', '').lower()] += 1

        client.add_event_handler("newHeads", block_handler)
        client.add_event_handler("logs", log_handler)

        if await client.connect():
            await client.subscribe_new_heads()
            await client.subscribe_logs()

            # Monitor for specified duration
            logger.info(f"Monitoring events for {duration_seconds} seconds...")
            start_time = datetime.now()

            try:
                await asyncio.wait_for(client.listen(), timeout=duration_seconds)
            except asyncio.TimeoutError:
                logger.info("Monitoring period completed")

            await client.disconnect()

            # Analyze collected data
            elapsed = (datetime.now() - start_time).total_seconds()
            logger.info(f"\n📊 Analysis Report (Duration: {elapsed:.1f}s)")
            logger.info(f"  Blocks collected: {len(collected_blocks)}")
            logger.info(f"  Logs collected: {len(collected_logs)}")

            if collected_blocks:
                avg_block_time = elapsed / len(collected_blocks)
                logger.info(f"  Average block time: {avg_block_time:.2f}s")

            if collected_logs:
                log_analysis = await self.analyze_logs(collected_logs)
                logger.info(f"  Unique contract addresses: {log_analysis['unique_address_count']}")
                logger.info(f"  Top event emitters:")
                for address, count in log_analysis['top_addresses'][:5]:
                    logger.info(f"    {address}: {count} events")

            return {
                "blocks": collected_blocks,
                "logs": collected_logs,
                "statistics": dict(self.event_statistics)
            }


async def main():
    """Example usage of the event analyzer."""

    # Configure your Monad node RPC endpoint
    RPC_URL = "http://localhost:8545"

    analyzer = MonadEventAnalyzer(RPC_URL)

    # Example 1: Get detailed block information
    logger.info("\n📦 Fetching latest block details...")
    latest_block_num = await analyzer.rpc_call("eth_blockNumber")
    if latest_block_num:
        block_num = int(latest_block_num, 16)
        block_details = await analyzer.get_block_with_details(block_num)
        if block_details:
            logger.info(f"Block #{block_details.number}")
            logger.info(f"  Timestamp: {block_details.datetime}")
            logger.info(f"  Gas utilization: {block_details.gas_utilization:.2f}%")
            logger.info(f"  Base fee: {block_details.base_fee / 1e9:.2f} Gwei")
            logger.info(f"  Transactions: {block_details.transaction_count}")
            logger.info(f"  Total logs: {block_details.log_count}")

    # Example 2: Trace a specific transaction (if you have a tx hash)
    # tx_hash = "0x1234567890abcdef..."  # Replace with actual tx hash
    # logger.info(f"\n🔍 Tracing transaction {tx_hash}...")
    # trace = await analyzer.trace_transaction(tx_hash)
    # if trace:
    #     logger.info(f"Trace data: {json.dumps(trace, indent=2)[:500]}...")

    # Example 3: Monitor and analyze events for 30 seconds
    logger.info("\n📡 Starting event monitoring and analysis...")
    results = await analyzer.monitor_events_with_analysis(duration_seconds=30)

    # Save results to file
    with open("event_analysis_results.json", "w") as f:
        json.dump(results, f, indent=2, default=str)
        logger.info("\n💾 Results saved to event_analysis_results.json")


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
    )
    asyncio.run(main())