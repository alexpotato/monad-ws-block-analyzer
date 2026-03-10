#!/usr/bin/env python3
"""
Comprehensive Monad RPC Connection Tester
Combines high-level client testing with low-level protocol debugging.

Usage:
    python test_monad_connection.py               # Quick test with default endpoint
    python test_monad_connection.py --mode full   # Full test suite
    python test_monad_connection.py --mode debug  # Detailed protocol debugging
    python test_monad_connection.py --endpoint ws://custom:8546
"""

import asyncio
import json
import logging
import argparse
from typing import Dict, Any, List, Optional
from datetime import datetime

# For low-level testing
import websockets
import aiohttp

# For high-level testing
from monad_websocket_client import MonadWebSocketClient


class MonadConnectionTester:
    """Comprehensive connection tester for Monad RPC nodes."""

    def __init__(self, mode: str = "quick", verbosity: str = "INFO"):
        self.mode = mode
        self.setup_logging(verbosity)
        self.results = {
            "websocket": {},
            "http": {},
            "client": {},
            "summary": {}
        }

    def setup_logging(self, verbosity: str):
        """Configure logging based on verbosity level."""
        level = getattr(logging, verbosity.upper(), logging.INFO)
        logging.basicConfig(
            level=level,
            format='%(asctime)s - %(levelname)s - %(message)s'
        )
        self.logger = logging.getLogger(__name__)

    async def test_raw_websocket(self, ws_url: str) -> Dict[str, Any]:
        """Test raw WebSocket connectivity and basic RPC methods."""
        results = {
            "connected": False,
            "methods_tested": {},
            "subscriptions": {},
            "errors": []
        }

        self.logger.info(f"Testing raw WebSocket at {ws_url}")

        try:
            async with websockets.connect(
                ws_url,
                ping_interval=None,
                close_timeout=10
            ) as websocket:
                results["connected"] = True
                self.logger.info("✅ WebSocket connection established")

                # Test basic RPC methods
                methods = [
                    ("eth_blockNumber", []),
                    ("eth_chainId", []),
                    ("net_version", []),
                    ("web3_clientVersion", []),
                ]

                for i, (method, params) in enumerate(methods, 1):
                    request = {
                        "jsonrpc": "2.0",
                        "method": method,
                        "params": params,
                        "id": i
                    }

                    try:
                        await websocket.send(json.dumps(request))
                        response = await asyncio.wait_for(websocket.recv(), timeout=5)
                        data = json.loads(response)

                        if "result" in data:
                            results["methods_tested"][method] = "✅ Success"
                            self.logger.debug(f"{method}: {data['result']}")
                        else:
                            results["methods_tested"][method] = f"❌ Error: {data.get('error')}"
                    except asyncio.TimeoutError:
                        results["methods_tested"][method] = "❌ Timeout"
                    except Exception as e:
                        results["methods_tested"][method] = f"❌ {str(e)}"

                # Test subscriptions (only in full/debug mode)
                if self.mode in ["full", "debug"]:
                    subscriptions = ["newHeads", "logs", "newPendingTransactions"]

                    for sub_type in subscriptions:
                        request = {
                            "jsonrpc": "2.0",
                            "method": "eth_subscribe",
                            "params": [sub_type],
                            "id": 100 + len(results["subscriptions"])
                        }

                        try:
                            await websocket.send(json.dumps(request))
                            response = await asyncio.wait_for(websocket.recv(), timeout=5)
                            data = json.loads(response)

                            if "result" in data:
                                results["subscriptions"][sub_type] = "✅ Supported"
                            else:
                                results["subscriptions"][sub_type] = "❌ Not supported"
                        except:
                            results["subscriptions"][sub_type] = "❌ Failed"

        except Exception as e:
            results["errors"].append(str(e))
            self.logger.error(f"WebSocket connection failed: {e}")

        return results

    async def test_http_rpc(self, http_url: str) -> Dict[str, Any]:
        """Test HTTP RPC connectivity."""
        results = {
            "connected": False,
            "methods_tested": {},
            "errors": []
        }

        self.logger.info(f"Testing HTTP RPC at {http_url}")

        try:
            async with aiohttp.ClientSession() as session:
                # Test connection with eth_blockNumber
                payload = {
                    "jsonrpc": "2.0",
                    "method": "eth_blockNumber",
                    "params": [],
                    "id": 1
                }

                async with session.post(http_url, json=payload, timeout=5) as response:
                    if response.status == 200:
                        data = await response.json()
                        if "result" in data:
                            results["connected"] = True
                            block_num = int(data["result"], 16)
                            self.logger.info(f"✅ HTTP RPC working, block: {block_num}")
                            results["methods_tested"]["eth_blockNumber"] = block_num

                # Test additional methods in full mode
                if self.mode in ["full", "debug"] and results["connected"]:
                    methods = [
                        ("eth_gasPrice", []),
                        ("eth_syncing", []),
                        ("net_peerCount", []),
                    ]

                    for method, params in methods:
                        payload = {
                            "jsonrpc": "2.0",
                            "method": method,
                            "params": params,
                            "id": 2
                        }

                        try:
                            async with session.post(http_url, json=payload, timeout=5) as response:
                                data = await response.json()
                                if "result" in data:
                                    results["methods_tested"][method] = data["result"]
                        except Exception as e:
                            results["methods_tested"][method] = f"Error: {e}"

        except Exception as e:
            results["errors"].append(str(e))
            self.logger.error(f"HTTP RPC connection failed: {e}")

        return results

    async def test_client(self, ws_url: str) -> Dict[str, Any]:
        """Test using the MonadWebSocketClient."""
        results = {
            "connected": False,
            "subscriptions": {},
            "events_received": 0,
            "errors": []
        }

        self.logger.info("Testing with MonadWebSocketClient")

        client = MonadWebSocketClient(ws_url)

        # Track events
        events_count = {"blocks": 0, "logs": 0}

        async def count_blocks(block):
            events_count["blocks"] += 1

        async def count_logs(log):
            events_count["logs"] += 1

        client.add_event_handler("newHeads", count_blocks)
        client.add_event_handler("logs", count_logs)

        try:
            if await client.connect():
                results["connected"] = True
                self.logger.info("✅ Client connected successfully")

                # Start message handler
                message_task = asyncio.create_task(client._message_handler())

                # Try subscriptions
                sub_id = await client.subscribe_new_heads()
                if sub_id:
                    results["subscriptions"]["newHeads"] = sub_id
                    self.logger.info(f"✅ Subscribed to newHeads: {sub_id}")

                sub_id = await client.subscribe_logs()
                if sub_id:
                    results["subscriptions"]["logs"] = sub_id
                    self.logger.info(f"✅ Subscribed to logs: {sub_id}")

                # Listen for events briefly
                await asyncio.sleep(3)

                results["events_received"] = events_count["blocks"] + events_count["logs"]
                self.logger.info(f"📊 Received {events_count['blocks']} blocks, {events_count['logs']} logs")

                client.running = False
                await client.disconnect()

        except Exception as e:
            results["errors"].append(str(e))
            self.logger.error(f"Client test failed: {e}")

        return results

    async def run_tests(self, endpoints: List[Dict[str, str]]) -> Dict[str, Any]:
        """Run all tests based on mode."""
        all_results = []

        for endpoint in endpoints:
            self.logger.info(f"\n{'='*60}")
            self.logger.info(f"Testing endpoint: {endpoint.get('name', 'default')}")
            self.logger.info(f"{'='*60}")

            result = {
                "name": endpoint.get("name", "default"),
                "ws_url": endpoint.get("ws"),
                "http_url": endpoint.get("http"),
                "tests": {}
            }

            # Quick mode: Just test basic connectivity
            if self.mode == "quick":
                if endpoint.get("ws"):
                    ws_results = await self.test_raw_websocket(endpoint["ws"])
                    result["tests"]["websocket"] = {
                        "connected": ws_results["connected"],
                        "methods": len([m for m, r in ws_results["methods_tested"].items() if "✅" in str(r)])
                    }

            # Full mode: Test everything
            elif self.mode == "full":
                if endpoint.get("ws"):
                    result["tests"]["websocket"] = await self.test_raw_websocket(endpoint["ws"])
                    result["tests"]["client"] = await self.test_client(endpoint["ws"])

                if endpoint.get("http"):
                    result["tests"]["http"] = await self.test_http_rpc(endpoint["http"])

            # Debug mode: Detailed protocol testing
            elif self.mode == "debug":
                if endpoint.get("ws"):
                    self.logger.setLevel(logging.DEBUG)
                    result["tests"]["websocket"] = await self.test_raw_websocket(endpoint["ws"])
                    result["tests"]["client"] = await self.test_client(endpoint["ws"])

                if endpoint.get("http"):
                    result["tests"]["http"] = await self.test_http_rpc(endpoint["http"])

            all_results.append(result)

        return all_results

    def print_summary(self, results: List[Dict[str, Any]]):
        """Print test results summary."""
        print("\n" + "="*60)
        print("📋 TEST RESULTS SUMMARY")
        print("="*60)

        for endpoint_result in results:
            print(f"\n📍 Endpoint: {endpoint_result['name']}")

            if "websocket" in endpoint_result["tests"]:
                ws = endpoint_result["tests"]["websocket"]
                status = "✅ Connected" if ws.get("connected") else "❌ Failed"
                print(f"  WebSocket: {status}")

                if self.mode != "quick" and ws.get("methods_tested"):
                    print(f"    Methods: {', '.join([m for m, r in ws['methods_tested'].items() if '✅' in str(r)])}")

                if ws.get("subscriptions"):
                    supported = [s for s, r in ws["subscriptions"].items() if "✅" in r]
                    if supported:
                        print(f"    Subscriptions: {', '.join(supported)}")

            if "http" in endpoint_result["tests"]:
                http = endpoint_result["tests"]["http"]
                status = "✅ Connected" if http.get("connected") else "❌ Failed"
                print(f"  HTTP RPC: {status}")

            if "client" in endpoint_result["tests"]:
                client = endpoint_result["tests"]["client"]
                if client.get("connected"):
                    print(f"  Client: ✅ Connected")
                    print(f"    Events received: {client.get('events_received', 0)}")

        print("\n" + "="*60)

        # Recommendations
        print("\n💡 Recommendations:")
        for endpoint_result in results:
            if endpoint_result["tests"]:
                all_connected = all(
                    test.get("connected", False)
                    for test in endpoint_result["tests"].values()
                )

                if all_connected:
                    print(f"  ✅ {endpoint_result['name']}: Ready for use")
                else:
                    print(f"  ⚠️ {endpoint_result['name']}: Check connection settings")


async def main():
    """Main entry point."""
    parser = argparse.ArgumentParser(
        description="Test Monad RPC connections",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  %(prog)s                    # Quick test with localhost
  %(prog)s --mode full        # Full test suite
  %(prog)s --mode debug       # Detailed debugging
  %(prog)s --ws ws://node:8546 --http http://node:8545
  %(prog)s --endpoints endpoints.json
        """
    )

    parser.add_argument(
        "--mode",
        choices=["quick", "full", "debug"],
        default="quick",
        help="Test mode: quick (basic), full (comprehensive), debug (detailed)"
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
        "--endpoints",
        help="JSON file with multiple endpoints to test"
    )

    parser.add_argument(
        "--verbosity",
        choices=["DEBUG", "INFO", "WARNING", "ERROR"],
        default="INFO",
        help="Logging verbosity"
    )

    args = parser.parse_args()

    # Prepare endpoints
    if args.endpoints:
        # Load from JSON file
        with open(args.endpoints, "r") as f:
            endpoints = json.load(f)
    else:
        # Use command line arguments
        endpoints = [{
            "name": "default",
            "ws": args.ws,
            "http": args.http
        }]

    # Run tests
    tester = MonadConnectionTester(mode=args.mode, verbosity=args.verbosity)
    results = await tester.run_tests(endpoints)
    tester.print_summary(results)


if __name__ == "__main__":
    asyncio.run(main())