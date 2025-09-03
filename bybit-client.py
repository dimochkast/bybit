#!/usr/bin/env python3
import asyncio
import json
import logging
from websockets import connect
from datetime import datetime
import redis.asyncio as redis
from typing import Dict, Set, Optional, List
from collections import deque
import sys
import argparse

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('bybit_websocket.log'),
        logging.StreamHandler(sys.stdout)
    ]
)
logger = logging.getLogger(__name__)

class BybitHistoryClient:
    def __init__(self, symbol_number: int, redis_url: str = "redis://localhost:6379"):
        self.redis_url = redis_url
        self.redis_client = None
        self.redis_pool = None
        self.ws = None
        self.symbol_number = symbol_number
        self.symbols: Set[str] = set()
        self.update_queue = deque(maxlen=10000)
        self.BYBIT_WS_URL = "wss://stream.bybit.com/v5/public/spot"
        self.market_data: Dict[str, Dict] = {}
        self.last_update_time: Dict[str, float] = {}
        self.UPDATE_INTERVAL = 0.1  # 100ms between updates for each symbol
        self.VOLUME_RESET_INTERVAL = 86400  # 24 hours in seconds

    async def init_redis(self) -> None:
        """Initialize Redis connection and load symbols"""
        try:
            self.redis_pool = redis.ConnectionPool.from_url(self.redis_url)
            self.redis_client = redis.Redis(connection_pool=self.redis_pool)
            
            # Get all symbol-number pairs
            symbol_numbers = await self.redis_client.hgetall("symbol_numbers")
            
            # Filter symbols with matching number
            for symbol_bytes, number_bytes in symbol_numbers.items():
                symbol = symbol_bytes.decode('utf-8')
                number = int(number_bytes.decode('utf-8'))
                if number == self.symbol_number:
                    self.symbols.add(symbol)
                    self.market_data[symbol] = {
                        "bid": "0.00",
                        "ask": "0.00",
                        "volume": 0.0,
                        "last_trade_time": 0,
                        "last_update_time": 0
                    }
            
            logger.info(f"Initialized {len(self.symbols)} trading pairs for symbol number {self.symbol_number}")
        except Exception as e:
            logger.error(f"Redis initialization error: {e}")
            raise

    def get_subscription_messages(self) -> List[dict]:
        """Generate subscription messages in batches of 10 channels"""
        messages = []
        
        # Subscribe to orderbook
        orderbook_channels = []
        for symbol in self.symbols:
            orderbook_channels.append(f"orderbook.1.{symbol}")
            if len(orderbook_channels) == 10:
                messages.append({
                    "op": "subscribe",
                    "args": orderbook_channels.copy()
                })
                orderbook_channels.clear()
        
        if orderbook_channels:  # Add remaining orderbook channels
            messages.append({
                "op": "subscribe",
                "args": orderbook_channels
            })
        
        # Subscribe to trades
        trade_channels = []
        for symbol in self.symbols:
            trade_channels.append(f"trade.{symbol}")
            if len(trade_channels) == 10:
                messages.append({
                    "op": "subscribe",
                    "args": trade_channels.copy()
                })
                trade_channels.clear()
        
        if trade_channels:  # Add remaining trade channels
            messages.append({
                "op": "subscribe",
                "args": trade_channels
            })
            
        return messages

    async def subscribe(self, websocket) -> None:
        """Subscribe to all channels with rate limiting"""
        try:
            messages = self.get_subscription_messages()
            for message in messages:
                await websocket.send(json.dumps(message))
                logger.info(f"Subscription message sent for {len(message['args'])} channels")
                await asyncio.sleep(1)  # Rate limit subscriptions
        except Exception as e:
            logger.error(f"Error subscribing: {e}")
            raise

    async def process_trade(self, symbol: str, trades: list) -> None:
        """Process incoming trade data and update volumes"""
        try:
            if symbol not in self.market_data:
                return

            market_data = self.market_data[symbol]
            current_time = int(datetime.now().timestamp())

            # Подробный лог о входящих данных
            logger.info(f"Processing trades for {symbol}: {trades}")

            # Расчет объема с учетом цены
            trade_volume = 0
            for trade in trades:
                price = float(trade.get('p', 0))
                quantity = float(trade.get('v', 0))
                trade_volume += price * quantity

            logger.info(f"Calculated trade volume for {symbol}: {trade_volume}")

            if trade_volume > 0:
                # Reset volume if more than 24h passed
                if current_time - market_data["last_trade_time"] > self.VOLUME_RESET_INTERVAL:
                    market_data["volume"] = trade_volume
                    logger.info(f"Reset volume for {symbol}: {trade_volume}")
                else:
                    market_data["volume"] += trade_volume
                    logger.info(f"Updated volume for {symbol}: {market_data['volume']}")

                market_data["last_trade_time"] = current_time
                await self.update_market_data(symbol)
        except Exception as e:
            logger.error(f"Error in process_trade for {symbol}: {e}")

        async def update_market_data(self, symbol: str, orderbook_data: Optional[dict] = None) -> None:
            """Update market data in Redis with rate limiting"""
            try:
                current_time = datetime.now().timestamp()
                market_data = self.market_data[symbol]

                # Проверяем объем
                logger.info(f"Current volume for {symbol}: {market_data['volume']}")

                # Check rate limit
                if current_time - market_data["last_update_time"] < self.UPDATE_INTERVAL:
                    return

                # Update orderbook data if provided
                if orderbook_data:
                    if orderbook_data.get('b') and orderbook_data.get('a'):
                        if len(orderbook_data['b']) > 0 and len(orderbook_data['a']) > 0:
                            market_data["bid"] = orderbook_data['b'][0][0]
                            market_data["ask"] = orderbook_data['a'][0][0]

                # Format data string with actual volume
                data_str = (f"bid:{market_data['bid']}:"
                            f"ask:{market_data['ask']}:"
                            f"vol:{market_data['volume']:.8f}")

                # Use millisecond timestamp for better precision
                timestamp = int(current_time * 1000)
                await self.redis_client.zadd(f"market:{symbol}", {data_str: timestamp})

                market_data["last_update_time"] = current_time
                logger.info(f"Updated {symbol}: {data_str}")

            except Exception as e:
                logger.error(f"Error updating market data for {symbol}: {e}")
            
        except Exception as e:
            logger.error(f"Error updating market data for {symbol}: {e}")


async def handle_message(self, message: str) -> None:
    """Process incoming WebSocket messages"""
    try:
        data = json.loads(message)

        # Log incoming message type
        logger.debug(f"Received message: {message[:200]}...")  # первые 200 символов

        if 'topic' in data and 'data' in data:
            topic = data['topic']
            symbol = topic.split('.')[-1]

            if symbol not in self.symbols:
                return

            if 'trade.' in topic:
                logger.info(f"Trade data received for {symbol}")
                await self.process_trade(symbol, data['data'])
            elif 'orderbook.1.' in topic:
                logger.debug(f"Orderbook data received for {symbol}")
                await self.update_market_data(symbol, data['data'])

    except json.JSONDecodeError:
        logger.error(f"JSON decode error: {message}")
    except Exception as e:
        logger.error(f"Error handling message: {e}")

    async def heartbeat(self, websocket) -> None:
        """Send periodic heartbeat to keep connection alive"""
        while True:
            try:
                await websocket.send(json.dumps({"op": "ping"}))
                await asyncio.sleep(15)
            except Exception:
                break

    async def connect_websocket(self) -> None:
        """Establish and maintain WebSocket connection"""
        reconnect_delay = 5  # Initial reconnect delay in seconds
        max_reconnect_delay = 60  # Maximum reconnect delay
        
        while True:
            try:
                async with connect(self.BYBIT_WS_URL) as websocket:
                    self.ws = websocket
                    logger.info("Connected to WebSocket")
                    reconnect_delay = 5  # Reset delay on successful connection

                    # Start heartbeat
                    heartbeat_task = asyncio.create_task(self.heartbeat(websocket))
                    
                    # Subscribe to channels
                    await self.subscribe(websocket)

                    # Process messages
                    async for message in websocket:
                        await self.handle_message(message)

            except Exception as e:
                logger.error(f"WebSocket error: {e}")
                await asyncio.sleep(reconnect_delay)
                # Exponential backoff for reconnect delay
                reconnect_delay = min(reconnect_delay * 2, max_reconnect_delay)
            finally:
                if 'heartbeat_task' in locals():
                    heartbeat_task.cancel()

    async def cleanup(self) -> None:
        """Cleanup resources"""
        if self.redis_pool:
            await self.redis_pool.disconnect()
        if self.ws:
            await self.ws.close()

    async def run(self) -> None:
        """Main run method"""
        try:
            await self.init_redis()
            await self.connect_websocket()
        finally:
            await self.cleanup()

def parse_arguments() -> argparse.Namespace:
    """Parse command line arguments"""
    parser = argparse.ArgumentParser(
        description='Bybit WebSocket client for specific symbol numbers'
    )
    parser.add_argument(
        'symbol_number',
        type=int,
        help='Symbol number to sync (1-20)'
    )
    parser.add_argument(
        '--redis-url',
        type=str,
        default="redis://localhost:6379",
        help='Redis URL (default: redis://localhost:6379)'
    )
    parser.add_argument(
        '--debug',
        action='store_true',
        help='Enable debug logging'
    )
    return parser.parse_args()

def main() -> None:
    """Main entry point"""
    args = parse_arguments()
    
    if args.debug:
        logger.setLevel(logging.DEBUG)
    
    if not 1 <= args.symbol_number <= 20:
        logger.error("Symbol number must be between 1 and 20")
        sys.exit(1)
    
    client = BybitHistoryClient(args.symbol_number, args.redis_url)
    
    try:
        asyncio.run(client.run())
    except KeyboardInterrupt:
        logger.info(f"Shutting down client for symbol number {args.symbol_number}...")
    except Exception as e:
        logger.error(f"Fatal error: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main()
