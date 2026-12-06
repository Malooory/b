import asyncio
import aiohttp
import os

TOKEN = os.environ["DISCORD_TOKEN"]
GATEWAY = "wss://gateway.discord.gg/?v=10&encoding=json"

async def run():
    while True:
        try:
            async with aiohttp.ClientSession() as session:
                async with session.ws_connect(GATEWAY) as ws:
                    hello = await ws.receive_json()
                    heartbeat_interval = hello["d"]["heartbeat_interval"] / 1000.0
                    await ws.send_json({"op": 2, "d": {"token": TOKEN, "properties": {"os": "windows", "browser": "chrome", "device": ""}, "presence": {"status": "online", "afk": False}}})
                    while True:
                        await asyncio.sleep(heartbeat_interval)
                        await ws.send_json({"op": 1, "d": None})
        except Exception:
            await asyncio.sleep(5)

asyncio.run(run())
