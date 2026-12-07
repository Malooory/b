import asyncio
import json
import os
import random

import aiohttp

TOKEN = os.environ["DISCORD_TOKEN"]
GATEWAY = "wss://gateway.discord.gg/?v=10&encoding=json"
REAPPLY_SECONDS = 600
SETTINGS_URL = "https://discord.com/api/v10/users/@me/settings"

GUILD_ID = "1575926901015318669"
VOICE_CHANNEL_ID = "1576945270854258749"

STATUS = "online"  # online, idle, dnd
STATUS_TEXT = "/robloxlarp"  # leave as "" for no status text


def build_activities():
    if not STATUS_TEXT:
        return []
    return [{"type": 4, "name": "Custom Status", "state": STATUS_TEXT}]


async def heartbeat_loop(ws, interval, state):
    await asyncio.sleep(interval * random.random())
    while True:
        await ws.send_json({"op": 1, "d": state["seq"]})
        await asyncio.sleep(interval)


async def save_status_to_account(session):
    if not STATUS_TEXT:
        return
    body = {"status": STATUS, "custom_status": {"text": STATUS_TEXT}}
    headers = {"Authorization": TOKEN, "Content-Type": "application/json"}
    try:
        async with session.patch(SETTINGS_URL, json=body, headers=headers) as resp:
            text = await resp.text()
            print("save status to account, http", resp.status, text[:200], flush=True)
    except Exception as e:
        print("save status error:", repr(e), flush=True)


async def status_keeper(ws, session):
    while True:
        await asyncio.sleep(REAPPLY_SECONDS)
        await save_status_to_account(session)
        await ws.send_json({
            "op": 3,
            "d": {"since": 0, "activities": build_activities(), "status": STATUS, "afk": False},
        })
        print("re-applied status", flush=True)


async def join_voice(ws):
    if not VOICE_CHANNEL_ID.isdigit():
        print("VOICE_CHANNEL_ID is not set, skipping voice join", flush=True)
        return
    await ws.send_json({
        "op": 4,
        "d": {
            "guild_id": GUILD_ID,
            "channel_id": VOICE_CHANNEL_ID,
            "self_mute": True,
            "self_deaf": True,
        },
    })
    print("sent voice join request", flush=True)


async def one_session():
    state = {"seq": None}
    async with aiohttp.ClientSession() as session:
        async with session.ws_connect(GATEWAY, max_msg_size=0) as ws:
            hello = await ws.receive_json()
            interval = hello["d"]["heartbeat_interval"] / 1000.0
            print("connected, interval", interval, flush=True)

            await ws.send_json({
                "op": 2,
                "d": {
                    "token": TOKEN,
                    "properties": {"os": "windows", "browser": "chrome", "device": ""},
                    "presence": {"status": STATUS, "afk": False, "since": 0, "activities": build_activities()},
                },
            })

            hb = asyncio.create_task(heartbeat_loop(ws, interval, state))
            keeper = asyncio.create_task(status_keeper(ws, session))
            try:
                async for msg in ws:
                    if msg.type != aiohttp.WSMsgType.TEXT:
                        break
                    data = json.loads(msg.data)
                    if data.get("s") is not None:
                        state["seq"] = data["s"]
                    op = data["op"]
                    if op == 0 and data.get("t") == "READY":
                        print("READY - logged in, should be online", flush=True)
                        await save_status_to_account(session)
                        await join_voice(ws)
                    elif op == 1:
                        await ws.send_json({"op": 1, "d": state["seq"]})
                    elif op in (7, 9):
                        print("server asked to reconnect, op", op, flush=True)
                        break
            finally:
                hb.cancel()
                keeper.cancel()
            return ws.close_code


async def main():
    while True:
        try:
            code = await one_session()
            print("closed with code", code, flush=True)
            if code == 4004:
                print("TOKEN REJECTED - stopping. Token is invalid or was reset.", flush=True)
                return
        except Exception as e:
            print("error:", repr(e), flush=True)
        await asyncio.sleep(10)


asyncio.run(main())
