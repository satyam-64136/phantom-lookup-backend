"""
generate_session.py
Run this ONCE locally to generate your Telethon StringSession.
Copy the printed string into your .env as TELEGRAM_SESSION=...
"""

import asyncio
from telethon import TelegramClient
from telethon.sessions import StringSession

API_ID   = int(input("Enter API_ID: ").strip())
API_HASH = input("Enter API_HASH: ").strip()


async def main():
    async with TelegramClient(StringSession(), API_ID, API_HASH) as client:
        print("\n✅ Your session string (copy this into .env as TELEGRAM_SESSION):\n")
        print(client.session.save())
        print()


asyncio.run(main())
