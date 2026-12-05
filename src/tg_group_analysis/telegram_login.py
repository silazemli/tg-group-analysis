"""Interactive one-off login that creates the Telethon session file used by the worker."""

from __future__ import annotations

import os

from telethon.sync import TelegramClient


def main() -> None:
    api_id = int(os.environ["TG_API_ID"])
    api_hash = os.environ["TG_API_HASH"]
    session = os.getenv("TG_SESSION", "/data/telegram.session")
    with TelegramClient(session, api_id, api_hash) as client:
        client.start()
        print("Session is authorized and saved to", session)


if __name__ == "__main__":
    main()