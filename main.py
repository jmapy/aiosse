# Copyright (c) 2026 Nathan Zilora
# SPDX-License-Identifier: MIT

import asyncio

from aiosse import EventSource


async def main():
    async with EventSource(
        "https://postman-echo.com/server-events/5", retry_maximum=5, close_event="end"
    ) as source:
        async for event in source:
            print(event)

if __name__ == "__main__":
    asyncio.run(main())
