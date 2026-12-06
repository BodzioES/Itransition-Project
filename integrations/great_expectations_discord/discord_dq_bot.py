"""Discord bot that triggers the Great Expectations data-quality check.

Commands (type them in the Discord channel):
    !dq        validate the newest weather_*.json (good data)
    !dq bad    validate the same data, deliberately corrupted (shows failures)
    !dqhelp    short help

Config (environment variables, nothing secret is stored in the repo):
    DISCORD_TOKEN   bot token
    DQ_DATA_DIR     folder with weather_*.json files (default: ./data)
"""
from __future__ import annotations

import asyncio
import io
import os

import discord
from discord.ext import commands

import dq_check

TOKEN = os.environ.get("DISCORD_TOKEN", "").strip()
DATA_DIR = os.environ.get("DQ_DATA_DIR", "data")

intents = discord.Intents.default()
intents.message_content = True  # must also be enabled in the Developer Portal
bot = commands.Bot(command_prefix="!", intents=intents, help_command=None)


@bot.event
async def on_ready():
    print(f"Logged in as {bot.user} - waiting for !dq")


@bot.command(name="dqhelp")
async def dqhelp(ctx: commands.Context):
    await ctx.send(
        "`!dq` - check the latest weather file\n"
        "`!dq bad` - same, but with deliberately corrupted data (demo of failures)"
    )


@bot.command(name="dq")
async def dq(ctx: commands.Context, mode: str = "good"):
    bad = mode.lower() == "bad"
    try:
        path = dq_check.find_latest_file(DATA_DIR)
    except FileNotFoundError as e:
        await ctx.send(f"Cannot run the check: {e}")
        return

    await ctx.send(f"Running data quality checks on `{os.path.basename(path)}`"
                   f"{' (corrupted on purpose)' if bad else ''} ...")
    try:
        # Great Expectations is blocking -> run it in a thread
        out = await asyncio.to_thread(dq_check.run_and_report, path, bad)
    except Exception as e:  # report any crash back to the channel
        await ctx.send(f"Check crashed: `{type(e).__name__}: {e}`")
        return

    icon = "✅" if out["success"] else "❌"
    summary = f"{icon} **Data quality {'PASSED' if out['success'] else 'FAILED'}** " \
              f"({out['total'] - out['failed']}/{out['total']} checks passed)"
    body = out["short"]
    if len(body) > 1800:
        body = body[:1800] + "\n..."
    file = discord.File(io.BytesIO(out["full"].encode("utf-8")), filename="dq_report.txt")
    await ctx.send(f"{summary}\n```\n{body}\n```", file=file)


def main():
    if not TOKEN:
        raise SystemExit("DISCORD_TOKEN is not set.")
    bot.run(TOKEN)


if __name__ == "__main__":
    main()
