import argparse
import asyncio
import json
import os
from typing import Any

import aiohttp

from backup_core.downloads import recover_event_to_temp
from backup_core.events import infer_download_url, payload_from_row
from backup_core.state import clear_saved_thread, clear_scrape_tracking
import index_db


def build_filters(args, *, allow_status: bool = True) -> tuple[list[str], list[Any]]:
    where: list[str] = []
    params: list[Any] = []

    if getattr(args, "event_id", None):
        where.append("id=?")
        params.append(args.event_id)
    if getattr(args, "server_name", None):
        where.append("server_name=?")
        params.append(args.server_name)
    if getattr(args, "channel_id", None) is not None:
        where.append("source_channel_id=?")
        params.append(int(args.channel_id))
    if getattr(args, "event_type", "any") != "any":
        where.append("type=?")
        params.append(args.event_type)
    if allow_status and getattr(args, "status", "any") != "any":
        where.append("status=?")
        params.append(args.status)

    return where, params


def select_events(conn, args, *, allow_status: bool = True) -> list[Any]:
    where, params = build_filters(args, allow_status=allow_status)
    sql = "SELECT * FROM events"
    if where:
        sql += " WHERE " + " AND ".join(where)
    sql += " ORDER BY COALESCE(uploaded_at, enqueued_at) DESC, id DESC"
    if getattr(args, "limit", None):
        sql += " LIMIT ?"
        params.append(int(args.limit))
    return conn.execute(sql, params).fetchall()


def reset_rows_to_queued(conn, rows: list[Any]) -> int:
    changed = 0
    for row in rows:
        conn.execute(
            """
            UPDATE events
            SET
                status='queued',
                uploaded_at=NULL,
                backup_guild_id=NULL,
                backup_root_channel_id=NULL,
                backup_thread_id=NULL,
                backup_message_ids_json=NULL
            WHERE id=?
            """,
            (row["id"],),
        )
        changed += 1
    conn.commit()
    return changed


def cmd_summary(args):
    with index_db.connect() as conn:
        rows = select_events(conn, args)

    total = len(rows)
    queued = sum(1 for row in rows if row["status"] == "queued")
    uploaded = sum(1 for row in rows if row["status"] == "uploaded")
    failed = sum(1 for row in rows if row["status"] == "failed")
    queued_files = 0
    missing_local = 0
    recoverable = 0
    uploaded_files = 0

    for row in rows:
        if row["type"] != "file":
            continue
        payload = payload_from_row(row) or {}
        local_path = payload.get("local_path")
        if row["status"] == "queued":
            queued_files += 1
            if not local_path or not os.path.exists(local_path):
                missing_local += 1
                if infer_download_url(payload):
                    recoverable += 1
        elif row["status"] == "uploaded":
            uploaded_files += 1

    print(f"matched_events={total}")
    print(f"queued={queued}")
    print(f"uploaded={uploaded}")
    print(f"failed={failed}")
    print(f"queued_files={queued_files}")
    print(f"queued_files_missing_local_copy={missing_local}")
    print(f"queued_files_recoverable_from_url={recoverable}")
    print(f"uploaded_files={uploaded_files}")


def cmd_requeue(args):
    with index_db.connect() as conn:
        rows = select_events(conn, args)
        changed = reset_rows_to_queued(conn, rows)

    print(f"requeued={changed}")


def cmd_clear_thread(args):
    removed = clear_saved_thread(args.server_name, args.channel_id)
    print(f"thread_mapping_removed={1 if removed else 0}")


async def cmd_recover_files(args):
    with index_db.connect() as conn:
        rows = select_events(conn, args)

    recovered = 0
    skipped_present = 0
    skipped_no_url = 0
    failed = 0

    async with aiohttp.ClientSession() as session:
        with index_db.connect() as conn:
            for row in rows:
                if row["type"] != "file" or row["status"] != "queued":
                    continue

                payload = payload_from_row(row)
                if not payload:
                    failed += 1
                    continue

                local_path = payload.get("local_path")
                if local_path and os.path.exists(local_path):
                    skipped_present += 1
                    continue

                url = infer_download_url(payload)
                if not url:
                    skipped_no_url += 1
                    continue

                try:
                    out_path, filename = await recover_event_to_temp(session, payload)
                    payload["local_path"] = str(out_path)
                    payload["filename"] = filename
                    conn.execute(
                        "UPDATE events SET payload_json=? WHERE id=?",
                        (json.dumps(payload, ensure_ascii=False), row["id"]),
                    )
                    recovered += 1
                except Exception:
                    failed += 1

            conn.commit()

    print(f"recovered={recovered}")
    print(f"already_had_local_copy={skipped_present}")
    print(f"missing_original_url={skipped_no_url}")
    print(f"failed={failed}")


async def cmd_repair_channel(args):
    with index_db.connect() as conn:
        rows = conn.execute(
            """
            SELECT * FROM events
            WHERE server_name=? AND source_channel_id=?
            ORDER BY COALESCE(uploaded_at, enqueued_at) DESC, id DESC
            """,
            (args.server_name, int(args.channel_id)),
        ).fetchall()

        requeued = reset_rows_to_queued(conn, rows)

    removed = clear_saved_thread(args.server_name, args.channel_id)
    tracking_removed = False
    if getattr(args, "reset_scrape", False):
        tracking_removed = clear_scrape_tracking(args.server_name, args.channel_id)

    recovered = 0
    skipped_no_url = 0
    failed = 0

    async with aiohttp.ClientSession() as session:
        with index_db.connect() as conn:
            for row in rows:
                if row["type"] != "file":
                    continue

                payload = payload_from_row(row)
                if not payload:
                    failed += 1
                    continue

                local_path = payload.get("local_path")
                if local_path and os.path.exists(local_path):
                    continue

                url = infer_download_url(payload)
                if not url:
                    skipped_no_url += 1
                    continue

                try:
                    out_path, filename = await recover_event_to_temp(session, payload)
                    payload["local_path"] = str(out_path)
                    payload["filename"] = filename
                    conn.execute(
                        "UPDATE events SET payload_json=? WHERE id=?",
                        (json.dumps(payload, ensure_ascii=False), row["id"]),
                    )
                    recovered += 1
                except Exception:
                    failed += 1

            conn.commit()

    print(f"requeued={requeued}")
    print(f"thread_mapping_removed={1 if removed else 0}")
    print(f"scrape_tracking_removed={1 if tracking_removed else 0}")
    print(f"recovered={recovered}")
    print(f"missing_original_url={skipped_no_url}")
    print(f"failed={failed}")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Repair and recovery helper for backup uploads.")
    sub = parser.add_subparsers(dest="command", required=True)

    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--id", dest="event_id")
    common.add_argument("--server-name")
    common.add_argument("--channel-id", type=int)
    common.add_argument("--type", dest="event_type", choices=("any", "message", "file"), default="any")
    common.add_argument("--status", choices=("any", "queued", "uploaded", "failed"), default="any")
    common.add_argument("--limit", type=int)

    summary = sub.add_parser("summary", parents=[common], help="Show matching event counts and recovery stats.")
    summary.set_defaults(func=cmd_summary)

    requeue = sub.add_parser("requeue", parents=[common], help="Reset matching events to queued for re-upload.")
    requeue.set_defaults(func=cmd_requeue)

    clear_thread = sub.add_parser("clear-thread", help="Forget one saved thread mapping so upload can recreate it.")
    clear_thread.add_argument("--server-name", required=True)
    clear_thread.add_argument("--channel-id", required=True, type=int)
    clear_thread.set_defaults(func=cmd_clear_thread)

    repair_channel = sub.add_parser(
        "repair-channel",
        help="Requeue one channel, clear its saved thread mapping, and restore/re-download missing files.",
    )
    repair_channel.add_argument("--server-name", required=True)
    repair_channel.add_argument("--channel-id", required=True, type=int)
    repair_channel.add_argument(
        "--reset-scrape",
        action="store_true",
        help="Also clear this channel's scrape checkpoint so the scraper can refetch the channel from source.",
    )
    repair_channel.set_defaults(func=cmd_repair_channel)

    recover = sub.add_parser(
        "recover-files",
        parents=[common],
        help="Re-download missing local files for queued file events when the original URL is known.",
    )
    recover.set_defaults(func=cmd_recover_files)

    return parser


def main():
    parser = build_parser()
    args = parser.parse_args()
    result = args.func(args)
    if asyncio.iscoroutine(result):
        asyncio.run(result)


if __name__ == "__main__":
    main()
