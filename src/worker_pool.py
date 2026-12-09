# This file is part of next_visit_fan_out.
#
# Developed for the LSST Data Management System.
# This product includes software developed by the LSST Project
# (https://www.lsst.org).
# See the COPYRIGHT file at the top-level directory of this distribution
# for details of code ownership.
#
# This program is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License for more details.
#
# You should have received a copy of the GNU General Public License
# along with this program.  If not, see <https://www.gnu.org/licenses/>.

"""Manage workers waiting for a visit's images, and send a detector to an
idle worker that already has its calibs.

Coordinated with these Redis keys:

``<stream>:workers``
  Hash with one entry per worker. Value is a JSON with metadata about the
  worker and its current processing state. Fields are set to expire in case
  workers are ungracefully terminated.
``<stream>:released:<group>``
  Fan-Out sets these keys to indicate that workers waiting on images from a
  specific group should stop early. A reason is stored in the value.
``<stream>:inbox:<consumer>``
  Messages sent directly to an idle worker.
``<stream>:inboxes``
  Hash with one entry per worker Fan-Out sent a message to.
"""

import asyncio
import collections
import json
import logging
import time

import redis.asyncio as redis
from redis.exceptions import WatchError

OUT_OF_WORKERS = "out of workers"

# Must outlast any stream message related to this group.
# Only set to avoid filling Redis over time.
RELEASE_KEY_LIFETIME = 24 * 3600

# Idle workers with precached detectors should be immediately wakeable.
# Work pending after this much time is moved back to the general stream.
INBOX_WAIT = 2.0
# How often to check for pending messages, in seconds.
INBOX_CHECK_INTERVAL = 1.0


async def ensure_free_workers(redis_client: redis.Redis, stream: str, max_workers: int,
                              sent_time: float, msg_count: int) -> None:
    """Tell workers for visits older than this latest one to stop waiting.
    Repeat until enough workers are available for the new visit.

    Parameters
    ----------
    redis_client : `redis.asyncio.Redis`
        The client for the Redis server holding ``stream``.
    stream : `str`
        The stream the new visit is about to be sent to.
    max_workers : `int`
        The most workers that can run at once for ``stream``.
    sent_time : `float`
        When the new visit was sent (``private_sndStamp``).
    msg_count : `int`
        Number of messages in new visit.
    """
    waiting = collections.Counter()
    sent_times = {}
    processing = 0
    for value in await redis_client.hvals(f"{stream}:workers"):
        worker = json.loads(value)
        if worker["state"] == "waiting":
            waiting[worker["group"]] += 1
            sent_times[worker["group"]] = worker["sent_time"]
        elif worker["state"] == "processing":
            processing += 1

    # Don't count already released workers against total in use.
    groups = list(waiting)
    if groups:
        reasons = await redis_client.mget([f"{stream}:released:{group}" for group in groups])
        for group, reason in zip(groups, reasons):
            if reason:
                del waiting[group]

    # Use stream `lag` to indicate extra backlog.
    consumer_groups = await redis_client.xinfo_groups(stream)
    if len(consumer_groups) != 1:
        raise RuntimeError(f"Expected one consumer group on {stream}, found {len(consumer_groups)}.")
    queued = consumer_groups[0]["lag"] or 0

    shortfall = processing + sum(waiting.values()) + queued + msg_count - max_workers
    for group in sorted(waiting, key=sent_times.get):
        if shortfall <= 0 or sent_times[group] >= sent_time:
            break
        await redis_client.set(f"{stream}:released:{group}", OUT_OF_WORKERS, ex=RELEASE_KEY_LIFETIME)
        logging.info("OUT_OF_WORKERS: Released group %s on %s: %s.", group, stream, OUT_OF_WORKERS)
        shortfall -= waiting[group]


async def idle_workers(redis_client: redis.Redis, stream: str) -> dict[int, dict]:
    """Find idle workers with cached detector calibrations.

    A worker is sent one message for each time it reports. If it does not
    report again, it may be gone, and it is left out.

    Returns
    -------
    workers : `dict` [`int`, `dict`]
        One idle worker for each detector that has any: its report, with its
        consumer name added as ``consumer``.
    """
    inboxes = await redis_client.hgetall(f"{stream}:inboxes")
    workers = {}
    for consumer, report in (await redis_client.hgetall(f"{stream}:workers")).items():
        worker = json.loads(report)
        if worker["state"] != "idle":
            continue
        sent = inboxes.get(consumer)
        if sent and json.loads(sent)["reported"] == worker["time"]:
            continue
        worker["consumer"] = consumer.decode()
        workers[worker["detector"]] = worker
    return workers


def send_to_inbox(pipe: redis.client.Pipeline, stream: str, worker: dict, message: dict) -> None:
    """Add sending ``message`` to one of `idle_workers` to a transaction."""
    pipe.rpush(f"{stream}:inbox:{worker['consumer']}", json.dumps(message))
    sent = {"sent": time.time(), "reported": worker["time"]}
    pipe.hset(f"{stream}:inboxes", worker["consumer"], json.dumps(sent))


async def return_unclaimed(redis_client: redis.Redis, stream: str) -> None:
    """Move the messages that workers did not take from their inboxes to
    ``stream``, where any worker can take them.

    A message is left in an inbox if its worker died, or took another
    message just before this one arrived.
    """
    inboxes = await redis_client.hgetall(f"{stream}:inboxes")
    if not inboxes:
        return
    reports = await redis_client.hgetall(f"{stream}:workers")
    for consumer, sent in inboxes.items():
        sent = json.loads(sent)
        if time.time() - sent["sent"] < INBOX_WAIT:
            continue
        report = json.loads(reports.get(consumer, "{}"))
        consumer = consumer.decode()
        inbox = f"{stream}:inbox:{consumer}"
        async with redis_client.pipeline() as pipe:
            # The transaction does nothing if the inbox changes after this.
            await pipe.watch(inbox)
            messages = await pipe.lrange(inbox, 0, -1)
            pipe.multi()
            pipe.delete(inbox)
            for message in messages:
                pipe.xadd(stream, json.loads(message))
            if report.get("time") != sent["reported"]:
                # The worker has reported since, or is gone. Otherwise
                # `idle_workers` still needs this entry.
                pipe.hdel(f"{stream}:inboxes", consumer)
            try:
                await pipe.execute()
            except WatchError:
                # The worker took its message just now. Look again next time.
                continue
        if messages:
            logging.info("Worker %s did not take %d messages; moved them to %s.",
                         consumer, len(messages), stream)


async def return_unclaimed_regularly(redis_client: redis.Redis, streams: set[str]) -> None:
    """Call `return_unclaimed` for each stream every `INBOX_CHECK_INTERVAL`
    seconds, until canceled.
    """
    while True:
        await asyncio.sleep(INBOX_CHECK_INTERVAL)
        for stream in streams:
            try:
                await return_unclaimed(redis_client, stream)
            except Exception as e:
                logging.warning("Could not check the inboxes on %s: %s", stream, e)
