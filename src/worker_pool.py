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

"""Manage workers waiting for a visit's images.

Coordinated with these Redis keys:

``<stream>:workers``
  Hash with one entry per worker. Value is a JSON with metadata about the
  worker and its current processing state. Fields are set to expire in case
  workers are ungracefully terminated.
``<stream>:released:<group>``
  Fan-Out sets these keys to indicate that workers waiting on images from a
  specific group should stop early. A reason is stored in the value.
"""

import collections
import json
import logging

import redis.asyncio as redis

OUT_OF_WORKERS = "out of workers"

# Must outlast any stream message related to this group.
# Only set to avoid filling Redis over time.
RELEASE_KEY_LIFETIME = 24 * 3600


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
