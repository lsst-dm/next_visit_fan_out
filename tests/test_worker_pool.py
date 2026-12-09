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

import json
import unittest
import unittest.mock

import fakeredis

from worker_pool import OUT_OF_WORKERS, ensure_free_workers, idle_workers, return_unclaimed, send_to_inbox

STREAM = "instrument:test"


class WorkerPoolTestCase(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.redis = fakeredis.FakeAsyncRedis()
        await self.redis.xgroup_create(STREAM, "test_consumer_group", id="$", mkstream=True)

    async def asyncTearDown(self):
        await self.redis.aclose()

    async def add_workers(self, group, sent_time, count, state="waiting"):
        """Add prompt processing worker scoreboard entries."""
        for i in range(count):
            entry = {"group": group, "detector": i, "sent_time": sent_time, "state": state}
            await self.redis.hset(f"{STREAM}:workers", f"{group}-{state}-{i}", json.dumps(entry))

    async def add_idle_worker(self, consumer, detector):
        """Add an idle worker's report."""
        entry = {"state": "idle", "detector": detector, "time": 1.0}
        await self.redis.hset(f"{STREAM}:workers", consumer, json.dumps(entry))

    async def queue_messages(self, count):
        """Add messages that no worker has taken yet."""
        for _ in range(count):
            await self.redis.xadd(STREAM, {"groupId": "queued"})


class EnsureFreeWorkersTest(WorkerPoolTestCase):
    """Tests have room for max_workers. New visits add msg_count messages."""

    async def ensure_free_workers(self, sent_time):
        await ensure_free_workers(self.redis, STREAM, max_workers=4, sent_time=sent_time, msg_count=2)

    async def released(self):
        keys = await self.redis.keys(f"{STREAM}:released:*")
        return sorted(key.decode().rsplit(":", 1)[1] for key in keys)

    async def test_room_to_spare(self):
        await self.add_workers("a", 1.0, count=2)
        await self.ensure_free_workers(2.0)
        self.assertEqual(await self.released(), [])

    async def test_oldest_first(self):
        await self.add_workers("a", 1.0, count=2)
        await self.add_workers("b", 2.0, count=2)
        await self.ensure_free_workers(3.0)
        self.assertEqual(await self.released(), ["a"])
        self.assertEqual(await self.redis.get(f"{STREAM}:released:a"), OUT_OF_WORKERS.encode())
        self.assertGreater(await self.redis.ttl(f"{STREAM}:released:a"), 0)

    async def test_more_than_one_visit_if_needed(self):
        await self.add_workers("a", 1.0, count=1)
        await self.add_workers("b", 2.0, count=1)
        await self.add_workers("c", 3.0, count=2)
        await self.ensure_free_workers(4.0)
        self.assertEqual(await self.released(), ["a", "b"])

    async def test_processing_workers_are_kept(self):
        await self.add_workers("a", 1.0, count=2, state="processing")
        await self.add_workers("b", 2.0, count=2)
        await self.ensure_free_workers(3.0)
        self.assertEqual(await self.released(), ["b"])

    async def test_queued_messages_need_workers(self):
        await self.add_workers("a", 1.0, count=1)
        await self.queue_messages(2)
        await self.ensure_free_workers(2.0)
        self.assertEqual(await self.released(), ["a"])

    async def test_released_workers_are_free(self):
        await self.add_workers("a", 1.0, count=2)
        await self.add_workers("b", 2.0, count=2)
        # The workers for "b" haven't left yet, but there's room for them.
        await self.redis.set(f"{STREAM}:released:b", "earlier")
        await self.ensure_free_workers(3.0)
        self.assertEqual(await self.released(), ["b"])

    async def test_idle_workers_are_free(self):
        await self.add_idle_worker("idle-1", detector=1)
        await self.add_idle_worker("idle-2", detector=2)
        await self.add_workers("a", 1.0, count=2)
        await self.ensure_free_workers(2.0)
        self.assertEqual(await self.released(), [])

    async def test_newer_visits_are_kept(self):
        # The new visit was sent before the ones already waiting.
        await self.add_workers("a", 5.0, count=2)
        await self.add_workers("b", 6.0, count=2)
        await self.ensure_free_workers(4.0)
        self.assertEqual(await self.released(), [])


class DetectorAffinityTest(WorkerPoolTestCase):
    async def test_idle_workers(self):
        await self.add_idle_worker("idle-1", detector=1)
        await self.add_idle_worker("idle-2", detector=1)
        await self.add_idle_worker("idle-3", detector=2)
        await self.add_workers("a", 1.0, count=1)
        await self.add_workers("b", 1.0, count=1, state="processing")
        workers = await idle_workers(self.redis, STREAM)
        # One idle worker for each detector.
        self.assertEqual(sorted(workers), [1, 2])
        self.assertIn(workers[1]["consumer"], ["idle-1", "idle-2"])
        self.assertEqual(workers[2]["consumer"], "idle-3")

    async def test_unclaimed_message_goes_to_stream(self):
        async with self.redis.pipeline() as pipe:
            send_to_inbox(pipe, STREAM, {"consumer": "gone", "time": 1.0}, {"groupId": "a", "detector": 1})
            await pipe.execute()
        with unittest.mock.patch("worker_pool.INBOX_WAIT", 0):
            await return_unclaimed(self.redis, STREAM)
        self.assertEqual([fields for _, fields in await self.redis.xrange(STREAM)],
                         [{b"groupId": b"a", b"detector": b"1"}])
        self.assertEqual(await self.redis.exists(f"{STREAM}:inbox:gone", f"{STREAM}:inboxes"), 0)
