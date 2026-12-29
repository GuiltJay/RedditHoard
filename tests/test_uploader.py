import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

os.environ.setdefault('API_ID', '12345')
os.environ.setdefault('API_HASH', 'test-api-hash')
os.environ.setdefault('BOT_TOKEN', 'test-bot-token')
os.environ.setdefault('CHANNEL_ID', '12345')

import tg


class FakeClient:
    def __init__(self, fail=False):
        self.fail = fail
        self.sent = 0

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return False

    async def send_photo(self, **kwargs):
        if self.fail:
            raise OSError('simulated connection failure')
        self.sent += 1


class FloodClient(FakeClient):
    async def send_photo(self, **kwargs):
        raise tg.FloodWait(1)


class FakeProgress:
    instances = []

    def __init__(self, total, **kwargs):
        self.total = total
        self.count = 0
        self.instances.append(self)

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def update(self, n):
        self.count += n


class UploaderTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.original_dir = os.getcwd()
        self.tmp = tempfile.TemporaryDirectory()
        os.chdir(self.tmp.name)
        Path('downloads').mkdir()
        Path('downloads/test.jpg').write_bytes(b'test image data')
        FakeProgress.instances.clear()

    def tearDown(self):
        os.chdir(self.original_dir)
        self.tmp.cleanup()

    async def run_with_client(self, client, channel):
        with patch.object(tg, 'Client', return_value=client), \
             patch.object(tg, 'resolve_channel', new=AsyncMock(return_value=channel)), \
             patch.object(tg.asyncio, 'sleep', new=AsyncMock()), \
             patch.object(tg, 'tqdm', FakeProgress):
            await tg.run_uploader()

    async def test_unresolvable_channel_fails(self):
        with self.assertRaises(RuntimeError):
            await self.run_with_client(FakeClient(), None)

    async def test_failed_upload_fails_once(self):
        with self.assertRaisesRegex(RuntimeError, r'1 file'):
            await self.run_with_client(FakeClient(fail=True), 123)
        self.assertEqual(FakeProgress.instances[-1].count, 1)

    async def test_success_and_deduplication(self):
        client = FakeClient()
        await self.run_with_client(client, 123)
        await self.run_with_client(client, 123)
        self.assertEqual(client.sent, 1)
        self.assertEqual([p.count for p in FakeProgress.instances], [1, 1])

    async def test_exhausted_flood_wait_fails_once(self):
        with self.assertRaisesRegex(RuntimeError, r'1 file'):
            await self.run_with_client(FloodClient(), 123)
        self.assertEqual(FakeProgress.instances[-1].count, 1)

    async def test_hash_failure_fails_once(self):
        with patch.object(tg, 'file_hash', return_value=None):
            with self.assertRaisesRegex(RuntimeError, r'1 file'):
                await self.run_with_client(FakeClient(), 123)
        self.assertEqual(FakeProgress.instances[-1].count, 1)


if __name__ == '__main__':
    unittest.main()
