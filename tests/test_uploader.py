import os
import base64
import shutil
import sqlite3
import subprocess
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
        self.groups = []
        self.videos = []

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return False

    async def send_photo(self, **kwargs):
        if self.fail:
            raise OSError('simulated connection failure')
        self.sent += 1

    async def send_video(self, **kwargs):
        if self.fail:
            raise OSError('simulated connection failure')
        assert Path(kwargs['video']).is_file()
        assert Path(kwargs['thumb']).is_file()
        assert Path(kwargs['thumb']).read_bytes().startswith(b'\xff\xd8')
        self.videos.append(kwargs)
        self.sent += 1

    async def send_media_group(self, **kwargs):
        if self.fail:
            raise OSError('simulated connection failure')
        media = kwargs['media']
        assert 2 <= len(media) <= 10
        for item in media:
            assert Path(item.media).is_file()
            if isinstance(item, tg.types.InputMediaVideo):
                assert Path(item.thumb).is_file()
                assert Path(item.thumb).read_bytes().startswith(b'\xff\xd8')
                assert item.no_sound
        self.groups.append(media)
        self.sent += len(media)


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

    async def test_photos_are_grouped_in_tens_and_remainder_is_sent(self):
        for index in range(20):
            Path(f'downloads/photo-{index}.jpg').write_bytes(f'unique image {index}'.encode())
        client = FakeClient()
        await self.run_with_client(client, 123)
        self.assertEqual([len(group) for group in client.groups], [10, 10])
        self.assertEqual(client.sent, 21)
        self.assertEqual(FakeProgress.instances[-1].count, 21)
        with sqlite3.connect(tg.DB_FILE) as conn:
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM uploaded').fetchone()[0], 21)

    async def test_duplicates_in_a_pending_album_are_not_sent_twice(self):
        Path('downloads/copy.jpg').write_bytes(Path('downloads/test.jpg').read_bytes())
        Path('downloads/other.jpg').write_bytes(b'different photo')
        client = FakeClient()
        await self.run_with_client(client, 123)
        self.assertEqual([len(group) for group in client.groups], [2])
        self.assertEqual(client.sent, 2)
        self.assertEqual(FakeProgress.instances[-1].count, 3)

    async def test_failed_album_does_not_mark_any_file_uploaded(self):
        Path('downloads/other.jpg').write_bytes(b'another image')
        with self.assertRaisesRegex(RuntimeError, r'2 file'):
            await self.run_with_client(FakeClient(fail=True), 123)
        with sqlite3.connect(tg.DB_FILE) as conn:
            self.assertEqual(conn.execute('SELECT COUNT(*) FROM uploaded').fetchone()[0], 0)
        self.assertEqual(FakeProgress.instances[-1].count, 2)

    @unittest.skipUnless(shutil.which('ffmpeg'), 'FFmpeg is required')
    async def test_gif_is_converted_and_grouped_with_photo(self):
        gif = base64.b64decode('R0lGODlhAQABAIAAAAAAAP///yH5BAEAAAAALAAAAAABAAEAAAIBRAA7')
        Path('downloads/animation.gif').write_bytes(gif)
        client = FakeClient()
        await self.run_with_client(client, 123)
        self.assertEqual([len(group) for group in client.groups], [2])
        video = next(item for item in client.groups[0] if isinstance(item, tg.types.InputMediaVideo))
        self.assertTrue(video.media.endswith('.mp4'))
        self.assertFalse(Path(video.media).exists())
        self.assertFalse(Path(video.thumb).exists())

    @unittest.skipUnless(shutil.which('ffmpeg'), 'FFmpeg is required')
    async def test_short_video_has_thumbnail(self):
        Path('downloads/test.jpg').unlink()
        subprocess.run([
            'ffmpeg', '-hide_banner', '-loglevel', 'error', '-f', 'lavfi',
            '-i', 'color=c=blue:s=64x128:r=10:d=0.2', '-an', '-c:v', 'libx264',
            '-pix_fmt', 'yuv420p', '-y', 'downloads/short.mp4',
        ], check=True)
        client = FakeClient()
        await self.run_with_client(client, 123)
        self.assertEqual(len(client.videos), 1)
        self.assertFalse(client.videos[0]['no_sound'])
        self.assertFalse(Path(client.videos[0]['thumb']).exists())

    @unittest.skipUnless(shutil.which('ffmpeg'), 'FFmpeg is required')
    async def test_reddit_hosted_gif_video_joins_photo_album(self):
        subprocess.run([
            'ffmpeg', '-hide_banner', '-loglevel', 'error', '-f', 'lavfi',
            '-i', 'color=c=blue:s=64x64:r=10:d=0.2', '-an', '-c:v', 'libx264',
            '-pix_fmt', 'yuv420p', '-y', 'downloads/animation.gif.mp4',
        ], check=True)
        client = FakeClient()
        await self.run_with_client(client, 123)
        self.assertEqual([len(group) for group in client.groups], [2])
        video = next(item for item in client.groups[0] if isinstance(item, tg.types.InputMediaVideo))
        self.assertTrue(video.media.endswith('.gif.mp4'))
        self.assertTrue(Path(video.media).exists())
        self.assertFalse(Path(video.thumb).exists())

    @unittest.skipUnless(shutil.which('ffmpeg'), 'FFmpeg is required')
    async def test_non_mp4_video_converts_without_deleting_source(self):
        Path('downloads/test.jpg').unlink()
        subprocess.run([
            'ffmpeg', '-hide_banner', '-loglevel', 'error', '-f', 'lavfi',
            '-i', 'testsrc=size=63x127:rate=5:duration=0.4', '-an', '-c:v', 'ffv1',
            '-y', 'downloads/odd.mkv',
        ], check=True)
        client = FakeClient()
        await self.run_with_client(client, 123)
        self.assertEqual(len(client.videos), 1)
        self.assertTrue(Path('downloads/odd.mkv').is_file())
        self.assertFalse(Path(client.videos[0]['video']).exists())

    @unittest.skipUnless(shutil.which('ffmpeg'), 'FFmpeg is required')
    async def test_single_gif_is_sent_as_silent_video_with_thumbnail(self):
        Path('downloads/test.jpg').unlink()
        gif = base64.b64decode('R0lGODlhAQABAIAAAAAAAP///yH5BAEAAAAALAAAAAABAAEAAAIBRAA7')
        Path('downloads/animation.gif').write_bytes(gif)
        client = FakeClient()
        await self.run_with_client(client, 123)
        self.assertEqual(len(client.videos), 1)
        self.assertTrue(client.videos[0]['no_sound'])

    async def test_video_is_not_uploaded_without_a_thumbnail(self):
        Path('downloads/test.jpg').unlink()
        Path('downloads/broken.mp4').write_bytes(b'broken video')
        client = FakeClient()
        with patch.object(tg, 'generate_thumbnail', return_value=None):
            with self.assertRaisesRegex(RuntimeError, r'1 file'):
                await self.run_with_client(client, 123)
        self.assertEqual(client.sent, 0)

    async def test_failed_gif_conversion_is_reported_without_upload(self):
        Path('downloads/test.jpg').unlink()
        Path('downloads/animation.gif').write_bytes(b'bad gif')
        client = FakeClient()
        with patch.object(tg, 'convert_gif_to_video', return_value=None):
            with self.assertRaisesRegex(RuntimeError, r'1 file'):
                await self.run_with_client(client, 123)
        self.assertEqual(client.sent, 0)


if __name__ == '__main__':
    unittest.main()
