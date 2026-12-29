import importlib.util
import os
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch


SOURCE = Path(__file__).resolve().parents[1] / 'main.py'


class Submission:
    def __init__(self, post_id, created_utc):
        self.id = post_id
        self.created_utc = created_utc
        self.subreddit = SimpleNamespace(display_name='test')
        self.url = f'https://i.redd.it/{post_id}.jpg'
        self.gallery_data = None
        self.media_metadata = None
        self.media = None


class ScraperTest(unittest.TestCase):
    def setUp(self):
        self.original_dir = os.getcwd()
        self.tmp = tempfile.TemporaryDirectory()
        os.chdir(self.tmp.name)
        env = {'CLIENT_ID': 'id', 'CLIENT_SECRET': 'secret', 'USER_AGENT': 'test',
               'USERNAME': 'user', 'PASSWORD': 'password', 'PRAW_CHECK_FOR_UPDATES': 'false'}
        self.env_patch = patch.dict(os.environ, env)
        self.env_patch.start()
        spec = importlib.util.spec_from_file_location('reddithoard_test_scraper', SOURCE)
        self.scraper = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(self.scraper)
        self.submission_patch = patch.object(self.scraper.praw.models, 'Submission', Submission)
        self.submission_patch.start()

    def tearDown(self):
        self.scraper._db_conn.close()
        self.submission_patch.stop()
        self.env_patch.stop()
        os.chdir(self.original_dir)
        self.tmp.cleanup()

    def test_old_saved_and_home_posts_are_processed_but_old_sub_posts_are_skipped(self):
        old = time.time() - 365 * 24 * 3600
        with patch.object(self.scraper, 'download_file', return_value=1) as download:
            self.assertEqual(self.scraper.process_post(Submission('home', old), 'home'), 1)
            self.assertEqual(self.scraper.process_post(Submission('saved', old), 'saved'), 1)
            self.assertEqual(self.scraper.process_post(Submission('sub', old), 'sub'), 0)
        self.assertEqual(download.call_count, 2)
        self.assertTrue(self.scraper.post_exists('saved'))
        self.assertTrue(self.scraper.post_exists('home'))
        self.assertFalse(self.scraper.post_exists('sub'))

    def test_saved_copy_wins_when_the_same_post_appears_in_home(self):
        old = time.time() - 365 * 24 * 3600
        home = Submission('same', old)
        saved = Submission('same', old)
        other = Submission('other', time.time())
        candidates = self.scraper.deduplicate_candidates([
            (home, 'home'), (object(), 'saved'), (saved, 'saved'), (other, 'home'),
        ])
        self.assertEqual(candidates, [(saved, 'saved'), (other, 'home')])

    def test_reddit_hosted_gif_is_marked_for_album_upload(self):
        post = Submission('animated', time.time())
        post.media = {'reddit_video': {'fallback_url': 'https://v.redd.it/example.mp4', 'is_gif': True}}
        with patch.object(self.scraper, 'download_file', return_value=1) as download:
            self.assertEqual(self.scraper.process_post(post, 'home'), 1)
        self.assertTrue(download.call_args.args[1].endswith('.gif.mp4'))

    def test_gallery_animated_item_is_marked_for_album_upload(self):
        post = Submission('gallery', time.time())
        post.gallery_data = {'items': [{'media_id': 'animated'}]}
        post.media_metadata = {'animated': {'status': 'valid', 's': {'mp4': 'https://example.test/a.mp4?x=1&amp;y=2'}}}
        with patch.object(self.scraper, 'download_file', return_value=1) as download:
            self.assertEqual(self.scraper.process_post(post, 'saved'), 1)
        self.assertTrue(download.call_args.args[1].endswith('.gif.mp4'))
        self.assertEqual(download.call_args.args[0], 'https://example.test/a.mp4?x=1&y=2')

    def test_image_with_nonvideo_media_is_not_skipped(self):
        post = Submission('image', time.time())
        post.media = {'oembed': {'type': 'photo'}}
        with patch.object(self.scraper, 'download_file', return_value=1) as download:
            self.assertEqual(self.scraper.process_post(post, 'home'), 1)
        download.assert_called_once()

    def test_uses_best_home_and_requests_up_to_1000_saved_items(self):
        front = SimpleNamespace(best=Mock(return_value=[]), new=Mock())
        user = SimpleNamespace(saved=Mock(return_value=[]))
        self.scraper.reddit = SimpleNamespace(front=front, user=SimpleNamespace(me=Mock(return_value=user)))
        self.scraper.main()
        front.best.assert_called_once_with(limit=200)
        front.new.assert_not_called()
        user.saved.assert_called_once_with(limit=1000)


if __name__ == '__main__':
    unittest.main()
