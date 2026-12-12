from __future__ import annotations

import unittest

from app.twitter_downloader import YTDLP_PROGRESS_RE, _pick_fxtwitter_media, _to_bytes


class TestTwitterLogic(unittest.TestCase):
    def test_pick_fxtwitter_media_mixed(self) -> None:
        tweet = {
            "media": {
                "all": [
                    {
                        "type": "photo",
                        "url": "https://pbs.twimg.com/media/AbcDef123.jpg",
                    },
                    {
                        "type": "video",
                        "url": "https://video.twimg.com/fallback.mp4",
                        "variants": [
                            {
                                "content_type": "application/x-mpegURL",
                                "url": "https://video.twimg.com/stream.m3u8",
                            },
                            {
                                "content_type": "video/mp4",
                                "bitrate": 832000,
                                "url": "https://video.twimg.com/low.mp4",
                            },
                            {
                                "content_type": "video/mp4",
                                "bitrate": 2176000,
                                "url": "https://video.twimg.com/high.mp4",
                            },
                        ],
                    },
                ]
            }
        }
        items = _pick_fxtwitter_media(tweet)
        self.assertEqual(len(items), 2)
        self.assertEqual(items[0]["url"], "https://pbs.twimg.com/media/AbcDef123.jpg?name=orig")
        self.assertEqual(items[0]["ext"], ".jpg")
        self.assertEqual(items[1]["url"], "https://video.twimg.com/high.mp4")
        self.assertEqual(items[1]["ext"], ".mp4")

    def test_ytdlp_progress_regex(self) -> None:
        line = "[download]  42.5% of   18.50MiB at    3.10MiB/s ETA 00:03"
        m = YTDLP_PROGRESS_RE.search(line)
        self.assertIsNotNone(m)
        self.assertAlmostEqual(float(m.group("pct")), 42.5)
        self.assertEqual(_to_bytes(m.group("total"), m.group("unit")), int(18.5 * 1024 * 1024))
        self.assertEqual(_to_bytes(m.group("speed"), m.group("sunit")), int(3.1 * 1024 * 1024))


if __name__ == "__main__":
    unittest.main()
