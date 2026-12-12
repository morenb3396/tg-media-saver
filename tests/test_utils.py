from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from app.utils import (
    extract_candidate_urls,
    format_bytes,
    format_speed,
    inspect_cookies_file,
    parse_twitter_url,
    render_progress_bar,
    sanitize_filename,
)


class TestUtils(unittest.TestCase):
    def test_parse_twitter_url_variants(self) -> None:
        cases = [
            (
                "https://x.com/elonmusk/status/1890000000000000001?s=20",
                ("https://x.com/elonmusk/status/1890000000000000001", "1890000000000000001", "elonmusk"),
            ),
            (
                "https://twitter.com/nasa/status/1234567890/",
                ("https://x.com/nasa/status/1234567890", "1234567890", "nasa"),
            ),
            (
                "https://fxtwitter.com/user_1/status/987654321。",
                ("https://x.com/user_1/status/987654321", "987654321", "user_1"),
            ),
            (
                "https://vxtwitter.com/i/web/status/555666777",
                ("https://x.com/i/status/555666777", "555666777", "i"),
            ),
        ]
        for raw, expected in cases:
            self.assertEqual(parse_twitter_url(raw), expected)

    def test_non_twitter_urls_ignored(self) -> None:
        self.assertIsNone(parse_twitter_url("https://www.youtube.com/watch?v=dQw4w9WgXcQ"))
        self.assertIsNone(parse_twitter_url("https://www.bilibili.com/video/BV1xx411c7mD"))
        self.assertIsNone(parse_twitter_url("https://x.com/home"))

    def test_extract_candidate_urls(self) -> None:
        text = (
            "看看这个视频 https://x.com/alice/status/111222333?t=abc "
            "还有这个重复的 https://twitter.com/alice/status/111222333 "
            "和B站 https://www.bilibili.com/video/BV123 "
            "以及短链 https://t.co/AbCdEf1234，"
        )
        tweets, shorts = extract_candidate_urls(text)
        self.assertEqual(len(tweets), 1)
        self.assertEqual(tweets[0][1], "111222333")
        self.assertEqual(shorts, ["https://t.co/AbCdEf1234"])

    def test_sanitize_filename(self) -> None:
        self.assertEqual(sanitize_filename("频道/名称:测试*1?"), "频道_名称_测试_1")
        self.assertEqual(sanitize_filename("   ...  ", fallback="tg"), "tg")
        long_name = sanitize_filename("a" * 80, max_len=20)
        self.assertEqual(len(long_name), 20)

    def test_formatting_helpers(self) -> None:
        self.assertEqual(format_bytes(0), "0 B")
        self.assertEqual(format_bytes(1024 * 1024), "1.00 MB")
        self.assertEqual(format_speed(2 * 1024 * 1024), "2.00 MB/s")
        self.assertEqual(render_progress_bar(0.5, width=10), "█████░░░░░")

    def test_inspect_cookies_file(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / "cookies.txt"
            info_missing = inspect_cookies_file(p)
            self.assertFalse(info_missing["exists"])
            self.assertFalse(info_missing["valid"])

            p.write_text(
                "# Netscape HTTP Cookie File\n"
                ".x.com\tTRUE\t/\tTRUE\t1800000000\tauth_token\tabc123\n"
                ".x.com\tTRUE\t/\tTRUE\t1800000000\tct0\txyz789\n",
                encoding="utf-8",
            )
            info_valid = inspect_cookies_file(p)
            self.assertTrue(info_valid["exists"])
            self.assertTrue(info_valid["valid"])
            self.assertTrue(info_valid["has_auth_token"])
            self.assertTrue(info_valid["has_ct0"])
            self.assertEqual(info_valid["line_count"], 2)


if __name__ == "__main__":
    unittest.main()
