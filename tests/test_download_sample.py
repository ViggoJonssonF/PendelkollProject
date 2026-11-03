"""Offline checks for download failure handling; no real API keys required."""

import io
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch
import zipfile

import requests

from ingest.download_sample import DownloadError, download


def timetable():
    data = io.BytesIO()
    with zipfile.ZipFile(data, "w") as archive:
        for name in ("stops.txt", "trips.txt", "stop_times.txt", "routes.txt"):
            archive.writestr(name, "test\n")
    return data.getvalue()


def response(status, body=b"", headers=None):
    value = Mock(status_code=status, headers=headers or {})
    value.__enter__ = Mock(return_value=value)
    value.__exit__ = Mock(return_value=False)
    value.iter_content.return_value = [body]
    return value


class DownloadTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / "static.zip"
        self.session = Mock()

    def fetch(self, **kwargs):
        return download(self.session, "gtfs-static/sl", {"key": "secret"},
                        self.path, "static", **kwargs)

    @patch("ingest.download_sample.time.sleep")
    def test_pending_archive_is_polled_then_downloaded_and_reused(self, sleep):
        self.session.get.side_effect = [response(202), response(200, timetable())]
        self.fetch()
        sleep.assert_called_once_with(30)
        self.assertTrue(self.path.is_file())
        self.fetch()
        self.assertEqual(self.session.get.call_count, 2)

    def test_rejected_key_does_not_leak_response_body(self):
        self.session.get.return_value = response(401, b"secret")
        with self.assertRaises(DownloadError) as caught:
            self.fetch()
        self.assertNotIn("secret", str(caught.exception))
        self.assertFalse(self.path.exists())

    def test_network_error_does_not_leak_url(self):
        self.session.get.side_effect = requests.ConnectionError("https://example.test?key=secret")
        with self.assertRaises(DownloadError) as caught:
            self.fetch()
        self.assertNotIn("secret", str(caught.exception))

    def test_html_response_is_not_saved_as_an_archive(self):
        self.session.get.return_value = response(200, b"<html>Server error</html>")
        with self.assertRaises(DownloadError):
            self.fetch()
        self.assertEqual(list(self.path.parent.iterdir()), [])

    def test_stream_size_limit_removes_partial_file(self):
        self.session.get.return_value = response(200, timetable())
        with self.assertRaises(DownloadError):
            self.fetch(max_bytes=10)
        self.assertEqual(list(self.path.parent.iterdir()), [])

    def test_content_length_mismatch_is_rejected(self):
        self.session.get.return_value = response(200, timetable(), {"Content-Length": "99999"})
        with self.assertRaises(DownloadError):
            self.fetch()
        self.assertEqual(list(self.path.parent.iterdir()), [])

    @patch("ingest.download_sample.time.sleep")
    def test_wait_limit_stops_pending_archive(self, sleep):
        self.session.get.return_value = response(202)
        with self.assertRaises(DownloadError):
            self.fetch(max_wait=0)
        sleep.assert_not_called()


if __name__ == "__main__":
    unittest.main()
