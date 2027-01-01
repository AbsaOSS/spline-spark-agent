# Copyright 2026 ABSA Group Limited
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import hashlib
import io
import tempfile
import unittest
import urllib.error
import urllib.request
from http.client import HTTPMessage
from pathlib import Path
from unittest.mock import patch
from urllib.response import addinfourl

from bootstrap import Cache, read_public
from discover import read_index
from environment import read_url
from public_network import APACHE_HOSTS, GITHUB_HOSTS, open_public

ALL_HOSTS = APACHE_HOSTS | GITHUB_HOSTS


class SyntheticHTTPS(urllib.request.HTTPSHandler):
    def __init__(self, routes: dict[str, tuple[int, str, bytes]], requests: list[str]) -> None:
        """Serve synthetic responses without creating network connections."""
        super().__init__()
        self.routes = routes
        self.requests = requests

    def https_open(self, request: urllib.request.Request) -> addinfourl:
        self.requests.append(request.full_url)
        code, location, content = self.routes[request.full_url]
        headers = HTTPMessage()
        if location:
            headers["Location"] = location
        response = addinfourl(io.BytesIO(content), headers, request.full_url, code)
        response.msg = "Synthetic response"
        return response


class PublicNetworkTests(unittest.TestCase):
    def setUp(self) -> None:
        self.routes: dict[str, tuple[int, str, bytes]] = {}
        self.requests: list[str] = []
        transport = SyntheticHTTPS(self.routes, self.requests)
        build_opener = urllib.request.build_opener
        self.enterContext(patch(
            "public_network.urllib.request.build_opener",
            side_effect=lambda *handlers: build_opener(urllib.request.ProxyHandler({}), transport, *handlers),
        ))
        for handler in ("HTTPHandler.http_open", "FTPHandler.ftp_open", "FileHandler.file_open"):
            self.enterContext(patch(
                f"urllib.request.{handler}", side_effect=AssertionError("Unexpected transport"),
            ))

    def test_initial_urls_require_exact_https_origins_without_userinfo_or_other_ports(self) -> None:
        for url in (
            "http://archive.apache.org/dist/spark/",
            "ftp://archive.apache.org/dist/spark/",
            "file:///dummy",
            "data:text/plain,dummy",
            "//archive.apache.org/dist/spark/",
            "https://example.invalid/spark/",
            "https://archive.apache.org.example.invalid/spark/",
            "https://sub.archive.apache.org/spark/",
            "https://127.0.0.1/spark/",
            "https://dummy@archive.apache.org/spark/",
            "https://dummy:dummy@github.com/dummy",
            "https://archive.apache.org:80/spark/",
            "https://archive.apache.org:444/spark/",
            "https://archive.apache.org:/spark/",
            "https://archive.apache.org:dummy/spark/",
            "https://archive.apache.org./spark/",
            "https://archive.apache.org\\@example.invalid/spark/",
            " https://archive.apache.org/spark/",
            "https://archive.apache.org/\ndummy",
        ):
            with self.subTest(url=url), self.assertRaises(ValueError):
                open_public(url, timeout=1, hosts=ALL_HOSTS)
        self.assertEqual(self.requests, [])

    def test_redirects_are_rejected_before_an_unapproved_target_is_opened(self) -> None:
        source = "https://github.com/astral-sh/uv/releases/download/dummy/uv.tar.gz"
        for destination in (
            "http://release-assets.githubusercontent.com/dummy",
            "ftp://archive.apache.org/dummy",
            "file:///dummy",
            "https://example.invalid/dummy",
            "//github.com.example.invalid/dummy",
            "https://sub.release-assets.githubusercontent.com/dummy",
            "https://dummy@release-assets.githubusercontent.com/dummy",
            "https://dummy:dummy@archive.apache.org/dummy",
            "https://release-assets.githubusercontent.com:80/dummy",
            "https://release-assets.githubusercontent.com:444/dummy",
            "https://release-assets.githubusercontent.com:/dummy",
            "https://release-assets.githubusercontent.com:dummy/dummy",
        ):
            with self.subTest(destination=destination):
                self.requests.clear()
                self.routes[source] = (302, destination, b"")
                with self.assertRaises((ValueError, urllib.error.HTTPError)):
                    open_public(source, timeout=1, hosts=ALL_HOSTS)
                self.assertEqual(self.requests, [source])

    def test_redirects_and_callers_stay_within_their_download_family(self) -> None:
        apache = "https://archive.apache.org/dist/spark/dummy"
        github = "https://github.com/astral-sh/uv/releases/download/dummy/uv.tar.gz"
        for hosts, source, other in ((APACHE_HOSTS, apache, github), (GITHUB_HOSTS, github, apache)):
            with self.subTest(source=source):
                self.requests.clear()
                with self.assertRaises(ValueError):
                    open_public(other, timeout=1, hosts=hosts)
                self.assertEqual(self.requests, [])
                self.routes[source] = (302, other, b"")
                with self.assertRaises(ValueError):
                    open_public(source, timeout=1, hosts=hosts)
                self.assertEqual(self.requests, [source])
        self.requests.clear()
        for caller, other in ((read_public, github), (read_index, github), (read_url, apache)):
            with self.subTest(caller=caller.__name__), self.assertRaises(ValueError):
                caller(other)
        self.assertEqual(self.requests, [])

    def test_apache_and_github_redirect_routes_preserve_response_bodies(self) -> None:
        chains = (
            (
                "https://archive.apache.org/dist/spark/dummy",
                "https://downloads.apache.org/spark/dummy",
                "https://dlcdn.apache.org/spark/dummy",
            ),
            (
                "https://api.github.com/repos/astral-sh/uv/releases/latest",
                "https://github.com/astral-sh/uv/releases/download/dummy/uv.tar.gz",
                "https://release-assets.githubusercontent.com/dummy?download=dummy",
            ),
            (
                "https://github.com:443/astral-sh/uv/releases/download/dummy/uv.tar.gz",
                "https://objects.githubusercontent.com/dummy",
                "https://github-releases.githubusercontent.com/dummy",
            ),
        )
        for chain in chains:
            with self.subTest(chain=chain):
                self.requests.clear()
                self.routes[chain[0]] = (301, chain[1], b"")
                self.routes[chain[1]] = (307, chain[2], b"")
                self.routes[chain[2]] = (200, "", b"synthetic archive")
                hosts = APACHE_HOSTS if "apache.org" in chain[0] else GITHUB_HOSTS
                with open_public(chain[0], timeout=1, hosts=hosts) as response:
                    self.assertEqual(response.read(), b"synthetic archive")
                self.assertEqual(self.requests, list(chain))

    def test_relative_redirects_are_resolved_against_the_approved_origin(self) -> None:
        source = "https://archive.apache.org/dist/spark/dummy"
        target = "https://archive.apache.org/dist/spark/other"
        for code in (302, 303, 308):
            with self.subTest(code=code):
                self.requests.clear()
                self.routes[source] = (code, "other", b"")
                self.routes[target] = (200, "", b"synthetic")
                with open_public(source, timeout=1, hosts=APACHE_HOSTS) as response:
                    self.assertEqual(response.read(), b"synthetic")
                self.assertEqual(self.requests, [source, target])

    def test_later_redirects_are_also_validated_before_following(self) -> None:
        source = "https://github.com/astral-sh/uv/releases/download/dummy/uv.tar.gz"
        intermediate = "https://release-assets.githubusercontent.com/dummy"
        for target in (
            "http://archive.apache.org/dummy",
            "https://example.invalid/dummy",
            "https://dummy@archive.apache.org/dummy",
            "https://archive.apache.org:444/dummy",
        ):
            with self.subTest(target=target):
                self.requests.clear()
                self.routes[source] = (302, intermediate, b"")
                self.routes[intermediate] = (308, target, b"")
                with self.assertRaises(ValueError):
                    open_public(source, timeout=1, hosts=ALL_HOSTS)
                self.assertEqual(self.requests, [source, intermediate])

    def test_archive_redirects_still_require_the_expected_checksum(self) -> None:
        temporary = self.enterContext(tempfile.TemporaryDirectory())
        cache = Cache(Path(temporary))
        target = "https://dlcdn.apache.org/spark/dummy.tgz"
        expected = hashlib.sha512(b"synthetic archive").hexdigest()

        def report_progress(downloaded: int, total: int | None) -> None:
            pass

        for variant, content in (("valid", b"synthetic archive"), ("corrupted", b"corrupted archive")):
            source = f"https://downloads.apache.org/spark/dummy.tgz?variant={variant}"
            self.routes[source] = (302, target, b"")
            self.routes[target] = (200, "", content)
            if variant == "valid":
                path = cache.download(source, expected, source + ".sha512", report_progress)
                self.assertEqual(path.read_bytes(), content)
            else:
                with self.assertRaisesRegex(ValueError, "Checksum mismatch"):
                    cache.download(source, expected, source + ".sha512", report_progress)
        self.assertFalse(list(Path(temporary).rglob("*.partial")))

    def test_every_download_caller_rejects_initial_and_redirect_origins(self) -> None:
        temporary = self.enterContext(tempfile.TemporaryDirectory())
        cache = Cache(Path(temporary))
        expected = hashlib.sha512(b"synthetic").hexdigest()

        def report_progress(downloaded: int, total: int | None) -> None:
            pass

        def download(url: str) -> bytes:
            return cache.download(url, expected, url + ".sha512", report_progress).read_bytes()

        apache = "https://archive.apache.org/dist/spark/dummy.tgz"
        github = "https://github.com/astral-sh/uv/releases/download/dummy/uv.tar.gz"
        target = "https://example.invalid/dummy.tgz"
        for caller, source in ((read_public, apache), (read_url, github), (read_index, apache), (download, apache)):
            with self.subTest(caller=caller.__name__):
                self.requests.clear()
                with self.assertRaises(ValueError):
                    caller(target)
                self.assertEqual(self.requests, [])
                self.routes[source] = (302, target, b"")
                with self.assertRaises(ValueError):
                    caller(source)
                self.assertEqual(self.requests, [source])
        self.assertFalse(list(Path(temporary).rglob("*.partial")))


if __name__ == "__main__":
    unittest.main()
