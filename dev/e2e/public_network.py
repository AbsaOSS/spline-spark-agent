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

"""Restrict bootstrap requests and redirects to public distribution origins."""

from __future__ import annotations

import urllib.parse
import urllib.request
from http.client import HTTPMessage, HTTPResponse

APACHE_HOSTS = frozenset({
    "archive.apache.org",
    "downloads.apache.org",
    "dlcdn.apache.org",
})
GITHUB_HOSTS = frozenset({
    "api.github.com",
    "github.com",
    "release-assets.githubusercontent.com",
    "objects.githubusercontent.com",
    "github-releases.githubusercontent.com",
})


def validate_public_url(url: str, hosts: frozenset[str]) -> urllib.parse.SplitResult:
    if "\\" in url or any(ord(character) <= 32 or ord(character) == 127 for character in url):
        raise ValueError("Public downloads require an approved HTTPS origin")
    parsed = urllib.parse.urlsplit(url)
    if (
        parsed.scheme != "https"
        or parsed.hostname not in hosts
        or parsed.username is not None
        or parsed.password is not None
        or parsed.port not in (None, 443)
        or parsed.netloc.lower() not in (parsed.hostname, f"{parsed.hostname}:443")
    ):
        raise ValueError("Public downloads require an approved HTTPS origin without userinfo or a non-HTTPS port")
    return parsed


def open_public(url: str, timeout: int, hosts: frozenset[str]) -> HTTPResponse:
    validate_public_url(url, hosts)
    return urllib.request.build_opener(_ApprovedRedirects(hosts)).open(url, timeout=timeout)


class _ApprovedRedirects(urllib.request.HTTPRedirectHandler):
    def __init__(self, hosts: frozenset[str]) -> None:
        """Hold redirects to the origin policy of the initial request."""
        self._hosts = hosts

    def redirect_request(
        self,
        request: urllib.request.Request,
        response: HTTPResponse,
        code: int,
        message: str,
        headers: HTTPMessage,
        new_url: str,
    ) -> urllib.request.Request | None:
        validate_public_url(new_url, self._hosts)
        return super().redirect_request(request, response, code, message, headers, new_url)
