from unittest import mock

import pytest
import requests

from utils import safe_fetch
from utils.safe_fetch import UnsafeURLError, safe_get


def _resp(status=200, location=None):
    r = mock.Mock(spec=requests.Response)
    r.status_code = status
    r.headers = {"Location": location} if location else {}
    return r


@pytest.fixture(autouse=True)
def public_dns(monkeypatch):
    monkeypatch.setattr(safe_fetch.socket, "getaddrinfo",
                        lambda host, port: [(2, 1, 6, "", ("93.184.216.34", 0))])


@pytest.mark.parametrize("url", [
    "http://169.254.169.254/latest/meta-data",
    "http://127.0.0.1/x", "http://localhost/x", "file:///etc/passwd", "ftp://example.com/a",
])
def test_unsafe_urls_are_refused_without_a_request(url):
    with mock.patch.object(safe_fetch.requests, "get") as get:
        with pytest.raises(UnsafeURLError):
            safe_get(url)
    get.assert_not_called()


def test_hostname_resolving_to_private_address_is_refused(monkeypatch):
    monkeypatch.setattr(safe_fetch.socket, "getaddrinfo",
                        lambda host, port: [(2, 1, 6, "", ("10.1.2.3", 0))])
    with mock.patch.object(safe_fetch.requests, "get") as get:
        with pytest.raises(UnsafeURLError):
            safe_get("https://innocent.example.org/a.jpg")
    get.assert_not_called()


def test_redirect_to_internal_address_is_refused():
    with mock.patch.object(safe_fetch.requests, "get",
                           return_value=_resp(302, "http://169.254.169.254/")) as get:
        with pytest.raises(UnsafeURLError):
            safe_get("https://example.com/a.jpg")
    assert get.call_count == 1


def test_safe_redirect_is_followed_and_relative_location_resolved():
    seq = [_resp(301, "/final.jpg"), _resp(200)]
    with mock.patch.object(safe_fetch.requests, "get", side_effect=seq) as get:
        out = safe_get("https://example.com/a.jpg", timeout=5)
    assert out is seq[1]
    assert get.call_args_list[1].args[0] == "https://example.com/final.jpg"
    assert get.call_args.kwargs["allow_redirects"] is False and get.call_args.kwargs["timeout"] == 5


def test_redirect_loop_is_bounded():
    with mock.patch.object(safe_fetch.requests, "get", return_value=_resp(302, "https://example.com/a")):
        with pytest.raises(UnsafeURLError):
            safe_get("https://example.com/a")
