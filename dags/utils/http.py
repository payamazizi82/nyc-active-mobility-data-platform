from __future__ import annotations

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from utils.config import load_config

cfg = load_config()


def make_http_session(app_token: str | None = None) -> requests.Session:
    """
    Create a configured HTTP session for API requests.

    Configures automatic retries, exponential backoff, proxy settings,
    JSON response headers, and optional Socrata application authentication.
    """

    retry_policy = Retry(
        total=4,
        connect=4,
        read=4,
        status=4,
        backoff_factor=1,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=frozenset({"GET"}),
        respect_retry_after_header=True,
        raise_on_status=False,
    )

    adapter = HTTPAdapter(max_retries=retry_policy)

    session = requests.Session()
    session.mount("https://", adapter)
    session.mount("http://", adapter)

    # SOCKS5 proxy.
    proxy_url = "socks5h://172.18.0.1:20170"

    if proxy_url:
        session.proxies.update(
            {
                "http": proxy_url,
                "https": proxy_url,
            }
        )

    # Optional Socrata application token.
    # Inject it through your deployment's secret-management mechanism.
    if app_token:
        session.headers.update({"X-App-Token": app_token})

    session.headers.update({"Accept": "application/json"})

    return session
