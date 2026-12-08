import re
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional
import requests
from .config import get_bluesky_credentials


class BlueskyAPIError(Exception):
    """Raised when Bluesky AT Protocol API returns an error or credentials are missing."""


def _extract_facets(text: str) -> List[Dict[str, Any]]:
    """Build AT Protocol UTF-8 byte-offset facets for URLs and #hashtags."""
    facets: List[Dict[str, Any]] = []

    for m in re.finditer(r"https?://[^\s\)\]]+", text):
        url = m.group(0).rstrip(".,!?;:")
        start_b = len(text[: m.start()].encode("utf-8"))
        end_b = start_b + len(url.encode("utf-8"))
        facets.append(
            {
                "index": {"byteStart": start_b, "byteEnd": end_b},
                "features": [{"$type": "app.bsky.richtext.facet#link", "uri": url}],
            }
        )

    for m in re.finditer(r"(?:^|\s)(#[A-Za-z][A-Za-z0-9_]*)", text):
        tag_with_hash = m.group(1)
        tag_start_char = m.start(1)
        start_b = len(text[:tag_start_char].encode("utf-8"))
        end_b = start_b + len(tag_with_hash.encode("utf-8"))
        facets.append(
            {
                "index": {"byteStart": start_b, "byteEnd": end_b},
                "features": [{"$type": "app.bsky.richtext.facet#tag", "tag": tag_with_hash[1:]}],
            }
        )

    return facets


class BlueskyClient:
    """Minimal AT Protocol client for posting on Bluesky (zero extra dependencies)."""

    BASE_URL = "https://bsky.social/xrpc"

    def __init__(self, handle: Optional[str] = None, app_password: Optional[str] = None):
        creds = get_bluesky_credentials()
        self.handle = (handle or creds["handle"]).lstrip("@")
        self.app_password = app_password or creds["app_password"]
        if not self.handle or not self.app_password:
            raise BlueskyAPIError(
                "Missing BLUESKY_HANDLE or BLUESKY_APP_PASSWORD. Create an App Password at "
                "https://bsky.app/settings/app-passwords and add them to CREDS.txt, .env, or GitHub Secrets."
            )

    def _create_session(self) -> Dict[str, Any]:
        resp = requests.post(
            f"{self.BASE_URL}/com.atproto.server.createSession",
            json={"identifier": self.handle, "password": self.app_password},
            timeout=30,
        )
        try:
            data = resp.json()
        except ValueError as exc:
            raise BlueskyAPIError(f"Non-JSON Bluesky session response ({resp.status_code}): {resp.text[:300]}") from exc
        if not resp.ok or not data.get("accessJwt"):
            raise BlueskyAPIError(f"Bluesky auth error ({resp.status_code}): {data}")
        return data

    def post(self, text: str) -> Dict[str, Any]:
        """Create a post on Bluesky with clickable URL and hashtag facets."""
        session = self._create_session()
        did = session["did"]
        jwt = session["accessJwt"]
        handle = session.get("handle") or self.handle

        record: Dict[str, Any] = {
            "$type": "app.bsky.feed.post",
            "text": text[:300],
            "createdAt": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        }
        facets = _extract_facets(record["text"])
        if facets:
            record["facets"] = facets

        resp = requests.post(
            f"{self.BASE_URL}/com.atproto.repo.createRecord",
            headers={"Authorization": f"Bearer {jwt}", "Content-Type": "application/json"},
            json={
                "repo": did,
                "collection": "app.bsky.feed.post",
                "record": record,
            },
            timeout=30,
        )
        try:
            data = resp.json()
        except ValueError as exc:
            raise BlueskyAPIError(f"Non-JSON Bluesky post response ({resp.status_code}): {resp.text[:300]}") from exc
        if not resp.ok or not data.get("uri"):
            raise BlueskyAPIError(f"Bluesky post error ({resp.status_code}): {data}")

        uri = data["uri"]
        rkey = uri.rstrip("/").split("/")[-1]
        return {
            "uri": uri,
            "cid": data.get("cid"),
            "url": f"https://bsky.app/profile/{handle}/post/{rkey}",
            "text": record["text"],
        }
