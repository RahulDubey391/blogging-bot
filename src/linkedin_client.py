from typing import Any, Dict, Optional
from urllib.parse import urlencode
import requests
from .config import get_linkedin_credentials


class LinkedInAPIError(Exception):
    """Raised when LinkedIn API returns an error or credentials are missing."""


class LinkedInClient:
    """Client for LinkedIn OAuth 2.0 (OIDC) and Posts API (/rest/posts)."""

    OAUTH_AUTHORIZE_URL = "https://www.linkedin.com/oauth/v2/authorization"
    OAUTH_TOKEN_URL = "https://www.linkedin.com/oauth/v2/accessToken"
    USERINFO_URL = "https://api.linkedin.com/v2/userinfo"
    POSTS_URL = "https://api.linkedin.com/rest/posts"
    LINKEDIN_VERSION = "202610"

    def __init__(self, access_token: Optional[str] = None):
        creds = get_linkedin_credentials()
        self.access_token = access_token or creds["access_token"]
        if not self.access_token:
            raise LinkedInAPIError(
                "Missing LINKEDIN_ACCESS_TOKEN. Run `python -m src.cli linkedin-oauth-url`, "
                "authorize in your browser, then run `python -m src.cli linkedin-exchange-code --code <CODE>`."
            )

    @classmethod
    def build_oauth_authorize_url(cls, state: str = "blogging_bot_li") -> str:
        creds = get_linkedin_credentials()
        if not creds["client_id"] or not creds["redirect_uri"]:
            raise LinkedInAPIError("LINKEDIN_CLIENT_ID and LINKEDIN_REDIRECT_URI are required.")
        params = {
            "response_type": "code",
            "client_id": creds["client_id"],
            "redirect_uri": creds["redirect_uri"],
            "state": state,
            "scope": "openid profile w_member_social",
        }
        return f"{cls.OAUTH_AUTHORIZE_URL}?{urlencode(params)}"

    @classmethod
    def exchange_oauth_code(cls, code: str) -> Dict[str, Any]:
        creds = get_linkedin_credentials()
        if not creds["client_id"] or not creds["client_secret"] or not creds["redirect_uri"]:
            raise LinkedInAPIError("LINKEDIN_CLIENT_ID, LINKEDIN_CLIENT_SECRET, and LINKEDIN_REDIRECT_URI are required.")
        resp = requests.post(
            cls.OAUTH_TOKEN_URL,
            data={
                "grant_type": "authorization_code",
                "code": code.strip(),
                "redirect_uri": creds["redirect_uri"],
                "client_id": creds["client_id"],
                "client_secret": creds["client_secret"],
            },
            timeout=30,
        )
        try:
            payload = resp.json()
        except ValueError as exc:
            raise LinkedInAPIError(f"Non-JSON LinkedIn token response ({resp.status_code}): {resp.text[:300]}") from exc
        if not resp.ok or "access_token" not in payload:
            raise LinkedInAPIError(f"LinkedIn OAuth token exchange failed: {payload}")
        return payload

    def get_person_urn(self) -> str:
        """Fetch authenticated member's OpenID `sub` and return `urn:li:person:<sub>`."""
        resp = requests.get(
            self.USERINFO_URL,
            headers={"Authorization": f"Bearer {self.access_token}"},
            timeout=30,
        )
        try:
            data = resp.json()
        except ValueError as exc:
            raise LinkedInAPIError(f"Non-JSON LinkedIn userinfo response ({resp.status_code}): {resp.text[:300]}") from exc
        if not resp.ok or not data.get("sub"):
            raise LinkedInAPIError(f"LinkedIn userinfo error ({resp.status_code}): {data}")
        return f"urn:li:person:{data['sub']}"

    @staticmethod
    def _escape_little_text(text: str) -> str:
        """Escape characters reserved by LinkedIn's LittleText commentary parser so text/URLs never truncate."""
        for ch in ("\\", "(", ")", "[", "]", "{", "}", "<", ">"):
            text = text.replace(ch, f"\\{ch}")
        return text

    def publish_post(
        self,
        commentary: str,
        link_url: Optional[str] = None,
        link_title: Optional[str] = None,
        link_description: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Publish a post with an optional clickable article link card to the member's LinkedIn feed."""
        author_urn = self.get_person_urn()
        safe_commentary = self._escape_little_text(commentary)[:2900]
        payload: Dict[str, Any] = {
            "author": author_urn,
            "commentary": safe_commentary,
            "visibility": "PUBLIC",
            "distribution": {
                "feedDistribution": "MAIN_FEED",
                "targetEntities": [],
                "thirdPartyDistributionChannels": [],
            },
            "lifecycleState": "PUBLISHED",
            "isReshareDisabledByAuthor": False,
        }
        if link_url:
            article: Dict[str, str] = {
                "source": link_url,
                "title": (link_title or "Read the Full Technical Deep-Dive")[:200],
            }
            if link_description:
                article["description"] = link_description[:256]
            payload["content"] = {"article": article}
        resp = requests.post(
            self.POSTS_URL,
            headers={
                "Authorization": f"Bearer {self.access_token}",
                "Content-Type": "application/json",
                "X-Restli-Protocol-Version": "2.0.0",
                "Linkedin-Version": self.LINKEDIN_VERSION,
            },
            json=payload,
            timeout=30,
        )
        if not resp.ok:
            raise LinkedInAPIError(f"LinkedIn post error ({resp.status_code}): {resp.text[:400]}")

        post_id = resp.headers.get("x-restli-id") or resp.headers.get("X-RestLi-Id") or ""
        post_url = f"https://www.linkedin.com/feed/update/{post_id}/" if post_id else None
        return {
            "id": post_id,
            "url": post_url,
            "author": author_urn,
            "commentary": payload["commentary"],
        }
