import json
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional
from .bluesky_client import BlueskyClient
from .config import (
    POSTS_DIR,
    get_bluesky_credentials,
    get_devto_api_key,
    get_linkedin_credentials,
    get_settings,
    get_x_credentials,
)
from .devto_client import DevToClient, sanitize_devto_tags
from .gemini_generator import GeminiContentGenerator
from .linkedin_client import LinkedInClient
from .x_client import XClient


def _sanitize_slug(raw_slug: str) -> str:
    slug = re.sub(r"[^a-z0-9-]+", "-", raw_slug.lower()).strip("-")
    slug = re.sub(r"-{2,}", "-", slug)
    return slug[:48].strip("-") or "ai-engineering-blog"


def _get_post_dir(slug: str) -> Path:
    return POSTS_DIR / slug


def _load_manifest_and_blog(slug: str) -> tuple[Path, Dict[str, Any], str]:
    post_dir = _get_post_dir(slug)
    manifest_path = post_dir / "manifest.json"
    if not manifest_path.exists():
        raise FileNotFoundError(f"Post '{slug}' not found at {manifest_path}")
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    blog_path = post_dir / "blog.md"
    blog_md = blog_path.read_text(encoding="utf-8") if blog_path.exists() else ""
    return post_dir, manifest, blog_md


def _save_manifest(post_dir: Path, manifest: Dict[str, Any]) -> None:
    (post_dir / "manifest.json").write_text(
        json.dumps(manifest, indent=2, ensure_ascii=False) + "\n",
        encoding="utf-8",
    )


def _resolve_topic_contexts(topics: Optional[List[str]]) -> List[Dict[str, Any]]:
    settings = get_settings()
    categories = settings.get("topic_categories", {})
    raw_topics = topics or settings.get("default_topics") or [
        "ai-automation",
        "agentic-ai",
        "data-engineering",
        "data-lake-lakehouse",
    ]
    contexts: List[Dict[str, Any]] = []
    for item in raw_topics:
        key = item.strip().lower()
        if key in categories:
            cat = categories[key]
            contexts.append(
                {
                    "topic": key,
                    "label": cat.get("label", key),
                    "keywords": cat.get("keywords", []),
                }
            )
        else:
            contexts.append(
                {
                    "topic": item.strip(),
                    "label": item.strip(),
                    "keywords": [item.strip()],
                }
            )
    return contexts


def publish_devto_post_for_slug(slug: str, live: bool = True) -> Dict[str, Any]:
    """Generate a Dev.to-tailored article, save to platforms/, and publish if DEVTO_API_KEY is set."""
    post_dir, manifest, blog_md = _load_manifest_and_blog(slug)
    gemini = GeminiContentGenerator()
    post = gemini.generate_devto_post(blueprint=manifest, blog_markdown=blog_md)

    title = post.get("title") or manifest["title"]
    tags = sanitize_devto_tags(post.get("tags") or manifest.get("tags") or [])
    body_markdown = post.get("body_markdown") or blog_md

    plat_dir = post_dir / "platforms"
    plat_dir.mkdir(parents=True, exist_ok=True)
    devto_md_path = plat_dir / "devto_post.md"
    devto_json_path = plat_dir / "devto_post.json"

    frontmatter = f"---\ntitle: {title}\npublished: {str(live).lower()}\ntags: {', '.join(tags)}\n---\n\n"
    devto_md_path.write_text(frontmatter + body_markdown, encoding="utf-8")
    devto_json_path.write_text(
        json.dumps({"title": title, "tags": tags, "body_markdown": body_markdown}, indent=2, ensure_ascii=False),
        encoding="utf-8",
    )

    if not get_devto_api_key():
        return {
            "status": "generated_only",
            "reason": "DEVTO_API_KEY not set; saved locally to platforms/devto_post.md",
            "path": str(devto_md_path),
            "title": title,
            "tags": tags,
        }

    devto = DevToClient()
    article = devto.publish_article(
        title=title,
        body_markdown=body_markdown,
        tags=tags,
        published=live,
    )
    manifest["devto_article_id"] = article.get("id")
    manifest["devto_url"] = article.get("url")
    manifest["devto_tags"] = tags
    _save_manifest(post_dir, manifest)

    return {
        "status": "published" if live else "draft",
        "devto_article_id": article.get("id"),
        "devto_url": article.get("url"),
        "title": title,
        "tags": tags,
        "path": str(devto_md_path),
    }


def publish_x_post_for_slug(slug: str, live: bool = True) -> Dict[str, Any]:
    """Generate an X-tailored post, save to platforms/, and publish if X credentials are set."""
    post_dir, manifest, blog_md = _load_manifest_and_blog(slug)
    article_url = manifest.get("devto_url")

    gemini = GeminiContentGenerator()
    tweet_text = gemini.generate_x_post(
        blueprint=manifest,
        blog_markdown=blog_md,
        article_url=article_url,
    )

    plat_dir = post_dir / "platforms"
    plat_dir.mkdir(parents=True, exist_ok=True)
    x_post_path = plat_dir / "x_post.txt"
    x_post_path.write_text(tweet_text + "\n", encoding="utf-8")

    creds = get_x_credentials()
    missing_keys = [k for k, v in creds.items() if not v]
    if missing_keys or not live:
        return {
            "status": "generated_only",
            "reason": (
                f"Missing X credentials ({', '.join(missing_keys)}) or live=False; saved locally to platforms/x_post.txt"
            ),
            "path": str(x_post_path),
            "text": tweet_text,
        }

    x_client = XClient()
    posted = x_client.post_tweet(tweet_text)
    manifest["x_post_id"] = posted.get("id")
    manifest["x_post_url"] = posted.get("url")
    _save_manifest(post_dir, manifest)

    return {
        "status": "published",
        "x_post_id": posted.get("id"),
        "x_post_url": posted.get("url"),
        "text": tweet_text,
        "path": str(x_post_path),
    }


def publish_bluesky_post_for_slug(slug: str, live: bool = True) -> Dict[str, Any]:
    """Generate a Bluesky-tailored post, save to platforms/, and publish if Bluesky credentials are set."""
    post_dir, manifest, blog_md = _load_manifest_and_blog(slug)
    article_url = manifest.get("devto_url")

    gemini = GeminiContentGenerator()
    post_text = gemini.generate_bluesky_post(
        blueprint=manifest,
        blog_markdown=blog_md,
        article_url=article_url,
    )

    plat_dir = post_dir / "platforms"
    plat_dir.mkdir(parents=True, exist_ok=True)
    bsky_post_path = plat_dir / "bluesky_post.txt"
    bsky_post_path.write_text(post_text + "\n", encoding="utf-8")

    creds = get_bluesky_credentials()
    missing_keys = [k for k, v in creds.items() if not v]
    if missing_keys or not live:
        return {
            "status": "generated_only",
            "reason": (
                f"Missing Bluesky credentials ({', '.join(missing_keys)}) or live=False; "
                "saved locally to platforms/bluesky_post.txt"
            ),
            "path": str(bsky_post_path),
            "text": post_text,
        }

    bsky = BlueskyClient()
    posted = bsky.post(post_text)
    manifest["bluesky_post_uri"] = posted.get("uri")
    manifest["bluesky_post_url"] = posted.get("url")
    _save_manifest(post_dir, manifest)

    return {
        "status": "published",
        "bluesky_post_uri": posted.get("uri"),
        "bluesky_post_url": posted.get("url"),
        "text": post_text,
        "path": str(bsky_post_path),
    }


def publish_linkedin_post_for_slug(slug: str, live: bool = True) -> Dict[str, Any]:
    """Generate a LinkedIn-tailored post, save to platforms/, and publish if LINKEDIN_ACCESS_TOKEN is set."""
    post_dir, manifest, blog_md = _load_manifest_and_blog(slug)
    article_url = manifest.get("devto_url")

    gemini = GeminiContentGenerator()
    post_text = gemini.generate_linkedin_post(
        blueprint=manifest,
        blog_markdown=blog_md,
        article_url=article_url,
    )

    plat_dir = post_dir / "platforms"
    plat_dir.mkdir(parents=True, exist_ok=True)
    li_post_path = plat_dir / "linkedin_post.txt"
    li_post_path.write_text(post_text + "\n", encoding="utf-8")

    creds = get_linkedin_credentials()
    if not creds.get("access_token") or not live:
        return {
            "status": "generated_only",
            "reason": "LINKEDIN_ACCESS_TOKEN not set or live=False; saved locally to platforms/linkedin_post.txt",
            "path": str(li_post_path),
            "text": post_text,
        }

    li = LinkedInClient()
    posted = li.publish_post(
        post_text,
        link_url=article_url,
        link_title=manifest.get("title") if article_url else None,
        link_description=manifest.get("summary") if article_url else None,
    )
    manifest["linkedin_post_id"] = posted.get("id")
    manifest["linkedin_post_url"] = posted.get("url")
    _save_manifest(post_dir, manifest)

    return {
        "status": "published",
        "linkedin_post_id": posted.get("id"),
        "linkedin_post_url": posted.get("url"),
        "text": post_text,
        "path": str(li_post_path),
    }


def publish_post_by_slug(
    slug: str,
    live: bool = True,
    publish_devto: bool = True,
    publish_x: bool = True,
    publish_bluesky: bool = True,
    publish_linkedin: bool = True,
) -> Dict[str, Any]:
    """Generate platform-tailored posts for a blog slug and publish to selected platforms."""
    post_dir, manifest, _ = _load_manifest_and_blog(slug)

    devto_result: Dict[str, Any] = {"status": "skipped"}
    if publish_devto and not manifest.get("devto_url"):
        try:
            devto_result = publish_devto_post_for_slug(slug=slug, live=live)
        except Exception as exc:
            devto_result = {"status": "error", "error": str(exc)}

    x_result: Dict[str, Any] = {"status": "skipped"}
    if publish_x and not manifest.get("x_post_url"):
        try:
            x_result = publish_x_post_for_slug(slug=slug, live=live)
        except Exception as exc:
            x_result = {"status": "error", "error": str(exc)}

    bluesky_result: Dict[str, Any] = {"status": "skipped"}
    if publish_bluesky and not manifest.get("bluesky_post_url"):
        try:
            bluesky_result = publish_bluesky_post_for_slug(slug=slug, live=live)
        except Exception as exc:
            bluesky_result = {"status": "error", "error": str(exc)}

    linkedin_result: Dict[str, Any] = {"status": "skipped"}
    if publish_linkedin and not manifest.get("linkedin_post_url"):
        try:
            linkedin_result = publish_linkedin_post_for_slug(slug=slug, live=live)
        except Exception as exc:
            linkedin_result = {"status": "error", "error": str(exc)}

    return {
        "slug": slug,
        "title": manifest.get("title"),
        "topic_category": manifest.get("topic_category"),
        "post_dir": str(post_dir),
        "devto": devto_result,
        "x": x_result,
        "bluesky": bluesky_result,
        "linkedin": linkedin_result,
    }


def run_autonomous_cycle(
    count: int = 1,
    live: bool = True,
    topics: Optional[List[str]] = None,
    publish_devto: bool = True,
    publish_x: bool = True,
    publish_bluesky: bool = True,
    publish_linkedin: bool = True,
) -> Dict[str, Any]:
    """Full autonomous blogging pipeline: Ideate Topics -> Author Master Blog -> Tailor & Publish to Selected Platforms."""
    POSTS_DIR.mkdir(parents=True, exist_ok=True)
    gemini = GeminiContentGenerator()

    existing_identifiers: List[str] = []
    for p_dir in sorted(POSTS_DIR.iterdir()):
        if p_dir.is_dir() and not p_dir.name.startswith("_"):
            manifest_file = p_dir / "manifest.json"
            if manifest_file.exists():
                try:
                    m = json.loads(manifest_file.read_text(encoding="utf-8"))
                    existing_identifiers.append(f"{p_dir.name}: {m.get('title', '')}")
                except Exception:
                    existing_identifiers.append(p_dir.name)
            else:
                existing_identifiers.append(p_dir.name)

    topic_contexts = _resolve_topic_contexts(topics)
    blueprints = gemini.ideate_blog_topics(
        topic_contexts=topic_contexts,
        existing_slugs_and_titles=existing_identifiers,
        count=count,
    )

    results = []
    for bp in blueprints:
        slug = _sanitize_slug(bp.get("slug") or bp.get("title", "ai-blog"))
        # Ensure unique slug if collision occurs
        base_slug = slug
        suffix = 2
        while _get_post_dir(slug).exists():
            slug = f"{base_slug[:44]}-{suffix}"
            suffix += 1
        bp["slug"] = slug

        post_dir = _get_post_dir(slug)
        post_dir.mkdir(parents=True, exist_ok=True)
        (post_dir / "platforms").mkdir(parents=True, exist_ok=True)

        manifest = {
            "slug": slug,
            "title": bp.get("title", "AI & Data Engineering Deep Dive"),
            "topic_category": bp.get("topic_category", "data-engineering"),
            "summary": bp.get("summary", ""),
            "key_takeaways": bp.get("key_takeaways", []),
            "code_focus": bp.get("code_focus", ""),
            "tags": sanitize_devto_tags(bp.get("tags", [])),
            "hashtags": bp.get("hashtags", ["#AI", "#DataEngineering"]),
            "created_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        }
        _save_manifest(post_dir, manifest)

        blog_md = gemini.generate_master_blog(manifest)
        (post_dir / "blog.md").write_text(blog_md, encoding="utf-8")

        pub_result = publish_post_by_slug(
            slug=slug,
            live=live,
            publish_devto=publish_devto,
            publish_x=publish_x,
            publish_bluesky=publish_bluesky,
            publish_linkedin=publish_linkedin,
        )
        results.append(pub_result)

    return {
        "status": "completed",
        "topics": [c["topic"] for c in topic_contexts],
        "posts_processed": len(results),
        "results": results,
    }
