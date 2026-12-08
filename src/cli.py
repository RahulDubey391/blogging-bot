import argparse
import json
import sys
from .auto_pipeline import (
    publish_bluesky_post_for_slug,
    publish_devto_post_for_slug,
    publish_linkedin_post_for_slug,
    publish_post_by_slug,
    publish_x_post_for_slug,
    run_autonomous_cycle,
)
from .bluesky_client import BlueskyAPIError
from .config import (
    CREDS_RAHUL_PATH,
    CREDS_TXT_PATH,
    get_bluesky_credentials,
    get_devto_api_key,
    get_gemini_api_key,
    get_linkedin_credentials,
    get_x_credentials,
)
from .devto_client import DevToAPIError
from .gemini_generator import GeminiGeneratorError
from .linkedin_client import LinkedInAPIError, LinkedInClient
from .x_client import XAPIError


def cmd_verify(_args: argparse.Namespace) -> None:
    x_creds = get_x_credentials()
    bsky_creds = get_bluesky_credentials()
    li_creds = get_linkedin_credentials()
    status = {
        "gemini": bool(get_gemini_api_key()),
        "devto": bool(get_devto_api_key()),
        "x": all(x_creds.values()),
        "bluesky": all(bsky_creds.values()),
        "linkedin": bool(li_creds.get("access_token")),
    }
    print(json.dumps({"status": "ok", "configured_platforms": status}, indent=2))


def cmd_publish(args: argparse.Namespace) -> None:
    result = publish_post_by_slug(
        slug=args.slug,
        live=args.live,
        publish_devto=not args.skip_devto,
        publish_x=not args.skip_x,
        publish_bluesky=not args.skip_bluesky,
        publish_linkedin=not args.skip_linkedin,
    )
    print(json.dumps(result, indent=2))


def cmd_publish_devto(args: argparse.Namespace) -> None:
    result = publish_devto_post_for_slug(slug=args.slug, live=not args.draft)
    print(json.dumps(result, indent=2))


def cmd_publish_x(args: argparse.Namespace) -> None:
    result = publish_x_post_for_slug(slug=args.slug, live=not args.dry_run)
    print(json.dumps(result, indent=2))


def cmd_publish_bluesky(args: argparse.Namespace) -> None:
    result = publish_bluesky_post_for_slug(slug=args.slug, live=not args.dry_run)
    print(json.dumps(result, indent=2))


def cmd_publish_linkedin(args: argparse.Namespace) -> None:
    result = publish_linkedin_post_for_slug(slug=args.slug, live=not args.dry_run)
    print(json.dumps(result, indent=2))


def cmd_linkedin_oauth_url(_args: argparse.Namespace) -> None:
    print(json.dumps({"linkedin_oauth_authorize_url": LinkedInClient.build_oauth_authorize_url()}, indent=2))


def cmd_linkedin_exchange_code(args: argparse.Namespace) -> None:
    payload = LinkedInClient.exchange_oauth_code(args.code)
    token = payload["access_token"]
    creds_path = CREDS_RAHUL_PATH if CREDS_RAHUL_PATH.exists() else CREDS_TXT_PATH
    if creds_path.exists():
        txt = creds_path.read_text(encoding="utf-8")
        if "LINKEDIN_ACCESS_TOKEN=" in txt:
            lines = [
                f"LINKEDIN_ACCESS_TOKEN={token}" if l.startswith("LINKEDIN_ACCESS_TOKEN=") else l
                for l in txt.splitlines()
            ]
            creds_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
        else:
            with open(creds_path, "a", encoding="utf-8") as f:
                f.write(f"LINKEDIN_ACCESS_TOKEN={token}\n")
    print(json.dumps({"status": "linkedin_token_saved", "expires_in": payload.get("expires_in")}, indent=2))


def cmd_auto_run(args: argparse.Namespace) -> None:
    topics = [t.strip() for t in args.topics.split(",") if t.strip()] if args.topics else None
    result = run_autonomous_cycle(
        count=args.count,
        live=args.live,
        topics=topics,
        publish_devto=not args.skip_devto,
        publish_x=not args.skip_x,
        publish_bluesky=not args.skip_bluesky,
        publish_linkedin=not args.skip_linkedin,
    )
    print(json.dumps(result, indent=2))


def main() -> None:
    parser = argparse.ArgumentParser(description="Blogging Content Agent CLI (X, Dev.to, LinkedIn, Bluesky)")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("verify", help="Verify configured API credentials for Gemini and publishing platforms")

    p_pub = sub.add_parser("publish", help="Generate platform posts and publish an existing post slug")
    p_pub.add_argument("--slug", required=True, help="Post slug inside posts/")
    p_pub.add_argument("--live", action="store_true", help="Publish live instead of dry-run local generation")
    p_pub.add_argument("--skip-devto", action="store_true", help="Skip Dev.to article publishing")
    p_pub.add_argument("--skip-x", action="store_true", help="Skip X (Twitter) post publishing")
    p_pub.add_argument("--skip-bluesky", action="store_true", help="Skip Bluesky post publishing")
    p_pub.add_argument("--skip-linkedin", action="store_true", help="Skip LinkedIn post publishing")

    p_devto = sub.add_parser("publish-devto", help="Generate and publish a Dev.to article for a post slug")
    p_devto.add_argument("--slug", required=True, help="Post slug inside posts/")
    p_devto.add_argument("--draft", action="store_true", help="Save as draft on Dev.to instead of publishing live")

    p_x = sub.add_parser("publish-x", help="Generate and publish an X post for a post slug")
    p_x.add_argument("--slug", required=True, help="Post slug inside posts/")
    p_x.add_argument("--dry-run", action="store_true", help="Generate platforms/x_post.txt without posting to X")

    p_bsky = sub.add_parser("publish-bluesky", help="Generate and publish a Bluesky post for a post slug")
    p_bsky.add_argument("--slug", required=True, help="Post slug inside posts/")
    p_bsky.add_argument("--dry-run", action="store_true", help="Generate platforms/bluesky_post.txt without posting")

    p_li = sub.add_parser("publish-linkedin", help="Generate and publish a LinkedIn post for a post slug")
    p_li.add_argument("--slug", required=True, help="Post slug inside posts/")
    p_li.add_argument("--dry-run", action="store_true", help="Generate platforms/linkedin_post.txt without posting")

    sub.add_parser("linkedin-oauth-url", help="Generate LinkedIn OAuth 2.0 authorization URL")
    p_li_ex = sub.add_parser("linkedin-exchange-code", help="Exchange LinkedIn OAuth code for an access token")
    p_li_ex.add_argument("--code", required=True, help="Authorization code from LinkedIn redirect URL")

    p_auto = sub.add_parser(
        "auto-run",
        help="Autonomous end-to-end run: ideate blog topics -> author blog -> tailor & publish to platforms",
    )
    p_auto.add_argument("--count", type=int, default=1, help="Number of blog posts to generate & publish (default: 1)")
    p_auto.add_argument(
        "--topics",
        default="",
        help="Comma-separated topics or category keys (default: ai-automation,agentic-ai,data-engineering,data-lake-lakehouse)",
    )
    p_auto.add_argument("--live", action="store_true", help="Publish live to selected platforms")
    p_auto.add_argument("--skip-devto", action="store_true", help="Skip Dev.to article publishing")
    p_auto.add_argument("--skip-x", action="store_true", help="Skip X (Twitter) post publishing")
    p_auto.add_argument("--skip-bluesky", action="store_true", help="Skip Bluesky post publishing")
    p_auto.add_argument("--skip-linkedin", action="store_true", help="Skip LinkedIn post publishing")

    args = parser.parse_args()
    try:
        if args.command == "verify":
            cmd_verify(args)
        elif args.command == "publish":
            cmd_publish(args)
        elif args.command == "publish-devto":
            cmd_publish_devto(args)
        elif args.command == "publish-x":
            cmd_publish_x(args)
        elif args.command == "publish-bluesky":
            cmd_publish_bluesky(args)
        elif args.command == "publish-linkedin":
            cmd_publish_linkedin(args)
        elif args.command == "linkedin-oauth-url":
            cmd_linkedin_oauth_url(args)
        elif args.command == "linkedin-exchange-code":
            cmd_linkedin_exchange_code(args)
        elif args.command == "auto-run":
            cmd_auto_run(args)
    except (GeminiGeneratorError, DevToAPIError, XAPIError, BlueskyAPIError, LinkedInAPIError, FileNotFoundError) as exc:
        print(json.dumps({"status": "error", "message": str(exc)}, indent=2), file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
