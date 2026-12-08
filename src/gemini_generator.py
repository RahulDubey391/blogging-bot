import json
import re
import time
from typing import Any, Dict, List, Optional
import requests
from .config import get_gemini_api_key, get_gemini_model


class GeminiGeneratorError(Exception):
    """Raised when Gemini API generation fails."""


class GeminiContentGenerator:
    """Autonomous Gemini-powered technical blog ideator and multi-platform content author."""

    API_BASE = "https://generativelanguage.googleapis.com/v1beta/models"
    FALLBACK_MODELS = [
        "gemini-2.5-flash",
        "gemini-2.0-flash",
        "gemini-2.0-flash-lite",
        "gemini-1.5-flash",
        "gemini-1.5-pro",
    ]

    def __init__(self, api_key: Optional[str] = None, model: Optional[str] = None):
        self.api_key = api_key or get_gemini_api_key()
        if not self.api_key:
            raise GeminiGeneratorError(
                "Missing GEMINI_API_KEY. Set GEMINI_API_KEY in GitHub Actions Secrets, .env, or CREDS-RAHUL.txt."
            )
        preferred = model or get_gemini_model()
        discovered = self._discover_models()
        base_list = [preferred] + discovered + self.FALLBACK_MODELS
        self.models: List[str] = []
        for m in base_list:
            if m and m not in self.models:
                self.models.append(m)

    def _discover_models(self) -> List[str]:
        """Query the Gemini API for available flash/pro models supporting generateContent."""
        try:
            resp = requests.get(f"{self.API_BASE}?key={self.api_key}", timeout=15)
            if not resp.ok:
                return []
            models_data = resp.json().get("models", [])
            supported = []
            for m in models_data:
                methods = m.get("supportedGenerationMethods", [])
                name = m.get("name", "").replace("models/", "")
                if (
                    "generateContent" in methods
                    and "gemini" in name
                    and "vision" not in name
                    and "tts" not in name
                    and "image" not in name
                ):
                    supported.append(name)
            flash_models = [m for m in supported if "flash" in m]
            other_models = [m for m in supported if "flash" not in m]
            return flash_models + other_models
        except Exception:
            return []

    def _call_gemini(
        self,
        prompt: str,
        system_instruction: str = "",
        response_mime_type: str = "text/plain",
        temperature: float = 0.7,
        max_output_tokens: int = 8192,
    ) -> str:
        last_error: Optional[str] = None

        for model_name in self.models:
            url = f"{self.API_BASE}/{model_name}:generateContent?key={self.api_key}"
            payload: Dict[str, Any] = {
                "contents": [{"role": "user", "parts": [{"text": prompt}]}],
                "generationConfig": {
                    "temperature": temperature,
                    "maxOutputTokens": max_output_tokens,
                    "responseMimeType": response_mime_type,
                },
            }
            if system_instruction:
                payload["systemInstruction"] = {
                    "parts": [{"text": system_instruction}]
                }

            for attempt in range(2):
                try:
                    resp = requests.post(url, json=payload, timeout=120)
                    if resp.status_code == 404:
                        last_error = f"404 Not Found ({model_name}): {resp.text[:200]}"
                        break
                    if resp.status_code == 429:
                        last_error = f"429 Quota/RateLimit ({model_name}): {resp.text[:200]}"
                        time.sleep(3 * (attempt + 1))
                        continue
                    if resp.status_code in (500, 502, 503, 504):
                        last_error = f"{resp.status_code} Server Error ({model_name}): {resp.text[:200]}"
                        time.sleep(3 * (attempt + 1))
                        continue
                    if not resp.ok:
                        last_error = f"{resp.status_code} ({model_name}): {resp.text[:300]}"
                        break
                    data = resp.json()
                    candidates = data.get("candidates", [])
                    if not candidates:
                        last_error = f"Empty candidates ({model_name}): {data}"
                        break
                    parts = candidates[0].get("content", {}).get("parts", [])
                    text = "".join(p.get("text", "") for p in parts).strip()
                    if text:
                        return text
                except Exception as exc:
                    last_error = f"{model_name}: {exc}"
                    time.sleep(2)

        raise GeminiGeneratorError(f"All Gemini models failed. Last error: {last_error}")

    @staticmethod
    def _parse_json_response(raw_text: str) -> Any:
        cleaned = raw_text.strip()
        cleaned = re.sub(r"^```(?:json)?\s*", "", cleaned)
        cleaned = re.sub(r"\s*```$", "", cleaned)
        try:
            return json.loads(cleaned)
        except json.JSONDecodeError:
            match = re.search(r"(\{[\s\S]*\}|\[[\s\S]*\])", cleaned)
            if match:
                return json.loads(match.group(1))
            raise

    def ideate_blog_topics(
        self,
        topic_contexts: List[Dict[str, Any]],
        existing_slugs_and_titles: List[str],
        count: int = 1,
    ) -> List[Dict[str, Any]]:
        """Ideate `count` fresh, non-duplicate technical blog topics in AI, Data Engineering, and Data Lakes."""
        system_instruction = (
            "You are a senior AI & Data Systems Architect and acclaimed technical blogger. "
            "Your job is to propose compelling, practical, deeply technical blog post topics focused on "
            "AI, Agentic AI, AI Automation, Data Engineering, and Data Lake / Lakehouse architectures. "
            "Never pitch products, Gumroad, paid courses, or sales offers — these are 100% pure educational blog posts."
        )

        prompt = f"""Propose {count} brand-new, high-signal technical blog topic(s) that do NOT overlap with existing posts.

REQUESTED TOPIC AREAS / SEEDS:
{json.dumps(topic_contexts, indent=2)}

EXISTING BLOG POSTS (DO NOT DUPLICATE THESE TOPICS OR SLUGS):
{json.dumps(existing_slugs_and_titles, indent=2)}

Return a JSON array of {count} blog blueprint object(s). Each object MUST strictly follow this structure:
[
  {{
    "slug": "url-friendly-kebab-case-slug-max-48-chars",
    "title": "Engaging, Specific Technical Blog Title (60-90 chars, insightful, not clickbait)",
    "topic_category": "one of: ai-automation, agentic-ai, data-engineering, data-lake-lakehouse, llm-ops",
    "summary": "2-sentence crisp summary of the core problem and architectural insight.",
    "key_takeaways": [
      "Concrete technical takeaway 1",
      "Concrete technical takeaway 2",
      "Concrete technical takeaway 3",
      "Concrete technical takeaway 4"
    ],
    "code_focus": "Specific code/SQL/config example to include (e.g., Apache Iceberg compaction SQL, LangGraph state machine in Python, Kafka CDC schema)",
    "tags": ["ai", "dataengineering", "python", "architecture"],
    "hashtags": ["#AI", "#DataEngineering", "#AgenticAI", "#DataLakehouse", "#Tech"]
  }}
]

Rules:
- Exactly 4 tags in `tags`, lowercase alphanumeric ONLY (no spaces, no hyphens, no #).
- 4-6 high-reach hashtags in `hashtags` starting with #.
- Pure educational engineering content only — zero product promos or Gumroad mentions.
"""
        raw = self._call_gemini(
            prompt=prompt,
            system_instruction=system_instruction,
            response_mime_type="application/json",
            temperature=0.8,
        )
        parsed = self._parse_json_response(raw)
        if isinstance(parsed, dict):
            parsed = [parsed]
        return parsed[:count]

    def generate_master_blog(self, blueprint: Dict[str, Any]) -> str:
        """Generate an engaging, emoji-enhanced master technical blog post in Markdown."""
        system_instruction = (
            "You are a staff AI & Data Engineer writing a genuinely interesting, practical technical blog post. "
            "Use clean Markdown, tasteful emojis in headings and callouts (e.g. 🚀, ⚡, 🛠️, 📌, 🧠, ⚠️) to make "
            "the post lively and scannable, and include real, working code/SQL/config examples. "
            "Never mention Gumroad, paid products, or any sales CTA. Do NOT wrap the response in outer ```markdown fences."
        )
        prompt = f"""Write a complete, engaging technical blog post (800-1,400 words) for:

Title: {blueprint['title']}
Topic Category: {blueprint.get('topic_category', 'data-engineering')}
Summary: {blueprint.get('summary', '')}
Key Takeaways:
{json.dumps(blueprint.get('key_takeaways', []), indent=2)}
Code / Architecture Focus: {blueprint.get('code_focus', '')}

Requirements:
- Start directly with `# {blueprint['title']}`.
- Open with a relatable engineering hook or production war story (with an emoji like ⚡ or 🚨).
- Include 3-4 well-structured sections with emoji-enhanced headings (e.g. `## 🧠 Why This Matters`, `## 🛠️ Architecture & Implementation`, `## ⚠️ Common Pitfalls`).
- Include at least 1 concrete, realistic code block (Python, SQL, YAML, etc.).
- End with a `## 📌 Key Takeaways` bulleted wrap-up.
- Purely educational — zero product links or sales pitches.
"""
        raw = self._call_gemini(
            prompt=prompt,
            system_instruction=system_instruction,
            response_mime_type="text/plain",
            temperature=0.7,
            max_output_tokens=8192,
        )
        raw = re.sub(r"^```(?:markdown|md)?\s*", "", raw.strip())
        raw = re.sub(r"\s*```$", "", raw.strip())
        return raw + "\n"

    def generate_devto_post(
        self,
        blueprint: Dict[str, Any],
        blog_markdown: str = "",
    ) -> Dict[str, Any]:
        """Generate a Dev.to-tailored technical article with 4 tags and engaging emojis."""
        system_instruction = (
            "You are a senior developer advocate writing on Dev.to. "
            "Tailor the article specifically for Dev.to's developer community: friendly, practical, "
            "code-rich, scannable with tasteful emojis (⚡, 🛠️, 📌, 🚀, 💡), and ending with a "
            "discussion prompt for comments. Never mention Gumroad or sell anything."
        )
        prompt = f"""Tailor this technical blog into a Dev.to article and return valid JSON.

Title: {blueprint.get('title', '')}
Summary: {blueprint.get('summary', '')}
Existing Tags: {json.dumps(blueprint.get('tags', []))}
Master Blog Content:
{blog_markdown[:4000]}

Return a single JSON object with these exact keys:
{{
  "title": "Developer-focused Dev.to title (60-90 chars)",
  "tags": ["tag1", "tag2", "tag3", "tag4"],
  "body_markdown": "Complete 600-1,100 word Dev.to Markdown article with engaging emojis in headings/callouts, concrete code/SQL examples, and a friendly closing question inviting reader comments."
}}

Strict Rules:
- Exactly 4 tags, lowercase alphanumeric ONLY (no spaces, no hyphens, no #), prioritizing high-traffic Dev.to tags like ai, dataengineering, python, machinelearning, architecture, devops, tutorial, opensource.
- Purely educational blog post — no product promos or Gumroad mentions.
"""
        raw = self._call_gemini(
            prompt=prompt,
            system_instruction=system_instruction,
            response_mime_type="application/json",
            temperature=0.7,
        )
        parsed = self._parse_json_response(raw)
        if not isinstance(parsed, dict):
            raise GeminiGeneratorError("Gemini returned non-object JSON for Dev.to post.")
        return parsed

    def generate_x_post(
        self,
        blueprint: Dict[str, Any],
        blog_markdown: str = "",
        article_url: Optional[str] = None,
    ) -> str:
        """Generate an X (Twitter)-tailored post (<= 275 chars) with punchy hook, emojis, and hashtags."""
        system_instruction = (
            "You are a senior AI & Data Engineer writing a scroll-stopping X (Twitter) post. "
            "Lead with a sharp, counter-intuitive insight or 2-3 ultra-crisp engineering tips. "
            "Use eye-catching emojis (⚡, 🛠️, 🧠, 🚀, 👇) and 2-3 relevant hashtags. "
            "Never sound like an ad or mention Gumroad/products. "
            "STRICT LIMIT: Total post MUST be 275 characters or fewer."
        )
        link_instruction = (
            f"- Include this Dev.to deep-dive link at the end: {article_url}"
            if article_url
            else "- Do NOT include any URL or placeholder link; make it a complete standalone insight."
        )
        prompt = f"""Write a single X (Twitter) post (MAX 275 characters total) tailored for X:

Topic: {blueprint.get('title', '')}
Summary: {blueprint.get('summary', '')}
Key Takeaways: {json.dumps(blueprint.get('key_takeaways', [])[:3])}
Suggested Hashtags: {json.dumps(blueprint.get('hashtags', [])[:4])}

Requirements:
- Hook readers in the first line with a bold engineering truth, common pitfall, or 2-3 mini bullet tips.
- Use 2-4 tasteful, eye-catching emojis.
- Include 2-3 high-reach hashtags (e.g. #AI #DataEngineering #AgenticAI #DataLakehouse).
{link_instruction}
- MUST be <= 275 characters total. Return ONLY the raw post text, no quotes or markdown fences.
"""
        raw = self._call_gemini(
            prompt=prompt,
            system_instruction=system_instruction,
            response_mime_type="text/plain",
            temperature=0.75,
        )
        tweet = raw.strip().strip('"').strip("'")
        if article_url and article_url not in tweet:
            max_prefix = 275 - len(article_url) - 1
            tweet = f"{tweet[:max_prefix].rstrip()} {article_url}"
        if len(tweet) > 280:
            if article_url and article_url in tweet:
                without_url = tweet.replace(article_url, "").strip()
                max_prefix = 278 - len(article_url) - 1
                tweet = f"{without_url[:max_prefix].rstrip()} {article_url}"
            else:
                tweet = tweet[:277].rstrip() + "..."
        return tweet

    def generate_bluesky_post(
        self,
        blueprint: Dict[str, Any],
        blog_markdown: str = "",
        article_url: Optional[str] = None,
    ) -> str:
        """Generate a Bluesky-tailored post (<= 295 chars) with builder tone, emojis, and hashtags."""
        system_instruction = (
            "You are a senior AI & Data Engineer sharing practical engineering notes on Bluesky. "
            "Bluesky favors authentic, builder-to-builder insights over hype. Lead with a sharp technical "
            "observation or mini-pattern, use engaging emojis (⚡, 🛠️, 📌, 🚀), and add 2-3 hashtags. "
            "Never mention Gumroad or products. STRICT LIMIT: Total post MUST be 295 characters or fewer."
        )
        link_instruction = (
            f"- Include this link to the full article: {article_url}"
            if article_url
            else "- Do NOT include any URL or placeholder link; make it a complete standalone post."
        )
        prompt = f"""Write a single Bluesky post (MAX 295 characters total) tailored for Bluesky:

Topic: {blueprint.get('title', '')}
Summary: {blueprint.get('summary', '')}
Key Takeaways: {json.dumps(blueprint.get('key_takeaways', [])[:3])}
Suggested Hashtags: {json.dumps(blueprint.get('hashtags', [])[:4])}

Requirements:
- Authentic, curious, builder-to-builder tone with a crisp technical takeaway.
- Use 2-4 eye-catching emojis.
- Include 2-3 hashtags (e.g. #AI #DataEngineering #OpenSource #DataLakehouse).
{link_instruction}
- MUST be <= 295 characters total. Return ONLY the raw post text, no quotes or markdown fences.
"""
        raw = self._call_gemini(
            prompt=prompt,
            system_instruction=system_instruction,
            response_mime_type="text/plain",
            temperature=0.75,
        )
        post_text = raw.strip().strip('"').strip("'")
        if article_url and article_url not in post_text:
            max_prefix = 295 - len(article_url) - 1
            post_text = f"{post_text[:max_prefix].rstrip()} {article_url}"
        if len(post_text) > 300:
            if article_url and article_url in post_text:
                without_url = post_text.replace(article_url, "").strip()
                max_prefix = 298 - len(article_url) - 1
                post_text = f"{without_url[:max_prefix].rstrip()} {article_url}"
            else:
                post_text = post_text[:297].rstrip() + "..."
        return post_text

    def generate_linkedin_post(
        self,
        blueprint: Dict[str, Any],
        blog_markdown: str = "",
        article_url: Optional[str] = None,
    ) -> str:
        """Generate a LinkedIn-tailored post (700-1,300 chars) with architectural hook, emoji bullets, and hashtags."""
        system_instruction = (
            "You are a Principal AI & Data Systems Architect sharing practical engineering insights on LinkedIn. "
            "Write a crisp, scannable, high-signal LinkedIn post that engineers and tech leads love to read and "
            "comment on. Use tasteful emojis for visual structure, short paragraphs, and zero sales/product pitch."
        )
        link_instruction = (
            f"- Include a natural closing line with 👉 pointing to the full technical write-up: {article_url}"
            if article_url
            else "- End with an engaging question asking readers how they handle this in production."
        )
        prompt = f"""Write an engaging LinkedIn post (700-1,300 characters) tailored for LinkedIn:

Topic: {blueprint.get('title', '')}
Summary: {blueprint.get('summary', '')}
Key Takeaways: {json.dumps(blueprint.get('key_takeaways', []), indent=2)}
Suggested Hashtags: {json.dumps(blueprint.get('hashtags', [])[:5])}
Excerpts from Blog:
{blog_markdown[:2000]}

Requirements:
- Lines 1-2: Scroll-stopping architectural hook or production lesson with a punchy emoji (e.g. ⚡ or 🚨).
- Body: 3-4 concise, practical technical insights using clean emoji bullets (e.g. 🔹, 🛠️, ✅, 📌).
- Closing: {link_instruction}
- Footer: 4-5 relevant LinkedIn hashtags (e.g. #AI #DataEngineering #AgenticAI #DataLakehouse #SoftwareArchitecture).
- Purely educational — never mention Gumroad, pricing, or products.
- Return ONLY the raw post text (no markdown code fences).
"""
        raw = self._call_gemini(
            prompt=prompt,
            system_instruction=system_instruction,
            response_mime_type="text/plain",
            temperature=0.7,
        )
        post_text = raw.strip()
        if article_url and article_url not in post_text:
            post_text = f"{post_text}\n\n👉 Full deep-dive: {article_url}"
        return post_text[:2900]
