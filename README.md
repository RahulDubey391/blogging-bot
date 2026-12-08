# Blogging Content Agent (`blogging-bot`)

An autonomous technical blogging pipeline powered by **Gemini** and **GitHub Actions** that ideates, writes, tailors, and publishes engaging, emoji-rich engineering posts across **Dev.to**, **X (Twitter)**, **LinkedIn**, and **Bluesky**.

## Focus Areas
- **AI Automation & Workflows**
- **Agentic AI & Multi-Agent Systems**
- **Data Engineering & Pipelines**
- **Data Lake & Lakehouse Architecture** (Apache Iceberg, Delta Lake, Trino, Spark, Parquet, etc.)
- Or any **custom topic** passed via workflow input or `--topics`!

---

## GitHub Actions Workflow (`workflow_dispatch`)
Trigger manually from **Actions → Autonomous Technical Blogging Agent → Run workflow**:
- `posts_count`: Number of blog posts to generate & publish (default: `1`)
- `topics`: Comma-separated category keys or custom topics (default: `ai-automation,agentic-ai,data-engineering,data-lake-lakehouse`)
- `publish_devto`: Publish article to Dev.to (`true`/`false`)
- `publish_x`: Publish post to X (`true`/`false`)
- `publish_bluesky`: Publish post to Bluesky (`true`/`false`)
- `publish_linkedin`: Publish post to LinkedIn (`true`/`false`)
- `live`: Publish live (uncheck for dry-run local generation only)

### Required GitHub Repository Secrets
Add these in **Settings → Secrets and variables → Actions → New repository secret**:

| Secret Name | Platform |
| :--- | :--- |
| `GEMINI_API_KEY` | Google Gemini API |
| `DEVTO_API_KEY` | Dev.to |
| `X_API_KEY` | X (Twitter) Consumer Key |
| `X_API_KEY_SECRET` | X (Twitter) Consumer Secret |
| `X_ACCESS_TOKEN` | X (Twitter) Access Token |
| `X_ACCESS_TOKEN_SECRET` | X (Twitter) Access Token Secret |
| `BLUESKY_HANDLE` | Bluesky Handle (e.g. `user.bsky.social`) |
| `BLUESKY_APP_PASSWORD` | Bluesky App Password |
| `LINKEDIN_ACCESS_TOKEN` | LinkedIn OAuth 2.0 Access Token |

---

## Local CLI Usage

```bash
pip install -r requirements.txt

# Verify configured credentials
python -m src.cli verify

# Dry-run: generate 1 blog + tailored posts for all 4 platforms without publishing
python -m src.cli auto-run --count 1

# Publish live to selected platforms with custom topic
python -m src.cli auto-run --count 1 --topics "Apache Iceberg compaction" --live --skip-x
```
