# OneLineClips (`one-line-clipper`)

Workspace combining:
- **`mycliper/`** — Offline macOS clipper UI (`studio_app.py`), queue (`yt_queue.py`), headless runner (`headless_queue.py`), and downloader (`yt_downloader.py`).
- **`costome thumbnial/yt-studio-bot/`** — AutoHub dashboard (`ui_server.py`), end-to-end channel pipeline (`pipeline_runner.py`), AI timestamp generator, and YouTube/Instagram uploaders.

---

## ☁️ GitHub Actions Download & Auto-Unzip Route

Every **YouTube video, audio/MP3, and subtitle/transcript download** across the entire `onelineclips` workspace — whether triggered from **`Launch MyCliper.command`**, **`yt_queue.py`**, **`headless_queue.py`**, **`download_videos.py`**, or **`Launch AutoHub UI.command` / `pipeline_runner.py` (Auto Bot / Auto Pilot)** — automatically routes through **GitHub Actions** on **`dostoevskydmitrycyka/one-line-clipper`** when `mycliper/.github_cloud_config.json` has `"use_cloud_backend": true`:

1. **Zero UI changes:** Front-end apps stay unchanged.
2. **Auto cookie sync:** Local `mycliper/cookies.txt` is automatically encrypted (`PyNaCl`) and synced to the GitHub secret `YT_COOKIES_TXT` whenever it changes (SHA-256 cached).
3. **Fast GitHub download:** `.github/workflows/cloud_download.yml` runs on GitHub's `ubuntu-latest` internet (`mode`: `video`, `audio`, or `subtitles`, `working-directory: mycliper`).
4. **Auto-download & auto-unzip:** `mycliper/cloud_runner.py` fetches the `mycliper-download` ZIP artifact and extracts it directly into `mycliper/downloaded_videos/` (or `downloaded_videos/audio/`), so clipping and uploading continue seamlessly as usual.
5. **Full cloud clipping option:** `.github/workflows/cloud_clipper.yml` + `mycliper/Run Cloud Clipper (Fast GitHub).command` run the entire clipping job on GitHub and auto-unzip finished clips straight into your output folder.
6. **Automatic local fallback:** Falls back to local `yt-dlp` if disabled (`"use_cloud_backend": false`), offline, or already running inside `GITHUB_ACTIONS=true`.

> **Note:** Lightweight metadata/search calls (`-J` with `--skip-download`) in `idea_scraper.py` remain local to avoid 30s GitHub VM cold-start overhead per search result.

---

## 📝 Repository Migration

Migrated from the legacy `HariomSinghKumarOmGit` repos (`tickuploader`, `BulkClipper`, `ideasPoster`) into the unified **`dostoevskydmitrycyka/one-line-clipper`** repository with root `.github/workflows/` (`cloud_clipper.yml` and `cloud_download.yml`).
