# TikTok US Vercel Relay (`iad1`)

Deploy this folder to your US-hosted Vercel account so TikTok uploads originate from a US region instead of India.

## Deploy
1. `cd vercel_tiktok_relay`
2. `npx vercel --prod`
3. In Vercel Project Settings -> Environment Variables, add:
   - `RELAY_SECRET` = a strong random string (paste the same value into AutoHub -> 50-Niche Hub -> TikTok).
4. Copy your deployed URL (e.g. `https://your-relay.vercel.app`) into AutoHub -> 50-Niche Hub -> TikTok `relay_url`.

## Notes
- For clips **<= 3 MB**, the client sends `video_base64` (`FILE_UPLOAD`).
- For clips **> 3 MB** (most HD clips), set `public_video_base_url` in AutoHub (e.g. Cloudflare R2 / S3 / public host) so TikTok pulls the video directly via `PULL_FROM_URL`.
- Verify deployment with `GET https://your-relay.vercel.app/api/health`.
