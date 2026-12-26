// US-region (iad1) Vercel relay for TikTok Content Posting API v2
// Supports both PULL_FROM_URL (recommended for clips >3 MB) and small FILE_UPLOAD (base64).

export default async function handler(req, res) {
  if (req.method !== "POST") {
    return res.status(405).json({ ok: false, error: "Method not allowed" });
  }

  const requiredSecret = process.env.RELAY_SECRET;
  if (requiredSecret && req.headers["x-relay-secret"] !== requiredSecret) {
    return res.status(401).json({ ok: false, error: "Invalid x-relay-secret" });
  }

  const {
    access_token,
    title = "",
    privacy_level = "PUBLIC_TO_EVERYONE",
    source = "PULL_FROM_URL",
    video_url = "",
    video_base64 = "",
  } = req.body || {};

  if (!access_token) {
    return res.status(400).json({ ok: false, error: "Missing access_token" });
  }

  const postInfo = {
    title: String(title).slice(0, 2200),
    privacy_level,
    disable_duet: false,
    disable_comment: false,
    disable_stitch: false,
  };

  try {
    let sourceInfo;
    let fileBuffer = null;

    if (source === "PULL_FROM_URL") {
      if (!video_url) {
        return res.status(400).json({ ok: false, error: "Missing video_url for PULL_FROM_URL" });
      }
      sourceInfo = { source: "PULL_FROM_URL", video_url };
    } else if (source === "FILE_UPLOAD") {
      if (!video_base64) {
        return res.status(400).json({ ok: false, error: "Missing video_base64 for FILE_UPLOAD" });
      }
      fileBuffer = Buffer.from(video_base64, "base64");
      sourceInfo = {
        source: "FILE_UPLOAD",
        video_size: fileBuffer.length,
        chunk_size: fileBuffer.length,
        total_chunk_count: 1,
      };
    } else {
      return res.status(400).json({ ok: false, error: `Unsupported source: ${source}` });
    }

    const initResp = await fetch("https://open.tiktokapis.com/v2/post/publish/video/init/", {
      method: "POST",
      headers: {
        Authorization: `Bearer ${access_token}`,
        "Content-Type": "application/json; charset=UTF-8",
      },
      body: JSON.stringify({
        post_info: postInfo,
        source_info: sourceInfo,
      }),
    });

    const initData = await initResp.json().catch(() => ({}));
    if (!initResp.ok || (initData.error && initData.error.code && initData.error.code !== "ok")) {
      return res.status(502).json({
        ok: false,
        error: initData?.error?.message || `TikTok init HTTP ${initResp.status}`,
        details: initData,
      });
    }

    const publishId = initData?.data?.publish_id || "";
    const uploadUrl = initData?.data?.upload_url || "";

    if (source === "FILE_UPLOAD" && uploadUrl && fileBuffer) {
      const putResp = await fetch(uploadUrl, {
        method: "PUT",
        headers: {
          "Content-Type": "video/mp4",
          "Content-Length": String(fileBuffer.length),
          "Content-Range": `bytes 0-${fileBuffer.length - 1}/${fileBuffer.length}`,
        },
        body: fileBuffer,
      });
      if (!putResp.ok) {
        return res.status(502).json({
          ok: false,
          error: `TikTok PUT upload failed HTTP ${putResp.status}`,
          publish_id: publishId,
        });
      }
    }

    return res.status(200).json({
      ok: true,
      publish_id: publishId,
      region: process.env.VERCEL_REGION || "iad1",
    });
  } catch (err) {
    return res.status(500).json({
      ok: false,
      error: err?.message || "Unexpected relay error",
    });
  }
}
