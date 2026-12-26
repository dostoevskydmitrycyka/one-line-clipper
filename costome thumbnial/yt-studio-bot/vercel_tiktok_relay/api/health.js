export default function handler(req, res) {
  res.status(200).json({
    ok: true,
    service: "onelineclips-tiktok-relay",
    region: process.env.VERCEL_REGION || "unknown",
  });
}
