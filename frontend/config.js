// Automatically uses FastAPI WebSocket (/ws/scores) or Vercel Serverless API (/api/snapshot)
// when hosted via the backend. Falls back to built-in demo.js if opened statically offline.
window.CLH_CONFIG = {
  wsUrl: "auto",
  stallMinutes: 10
};
