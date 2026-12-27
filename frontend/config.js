// Automatically uses FastAPI WebSocket (/ws/scores) on the distributed backend, or falls back
// to clearly labelled serverless polling / offline demo. Set backendUrl to point a Vercel
// frontend directly at a deployed Docker Compose FastAPI backend (or set BACKEND_API_URL on Vercel).
window.CLH_CONFIG = {
  backendUrl: "",
  wsUrl: "auto",
  stallMinutes: 10
};
