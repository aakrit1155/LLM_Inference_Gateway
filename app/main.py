from fastapi import FastAPI
import redis.asyncio as redis

app = FastAPI()
r = redis.from_url("redis://localhost:6379")

@app.get("/health")
async def health():
    return {"status": "ok", "redis": await r.ping()}