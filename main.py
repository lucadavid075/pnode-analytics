from fastapi import FastAPI
import httpx
from joblib import Memory
import asyncio
import time

app = FastAPI(
    title="PNode Aggregation API",
    description="Aggregates version, stats and pNode lists from multiple IP nodes with caching.",
    version="2.0.0"
)

IP_NODES = [
    "173.212.203.145",
    "173.212.220.65",
    "161.97.97.41",
    "192.190.136.36",
    "192.190.136.37",
    "192.190.136.38",
    "192.190.136.28",
    "192.190.136.29",
    "207.244.255.1"
]

# Joblib memory for caching
memory = Memory(location=".cache", verbose=0)
CACHE_TTL = 60  # seconds

# Async helper to fetch a single method from a node
async def prpc(ip: str, method: str):
    url = f"http://{ip}:6000/rpc"
    payload = {"jsonrpc": "2.0", "method": method, "id": 1}
    try:
        async with httpx.AsyncClient(timeout=3.0) as client:
            r = await client.post(url, json=payload)
            return r.json()
    except Exception as e:
        return {"error": str(e)}

# Cache wrapper for each IP + method
@memory.cache
def cached_call(ip: str, method: str, timestamp: float):
    import asyncio
    return asyncio.run(prpc(ip, method))

@app.get("/all-nodes", summary="Fast aggregated PNode data with caching")
async def get_all_nodes():
    results = {}
    merged_pods = []
    timestamp = time.time() // CACHE_TTL  # integer to invalidate cache every TTL seconds

    async def fetch_node(ip):
        # Fetch each method concurrently
        version_task = asyncio.to_thread(cached_call, ip, "get-version", timestamp)
        stats_task = asyncio.to_thread(cached_call, ip, "get-stats", timestamp)
        pods_task = asyncio.to_thread(cached_call, ip, "get-pods", timestamp)

        version, stats, pods = await asyncio.gather(version_task, stats_task, pods_task)

        is_offline = version.get("error") or stats.get("error") or pods.get("error")
        results[ip] = {
            "status": "offline" if is_offline else "online",
            "version": version,
            "stats": stats,
            "pods": pods.get("result", {}).get("pods", [])
        }

        for p in pods.get("result", {}).get("pods", []):
            p["source_ip"] = ip
            merged_pods.append(p)

    # Run all IP nodes concurrently
    await asyncio.gather(*(fetch_node(ip) for ip in IP_NODES))

    # Deduplicate merged pods by address
    unique = {p["address"]: p for p in merged_pods if "address" in p}

    summary = {
        "unique_pnodes": len(unique),
        "online_ip_nodes": sum(1 for v in results.values() if v["status"] == "online"),
        "offline_ip_nodes": sum(1 for v in results.values() if v["status"] == "offline")
    }

    return {
        "ip_nodes": results,
        "merged_pnodes": list(unique.values()),
        "summary": summary
    }

@app.get("/", summary="Root endpoint")
async def root():
    return {"message": "PNode Aggregation API", "endpoints": ["/all-nodes", "/docs", "/redoc"]}
