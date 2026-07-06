from fastapi import FastAPI, Request, HTTPException
from fastapi.responses import JSONResponse, StreamingResponse
import httpx

SERVERS = {
    "mi50": "http://127.0.0.1:1234",
    "rx6600": "http://192.168.0.245:1234",
    "rtx5050": "http://192.168.0.85:1234",
}

app = FastAPI()

# model_id -> server_name
MODEL_TO_SERVER = {}

# OpenAI model info
MODEL_INFO = {}

# Native LM Studio model info
MODEL_NATIVE = {}


async def refresh_models():
    global MODEL_TO_SERVER, MODEL_INFO, MODEL_NATIVE

    MODEL_TO_SERVER.clear()
    MODEL_INFO.clear()
    MODEL_NATIVE.clear()

    async with httpx.AsyncClient(timeout=30) as client:

        for server, url in SERVERS.items():

            try:
                # ------------------------------------------------------
                # OpenAI API
                # ------------------------------------------------------
                r = await client.get(f"{url}/v1/models")
                r.raise_for_status()

                for model in r.json()["data"]:

                    model_id = model["id"]

                    if model_id not in MODEL_TO_SERVER:
                        MODEL_TO_SERVER[model_id] = server
                        MODEL_INFO[model_id] = model

                # ------------------------------------------------------
                # Native LM Studio API
                # ------------------------------------------------------
                try:
                    native = await client.get(f"{url}/api/v1/models")
                    native.raise_for_status()

                    for model in native.json()["models"]:

                        key = model["key"]

                        if key not in MODEL_NATIVE:
                            MODEL_NATIVE[key] = model

                except Exception as e:
                    print(f"[{server}] Native API unavailable: {e}")

            except Exception as e:
                print(f"[{server}] Offline: {e}")

    print("\nLoaded models:")
    for model, server in MODEL_TO_SERVER.items():
        print(f"{server:8} -> {model}")
    print()


@app.on_event("startup")
async def startup():
    await refresh_models()


# ----------------------------------------------------------------------
# OPENAI MODELS
# ----------------------------------------------------------------------

@app.get("/v1/models")
async def models():

    await refresh_models()

    return {
        "object": "list",
        "data": list(MODEL_INFO.values())
    }


# ----------------------------------------------------------------------
# LM STUDIO MODELS
# ----------------------------------------------------------------------

@app.get("/api/v1/models")
async def api_models():

    await refresh_models()

    return {
        "models": list(MODEL_NATIVE.values())
    }


@app.get("/v1/models/{model_id:path}")
async def model_info(model_id: str):

    if model_id not in MODEL_INFO:
        raise HTTPException(404, "Unknown model")

    return MODEL_INFO[model_id]


@app.get("/api/v1/models/{model_id:path}")
async def api_model_info(model_id: str):

    if model_id not in MODEL_NATIVE:
        raise HTTPException(404, "Unknown model")

    return MODEL_NATIVE[model_id]


# ----------------------------------------------------------------------
# CHAT
# ----------------------------------------------------------------------

@app.post("/v1/chat/completions")
async def chat(request: Request):

    body = await request.json()

    print("=" * 80)
    print(body)
    print("=" * 80)

    model = body.get("model")

    if not model:
        raise HTTPException(400, "No model supplied")

    if model not in MODEL_TO_SERVER:
        await refresh_models()

    if model not in MODEL_TO_SERVER:
        raise HTTPException(
            404,
            f"Unknown model '{model}'"
        )

    server = MODEL_TO_SERVER[model]
    target = SERVERS[server]

    print(f"Forwarding '{model}' to {server}")

    # Streaming

    if body.get("stream", False):

        async def generate():

            async with httpx.AsyncClient(timeout=None) as client:

                async with client.stream(
                    "POST",
                    f"{target}/v1/chat/completions",
                    json=body,
                ) as upstream:

                    async for chunk in upstream.aiter_bytes():
                        yield chunk

        return StreamingResponse(
            generate(),
            media_type="text/event-stream",
        )

    # Normal request

    async with httpx.AsyncClient(timeout=None) as client:

        response = await client.post(
            f"{target}/v1/chat/completions",
            json=body,
        )

    return JSONResponse(
        response.json(),
        status_code=response.status_code,
    )


@app.post("/api/v1/chat/completions")
async def api_chat(request: Request):
    return await chat(request)


# ----------------------------------------------------------------------
# EMBEDDINGS
# ----------------------------------------------------------------------

@app.post("/v1/embeddings")
async def embeddings(request: Request):

    body = await request.json()

    model = body.get("model")

    if not model:
        raise HTTPException(400, "No model supplied")

    if model not in MODEL_TO_SERVER:
        await refresh_models()

    if model not in MODEL_TO_SERVER:
        raise HTTPException(404, "Unknown model")

    server = MODEL_TO_SERVER[model]

    async with httpx.AsyncClient(timeout=None) as client:

        response = await client.post(
            f"{SERVERS[server]}/v1/embeddings",
            json=body,
        )

    return JSONResponse(
        response.json(),
        status_code=response.status_code,
    )


@app.post("/api/v1/embeddings")
async def api_embeddings(request: Request):
    return await embeddings(request)
