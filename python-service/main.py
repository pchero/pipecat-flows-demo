import asyncio
import json
import sys
from typing import Optional, List
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field
from loguru import logger
from dotenv import load_dotenv

from pipeline import run_pipeline
from task import task_manager

load_dotenv(override=True)

app = FastAPI(title="Hamsai Pipecat Service")


class Message(BaseModel):
    role: Optional[str] = None
    content: Optional[str] = None

    class Config:
        extra = "ignore"


class PipelineRequest(BaseModel):
    id: Optional[str] = None
    llm_type: Optional[str] = None
    stt_type: Optional[str] = None
    stt_language: Optional[str] = None
    tts_type: Optional[str] = None
    tts_voice_id: Optional[str] = None
    llm_messages: Optional[List[Message]] = Field(default_factory=list)


@app.post("/run")
async def run_pipeline_endpoint(req: PipelineRequest):
    try:
        logger.info(json.dumps({
            "event": "run_request",
            "id": req.id,
            "llm_type": req.llm_type,
            "stt_type": req.stt_type,
            "tts_type": req.tts_type,
        }))

        async def wrapper():
            try:
                await run_pipeline(
                    req.id,
                    req.llm_type,
                    stt_language=req.stt_language,
                    tts_voice_id=req.tts_voice_id,
                    llm_messages=[m.model_dump() for m in req.llm_messages],
                )
            except Exception as e:
                logger.exception(f"Pipeline failed id={req.id}: {e}")

        asyncio.create_task(wrapper())
        return {"status": "ok"}

    except Exception as e:
        logger.exception(f"Run endpoint failed: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/stop")
async def stop_pipeline(id: str):
    logger.info(f"Stop request for id={id}")
    cancelled = await task_manager.stop(id)
    if not cancelled:
        raise HTTPException(404, f"No pipeline with id '{id}'")
    return {"status": "stopped", "id": id}


logger.remove()
logger.add(sys.stdout, serialize=True)

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8000)
