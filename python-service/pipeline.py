import asyncio
import os
import time
from loguru import logger

from google import genai
import google.oauth2.service_account
from google.auth.transport.requests import Request

# TTS
from pipecat.services.google.tts import GoogleTTSService

# STT
from pipecat.services.google.stt import GoogleSTTService
from pipecat.transcriptions.language import Language

# LLM
from pipecat.services.google.llm import GoogleLLMService

from pipecat.processors.aggregators.openai_llm_context import OpenAILLMContext

GOOGLE_CREDENTIALS_PATH = os.environ.get("GOOGLE_APPLICATION_CREDENTIALS", "")


VERTEX_PROJECT = os.environ.get("VERTEX_PROJECT", "voipbin-production")
VERTEX_LOCATION = os.environ.get("VERTEX_LOCATION", "us-central1")


class ServiceAccountGoogleLLMService(GoogleLLMService):
    """GoogleLLMService using service account credentials via Vertex AI."""

    def __init__(self, *, credentials_path: str, **kwargs):
        self._sa_credentials_path = credentials_path
        # Pass a dummy api_key to satisfy the parent constructor
        super().__init__(api_key="unused", **kwargs)

    def create_client(self):
        creds = google.oauth2.service_account.Credentials.from_service_account_file(
            self._sa_credentials_path,
            scopes=["https://www.googleapis.com/auth/cloud-platform"],
        )
        creds.refresh(Request())
        self._client = genai.Client(
            vertexai=True,
            project=VERTEX_PROJECT,
            location=VERTEX_LOCATION,
            credentials=creds,
        )


# pipecat-flows adapter uses type(llm).__name__ == "GoogleLLMService" for detection.
# Rename our subclass so the adapter recognizes it as a Google LLM.
ServiceAccountGoogleLLMService.__name__ = "GoogleLLMService"

# Pipeline
from pipecat.audio.vad.silero import SileroVADAnalyzer
from pipecat.audio.vad.vad_analyzer import VADParams
from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.runner import PipelineRunner
from pipecat.pipeline.task import PipelineParams, PipelineTask
from pipecat.serializers.protobuf import ProtobufFrameSerializer
from pipecat.transports.websocket.client import (
    WebsocketClientParams,
    WebsocketClientTransport,
)

from pipecat_flows import FlowManager

from flows.restaurant import create_flow_config
from task import task_manager

PIPECATCALL_ADDRESS = os.environ.get("PIPECATCALL_ADDRESS", "localhost:8080")
PIPECATCALL_WS_URL = "ws://" + PIPECATCALL_ADDRESS
PIPELINE_SESSION_TIMEOUT = 180


def _parse_language(language_str: str) -> Language:
    try:
        return Language[language_str.replace("-", "_").upper()]
    except (KeyError, AttributeError):
        return Language.EN_US


def create_stt_service(language: str = None):
    lang = _parse_language(language) if language else Language.EN_US
    return GoogleSTTService(
        credentials_path=GOOGLE_CREDENTIALS_PATH,
        params=GoogleSTTService.InputParams(
            languages=[lang],
            model="latest_long",
            enable_automatic_punctuation=True,
            enable_interim_results=True,
        ),
    )


def create_tts_service(voice_id: str = None):
    return GoogleTTSService(
        credentials_path=GOOGLE_CREDENTIALS_PATH,
        voice_id=voice_id or "en-US-Chirp3-HD-Charon",
    )


def create_llm_service(llm_type: str, messages: list[dict]):
    valid_messages = [m for m in messages if m.get("role") and m.get("content")]

    if "." in llm_type:
        service_name, model_name = llm_type.split(".", 1)
    else:
        raise ValueError(f"Wrong LLM format: {llm_type}. Expected: 'service.model'")

    if service_name.lower() == "google":
        llm = ServiceAccountGoogleLLMService(
            credentials_path=GOOGLE_CREDENTIALS_PATH,
            model=model_name,
        )
        ctx = OpenAILLMContext(messages=valid_messages)
        aggregator = llm.create_context_aggregator(ctx)
        return llm, aggregator
    else:
        raise ValueError(f"Unsupported LLM service: {service_name}")


def create_websocket_transport(direction: str, id: str, vad_analyzer=None):
    uri = f"{PIPECATCALL_WS_URL}/ws/pipecat/{id}?direction={direction}"
    logger.info(f"WebSocket transport URI: {uri}")

    return WebsocketClientTransport(
        uri=uri,
        params=WebsocketClientParams(
            serializer=ProtobufFrameSerializer(),
            audio_in_enabled=True,
            audio_out_enabled=True,
            add_wav_header=False,
            vad_analyzer=vad_analyzer,
            session_timeout=PIPELINE_SESSION_TIMEOUT,
        ),
    )


async def run_pipeline(
    id: str,
    llm_type: str,
    stt_language: str = None,
    tts_voice_id: str = None,
    llm_messages: list = None,
):
    total_start = time.monotonic()
    logger.info(f"Starting pipeline id={id}")

    if llm_messages is None:
        llm_messages = []

    transport_input = None
    transport_output = None
    task = None

    init_tasks = {}

    async def init_stt_and_input_ws():
        stt_service = create_stt_service(language=stt_language)
        vad_analyzer = SileroVADAnalyzer(params=VADParams(stop_secs=0.8))
        transport = create_websocket_transport("input", id, vad_analyzer=vad_analyzer)
        return {"stt_service": stt_service, "transport_input": transport}

    async def init_tts():
        tts_service = create_tts_service(voice_id=tts_voice_id)
        return {"tts_service": tts_service}

    async def init_llm():
        # Pass empty messages — FlowManager controls context via flow nodes
        llm_service, aggregator = create_llm_service(llm_type, [])
        return {"llm_service": llm_service, "llm_context_aggregator": aggregator}

    async def init_output_ws():
        transport = create_websocket_transport("output", id, vad_analyzer=None)
        return {"transport_output": transport}

    init_tasks["stt_input"] = asyncio.create_task(init_stt_and_input_ws())
    init_tasks["tts"] = asyncio.create_task(init_tts())
    init_tasks["llm"] = asyncio.create_task(init_llm())
    init_tasks["ws_output"] = asyncio.create_task(init_output_ws())

    try:
        results_list = await asyncio.gather(*init_tasks.values())
    except Exception as e:
        logger.error(f"Pipeline init failed: {e}")
        for t in init_tasks.values():
            if not t.done():
                t.cancel()
        raise

    results = {}
    for part in results_list:
        results.update(part)

    logger.info(f"All components initialized in {time.monotonic() - total_start:.3f}s")

    stt_service = results["stt_service"]
    tts_service = results["tts_service"]
    llm_service = results["llm_service"]
    llm_context_aggregator = results["llm_context_aggregator"]
    transport_input = results["transport_input"]
    transport_output = results["transport_output"]

    pipeline = Pipeline([
        transport_input.input(),
        stt_service,
        llm_context_aggregator.user(),
        llm_service,
        tts_service,
        llm_context_aggregator.assistant(),
        transport_output.output(),
    ])

    task = PipelineTask(
        pipeline,
        params=PipelineParams(
            audio_out_sample_rate=16000,
            enable_metrics=True,
            enable_usage_metrics=True,
        ),
    )

    await task_manager.add(id, task)

    # Set up Pipecat Flows for structured conversation
    flow_config = create_flow_config()
    flow_manager = FlowManager(
        task=task,
        llm=llm_service,
        context_aggregator=llm_context_aggregator,
        tts=tts_service,
        flow_config=flow_config,
    )
    await flow_manager.initialize()

    runner = PipelineRunner()
    logger.info(f"Total init: {time.monotonic() - total_start:.3f}s. Running pipeline id={id}")

    try:
        await runner.run(task)
    except asyncio.CancelledError:
        logger.info(f"Pipeline cancelled id={id}")
    except Exception as e:
        logger.error(f"Pipeline error id={id}: {e}")
    finally:
        logger.info(f"Cleaning up pipeline id={id}")
        if task:
            await task.cancel()
        if transport_input:
            await transport_input.cleanup()
        if transport_output:
            await transport_output.cleanup()
        await task_manager.remove(id)
        logger.info(f"Pipeline cleaned id={id}")
