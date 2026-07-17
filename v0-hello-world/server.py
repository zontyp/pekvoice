"""
🎙️ pekvoice v0 — Hello-World voice loop server

The whole pipeline in one file. Browser opens a WebSocket, ships mic audio
in as 16-bit PCM, and we stream synthesized speech back the same way.

Pipeline:
    🎤 mic ──► VAD ──► STT (Deepgram) ──► LLM (OpenAI) ──► TTS (Deepgram Aura) ──► 🔊

Latency we're chasing for a "feels real" conversation:
    end-of-speech ──► first audio byte back  <  1 second
"""

import asyncio
import base64
import hmac
import json
import os
import random
import re
import socket
import ssl
import struct
import sys
import urllib.parse
import urllib.request
import time
from xml.sax.saxutils import escape as _xml_escape  # 🛟 escape & in the Vobiz answer XML
from collections import defaultdict, deque
from contextlib import asynccontextmanager

from deepgram import DeepgramClient, SpeakOptions
from deepgram.clients.listen.v1.websocket.async_client import LiveTranscriptionEvents
from deepgram.clients.listen.v1.websocket.options import LiveOptions
from deepgram.clients.speak.v1.websocket import SpeakWSOptions
# 🌐 pipecat's language enum — used to flip Deepgram STT + Cartesia TTS into Hindi.
from pipecat.transcriptions.language import Language
from deepgram.clients.speak.v1.websocket.client import SpeakWebSocketEvents
from dotenv import load_dotenv
from fastapi import FastAPI, Header, HTTPException, Request, WebSocket, WebSocketDisconnect
from fastapi.websockets import WebSocketState
from fastapi.responses import FileResponse, JSONResponse, Response
from fastapi.middleware.cors import CORSMiddleware
from loguru import logger
from pydantic import BaseModel, Field

# 📦 Pipecat is doing the heavy lifting — it parallelizes STT/LLM/TTS streams
# and handles barge-in interruption out of the box.
from pipecat.audio.vad.silero import SileroVADAnalyzer
from pipecat.audio.vad.vad_analyzer import VADParams
from pipecat.frames.frames import (
    Frame,
    FunctionCallResultProperties,
    InputAudioRawFrame,
    InterimTranscriptionFrame,
    LLMFullResponseStartFrame,
    LLMFullResponseEndFrame,
    LLMTextFrame,
    StartInterruptionFrame,
    TTSAudioRawFrame,
    TTSSpeakFrame,
    TTSTextFrame,
    TTSStartedFrame,
    TTSStoppedFrame,
    TranscriptionFrame,
    ErrorFrame,
    UserStartedSpeakingFrame,
    UserStoppedSpeakingFrame,
)
from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.runner import PipelineRunner
from pipecat.pipeline.task import PipelineParams, PipelineTask
from pipecat.processors.aggregators.openai_llm_context import OpenAILLMContext, OpenAILLMContextFrame
from pipecat.processors.frame_processor import FrameDirection, FrameProcessor
from pipecat.serializers.protobuf import ProtobufFrameSerializer
from pipecat.services.ai_services import TTSService
from pipecat.services.deepgram import DeepgramSTTService, DeepgramTTSService
from pipecat.services.openai import OpenAILLMService
from pipecat.transports.network.fastapi_websocket import (
    FastAPIWebsocketParams,
    FastAPIWebsocketTransport,
)
from pipecat.transports.base_transport import BaseTransport, TransportParams

from vobiz_transport import VobizTransport

load_dotenv()

# 📋 Config — everything tunable lives in env so we don't rebuild the image
# every time we want to swap a voice or tweak the persona.
DEEPGRAM_API_KEY = os.environ["DEEPGRAM_API_KEY"]
OPENAI_API_KEY = os.environ["OPENAI_API_KEY"]
# 🤖 LLM endpoint knobs. Default remains OpenAI, but Groq speaks the same
# OpenAI-compatible chat.completions dialect, so we can point Pipecat's
# OpenAILLMService at Groq with only env changes. Tiny voice bots love boring
# compatibility layers. ⚡
LLM_API_KEY = os.environ.get("PEKVOICE_LLM_API_KEY") or os.environ.get("GROQ_API_KEY") or OPENAI_API_KEY
LLM_BASE_URL = os.environ.get("PEKVOICE_LLM_BASE_URL") or None
SYSTEM_PROMPT = os.environ.get(
    "PEKVOICE_SYSTEM_PROMPT",
    "You are Pekzho, pronounced Peckzo, a low-latency voice receptionist. "
    "When saying your own name aloud, write it as Peckzo so TTS pronounces it correctly. "
    "Reply in very short natural sentences. "
    "Max 2 sentences. Avoid one-word replies because very short TTS clips can sound clipped. "
    "Greetings/farewells/thanks: answer with short phrases, e.g. Hi there., Bye for now., "
    "You're welcome. Tasks/bookings: start with exactly Sure., Got it., Done., or Okay. "
    "Then ask only the next needed question or give only the needed confirmation. "
    "No bullet points. No explanations. No extra helpful text.",
)
VOICE = os.environ.get("PEKVOICE_VOICE", "aura-2-asteria-en")
# 🌊 Cartesia Sonic config — only needed when PEKVOICE_TTS_MODE=cartesia, so we
# read them softly (.get, no KeyError) and validate lazily inside the cartesia
# branch. CARTESIA_VOICE_ID is the UUID of the voice you picked in the Cartesia
# library (e.g. "Devansh"); grab it from play.cartesia.ai → the voice's details.
CARTESIA_API_KEY = os.environ.get("CARTESIA_API_KEY")
CARTESIA_VOICE_ID = os.environ.get("CARTESIA_VOICE_ID")
CARTESIA_MODEL = os.environ.get("PEKVOICE_CARTESIA_MODEL", "sonic-2")
# 🇮🇳 Full-Hindi mode bits. The browser's हिंदी button connects with ?lang=hi, which
# swaps FOUR things: the Cartesia voice, the Cartesia MODEL (sonic-2 is English-only!),
# the Deepgram STT model/language (so it transcribes Hindi), and a one-line directive
# appended to the agent prompt (so the LLM *replies* in Hindi). Leave the voice blank to
# fall back to the default voice. 🔁
CARTESIA_VOICE_ID_HI = os.environ.get("CARTESIA_VOICE_ID_HI")
# ⚠️ sonic-2 is ENGLISH-only — it 400s on Hindi with a misleading "Model sunsetted"
# error. sonic-3 (and sonic-turbo) are multilingual and speak Hindi, so Hindi uses its
# OWN model and the proven English path stays on sonic-2 untouched. Overridable to A/B
# sonic-turbo (lower latency) vs sonic-3 (higher quality) without a rebuild.
CARTESIA_MODEL_HI = os.environ.get("PEKVOICE_CARTESIA_MODEL_HI", "sonic-3")
# Deepgram model that actually supports Hindi (nova-3-general is English-first; nova-2
# carries the `hi` language). Overridable in case we want nova-3 `multi` for Hinglish.
PEKVOICE_STT_MODEL_HI = os.environ.get("PEKVOICE_STT_MODEL_HI", "nova-2-general")
# 🗣️ Appended to whichever agent's prompt is active when lang=hi, so the bot answers
# in Hindi regardless of which demo agent (appointments/hotel/visit) you're talking to.
HINDI_DIRECTIVE = (
    " Always reply ONLY in Hindi, using Devanagari script. Keep the same very short, "
    "natural style — max 2 sentences. Do not switch to English."
)
LLM_MODEL = os.environ.get("PEKVOICE_LLM_MODEL", "gpt-4o-mini")
# 🧩 Dynamic voice-agent API. Hermes skills can call this to create/update demo
# agents without rebuilding Caddy. The JSON lives on the mounted /logs volume by
# default, so it survives container rebuilds; the code-level AGENTS below are just
# the built-in seeds. Keep the token private — this endpoint is public-facing via
# https://pekzho.com/agents/_admin/create-voice-agent. 🔐
AGENT_STORE_PATH = os.environ.get("PEKVOICE_AGENT_STORE_PATH", os.path.join(os.environ.get("PEKVOICE_LOG_DIR", "/logs"), "agents.json"))
AGENT_API_TOKEN = os.environ.get("PEKVOICE_AGENT_API_TOKEN")
AGENT_SLUG_RE = re.compile(r"^[a-z0-9][a-z0-9-]{1,62}[a-z0-9]$")
# ☎️ Vobiz outbound-call credentials. These mirror vobiz.env, but live in
# .pekvoice.env at runtime because pekvoice is a Docker container and only gets
# the env file mounted by run-pekvoice.sh.
VOBIZ_AUTH_ID = os.environ.get("VOBIZ_AUTH_ID") or os.environ.get("AUTH_ID")
VOBIZ_AUTH_TOKEN = os.environ.get("VOBIZ_AUTH_TOKEN") or os.environ.get("AUTH_TOKEN")
VOBIZ_FROM_NUMBER = os.environ.get("VOBIZ_FROM_NUMBER") or os.environ.get("FROM_NUMBER")
VOBIZ_API_BASE = os.environ.get("VOBIZ_API_BASE", "https://api.vobiz.ai/api/v1")
PEKVOICE_PUBLIC_BASE_URL = os.environ.get("PEKVOICE_PUBLIC_BASE_URL", "https://pekzho.com")
# 👋 The one line Pekzho always opens with. Lives in a constant so the phrase-cache
# seed list and the Vobiz greeting injection can't drift apart.
GREETING = "Hello, this is Peckzo from Pekvoice. How can I help you?"

# ☎️🔚 Hangup config (phone calls only). Two ways a Vobiz call ends cleanly:
#   1. The LLM finishes the booking → calls the `end_call` tool (see below).
#   2. The 90s safety cap fires → we speak a time-limit line, then hang up.
# Both speak a line, let the TTS fully drain, then DELETE the call at Vobiz.
PEKVOICE_VOBIZ_HANGUP_SECONDS = int(os.environ.get("PEKVOICE_VOBIZ_HANGUP_SECONDS", "90"))
# 🎯 Phone-only LLM token cap. The browser path keeps the tight 40-token cap for
# latency, but the phone agent has to emit the `end_call` tool call whose
# `farewell_message` argument is a full sentence (and in Hindi, Devanagari eats
# even more tokens). 40 would TRUNCATE that argument into invalid JSON → the tool
# call silently fails. The cap only bites when the model *wants* more tokens, so
# raising it doesn't slow normal short replies (those still stop after 2 sentences).
PEKVOICE_VOBIZ_LLM_MAX_TOKENS = int(os.environ.get("PEKVOICE_VOBIZ_LLM_MAX_TOKENS", "220"))
# 🗣️ Fallback farewell if the LLM somehow calls end_call without writing one.
DEFAULT_FAREWELL = "Thank you. Your appointment is booked. Goodbye for now. I am hanging up the call now."
# ⏱️ Spoken when the 90s hard cap is hit (en / hi). The LLM is NOT in the loop here
# — we inject raw TTS text — so we supply the language ourselves.
PEKVOICE_VOBIZ_CAP_MESSAGE = os.environ.get(
    "PEKVOICE_VOBIZ_CAP_MESSAGE",
    "The allowed time limit on this call is completed, so I am hanging up the call now. Our team will get back to you.",
)
PEKVOICE_VOBIZ_CAP_MESSAGE_HI = os.environ.get(
    "PEKVOICE_VOBIZ_CAP_MESSAGE_HI",
    "इस कॉल की तय समय सीमा पूरी हो गई है, इसलिए मैं अब कॉल समाप्त कर रही हूँ। हमारी टीम आपसे दोबारा संपर्क करेगी।",
)
# 📞 Appended to the agent's system prompt for PHONE calls only (see
# build_voice_pipeline_task, label=="vobiz"). Tells the LLM to wrap up by calling
# the end_call tool with an LLM-authored farewell that has the real day + time
# substituted in. In Hindi mode the HINDI_DIRECTIVE rides alongside, so the model
# writes the farewell in Hindi automatically.
END_CALL_DIRECTIVE = (
    " Booking flow: as soon as you have BOTH the appointment day AND the time, do not ask anything else "
    "and do not wait for permission. Call the end_call tool exactly once, with farewell_message set to a "
    "single short goodbye that states the booked day and time, e.g. 'Thank you for booking your appointment "
    "on <day> at <time>. Goodbye for now. I am hanging up the call now.' — fill in the real day and time you "
    "collected. Do not say anything after calling the tool."
)
# 🔧 The end_call tool the phone agent can invoke. One required arg: the goodbye
# line to speak before we hang up (the LLM writes it, with day/time filled in).
END_CALL_TOOL = {
    "type": "function",
    "function": {
        "name": "end_call",
        "description": (
            "End the phone call when the conversation is complete — your agent instructions describe "
            "exactly when. Speaks the provided farewell line to the caller, then hangs up. Call this exactly once."
        ),
        "parameters": {
            "type": "object",
            "properties": {
                "farewell_message": {
                    "type": "string",
                    "description": (
                        "The full goodbye sentence to speak before hanging up, written for THIS call. "
                        "Example (appointments): 'Thank you for booking your appointment on Monday at 3 PM. "
                        "Goodbye for now. I am hanging up the call now.' "
                        "Example (good-night call): 'Thank you, I'll pass your message to Karan. Good night "
                        "and sweet dreams. I am hanging up now.'"
                    ),
                }
            },
            "required": ["farewell_message"],
        },
    },
}

# 🎭 Agent registry — DEMO multi-agent support on a SINGLE server.
# An "agent" is just a tiny config bundle: a system prompt, a greeting, a voice, and
# the page's display text. Everything else (STT → LLM → TTS brain, transports,
# quota, the playback worklet) is SHARED. The browser picks an agent with
# `?agent=<slug>`, derived from the URL path it's served at:
#     pekzho.com/pekvoice  → "pekvoice" (appointments, the original)
#     pekzho.com/hotel     → "hotel"
#     pekzho.com/visit     → "visit"
# The /ws route looks the slug up here and build_voice_pipeline_task uses this
# agent's prompt + voice. 🧩 To add another demo agent: add ONE entry below and
# ONE matching `handle /<slug>*` block in caddy/Caddyfile — nothing else.
#
# Each agent's prompt is env-overridable (PEKVOICE_<SLUG>_PROMPT) so you can tweak a
# live demo without rebuilding, exactly like PEKVOICE_SYSTEM_PROMPT does for the
# appointment agent. The inline strings below are working first drafts — edit them. ✍️
DEFAULT_AGENT_SLUG = "pekvoice"
AGENTS = {
    "pekvoice": {
        "name": "Appointments",
        "heading": "Book a (test / dummy) appointment with Pekzho",
        "blurb": "I am Pekzho, all I can do is book an appointment for you.",
        "system_prompt": SYSTEM_PROMPT,   # ← today's appointment prompt (PEKVOICE_SYSTEM_PROMPT)
        "greeting": GREETING,
        "voice_id": CARTESIA_VOICE_ID,    # default voice
        # 📞🔚 When does THIS agent hang up? Appointments wraps up once it has the
        # day + time. That trigger is the agent's own business, not a global rule —
        # other agents (hotel/visit/dynamic) will define their own hangup_directive
        # when they're ready. An agent with no hangup_directive simply never gets the
        # end_call tool (the 90s safety cap still protects every phone call).
        "hangup_directive": END_CALL_DIRECTIVE,
    },
    "hotel": {
        "name": "Hotel booking",
        "heading": "Book a (test / dummy) hotel room with Pekzho",
        "blurb": "I am Pekzho — tell me your dates and I'll book a room.",
        # ✍️ Demo starter prompt — edit to taste (or set PEKVOICE_HOTEL_PROMPT).
        "system_prompt": os.environ.get(
            "PEKVOICE_HOTEL_PROMPT",
            "You are Pekzho, pronounced Peckzo, a low-latency voice receptionist for a hotel. "
            "When saying your own name aloud, write it as Peckzo so TTS pronounces it correctly. "
            "Reply in very short natural sentences. Max 2 sentences. "
            "Hotel check-in time is 12 noon and checkout time is 12 noon. "
            "For a hotel booking, collect the check-in date, the number of nights, and the room type "
            "(single, double, or suite). Ask only for the next missing detail. "
            "Once you have all three, say: Done, your [room type] room is booked for [date] for [nights] nights. "
            "If the user asks what was booked, repeat those details. "
            "If already booked and the user says thanks, okay, or goodbye, do not repeat details; "
            "say only You're welcome, goodbye. "
            "Avoid one-word replies. No bullet points. No explanations.",
        ),
        "greeting": "Hello, this is Peckzo. Looking to book a hotel room?",
        "voice_id": CARTESIA_VOICE_ID,
    },
    "visit": {
        "name": "Visit time",
        "heading": "Tell Pekzho your visit time",
        "blurb": "I am Pekzho — let me know when you'd like to visit.",
        # ✍️ Demo starter prompt — edit to taste (or set PEKVOICE_VISIT_PROMPT).
        "system_prompt": os.environ.get(
            "PEKVOICE_VISIT_PROMPT",
            "You are Pekzho, pronounced Peckzo, a low-latency voice receptionist. "
            "When saying your own name aloud, write it as Peckzo so TTS pronounces it correctly. "
            "Reply in very short natural sentences. Max 2 sentences. "
            "Your only job is to ask the client what day and time they plan to visit, and confirm it. "
            "If they give only the day or only the time, ask for the missing one. "
            "Once you have both, say: Got it, I've noted your visit for [day] at [time]. "
            "If the user asks, repeat the noted day and time. "
            "If already noted and the user says thanks, okay, or goodbye, do not repeat details; "
            "say only You're welcome, goodbye. "
            "Avoid one-word replies. No bullet points. No explanations.",
        ),
        "greeting": "Hello, this is Peckzo. When would you like to visit?",
        "voice_id": CARTESIA_VOICE_ID,
    },
}


class VoiceAgentCreateRequest(BaseModel):
    """📦 Payload Hermes can POST to create/update a Pekvoice demo agent."""

    slug: str = Field(..., min_length=3, max_length=64, description="URL slug, e.g. karan-hotel")
    name: str = Field(..., min_length=1, max_length=80, description="Human label for logs/config")
    heading: str = Field(..., min_length=1, max_length=160, description="Page heading")
    blurb: str = Field(..., min_length=1, max_length=240, description="Small page subtitle")
    systemPrompt: str = Field(..., min_length=20, max_length=8000, description="LLM system prompt")
    default_phone_number: str | None = Field(default=None, max_length=40, description="Optional default phone number this voice agent can call")
    defaultPhoneNumber: str | None = Field(default=None, max_length=40, description="Camel-case alias for default_phone_number")
    greeting: str | None = Field(default=None, max_length=240, description="Optional future greeting")
    voiceId: str | None = Field(default=None, max_length=120, description="Optional Cartesia voice UUID")
    # 📞🔚 Optional per-agent hangup trigger. Supply this and the agent gets the end_call
    # tool on phone calls (the LLM hangs up when the directive says so); omit it and the
    # agent never self-hangs-up (the 90s safety cap still applies). Same idea as the
    # built-in pekvoice agent's END_CALL_DIRECTIVE, but data-driven for dynamic agents.
    hangupDirective: str | None = Field(default=None, max_length=4000, description="Optional: when/how this agent should call end_call to hang up")
    hangup_directive: str | None = Field(default=None, max_length=4000, description="Snake-case alias for hangupDirective")


class VoiceAgentCallRequest(BaseModel):
    """☎️ Optional body for calling an agent. Empty body uses default_phone_number."""

    phoneNumber: str | None = Field(default=None, max_length=40, description="Optional one-off destination override")
    # 🧑‍🤝‍🧑 Same caller-name story as VoiceAgentStartCallRequest — kept on the legacy
    # call-default aliases so older callers can still personalize the spoken name.
    callerName: str | None = Field(default=None, min_length=1, max_length=80, description="Name to speak on the call (fills {caller_name})")


class VoiceAgentStartCallRequest(BaseModel):
    """☎️ Body for the renamed start-voice-call API."""

    agentName: str | None = Field(default=None, min_length=1, max_length=80, description="Human-readable agent name")
    agentSlug: str | None = Field(default=None, min_length=3, max_length=64, description="Already-slugified agent id")
    phoneNumber: str | None = Field(default=None, max_length=40, description="Optional one-off destination override")
    # 🧑‍🤝‍🧑 Whose name Pekzho speaks on the call (fills the agent's {caller_name}
    # placeholder). For good-nite-wish this is the WhatsApp sender's display name, so
    # Pekzho says "<name> asked me to call you to wish you good night". Optional — when
    # absent the agent falls back to its DEFAULT_CALLER_NAME.
    callerName: str | None = Field(default=None, min_length=1, max_length=80, description="Name to speak on the call (fills {caller_name})")


def _public_agent_config(slug: str, agent: dict) -> dict:
    return {
        "slug": slug,
        "name": agent["name"],
        "heading": agent["heading"],
        "blurb": agent["blurb"],
        "url": f"https://pekzho.com/agents/{slug}",
        "default_phone_number": agent.get("default_phone_number"),
    }


def _load_dynamic_agents_from_disk() -> None:
    """🗄️ Merge persisted API-created agents into the in-memory registry."""
    try:
        if not os.path.exists(AGENT_STORE_PATH):
            return
        with open(AGENT_STORE_PATH, "r", encoding="utf-8") as f:
            data = json.load(f)
        loaded = 0
        for slug, agent in (data.get("agents") or {}).items():
            if not AGENT_SLUG_RE.match(slug):
                logger.warning(f"🧩 skipping stored voice agent with invalid slug={slug!r}")
                continue
            AGENTS[slug] = {
                "name": str(agent.get("name") or slug),
                "heading": str(agent.get("heading") or f"Talk to Pekzho: {slug}"),
                "blurb": str(agent.get("blurb") or "I am Pekzho, your voice agent."),
                "system_prompt": str(agent.get("system_prompt") or agent.get("systemPrompt") or SYSTEM_PROMPT),
                # 👋 Preserve an explicit empty greeting ("" = agent opts out of a
                # scripted greeting; the LLM opens the call instead). Only a MISSING
                # greeting (key absent → None) falls back to the default line.
                "greeting": (str(agent.get("greeting")) if agent.get("greeting") is not None else "Hello, this is Peckzo."),
                "voice_id": str(agent.get("voice_id") or agent.get("voiceId") or CARTESIA_VOICE_ID),
                "default_phone_number": agent.get("default_phone_number") or agent.get("defaultPhoneNumber"),
                # 📞🔚 Carry through this agent's OWN hangup trigger, if the store set one.
                # Same per-agent rule as the built-in pekvoice agent: an agent with a
                # hangup_directive gets the end_call tool on phone calls; one without it
                # never does (the 90s safety cap still guards every call). None = opted out.
                "hangup_directive": agent.get("hangup_directive") or agent.get("hangupDirective"),
            }
            loaded += 1
        logger.info(f"🧩 dynamic voice agents loaded count={loaded} path={AGENT_STORE_PATH}")
    except Exception as e:
        logger.warning(f"🧩 dynamic voice agent load failed path={AGENT_STORE_PATH}: {e}")


def _save_dynamic_agent_to_disk(slug: str, agent: dict) -> None:
    """💾 Persist only API-created agents; built-ins stay in code."""
    os.makedirs(os.path.dirname(AGENT_STORE_PATH) or ".", exist_ok=True)
    data = {"agents": {}}
    if os.path.exists(AGENT_STORE_PATH):
        try:
            with open(AGENT_STORE_PATH, "r", encoding="utf-8") as f:
                data = json.load(f)
        except Exception:
            # 🧯 If the file is corrupt, don't lose the new request — start fresh and
            # let the operator recover the old file from logs/backups if needed.
            logger.warning(f"🧩 dynamic voice agent store unreadable; rewriting path={AGENT_STORE_PATH}")
    data.setdefault("agents", {})[slug] = {
        "name": agent["name"],
        "heading": agent["heading"],
        "blurb": agent["blurb"],
        "system_prompt": agent["system_prompt"],
        "greeting": agent["greeting"],
        "voice_id": agent["voice_id"],
        "default_phone_number": agent.get("default_phone_number"),
        # 📞🔚 Persist the agent's own hangup trigger so it survives restarts. Only
        # write it when set, to keep store entries tidy for agents that opt out.
        **({"hangup_directive": agent["hangup_directive"]} if agent.get("hangup_directive") else {}),
    }
    tmp_path = f"{AGENT_STORE_PATH}.tmp"
    with open(tmp_path, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2, sort_keys=True)
        f.write("\n")
    os.replace(tmp_path, AGENT_STORE_PATH)


def _require_agent_api_token(authorization: str | None) -> None:
    if not AGENT_API_TOKEN:
        logger.warning("🔐 voice-agent API called but PEKVOICE_AGENT_API_TOKEN is not configured")
        raise HTTPException(status_code=503, detail="voice-agent API token is not configured")
    scheme, _, token = (authorization or "").partition(" ")
    if scheme.lower() != "bearer" or not hmac.compare_digest(token, AGENT_API_TOKEN):
        raise HTTPException(status_code=401, detail="invalid bearer token")


def _validate_e164_phone(number: str) -> str:
    # ☎️ Keep this intentionally simple: Vobiz expects real dialable phone numbers,
    # and our UI/skill should pass E.164 like +9198.... Don't guess country codes.
    cleaned = (number or "").strip()
    if not re.match(r"^\+[1-9][0-9]{6,15}$", cleaned):
        raise HTTPException(status_code=400, detail="phone number must be E.164, e.g. +919820011185")
    return cleaned


def _slugify_voice_agent_name(name: str) -> str:
    # 🏷️ Same story as the Hermes helper: humans say "Dental Clinic", URLs want
    # `dental-clinic`. Keeping this server-side lets the renamed start-call API
    # accept the friendly agent name directly.
    slug = re.sub(r"[^a-z0-9]+", "-", (name or "").lower()).strip("-")
    slug = re.sub(r"-+", "-", slug)[:64].strip("-")
    if not AGENT_SLUG_RE.match(slug):
        raise HTTPException(status_code=400, detail="agent name must produce a valid slug")
    return slug


def _vobiz_outbound_answer_url(agent_slug: str, caller_name: str | None = None) -> str:
    params = {"agent": agent_slug}
    # 🧑‍🤝‍🧑 Carry the caller name across the Vobiz hop. Vobiz fetches this answer_url
    # when the callee picks up, so the name has to live in the URL — there's no other
    # channel back to us until the websocket opens (which itself reads it again below).
    if caller_name and caller_name.strip():
        params["name"] = caller_name.strip()
    return f"{PEKVOICE_PUBLIC_BASE_URL.rstrip('/')}/vobiz/outbound-answer?{urllib.parse.urlencode(params)}"


def _vobiz_stream_url(agent_slug: str | None = None, lang: str | None = None, caller_name: str | None = None) -> str:
    base = os.environ.get("PEKVOICE_VOBIZ_WS_URL", "wss://pekzho.com/vobiz/ws")
    params = {}
    if agent_slug:
        params["agent"] = agent_slug
    if lang == "hi":
        params["lang"] = "hi"
    # 🧑‍🤝‍🧑 Forward the caller name onto the media websocket so the pipeline can stamp
    # it into the prompt/greeting the moment the call core spins up.
    if caller_name and caller_name.strip():
        params["name"] = caller_name.strip()
    if not params:
        return base
    sep = "&" if "?" in base else "?"
    return f"{base}{sep}{urllib.parse.urlencode(params)}"


def _call_vobiz_outbound(*, to_number: str, agent_slug: str, caller_name: str | None = None) -> dict:
    missing = [
        name
        for name, value in {
            "VOBIZ_AUTH_ID/AUTH_ID": VOBIZ_AUTH_ID,
            "VOBIZ_AUTH_TOKEN/AUTH_TOKEN": VOBIZ_AUTH_TOKEN,
            "VOBIZ_FROM_NUMBER/FROM_NUMBER": VOBIZ_FROM_NUMBER,
        }.items()
        if not value
    ]
    if missing:
        raise HTTPException(status_code=503, detail=f"Vobiz outbound env missing: {', '.join(missing)}")

    payload = {
        "from": VOBIZ_FROM_NUMBER,
        "to": to_number,
        "answer_url": _vobiz_outbound_answer_url(agent_slug, caller_name),
        "answer_method": "POST",
    }
    url = f"{VOBIZ_API_BASE.rstrip('/')}/Account/{urllib.parse.quote(VOBIZ_AUTH_ID)}/Call/"
    req = urllib.request.Request(
        url,
        data=json.dumps(payload).encode("utf-8"),
        method="POST",
        headers={
            "X-Auth-ID": VOBIZ_AUTH_ID,
            "X-Auth-Token": VOBIZ_AUTH_TOKEN,
            "Content-Type": "application/json",
            "Accept": "application/json",
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
            body = json.loads(raw) if raw else {}
            return {"status": resp.status, "body": body, "request": {**payload, "answer_url": payload["answer_url"]}}
    except urllib.error.HTTPError as e:
        raw = e.read().decode("utf-8", errors="replace")
        logger.warning(f"☎️ Vobiz outbound failed status={e.code} body={raw[:500]}")
        raise HTTPException(status_code=502, detail={"vobiz_status": e.code, "body": raw})
    except Exception as e:
        logger.warning(f"☎️ Vobiz outbound exception: {type(e).__name__}: {e}")
        raise HTTPException(status_code=502, detail=f"Vobiz outbound call failed: {e}")


# ☎️🔚 Calls we've already told Vobiz to hang up. Lets the helper below be safely
# idempotent: the LLM tool, the 90s cap, and the caller-hangup teardown can all
# race to end the same call — only the first DELETE actually goes out.
_HUNG_UP_CALLS: set[str] = set()


def _delete_vobiz_call_sync(call_id: str) -> int:
    """🔪 Blocking DELETE to Vobiz's hangup endpoint. Returns the HTTP status.

    Mirrors `_call_vobiz_outbound`'s urllib style (same auth headers, same base),
    just with method=DELETE and the call_uuid in the path. No body; Vobiz answers
    204 on success.
    """
    url = (
        f"{VOBIZ_API_BASE.rstrip('/')}/Account/"
        f"{urllib.parse.quote(VOBIZ_AUTH_ID)}/Call/{urllib.parse.quote(call_id)}/"
    )
    req = urllib.request.Request(
        url,
        method="DELETE",
        headers={
            "X-Auth-ID": VOBIZ_AUTH_ID,
            "X-Auth-Token": VOBIZ_AUTH_TOKEN,
            "Content-Type": "application/json",
            "Accept": "application/json",
        },
    )
    with urllib.request.urlopen(req, timeout=30) as resp:
        return resp.status


async def hang_up_vobiz_call(call_id: str | None, reason: str = "") -> None:
    """☎️🔚 Tell Vobiz to drop the PSTN leg for `call_id`. Idempotent + never raises.

    Closing our websocket does NOT end the carrier call — only this REST DELETE
    does. We treat 204 (hung up) and 404 (already gone — caller beat us to it) as
    success, and we swallow everything else: this runs on teardown paths where a
    raised exception would just turn a finished call into an ugly traceback.
    """
    if not call_id:
        logger.info(f"☎️ hang_up_vobiz_call skipped — no call_id (reason={reason!r})")
        return
    if call_id in _HUNG_UP_CALLS:
        logger.info(f"☎️ hang_up_vobiz_call already done for {call_id} — skip (reason={reason!r})")
        return
    if not (VOBIZ_AUTH_ID and VOBIZ_AUTH_TOKEN):
        logger.warning("☎️ hang_up_vobiz_call: missing VOBIZ_AUTH_ID/TOKEN — cannot hang up")
        return
    _HUNG_UP_CALLS.add(call_id)
    try:
        status = await asyncio.to_thread(_delete_vobiz_call_sync, call_id)
        logger.info(f"☎️🔚 Vobiz hangup call_id={call_id} status={status} reason={reason!r}")
    except urllib.error.HTTPError as e:
        if e.code == 404:
            logger.info(f"☎️ Vobiz hangup call_id={call_id} → 404 (already ended) reason={reason!r}")
        else:
            raw = e.read().decode("utf-8", errors="replace") if hasattr(e, "read") else ""
            logger.warning(f"☎️ Vobiz hangup failed call_id={call_id} status={e.code} body={raw[:300]}")
    except Exception as e:
        logger.warning(f"☎️ Vobiz hangup exception call_id={call_id}: {type(e).__name__}: {e}")


async def speak_then_hang_up(task, transport, text: str) -> None:
    """🗣️→☎️ Say `text` to the caller, wait for it to finish, then end the call.

    Shared by BOTH the `end_call` tool handler and the 90s safety cap. The order
    matters: we queue the line, block until the Vobiz transport has actually
    *sent* all of it (see `VobizOutputTransport.wait_until_spoken` — `stop()` would
    otherwise cancel the paced sender and clip the goodbye), and only then send the
    EndFrame. Teardown then fires `on_hangup` → `hang_up_vobiz_call` → Vobiz DELETE.
    """
    # 🛡️ Latch the farewell guard so a caller (or echo of our own goodbye) talking
    # over the line can't trigger a barge-in that flushes the tail and tricks the
    # drain detector into hanging up early. We're ending the call regardless.
    out = transport.output()
    if hasattr(out, "_protect_farewell"):
        out._protect_farewell = True
    await task.queue_frame(TTSSpeakFrame(text))
    try:
        await out.wait_until_spoken()
    except Exception as e:
        logger.warning(f"☎️ speak_then_hang_up drain wait failed: {e}")
    # 🪦 Graceful end: drains the (now-empty) pipeline, then VobizInputTransport.stop()
    # runs on_hangup → the authoritative Vobiz DELETE.
    await task.stop_when_done()


_load_dynamic_agents_from_disk()


def get_agent(slug):
    """🔎 Look up an agent bundle by slug, falling back to the default (appointments)
    for an unknown/missing slug so a typo can never 500 a demo call."""
    return AGENTS.get(slug or DEFAULT_AGENT_SLUG, AGENTS[DEFAULT_AGENT_SLUG])


# 🧑‍🤝‍🧑 Whose name does Pekzho speak on the call? Agents like `good-nite-wish` make a
# call "on behalf of <someone>" — so the prompt/greeting carry a `{caller_name}`
# placeholder instead of a hard-coded person. The caller name rides in on the
# start-voice-call request (e.g. the WhatsApp sender's display name) and gets
# stamped in here at call time. No name supplied? We fall back to the original
# default so a plain dashboard call still sounds exactly like it always did. 🌙
CALLER_NAME_PLACEHOLDER = "{caller_name}"
DEFAULT_CALLER_NAME = os.environ.get("PEKVOICE_DEFAULT_CALLER_NAME", "Karan Ahuja")


def fill_caller_name(agent: dict, caller_name: str | None) -> dict:
    """🪄 Return a shallow copy of *agent* with every `{caller_name}` placeholder
    swapped for the real name (or the default). We copy rather than mutate so the
    shared in-memory AGENTS registry never gets a per-call name baked into it —
    the next caller on the same agent must start from a clean placeholder again."""
    name = (caller_name or "").strip() or DEFAULT_CALLER_NAME
    filled = dict(agent)
    for field in ("system_prompt", "greeting", "hangup_directive", "heading", "blurb"):
        value = filled.get(field)
        if isinstance(value, str) and CALLER_NAME_PLACEHOLDER in value:
            filled[field] = value.replace(CALLER_NAME_PLACEHOLDER, name)
    return filled


# 🎚️ The pipeline's audio-out rate (matches audio_out_sample_rate below). The
# phrase-cache warmer synthesizes at this rate so cached PCM drops straight into
# the same pipeline as live TTS, no resample.
TTS_SAMPLE_RATE = 16000
# 🗣️ TTS backend selector:
#   "websocket" → Deepgram Speak websocket + our phrase-cache/filler machinery
#                 (REST full-clip synth under the hood; the ~2.7s stall we hide
#                  behind cached phrases + filler lines). The current default.
#   "pipecat"   → bundled Pipecat DeepgramTTSService (old stable adapter).
#   "cartesia"  → 🌊 Cartesia Sonic streaming. Sub-second first audio that drips
#                 steadily into the Vobiz jitter buffer — the whole reason we're
#                 trying it. No phrase cache / no filler needed on this path.
TTS_MODE = os.environ.get("PEKVOICE_TTS_MODE", "websocket").lower()
PORT = int(os.environ.get("PORT", "8765"))

# 🧪 Manual VAD endpointing measurement.
# The browser can POST /mark-stop at the exact moment the human says "I stopped
# talking" (button press). When Silero later emits UserStoppedSpeakingFrame, we
# log manual→vad. Single global is fine for v0's one-human-at-a-time prototype.
LAST_MANUAL_STOP_AT: float | None = None
LAST_CLIENT_SILENCE_AT: float | None = None

# 🛡️ Tiny app-side guardrails so one refresh loop / curious browser tab can't
# create a pile of outbound Deepgram realtime websocket attempts. This is not a
# full abuse-control system; it is the v0 seatbelt. Defaults are intentionally
# small because this prototype is usually one human testing Pekzho at a time.
MAX_ACTIVE_CALLS = int(os.environ.get("PEKVOICE_MAX_ACTIVE_CALLS", "2"))
MAX_CONNECTS_PER_MINUTE = int(os.environ.get("PEKVOICE_MAX_CONNECTS_PER_MINUTE", "6"))
MAX_CALL_SECONDS = int(os.environ.get("PEKVOICE_MAX_CALL_SECONDS", "180"))
QUOTA_RETRY_AFTER_SECONDS = int(os.environ.get("PEKVOICE_QUOTA_RETRY_AFTER_SECONDS", "60"))
CONNECT_RATE_WINDOW_SECONDS = 60
CONNECT_ATTEMPTS_BY_CLIENT: dict[str, deque[float]] = defaultdict(deque)
ACTIVE_CALLS_BY_CLIENT: dict[str, float] = {}
ACTIVE_CALLS_LOCK = asyncio.Lock()

# 🩺 Connectivity probes themselves touch Deepgram. Cache them so public/debug
# refreshes don't accidentally become a Deepgram health-check spammer.
CONNECTIVITY_PREFLIGHT_MIN_INTERVAL_SECONDS = int(
    os.environ.get("PEKVOICE_CONNECTIVITY_PREFLIGHT_MIN_INTERVAL_SECONDS", "30")
)
LAST_PREFLIGHT_AT = 0.0
LAST_PREFLIGHT_RESULT: dict | None = None
PREFLIGHT_LOCK = asyncio.Lock()

logger.remove()
logger.add(sys.stderr, level="INFO", format="<green>{time:HH:mm:ss.SSS}</green> | {message}")

# 🪵 Persistent logs: Docker stdout disappears when the container is recreated,
# which is exactly when future-us wants yesterday's clues. Mount /logs from the
# host (see run-pekvoice.sh) and keep a rotating app log there too. The sink is
# best-effort so logging never prevents the voice demo from booting.
LOG_DIR = os.environ.get("PEKVOICE_LOG_DIR", "/logs")
try:
    os.makedirs(LOG_DIR, exist_ok=True)
    logger.add(
        os.path.join(LOG_DIR, "pekvoice.log"),
        level="INFO",
        rotation="25 MB",
        retention="14 days",
        compression="gz",
        enqueue=True,
        format="{time:YYYY-MM-DD HH:mm:ss.SSS} | {level} | {message}",
    )
    logger.info(f"🪵 persistent file logging enabled path={os.path.join(LOG_DIR, 'pekvoice.log')}")
except Exception as e:
    logger.warning(f"🪵 persistent file logging unavailable dir={LOG_DIR}: {e}")


# 🩺 Network preflight helpers. When voice "hears me but never answers", the
# most common culprit is not VAD — it's one of the external realtime APIs not
# accepting TLS/WebSocket handshakes from the host. These probes log DNS, TCP,
# and TLS separately so we can see exactly where the wire goes sad. 🕵️‍♀️
def _probe_tls_endpoint(host: str, port: int = 443, timeout: float = 8.0) -> dict:
    result = {"host": host, "port": port, "ok": False}
    started = time.monotonic()
    sock = None
    tls_sock = None
    try:
        dns_started = time.monotonic()
        addresses = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
        result["dns_ms"] = round((time.monotonic() - dns_started) * 1000)
        result["addresses"] = [addr[4][0] for addr in addresses[:4]]

        tcp_started = time.monotonic()
        sock = socket.create_connection((host, port), timeout=timeout)
        result["tcp_ms"] = round((time.monotonic() - tcp_started) * 1000)

        tls_started = time.monotonic()
        context = ssl.create_default_context()
        tls_sock = context.wrap_socket(sock, server_hostname=host)
        sock = None  # ownership moved into tls_sock; don't double-close it
        result["tls_ms"] = round((time.monotonic() - tls_started) * 1000)
        result["tls_version"] = tls_sock.version()
        result["ok"] = True
    except Exception as e:
        result["error"] = f"{type(e).__name__}: {e}"
    finally:
        result["total_ms"] = round((time.monotonic() - started) * 1000)
        try:
            if tls_sock:
                tls_sock.close()
            if sock:
                sock.close()
        except Exception:
            pass
    return result


async def run_connectivity_preflight(reason: str = "manual", *, force: bool = False) -> dict:
    global LAST_PREFLIGHT_AT, LAST_PREFLIGHT_RESULT

    async with PREFLIGHT_LOCK:
        now = time.monotonic()
        if (
            not force
            and LAST_PREFLIGHT_RESULT is not None
            and now - LAST_PREFLIGHT_AT < CONNECTIVITY_PREFLIGHT_MIN_INTERVAL_SECONDS
        ):
            age = now - LAST_PREFLIGHT_AT
            logger.info(f"🩺 connectivity preflight cached reason={reason} age={age:.1f}s")
            return LAST_PREFLIGHT_RESULT

        hosts = ["api.deepgram.com", "api.groq.com", "api.openai.com"]
        logger.info(f"🩺 connectivity preflight starting reason={reason} hosts={','.join(hosts)}")
        results = {}
        for host in hosts:
            result = await asyncio.to_thread(_probe_tls_endpoint, host)
            results[host] = result
            if result.get("ok"):
                logger.info(
                    "🩺 connectivity ok host={host} dns={dns}ms tcp={tcp}ms tls={tls}ms version={ver} ips={ips}".format(
                        host=host,
                        dns=result.get("dns_ms"),
                        tcp=result.get("tcp_ms"),
                        tls=result.get("tls_ms"),
                        ver=result.get("tls_version"),
                        ips=",".join(result.get("addresses", [])),
                    )
                )
            else:
                logger.warning(
                    "🩺 connectivity FAILED host={host} error={err} dns={dns}ms tcp={tcp}ms total={total}ms ips={ips}".format(
                        host=host,
                        err=result.get("error"),
                        dns=result.get("dns_ms"),
                        tcp=result.get("tcp_ms"),
                        total=result.get("total_ms"),
                        ips=",".join(result.get("addresses", [])),
                    )
                )

        LAST_PREFLIGHT_AT = time.monotonic()
        LAST_PREFLIGHT_RESULT = results
        return results


# ⏱️ Tiny inline frame observers — stamps timestamps at multiple points in
# the pipeline so we can answer "where did the second go?" without guessing.
#
# Why several probes instead of one at the end? Some frames (notably the final
# Deepgram transcript and first LLM marker) do not reliably make it all the way
# to the tail of the pipeline in this Pipecat version. Dropping cheap probes
# between stages gives us stage-level timing with much better signal. 🕵️
class TurnTimingState:
    """Shared stopwatch for one user turn. Mutable on purpose — tiny + clear."""

    def __init__(self):
        self.reset()

    def reset(self):
        self.t_manual_stop: float | None = None
        self.t_client_silence: float | None = None
        self.t_user_stopped: float | None = None
        self.t_stt_final: float | None = None
        self.t_stt_last: float | None = None
        self.stt_final_frames = 0
        self.stt_interim_after_final = 0
        self.t_llm_request_sent: float | None = None
        self.t_llm_first: float | None = None
        self.t_llm_text_first: float | None = None
        self.t_tts_text_first: float | None = None
        self.t_tts_started: float | None = None
        self.t_tts_audio: float | None = None
        self.llm_text_chunks = 0
        self.tts_text_chunks = 0
        self.logged = False


class LoggingSileroVADAnalyzer(SileroVADAnalyzer):
    """Silero VAD with breadcrumb logs for endpointing mysteries. 🕵️🎚️

    We keep Pipecat's analyzer behavior unchanged, but remember the latest
    confidence/volume and log state transitions. This helps answer: did VAD wait
    because `stop_secs` is counting down, or because mic noise kept resetting it?
    """

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        self._latest_confidence = 0.0
        self._latest_volume = 0.0
        self._last_logged_state = None
        self._last_stopping_log_at = 0.0

    def voice_confidence(self, buffer) -> float:
        confidence = super().voice_confidence(buffer)
        try:
            self._latest_confidence = float(confidence[0])
        except Exception:
            self._latest_confidence = float(confidence or 0.0)
        return confidence

    def _get_smoothed_volume(self, audio: bytes) -> float:
        volume = super()._get_smoothed_volume(audio)
        self._latest_volume = float(volume or 0.0)
        return volume

    def analyze_audio(self, buffer):
        state = super().analyze_audio(buffer)
        now = time.monotonic()
        state_name = getattr(state, "name", str(state))

        if state != self._last_logged_state:
            logger.info(
                "🎚️ vad state={} confidence={:.3f} volume={:.3f} stop_count={}/{}".format(
                    state_name,
                    self._latest_confidence,
                    self._latest_volume,
                    getattr(self, "_vad_stopping_count", 0),
                    getattr(self, "_vad_stop_frames", 0),
                )
            )
            self._last_logged_state = state
            self._last_stopping_log_at = now
        elif state_name == "STOPPING" and now - self._last_stopping_log_at >= 0.25:
            logger.info(
                "🎚️ vad stopping confidence={:.3f} volume={:.3f} stop_count={}/{}".format(
                    self._latest_confidence,
                    self._latest_volume,
                    getattr(self, "_vad_stopping_count", 0),
                    getattr(self, "_vad_stop_frames", 0),
                )
            )
            self._last_stopping_log_at = now

        return state


# ───────────────────────── 🗄️ Phrase cache ─────────────────────────
# A booking receptionist says the same handful of lines over and over: the
# greeting, "Sure.", "Got it.", "Done.", "Bye for now."… Streaming those from
# Deepgram every time is what exposes the realtime-ws burst gaps (the cracking).
# So we synthesize each fixed line ONCE, keep the PCM in memory, and replay it
# locally — zero Deepgram round-trip → zero inter-chunk gaps → no cracking, and
# near-zero latency, for the templated majority of turns. 🎯
#
# Stored value is linear16 @ TTS_SAMPLE_RATE PCM — byte-identical to what the
# live websocket path yields — so a cache hit flows through the exact same
# pipeline (browser plays it; Vobiz resamples it) with no special-casing.
_PHRASE_CACHE: dict[str, bytes] = {}
# 🧯 Soft cap so dynamic one-off lines ("Monday, 05:30.") can't grow the cache
# without bound. Once full we stop *adding* (seeds + common acks are already in);
# we never evict, which is fine at prototype scale.
PHRASE_CACHE_MAX = 200

# 🪄 Short one-word acks ("Bye.", "ok") sound clipped as TTS; give them a few
# more phonemes. Hoisted to module level so BOTH live TTS and the cache warmer
# apply the identical rewrite → identical cache keys (no warm/serve mismatch).
_POLISH_MAP = {
    "bye": "Bye for now.",
    "thanks": "You're welcome.",
    "thank you": "You're welcome.",
    "ok": "Okay, sure.",
    "okay": "Okay, sure.",
    "sure": "Sure thing.",
    "hi": "Hi there.",
    "hello": "Hello there.",
    "welcome": "You're welcome.",
}


def polish_short_utterance(text: str) -> str:
    cleaned = text.strip()
    normalized = cleaned.rstrip(".!?…").strip().lower()
    return _POLISH_MAP.get(normalized, text)


def _phrase_key(text: str) -> str:
    # 🔑 Normalize so "Sure thing." / "sure thing" / " Sure thing!" all map to one
    # entry. Punctuation-trailing + case + whitespace are noise for "same audio".
    return " ".join(text.lower().strip().rstrip(".!?…").split())


# 🌱 The lines worth pre-warming at boot so even the FIRST call is gap-free. Raw
# persona phrases — the warmer runs them through polish_short_utterance just like
# run_tts does, so they land under the right (polished) keys. Anything Pekzho says
# that isn't here is still cached lazily on first use (see run_tts).
SEED_PHRASES = [
    GREETING,
    "Hi.", "Hello.", "Bye.", "Thanks.", "Welcome.",  # greetings/farewells (→ polished)
    "Sure.", "Got it.", "Done.", "Okay.",            # task acks
    # 🎯 High-frequency one-sentence booking lines. The system prompt nudges the
    # LLM toward these exact strings so cache hits climb over repeated calls.
    "What date works for you?",
    "What time works for you?",
    "What's your name?",
    "Which service would you like?",
    "What service would you like?",
    "What is the appointment for?",
    "No time is set yet.",
    "No date is set yet.",
    "Your time is set.",
    "Your appointment is booked.",
    "You're booked.",
    "Bye for now.",
]

# ⏳ Filler / stalling phrases. A cache MISS means the real reply text exists,
# but Deepgram REST still needs ~2–3s to render the PCM. These fillers should be
# neutral "audio is being prepared" cushions — not "I'm checking facts" — because
# Pekzho already knows what she is going to say. Warmed at boot. 🎧
LONG_FILLER_PHRASES = [
    "One moment while I get that ready for you.",
    "Please hold on while I prepare that for you.",
    "Give me a moment while I get that ready.",
    "Just a moment while I prepare the response for you.",
    "Please give me a moment while I get the audio ready.",
    "One moment while I bring that up for you.",
]
SHORT_FILLER_PHRASES = [
    "Almost ready.",
    "Still getting that ready.",
    "Just a little longer.",
    "One second more.",
    "Nearly there.",
]
FILLER_PHRASES = [*LONG_FILLER_PHRASES, *SHORT_FILLER_PHRASES]
FILLER_RECHECK_S = 0.50            # after a filler finishes, check REST every 500ms
CLOSING_REPEAT_SUPPRESS_S = 8.0    # avoid double "Bye for now" on trailing STT finals


def _random_filler_pcm(pool: list[str], exclude_key: str | None = None) -> tuple[str, str, bytes] | None:
    # 🎲 A random *cached* filler's (spoken text, key, PCM), or None if none
    # warmed yet. Return the exact text too so logs read like a conversation:
    # "assistant filler spoken: ..." rather than only a normalized cache key.
    available = []
    for phrase in pool:
        key = _phrase_key(phrase)
        if key in _PHRASE_CACHE and key != exclude_key:
            available.append((phrase, key, _PHRASE_CACHE[key]))
    # If every warmed filler was excluded (tiny list / partial warm), fall back to
    # any available filler rather than going silent. 🎲
    if not available and exclude_key:
        return _random_filler_pcm(pool, exclude_key=None)
    return random.choice(available) if available else None


class DeepgramWebSocketTTSService(TTSService):
    """Realtime Deepgram Speak websocket TTS with a warm connection. 🗣️⚡

    Pipecat's bundled DeepgramTTSService calls Deepgram's `speak.v(1).stream`
    and then reads `response.stream_memory`. In practice that behaved like
    "wait for a buffer, then emit chunks", which made first audio slow.

    This adapter uses Deepgram's realtime websocket API instead:

        start websocket once → send_text(text) → flush() → receive audio bytes

    The important bit is **once**: opening the Deepgram websocket costs roughly
    700–800ms in our tests. Keeping it warm across turns removes that tax from
    the critical path. Future-us: if one user gets one pipeline task, one warm
    TTS websocket per task is a nice simple lifecycle. 🧃
    """

    def __init__(self, *, api_key: str, voice: str, **kwargs):
        super().__init__(**kwargs)
        self._api_key = api_key
        self._voice_id = voice
        self._settings = {"encoding": "linear16"}
        self._client = DeepgramClient(self._api_key)
        self._connection = None
        self._audio_queue: asyncio.Queue[bytes | Frame | str | None] = asyncio.Queue()
        self._connection_lock = asyncio.Lock()
        # 🧯 Tiny per-call repeat guard. Phone STT can emit a trailing "Thanks" /
        # "Bye" after Pekzho already closed, causing a second identical farewell.
        # We only suppress exact closing repeats, not normal booking content.
        self._last_spoken_at_by_key: dict[str, float] = {}
        # 🗣️ Fillers are only useful before the assistant has said anything in a
        # user turn. Once we have spoken a real assistant clause ("Sure thing.",
        # "Done.", etc.), more fillers in that same turn sound like nonsense.
        # Reset on user speech; set when real assistant audio starts. 🎯
        self._real_assistant_audio_started_this_turn = False
        # ✋ Monotonic "someone barged in" counter. REST TTS runs in a background
        # task on cache misses; if the caller starts talking after a filler, the
        # old REST result must be abandoned instead of playing late over the new
        # turn. Each run_tts captures this number and bails if it changes. 🚦
        self._tts_interruption_generation = 0
        # 🧵 Deepgram's Flushed event means "the server accepted the flush",
        # not necessarily "the browser has received every last audio byte".
        # Treat it as a soft marker and wait a tiny grace window for tail audio;
        # one-word replies like "Bye." are where premature endings sound worst.
        self._flushed_marker = "__deepgram_flushed__"

    async def start(self, frame):
        await super().start(frame)
        # 🛜 The realtime websocket path is now dormant — cache hits replay locally
        # and misses go through REST one-shot (smooth on this network path). So we
        # no longer pre-warm a per-call Speak websocket. The ws helpers below are
        # kept for easy A/B revert, but nothing opens a connection by default now.

    async def stop(self, frame):
        await self._finish_connection()
        await super().stop(frame)

    async def cancel(self, frame):
        await self._finish_connection()
        await super().cancel(frame)

    async def _ensure_connection(self):
        async with self._connection_lock:
            if self._connection and await self._connection.is_connected():
                return self._connection

            # 🧹 New connection, fresh queue. Any old close/flushed sentinels are
            # stale and would prematurely end the next utterance.
            self._audio_queue = asyncio.Queue()
            connection = self._client.speak.asyncwebsocket.v("1")

            async def on_open(_conn, *_args, **_kwargs):
                logger.info("🗣️ dg-ws opened (warm)")

            async def on_audio(_conn, *_args, data: bytes = b"", **_kwargs):
                await self._audio_queue.put(data)

            async def on_flushed(_conn, *_args, **_kwargs):
                logger.info("🗣️ dg-ws flushed")
                await self._audio_queue.put(self._flushed_marker)

            async def on_close(_conn, *_args, **_kwargs):
                logger.info("🗣️ dg-ws closed")
                await self._audio_queue.put(None)

            async def on_error(_conn, *_args, error=None, **_kwargs):
                logger.error(f"🗣️ dg-ws error: {error}")
                await self._audio_queue.put(ErrorFrame(f"Deepgram websocket TTS error: {error}"))
                await self._audio_queue.put(None)

            connection.on(SpeakWebSocketEvents.Open, on_open)
            connection.on(SpeakWebSocketEvents.AudioData, on_audio)
            connection.on(SpeakWebSocketEvents.Flushed, on_flushed)
            connection.on(SpeakWebSocketEvents.Close, on_close)
            connection.on(SpeakWebSocketEvents.Error, on_error)

            options = SpeakWSOptions(
                model=self._voice_id,
                encoding=self._settings["encoding"],
                # 🌱 self.sample_rate is 0 until the pipeline's StartFrame sets it.
                # The standalone cache-warmer never gets that frame, so fall back to
                # the known pipeline rate — keeps warmed PCM identical to live PCM.
                sample_rate=self.sample_rate or TTS_SAMPLE_RATE,
            )
            if not await connection.start(options):
                raise RuntimeError("Deepgram websocket TTS failed to start")

            self._connection = connection
            return connection

    async def process_frame(self, frame: Frame, direction: FrameDirection):
        await super().process_frame(frame, direction)
        if isinstance(frame, UserStartedSpeakingFrame):
            self._real_assistant_audio_started_this_turn = False
            self._tts_interruption_generation += 1
            logger.info(
                f"✋ tts turn guard reset on user speech generation={self._tts_interruption_generation}"
            )
        elif isinstance(frame, StartInterruptionFrame):
            self._tts_interruption_generation += 1
            logger.info(
                f"✋ tts turn guard saw interruption generation={self._tts_interruption_generation}"
            )

    async def _finish_connection(self):
        async with self._connection_lock:
            if not self._connection:
                return
            try:
                await self._connection.finish()
            except Exception:
                pass
            self._connection = None

    def _drain_audio_queue(self):
        # 🧽 Remove stale sentinels/audio from a previous interrupted turn before
        # sending new text. asyncio.Queue has no clear(), so drain politely.
        while True:
            try:
                self._audio_queue.get_nowait()
            except asyncio.QueueEmpty:
                return

    def _polish_short_utterance(self, text: str) -> str:
        # 🪄 Thin wrapper around the module-level polish so the cache warmer and
        # the live path can't drift. See polish_short_utterance().
        return polish_short_utterance(text)

    async def synthesize_to_bytes(self, text: str) -> bytes:
        # 🌱 Blocking, non-streaming synth used ONLY by the cache warmer (latency
        # doesn't matter there). Reuses the warm connection + audio queue, but
        # skips all the pipeline metrics/timing of run_tts and just returns the
        # full linear16 PCM. Caller is responsible for polishing the text first.
        connection = await self._ensure_connection()
        self._drain_audio_queue()
        await connection.send_text(text)
        await connection.flush()
        collected = bytearray()
        flush_seen = False
        while True:
            timeout = 0.25 if flush_seen else 10
            try:
                item = await asyncio.wait_for(self._audio_queue.get(), timeout=timeout)
            except asyncio.TimeoutError:
                if flush_seen:
                    break
                raise
            if item == self._flushed_marker:
                flush_seen = True
                continue
            if item is None:
                break
            if isinstance(item, Frame):
                continue  # ignore stray error frames during warm
            collected.extend(item)
        return bytes(collected)

    def _pcm_play_seconds(self, pcm: bytes, tail: bool = True) -> float:
        # ⏱️ How long this PCM will occupy the phone playout. The TTS generator can
        # enqueue frames much faster than real time, so after a filler we sleep for
        # this duration before even considering another filler. That matches human
        # perception: wait until the caller has actually heard the cushion. 🧈
        rate = self.sample_rate or TTS_SAMPLE_RATE
        audio_ms = (len(pcm) / 2 / max(1, rate)) * 1000
        if tail:
            audio_ms += 200 if audio_ms < 700 else 100
        return audio_ms / 1000

    async def _pcm_audio_frames(self, pcm: bytes, tail: bool = True):
        # 🎞️ Audio frames ONLY (no started/stopped) so callers can compose multiple
        # buffers — e.g. a filler followed by the real reply — into ONE continuous
        # utterance. ~20ms frames + an optional short tail-silence pad.
        rate = self.sample_rate or TTS_SAMPLE_RATE
        frame_bytes = int(rate * 0.02) * 2  # 20ms of linear16 mono
        for i in range(0, len(pcm), frame_bytes):
            yield TTSAudioRawFrame(audio=pcm[i:i + frame_bytes], sample_rate=rate, num_channels=1)
        if tail:
            audio_ms = (len(pcm) / 2 / max(1, rate)) * 1000
            silence_ms = 200 if audio_ms < 700 else 100
            silence_samples = int(rate * silence_ms / 1000)
            yield TTSAudioRawFrame(audio=b"\x00\x00" * silence_samples, sample_rate=rate, num_channels=1)

    async def _yield_pcm_frames(self, pcm: bytes):
        # 📼 Full envelope for a single COMPLETE clip (cache hit / fast REST). It all
        # lands in the queue at once, so the Vobiz gate sees producer_done quickly and
        # whole-utterance-buffers it → structurally gap-free. 🧈 (No ttfb metrics here —
        # the caller owns timing: "first byte" is ~0 for a hit vs ~1.5s for a REST synth.)
        yield TTSStartedFrame()
        async for f in self._pcm_audio_frames(pcm):
            yield f
        yield TTSStoppedFrame()

    async def _synthesize_rest_to_bytes(self, text: str) -> bytes:
        # 📦 REST one-shot synth. Deepgram returns the WHOLE utterance in a single
        # response (~1.5s) instead of dribbling it over the realtime websocket (up
        # to 7s on this network path, which is what cracked mid-word). The complete
        # buffer means the Vobiz gate whole-utterance-buffers it → no underruns.
        # container="none" → raw linear16 PCM, no WAV header. The SDK call is
        # blocking, so it runs in a thread to keep the event loop responsive.
        options = SpeakOptions(
            model=self._voice_id,
            encoding=self._settings["encoding"],
            sample_rate=self.sample_rate or TTS_SAMPLE_RATE,
            container="none",
        )
        response = await asyncio.to_thread(
            self._client.speak.v("1").stream, {"text": text}, options
        )
        buf = getattr(response, "stream_memory", None)
        if buf is None:
            return b""
        buf.seek(0)
        return buf.read()

    async def run_tts(self, text: str):
        original_text = text
        text = self._polish_short_utterance(text)
        if text != original_text:
            logger.info(f"🪄 tts polished short utterance {original_text!r} -> {text!r}")
        logger.info(f"🗣️ dg-rest/cache tts request chars={len(text)} text={text[:80]!r}")

        # 🗄️ Cache hit → replay local PCM, skip Deepgram entirely. This is where the
        # cracking disappears for templated lines: no realtime-ws burst, no gaps.
        cache_key = _phrase_key(text)
        now = time.monotonic()
        if cache_key in {"bye for now", "you're welcome"}:
            last_spoken_at = self._last_spoken_at_by_key.get(cache_key)
            if last_spoken_at and (now - last_spoken_at) < CLOSING_REPEAT_SUPPRESS_S:
                logger.info(
                    f"🧯 suppressing repeated closing phrase key={cache_key!r} "
                    f"age_ms={(now - last_spoken_at) * 1000:.0f}"
                )
                return
        self._last_spoken_at_by_key[cache_key] = now
        cached = _PHRASE_CACHE.get(cache_key)
        if cached is not None:
            await self.start_ttfb_metrics()
            await self.stop_ttfb_metrics()  # cache hit → first byte is instant
            self._real_assistant_audio_started_this_turn = True
            logger.info(f"🗣️ assistant real spoken: {text!r}")
            async for frame in self._yield_pcm_frames(cached):
                yield frame
            logger.info(f"🗄️ tts cache HIT key={cache_key!r} bytes={len(cached)}")
            return

        # 📦 Cache MISS → REST one-shot, NOT the realtime websocket. Start the
        # synth in the background, wait a tiny grace window, then speak a cached
        # filler if Deepgram is still working. The filler is part of the SAME TTS
        # envelope (one Started/Stopped pair), so Vobiz hears: filler → real reply
        # as one continuous, gap-free playout instead of dead air or mid-word
        # starvation. 🧈☎️
        synth_task: asyncio.Task[bytes] | None = None
        try:
            await self.start_ttfb_metrics()
            await self.start_tts_usage_metrics(text)
            request_at = time.monotonic()
            turn_generation = self._tts_interruption_generation
            synth_task = asyncio.create_task(self._synthesize_rest_to_bytes(text))

            def turn_was_interrupted() -> bool:
                return self._tts_interruption_generation != turn_generation

            async def abandon_this_rest_reply(reason: str):
                # 🧯 The caller spoke while this cache-miss answer was still being
                # prepared. Cancel/ignore Deepgram REST and stop any further fillers
                # for this old turn; the new user speech gets its own fresh turn.
                if synth_task and not synth_task.done():
                    synth_task.cancel()
                logger.info(
                    f"✋ abandoning pending REST reply after barge-in reason={reason} "
                    f"turn_generation={turn_generation} current_generation={self._tts_interruption_generation} "
                    f"text={text!r}"
                )

            started_audio = False
            pcm: bytes | None = None
            last_filler_key: str | None = None
            fillers_allowed = not self._real_assistant_audio_started_this_turn

            if fillers_allowed:
                # 🎧 Cache miss: the answer text exists, but audio is not ready.
                # Start the REST render in the background and immediately play one
                # neutral long filler. After it fully plays, check every 500ms; if
                # REST is still pending, play neutral short fillers one at a time.
                # Once the real response starts, no more fillers until user speech
                # resets the turn flag. 🧈
                filler_choice = _random_filler_pcm(LONG_FILLER_PHRASES)
                if filler_choice:
                    filler_text, filler_key, filler_pcm = filler_choice
                    last_filler_key = filler_key
                    await self.stop_ttfb_metrics()  # first audible byte is the long filler
                    started_audio = True
                    yield TTSStartedFrame()
                    logger.info(
                        f"⏳ cache miss; assistant long filler spoken: {filler_text!r} key={filler_key!r}"
                    )
                    async for frame in self._pcm_audio_frames(filler_pcm, tail=True):
                        yield frame
                    filler_play_s = self._pcm_play_seconds(filler_pcm, tail=True)
                    logger.info(
                        f"⏳ long filler queued text={filler_text!r} play_ms={filler_play_s * 1000:.0f} "
                        f"rest_done={synth_task.done()}"
                    )
                    await asyncio.sleep(filler_play_s)
                    if turn_was_interrupted():
                        await abandon_this_rest_reply("after_long_filler")
                        yield TTSStoppedFrame()
                        return
                else:
                    logger.warning("⏳ cache miss but no warmed long filler audio available")
                    if turn_was_interrupted():
                        await abandon_this_rest_reply("before_rest_wait_no_long_filler")
                        return

                while not synth_task.done():
                    if turn_was_interrupted():
                        await abandon_this_rest_reply("before_recheck")
                        if started_audio:
                            yield TTSStoppedFrame()
                        return
                    try:
                        pcm = await asyncio.wait_for(asyncio.shield(synth_task), timeout=FILLER_RECHECK_S)
                        break
                    except asyncio.TimeoutError:
                        if turn_was_interrupted():
                            await abandon_this_rest_reply("during_recheck_wait")
                            if started_audio:
                                yield TTSStoppedFrame()
                            return
                        filler_choice = _random_filler_pcm(SHORT_FILLER_PHRASES, exclude_key=last_filler_key)
                        if not filler_choice:
                            logger.warning("⏳ REST still pending but no warmed short filler audio available; waiting silently")
                            continue
                        filler_text, filler_key, filler_pcm = filler_choice
                        last_filler_key = filler_key
                        logger.info(
                            f"⏳ REST still pending after {FILLER_RECHECK_S * 1000:.0f}ms; "
                            f"assistant short filler spoken: {filler_text!r} key={filler_key!r}"
                        )
                        async for frame in self._pcm_audio_frames(filler_pcm, tail=True):
                            yield frame
                        filler_play_s = self._pcm_play_seconds(filler_pcm, tail=True)
                        logger.info(
                            f"⏳ short filler queued text={filler_text!r} play_ms={filler_play_s * 1000:.0f} "
                            f"rest_done={synth_task.done()}"
                        )
                        await asyncio.sleep(filler_play_s)
                        if turn_was_interrupted():
                            await abandon_this_rest_reply("after_short_filler")
                            if started_audio:
                                yield TTSStoppedFrame()
                            return

            if pcm is None:
                pcm = await synth_task

            if turn_was_interrupted():
                await abandon_this_rest_reply("before_real_audio")
                if started_audio:
                    yield TTSStoppedFrame()
                return

            if not pcm:
                if not started_audio:
                    await self.stop_ttfb_metrics()
                yield ErrorFrame("Deepgram REST TTS returned no audio")
                return

            if not started_audio:
                await self.stop_ttfb_metrics()  # first audible byte is the real reply
                yield TTSStartedFrame()

            self._real_assistant_audio_started_this_turn = True
            logger.info(f"🗣️ assistant real spoken: {text!r}")

            synth_ms = (time.monotonic() - request_at) * 1000
            rate = self.sample_rate or TTS_SAMPLE_RATE
            approx_ms = len(pcm) / 2 / max(1, rate) * 1000
            logger.info(
                f"🗣️ dg-rest tts audio bytes={len(pcm)} approx_ms={approx_ms:.0f} synth_ms={synth_ms:.0f}"
            )
            async for frame in self._pcm_audio_frames(pcm):
                yield frame
            yield TTSStoppedFrame()

            # 🗄️ Cache it — a repeat of this exact line (this call or later) is instant.
            if cache_key not in _PHRASE_CACHE and len(_PHRASE_CACHE) < PHRASE_CACHE_MAX:
                _PHRASE_CACHE[cache_key] = pcm
                logger.info(f"🗄️ dg-rest tts cache STORE key={cache_key!r} bytes={len(pcm)}")
        except asyncio.CancelledError:
            if synth_task and not synth_task.done():
                synth_task.cancel()
            logger.info(f"✋ dg-rest/cache tts generator cancelled text={text!r}")
            raise
        except Exception as e:
            if synth_task and not synth_task.done():
                synth_task.cancel()
            logger.exception(f"🗣️ dg-rest tts exception: {e}")
            yield ErrorFrame(f"Deepgram REST TTS exception: {e}")


class RootCauseProbe(FrameProcessor):
    """Verbose breadcrumbs for the endpointing mystery. 🧭🔎

    This logs frame order and marker deltas without changing behavior. The goal
    is to distinguish true Silero VAD delay from STT/user-aggregator delay.
    """

    def __init__(self, label: str):
        super().__init__()
        self.label = label
        self._audio_frames = 0
        self._last_audio_log_at = 0.0

    async def process_frame(self, frame, direction: FrameDirection):
        await super().process_frame(frame, direction)
        now = time.monotonic()
        details = ""
        should_log = False

        if isinstance(frame, InputAudioRawFrame):
            self._audio_frames += 1
            if now - self._last_audio_log_at >= 1.0:
                should_log = True
                self._last_audio_log_at = now
                details = f" bytes={len(frame.audio)} audio_frames_seen={self._audio_frames}"
        elif isinstance(frame, (UserStartedSpeakingFrame, UserStoppedSpeakingFrame, StartInterruptionFrame)):
            should_log = True
        elif isinstance(frame, (InterimTranscriptionFrame, TranscriptionFrame, LLMTextFrame)):
            should_log = True
            details = f" text={self._frame_text_preview(frame)!r}"
        elif isinstance(frame, OpenAILLMContextFrame):
            should_log = True
            details = f" messages={len(frame.context.messages)}"
        elif isinstance(frame, LLMFullResponseStartFrame):
            should_log = True

        if should_log:
            logger.info(
                "🧭 root label={label} frame={frame} since_client_silence={cs} "
                "since_manual_stop={ms}{details}".format(
                    label=self.label,
                    frame=type(frame).__name__,
                    cs=self._ms_since(LAST_CLIENT_SILENCE_AT, now),
                    ms=self._ms_since(LAST_MANUAL_STOP_AT, now),
                    details=details,
                )
            )

        await self.push_frame(frame, direction)

    def _ms_since(self, timestamp: float | None, now: float) -> str:
        if not timestamp:
            return "?"
        delta = now - timestamp
        if delta < 0 or delta > 20:
            return "?"
        return f"{delta * 1000:.0f}ms"

    def _frame_text_preview(self, frame) -> str:
        text = getattr(frame, "text", None) or getattr(frame, "content", None) or ""
        text = str(text).replace("\n", " ").strip()
        return text[:80]


class StageLatencyProbe(FrameProcessor):
    """Logs per-turn timing markers. Cheap, chatty, effective."""

    def __init__(self, state: TurnTimingState, label: str):
        super().__init__()
        self.state = state
        self.label = label

    async def process_frame(self, frame, direction: FrameDirection):
        await super().process_frame(frame, direction)
        now = time.monotonic()

        if isinstance(frame, UserStartedSpeakingFrame):
            # 🟢 New turn begins. All probes see this frame, so reset is safe
            # and idempotent before any downstream stage timings exist.
            self.state.reset()

        elif isinstance(frame, UserStoppedSpeakingFrame) and self.state.t_user_stopped is None:
            # This is when Silero/Pipecat decides the user is done. If the human
            # pressed the browser "I stopped speaking" marker recently, compare
            # the two to estimate VAD endpointing delay.
            self.state.t_user_stopped = now
            global LAST_MANUAL_STOP_AT, LAST_CLIENT_SILENCE_AT
            if LAST_MANUAL_STOP_AT and 0 <= (now - LAST_MANUAL_STOP_AT) <= 15:
                self.state.t_manual_stop = LAST_MANUAL_STOP_AT
                logger.info(f"🎚️ vad endpoint  manual→vad={(now - LAST_MANUAL_STOP_AT) * 1000:.0f}ms")
                LAST_MANUAL_STOP_AT = None
            if LAST_CLIENT_SILENCE_AT and 0 <= (now - LAST_CLIENT_SILENCE_AT) <= 15:
                self.state.t_client_silence = LAST_CLIENT_SILENCE_AT
                logger.info(
                    f"🎚️ vad endpoint  client_silence→vad={(now - LAST_CLIENT_SILENCE_AT) * 1000:.0f}ms"
                )
                LAST_CLIENT_SILENCE_AT = None

        elif isinstance(frame, TranscriptionFrame):
            # 🧪 Deepgram can theoretically emit multiple final transcript frames
            # for one VAD-ended turn. This tells us whether Pipecat's extra
            # aggregation wait is protecting us from real late text, or just
            # burning latency after the only final transcript.
            self.state.stt_final_frames += 1
            self.state.t_stt_last = now
            preview = self._frame_text_preview(frame)
            if self.state.t_stt_final is None:
                self.state.t_stt_final = now
                self._log_stream_marker(f"📝 stt final transcript text={preview!r}", now)
            else:
                self._log_stream_marker(
                    f"🧪 extra stt final #{self.state.stt_final_frames} text={preview!r}",
                    now,
                )

        elif isinstance(frame, InterimTranscriptionFrame) and self.state.t_stt_final is not None:
            self.state.stt_interim_after_final += 1
            preview = self._frame_text_preview(frame)
            self._log_stream_marker(
                f"🧪 interim after final #{self.state.stt_interim_after_final} text={preview!r}",
                now,
            )

        elif (
            self.label == "before_llm"
            and isinstance(frame, OpenAILLMContextFrame)
            and self.state.t_llm_request_sent is None
        ):
            # 🚀 This is the clean handoff point from transcript aggregation into
            # the LLM service. It is not literally the TCP write to OpenAI, but
            # it is the frame that immediately enters OpenAILLMService next.
            self.state.t_llm_request_sent = now
            first_final_to_llm = self._ms_between(self.state.t_stt_final, now)
            last_stt_to_llm = self._ms_between(self.state.t_stt_last, now)
            vad_to_last_stt = self._ms_between(self.state.t_user_stopped, self.state.t_stt_last or now)
            finals_span = self._ms_between(self.state.t_stt_final, self.state.t_stt_last or now)
            self._log_stream_marker(
                f"🤖 llm request-sent model={LLM_MODEL} "
                f"stt_finals={self.state.stt_final_frames} "
                f"interims_after_final={self.state.stt_interim_after_final} "
                f"vad→last_stt={vad_to_last_stt} "
                f"finals_span={finals_span} "
                f"first_final→llm={first_final_to_llm} "
                f"last_stt→llm={last_stt_to_llm}",
                now,
            )

        elif isinstance(frame, LLMFullResponseStartFrame) and self.state.t_llm_first is None:
            self.state.t_llm_first = now
            self._log_stream_marker("🧠 llm response-start", now)

        elif isinstance(frame, LLMTextFrame):
            self.state.llm_text_chunks += 1
            if self.state.t_llm_text_first is None:
                self.state.t_llm_text_first = now
                preview = self._frame_text_preview(frame)
                self._log_stream_marker(f"🧠 llm first-text chunk=1 text={preview!r}", now)

        elif isinstance(frame, TTSTextFrame):
            self.state.tts_text_chunks += 1
            if self.state.t_tts_text_first is None:
                self.state.t_tts_text_first = now
                preview = self._frame_text_preview(frame)
                self._log_stream_marker(f"🗣️ tts first-text chunk=1 text={preview!r}", now)

        elif isinstance(frame, TTSStartedFrame) and self.state.t_tts_started is None:
            self.state.t_tts_started = now
            self._log_stream_marker("🗣️ tts started", now)

        elif isinstance(frame, TTSAudioRawFrame) and self.state.t_tts_audio is None:
            # First synthesized audio bytes from Deepgram TTS. This is slightly
            # before browser playback, but it is the best server-side "response
            # is ready" marker.
            self.state.t_tts_audio = now
            self._log_stream_marker("🔊 tts first-audio", now)
            self._log_turn()

        elif isinstance(frame, TTSStoppedFrame):
            logger.info(
                f"🗣️ tts stopped  llm_chunks={self.state.llm_text_chunks}  "
                f"tts_text_chunks={self.state.tts_text_chunks}"
            )

        elif isinstance(frame, StartInterruptionFrame) and self.label == "after_input":
            # ✋ One barge-in, one log line. This probe is instantiated 5× along the
            # pipeline (after_input … after_tts), and the interruption frame travels
            # downstream through all of them — so without the label guard a single
            # barge-in printed 5×, which once made a 17-barge-in call look like "102
            # barge-ins" and sent us hunting for acoustic echo that wasn't there. 🫥
            # Gate to the first probe (after_input) so it fires exactly once, at the
            # earliest point the frame reaches us. (The transport still logs its own
            # authoritative `[vobiz] ✋ barge-in — dropped N…` line with frames-dropped.)
            logger.info("✋ barge-in — user interrupted the bot")

        await self.push_frame(frame, direction)

    def _frame_text_preview(self, frame) -> str:
        # 📜 Different Pipecat frames store text under slightly different attrs
        # across versions. Keep this defensive so logging never breaks audio.
        text = getattr(frame, "text", None) or getattr(frame, "content", None) or ""
        text = str(text).replace("\n", " ").strip()
        return text[:80]

    def _ms_since_user_stopped(self, timestamp: float) -> str:
        if self.state.t_user_stopped is None:
            return "?"
        return f"{(timestamp - self.state.t_user_stopped) * 1000:.0f}ms"

    def _ms_between(self, start: float | None, end: float) -> str:
        if start is None:
            return "?"
        return f"{(end - start) * 1000:.0f}ms"

    def _log_stream_marker(self, label: str, timestamp: float):
        # 🔬 These markers answer: is LLM text arriving incrementally, and does
        # TTS begin before the full response is complete? If the first TTS text
        # or audio is several seconds after first LLM text, we have buffering.
        logger.info(f"🔬 stream {label}  +{self._ms_since_user_stopped(timestamp)} after_vad")

    def _log_turn(self):
        if self.state.logged or self.state.t_user_stopped is None or self.state.t_tts_audio is None:
            return
        self.state.logged = True

        manual_to_vad_ms = (
            (self.state.t_user_stopped - self.state.t_manual_stop) * 1000
            if self.state.t_manual_stop
            else None
        )
        end_to_tts_audio = (self.state.t_tts_audio - self.state.t_user_stopped) * 1000
        client_silence_to_vad_ms = (
            (self.state.t_user_stopped - self.state.t_client_silence) * 1000
            if self.state.t_client_silence
            else None
        )
        human_to_tts_audio = (
            (self.state.t_tts_audio - self.state.t_manual_stop) * 1000
            if self.state.t_manual_stop
            else None
        )
        stt_ms = (
            (self.state.t_stt_final - self.state.t_user_stopped) * 1000
            if self.state.t_stt_final
            else None
        )
        stt_last_ms = (
            (self.state.t_stt_last - self.state.t_user_stopped) * 1000
            if self.state.t_stt_last
            else None
        )
        stt_finals_span_ms = (
            (self.state.t_stt_last - self.state.t_stt_final) * 1000
            if self.state.t_stt_final and self.state.t_stt_last
            else None
        )
        vad_to_llm_request_ms = (
            (self.state.t_llm_request_sent - self.state.t_user_stopped) * 1000
            if self.state.t_llm_request_sent
            else None
        )
        llm_ms = (
            (self.state.t_llm_text_first - self.state.t_llm_request_sent) * 1000
            if self.state.t_llm_text_first and self.state.t_llm_request_sent
            else None
        )
        tts_ms = (
            (self.state.t_tts_audio - self.state.t_llm_text_first) * 1000
            if self.state.t_llm_text_first
            else None
        )
        llm_text_to_tts_text_ms = (
            (self.state.t_tts_text_first - self.state.t_llm_text_first) * 1000
            if self.state.t_tts_text_first and self.state.t_llm_text_first
            else None
        )
        tts_text_to_audio_ms = (
            (self.state.t_tts_audio - self.state.t_tts_text_first) * 1000
            if self.state.t_tts_text_first
            else None
        )
        logger.info(
            "📊 turn  human→tts_audio={h}  manual→vad={v}  client_silence→vad={cv}  "
            "vad→tts_audio={e:.0f}ms  vad→llm_request={lr}  "
            "stt_first_final={s}  stt_last_final={sl}  stt_finals={sf}  "
            "stt_finals_span={ss}  interims_after_final={iaf}  "
            "llm_request→first_text={l}  llm_text→audio_tts={t}  llm_text→tts_text={lt}  "
            "tts_text→audio={ta}  llm_chunks={lc}  tts_text_chunks={tc}".format(
                h=f"{human_to_tts_audio:.0f}ms" if human_to_tts_audio is not None else "?",
                v=f"{manual_to_vad_ms:.0f}ms" if manual_to_vad_ms is not None else "?",
                cv=f"{client_silence_to_vad_ms:.0f}ms" if client_silence_to_vad_ms is not None else "?",
                e=end_to_tts_audio,
                lr=f"{vad_to_llm_request_ms:.0f}ms" if vad_to_llm_request_ms is not None else "?",
                s=f"{stt_ms:.0f}ms" if stt_ms is not None else "?",
                sl=f"{stt_last_ms:.0f}ms" if stt_last_ms is not None else "?",
                sf=self.state.stt_final_frames,
                ss=f"{stt_finals_span_ms:.0f}ms" if stt_finals_span_ms is not None else "?",
                iaf=self.state.stt_interim_after_final,
                l=f"{llm_ms:.0f}ms" if llm_ms is not None else "?",
                t=f"{tts_ms:.0f}ms" if tts_ms is not None else "?",
                lt=f"{llm_text_to_tts_text_ms:.0f}ms" if llm_text_to_tts_text_ms is not None else "?",
                ta=f"{tts_text_to_audio_ms:.0f}ms" if tts_text_to_audio_ms is not None else "?",
                lc=self.state.llm_text_chunks,
                tc=self.state.tts_text_chunks,
            )
        )


class ConversationProbe(FrameProcessor):
    """🗣️📜 Logs the full back-and-forth as clean one-liners.

    The streaming TTS paths (Cartesia especially) only ever logged the FIRST
    word of each reply — `tts first-text chunk=1 text='Saturday'` — so a dropped
    field or a wrong sentence was invisible unless you had your ear on the call.
    This probe stitches the streamed LLMTextFrame chunks back into the whole
    sentence Pekzho actually said, and prints the caller's final transcript right
    next to it. Backend-agnostic: same output for cartesia / websocket / pipecat,
    because it reads the LLM's text, not the TTS chunking. 🪡

    Placed between the LLM and the TTS so it sees both the caller's downstream
    TranscriptionFrame (from STT) and Pekzho's LLMTextFrame stream (from the LLM)
    before any TTS backend gets to fragment them.
    """

    def __init__(self):
        super().__init__()
        self._ava_words: list[str] = []  # 🧺 stash streamed reply chunks until the turn ends

    async def process_frame(self, frame, direction: FrameDirection):
        await super().process_frame(frame, direction)

        # 👤 Caller's finalized turn — log it whole.
        if isinstance(frame, TranscriptionFrame):
            said = (frame.text or "").strip()
            if said:
                logger.info(f"💬 👤 caller: {said!r}")
        # 🔄 New reply starting — clear any half-buffer left by a barge-in that
        # cancelled the previous turn before its End frame arrived.
        elif isinstance(frame, LLMFullResponseStartFrame):
            self._ava_words.clear()
        # 🤖 Pekzho's reply streams in word-by-word; stash each chunk…
        elif isinstance(frame, LLMTextFrame):
            if frame.text:
                self._ava_words.append(frame.text)
        # …and flush the stitched sentence once the LLM finishes the turn.
        elif isinstance(frame, LLMFullResponseEndFrame):
            reply = "".join(self._ava_words).strip()
            self._ava_words.clear()
            if reply:
                logger.info(f"💬 🤖 Pekzho:    {reply!r}")

        await self.push_frame(frame, direction)


class BrowserInterruptionFlusher(FrameProcessor):
    """🧹 Browser-only barge-in flush. Tell the web client to dump the audio it has
    already scheduled the moment the caller interrupts Ava.

    Why this has to exist: on the browser path, audio reaches the client as protobuf
    `AudioRawFrame`s, but Pipecat's *interruption* signal is a `StartInterruptionFrame`
    — a system frame the ProtobufFrameSerializer can't encode (hence the noisy
    "not serializable" warnings). So the client never learns it was interrupted. Worse,
    the client schedules every chunk into the Web Audio clock *ahead* of real time and
    has no way to un-schedule it server-side. Net effect: the interrupted reply plays to
    the end and the next reply stacks behind it → overlap + growing lag (the "cracking"
    we chased). We sidestep the serializer entirely and send a tiny JSON *text* message
    (`{"type":"clear"}`) the client knows how to act on by `.stop()`-ing its sources.

    The phone (Vobiz) path does NOT need this — its transport flushes its own μ-law queue
    locally on interruption (`_drain_mulaw_queue`). This is purely the web client's fix. 🌐
    """

    def __init__(self, websocket: WebSocket):
        super().__init__()
        self._websocket = websocket

    async def process_frame(self, frame, direction: FrameDirection):
        await super().process_frame(frame, direction)
        if isinstance(frame, StartInterruptionFrame):
            try:
                await self._websocket.send_text(json.dumps({"type": "clear"}))
                logger.info("🧹 browser barge-in → sent clear to client")
            except Exception as e:
                # A failed send here just means the socket is already gone; the call
                # is ending anyway, so log quietly and keep the pipeline moving.
                logger.info(f"🧹 browser clear send skipped (socket gone?): {e}")
        await self.push_frame(frame, direction)


def build_voice_pipeline_task(transport: BaseTransport, transport_params: TransportParams, label: str, pre_output_processor=None, agent=None, lang="en") -> tuple[PipelineTask, object]:
    """Wire up the shared Pipecat STT→LLM→TTS chain for any transport.

    ```text
    transport.input()
        ↓
    VAD / STT / context / LLM / TTS
        ↓
    transport.output()
    ```

    Browser and phone should differ only at the transport edge. The “agent
    brain” stays here, shared and boring. Boring is beautiful at 3 AM. 😴✨

    Returns ``(task, tts)`` — the route needs a direct handle on the TTS service
    so it can force-disconnect a streaming provider (Cartesia) on teardown; see
    `kill_tts_reconnect_loop` for the gory why. 🧟
    """

    # 🎭 Which demo agent's brain are we wiring? Default to appointments so the
    # phone path and any caller that doesn't pass one still works unchanged.
    agent = agent or AGENTS[DEFAULT_AGENT_SLUG]
    is_hindi = lang == "hi"
    logger.info(f"🎭 agent={agent['name']} lang={lang} (voice_id={agent['voice_id']})")

    logger.info(
        "🎚️ transport={} VAD config enabled={} analyzer={} stop_secs={} start_secs={} confidence={} min_volume={}".format(
            label,
            transport_params.vad_enabled,
            type(transport_params.vad_analyzer).__name__ if transport_params.vad_analyzer else None,
            getattr(getattr(transport_params, "vad_analyzer", None), "params", None).stop_secs if transport_params.vad_analyzer else "?",
            getattr(getattr(transport_params, "vad_analyzer", None), "params", None).start_secs if transport_params.vad_analyzer else "?",
            getattr(getattr(transport_params, "vad_analyzer", None), "params", None).confidence if transport_params.vad_analyzer else "?",
            getattr(getattr(transport_params, "vad_analyzer", None), "params", None).min_volume if transport_params.vad_analyzer else "?",
        )
    )

    # 📝 Speech in. For Hindi we hand Deepgram an explicit LiveOptions (Hindi-capable
    # model + language=hi); it merges over the service defaults, so interim_results and
    # the rest stay intact. English keeps the default nova-3 path untouched.
    if is_hindi:
        stt = DeepgramSTTService(
            api_key=DEEPGRAM_API_KEY,
            live_options=LiveOptions(language=Language.HI, model=PEKVOICE_STT_MODEL_HI),
        )
    else:
        stt = DeepgramSTTService(api_key=DEEPGRAM_API_KEY)
    logger.info(
        "📝 Deepgram STT config model={} vad_events={} interim_results={} endpointing_source={}".format(
            stt._settings.get("model"),
            stt._settings.get("vad_events"),
            stt._settings.get("interim_results"),
            "transport Silero VAD" if transport_params.vad_enabled else "STT finalization + user aggregation",
        )
    )

    # 🤖 Brain
    is_vobiz = label == "vobiz"
    # 📞🔚 Does THIS agent get the end_call hangup tool? Only on phone calls, and
    # only if the agent defines its own hangup trigger (e.g. Appointments hangs up
    # after collecting day + time). The trigger lives in the agent bundle, not here,
    # so each agent owns its own "when do I hang up?" logic. Browser calls and
    # agents without a hangup_directive get no tool (the 90s cap still applies).
    hangup_directive = agent.get("hangup_directive") if is_vobiz else None
    can_hang_up = bool(hangup_directive)
    # ✂️ Keep completions tiny for voice latency. Pipecat's OpenAI adapter uses
    # chat.completions here, so the supported knob is max_tokens (the Responses
    # API equivalent would be max_output_tokens). Agents with the end_call tool need
    # more headroom — the farewell argument is a whole sentence and would get
    # truncated at 40 (see PEKVOICE_VOBIZ_LLM_MAX_TOKENS). The cap only bites when
    # the model wants more, so the bigger cap doesn't slow normal replies.
    max_tokens = PEKVOICE_VOBIZ_LLM_MAX_TOKENS if can_hang_up else 40
    logger.info(
        f"🤖 using LLM model: {LLM_MODEL} "
        f"base_url={LLM_BASE_URL or 'OpenAI default'} max_tokens={max_tokens}"
    )
    llm = OpenAILLMService(
        api_key=LLM_API_KEY,
        base_url=LLM_BASE_URL,
        model=LLM_MODEL,
        params=OpenAILLMService.InputParams(max_tokens=max_tokens),
    )

    # 🔊 Voice out. Default to the experimental Deepgram websocket adapter so
    # we can test true send_text/flush streaming. Keep the bundled Pipecat
    # adapter one env var away for quick rollback during demos.
    if TTS_MODE == "cartesia":
        # 🌊 Cartesia Sonic — streaming TTS built for realtime telephony. It emits
        # PCM16 chunks the moment synthesis starts (~90ms TTFB) instead of holding
        # the whole clip like Deepgram REST, so first audio lands sub-second and the
        # Vobiz jitter buffer smooths the stream into steady 20ms μ-law frames.
        # No phrase cache / filler on this path — Sonic is fast enough not to need it.
        # 🎭🇮🇳 Voice selection: Hindi uses the dedicated Hindi voice; otherwise this
        # agent's voice (falling back to the default CARTESIA_VOICE_ID). The Hindi voice
        # itself falls back to the default if it isn't filled in yet, so lang=hi never
        # 500s — worst case you get the default voice speaking Hindi text.
        if is_hindi:
            agent_voice_id = CARTESIA_VOICE_ID_HI or agent["voice_id"] or CARTESIA_VOICE_ID
        else:
            agent_voice_id = agent["voice_id"] or CARTESIA_VOICE_ID
        if not CARTESIA_API_KEY or not agent_voice_id:
            raise RuntimeError(
                "PEKVOICE_TTS_MODE=cartesia needs CARTESIA_API_KEY and a voice_id "
                "(CARTESIA_VOICE_ID or a per-agent voice). Grab the UUID from play.cartesia.ai."
            )
        # 🐌 Lazy import: Pipecat's cartesia module raises at import-time if the
        # Cartesia SDK isn't installed, so we only touch it on the cartesia path —
        # that keeps the deepgram modes working even before a rebuild.
        from pipecat.services.cartesia import CartesiaTTSService

        # 🌐 Tell Cartesia which language to phonemize, AND pick a model that speaks it:
        # sonic-2 is English-only (400s on Hindi), so Hindi rides a multilingual model.
        # Hindi text + Language.HI makes the voice pronounce Devanagari correctly.
        tts_lang = Language.HI if is_hindi else Language.EN
        tts_model = CARTESIA_MODEL_HI if is_hindi else CARTESIA_MODEL
        logger.info(f"🗣️ using CartesiaTTSService model={tts_model} voice_id={agent_voice_id} lang={tts_lang.value}")
        # encoding/container default to pcm_s16le/raw, and sample_rate inherits the
        # pipeline's 16kHz from the StartFrame — byte-compatible with the Vobiz
        # transport's 16k→8k μ-law resample, exactly like the Deepgram path. ✅
        tts = CartesiaTTSService(
            api_key=CARTESIA_API_KEY,
            voice_id=agent_voice_id,
            model=tts_model,
            params=CartesiaTTSService.InputParams(language=tts_lang),
        )
    elif TTS_MODE == "pipecat":
        logger.info("🗣️ using bundled Pipecat DeepgramTTSService")
        tts = DeepgramTTSService(api_key=DEEPGRAM_API_KEY, voice=VOICE)
    else:
        logger.info("🗣️ using experimental DeepgramWebSocketTTSService")
        tts = DeepgramWebSocketTTSService(api_key=DEEPGRAM_API_KEY, voice=VOICE)

    # 🧠 Conversation memory — Pipecat's context aggregator keeps the
    # rolling chat history (system + user + assistant) so the LLM has memory
    # across turns. We only seed it with the system prompt here.
    # 🇮🇳 In Hindi mode, append the "reply only in Hindi" directive so the LLM's output
    # text is Hindi — which is what makes the Hindi STT + Hindi voice actually coherent.
    # 📞🔚 If this agent can hang up, append ITS OWN hangup_directive (e.g. Appointments'
    # "once you have day + time, call end_call") + register the end_call tool. Agents
    # without one get neither — they keep talking until the caller or the 90s cap ends it.
    system_prompt = (
        agent["system_prompt"]
        + (HINDI_DIRECTIVE if is_hindi else "")
        + (hangup_directive or "")
    )
    context = OpenAILLMContext(
        messages=[{"role": "system", "content": system_prompt}]
    )
    if can_hang_up:
        context.set_tools([END_CALL_TOOL])
    # 🧭 Diagnostic: Pipecat's user context aggregator defaults to a 1.0s
    # `aggregation_timeout`. If transport VAD is off, this timeout can look
    # exactly like "slow VAD" because it delays the context frame sent to LLM.
    context_aggregator = llm.create_context_aggregator(
        context,
        user_kwargs={"aggregation_timeout": 0.2},  # ⚡ shorter transcript debounce; transport VAD now owns turn-end
    )
    logger.info(
        "🧠 user context aggregator={} aggregation_timeout={}s".format(
            type(context_aggregator.user()).__name__,
            getattr(context_aggregator.user(), "_aggregation_timeout", "?"),
        )
    )

    timing = TurnTimingState()

    stages = [
        transport.input(),                         # 🎤 raw audio frames in
        RootCauseProbe("after_input"),             # 🧭 frame-order breadcrumbs
        StageLatencyProbe(timing, "after_input"),  # ⏱️ user stopped marker
        stt,                                       # 📝 → text
        RootCauseProbe("after_stt"),               # 🧭 transcript timing breadcrumbs
        StageLatencyProbe(timing, "after_stt"),    # ⏱️ final transcript marker
        context_aggregator.user(),                 # 💾 append user msg to history
        RootCauseProbe("before_llm"),              # 🧭 context-frame/LLM handoff breadcrumbs
        StageLatencyProbe(timing, "before_llm"),   # ⏱️ LLM request handoff marker
        llm,                                       # 🤖 generate reply (streaming)
        RootCauseProbe("after_llm"),               # 🧭 streamed LLM frame breadcrumbs
        StageLatencyProbe(timing, "after_llm"),    # ⏱️ first LLM response marker
        ConversationProbe(),                       # 📜 full caller↔Pekzho transcript lines
        tts,                                       # 🔊 → audio
        StageLatencyProbe(timing, "after_tts"),    # ⏱️ first TTS audio marker
    ]
    # 🧹 Browser-only: a flusher sits right before the output edge so it sees the
    # barge-in StartInterruptionFrame and can tell the web client to dump scheduled
    # audio, interleaved correctly with the audio stream it's flushing. Phone skips
    # this (it flushes its own μ-law queue inside the transport).
    if pre_output_processor is not None:
        stages.append(pre_output_processor)
    stages.append(transport.output())              # → browser speaker
    stages.append(context_aggregator.assistant())  # 💾 append bot msg to history

    pipeline = Pipeline(stages)

    task = PipelineTask(
        pipeline,
        params=PipelineParams(
            allow_interruptions=True,        # ✋ barge-in on day one
            enable_metrics=True,
            audio_in_sample_rate=16000,
            audio_out_sample_rate=16000,
        ),
    )

    # 📞🔚 Wire the end_call tool now that `task` exists (the handler closes over
    # `task` + `transport`) — but only for agents that can hang up. When the LLM
    # decides (per the agent's hangup_directive) it's done, it calls
    # end_call(farewell_message=…); we speak that line, let it fully play, then end
    # the pipeline — teardown fires the authoritative Vobiz DELETE.
    if can_hang_up:
        async def _end_call(function_name, tool_call_id, arguments, llm_svc, ctx, result_callback):
            farewell = (arguments or {}).get("farewell_message") or DEFAULT_FAREWELL
            logger.info(f"📞🔚 end_call invoked — farewell={farewell!r}")
            # 🤐 run_llm=False: don't kick off another LLM turn after the tool result;
            # the conversation is over, we just want to speak the goodbye and hang up.
            await result_callback(
                {"status": "ending"},
                properties=FunctionCallResultProperties(run_llm=False),
            )
            await speak_then_hang_up(task, transport, farewell)

        llm.register_function("end_call", _end_call)

    return task, tts


async def kill_tts_reconnect_loop(tts) -> None:
    """🧟‍♂️ → 💀 Make absolutely sure a streaming TTS service stops reconnecting once
    the call is over.

    The bug this kills: Pipecat 0.0.59's idle-timeout path calls `PipelineTask.cancel()`,
    which pushes a `CancelFrame` *out-of-band* and then immediately cancels the push
    task — so on a half-open hangup (caller stops sending media but the socket lingers)
    the CancelFrame can lose the race and never reach the TTS service. Its receive task
    is built with `create_task`, and `FrameProcessor.cleanup()` only cancels the input
    and push tasks — *not* that receive task. CartesiaTTSService's receive loop then
    keeps catching the provider's idle-timeout close and reconnecting **forever**, long
    after the caller is gone (we watched `#1`/`#2` reconnect for hours in the logs).

    Only the service's own `_disconnect()` cancels that receive task + closes the socket,
    so we call it directly. It's a safe no-op when the call already ended cleanly via the
    EndFrame hangup path (receive task already None, socket already closed).
    """
    # 🪝 Grab the raw task up front — once `_disconnect()` runs it nulls the attribute,
    # so this is our fallback handle if the service-level path isn't there or throws.
    receive_task = getattr(tts, "_receive_task", None)
    disconnect = getattr(tts, "_disconnect", None)
    if callable(disconnect):
        try:
            await disconnect()
            return
        except Exception as e:
            logger.warning(f"🧟 tts _disconnect() failed, falling back to raw task cancel: {e}")
    # 🪦 Last resort: cancel the leaked asyncio task directly (e.g. if the task manager
    # was already torn down so the service-level cancel path raised).
    if receive_task is not None and not receive_task.done():
        receive_task.cancel()


def make_shared_transport_params(*, serializer=None) -> TransportParams:
    """Build the common audio/VAD settings used by browser + phone. 🎛️

    The caller may add a serializer for transports that need one (browser
    protobuf). Vobiz speaks JSON at the edge, so its transport consumes JSON
    directly and does not need a Pipecat serializer.
    """
    vad_analyzer = LoggingSileroVADAnalyzer(
        params=VADParams(stop_secs=0.38),  # 🗣️ faster endpointing; defaults keep confidence/start/volume steady
    )
    common = dict(
        audio_in_enabled=True,
        audio_out_enabled=True,
        # 🧭 Turn on *transport* VAD for real. Passing an analyzer alone only
        # configures the object; `vad_enabled=True` makes Pipecat actually call
        # it. Keep `vad_audio_passthrough=True` so Deepgram STT still receives
        # the mic audio while Silero emits start/stop frames. 🎚️➡️📝
        vad_enabled=True,
        vad_audio_passthrough=True,
        vad_analyzer=vad_analyzer,
        audio_in_sample_rate=16000,
        audio_out_sample_rate=16000,
    )
    if serializer is not None:
        return FastAPIWebsocketParams(
            add_wav_header=False,
            serializer=serializer,
            **common,
        )
    return TransportParams(**common)


def build_browser_pipeline_task(websocket: WebSocket, agent=None, lang="en") -> tuple[PipelineTask, object]:
    """Browser transport edge + shared Pipecat voice core. 🌐"""
    transport_params = make_shared_transport_params(serializer=ProtobufFrameSerializer())
    transport = FastAPIWebsocketTransport(websocket=websocket, params=transport_params)
    # 🧹 Give the web client a real barge-in flush (the serializer can't ship the
    # interruption frame itself). Phone doesn't get this — it flushes locally.
    return build_voice_pipeline_task(
        transport, transport_params, label="browser",
        pre_output_processor=BrowserInterruptionFlusher(websocket),
        agent=agent, lang=lang,
    )


def build_vobiz_pipeline_task(websocket: WebSocket, agent=None, lang="en") -> tuple[PipelineTask, object, VobizTransport]:
    """Vobiz phone transport edge + shared Pipecat voice core. ☎️

    Returns ``(task, tts, transport)`` — the route needs the transport so it can
    read ``transport._state.call_id`` for the 90s-cap fallback DELETE.
    """
    agent = agent or AGENTS[DEFAULT_AGENT_SLUG]
    transport_params = make_shared_transport_params()
    # 🪝 on_hangup(call_id) fires on teardown → the authoritative Vobiz DELETE.
    # call_id is read at fire time (it's filled in from the Vobiz `start` event
    # after the transport is built), so we pass call_id through rather than closing
    # over it here.
    async def _on_hangup(call_id):
        await hang_up_vobiz_call(call_id, reason="pipeline-teardown")

    # 👋 Opening line. An agent that sets greeting to an explicit empty string is
    # opting OUT of a scripted greeting — it wants the LLM to open the conversation
    # itself (e.g. good-nite-wish replies to the callee's pickup "hello" with the
    # good-night wish). Only fall back to the default GREETING when the agent never
    # set a greeting at all (key absent → None). "" is honored as "no greeting".
    _agent_greeting = agent.get("greeting")
    transport = VobizTransport(
        websocket=websocket,
        params=transport_params,
        greeting_text=_agent_greeting if _agent_greeting is not None else GREETING,
        on_hangup=_on_hangup,
    )
    task, tts = build_voice_pipeline_task(transport, transport_params, label="vobiz", agent=agent, lang=lang)
    return task, tts, transport


# 🌐 FastAPI app — one WebSocket route, no auth, localhost-only for v0.
app = FastAPI()
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],   # 🟡 fine for v0 (you're hitting it from file://)
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/")
@app.get("/agents/{agent_slug}")
@app.get("/agents/{agent_slug}/")
async def client(agent_slug: str | None = None):
    # 🎛️ Serve the same tiny browser console for the legacy root (after Caddy strips
    # /pekvoice, /hotel, /visit) AND for the dynamic /agents/<slug> namespace. The
    # browser reads the address bar to decide which agent config to request. 🧩
    return FileResponse("/app/client.html")


@app.get("/agent-config")
@app.get("/agents/{agent_slug}/agent-config")
async def agent_config(agent: str = DEFAULT_AGENT_SLUG, agent_slug: str | None = None):
    # 🎭 One shared client.html renders ALL demo agents; on load it asks here for the
    # display text (page title, heading, blurb) for whichever slug it was served at.
    # Keeps the per-agent copy in ONE place (the AGENTS registry) instead of forking HTML.
    requested_agent = agent_slug or agent
    a = get_agent(requested_agent)
    resolved = requested_agent if requested_agent in AGENTS else DEFAULT_AGENT_SLUG
    return {"slug": resolved, "name": a["name"], "heading": a["heading"], "blurb": a["blurb"]}


@app.get("/agents/_admin/voice-agents")
async def list_voice_agents(authorization: str | None = Header(default=None)):
    # 🧾 Admin-only list for Hermes/operator tooling. Public `/agent-config` remains
    # intentionally tiny and unauthenticated because the browser needs it.
    _require_agent_api_token(authorization)
    return {"agents": [_public_agent_config(slug, agent) for slug, agent in sorted(AGENTS.items())]}


@app.post("/agents/_admin/create-voice-agent")
@app.post("/agents/_admin/update-voice-agent")  # 🧓 Legacy alias; previous name before skill/API alignment.
@app.post("/agents/_admin/voice-agents")  # 🧓 Legacy alias; keep old helpers from breaking.
async def create_voice_agent(payload: VoiceAgentCreateRequest, authorization: str | None = Header(default=None)):
    # 🛠️ Create/upsert a dynamic voice agent. This is what the Hermes skill should call.
    # It writes the config to /logs/agents.json (host-mounted) and updates this running
    # process immediately — no rebuild, no Caddy reload, no container bounce. 🎉
    _require_agent_api_token(authorization)
    slug = payload.slug.strip().lower()
    if slug in {"_admin", "api", "ws", "quota", "healthz"} or not AGENT_SLUG_RE.match(slug):
        raise HTTPException(
            status_code=400,
            detail="slug must be 3-64 chars: lowercase letters, numbers, hyphens; cannot start/end with hyphen",
        )
    default_phone = ((payload.default_phone_number or payload.defaultPhoneNumber or "").strip() or None)
    if default_phone:
        default_phone = _validate_e164_phone(default_phone)
    agent = {
        "name": payload.name.strip(),
        "heading": payload.heading.strip(),
        "blurb": payload.blurb.strip(),
        "system_prompt": payload.systemPrompt.strip(),
        "greeting": (payload.greeting or "Hello, this is Peckzo.").strip(),
        "voice_id": (payload.voiceId or CARTESIA_VOICE_ID or "").strip(),
        "default_phone_number": default_phone,
        # 📞🔚 Set from the payload if given, else KEEP whatever directive the agent
        # already had — so a routine name/prompt edit can't silently strip an agent's
        # ability to hang itself up. Pass an empty string to deliberately clear it.
        "hangup_directive": (
            (payload.hangupDirective if payload.hangupDirective is not None else payload.hangup_directive)
            if (payload.hangupDirective is not None or payload.hangup_directive is not None)
            else (AGENTS.get(slug) or {}).get("hangup_directive")
        ),
    }
    AGENTS[slug] = agent
    _save_dynamic_agent_to_disk(slug, agent)
    logger.info(f"🧩 voice agent upserted slug={slug} name={agent['name']!r} store={AGENT_STORE_PATH}")
    return {"ok": True, "agent": _public_agent_config(slug, agent)}


def _start_voice_call_for_slug(agent_slug: str, requested_number: str | None, caller_name: str | None = None) -> dict:
    # ☎️ Shared implementation for the friendly renamed API and the legacy aliases.
    # It dials the agent's stored default_phone_number (or an explicit one-off
    # phoneNumber override) and points Vobiz at /vobiz/outbound-answer?agent=<slug>,
    # which then streams into the same Pipecat pipeline using that agent's prompt. 🧩📞
    if agent_slug not in AGENTS:
        raise HTTPException(status_code=404, detail="voice agent not found")
    agent = AGENTS[agent_slug]
    raw_number = requested_number or agent.get("default_phone_number")
    if not raw_number:
        raise HTTPException(
            status_code=400,
            detail="no phoneNumber provided and this voice agent has no default_phone_number",
        )
    to_number = _validate_e164_phone(raw_number)
    result = _call_vobiz_outbound(to_number=to_number, agent_slug=agent_slug, caller_name=caller_name)
    logger.info(
        f"☎️ start voice call requested slug={agent_slug} to={to_number} "
        f"caller_name={(caller_name or '').strip() or '∅'} vobiz_status={result['status']}"
    )
    return {
        "ok": True,
        "agent": _public_agent_config(agent_slug, agent),
        "to": to_number,
        "vobiz": result["body"],
        "answer_url": result["request"]["answer_url"],
    }


@app.post("/agents/_admin/start-voice-call")
async def start_voice_call(payload: VoiceAgentStartCallRequest, authorization: str | None = Header(default=None)):
    # 🎙️ Friendly API name for Hermes: pass `agentName` + optional `phoneNumber`.
    _require_agent_api_token(authorization)
    agent_slug = (payload.agentSlug or "").strip().lower() or _slugify_voice_agent_name(payload.agentName or "")
    if not AGENT_SLUG_RE.match(agent_slug):
        raise HTTPException(status_code=400, detail="invalid agentSlug")
    return _start_voice_call_for_slug(agent_slug, payload.phoneNumber, payload.callerName)


@app.post("/agents/_admin/start-voice-call/{agent_slug}")
@app.post("/agents/{agent_slug}/call-default")  # 🧓 Legacy public alias.
@app.post("/agents/_admin/voice-agents/{agent_slug}/call-default")  # 🧓 Legacy admin alias.
async def call_voice_agent_default_phone(
    agent_slug: str,
    payload: VoiceAgentCallRequest | None = None,
    authorization: str | None = Header(default=None),
):
    _require_agent_api_token(authorization)
    return _start_voice_call_for_slug(
        agent_slug,
        payload.phoneNumber if payload else None,
        payload.callerName if payload else None,
    )


@app.get("/worklet-processor.js")
@app.get("/agents/{agent_slug}/worklet-processor.js")
async def worklet_processor(agent_slug: str | None = None):
    # 🎛️ AudioWorklet modules must be fetched as standalone JavaScript files.
    # Keep it same-origin so HTTPS/Caddy deployments and mic permissions are happy.
    return FileResponse("/app/worklet-processor.js", media_type="application/javascript")


@app.get("/playback-worklet.js")
@app.get("/agents/{agent_slug}/playback-worklet.js")
async def playback_worklet(agent_slug: str | None = None):
    # 🔊 The speaker-side AudioWorklet — the continuous, gap-resistant playback
    # producer that replaced the per-chunk buffer scheduler. Same-origin like the
    # mic worklet so Caddy/HTTPS and the AudioWorklet fetch stay happy. 🧈
    return FileResponse("/app/playback-worklet.js", media_type="application/javascript")


@app.get("/pekzho-logo.png")
@app.get("/agents/{agent_slug}/pekzho-logo.png")
async def pekzho_logo(agent_slug: str | None = None):
    # 🪧 Same brand mark as the main pekzho.com site, served from this app too
    # because Caddy routes `/pekvoice/*` into this container.
    return FileResponse("/app/pekzho-logo.png", media_type="image/png")


@app.get("/healthz")
async def health():
    return {"service": "pekvoice", "version": "v0", "status": "ok"}


@app.api_route("/answer", methods=["GET", "POST"])
async def vobiz_answer():
    # ☎️ XML Answer URL for the vobiz phone experiment.
    # Public URL: https://pekzho.com/vobiz/answer
    # Caddy strips /vobiz, so FastAPI sees /answer here.
    ws_url = os.environ.get("PEKVOICE_VOBIZ_WS_URL", "wss://pekzho.com/vobiz/ws")
    xml = f'''<?xml version="1.0" encoding="UTF-8"?>
<Response>
  <Stream bidirectional="true">
    {ws_url}
  </Stream>
</Response>'''
    logger.info(f"☎️ vobiz XML answer requested ws_url={ws_url}")
    return Response(content=xml, media_type="application/xml")


@app.get("/quota")
@app.get("/agents/{agent_slug}/quota")
async def quota(agent_slug: str | None = None):
    # 🚦 Tiny public capacity signal for the browser. This lets the landing page
    # say "please wait" before opening a Deepgram-backed call websocket.
    async with ACTIVE_CALLS_LOCK:
        active = len(ACTIVE_CALLS_BY_CLIENT)
        oldest_started_at = min(ACTIVE_CALLS_BY_CLIENT.values(), default=None)
        now = time.monotonic()
        retry_after = 0
        if active >= MAX_ACTIVE_CALLS:
            if oldest_started_at is not None:
                # ⏳ Best-effort wait: the oldest call will be force-ended at
                # MAX_CALL_SECONDS, but the user may leave sooner. Cap at our
                # friendly generic retry window so the UI keeps polling.
                retry_after = max(5, min(QUOTA_RETRY_AFTER_SECONDS, int(MAX_CALL_SECONDS - (now - oldest_started_at))))
            else:
                retry_after = QUOTA_RETRY_AFTER_SECONDS
        return {
            "available": active < MAX_ACTIVE_CALLS,
            "activeCalls": active,
            "maxActiveCalls": MAX_ACTIVE_CALLS,
            "maxCallSeconds": MAX_CALL_SECONDS,
            "retryAfterSeconds": retry_after,
        }


@app.get("/debug/connectivity")
async def debug_connectivity():
    # 🩺 Operator endpoint for the exact failure we're chasing: "browser sends
    # audio, VAD fires, but Deepgram never connects so there is no reply." No
    # secrets are returned — only DNS/TCP/TLS timings and errors.
    return await run_connectivity_preflight("http-debug")


@app.on_event("startup")
async def startup_connectivity_preflight():
    # 🚦 Run in the background so uvicorn starts immediately, but the first log
    # page still tells us whether Deepgram/Groq/OpenAI are reachable from here.
    asyncio.create_task(run_connectivity_preflight("startup", force=True))


async def warm_phrase_cache():
    # 🌱 Pre-synthesize the seed lines at boot so even the FIRST call's greeting
    # and acks play gap-free. Uses a throwaway TTS service with its OWN warm
    # websocket — independent of any call's pipeline, so it can't collide with a
    # live reply on the shared per-call connection. Best-effort: a Deepgram hiccup
    # here just means those lines fall back to lazy caching on first use.
    if TTS_MODE != "websocket":
        return  # only the custom websocket service consults the cache
    svc = DeepgramWebSocketTTSService(api_key=DEEPGRAM_API_KEY, voice=VOICE, sample_rate=TTS_SAMPLE_RATE)
    warmed = 0
    try:
        for phrase in [*SEED_PHRASES, *FILLER_PHRASES]:
            text = polish_short_utterance(phrase)
            key = _phrase_key(text)
            if key in _PHRASE_CACHE:
                continue
            try:
                pcm = await svc._synthesize_rest_to_bytes(text)
            except Exception as e:
                logger.warning(f"🌱 phrase-cache warm failed for {text!r}: {e}")
                continue
            if pcm:
                _PHRASE_CACHE[key] = pcm
                warmed += 1
        logger.info(f"🌱 phrase cache warmed entries={warmed} total={len(_PHRASE_CACHE)}")
    finally:
        await svc._finish_connection()


@app.on_event("startup")
async def startup_warm_phrase_cache():
    # 🌱 Background so uvicorn is ready instantly; the cache fills within a couple
    # of seconds. A call placed before it finishes just lazily caches as it goes.
    asyncio.create_task(warm_phrase_cache())


@app.post("/mark-stop")
@app.post("/agents/{agent_slug}/mark-stop")
async def mark_stop(agent_slug: str | None = None):
    # 🎚️ Human-in-the-loop latency ruler: click this in the browser at the
    # instant you stop speaking. The next Silero UserStoppedSpeakingFrame logs
    # manual→vad, which is the endpointing delay humans feel before STT/LLM/TTS
    # even get a chance to run.
    global LAST_MANUAL_STOP_AT
    LAST_MANUAL_STOP_AT = time.monotonic()
    logger.info("🎚️ manual stop marker received")
    return {"ok": True}


@app.post("/mark-client-silence")
@app.post("/agents/{agent_slug}/mark-client-silence")
async def mark_client_silence(agent_slug: str | None = None):
    # 🤫 Browser-side energy detector: the client thinks local mic energy has
    # dropped into silence. We DO NOT trust this for control flow yet; it is only
    # a stopwatch so we can compare browser-observed silence with server VAD.
    global LAST_CLIENT_SILENCE_AT
    LAST_CLIENT_SILENCE_AT = time.monotonic()
    logger.info("🤫 client silence marker received")
    return {"ok": True}


@app.api_route("/vobiz/outbound-answer", methods=["GET", "POST"])
async def vobiz_outbound_answer(request: Request):
    # ☎️ Simple outbound-answer XML for Vobiz call testing / outbound agent calls.
    agent_slug = request.query_params.get("agent") or DEFAULT_AGENT_SLUG
    lang = "hi" if request.query_params.get("lang") == "hi" else "en"
    caller_name = request.query_params.get("name")
    logger.info(
        f"[vobiz] outbound answer endpoint hit method={request.method} agent={agent_slug} "
        f"lang={lang} caller_name={(caller_name or '').strip() or '∅'}"
    )

    ws_url = _vobiz_stream_url(agent_slug, lang, caller_name)
    # 🛟 XML-escape the URL before dropping it into the answer document. The stream
    # URL carries query params joined by `&` (e.g. ?agent=…&name=…), and a raw `&`
    # is an illegal token in XML text — Vobiz then fails to parse the <Stream> URL,
    # never opens the media websocket, and the call "answers then drops on start".
    # Only bites when there are 2+ params (i.e. a caller name alongside the agent),
    # which is why single-param calls looked fine. escape() turns & → &amp;.
    ws_url_xml = _xml_escape(ws_url)
    xml = f'''<?xml version="1.0" encoding="UTF-8"?>
<Response>
  <Stream bidirectional="true" audioTrack="inbound" streamTimeout="7200" keepCallAlive="true" contentType="audio/x-l16;rate=16000">
    {ws_url_xml}
  </Stream>
</Response>'''

    return Response(content=xml, media_type="application/xml")


def _swap_pcm16_endian(audio: bytes) -> bytes:
    # ☎️ Vobiz documents L16 as network byte order (big-endian). Deepgram's
    # linear16 path uses the usual little-endian PCM. Swap in pairs.
    if len(audio) < 2:
        return audio
    even_len = len(audio) - (len(audio) % 2)
    swapped = bytearray(even_len)
    swapped[0::2] = audio[1:even_len:2]
    swapped[1::2] = audio[0:even_len:2]
    if even_len != len(audio):
        swapped.extend(audio[even_len:])
    return bytes(swapped)


def _call_openai_compatible_once(messages: list[dict]) -> str:
    # 🤖 Tiny direct OpenAI-compatible call for the Vobiz telephony bridge. The
    # browser demo still uses Pipecat; this keeps the phone spike self-contained.
    url = (LLM_BASE_URL or "https://api.openai.com/v1").rstrip("/") + "/chat/completions"
    body = json.dumps(
        {
            "model": LLM_MODEL,
            "messages": messages,
            "max_tokens": 40,
            "temperature": 0.4,
        }
    ).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=body,
        method="POST",
        headers={
            "Authorization": f"Bearer {LLM_API_KEY}",
            "Content-Type": "application/json",
            # 🛂 Groq/Cloudflare returns 403 error 1010 to Python's default
            # urllib User-Agent. A boring explicit UA keeps the direct phone
            # bridge on the happy path, same as normal SDK/browser clients.
            "User-Agent": "pekvoice/1.0",
        },
    )
    with urllib.request.urlopen(req, timeout=20) as response:
        data = json.loads(response.read().decode("utf-8"))
    return (data["choices"][0]["message"]["content"] or "Okay.").strip()


async def _deepgram_speak_once_for_vobiz(text: str) -> bytes:
    # 🗣️ One-shot Deepgram Speak websocket for phone responses. Returns linear16
    # little-endian PCM; caller converts to Vobiz's big-endian L16 before send.
    queue: asyncio.Queue[bytes | str | None] = asyncio.Queue()
    flushed_marker = "__flushed__"
    connection = DeepgramClient(DEEPGRAM_API_KEY).speak.asyncwebsocket.v("1")

    async def on_audio(_conn, *_args, data: bytes = b"", **_kwargs):
        await queue.put(data)

    async def on_flushed(_conn, *_args, **_kwargs):
        await queue.put(flushed_marker)

    async def on_close(_conn, *_args, **_kwargs):
        await queue.put(None)

    async def on_error(_conn, *_args, error=None, **_kwargs):
        logger.warning(f"[vobiz] tts error: {error}")
        await queue.put(None)

    connection.on(SpeakWebSocketEvents.AudioData, on_audio)
    connection.on(SpeakWebSocketEvents.Flushed, on_flushed)
    connection.on(SpeakWebSocketEvents.Close, on_close)
    connection.on(SpeakWebSocketEvents.Error, on_error)

    options = SpeakWSOptions(model=VOICE, encoding="linear16", sample_rate=16000)
    if not await connection.start(options):
        raise RuntimeError("Deepgram Speak websocket failed to start")

    try:
        await connection.send_text(text)
        await connection.flush()
        audio = bytearray()
        flush_seen = False
        while True:
            timeout = 0.25 if flush_seen else 10
            try:
                item = await asyncio.wait_for(queue.get(), timeout=timeout)
            except asyncio.TimeoutError:
                if flush_seen:
                    break
                raise
            if item == flushed_marker:
                flush_seen = True
                continue
            if item is None:
                break
            audio.extend(item)
        # Short tail avoids clipped phrase endings on PSTN playback.
        audio.extend(b"\x00\x00" * int(16000 * 0.12))
        return bytes(audio)
    finally:
        try:
            await connection.finish()
        except Exception:
            pass


def _pcm16_sample_to_mulaw(sample: int) -> int:
    # 📞 G.711 μ-law encoder. Vobiz's docs call this the telephony-native path
    # for playAudio: 8kHz, 8-bit companded, 160 bytes per 20ms frame.
    bias = 0x84
    clip = 32635
    sign = 0x80 if sample < 0 else 0
    if sample < 0:
        sample = -sample
    sample = min(sample, clip) + bias

    exponent = 7
    mask = 0x4000
    while exponent > 0 and not (sample & mask):
        exponent -= 1
        mask >>= 1
    mantissa = (sample >> (exponent + 3)) & 0x0F
    return (~(sign | (exponent << 4) | mantissa)) & 0xFF


def _pcm16le_16k_to_mulaw_8k(pcm16_little: bytes) -> bytes:
    # 🪄 Downsample 16kHz linear PCM to 8kHz by taking every other sample, then
    # μ-law encode. Simple, fast, and plenty good enough for the phone spike.
    out = bytearray()
    sample_count = len(pcm16_little) // 2
    for sample_index in range(0, sample_count, 2):
        sample = struct.unpack_from("<h", pcm16_little, sample_index * 2)[0]
        out.append(_pcm16_sample_to_mulaw(sample))
    return bytes(out)


async def _send_vobiz_play_audio(websocket: WebSocket, pcm16_little: bytes):
    # Vobiz rejected our linear16 playAudio payload with `incorrectPayload`.
    # Follow the docs' telephony-native example instead: audio/x-mulaw @ 8000Hz,
    # 160 bytes per 20ms chunk. ☎️
    mulaw = _pcm16le_16k_to_mulaw_8k(pcm16_little)
    chunk_bytes = 160
    frames_sent = 0
    for i in range(0, len(mulaw), chunk_bytes):
        chunk = mulaw[i : i + chunk_bytes]
        if not chunk:
            continue
        payload = base64.b64encode(chunk).decode("ascii")
        await websocket.send_text(
            json.dumps(
                {
                    "event": "playAudio",
                    "media": {
                        "contentType": "audio/x-mulaw",
                        "sampleRate": 8000,
                        "payload": payload,
                    },
                }
            )
        )
        frames_sent += 1
        await asyncio.sleep(0.02)
    logger.info(f"[vobiz] playAudio mulaw frames_sent={frames_sent} bytes={len(mulaw)}")


@app.websocket("/vobiz/ws")
async def vobiz_ws(websocket: WebSocket):
    # ☎️ Vobiz phone calls now enter the same shared Pipecat voice core as the
    # browser. The endpoint still receives Vobiz JSON, but `VobizTransport` is
    # the only Vobiz-specific code in the path:
    #
    # ```text
    # Vobiz JSON media → VobizTransport → Pipecat STT/LLM/TTS → VobizTransport → playAudio
    # ```
    #
    # No direct transcript queue. No direct LLM call. No direct TTS helper.
    # Pipecat is the conductor; Vobiz is just another instrument. 🎻
    client = f"{websocket.client.host}:{websocket.client.port}" if websocket.client else "unknown"
    agent_slug = websocket.query_params.get("agent")
    agent = get_agent(agent_slug)
    # 🧑‍🤝‍🧑 Stamp the caller name into a per-call copy of the agent BEFORE we build the
    # pipeline, so the {caller_name} placeholder is gone by the time the greeting and
    # system prompt are read. The shared AGENTS registry is left untouched.
    caller_name = websocket.query_params.get("name")
    agent = fill_caller_name(agent, caller_name)
    lang = "hi" if websocket.query_params.get("lang") == "hi" else "en"
    logger.info(
        f"[vobiz] inbound phone websocket remote={client} mode=pipecat agent={agent['name']} "
        f"slug={agent_slug or DEFAULT_AGENT_SLUG} lang={lang} caller_name={(caller_name or '').strip() or '∅'}"
    )

    asyncio.create_task(run_connectivity_preflight(f"vobiz-connected:{client}"))

    task, tts, transport = build_vobiz_pipeline_task(websocket, agent, lang)
    runner = PipelineRunner(handle_sigint=False)

    # ⏱️ 90-second hard safety cap. Race the running pipeline against a timer; if
    # the timer wins first, the agent SPEAKS a time-limit line, lets it drain, then
    # the call is hung up (Vobiz DELETE on teardown). If the pipeline ends first
    # (caller hung up, or the LLM's end_call already wrapped up), we cancel the timer.
    cap_message = PEKVOICE_VOBIZ_CAP_MESSAGE_HI if lang == "hi" else PEKVOICE_VOBIZ_CAP_MESSAGE
    runner_task = asyncio.create_task(runner.run(task))
    cap_timer_task = asyncio.create_task(asyncio.sleep(PEKVOICE_VOBIZ_HANGUP_SECONDS))

    try:
        done, _pending = await asyncio.wait(
            {runner_task, cap_timer_task},
            return_when=asyncio.FIRST_COMPLETED,
        )
        if cap_timer_task in done and not runner_task.done():
            # 🛡️ Hit the cap while the call is still live → announce, then hang up.
            logger.warning(
                f"[vobiz] ⏱️ {PEKVOICE_VOBIZ_HANGUP_SECONDS}s call cap reached remote={client} "
                f"call_id={transport._state.call_id} — speaking cap line + hanging up"
            )
            # 🗣️→☎️ Speak the cap line, block until it's fully on the wire, then
            # drop the carrier leg ourselves — authoritatively and immediately. We
            # deliberately DON'T do a graceful stop_when_done()+drain here: if the
            # caller is talking over the cap line, the LLM is mid-reply, and a
            # graceful drain waits out that whole turn (~10s) before the EndFrame
            # lands. The Vobiz DELETE ends the PSTN leg right now; cancelling the
            # runner tears the pipeline down behind it. (We have the call_id in hand,
            # so we don't need teardown's on_hangup to do the DELETE — it's idempotent
            # anyway, so a duplicate from teardown is a harmless no-op.)
            try:
                out = transport.output()
                if hasattr(out, "_protect_farewell"):
                    out._protect_farewell = True  # 🛡️ keep the cap line from being barged out
                await task.queue_frame(TTSSpeakFrame(cap_message))
                try:
                    # A cap/farewell line is always short — 12s is a generous ceiling.
                    await out.wait_until_spoken(max_total=12.0)
                except Exception as e:
                    logger.warning(f"[vobiz] cap drain wait failed remote={client}: {e}")
                await hang_up_vobiz_call(transport._state.call_id, reason="duration-cap")
            except Exception as e:
                logger.warning(f"[vobiz] cap hangup failed remote={client}: {e}")
            # 🪦 Pipeline's job is done — tear it down (don't wait out any in-flight turn).
            runner_task.cancel()
            try:
                await runner_task
            except (asyncio.CancelledError, Exception):
                pass
        elif runner_task in done:
            # 🏁 Pipeline finished first (caller/LLM ended the call) — surface real errors.
            exc = runner_task.exception()
            if exc:
                logger.warning(f"[vobiz] Pipecat pipeline ended with exception remote={client}: {exc}")
    except Exception as e:
        logger.warning(f"[vobiz] Pipecat pipeline ended with exception remote={client}: {e}")
    finally:
        # Stop the loser of the race, whichever it is.
        for t in (runner_task, cap_timer_task):
            if not t.done():
                t.cancel()
        # 🧟 An idle-timeout teardown can leave the streaming TTS service reconnecting
        # to its provider forever; force it dead before we declare the call over.
        await kill_tts_reconnect_loop(tts)
        logger.info(f"[vobiz] route finished remote={client}")


@app.websocket("/ws")
@app.websocket("/agents/{route_agent_slug}/ws")
async def voice_ws(websocket: WebSocket, route_agent_slug: str | None = None):
    client = f"{websocket.client.host}:{websocket.client.port}" if websocket.client else "unknown"
    client_ip = websocket.client.host if websocket.client else "unknown"

    async with ACTIVE_CALLS_LOCK:
        now = time.monotonic()
        attempts = CONNECT_ATTEMPTS_BY_CLIENT[client_ip]
        while attempts and now - attempts[0] > CONNECT_RATE_WINDOW_SECONDS:
            attempts.popleft()

        if len(ACTIVE_CALLS_BY_CLIENT) >= MAX_ACTIVE_CALLS:
            await websocket.accept()
            logger.warning(
                f"🛡️ websocket rejected remote={client} reason=max_active_calls "
                f"active={len(ACTIVE_CALLS_BY_CLIENT)} limit={MAX_ACTIVE_CALLS} retry_after={QUOTA_RETRY_AFTER_SECONDS}s"
            )
            await websocket.close(code=1013, reason=f"Quota full. Please wait {QUOTA_RETRY_AFTER_SECONDS} seconds.")
            return

        if len(attempts) >= MAX_CONNECTS_PER_MINUTE:
            await websocket.accept()
            logger.warning(
                f"🛡️ websocket rejected remote={client} reason=connect_rate_limit "
                f"attempts={len(attempts)} window={CONNECT_RATE_WINDOW_SECONDS}s"
            )
            await websocket.close(code=1013, reason="Rate limited")
            return

        attempts.append(now)
        ACTIVE_CALLS_BY_CLIENT[client] = now

    await websocket.accept()
    logger.info(
        f"🟢 client connected remote={client} active_calls={len(ACTIVE_CALLS_BY_CLIENT)}/{MAX_ACTIVE_CALLS} "
        f"connects_last_minute={len(CONNECT_ATTEMPTS_BY_CLIENT[client_ip])}/{MAX_CONNECTS_PER_MINUTE} "
        f"max_call_seconds={MAX_CALL_SECONDS}"
    )

    # 🩺 If Deepgram is unreachable, the rest of the pipeline can still receive
    # mic frames and VAD events, which is confusing from the browser. Use the
    # cached probe so repeated connects don't hammer Deepgram. 🛡️
    asyncio.create_task(run_connectivity_preflight(f"client-connected:{client}"))

    # 🎭 Which demo agent? Dynamic /agents/<slug>/ws passes the slug via the route;
    # legacy routes still pass ?agent=<slug>. Unknown/missing → default.
    agent_slug = route_agent_slug or websocket.query_params.get("agent")
    agent = get_agent(agent_slug)
    # 🇮🇳 Language: the हिंदी button connects with ?lang=hi. Anything but "hi" → English.
    lang = "hi" if websocket.query_params.get("lang") == "hi" else "en"
    logger.info(f"🎭 browser call → agent={agent['name']} (slug={agent_slug or DEFAULT_AGENT_SLUG}) lang={lang}")

    task, tts = build_browser_pipeline_task(websocket, agent, lang)

    # 👋 No auto-greeting for now: the prototype starts listening immediately,
    # and the first user utterance kicks off the STT → LLM → TTS loop.
    runner = PipelineRunner(handle_sigint=False)

    async def watch_browser_disconnect():
        # 🧹 FastAPI/Pipecat can take a moment to unwind after a browser refresh.
        # Watch the websocket state directly so quota slots are released quickly
        # instead of waiting for the 3-minute safety timeout. Sleepy on-call
        # future-us says thanks. 😴
        while True:
            await asyncio.sleep(1)
            if websocket.client_state != WebSocketState.CONNECTED:
                logger.info(f"🧹 browser websocket no longer connected remote={client}; releasing call slot")
                return

    runner_task = asyncio.create_task(runner.run(task))
    disconnect_watch_task = asyncio.create_task(watch_browser_disconnect())
    call_timeout_task = asyncio.create_task(asyncio.sleep(MAX_CALL_SECONDS))

    try:
        done, pending = await asyncio.wait(
            {runner_task, disconnect_watch_task, call_timeout_task},
            return_when=asyncio.FIRST_COMPLETED,
        )
        if call_timeout_task in done:
            logger.warning(f"🛡️ call duration limit reached remote={client} limit={MAX_CALL_SECONDS}s")
            try:
                await websocket.close(code=4008, reason="Rate limit reached. Please check again in some time.")
            except Exception:
                pass
        elif disconnect_watch_task in done:
            logger.info(f"🔴 browser disconnected remote={client}")
        elif runner_task in done:
            # Surface unexpected pipeline exceptions in logs, but normal close is fine.
            exc = runner_task.exception()
            if exc:
                logger.warning(f"🎙️ pipeline ended with exception remote={client}: {exc}")
    finally:
        for task_to_cancel in (runner_task, disconnect_watch_task, call_timeout_task):
            if not task_to_cancel.done():
                task_to_cancel.cancel()
        # 🧟 Cancelling the runner task abruptly can orphan the TTS service's receive
        # loop (it reconnects to the provider forever). Force-disconnect it here too.
        await kill_tts_reconnect_loop(tts)
        async with ACTIVE_CALLS_LOCK:
            ACTIVE_CALLS_BY_CLIENT.pop(client, None)
        logger.info(f"🔴 client disconnected remote={client} active_calls={len(ACTIVE_CALLS_BY_CLIENT)}/{MAX_ACTIVE_CALLS}")


if __name__ == "__main__":
    import uvicorn

    # 🕰️ Keep *every* line human-time-aligned. Loguru already prefixes app logs
    # with HH:MM:SS.mmm; this makes uvicorn/access logs do the same instead of
    # plain "INFO:" lines that are awkward to correlate during call reviews.
    uvicorn_log_config = {
        "version": 1,
        "disable_existing_loggers": False,
        "formatters": {
            "default": {
                "format": "%(asctime)s.%(msecs)03d | %(levelname)s | %(message)s",
                "datefmt": "%H:%M:%S",
            },
            "access": {
                # 🧯 Uvicorn's access logger passes client/request/status as
                # positional args on this version, not as `client_addr` fields.
                # Using those field names made every tiny `/mark-client-silence`
                # POST explode into a giant traceback right in the realtime audio
                # process — hello crackles/stutters. `%(message)s` lets Uvicorn
                # render the line the boring, safe way.
                "format": "%(asctime)s.%(msecs)03d | %(levelname)s | %(message)s",
                "datefmt": "%H:%M:%S",
            }
        },
        "handlers": {
            "default": {"class": "logging.StreamHandler", "formatter": "default", "stream": "ext://sys.stderr"},
            "access": {"class": "logging.StreamHandler", "formatter": "access", "stream": "ext://sys.stderr"},
        },
        "loggers": {
            "uvicorn": {"handlers": ["default"], "level": "INFO", "propagate": False},
            "uvicorn.error": {"handlers": ["default"], "level": "INFO", "propagate": False},
            "uvicorn.access": {"handlers": ["access"], "level": "INFO", "propagate": False},
        },
    }

    logger.info("🎙️ pekvoice v0 listening on :{}/ws".format(PORT))
    logger.info(f"🤖 configured OpenAI LLM model: {LLM_MODEL}")
    uvicorn.run(app, host="0.0.0.0", port=PORT, log_config=uvicorn_log_config)
