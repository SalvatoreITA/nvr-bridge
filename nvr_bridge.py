#!/usr/bin/env python3
"""
nvr-bridge - Fase 1 (spia)
Riceve le email dell'NVR via SMTP, le salva, e pubblica su MQTT (discovery HA).

Salvatore Lentini · DomHouse.it
"""
import json
import logging
import os
import signal
import socket
import sys
import threading
import time
from datetime import datetime, timezone
from email import message_from_bytes, policy
from pathlib import Path

import paho.mqtt.client as mqtt
from aiosmtpd.controller import Controller
from aiosmtpd.smtp import SMTP, AuthResult


# ---------------------------------------------------------------- config
def env(key, default=None):
    return os.environ.get(key, default)


MQTT_HOST = env("MQTT_HOST", "192.168.1.246")
MQTT_PORT = int(env("MQTT_PORT", "1883"))
MQTT_USER = env("MQTT_USER", "")
MQTT_PASS = env("MQTT_PASS", "")

NVR_HOST = env("NVR_HOST", "192.168.1.45")
NVR_PORT = int(env("NVR_PORT", "8080"))

SMTP_PORT = int(env("SMTP_PORT", "25"))
ALLOWED_IPS = [i.strip() for i in env("ALLOWED_IPS", "192.168.1.45,127.0.0.1").split(",") if i.strip()]

HEARTBEAT_TIMEOUT = int(env("HEARTBEAT_TIMEOUT_MIN", "75")) * 60
CHECK_INTERVAL = int(env("CHECK_INTERVAL_SEC", "60"))

DATA_DIR = Path(env("DATA_DIR", "/var/lib/nvr-bridge"))
SPY_MODE = env("SPY_MODE", "1") == "1"
SPOOL_MAX = int(env("SPOOL_MAX", "200"))

VERSION = "0.1.1-spia"
BASE = "nvr_bridge"
DISC = "homeassistant"
DEV_ID = "nvr_domhouse"
DEVICE = {
    "identifiers": [DEV_ID],
    "name": "NVR DomHouse",
    "manufacturer": "Herospeed",
    "model": "NVR 16 canali",
    "sw_version": f"nvr-bridge {VERSION}",
    "configuration_url": f"http://{NVR_HOST}:{NVR_PORT}",
}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    stream=sys.stdout,
)
log = logging.getLogger("nvr-bridge")

SPOOL = DATA_DIR / "spool"
SNAP = DATA_DIR / "snapshots"
STATE_FILE = DATA_DIR / "state.json"
for d in (DATA_DIR, SPOOL, SNAP):
    d.mkdir(parents=True, exist_ok=True)


# ---------------------------------------------------------------- stato persistente
class State:
    def __init__(self):
        self.lock = threading.Lock()
        self.last_email = 0.0
        self.count = 0
        self.last_event = None
        try:
            data = json.loads(STATE_FILE.read_text())
            self.last_email = float(data.get("last_email", 0))
            self.count = int(data.get("count", 0))
            self.last_event = data.get("last_event")
        except Exception:
            pass

    def save(self):
        tmp = STATE_FILE.with_suffix(".tmp")
        tmp.write_text(json.dumps({
            "last_email": self.last_email,
            "count": self.count,
            "last_event": self.last_event,
        }))
        tmp.replace(STATE_FILE)


state = State()


def iso(ts):
    return datetime.fromtimestamp(ts, timezone.utc).isoformat()


# ---------------------------------------------------------------- MQTT
client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="nvr-bridge")
if MQTT_USER:
    client.username_pw_set(MQTT_USER, MQTT_PASS)
client.will_set(f"{BASE}/status", "offline", qos=1, retain=True)
client.reconnect_delay_set(1, 60)


def pub(topic, payload, retain=True):
    if isinstance(payload, (dict, list)):
        payload = json.dumps(payload, ensure_ascii=False)
    client.publish(topic, payload, qos=1, retain=retain)


def discovery():
    common = {
        "device": DEVICE,
        "availability_topic": f"{BASE}/status",
    }
    entities = [
        ("binary_sensor", "raggiungibile", {
            "name": "Raggiungibile",
            "device_class": "connectivity",
            "state_topic": f"{BASE}/raggiungibile",
        }),
        ("binary_sensor", "heartbeat", {
            "name": "Heartbeat email",
            "device_class": "connectivity",
            "state_topic": f"{BASE}/heartbeat",
        }),
        ("sensor", "ultima_email", {
            "name": "Ultima email",
            "device_class": "timestamp",
            "state_topic": f"{BASE}/ultima_email",
        }),
        ("sensor", "ultimo_evento", {
            "name": "Ultimo evento",
            "icon": "mdi:email-alert-outline",
            "state_topic": f"{BASE}/ultimo_evento/state",
            "json_attributes_topic": f"{BASE}/ultimo_evento/attr",
        }),
        ("sensor", "email_ricevute", {
            "name": "Email ricevute",
            "icon": "mdi:counter",
            "state_class": "total_increasing",
            "state_topic": f"{BASE}/email_ricevute",
        }),
        ("image", "ultimo_snapshot", {
            "name": "Ultimo snapshot",
            "image_topic": f"{BASE}/snapshot",
            "content_type": "image/jpeg",
        }),
    ]
    for component, oid, cfg in entities:
        cfg = {**common, **cfg, "unique_id": f"{DEV_ID}_{oid}", "object_id": f"nvr_{oid}"}
        pub(f"{DISC}/{component}/{DEV_ID}/{oid}/config", cfg)


def publish_states():
    with state.lock:
        pub(f"{BASE}/email_ricevute", str(state.count))
        if state.last_email:
            pub(f"{BASE}/ultima_email", iso(state.last_email))
        if state.last_event:
            pub(f"{BASE}/ultimo_evento/state", state.last_event.get("stato", "")[:250])
            pub(f"{BASE}/ultimo_evento/attr", state.last_event)
    snap = SNAP / "ultimo.jpg"
    if snap.exists():
        pub(f"{BASE}/snapshot", snap.read_bytes())


def on_connect(cl, userdata, flags, reason_code, properties):
    if reason_code.is_failure:
        log.error("MQTT connessione rifiutata: %s", reason_code)
        return
    log.info("MQTT connesso a %s:%s", MQTT_HOST, MQTT_PORT)
    cl.subscribe(f"{DISC}/status")
    pub(f"{BASE}/status", "online")
    discovery()
    publish_states()


def on_message(cl, userdata, msg):
    if msg.topic == f"{DISC}/status" and msg.payload == b"online":
        log.info("Home Assistant riavviato: ripubblico discovery")
        discovery()
        publish_states()


client.on_connect = on_connect
client.on_message = on_message


# ---------------------------------------------------------------- parsing email
def part_text(part):
    payload = part.get_payload(decode=True) or b""
    charset = part.get_content_charset() or "utf-8"
    try:
        return payload.decode(charset, errors="replace")
    except LookupError:
        return payload.decode("utf-8", errors="replace")


def prune_spool():
    files = sorted(SPOOL.iterdir(), key=lambda p: p.stat().st_mtime)
    excess = len(files) - SPOOL_MAX * 2  # .eml + .txt per email
    for f in files[:max(excess, 0)]:
        try:
            f.unlink()
        except OSError:
            pass


def process(raw, peer, mail_from, rcpt_tos):
    now = time.time()
    stamp = datetime.now().strftime("%Y%m%d-%H%M%S")
    msg = message_from_bytes(raw, policy=policy.default)
    subject = str(msg.get("Subject", "") or "")

    body, images = "", []
    for part in msg.walk():
        if part.is_multipart():
            continue
        ctype = part.get_content_type()
        fname = part.get_filename()
        if ctype.startswith("image/") or (fname and fname.lower().endswith((".jpg", ".jpeg"))):
            data = part.get_payload(decode=True)
            if data:
                images.append((fname or "snapshot.jpg", data))
        elif ctype == "text/plain" and not fname:
            body += part_text(part)
        elif ctype == "text/html" and not fname and not body:
            import re
            body = re.sub(r"<[^>]+>", " ", part_text(part))

    body = body.strip()
    first_line = next((l.strip() for l in body.splitlines() if l.strip()), "") or subject or "email senza testo"

    if SPY_MODE:
        (SPOOL / f"{stamp}.eml").write_bytes(raw)
        (SPOOL / f"{stamp}.txt").write_text(
            f"Da IP:     {peer}\nMittente:  {mail_from}\nDest.:     {', '.join(rcpt_tos)}\n"
            f"Oggetto:   {subject}\nAllegati:  {[n for n, _ in images]}\n"
            f"{'-' * 60}\n{body}\n"
        )
        prune_spool()

    if images:
        name, data = images[0]
        tmp = SNAP / "ultimo.tmp"
        tmp.write_bytes(data)
        tmp.replace(SNAP / "ultimo.jpg")
        pub(f"{BASE}/snapshot", data)

    event = {
        "stato": first_line[:250],
        "oggetto": subject,
        "testo": body[:2000],
        "mittente": mail_from,
        "ip": peer,
        "allegati": [n for n, _ in images],
        "ricevuta": iso(now),
    }
    with state.lock:
        state.last_email = now
        state.count += 1
        state.last_event = event
        state.save()

    pub(f"{BASE}/ultima_email", iso(now))
    pub(f"{BASE}/email_ricevute", str(state.count))
    pub(f"{BASE}/ultimo_evento/state", event["stato"])
    pub(f"{BASE}/ultimo_evento/attr", event)
    pub(f"{BASE}/heartbeat", "ON")
    log.info("Email da %s | oggetto=%r | allegati=%d | testo=%r",
             peer, subject, len(images), first_line[:120])


# ---------------------------------------------------------------- SMTP
def auth_all(server, session, envelope, mechanism, auth_data):
    # L'NVR manda utente/password: accettiamo tutto (filtro per IP in handle_DATA)
    return AuthResult(success=True)


class NvrSMTP(SMTP):
    """
    SMTP tollerante per firmware NVR vecchi.
    L'NVR Herospeed manda 'HELO' (non EHLO) e poi 'AUTH LOGIN':
    aiosmtpd rifiuta AUTH dopo HELO (503), quindi gestiamo AUTH a mano
    accettando qualsiasi utente/password (anche vuoti).
    """

    async def _auth_line(self, prompt_b64):
        await self.push(f"334 {prompt_b64}")
        line = await self._reader.readline()
        return line.strip()

    async def smtp_AUTH(self, arg):
        parts = (arg or "").split()
        mech = parts[0].upper() if parts else ""
        try:
            if mech == "LOGIN":
                if len(parts) < 2:
                    await self._auth_line("VXNlcm5hbWU6")   # "Username:"
                await self._auth_line("UGFzc3dvcmQ6")       # "Password:"
            elif mech == "PLAIN":
                if len(parts) < 2:
                    await self._auth_line("")
            else:
                await self.push("504 5.5.4 Unrecognized authentication type")
                return
        except Exception:
            return
        self.session.authenticated = True
        await self.push("235 2.7.0 Authentication successful")


class NvrController(Controller):
    def factory(self):
        return NvrSMTP(self.handler, **self.SMTP_kwargs)


class Handler:
    async def handle_DATA(self, server, session, envelope):
        peer = session.peer[0] if session.peer else "?"
        if ALLOWED_IPS and peer not in ALLOWED_IPS:
            log.warning("Email rifiutata da IP non autorizzato: %s", peer)
            return "550 Not allowed"
        try:
            process(envelope.original_content or envelope.content, peer,
                    envelope.mail_from, envelope.rcpt_tos)
        except Exception:
            log.exception("Errore elaborando l'email")
        # sempre 250: evita che l'NVR ritenti a raffica
        return "250 OK"


# ---------------------------------------------------------------- monitor
def tcp_check(host, port, timeout=3):
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


stop = threading.Event()


def shutdown(*_):
    log.info("Arresto...")
    stop.set()


def main():
    signal.signal(signal.SIGTERM, shutdown)
    signal.signal(signal.SIGINT, shutdown)

    log.info("nvr-bridge %s | SMTP :%d | NVR %s:%d | MQTT %s | spia=%s",
             VERSION, SMTP_PORT, NVR_HOST, NVR_PORT, MQTT_HOST, SPY_MODE)

    client.connect_async(MQTT_HOST, MQTT_PORT, keepalive=60)
    client.loop_start()

    smtp = NvrController(
        Handler(),
        hostname="0.0.0.0",
        port=SMTP_PORT,
        server_hostname="nvr-bridge",
        authenticator=auth_all,
        auth_required=False,
        auth_require_tls=False,
        data_size_limit=20 * 1024 * 1024,
    )
    smtp.start()
    log.info("Server SMTP in ascolto sulla porta %d", SMTP_PORT)

    last_reach = None
    while not stop.is_set():
        reach = tcp_check(NVR_HOST, NVR_PORT)
        if reach != last_reach:
            log.info("NVR %s", "raggiungibile" if reach else "NON raggiungibile")
            last_reach = reach
        pub(f"{BASE}/raggiungibile", "ON" if reach else "OFF")

        with state.lock:
            alive = bool(state.last_email) and (time.time() - state.last_email) < HEARTBEAT_TIMEOUT
        pub(f"{BASE}/heartbeat", "ON" if alive else "OFF")

        stop.wait(CHECK_INTERVAL)

    smtp.stop()
    pub(f"{BASE}/status", "offline")
    time.sleep(0.5)
    client.loop_stop()
    client.disconnect()


if __name__ == "__main__":
    main()
