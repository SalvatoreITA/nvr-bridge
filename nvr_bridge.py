#!/usr/bin/env python3
"""
nvr-bridge 0.2
Riceve le email dell'NVR (Herospeed/Longse) via SMTP, le interpreta
e pubblica tutto su MQTT con discovery per Home Assistant.

Salvatore Lentini · DomHouse.it
"""
import json
import logging
import os
import re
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

VERSION = "0.2.2"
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

# Tipi di evento riconosciuti
EVENT_TYPES = [
    "test", "heartbeat", "no_disk", "disk_error", "disk_full",
    "rete", "ip_conflict", "video_loss", "movimento", "sconosciuto",
]
EVENT_LABELS = {
    "test": "Mail di test",
    "heartbeat": "Heartbeat (mail automatica)",
    "no_disk": "Disco assente",
    "disk_error": "Errore disco",
    "disk_full": "Disco pieno",
    "rete": "Rete interrotta",
    "ip_conflict": "Conflitto IP",
    "video_loss": "Perdita video",
    "movimento": "Movimento",
    "sconosciuto": "Evento sconosciuto",
}
DISK_EVENTS = {"no_disk", "disk_error", "disk_full"}
NET_EVENTS = {"rete", "ip_conflict"}
ALARM_EVENTS = DISK_EVENTS | NET_EVENTS | {"video_loss", "sconosciuto"}

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    stream=sys.stdout,
)
logging.getLogger("mail.log").setLevel(logging.WARNING)   # zittisce il dialogo SMTP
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
        self.last_alarm = None
        self.disk_problem = False
        self.net_problem = False
        try:
            data = json.loads(STATE_FILE.read_text())
            self.last_email = float(data.get("last_email", 0))
            self.count = int(data.get("count", 0))
            self.last_event = data.get("last_event")
            self.last_alarm = data.get("last_alarm")
            self.disk_problem = bool(data.get("disk_problem", False))
            self.net_problem = bool(data.get("net_problem", False))
        except Exception:
            pass

    def save(self):
        tmp = STATE_FILE.with_suffix(".tmp")
        tmp.write_text(json.dumps({
            "last_email": self.last_email,
            "count": self.count,
            "last_event": self.last_event,
            "last_alarm": self.last_alarm,
            "disk_problem": self.disk_problem,
            "net_problem": self.net_problem,
        }, ensure_ascii=False))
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

RESET_TOPIC = f"{BASE}/reset_allarmi/set"


def pub(topic, payload, retain=True):
    if isinstance(payload, (dict, list)):
        payload = json.dumps(payload, ensure_ascii=False)
    client.publish(topic, payload, qos=1, retain=retain)


def onoff(v):
    return "ON" if v else "OFF"


def discovery():
    common = {"device": DEVICE, "availability_topic": f"{BASE}/status"}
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
        ("binary_sensor", "problema_disco", {
            "name": "Problema disco",
            "device_class": "problem",
            "icon": "mdi:harddisk-remove",
            "state_topic": f"{BASE}/problema_disco",
        }),
        ("binary_sensor", "problema_rete", {
            "name": "Problema rete",
            "device_class": "problem",
            "icon": "mdi:lan-disconnect",
            "state_topic": f"{BASE}/problema_rete",
        }),
        ("button", "reset_allarmi", {
            "name": "Reset allarmi",
            "icon": "mdi:restore-alert",
            "command_topic": RESET_TOPIC,
            "payload_press": "PRESS",
        }),
        ("event", "evento", {
            "name": "Evento",
            "icon": "mdi:email-alert-outline",
            "state_topic": f"{BASE}/evento",
            "event_types": EVENT_TYPES,
        }),
        ("sensor", "ultimo_evento", {
            "name": "Ultimo evento",
            "icon": "mdi:email-outline",
            "state_topic": f"{BASE}/ultimo_evento/state",
            "json_attributes_topic": f"{BASE}/ultimo_evento/attr",
        }),
        ("sensor", "ultimo_allarme", {
            "name": "Ultimo allarme",
            "icon": "mdi:alert-outline",
            "state_topic": f"{BASE}/ultimo_allarme/state",
            "json_attributes_topic": f"{BASE}/ultimo_allarme/attr",
        }),
        ("sensor", "ultima_email", {
            "name": "Ultima email",
            "device_class": "timestamp",
            "state_topic": f"{BASE}/ultima_email",
        }),
        ("sensor", "email_ricevute", {
            "name": "Email ricevute",
            "icon": "mdi:counter",
            "state_class": "total_increasing",
            "entity_category": "diagnostic",
            "state_topic": f"{BASE}/email_ricevute",
        }),
        ("image", "ultimo_snapshot", {
            "name": "Ultimo snapshot",
            "image_topic": f"{BASE}/snapshot",
            "content_type": "image/jpeg",
        }),
    ]
    for component, oid, cfg in entities:
        # default_entity_id sostituisce object_id (deprecato/rimosso nelle versioni recenti di HA)
        cfg = {**common, **cfg, "unique_id": f"{DEV_ID}_{oid}",
               "default_entity_id": f"{component}.nvr_{oid}"}
        pub(f"{DISC}/{component}/{DEV_ID}/{oid}/config", cfg)


def publish_states():
    with state.lock:
        pub(f"{BASE}/email_ricevute", str(state.count))
        pub(f"{BASE}/problema_disco", onoff(state.disk_problem))
        pub(f"{BASE}/problema_rete", onoff(state.net_problem))
        if state.last_email:
            pub(f"{BASE}/ultima_email", iso(state.last_email))
        if state.last_event:
            # compatibile anche con lo state.json della 0.1 (campo "stato")
            testo = state.last_event.get("messaggio") or state.last_event.get("stato") or ""
            pub(f"{BASE}/ultimo_evento/state", testo[:250])
            pub(f"{BASE}/ultimo_evento/attr", state.last_event)
        if state.last_alarm:
            pub(f"{BASE}/ultimo_allarme/state", state.last_alarm.get("etichetta", "Allarme"))
            pub(f"{BASE}/ultimo_allarme/attr", state.last_alarm)
        else:
            pub(f"{BASE}/ultimo_allarme/state", "Nessuno")
    snap = SNAP / "ultimo.jpg"
    if snap.exists():
        pub(f"{BASE}/snapshot", snap.read_bytes())


def reset_alarms():
    with state.lock:
        state.disk_problem = False
        state.net_problem = False
        state.save()
    pub(f"{BASE}/problema_disco", "OFF")
    pub(f"{BASE}/problema_rete", "OFF")
    log.info("Allarmi azzerati da Home Assistant")


def on_connect(cl, userdata, flags, reason_code, properties):
    if reason_code.is_failure:
        log.error("MQTT connessione rifiutata: %s", reason_code)
        return
    log.info("MQTT connesso a %s:%s", MQTT_HOST, MQTT_PORT)
    cl.subscribe(f"{DISC}/status")
    cl.subscribe(RESET_TOPIC)
    pub(f"{BASE}/status", "online")
    discovery()
    publish_states()


def on_message(cl, userdata, msg):
    if msg.topic == f"{DISC}/status" and msg.payload == b"online":
        log.info("Home Assistant riavviato: ripubblico discovery")
        discovery()
        publish_states()
    elif msg.topic == RESET_TOPIC:
        reset_alarms()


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


def extract_message(body):
    """
    Formato Herospeed:
        Dear
            This is an auto mail from NVR  Lentini.
        Yours Sincerely,
         send time is:2026-12-14 23:35:09
    """
    send_time = None
    m = re.search(r"send time is:\s*(.+)", body, re.I)
    if m:
        send_time = m.group(1).strip()

    lines = []
    for line in body.splitlines():
        s = " ".join(line.split())
        if not s:
            continue
        low = s.lower()
        if low.startswith("dear"):
            continue
        if low.startswith("yours sincerely") or low.startswith("send time is"):
            break
        lines.append(s)
    message = " ".join(lines).strip()
    return message, send_time


def classify(text):
    t = text.lower()
    if "test mail" in t:
        return "test"
    if "auto mail" in t:
        return "heartbeat"
    if re.search(r"ip\s*conflict", t):
        return "ip_conflict"
    if re.search(r"no\s*(hard\s*)?(disk|hdd)|(disk|hdd)\s*(not\s*(exist|found|detected)|lost|missing)", t):
        return "no_disk"
    if re.search(r"(disk|hdd).{0,20}full|full.{0,20}(disk|hdd)", t):
        return "disk_full"
    if re.search(r"disk|hdd", t):
        return "disk_error"
    if re.search(r"network|disconnect|net\s*(broken|lost)|ethernet|cable", t):
        return "rete"
    if re.search(r"video\s*loss|signal\s*lost", t):
        return "video_loss"
    if re.search(r"motion|alarm|alert", t):
        return "movimento"
    return "sconosciuto"


def channel_of(text):
    m = re.search(r"\b(?:ch(?:annel)?|cam(?:era)?)\s*0*(\d{1,2})\b", text, re.I)
    return int(m.group(1)) if m else None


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
            body = re.sub(r"<[^>]+>", " ", part_text(part))
    body = body.strip()

    message, send_time = extract_message(body)
    if not message:
        message = subject or "Email senza testo"
    etype = classify(message + " " + subject)
    channel = channel_of(message)

    if SPY_MODE:
        (SPOOL / f"{stamp}.eml").write_bytes(raw)
        (SPOOL / f"{stamp}.txt").write_text(
            f"Da IP:     {peer}\nMittente:  {mail_from}\nDest.:     {', '.join(rcpt_tos)}\n"
            f"Oggetto:   {subject}\nTipo:      {etype}\nAllegati:  {[n for n, _ in images]}\n"
            f"{'-' * 60}\n{body}\n"
        )
        prune_spool()

    if images:
        _, data = images[0]
        tmp = SNAP / "ultimo.tmp"
        tmp.write_bytes(data)
        tmp.replace(SNAP / "ultimo.jpg")
        pub(f"{BASE}/snapshot", data)

    event = {
        "tipo": etype,
        "etichetta": EVENT_LABELS[etype],
        "messaggio": message,
        "canale": channel,
        "orario_nvr": send_time,
        "ricevuta": iso(now),
        "oggetto": subject,
        "allegati": [n for n, _ in images],
        "ip": peer,
    }

    with state.lock:
        state.last_email = now
        state.count += 1
        state.last_event = event
        if etype in DISK_EVENTS:
            state.disk_problem = True
        if etype in NET_EVENTS:
            state.net_problem = True
        if etype in ALARM_EVENTS:
            state.last_alarm = event
        state.save()
        disk, net, count = state.disk_problem, state.net_problem, state.count

    pub(f"{BASE}/ultima_email", iso(now))
    pub(f"{BASE}/email_ricevute", str(count))
    pub(f"{BASE}/heartbeat", "ON")
    pub(f"{BASE}/ultimo_evento/state", message[:250])
    pub(f"{BASE}/ultimo_evento/attr", event)
    pub(f"{BASE}/problema_disco", onoff(disk))
    pub(f"{BASE}/problema_rete", onoff(net))
    if etype in ALARM_EVENTS:
        pub(f"{BASE}/ultimo_allarme/state", event["etichetta"])
        pub(f"{BASE}/ultimo_allarme/attr", event)
    # entità "event": non retained, scatta una volta per mail
    pub(f"{BASE}/evento", {"event_type": etype, **event}, retain=False)

    level = logging.WARNING if etype in ALARM_EVENTS else logging.INFO
    log.log(level, "Email da %s | tipo=%s | canale=%s | allegati=%d | %r",
            peer, etype, channel, len(images), message[:120])


# ---------------------------------------------------------------- SMTP
def auth_all(server, session, envelope, mechanism, auth_data):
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

    last_reach, last_alive = None, None
    while not stop.is_set():
        reach = tcp_check(NVR_HOST, NVR_PORT)
        if reach != last_reach:
            log.log(logging.INFO if reach else logging.WARNING,
                    "NVR %s", "raggiungibile" if reach else "NON raggiungibile")
            last_reach = reach
        pub(f"{BASE}/raggiungibile", onoff(reach))

        with state.lock:
            alive = bool(state.last_email) and (time.time() - state.last_email) < HEARTBEAT_TIMEOUT
        if alive != last_alive:
            if last_alive is not None and not alive:
                log.warning("Heartbeat perso: nessuna email da %d min", HEARTBEAT_TIMEOUT // 60)
            last_alive = alive
        pub(f"{BASE}/heartbeat", onoff(alive))

        stop.wait(CHECK_INTERVAL)

    smtp.stop()
    pub(f"{BASE}/status", "offline")
    time.sleep(0.5)
    client.loop_stop()
    client.disconnect()


if __name__ == "__main__":
    main()
