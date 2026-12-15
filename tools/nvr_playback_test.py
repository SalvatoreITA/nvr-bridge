#!/usr/bin/env python3
"""
Test protocollo playback NVR Herospeed (porta TCP 5000).

  python3 nvr_playback_test.py scan
      -> per ogni canale (0..17) dice quanti spezzoni di oggi trova

  python3 nvr_playback_test.py list --ch 5 [--day 2026-12-14]
      -> elenco spezzoni di quel canale/giorno

  python3 nvr_playback_test.py get --ch 5 --at "2026-12-14 08:30" [--sec 30]
      -> scarica N secondi da quell'orario in /root/nvr_test_*.mp4 (o .h264)

Solo libreria standard. Salvatore Lentini · DomHouse.it
"""
import argparse
import shutil
import socket
import struct
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone

NVR = "192.168.1.45"
PORT = 5000
TOKEN = 0xE70F1AA0          # valore fisso visto nella cattura del plugin

CMD_SEARCH = 0x0063
CMD_SEARCH_ITEMS = 0x0066
CMD_SEARCH_END = 0x0067
CMD_OPEN = 0x0165
CMD_SEEK = 0x0265
CMD_PLAY = 0x0365
CMD_INFO = 0x1165
CMD_FRAME = 0x0300


# ---- orari: l'NVR usa l'ora locale "finta UTC" (epoch naive) ----
def to_ts(dt):
    return int(dt.replace(tzinfo=timezone.utc).timestamp())


def from_ts(ts):
    return datetime.fromtimestamp(ts, timezone.utc).replace(tzinfo=None)


# ---- socket ----
def recv_exact(s, n):
    buf = b""
    while len(buf) < n:
        chunk = s.recv(n - len(buf))
        if not chunk:
            raise ConnectionError("connessione chiusa dall'NVR")
        buf += chunk
    return buf


def recv_msg(s):
    hdr = recv_exact(s, 8)
    length, cmd = struct.unpack("<II", hdr)
    body = recv_exact(s, length) if length else b""
    return cmd, body


def send_msg(s, cmd, body):
    s.sendall(struct.pack("<II", len(body), cmd) + body)


# ---- ricerca ----
def search_window(ch, start, end, rec_type=5):
    # campi: inizio, fine, CANALE, tipo registrazione (5 = tutte), token
    body = struct.pack("<IIIII", to_ts(start), to_ts(end), ch, rec_type, TOKEN)
    items = []
    with socket.create_connection((NVR, PORT), timeout=10) as s:
        send_msg(s, CMD_SEARCH | (1 << 16), body)
        while True:
            cmd, b = recv_msg(s)
            c = cmd & 0xFFFF
            if c == CMD_SEARCH_END:
                break
            if c != CMD_SEARCH_ITEMS:
                print(f"  ! risposta inattesa cmd=0x{cmd:x} len={len(b)}")
                break
            for i in range(0, len(b) - 31, 32):
                disk, fileno, rtype, _, seq, ts0, ts1, i0, i1, o0, o1 = struct.unpack_from(
                    "<HHHBBIIIIII", b, i)
                items.append(dict(disk=disk, file=fileno, ch=ch, rtype=rtype, seq=seq,
                                  start=from_ts(ts0), end=from_ts(ts1),
                                  i0=i0, i1=i1))
    return items


def search_day(ch, day):
    t0 = datetime.combine(day, datetime.min.time()) - timedelta(hours=2)
    t_end = datetime.combine(day, datetime.max.time()).replace(microsecond=0)
    items, seen = [], set()
    while t0 < t_end:
        t1 = min(t0 + timedelta(hours=4), t_end)
        for it in search_window(ch, t0, t1):
            key = (it["file"], it["i0"], it["i1"])
            if key not in seen:
                seen.add(key)
                items.append(it)
        t0 = t1
    items.sort(key=lambda x: x["start"])
    return items


def fname(it):
    return f"{it['disk']}_{it['file']}_{it['i0']}_{it['i1']}.h264"


# ---- download ----
def download(it, offset, seconds, out_base):
    name = fname(it).encode()
    h264 = bytearray()
    fps = None
    t_first = None
    seek_ack = offset <= 0
    deadline = time.time() + seconds * 3 + 20
    with socket.create_connection((NVR, PORT), timeout=10) as s:
        send_msg(s, CMD_OPEN, name)
        send_msg(s, CMD_PLAY, struct.pack("<IIII", 0, 0, 0, 0))
        if offset > 0:
            send_msg(s, CMD_SEEK, struct.pack("<IiII", offset, -2, 0, 0))
        send_msg(s, CMD_PLAY, struct.pack("<IIII", 0, 0, 0, 0))
        while time.time() < deadline:
            cmd, b = recv_msg(s)
            if cmd == CMD_INFO and len(b) >= 32:
                fps = struct.unpack_from("<I", b, 16)[0] or None
                w, h = struct.unpack_from("<II", b, 24)
                print(f"  stream: {w}x{h} fps={fps}")
            elif cmd == 0x1265:          # conferma del salto
                seek_ack = True
            elif cmd == CMD_FRAME and len(b) >= 32 and seek_ack:
                typ, dl = struct.unpack_from("<II", b, 0)
                t = struct.unpack_from("<I", b, 16)[0]
                if typ != 0:             # audio: ignorato
                    continue
                data = b[32:32 + dl]
                if t_first is None:
                    # parti da un fotogramma chiave (SPS, NAL tipo 7)
                    nal = data[4] & 0x1F if data[:4] == b"\x00\x00\x00\x01" and len(data) > 4 else None
                    if nal != 7:
                        continue
                    t_first = t
                    print(f"  primo fotogramma chiave a +{t}s")
                if t - t_first >= seconds:
                    break
                h264 += data
    if not h264:
        print("  ! nessun fotogramma ricevuto")
        return None
    raw = f"{out_base}.h264"
    with open(raw, "wb") as f:
        f.write(h264)
    if shutil.which("ffmpeg"):
        mp4 = f"{out_base}.mp4"
        cmd = ["ffmpeg", "-v", "error", "-y", "-r", str(fps or 15), "-i", raw, "-c", "copy", mp4]
        if subprocess.run(cmd).returncode == 0:
            return mp4
    return raw


# ---- main ----
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("azione", choices=["scan", "list", "get"])
    ap.add_argument("--ch", type=int, default=0)
    ap.add_argument("--day", default=datetime.now().strftime("%Y-%m-%d"))
    ap.add_argument("--at", help='"YYYY-MM-DD HH:MM" per get')
    ap.add_argument("--sec", type=int, default=30)
    a = ap.parse_args()
    day = datetime.strptime(a.day, "%Y-%m-%d").date()

    if a.azione == "scan":
        for ch in range(0, 18):
            try:
                n = len(search_window(ch, datetime.combine(day, datetime.min.time()),
                                      datetime.combine(day, datetime.max.time()).replace(microsecond=0)))
            except Exception as e:
                n = f"errore: {e}"
            print(f"canale {ch:2d}: {n}")
        return

    if a.azione == "list":
        items = search_day(a.ch, day)
        print(f"{len(items)} spezzoni, canale {a.ch}, {day}")
        for it in items:
            print(f"  {it['start']:%H:%M:%S} -> {it['end']:%H:%M:%S}  tipo={it['rtype']}  {fname(it)}")
        return

    if a.azione == "get":
        if not a.at:
            sys.exit("serve --at \"YYYY-MM-DD HH:MM\"")
        at = datetime.strptime(a.at, "%Y-%m-%d %H:%M")
        items = search_day(a.ch, at.date())
        it = next((x for x in items if x["start"] <= at < x["end"]), None)
        if not it:
            sys.exit("nessuno spezzone copre quell'orario (prova 'list')")
        offset = int((at - it["start"]).total_seconds())
        print(f"spezzone {fname(it)} {it['start']:%H:%M:%S}-{it['end']:%H:%M:%S}, salto a +{offset}s")
        out = download(it, offset, a.sec, f"/root/nvr_test_ch{a.ch}_{at:%Y%m%d_%H%M}")
        print(f"salvato: {out}" if out else "download fallito")


if __name__ == "__main__":
    main()
