# nvr-bridge

Ponte tra un NVR Herospeed/Longse (firmware 2018, senza ONVIF) e Home Assistant.

L'NVR manda le sue email di allarme (disco guasto, disco assente, rete, heartbeat orario, foto) al bridge.
Il bridge le trasforma in entità Home Assistant via MQTT. Nessuna email va su internet.

```
NVR 192.168.1.45 ──email (SMTP:25)──▶ nvr-bridge (LXC 192.168.1.209) ──MQTT──▶ Mosquitto 192.168.1.246 ──▶ Home Assistant
```

**Fase attuale: 1 (spia)**: riceve, salva le email grezze e crea le entità base.

---

## 1. Installazione sull'LXC

Nella console dell'LXC (192.168.1.209):

```bash
apt install -y git
cd /root
git clone https://github.com/SalvatoreITA/nvr-bridge.git
cd nvr-bridge
bash install.sh
```

## 2. Credenziali MQTT

```bash
nano /etc/nvr-bridge.env
```

Sostituisci i due `CAMBIAMI` con utente e password di Mosquitto, salva (Ctrl+O, Invio, Ctrl+X), poi:

```bash
systemctl restart nvr-bridge
```

## 3. Verifica

```bash
journalctl -u nvr-bridge -f
```

Devono comparire **"MQTT connesso"** e **"Server SMTP in ascolto sulla porta 25"**. (Ctrl+C per uscire.)

Mail di prova dall'LXC stesso:

```bash
/opt/nvr-bridge/venv/bin/python -c "import smtplib; s=smtplib.SMTP('127.0.0.1',25); s.sendmail('nvr@domhouse.it',['ha@domhouse.it'],'Subject: NVR_ALERT\n\nprova bridge'); s.quit()"
```

In Home Assistant → Impostazioni → Dispositivi → MQTT compare **NVR DomHouse** con:

| Entità | Significato |
|---|---|
| Raggiungibile | l'NVR risponde in rete (controllo ogni 60 s) |
| Heartbeat email | è arrivata una mail negli ultimi 75 min |
| Ultima email | quando è arrivata l'ultima mail |
| Ultimo evento | testo dell'ultima mail (dettagli negli attributi) |
| Email ricevute | contatore |
| Ultimo snapshot | ultima foto allegata |

## 4. Configurazione NVR

Interfaccia web NVR `http://192.168.1.45:8080` → Configuration → System:

**Network → Email**

| Campo | Valore |
|---|---|
| Enable e-mail alarm notifications | ✔ |
| Sender's Address | `nvr@domhouse.it` |
| SMTP Server | `192.168.1.209` |
| Port | `25` |
| Attach File | ✔ |
| Subject | `NVR_ALERT` |
| Encryption | `NONE` |
| User Name / Password | qualsiasi |
| Recipient1 | `ha@domhouse.it` |
| Enable Auto Email | ✔ |
| Email Interval (min) | `60` |

Premi **Test**, poi **Save**.

**Exception** — per *No Disk* e *Disk Error* (e se vuoi *Broken Network*, *IP Conflict*):
seleziona l'evento → spunta **Enable** e **Send E-mail** → Save.

**Network → FTP** → togli la spunta a *Enable FTP* → Save (non serve).

## 5. Fase 2

Le email ricevute sono salvate in testo leggibile:

```bash
cat /var/lib/nvr-bridge/spool/*.txt
```

Da quei testi si scrive il parser: problema disco (memorizzato + pulsante reset), movimento per canale, blueprint notifiche.

## Aggiornare

```bash
cd /root/nvr-bridge && git pull && bash install.sh
```

`/etc/nvr-bridge.env` non viene mai sovrascritto.

---

Salvatore Lentini · DomHouse.it
