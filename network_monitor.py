#!/usr/bin/env python3
# Network Monitor v2 - JSON configuration, SQLite history and browser dashboard.
import concurrent.futures
import datetime as dt
import json
import platform
import re
import sqlite3
import subprocess
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlparse

ROOT = Path(__file__).resolve().parent
CONFIG_PATH = ROOT / "devices.json"

def load_config():
    if not CONFIG_PATH.exists():
        raise SystemExit("Keep devices.json in the same folder as network_monitor.py.")
    try:
        cfg = json.loads(CONFIG_PATH.read_text(encoding="utf-8"))
    except json.JSONDecodeError as e:
        raise SystemExit(f"Invalid devices.json: {e}")
    if not cfg.get("devices"):
        raise SystemExit("Add at least one entry to the devices list in devices.json.")
    hosts = set()
    for d in cfg["devices"]:
        if not d.get("name") or not d.get("host"):
            raise SystemExit("Each device needs a name and host.")
        if d["host"] in hosts:
            raise SystemExit(f"Duplicate host: {d['host']}")
        hosts.add(d["host"])
        d.setdefault("group", "Other")
        d.setdefault("type", "lan")
    return cfg

CFG = load_config()
DEVICES = CFG["devices"]
MON = CFG.get("monitoring", {})
WEB = CFG.get("web", {})
INTERVAL = max(2, int(MON.get("interval_seconds", 10)))
TIMEOUT = max(1, int(MON.get("ping_timeout_seconds", 2)))
COUNT = max(1, int(MON.get("ping_count", 1)))
REFRESH = max(3, int(WEB.get("refresh_seconds", 10)))
DB = ROOT / MON.get("history_database", "network_history.db")
WEB_HOST = WEB.get("host", "0.0.0.0")
WEB_PORT = int(WEB.get("port", 8080))
states = {}
state_lock = threading.Lock()
db_lock = threading.Lock()
config_lock = threading.RLock()

def now():
    return dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds")

def db_connect():
    c = sqlite3.connect(DB, timeout=15)
    c.row_factory = sqlite3.Row
    return c

def init_db():
    with db_connect() as c:
        c.execute("PRAGMA journal_mode=WAL")
        c.execute("CREATE TABLE IF NOT EXISTS checks(id INTEGER PRIMARY KEY, host TEXT, checked_at TEXT, is_up INTEGER, latency_ms REAL)")
        c.execute("CREATE INDEX IF NOT EXISTS check_idx ON checks(host,checked_at)")
        c.execute("CREATE TABLE IF NOT EXISTS events(id INTEGER PRIMARY KEY, host TEXT, device_name TEXT, event TEXT, event_at TEXT)")
        c.execute("CREATE INDEX IF NOT EXISTS event_idx ON events(event_at)")

def ping(host):
    if host.startswith("-"):
        return False, None, "Invalid hostname"
    osname = platform.system().lower()
    if osname == "windows":
        cmd = ["ping", "-n", str(COUNT), "-w", str(TIMEOUT * 1000), host]
    elif osname == "darwin":
        cmd = ["ping", "-c", str(COUNT), "-W", str(TIMEOUT * 1000), host]
    else:
        cmd = ["ping", "-c", str(COUNT), "-W", str(TIMEOUT), host]
    started = time.monotonic()
    try:
        p = subprocess.run(cmd, capture_output=True, text=True, timeout=TIMEOUT * COUNT + 4)
        output = (p.stdout or "") + "\n" + (p.stderr or "")
        if p.returncode == 0:
            m = re.search(r"time[=<]([\d.]+)\s*ms", output, re.I)
            ms = float(m.group(1)) if m else (time.monotonic() - started) * 1000
            return True, round(ms, 1), "Reply received"
        return False, None, "No ping reply"
    except subprocess.TimeoutExpired:
        return False, None, "Ping timed out"
    except FileNotFoundError:
        return False, None, "System ping command not found"
    except Exception as e:
        return False, None, str(e)

def save_check(d, up, latency):
    stamp = now()
    host = d["host"]
    with db_lock:
        with db_connect() as c:
            old = c.execute("SELECT is_up FROM checks WHERE host=? ORDER BY id DESC LIMIT 1", (host,)).fetchone()
            c.execute("INSERT INTO checks(host,checked_at,is_up,latency_ms) VALUES(?,?,?,?)",
                      (host, stamp, int(up), latency))
            if old is not None and bool(old["is_up"]) != up:
                c.execute("INSERT INTO events(host,device_name,event,event_at) VALUES(?,?,?,?)",
                          (host, d["name"], "UP" if up else "DOWN", stamp))
            elif old is None and not up:
                c.execute("INSERT INTO events(host,device_name,event,event_at) VALUES(?,?,?,?)",
                          (host, d["name"], "DOWN", stamp))
    return stamp

def check_device(d):
    up, latency, detail = ping(d["host"])
    checked = save_check(d, up, latency)
    with state_lock:
        old = states.get(d["host"], {})
        states[d["host"]] = {
            "name": d["name"], "host": d["host"], "group": d["group"], "type": d["type"],
            "up": up, "latency_ms": latency, "detail": detail,
            "last_checked": checked, "last_up": checked if up else old.get("last_up")
        }

def restore_states():
    with db_connect() as c:
        for d in DEVICES:
            if not d.get("enabled", True):
                continue
            last = c.execute("SELECT * FROM checks WHERE host=? ORDER BY id DESC LIMIT 1", (d["host"],)).fetchone()
            good = c.execute("SELECT checked_at FROM checks WHERE host=? AND is_up=1 ORDER BY id DESC LIMIT 1", (d["host"],)).fetchone()
            states[d["host"]] = {
                "name": d["name"], "host": d["host"], "group": d["group"], "type": d["type"],
                "up": bool(last["is_up"]) if last else False,
                "latency_ms": last["latency_ms"] if last else None,
                "detail": "Restored from history" if last else "Waiting for first check",
                "last_checked": last["checked_at"] if last else None,
                "last_up": good["checked_at"] if good else None
            }

def monitor_loop():
    while True:
        with config_lock:
            device_snapshot = [dict(d) for d in DEVICES if d.get("enabled", True)]
            interval = INTERVAL
        if device_snapshot:
            start = time.monotonic()
            with concurrent.futures.ThreadPoolExecutor(max_workers=min(32, len(device_snapshot))) as pool:
                list(pool.map(check_device, device_snapshot))
            time.sleep(max(0, interval - (time.monotonic() - start)))
        else:
            time.sleep(interval)

def api_data():
    with state_lock:
        current = list(states.values())
    with config_lock:
        device_snapshot = [dict(d) for d in DEVICES if d.get("enabled", True)]
    uptime, graph = {}, {}
    now_dt = dt.datetime.now(dt.timezone.utc)
    with db_connect() as c:
        for d in device_snapshot:
            host = d["host"]
            uptime[host] = {}
            for label, hours in (("24h", 24), ("7d", 168), ("30d", 720)):
                since = (now_dt - dt.timedelta(hours=hours)).isoformat(timespec="seconds")
                row = c.execute("SELECT COUNT(*) n, COALESCE(SUM(is_up),0) good FROM checks WHERE host=? AND checked_at>=?", (host, since)).fetchone()
                uptime[host][label] = round(100 * row["good"] / row["n"], 1) if row["n"] else None
            since = (now_dt - dt.timedelta(hours=24)).isoformat(timespec="seconds")
            rows = c.execute("SELECT checked_at,latency_ms,is_up FROM checks WHERE host=? AND checked_at>=? ORDER BY id", (host, since)).fetchall()
            graph[host] = [{"time": r["checked_at"], "latency": r["latency_ms"], "up": bool(r["is_up"])} for r in rows]
        events = [dict(r) for r in c.execute("SELECT device_name,host,event,event_at FROM events ORDER BY id DESC LIMIT 100")]
    return {"devices": current, "uptime": uptime, "graph": graph, "events": events,
            "updated": now(), "interval": INTERVAL, "refresh": REFRESH}

PAGE = r"""<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Network Monitor</title>
<style>
:root{color-scheme:dark}*{box-sizing:border-box}body{margin:0;padding:22px;background:#101722;color:#e8eef7;font:14px/1.5 Arial,sans-serif}
main{max-width:1250px;margin:auto}header{display:flex;align-items:center;justify-content:space-between;gap:12px;flex-wrap:wrap;margin-bottom:18px}
h1{font-size:28px;margin:0}h2{font-size:18px;margin:0 0 12px}.sub,.muted{color:#9eacbf}.sub{margin:4px 0 0}
button{background:#263b55;color:#e8eef7;border:1px solid #46617f;border-radius:7px;padding:9px 12px;cursor:pointer}
.tiles{display:grid;grid-template-columns:repeat(4,minmax(120px,1fr));gap:12px;margin-bottom:16px}
.tile,.panel{background:#1a2636;border:1px solid #2a3a50;border-radius:10px}.tile{padding:13px 16px}
.tile span{display:block;color:#9eacbf;font-size:11px;text-transform:uppercase}.tile strong{font-size:25px}
.panel{padding:16px;margin:14px 0}.table-wrap{overflow-x:auto}table{width:100%;border-collapse:collapse;min-width:850px}
th,td{text-align:left;padding:10px 11px;border-bottom:1px solid #2a3a50;white-space:nowrap}
th{color:#9eacbf;text-transform:uppercase;font-size:11px}tr:last-child td{border-bottom:0}
.pill{display:inline-block;min-width:55px;text-align:center;padding:3px 8px;border-radius:20px;font-size:11px;font-weight:bold}
.up{background:#123e31;color:#65e0ae}.down{background:#4b2028;color:#ff8794}
canvas{width:100%;height:230px;display:block;background:#121c29;border-radius:7px}
.event-down{color:#ff8794}.event-up{color:#65e0ae}.note{font-size:12px;color:#8797ac;margin-top:10px}
@media(max-width:760px){body{padding:12px}.tiles{grid-template-columns:repeat(2,1fr)}h1{font-size:23px}}
</style></head><body><main>
<header><div><h1>Network Monitor</h1><p class="sub">Live device health · Historical uptime · Response times</p></div>
<div style="display:flex;gap:8px;flex-wrap:wrap"><a href="/config" style="color:#e8eef7;text-decoration:none;background:#263b55;border:1px solid #46617f;border-radius:7px;padding:9px 12px">Configuration</a><button id="notify" onclick="enableNotifications()">Enable browser alerts</button></div></header>
<section class="panel"><h2>Network Health</h2>
<style>.healthgrid{display:grid;grid-template-columns:repeat(3,1fr);gap:10px;margin-bottom:12px}.healthgrid .tile{overflow-wrap:anywhere}.healthgrid strong{font-size:20px}.healthgood{background:#123e31;color:#65e0ae}.healthbad{background:#4b2028;color:#ff8794}.healthwarn{background:#493919;color:#ffd479}@media(max-width:600px){.healthgrid{grid-template-columns:1fr}}</style>
<div class="healthgrid"><div class="tile" id="hi"><span>Internet</span><strong>Checking</strong></div><div class="tile" id="hd"><span>DNS</span><strong>Checking</strong></div><div class="tile" id="hq"><span>Queued emails</span><strong>Checking</strong></div></div>
<a style="color:#8edcff" href="/alerts">Gmail, summary and retention settings</a> · <a style="color:#8edcff" href="/export">CSV export</a> · <span id="dbsize"></span></section>
<script>
function healthTile(id,value,status){const e=document.getElementById(id);e.className='tile '+status;e.querySelector('strong').textContent=value}
async function updateHealth(){try{const r=await fetch('/api/health',{cache:'no-store'});if(!r.ok)throw Error(r.status);const h=await r.json();healthTile('hi',h.network,h.network==='Online'?'healthgood':h.network==='Degraded'?'healthwarn':h.network==='Checking'?'':'healthbad');healthTile('hd',h.dns,h.dns==='Operational'?'healthgood':h.dns==='Checking'?'':'healthbad');healthTile('hq',h.queue,h.queue>0?'healthbad':'healthgood');document.getElementById('dbsize').textContent=h.database_mb===undefined?'':'Database: '+h.database_mb+' MB'}catch(e){['hi','hd','hq'].forEach(id=>healthTile(id,'Unavailable','healthwarn'))}}updateHealth();setInterval(updateHealth,10000);
</script>
<section class="tiles">
<div class="tile"><span>Monitored</span><strong id="total">—</strong></div>
<div class="tile"><span>Online</span><strong id="online">—</strong></div>
<div class="tile"><span>Offline</span><strong id="offline">—</strong></div>
<div class="tile"><span>Internet targets online</span><strong id="internet">—</strong></div></section>
<section class="panel"><h2>Current device status</h2><div class="table-wrap"><table>
<thead><tr><th>Status</th><th>Device</th><th>Address</th><th>Group</th><th>Type</th><th>Response</th><th>Last successful</th><th>24h</th><th>7d</th><th>30d</th></tr></thead>
<tbody id="devices"><tr><td colspan="10" class="muted">Waiting for first checks…</td></tr></tbody></table></div>
<p class="note">Uptime is calculated from recorded ping checks in each time window.</p></section>
<section class="panel"><h2>Response time — last 24 hours</h2>
<label class="muted" for="graphDevice">Device: </label>
<select id="graphDevice" onchange="drawGraph()" style="padding:7px;background:#121c29;color:#e8eef7;border:1px solid #40536b;border-radius:6px"></select>
<canvas id="chart" width="1100" height="260"></canvas><p class="note">Gaps indicate failed ping checks.</p></section>
<section class="panel"><h2>Recent outages and recoveries</h2><div class="table-wrap"><table>
<thead><tr><th>Event</th><th>Device</th><th>Address</th><th>Time</th></tr></thead>
<tbody id="events"><tr><td colspan="4" class="muted">No events recorded yet.</td></tr></tbody></table></div></section>
<p class="note">Dashboard refresh: <span id="refreshText">—</span>s · Monitoring interval: <span id="intervalText">—</span>s</p>
</main><script>
let latest=null,previousStates={};const $=id=>document.getElementById(id);
function esc(v){return String(v??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));}
function fmt(v){return v?new Date(v).toLocaleString():'Never';}
function pct(v){return v===null||v===undefined?'—':v.toFixed(1)+'%';}
async function enableNotifications(){
 if(!('Notification' in window)){alert('This browser does not support notifications.');return;}
 const p=await Notification.requestPermission();$('notify').textContent=p==='granted'?'Browser alerts enabled':'Alerts: '+p;
}
function render(data){
 latest=data;const ds=data.devices;$('total').textContent=ds.length;
 $('online').textContent=ds.filter(d=>d.up).length;$('offline').textContent=ds.filter(d=>!d.up).length;
 const ext=ds.filter(d=>d.type==='internet');$('internet').textContent=ext.length?ext.filter(d=>d.up).length+'/'+ext.length:'—';
 $('intervalText').textContent=data.interval;$('refreshText').textContent=data.refresh;
 $('devices').innerHTML=ds.map(d=>{const u=data.uptime[d.host]||{};return `<tr>
 <td><span class="pill ${d.up?'up':'down'}">${d.up?'UP':'DOWN'}</span></td><td>${esc(d.name)}</td>
 <td>${esc(d.host)}</td><td>${esc(d.group)}</td><td>${esc(d.type)}</td>
 <td>${d.up?d.latency_ms+' ms':esc(d.detail)}</td><td>${fmt(d.last_up)}</td>
 <td>${pct(u['24h'])}</td><td>${pct(u['7d'])}</td><td>${pct(u['30d'])}</td></tr>`;}).join('');
 $('events').innerHTML=data.events.length?data.events.map(e=>`<tr>
 <td class="${e.event==='DOWN'?'event-down':'event-up'}"><b>${e.event}</b></td>
 <td>${esc(e.device_name)}</td><td>${esc(e.host)}</td><td>${fmt(e.event_at)}</td></tr>`).join(''):
 '<tr><td colspan="4" class="muted">No outages or recoveries recorded.</td></tr>';
 const sel=$('graphDevice'),old=sel.value;
 sel.innerHTML=ds.map(d=>`<option value="${esc(d.host)}">${esc(d.name)} (${esc(d.host)})</option>`).join('');
 if(ds.some(d=>d.host===old))sel.value=old;drawGraph();
 for(const d of ds){
  if(Object.prototype.hasOwnProperty.call(previousStates,d.host)&&previousStates[d.host]!==d.up&&
     'Notification' in window&&Notification.permission==='granted'){
    new Notification(d.name+(d.up?' is back UP':' is DOWN'),{body:d.host+' · '+(d.up?'Responding again':'No ping reply')});
  }
  previousStates[d.host]=d.up;
 }
}
function drawGraph(){
 if(!latest)return;const c=$('chart'),ctx=c.getContext('2d'),pts=latest.graph[$('graphDevice').value]||[];
 const w=c.width,h=c.height,L=58,R=18,T=18,B=35;ctx.clearRect(0,0,w,h);ctx.fillStyle='#121c29';ctx.fillRect(0,0,w,h);
 const vals=pts.filter(p=>p.up&&p.latency!==null).map(p=>p.latency),max=Math.max(10,...vals)*1.15;
 ctx.font='12px Arial';ctx.fillStyle='#9eacbf';ctx.strokeStyle='#304156';
 for(let i=0;i<=4;i++){const y=T+(h-T-B)*i/4;ctx.beginPath();ctx.moveTo(L,y);ctx.lineTo(w-R,y);ctx.stroke();ctx.fillText((max*(1-i/4)).toFixed(0)+' ms',5,y+4);}
 if(!pts.length){ctx.fillText('No samples recorded yet',L+15,h/2);return;}
 const t0=Date.parse(pts[0].time),t1=Date.parse(pts[pts.length-1].time),span=Math.max(1,t1-t0);
 ctx.strokeStyle='#55c9e8';ctx.lineWidth=2;ctx.beginPath();let drawing=false;
 pts.forEach(p=>{if(!p.up||p.latency===null){drawing=false;return;}
 const x=L+(Date.parse(p.time)-t0)/span*(w-L-R),y=T+(1-p.latency/max)*(h-T-B);
 if(!drawing){ctx.moveTo(x,y);drawing=true;}else ctx.lineTo(x,y);});
 ctx.stroke();ctx.fillStyle='#9eacbf';ctx.fillText('Earlier',L,h-10);ctx.fillText('Latest',w-60,h-10);
}
async function refresh(){try{const r=await fetch('/api/status',{cache:'no-store'});if(!r.ok)throw Error(r.status);render(await r.json());}catch(e){console.error(e);}}
refresh();setInterval(refresh,10000);
</script></body></html>"""

CONFIG_PAGE = r"""<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Network Monitor Configuration</title>
<style>
:root{color-scheme:dark}*{box-sizing:border-box}
body{margin:0;padding:22px;background:#101722;color:#e8eef7;font:14px/1.5 Arial,sans-serif}
main{max-width:1100px;margin:auto}h1{margin:0;font-size:27px}h2{font-size:18px;margin:0 0 12px}
.sub,.muted{color:#9eacbf}.sub{margin:4px 0 20px}
.panel{background:#1a2636;border:1px solid #2a3a50;border-radius:10px;padding:16px;margin:14px 0}
button,a.btn{display:inline-block;background:#263b55;color:#e8eef7;border:1px solid #46617f;border-radius:7px;padding:9px 12px;text-decoration:none;cursor:pointer}
button.primary{background:#17634b;border-color:#238568}
button.danger{background:#4b2028;border-color:#79404b}
input,select{width:100%;min-width:0;background:#101a27;color:#e8eef7;border:1px solid #40536b;border-radius:6px;padding:9px}
label{display:block;color:#aebbd0;font-size:12px;margin-bottom:5px}
table{width:100%;border-collapse:collapse;min-width:760px}th,td{text-align:left;padding:8px;border-bottom:1px solid #2a3a50}
th{font-size:11px;text-transform:uppercase;color:#9eacbf}
.tablewrap{overflow-x:auto}.settings{display:grid;grid-template-columns:repeat(3,1fr);gap:14px}
.actions{display:flex;gap:8px;flex-wrap:wrap;margin-top:14px}.message{margin-left:10px;color:#65e0ae}
@media(max-width:700px){body{padding:12px}.settings{grid-template-columns:1fr}}
</style></head><body><main>
<a href="/" class="btn">← Dashboard</a>
<h1 style="margin-top:18px">Network Monitor Configuration</h1>
<p class="sub">Manage monitored devices and monitoring behavior. Changes are saved to devices.json and applied immediately.</p>
<section class="panel"><h2>Monitored devices</h2>
<div class="tablewrap"><table><thead><tr><th>Device name</th><th>IP / Hostname</th><th>Group</th><th>Type</th><th>Enabled</th><th></th></tr></thead>
<tbody id="deviceRows"></tbody></table></div>
<div class="actions"><button onclick="addDevice()">＋ Add device</button></div>
</section>
<section class="panel"><h2>Monitoring settings</h2>
<div class="settings">
<div><label for="interval">Check interval (seconds)</label><input id="interval" type="number" min="2" max="3600"></div>
<div><label for="timeout">Ping timeout (seconds)</label><input id="timeout" type="number" min="1" max="30"></div>
<div><label for="count">Ping packets per check</label><input id="count" type="number" min="1" max="5"></div>
</div></section>
<div class="actions"><button class="primary" onclick="saveConfig()">Save and apply changes</button><a class="btn" href="/">Cancel</a><span id="message" class="message"></span></div>
<p class="muted" style="font-size:12px">Tip: use type "internet" for external reference targets and "lan" for local devices. Disabled devices are not pinged.</p>
</main><script>
let config=null;
function esc(v){return String(v??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));}
function rowHtml(d={name:'',host:'',group:'Other',type:'lan',enabled:true}){
 return `<tr>
 <td><input aria-label="Device name" class="name" value="${esc(d.name)}"></td>
 <td><input aria-label="IP address or hostname" class="host" value="${esc(d.host)}"></td>
 <td><input aria-label="Group" class="group" value="${esc(d.group||'Other')}"></td>
 <td><select class="type"><option value="lan" ${d.type!=='internet'?'selected':''}>LAN</option><option value="internet" ${d.type==='internet'?'selected':''}>Internet</option></select></td>
 <td style="text-align:center"><input class="enabled" type="checkbox" ${d.enabled!==false?'checked':''} style="width:auto;min-width:auto"></td>
 <td><button class="danger" onclick="this.closest('tr').remove()">Remove</button></td>
 </tr>`;
}
function drawRows(){document.getElementById('deviceRows').innerHTML=config.devices.map(rowHtml).join('');}
async function loadConfig(){
 const r=await fetch('/api/config');if(!r.ok)throw Error(await r.text());config=await r.json();
 drawRows();
 document.getElementById('interval').value=config.monitoring.interval_seconds;
 document.getElementById('timeout').value=config.monitoring.ping_timeout_seconds;
 document.getElementById('count').value=config.monitoring.ping_count;
}
function addDevice(){document.getElementById('deviceRows').insertAdjacentHTML('beforeend',rowHtml());}
async function saveConfig(){
 const rows=[...document.querySelectorAll('#deviceRows tr')];
 const devices=rows.map(tr=>({
  name:tr.querySelector('.name').value.trim(),host:tr.querySelector('.host').value.trim(),
  group:tr.querySelector('.group').value.trim()||'Other',
  type:tr.querySelector('.type').value,enabled:tr.querySelector('.enabled').checked
 }));
 const payload={devices,monitoring:{
  interval_seconds:Number(document.getElementById('interval').value),
  ping_timeout_seconds:Number(document.getElementById('timeout').value),
  ping_count:Number(document.getElementById('count').value)
 }};
 const msg=document.getElementById('message');msg.textContent='Saving…';
 try{
  const r=await fetch('/api/config',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(payload)});
  const data=await r.json();if(!r.ok)throw Error(data.error||'Save failed');
  msg.textContent='Saved and applied successfully.';
  await loadConfig();
 }catch(e){msg.textContent='Error: '+e.message;}
}
loadConfig().catch(e=>document.getElementById('message').textContent='Could not load configuration: '+e.message);
</script></body></html>"""



import os, smtplib, ssl, socket
from email.message import EmailMessage

ALERT_FILE = ROOT / "alerts.json"
PASSWORD_FILE = ROOT / ".gmail-app-password"
health = {"network":"Checking", "dns":"Checking", "queue":0}
alert_defaults = {"enabled":False,"sender":"","recipient":"","gateway":"192.168.1.1",
                  "failures":3,"recoveries":2,"reminder_minutes":60,"daily_enabled":False,"daily_time":"07:00","retention_enabled":True,"ping_days":90,"event_days":365,"health_days":90}
def alert_settings():
    return dict(alert_defaults, **(json.loads(ALERT_FILE.read_text()) if ALERT_FILE.exists() else {}))

def daily_summary_html(body):
    """Format existing daily-summary text; return None for unknown layouts."""
    from html import escape
    lines = body.splitlines()
    if not lines or lines[0] != 'Network Monitor daily summary':
        return None
    try:
        period = lines[1].split(': ', 1)[1].split(' to ')
        dates = [dt.datetime.fromisoformat(x).strftime('%b %d, %Y %I:%M %p') for x in period]
        if len(dates) != 2:
            return None
        metrics = []
        devices = []
        current = None
        for line in lines[3:]:
            if not line.strip():
                continue
            if line.startswith('Current internet: '):
                m = re.fullmatch(r'Current internet: (.*); DNS: (.*); queued emails: (\d+)', line)
                if not m:
                    return None
                current = m.groups()
            elif line.startswith(('Internet: ', 'DNS: ', 'Internet outage starts observed: ', 'Estimated observed downtime: ')):
                metrics.append(line.split(': ', 1))
            else:
                m = re.fullmatch(r'(.*) \((.*)\): (\d+(?:\.\d+)?%|No data); (\d+) outage events', line)
                if not m:
                    return None
                devices.append(m.groups())
        if len(metrics) != 4 or current is None:
            return None
    except (ValueError, IndexError):
        return None
    green, amber, red, gray = '#15803d', '#a16207', '#b91c1c', '#64748b'
    def uptime(v):
        if v == 'No data':
            return gray
        n = float(v.rstrip('%'))
        return green if n >= 99 else amber if n >= 95 else red
    def colored(v, color):
        return '<strong style="color:{}">{}</strong>'.format(color, escape(v))
    def table(headers, rows):
        out = '<table width="100%" cellpadding="8" cellspacing="0" style="border-collapse:collapse;font-size:14px">'
        out += '<tr style="background:#e2e8f0;color:#18354b">' + ''.join('<th align="left">'+escape(h)+'</th>' for h in headers) + '</tr>'
        for i, row in enumerate(rows):
            out += '<tr style="background:{}">'.format('#f1f5f9' if i%2 else '#ffffff')
            out += ''.join('<td style="border-bottom:1px solid #e2e8f0;overflow-wrap:anywhere">'+v+'</td>' for v in row) + '</tr>'
        return out+'</table>'
    def heading(s):
        return '<h2 style="font-size:17px;color:#18354b;margin:24px 0 8px">'+escape(s)+'</h2>'
    mr=[]
    for k,v in metrics:
        color = uptime(v) if k in ('Internet','DNS') else (green if float(v.split()[0]) == 0 else amber)
        mr.append((escape(k),colored(v,color)))
    dr=[(escape(n),escape(h),colored(u,uptime(u)),colored(o,green if o=='0' else amber)) for n,h,u,o in devices]
    net,dns,q=current
    cr=[('Internet connection',colored(net,green if net=='Online' else amber if net=='Degraded' else gray if net=='Checking' else red)),('DNS resolution',colored(dns,green if dns=='Operational' else gray if dns=='Checking' else red)),('Queued emails',colored(q,green if q=='0' else amber))]
    return ('<html><body style="margin:0;background:#ffffff;color:#172033;font-family:Arial,sans-serif">'
            '<div style="max-width:760px;margin:auto;padding:16px">'
            '<div style="background:#18354b;color:white;padding:20px"><h1 style="margin:0;font-size:25px">Network Monitor</h1><p style="margin:8px 0 0">Daily Network Status Report</p></div>'
            '<p style="font-size:13px;color:#475569">Reporting period (UTC): '+escape(' – '.join(dates))+'</p>'
            +heading('Network Availability — Last 24 Hours')+table(['Measurement','Result'],mr)
            +heading('Device Performance — Last 24 Hours')+table(['Device','IP address','Uptime','Outages'],dr)
            +heading('Current Network Status')+table(['Measurement','Status'],cr)
            +'<p style="font-size:12px;color:#475569">'+escape(lines[2])+'</p><p style="font-size:12px;color:#475569">Automatically generated by Network Monitor v5.1.1</p></div></body></html>')

def alert_local_time(stamp):
    return dt.datetime.fromtimestamp(stamp).astimezone().strftime("%b %d, %Y - %I:%M:%S %p %Z")


def alert_duration(seconds):
    seconds = max(0, int(seconds))
    days, seconds = divmod(seconds, 86400)
    hours, seconds = divmod(seconds, 3600)
    minutes, seconds = divmod(seconds, 60)
    parts = [str(n) + " " + unit + ("s" if n != 1 else "")
             for n, unit in ((days, "day"), (hours, "hour"), (minutes, "minute"), (seconds, "second")) if n]
    return ", ".join(parts) or "0 seconds"


def alert_email_body(name, key, status, stamp, network, started=None):
    rows = [("System", name), ("Address", key if not key.startswith("@") else "Network service"),
            ("Status", status), ("Restored" if status == "UP" else "Detected" if started is None else "Reminder", alert_local_time(stamp))]
    if started is not None:
        rows.extend([("Outage began", alert_local_time(started)), ("Downtime", alert_duration(stamp - started))])
    rows.append(("Network", network))
    return "\n".join(k + ": " + str(v).replace("\n", " ").replace("\r", " ") for k, v in rows)


def alert_email_html(body):
    from html import escape
    rows = [line.split(": ", 1) for line in body.splitlines() if ": " in line]
    fields = dict(rows)
    if fields.get("Status") not in ("UP", "DOWN", "STILL DOWN") or "System" not in fields:
        return None
    status = fields["Status"]
    color = "#15803d" if status == "UP" else "#b91c1c"
    heading = {"UP": "SYSTEM RESTORED", "DOWN": "SYSTEM DOWN", "STILL DOWN": "SYSTEM STILL DOWN"}[status]
    table = "".join('<tr><th scope="row" style="text-align:left;padding:12px;background:#f1f5f9;border-bottom:1px solid #dbe3eb">' + escape(k) + '</th><td style="padding:12px;border-bottom:1px solid #dbe3eb;overflow-wrap:anywhere">' + escape(v) + '</td></tr>' for k, v in rows)
    return ('<html><body style="font-family:Arial,sans-serif;color:#172033;background:#ffffff">'
            '<div style="max-width:640px;margin:auto;padding:16px"><h1 style="background:#18354b;color:white;padding:20px;font-size:25px;margin:0">Network Monitor Alert</h1>'
            '<h2 style="background:' + color + ';color:white;padding:14px;font-size:18px;margin:12px 0">' + heading + '</h2>'
            '<table style="width:100%;border-collapse:collapse">' + table + '</table>'
            '<p style="font-size:12px;color:#475569">Automatically generated by Network Monitor.</p></div></body></html>')


def send_mail(cfg, subject, body):
    import base64

    password = PASSWORD_FILE.read_text().strip().replace(" ", "")

    msg = EmailMessage()
    msg["From"] = cfg["sender"]
    msg["To"] = cfg["recipient"]
    msg["Subject"] = subject
    msg.set_content(body)
    if subject.startswith("Network Monitor daily summary - "):
        try:
            html_body = daily_summary_html(body)
        except (ValueError, IndexError, TypeError):
            html_body = None
        if html_body:
            msg.add_alternative(html_body, subtype="html")

    elif subject.startswith("Network Monitor: "):
        html_body = alert_email_html(body)
        if html_body:
            msg.add_alternative(html_body, subtype="html")

    with smtplib.SMTP(
        "smtp.gmail.com", 587, timeout=30
    ) as smtp:

        smtp.ehlo()
        smtp.starttls(context=ssl.create_default_context())
        smtp.ehlo()

        # Manual AUTH LOGIN for Python 3.7
        code, response = smtp.docmd("AUTH", "LOGIN")
        if code != 334:
            raise smtplib.SMTPAuthenticationError(code, response)

        code, response = smtp.docmd(
            base64.b64encode(
                cfg["sender"].encode()
            ).decode()
        )
        if code != 334:
            raise smtplib.SMTPAuthenticationError(code, response)

        code, response = smtp.docmd(
            base64.b64encode(
                password.encode()
            ).decode()
        )
        if code != 235:
            raise smtplib.SMTPAuthenticationError(code, response)

        smtp.send_message(msg)

def alert_init():
    with db_connect() as c:
        c.execute("CREATE TABLE IF NOT EXISTS alert_state (key TEXT PRIMARY KEY, down INTEGER, started REAL, last_notice REAL)")
        c.execute("CREATE TABLE IF NOT EXISTS mail_queue (id INTEGER PRIMARY KEY, subject TEXT, body TEXT)")
        c.execute("CREATE TABLE IF NOT EXISTS maintenance (key TEXT PRIMARY KEY,value TEXT)")
        c.execute("CREATE TABLE IF NOT EXISTS network_checks (stamp TEXT, status TEXT, dns TEXT)")
    if not ALERT_FILE.exists():
        ALERT_FILE.write_text(json.dumps(alert_defaults,indent=2))

def alert_loop():
    streak = {}
    while True:
        try:
            cfg = alert_settings()
            with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
                results = list(pool.map(ping,[cfg["gateway"],"1.1.1.1","8.8.8.8","9.9.9.9"]))
            gateway = results[0][0]
            reachable = sum(r[0] for r in results[1:])
            network = ("Online" if reachable == 3 else "Degraded") if reachable else ("Internet unreachable" if gateway else "Local network or gateway unreachable")
            try:
                dns = "Operational" if socket.getaddrinfo("www.google.com",443) else "Failed"
            except OSError:
                dns = "Failed"
            health.update(network=network,dns=dns)
            t = time.time()
            with state_lock:
                snapshot = list(states.values())
            with config_lock:
                active = {d["host"]:d for d in DEVICES if d.get("enabled",True)}
            targets = [("@internet","Internet connectivity",reachable>0),
                       ("@gateway","Local gateway",gateway)]
            if reachable:
                targets.append(("@dns","DNS resolution",dns=="Operational"))
            if gateway:
                targets.extend((d["host"],d["name"],d["up"]) for d in snapshot
                    if d["host"] in active and d["last_checked"] and active[d["host"]]["type"]=="lan"
                    and d["host"]!=cfg["gateway"] and active[d["host"]].get("alerts",True))
            with db_connect() as c:
                c.execute("INSERT INTO network_checks VALUES(?,?,?)",(now(),network,dns))
                for key,name,up in targets:
                    prev,n = streak.get(key,(None,0))
                    n = n+1 if prev==up else 1
                    streak[key]=(up,n)
                    row=c.execute("SELECT * FROM alert_state WHERE key=?",(key,)).fetchone()
                    down=bool(row["down"]) if row else False
                    subject=body=None
                    if not up and not down and n>=cfg["failures"]:
                        started=t
                        c.execute("INSERT OR REPLACE INTO alert_state VALUES(?,?,?,?)",(key,1,started,t))
                        subject=f"Network Monitor: {name} offline"
                        body=alert_email_body(name,key,"DOWN",t,network)
                    elif up and down and n>=cfg["recoveries"]:
                        c.execute("DELETE FROM alert_state WHERE key=?",(key,))
                        subject=f"Network Monitor: {name} recovered"
                        body=alert_email_body(name,key,"UP",t,network,row["started"])
                    elif not up and down and cfg["reminder_minutes"] and t-row["last_notice"]>=60*cfg["reminder_minutes"]:
                        c.execute("UPDATE alert_state SET last_notice=? WHERE key=?",(t,key))
                        subject=f"Network Monitor: {name} still offline"
                        body=alert_email_body(name,key,"STILL DOWN",t,network,row["started"])
                    if subject and cfg["enabled"]:
                        c.execute("INSERT INTO mail_queue(subject,body) VALUES(?,?)",(subject,body))
                health["queue"]=c.execute("SELECT COUNT(*) FROM mail_queue").fetchone()[0]
            if cfg["enabled"] and reachable and dns=="Operational":
                with db_connect() as c:
                    pending=c.execute("SELECT * FROM mail_queue ORDER BY id LIMIT 10").fetchall()
                for row in pending:
                    send_mail(cfg,row["subject"],row["body"])
                    with db_connect() as c:
                        c.execute("DELETE FROM mail_queue WHERE id=?",(row["id"],))
                    health["queue"]-=1
        except Exception as exc:
            print("Alert worker:",str(exc),flush=True)
        time.sleep(max(10,INTERVAL))

ALERT_PAGE = """<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Network Monitor - Alert Settings</title>
<style>:root{color-scheme:dark}*{box-sizing:border-box}body{background:#101722;color:#e8eef7;font:14px/1.5 Arial,sans-serif;margin:0;padding:22px}main{max-width:850px;margin:auto}h1{font-size:27px;margin:18px 0 4px}h2{font-size:18px;margin:0 0 12px}.muted{color:#9eacbf}.panel{background:#1a2636;border:1px solid #2a3a50;border-radius:10px;padding:16px;margin:14px 0}table{width:100%;border-collapse:collapse;table-layout:fixed}th,td{text-align:left;padding:10px;border-bottom:1px solid #2a3a50}th{width:48%;font-weight:normal;color:#c4d0df}tr:last-child th,tr:last-child td{border:0}input:not([type=checkbox]){width:100%;min-width:0;padding:9px;background:#101a27;color:#e8eef7;border:1px solid #40536b;border-radius:6px}input[type=checkbox]{width:19px;height:19px;accent-color:#238568}button,a.btn{display:inline-block;background:#263b55;color:#e8eef7;border:1px solid #46617f;border-radius:7px;padding:10px 14px;text-decoration:none;cursor:pointer}button.primary{background:#17634b;border-color:#238568}.actions{display:flex;gap:8px;flex-wrap:wrap}#msg{color:#65e0ae}@media(max-width:600px){body{padding:12px}th,td{padding:8px 4px}}</style></head><body><main>
<nav class="actions"><a class="btn" href="/">Dashboard</a><a class="btn" href="/config">Devices</a></nav><h1>Alert Settings</h1><p class="muted">Manage email notifications, daily reports and historical data retention.</p>
<section class="panel"><h2>Gmail and network alerts</h2><table><tr><th scope="row"><label for="enabled">Enable email alerts</label></th><td><input id="enabled" type="checkbox" ></td></tr>
<tr><th scope="row"><label for="sender">Gmail sender</label></th><td><input id="sender" type="email" ></td></tr>
<tr><th scope="row"><label for="recipient">Recipient</label></th><td><input id="recipient" type="email" ></td></tr>
<tr><th scope="row"><label for="gateway">Gateway IP address</label></th><td><input id="gateway" type="text" ></td></tr>
<tr><th scope="row"><label for="failures">Failed checks</label></th><td><input id="failures" type="number" min="1" max="100"></td></tr>
<tr><th scope="row"><label for="recoveries">Recovery checks</label></th><td><input id="recoveries" type="number" min="1" max="100"></td></tr>
<tr><th scope="row"><label for="reminder_minutes">Reminder minutes (0 disables)</label></th><td><input id="reminder_minutes" type="number" min="0"></td></tr>
</table></section>
<section class="panel"><h2>Daily email summary</h2><table><tr><th scope="row"><label for="daily_enabled">Enable daily summary</label></th><td><input id="daily_enabled" type="checkbox" ></td></tr>
<tr><th scope="row"><label for="daily_time">Delivery time (Pi local time)</label></th><td><input id="daily_time" type="time" ></td></tr>
<tr><th scope="row">Last scheduled summary queued</th><td id="last_summary">Loading...</td></tr>
<tr><th scope="row">Manual report (saved settings)</th><td><button id="send_summary" onclick="sendSummary()">Send Summary Now</button><p class="muted" id="summary_msg" role="status"></p></td></tr>
</table></section>
<section class="panel"><h2>Database retention</h2><table><tr><th scope="row"><label for="retention_enabled">Enable automatic cleanup</label></th><td><input id="retention_enabled" type="checkbox" ></td></tr>
<tr><th scope="row"><label for="ping_days">Ping history (days)</label></th><td><input id="ping_days" type="number" min="1" max="3650"></td></tr>
<tr><th scope="row"><label for="event_days">Outage events (days)</label></th><td><input id="event_days" type="number" min="1" max="3650"></td></tr>
<tr><th scope="row"><label for="health_days">Network health history (days)</label></th><td><input id="health_days" type="number" min="1" max="3650"></td></tr>
</table></section>
<div class="actions"><button class="primary" onclick="save()">Save settings</button><button onclick="test()">Send test email (saved settings)</button></div><p id="msg" role="status"></p><p class="muted">Keep the Gmail App Password in .gmail-app-password on the Pi, not in this page.</p></main>
<script>
const keys=['sender','recipient','gateway','failures','recoveries','reminder_minutes','daily_time','ping_days','event_days','health_days'];
const el=id=>document.getElementById(id);
fetch('/api/alerts').then(r=>r.json()).then(c=>{keys.forEach(k=>el(k).value=c[k]);['enabled','daily_enabled','retention_enabled'].forEach(k=>el(k).checked=c[k])});
async function post(url,data){try{const r=await fetch(url,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(data)});const j=await r.json();el('msg').textContent=j.error||'Success';}catch(e){el('msg').textContent=e.message}}
function save(){let c={};['enabled','daily_enabled','retention_enabled'].forEach(k=>c[k]=el(k).checked);keys.forEach(k=>c[k]=el(k).type==='number'?Number(el(k).value):el(k).value);post('/api/alerts',c)}
function test(){post('/api/alerts/test',{})}
async function refreshSummary(){try{const r=await fetch('/api/alerts/summary',{cache:'no-store'});const j=await r.json();el('last_summary').textContent=j.last_summary||'Not yet queued';}catch(e){el('last_summary').textContent='Unavailable'}}
async function sendSummary(){const b=el('send_summary'),m=el('summary_msg');b.disabled=true;m.textContent='Generating report...';try{const r=await fetch('/api/alerts/summary',{method:'POST',headers:{'Content-Type':'application/json'},body:'{}'});const j=await r.json();if(!r.ok)throw Error(j.error||'Request failed');m.textContent=j.message;}catch(e){m.textContent='Error: '+e.message;}finally{b.disabled=false;refreshSummary()}}
refreshSummary();
</script></body></html>"""



import csv, io
from urllib.parse import parse_qs

def history_report(kind, start, end, host=""):
    tables = {"checks":("checks","checked_at","host,checked_at,is_up,latency_ms"),
              "events":("events","event_at","host,device_name,event,event_at"),
              "network":("network_checks","stamp","stamp,status,dns")}
    if kind == "uptime":
        sql = "SELECT host,COUNT(*) AS checks,SUM(is_up) AS successful,ROUND(100.0*AVG(is_up),2) AS uptime_percent FROM checks WHERE checked_at>=? AND checked_at<?"
        args = [start,end]
        if host:
            sql += " AND host=?"
            args.append(host)
        sql += " GROUP BY host ORDER BY host"
    else:
        table, stamp, columns = tables[kind]
        sql = "SELECT "+columns+" FROM "+table+" WHERE "+stamp+">=? AND "+stamp+"<?"
        args = [start,end]
        if host and kind != "network":
            sql += " AND host=?"
            args.append(host)
        sql += " ORDER BY "+stamp
    with db_connect() as c:
        cur = c.execute(sql,args)
        out = io.StringIO()
        writer = csv.writer(out)
        named = kind in ("checks", "uptime")
        with config_lock:
            names = {d["host"]: d["name"] for d in DEVICES}
        if named:
            for r in c.execute("SELECT host,device_name FROM events ORDER BY id DESC"):
                names.setdefault(r["host"], r["device_name"])
        writer.writerow((["device_name"] if named else []) + [d[0] for d in cur.description])
        for row in cur:
            values = ([names.get(row["host"], "Unknown device")] if named else []) + list(row)
            writer.writerow([("'" + v) if isinstance(v,str) and v.startswith(("=","+","-","@","\t","\r")) else v for v in values])
        return out.getvalue()

def daily_report():
    end = dt.datetime.now(dt.timezone.utc)
    start = (end-dt.timedelta(days=1)).isoformat(timespec="seconds")
    end = end.isoformat(timespec="seconds")
    lines = ["Network Monitor daily summary", "Previous 24 hours (UTC): "+start+" to "+end,
             "Availability is based on recorded checks, not continuous measurement.", ""]
    with db_connect() as c:
        rows = c.execute("SELECT COUNT(*) n,SUM(status IN ('Online','Degraded')) good,SUM(dns='Operational') dns FROM network_checks WHERE stamp>=? AND stamp<?",(start,end)).fetchone()
        for label,key in (("Internet","good"),("DNS","dns")):
            lines.append(label+": "+("{:.2f}%".format(100*rows[key]/rows["n"]) if rows["n"] else "No data"))
        previous = c.execute("SELECT status FROM network_checks WHERE stamp<? ORDER BY stamp DESC,rowid DESC LIMIT 1",(start,)).fetchone()
        was_up = previous["status"] in ("Online","Degraded") if previous else None
        outages = 0
        down_seconds = 0
        last = None
        for row in c.execute("SELECT stamp,status FROM network_checks WHERE stamp>=? AND stamp<? ORDER BY stamp,rowid",(start,end)):
            stamp = dt.datetime.fromisoformat(row["stamp"])
            up = row["status"] in ("Online","Degraded")
            if not up and was_up is not False:
                outages += 1
            if last is not None and was_up is False:
                down_seconds += min((stamp-last).total_seconds(),max(10,INTERVAL)*2)
            last,was_up = stamp,up
        lines.append("Internet outage starts observed: "+str(outages))
        lines.append("Estimated observed downtime: {:.1f} minutes".format(down_seconds/60))
        lines.append("")
        with config_lock:
            devices = [dict(d) for d in DEVICES if d.get("enabled",True)]
        for d in devices:
            r=c.execute("SELECT COUNT(*) n,SUM(is_up) good FROM checks WHERE host=? AND checked_at>=? AND checked_at<?",(d["host"],start,end)).fetchone()
            n=c.execute("SELECT COUNT(*) FROM events WHERE host=? AND event='DOWN' AND event_at>=? AND event_at<?",(d["host"],start,end)).fetchone()[0]
            lines.append("{} ({}): {}; {} outage events".format(d["name"],d["host"],"{:.2f}%".format(100*r["good"]/r["n"]) if r["n"] else "No data",n))
    lines.append("\nCurrent internet: {}; DNS: {}; queued emails: {}".format(health["network"],health["dns"],health["queue"]))
    return "\n".join(lines)

def queue_manual_summary():
    cfg = alert_settings()
    if not cfg["enabled"]:
        raise ValueError("Enable email alerts and save settings first.")
    for key in ("sender", "recipient"):
        if not re.fullmatch(r"[^\s@]+@[^\s@]+\.[^\s@]+", cfg[key]):
            raise ValueError("Save valid sender and recipient email addresses first.")
    if not PASSWORD_FILE.exists() or not PASSWORD_FILE.read_text().strip():
        raise ValueError("Configure the Gmail App Password first.")
    body = daily_report()
    subject = "Network Monitor daily summary - " + dt.datetime.now().date().isoformat() + " (manual)"
    with db_connect() as c:
        c.execute("INSERT INTO mail_queue(subject,body) VALUES(?,?)", (subject, body))


def maintenance_tick():
    cfg=alert_settings()
    local=dt.datetime.now()
    day=local.date().isoformat()
    with db_connect() as c:
        done={r["key"]:r["value"] for r in c.execute("SELECT * FROM maintenance")}
    if cfg["enabled"] and cfg["daily_enabled"] and local.strftime("%H:%M")>=cfg["daily_time"] and done.get("summary")!=day:
        body=daily_report()
        with db_connect() as c:
            c.execute("INSERT INTO mail_queue(subject,body) VALUES(?,?)",("Network Monitor daily summary - "+day,body))
            c.execute("INSERT OR REPLACE INTO maintenance VALUES('summary',?)",(day,))
    if cfg["retention_enabled"] and done.get("cleanup")!=day:
        with db_lock:
            with db_connect() as c:
                for table,col,key in (("checks","checked_at","ping_days"),("events","event_at","event_days"),("network_checks","stamp","health_days")):
                    cutoff=(dt.datetime.now(dt.timezone.utc)-dt.timedelta(days=cfg[key])).isoformat(timespec="seconds")
                    if table=="checks":
                        c.execute("DELETE FROM checks WHERE checked_at<? AND id NOT IN (SELECT MAX(id) FROM checks GROUP BY host) AND id NOT IN (SELECT MAX(id) FROM checks WHERE is_up=1 GROUP BY host)",(cutoff,))
                    else:
                        c.execute("DELETE FROM "+table+" WHERE "+col+"<?",(cutoff,))
                c.execute("INSERT OR REPLACE INTO maintenance VALUES('cleanup',?)",(day,))
            with db_connect() as c:
                c.execute("PRAGMA wal_checkpoint(PASSIVE)")
    health["database_mb"]=round(sum(p.stat().st_size for p in (DB,Path(str(DB)+"-wal"),Path(str(DB)+"-shm")) if p.exists())/1048576,2)

def maintenance_loop():
    while True:
        try:
            maintenance_tick()
        except Exception as e:
            print("Maintenance:",str(e),flush=True)
        time.sleep(30)

EXPORT_PAGE = """<!doctype html><meta charset=utf-8><title>CSV export</title>
<style>body{background:#101722;color:#eee;font:16px Arial;max-width:650px;margin:40px auto}label{display:block;margin:15px}a{color:cyan}</style>
<a href="/">Dashboard</a><h1>CSV export</h1><form action="/export.csv">
<label>Report <select name="kind"><option value="checks">Ping history</option><option value="events">Outages and recoveries</option><option value="network">Network health</option><option value="uptime">Uptime summary</option></select></label>
<label>Device <select name="host" id="hosts"><option value="">All devices</option></select></label>
<label>Start date (UTC) <input type="date" name="start" required></label>
<label>End date inclusive (UTC) <input type="date" name="end" required></label>
<button>Download CSV</button></form><p>Device filter does not apply to network health.</p>
<script>fetch('/api/config').then(r=>r.json()).then(c=>c.devices.forEach(d=>{let o=document.createElement('option');o.value=d.host;o.textContent=d.name+' ('+d.host+')';document.getElementById('hosts').appendChild(o)}));</script>"""

class Handler(BaseHTTPRequestHandler):
    def send_body(self, status, body, content_type):
        if isinstance(body, str):
            body = body.encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        path = urlparse(self.path).path
        if path == "/export":
            self.send_body(200, EXPORT_PAGE, "text/html; charset=utf-8")
        elif path == "/export.csv":
            try:
                q=parse_qs(urlparse(self.path).query)
                kind=q["kind"][0]
                start=dt.datetime.strptime(q["start"][0],"%Y-%m-%d").replace(tzinfo=dt.timezone.utc)
                end=dt.datetime.strptime(q["end"][0],"%Y-%m-%d").replace(tzinfo=dt.timezone.utc)+dt.timedelta(days=1)
                if end<=start:
                    raise ValueError("Invalid date range")
                body=history_report(kind,start.isoformat(timespec="seconds"),end.isoformat(timespec="seconds"),q.get("host",[""])[0]).encode("utf-8-sig")
                self.send_response(200)
                self.send_header("Content-Type","text/csv; charset=utf-8")
                self.send_header("Content-Disposition","attachment; filename=network-"+kind+".csv")
                self.send_header("Content-Length",str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            except (ValueError,KeyError) as e:
                self.send_body(400,str(e),"text/plain")
        elif path == "/alerts":
            self.send_body(200, ALERT_PAGE, "text/html; charset=utf-8")
        elif path == "/api/alerts/summary":
            with db_connect() as c:
                row = c.execute("SELECT value FROM maintenance WHERE key='summary'").fetchone()
            self.send_body(200, json.dumps({"last_summary": row[0] if row else None}), "application/json")
        elif path == "/api/alerts":
            self.send_body(200, json.dumps(alert_settings()), "application/json")
        elif path == "/api/health":
            self.send_body(200, json.dumps(health), "application/json")
        elif path == "/":
            self.send_body(200, PAGE, "text/html; charset=utf-8")
        elif path == "/config":
            self.send_body(200, CONFIG_PAGE, "text/html; charset=utf-8")
        elif path == "/api/status":
            self.send_body(200, json.dumps(api_data()), "application/json; charset=utf-8")
        elif path == "/api/config":
            with config_lock:
                data = {
                    "devices": [dict(d) for d in DEVICES],
                    "monitoring": {
                        "interval_seconds": INTERVAL,
                        "ping_timeout_seconds": TIMEOUT,
                        "ping_count": COUNT
                    }
                }
            self.send_body(200, json.dumps(data), "application/json; charset=utf-8")
        else:
            self.send_body(404, "Not found", "text/plain; charset=utf-8")

    def do_POST(self):
        path = urlparse(self.path).path
        if path in ("/api/alerts","/api/alerts/test","/api/alerts/summary"):
            try:
                length = int(self.headers.get("Content-Length","0"))
                if not 0 < length < 10000:
                    raise ValueError("Invalid request size")
                data = json.loads(self.rfile.read(length))
                if path.endswith("/summary"):
                    if self.headers.get("Content-Type", "").split(";")[0].strip().lower() != "application/json":
                        raise ValueError("JSON request required")
                    queue_manual_summary()
                    self.send_body(200,json.dumps({"ok":True,"message":"Summary queued. Delivery will be attempted when connectivity is available."}),"application/json")
                    return
                if path.endswith("/test"):
                    send_mail(alert_settings(),"Network Monitor test","Gmail alerts are working.")
                else:
                    import ipaddress
                    cfg = {k:data[k] for k in alert_defaults}
                    if not re.fullmatch(r"(?:[01][0-9]|2[0-3]):[0-5][0-9]",cfg["daily_time"]):
                        raise ValueError("Invalid daily summary time")
                    for k in ("ping_days","event_days","health_days"):
                        cfg[k]=int(cfg[k])
                        if not 1<=cfg[k]<=3650:
                            raise ValueError("Retention must be 1 to 3650 days")
                    ipaddress.ip_address(cfg["gateway"])
                    for k in ("failures","recoveries","reminder_minutes"):
                        cfg[k]=int(cfg[k])
                        if not (0 if k=="reminder_minutes" else 1)<=cfg[k]<=10080:
                            raise ValueError("Invalid threshold")
                    for k in ("sender","recipient"):
                        if cfg["enabled"] and not re.fullmatch(r"[^\s@]+@[^\s@]+\.[^\s@]+",cfg[k]):
                            raise ValueError("Enter valid email addresses")
                    temp=ALERT_FILE.with_suffix(".tmp")
                    temp.write_text(json.dumps(cfg,indent=2))
                    temp.replace(ALERT_FILE)
                self.send_body(200,json.dumps({"ok":True}),"application/json")
            except Exception as e:
                self.send_body(400,json.dumps({"error":str(e)}),"application/json")
            return
        if path != "/api/config":
            self.send_body(404, json.dumps({"error": "Not found"}), "application/json")
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if length <= 0 or length > 1_000_000:
                raise ValueError("Invalid request size.")
            payload = json.loads(self.rfile.read(length).decode("utf-8"))
            devices = payload.get("devices")
            monitoring = payload.get("monitoring", {})
            if not isinstance(devices, list):
                raise ValueError("Devices must be a list.")
            seen = set()
            clean_devices = []
            for d in devices:
                name = str(d.get("name", "")).strip()
                host = str(d.get("host", "")).strip()
                group = str(d.get("group", "Other")).strip() or "Other"
                kind = str(d.get("type", "lan")).lower()
                enabled = bool(d.get("enabled", True))
                if not name or not host:
                    raise ValueError("Every device needs a name and IP address/hostname.")
                if host in seen:
                    raise ValueError(f"Duplicate address: {host}")
                if kind not in ("lan", "internet"):
                    raise ValueError(f"Invalid device type for {name}.")
                seen.add(host)
                clean_devices.append({
                    "name": name, "host": host, "group": group,
                    "type": kind, "enabled": enabled
                })
            interval = int(monitoring.get("interval_seconds", 10))
            timeout = int(monitoring.get("ping_timeout_seconds", 2))
            count = int(monitoring.get("ping_count", 1))
            if not 2 <= interval <= 3600:
                raise ValueError("Check interval must be between 2 and 3600 seconds.")
            if not 1 <= timeout <= 30:
                raise ValueError("Ping timeout must be between 1 and 30 seconds.")
            if not 1 <= count <= 5:
                raise ValueError("Ping count must be between 1 and 5.")

            with config_lock:
                new_cfg = json.loads(CONFIG_PATH.read_text(encoding="utf-8"))
                new_cfg["devices"] = clean_devices
                new_cfg.setdefault("monitoring", {})
                new_cfg["monitoring"].update({
                    "interval_seconds": interval,
                    "ping_timeout_seconds": timeout,
                    "ping_count": count
                })
                temp_path = CONFIG_PATH.with_suffix(".json.tmp")
                temp_path.write_text(json.dumps(new_cfg, indent=4), encoding="utf-8")
                temp_path.replace(CONFIG_PATH)

                global CFG, DEVICES, INTERVAL, TIMEOUT, COUNT
                CFG = new_cfg
                DEVICES = clean_devices
                INTERVAL = interval
                TIMEOUT = timeout
                COUNT = count

                active_hosts = {d["host"] for d in clean_devices if d["enabled"]}
                with state_lock:
                    for host in list(states):
                        if host not in active_hosts:
                            del states[host]
                    for d in clean_devices:
                        if not d["enabled"]:
                            states.pop(d["host"], None)
                            continue
                        if d["host"] not in states:
                            states[d["host"]] = {
                                "name": d["name"], "host": d["host"], "group": d["group"],
                                "type": d["type"], "up": False, "latency_ms": None,
                                "detail": "Waiting for first check",
                                "last_checked": None, "last_up": None
                            }
            self.send_body(200, json.dumps({"ok": True}), "application/json; charset=utf-8")
        except Exception as exc:
            self.send_body(400, json.dumps({"error": str(exc)}), "application/json; charset=utf-8")

    def log_message(self, fmt, *args):
        pass

def main():
    init_db()
    restore_states()
    alert_init()
    threading.Thread(target=maintenance_loop, daemon=True).start()
    threading.Thread(target=alert_loop, daemon=True).start()
    threading.Thread(target=monitor_loop, daemon=True).start()
    server = ThreadingHTTPServer((WEB_HOST, WEB_PORT), Handler)
    print("Network Monitor v5.1 is running.")
    print(f"On this computer: http://localhost:{WEB_PORT}")
    print(f"On your LAN: http://<computer-ip>:{WEB_PORT}")
    print(f"Configuration: {CONFIG_PATH}")
    print(f"History database: {DB}")
    print(f"Monitoring {len(DEVICES)} devices every {INTERVAL} seconds.")
    print("Press Ctrl+C to stop.")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\\nStopping Network Monitor.")
    finally:
        server.server_close()

if __name__ == "__main__":
    main()
