import asyncio
import os
from datetime import datetime, timezone
from urllib.parse import urlsplit
import httpx
from fastapi import FastAPI, HTTPException

app = FastAPI(title='Centrale teeltagent', version='1.1')
SOURCES = {
    1: ('Weer', 'https://weertomaat.weertomaat.workers.dev', ['/api/weer/nu', '/api/weer/dag', '/api/weer/historie', '/api/weer/waarschuwingen']),
    2: ('Kassensoren', 'https://miscellaneous-apnic-plugin-rugs.trycloudflare.com', ['/', '/data', '/api/data']),
    3: ('Watergift', 'https://conscious-loops-methods-passes.trycloudflare.com', ['/api/actueel', '/api/water?afdeling=1&dagen=1', '/api/klimaat?afdeling=1&dagen=1', '/api/weer?dagen=1', '/api/beurt?afdeling=1&dagen=1', '/api/dagoverzicht?dagen=14', '/api/weerdienst_uur', '/api/weerdienst_dag']),
    4: ('Energie', 'https://sized-pension-pointed-scheme.trycloudflare.com', ['/api/energie', '/api/historie?uren=24', '/api/scenario', '/api/adviezen', '/api/voorspelling']),
    5: ('Plaagdetectie', 'https://groep5-plaagdetectie.onrender.com', ['/vangsten', '/risico', '/alarmen', '/bestrijding']),
    6: ('Watervoorraad', 'https://hilly.pythonanywhere.com', ['/status', '/silo', '/waarschuwing', '/meldingen', '/info']),
}

def config(group):
    name, base, paths = SOURCES[group]
    base = os.getenv(f'GROUP_{group}_URL', base).rstrip('/')
    override = os.getenv(f'GROUP_{group}_PATHS')
    return name, base, override.split(',') if override else paths

async def get_json(client, base, path):
    try:
        # Only read known, same-origin paths; no redirects or commands.
        if not path.startswith('/') or path.startswith('//') or urlsplit(path).netloc:
            raise ValueError('Ongeldig endpoint')
        async with client.stream('GET', base + path, headers={'Accept':'application/json'}) as r:
            r.raise_for_status()
            max_bytes = 2_000_000
            body = bytearray()
            async for chunk in r.aiter_bytes():
                body.extend(chunk)
                if len(body) > max_bytes:
                    raise ValueError('Antwoord te groot')
            import json
            return {'endpoint': path, 'ok': True, 'data': json.loads(body)}
    except Exception as exc:
        return {'endpoint': path, 'ok': False, 'error': str(exc)[:250] or type(exc).__name__}

async def fetch_group(client, group):
    name, base, paths = config(group)
    results = await asyncio.gather(*(get_json(client, base, p.strip()) for p in paths))
    successes = sum(r['ok'] for r in results)
    return {'groep':group,'naam':name,'bron':base,'status':'ok' if successes == len(results) else 'gedeeltelijk' if successes else 'geen_json_data','resultaten':results}

async def collect(groups):
    async with httpx.AsyncClient(timeout=httpx.Timeout(85, connect=12), follow_redirects=False) as client:
        results = await asyncio.gather(*(fetch_group(client,g) for g in groups), return_exceptions=True)
    return {'opgehaald_utc':datetime.now(timezone.utc).isoformat(),'groepen':[r if isinstance(r,dict) else {'groep':g,'status':'fout','error':str(r)} for g,r in zip(groups, results)]}

@app.get('/')
def home():
    return {'dienst':'Centrale teeltagent','bronnen':[{'groep':g,'naam':config(g)[0],'url':config(g)[1]} for g in SOURCES], 'endpoints':['/data','/status','/data/{groep}','/docs'], 'opmerking':'Demonstratie; bronnen worden niet automatisch inhoudelijk gelijkgetrokken.'}

@app.get('/data')
async def data():
    return await collect(list(SOURCES))

@app.get('/data/{groep}')
async def group_data(groep:int):
    if groep not in SOURCES: raise HTTPException(404,'Onbekende groep')
    return await collect([groep])

@app.get('/status')
async def status():
    result = await collect(list(SOURCES))
    for group in result['groepen']:
        for endpoint in group.get('resultaten',[]): endpoint.pop('data',None)
    return result

from fastapi.responses import HTMLResponse
import time

app.version = '1.2'
_cache = None
_cache_time = 0
_lock = asyncio.Lock()

async def snapshot(force=False):
    global _cache, _cache_time
    async with _lock:
        if force or _cache is None or time.monotonic() - _cache_time >= 300:
            _cache = await collect(list(SOURCES))
            _cache_time = time.monotonic()
        return _cache

ALERT_PATHS = {1: ['/api/weer/waarschuwingen'], 5: ['/alarmen'], 6: ['/waarschuwing', '/meldingen']}

def warnings(snap):
    out = []
    for g in snap['groepen']:
        n = g['groep']; name = g.get('naam', config(n)[0])
        for r in g.get('resultaten', []):
            if not r['ok']:
                out.append({'groep':name,'niveau':'rood','tekst':'API-fout: '+r['endpoint'],'details':r.get('error','')})
            elif r['endpoint'] in ALERT_PATHS.get(n, []):
                d = r.get('data')
                if d not in (None, [], {}, False, ''):
                    out.append({'groep':name,'niveau':'bron','tekst':'Bronmeldingen: '+r['endpoint'],'details':d})
        if not g.get('resultaten'):
            out.append({'groep':name,'niveau':'rood','tekst':'Geen resultaten','details':g.get('error','')})
    return out

@app.get('/waarschuwingen')
async def warning_api():
    s = await snapshot()
    return {'opgehaald_utc':s['opgehaald_utc'],'waarschuwingen':warnings(s),'opmerking':'Bronmeldingen zijn onbewerkt; geen gevalideerde teeltdrempels.'}

@app.get('/dashboard-data')
async def dashboard_data(ververs: bool=False):
    s = await snapshot(ververs)
    return {**s,'waarschuwingen':warnings(s)}

@app.get('/dashboard', response_class=HTMLResponse)
def dashboard():
    return '''<!doctype html><html lang="nl"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>Centrale teeltagent</title><style>
*{box-sizing:border-box}body{margin:0;background:#eef3ef;color:#18342a;font:15px system-ui,sans-serif}main{max-width:1400px;margin:auto;padding:24px}header{display:flex;justify-content:space-between;align-items:center;gap:15px;flex-wrap:wrap}h1{margin:0;font-size:30px}h2{font-size:19px}button{background:#176345;color:white;border:0;padding:12px 18px;border-radius:8px;cursor:pointer}button:disabled{opacity:.5}a{color:#176345}.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,330px),1fr));gap:16px}.panel,.summary,.alerts{background:white;border:1px solid #d7e2da;border-radius:12px;padding:18px;margin:12px 0;min-width:0}.summary{display:flex;gap:32px;flex-wrap:wrap}.big{font-size:30px;font-weight:700}.ok{color:#147449}.bad{color:#b42318}.partial{color:#a15c00}.muted{color:#64756c;font-size:13px}.bar{height:7px;background:#e5ebe7;border-radius:6px;overflow:hidden}.bar i{display:block;height:100%;background:#21915e}.metrics{display:grid;grid-template-columns:1fr 1fr;gap:8px;margin:12px 0}.metric{background:#f2f6f3;padding:10px;border-radius:7px;overflow-wrap:anywhere}.metric b{display:block;font-size:18px}details{margin:8px 0;border-top:1px solid #e4ebe5;padding-top:8px}summary{cursor:pointer;overflow-wrap:anywhere}pre{white-space:pre-wrap;overflow-wrap:anywhere;max-height:300px;overflow:auto;font-size:12px}.alert{border-left:4px solid #b7791f;padding:8px 12px;margin:8px 0;background:#fff8e8}.alert.red{border-color:#b42318;background:#fff0ef}</style></head><body><main><header><div><h1>Centrale teeltagent</h1><p class="muted">Agentic Growing | Demonstratie | Alleen lezen</p></div><button id="refresh">Nu verversen</button></header><p id="state" role="status">Data ophalen... Dit kan bij slapende servers langer duren.</p><div id="summary" class="summary"></div><section class="alerts"><h2>Waarschuwingen en bronmeldingen</h2><p class="muted">Bronmeldingen worden letterlijk weergegeven. Geen automatische teeltbeslissingen of gevalideerde grenswaarden.</p><div id="alerts"></div></section><div class="grid" id="groups"></div><p><a href="/docs">API-documentatie</a> | <a href="/data">Ruwe data</a> | <a href="/status">Verbindingsstatus</a></p></main><script>
const el=(tag,txt,cls)=>{const e=document.createElement(tag);if(txt!==undefined)e.textContent=txt;if(cls)e.className=cls;return e};
const pretty=x=>JSON.stringify(x,null,2);const $=id=>document.getElementById(id);
function fields(x,p='',depth=0){if(depth>4||x===null||typeof x!=='object'||Array.isArray(x))return [];return Object.entries(x).flatMap(([k,v])=>{const key=p?p+' / '+k:k;return typeof v==='number'&&Number.isFinite(v)?[[key,v]]:fields(v,key,depth+1)}).slice(0,8)}
function render(s){const groups=s.groepen;const all=groups.flatMap(g=>g.resultaten||[]);const good=all.filter(r=>r.ok).length;$('summary').replaceChildren();for(const [label,val] of [['Groepen volledig bereikbaar',groups.filter(g=>g.status==='ok').length+' / '+groups.length],['JSON-endpoints',good+' / '+all.length],['API-fouten',all.length-good]]){const d=el('div');d.append(el('div',label,'muted'),el('div',val,'big'));$('summary').append(d)}
$('alerts').replaceChildren();if(!s.waarschuwingen.length)$('alerts').append(el('p','Geen API-fouten of niet-lege bronmeldingen aangetroffen. Dit is geen bewijs van een risicovrije teelt.'));for(const a of s.waarschuwingen){const d=el('div',undefined,'alert '+(a.niveau==='rood'?'red':''));d.append(el('strong',a.groep+' — '+a.tekst));const det=el('details');det.append(el('summary','Bekijk details'),el('pre',pretty(a.details)));d.append(det);$('alerts').append(d)}
$('groups').replaceChildren();for(const g of groups){const rs=g.resultaten||[],ok=rs.filter(r=>r.ok).length;const d=el('section',undefined,'panel');d.append(el('h2',g.groep+' · '+(g.naam||'Bron')),el('strong',g.status==='ok'?'Verbonden':g.status==='gedeeltelijk'?'Gedeeltelijk verbonden':'Niet bereikbaar',g.status==='ok'?'ok':g.status==='gedeeltelijk'?'partial':'bad'),el('p',ok+' / '+rs.length+' endpoints','muted'));const bar=el('div',undefined,'bar'),i=el('i');i.style.width=(rs.length?100*ok/rs.length:0)+'%';bar.append(i);d.append(bar);const first=rs.find(r=>r.ok);if(first){const f=fields(first.data);if(f.length){d.append(el('p','Velden uit '+first.endpoint+' (originele eenheden)','muted'));const m=el('div',undefined,'metrics');for(const [k,v] of f){const c=el('div',undefined,'metric');c.append(el('span',k,'muted'),el('b',String(v)));m.append(c)}d.append(m)}}for(const r of rs){const det=el('details');det.append(el('summary',(r.ok?'✓ ':'✗ ')+r.endpoint,r.ok?'ok':'bad'),el('pre',pretty(r.ok?r.data:r.error)));d.append(det)}$('groups').append(d)} }
let busy=false;async function load(force=false){if(busy)return;busy=true;$('refresh').disabled=true;$('state').textContent='Data ophalen...';try{const r=await fetch('/dashboard-data?ververs='+force,{cache:'no-store'});if(!r.ok)throw Error('HTTP '+r.status);const s=await r.json();render(s);$('state').textContent='Laatst opgehaald: '+new Date(s.opgehaald_utc).toLocaleString('nl-NL')+' | Automatische verversing: 5 minuten'}catch(e){$('state').textContent='Verversen mislukt: '+e.message+' — eventueel getoonde data zijn van de vorige ophaling.'}finally{busy=false;$('refresh').disabled=false}}$('refresh').onclick=()=>load(true);load();setInterval(()=>load(),300000);
</script></body></html>'''
