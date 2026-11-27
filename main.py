import asyncio
import os
from datetime import datetime, timezone
from urllib.parse import urlsplit
import httpx
from fastapi import FastAPI, HTTPException

app = FastAPI(title='Centrale teeltagent', version='1.0')
SOURCES = {
    1: ('Weer', 'https://weertomaat.weertomaat.workers.dev', ['/', '/data', '/api/data']),
    2: ('Kassensoren', 'https://miscellaneous-apnic-plugin-rugs.trycloudflare.com', ['/', '/data', '/api/data']),
    3: ('Watergift', 'https://conscious-loops-methods-passes.trycloudflare.com', ['/', '/data', '/api/data']),
    4: ('Energie', 'https://sized-pension-pointed-scheme.trycloudflare.com', ['/', '/data', '/api/data']),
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
    if group <= 4 and not os.getenv(f'GROUP_{group}_PATHS'):
        # Discover documented GET endpoints without path or required query parameters.
        spec = await get_json(client, base, '/openapi.json')
        if spec['ok'] and isinstance(spec['data'], dict):
            discovered = []
            for path, methods in spec['data'].get('paths', {}).items():
                if not isinstance(methods, dict): continue
                operation = methods.get('get')
                if isinstance(operation, dict) and '{' not in path and path != '/' and not any(p.get('required') for p in methods.get('parameters', []) + operation.get('parameters', [])):
                    discovered.append(path)
            if discovered: paths = discovered[:12]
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
