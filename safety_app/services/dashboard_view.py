"""Display-only adaptation; retain original event IDs, timestamps and confidence."""
import json
from functools import lru_cache
from pathlib import Path
import pandas as pd
from services.live_configuration import risk_path
from services.artifact_http import registry_root
from services.zone_delivery import manual_export_dir
from services.zones import load_zones
import os

RISK = {'SAFE':'Segura','ATTENTION':'Atenção','PROHIBITED':'Proibida','UNCONFIGURED':'Não configurada'}
EVENT = {'ZONE_ENTER':'Entrada na zona','ZONE_EXIT':'Saída da zona','OCCUPANCY_ABOVE':'Excesso de ocupação',
         'OCCUPANCY_BELOW':'Ocupação insuficiente','DWELL_EXCEEDED':'Excesso de permanência',
         'OBJECT_STATIONARY':'Objeto estacionário','PPE_NON_COMPLIANT':'Irregularidade de EPI','CROSS_CAMERA_MATCH':'Correspondência entre câmeras'}
GRADE = {0:'0 — Sem violação',1:'1 — Baixa',2:'2 — Média',3:'3 — Alta'}

@lru_cache(maxsize=128)
def _read(path, mtime):
    try: return json.loads(Path(path).read_text(encoding='utf-8'))
    except (OSError, ValueError): return {}


def _document(path):
    try: return _read(str(path), path.stat().st_mtime_ns)
    except OSError: return {}


def zone_names():
    names = {}
    try:
        for z in load_zones(): names.setdefault(z['zone_id'],set()).add(z['name'])
    except (OSError, ValueError): pass
    roots = [registry_root(), manual_export_dir()]
    if os.getenv('A3_S1_REGISTRY_DIR'): roots.append(Path(os.environ['A3_S1_REGISTRY_DIR']))
    aid = os.getenv('A3_S1_ARTIFACT_ID','zones-a3')
    for root in roots:
        for path in root.glob(aid+'-*.json'):
            if not path.stem.rsplit('-',1)[-1].isdigit(): continue
            doc = _document(path)
            for z in doc.get('zones', []):
                if z.get('zone_id') and z.get('name'): names.setdefault(z['zone_id'],set()).add(z['name'])
    return names


def name_for(zid, decision, names):
    version = decision.get('policy_version','')
    if isinstance(version,str) and version and Path(version).name == version:
        policy = _document(risk_path().parent/'risk_policy_versions'/(version+'.json'))
        name = policy.get('zones',{}).get(zid,{}).get('name')
        if name: return name
    possible = names.get(zid,set())
    if len(possible)==1: return next(iter(possible))
    return 'Zona histórica (nome não identificado)' if zid else 'Sem zona'


def dashboard_rows(df, events, names=None):
    names = zone_names() if names is None else names
    lookup = {e['event_id']:e for e in events}
    rows=[]
    for _, row in df.iterrows():
        item=lookup.get(row['ID do evento'],{}); decision=item.get('decision',{}); payload=item.get('payload',{})
        confidence=payload.get('confidence',decision.get('confidence'))
        valid=isinstance(confidence,(int,float)) and not isinstance(confidence,bool) and 0<=confidence<=1
        at=pd.to_datetime(row['Horário da violação'],utc=True,errors='coerce')
        rows.append({'Horário':at.tz_convert('America/Sao_Paulo').strftime('%d/%m/%Y %H:%M:%S') if pd.notna(at) else '—',
            'Zona':name_for(row['Zona (ID)'],decision,names),'Risco':RISK.get(row['Risco'],row['Risco']),
            'Ocorrência':EVENT.get(row['Tipo'],row['Tipo']),'Gravidade':GRADE.get(row['Grau de violação'],row['Grau de violação']),
            'Confiança (%)':round(confidence*100,1) if valid else None,
            'Latência (s)': round(float(row['Latência Dashboard (ms)']) / 1000, 2)
                if pd.notna(row.get('Latência Dashboard (ms)')) and float(row['Latência Dashboard (ms)']) >= 0 else None})
    return pd.DataFrame(rows,columns=['Horário','Zona','Risco','Ocorrência','Gravidade','Confiança (%)','Latência (s)'])
