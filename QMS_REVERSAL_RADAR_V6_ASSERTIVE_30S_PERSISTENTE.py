#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
QMS REVERSAL RADAR V5 - AUTO CALIBRATION 5S
Somente leitura. Nunca envia ordens.
Padrões exclusivos: TOPO DUPLO (PUT) e FUNDO DUPLO (CALL).

Dependência externa:
    pip install iqoptionapi

Variáveis opcionais:
    IQ_EMAIL
    IQ_PASSWORD

Arquivos criados na mesma pasta:
    01_CANDLES_REVERSAO.csv
    02_INDICADORES_REVERSAO.csv
    03_PADROES_REVERSAO.csv
    04_ENTRADAS_REVERSAO.csv
    05_PARAMETROS_EXECUCAO.csv
    06_RESULTADOS.csv
    07_CALIBRACAO.csv
    qms_v5_estado.sqlite3
    qms_v5_config.json

NOTAS:
- A API precisa realmente fornecer candles de 5 segundos.
- O programa interrompe a análise se não validar o timeframe.
- Só candles fechados são analisados.
- A antecipação no segundo teste é uma hipótese, não confirmação.
- A calibração não é garantia de lucro; exige amostra e validação temporal.
"""

import csv
import os
import sys
import time
import json
import math
import uuid
import sqlite3
import logging
import getpass
from pathlib import Path
from datetime import datetime
from statistics import mean

# =========================== CONFIGURAÇÃO FIXA ===========================
ATIVO = "EURUSD"
TIMEFRAME = 5
QUANTIDADE_CANDLES = 240
INTERVALO_CONSULTA_API = 1.0
CONTA = "PRACTICE"                 # PRACTICE ou REAL; nenhuma ordem é enviada
MODO = "SOMENTE_LEITURA"
EXPIRACAO_SEGUNDOS = 30          # validação fixa após o horário da entrada
SOMENTE_PADROES_ASSERTIVOS = True # só emite sinal com rejeição + desaceleração + candle alinhado

# Padrão duplo
TOLERANCIA_EXTREMOS_PCT_RANGE = 0.22
SEPARACAO_MINIMA_PIVOS = 3
SEPARACAO_MAXIMA_PIVOS = 45
JANELA_PIVO = 2

# Rejeição / antecipação
PAVIO_MINIMO_FRACAO_RANGE = 0.25
FECHAMENTO_REJEICAO_FRACAO = 0.60
MIN_DESACELERACAO = 0.08
MOMENTUM_PERIODO = 5
ATR_PERIODO = 14
EMA_CURTA = 5
EMA_LONGA = 13

# Qualidade / alvo
PONTUACAO_MINIMA_EARLY = 65
PONTUACAO_MINIMA_CONFIRMED_EARLY = 78
DISTANCIA_MINIMA_ALVO_ATR = 0.50
EXTREMO_INVALIDACAO_ATR = 0.18
MAX_MOVIMENTO_CONTRA_ATR = 0.65

# Avaliação
AVALIAR_APOS_CANDLES = (1, 3, 6, 12)
ALVO_MULTIPLO_ATR = 0.50
JANELA_CALIBRACAO_CANDLES = 300
MIN_AMOSTRA_CALIBRACAO = 30
MIN_AMOSTRA_VALIDACAO = 12
INTERVALO_CALIBRACAO_SEGUNDOS = 300
MAX_MUDANCA_SCORE = 5
MAX_MUDANCA_TOLERANCIA = 0.02
MAX_MUDANCA_PAVIO = 0.03
MAX_MUDANCA_DESACELERACAO = 0.03
CALIBRACAO_ATIVA = True
SCORE_EARLY_DIRECAO = {"CALL": PONTUACAO_MINIMA_EARLY, "PUT": PONTUACAO_MINIMA_EARLY}
CONFIG_ID_ATUAL = "BASELINE"

PASTA_SAIDA = Path(__file__).resolve().parent
DB_PATH = PASTA_SAIDA / "qms_v5_estado.sqlite3"
CONFIG_PATH = PASTA_SAIDA / "qms_v5_config.json"

ARQUIVOS = {
    "candles": PASTA_SAIDA / "01_CANDLES_REVERSAO.csv",
    "indicadores": PASTA_SAIDA / "02_INDICADORES_REVERSAO.csv",
    "padroes": PASTA_SAIDA / "03_PADROES_REVERSAO.csv",
    "entradas": PASTA_SAIDA / "04_ENTRADAS_REVERSAO.csv",
    "parametros": PASTA_SAIDA / "05_PARAMETROS_EXECUCAO.csv",
    "resultados": PASTA_SAIDA / "06_RESULTADOS.csv",
    "calibracao": PASTA_SAIDA / "07_CALIBRACAO.csv",
}

CAMPOS = {
    "candles": ["timestamp","datetime","ativo","timeframe","open","high","low","close","volume","range","body","upper_wick","lower_wick","direction"],
    "indicadores": ["timestamp","ativo","timeframe","close","ema_curta","ema_longa","momentum","momentum_anterior","desaceleracao","atr","range_medio","rsi_aprox","forca_corpo","pavio_superior_frac","pavio_inferior_frac"],
    "padroes": ["timestamp","datetime","ativo","timeframe","padrao","estado","direcao","preco_extremo_1","preco_extremo_2","diferenca_extremos","separacao_candles","neckline","distancia_neckline","rejeicao","desaceleracao","pontuacao","motivos","preco_referencia","alvo_estimado","distancia_alvo","distancia_alvo_atr","invalidacao","config_id"],
    "entradas": ["signal_id","timestamp","datetime","ativo","timeframe","evento","estado","direcao","preco_sinal","pontuacao","padrao","alvo_estimado","distancia_alvo","distancia_alvo_atr","stop_estrutural","motivo_aprovacao_cancelamento","config_id","ema_curta","ema_longa","momentum","desaceleracao","atr","rsi_aprox","pavio_superior_frac","pavio_inferior_frac","resultado_1c","resultado_3c","resultado_6c","resultado_12c","horario_entrada","horario_expiracao","preco_expiracao","resultado_30s"],
    "parametros": ["timestamp","datetime","config_id","ativo","timeframe","conta","tolerancia_extremos_pct_range","separacao_minima_pivos","separacao_maxima_pivos","pavio_minimo","fechamento_rejeicao","min_desaceleracao","pontuacao_early","pontuacao_confirmed_early","atr_periodo","ema_curta","ema_longa","momentum_periodo","distancia_minima_alvo_atr","extremo_invalidacao_atr","intervalo_consulta_api","calibracao_ativa","modo"],
    "resultados": ["signal_id","timestamp_sinal","datetime_sinal","ativo","timeframe","direcao","padrao","estado","preco_sinal","alvo","invalidez","atr_sinal","config_id","resultado_1c","resultado_3c","resultado_6c","resultado_12c","primeiro_evento","candles_ate_evento","preco_evento","mfe_atr","mae_atr","fechamento_12c","status","horario_entrada","horario_expiracao","preco_expiracao","resultado_30s","variacao_30s"],
    "calibracao": ["timestamp","datetime","config_id_anterior","config_id_novo","direcao","amostra_total","amostra_treino","amostra_validacao","acerto_baseline","acerto_candidato","score_antes","score_depois","tolerancia_antes","tolerancia_depois","pavio_antes","pavio_depois","decisao","motivo"],
}

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s", datefmt="%H:%M:%S")
log = logging.getLogger("QMS-V5")

def agora():
    return int(time.time())

def data_hora(ts):
    return datetime.fromtimestamp(int(ts)).strftime("%Y-%m-%d %H:%M:%S")

def n(x, casas=8):
    try:
        return round(float(x), casas)
    except (TypeError, ValueError):
        return ""

def garantir_csvs():
    PASTA_SAIDA.mkdir(parents=True, exist_ok=True)
    for k, path in ARQUIVOS.items():
        campos = CAMPOS[k]
        if not path.exists() or path.stat().st_size == 0:
            with path.open("w", newline="", encoding="utf-8-sig") as f:
                csv.DictWriter(f, fieldnames=campos).writeheader()
            continue
        # Migra cabeçalho antigo sem apagar as colunas/linhas já coletadas.
        try:
            with path.open("r", newline="", encoding="utf-8-sig") as f:
                reader = csv.DictReader(f)
                antigo = reader.fieldnames or []
                if antigo != campos:
                    linhas = list(reader)
                    tmp = path.with_suffix(path.suffix + ".tmp")
                    with tmp.open("w", newline="", encoding="utf-8-sig") as out:
                        writer = csv.DictWriter(out, fieldnames=campos)
                        writer.writeheader()
                        for linha in linhas:
                            writer.writerow({c: linha.get(c, "") for c in campos})
                    tmp.replace(path)
        except Exception as exc:
            log.warning("Não foi possível migrar o CSV %s: %s", path.name, exc)

def gravar_csv(chave, linha):
    registro = {campo: linha.get(campo, "") for campo in CAMPOS[chave]}
    with ARQUIVOS[chave].open("a", newline="", encoding="utf-8-sig") as f:
        csv.DictWriter(f, fieldnames=CAMPOS[chave]).writerow(registro)

def db():
    con = sqlite3.connect(DB_PATH, timeout=20)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA journal_mode=WAL")
    con.execute("PRAGMA synchronous=FULL")
    return con

def iniciar_banco():
    with db() as con:
        con.execute("""CREATE TABLE IF NOT EXISTS pendentes (
            signal_id TEXT PRIMARY KEY, payload TEXT NOT NULL, timestamp_sinal INTEGER NOT NULL,
            avaliados TEXT NOT NULL DEFAULT '{}', mfe REAL NOT NULL DEFAULT 0,
            mae REAL NOT NULL DEFAULT 0, primeiro_evento TEXT NOT NULL DEFAULT '',
            candles_evento INTEGER NOT NULL DEFAULT 0, preco_evento REAL NOT NULL DEFAULT 0
        )""")
        con.execute("""CREATE TABLE IF NOT EXISTS processados (
            timestamp INTEGER PRIMARY KEY
        )""")
        con.execute("""CREATE TABLE IF NOT EXISTS sinais (
            signal_id TEXT PRIMARY KEY, timestamp INTEGER NOT NULL, direcao TEXT NOT NULL,
            config_id TEXT NOT NULL, payload TEXT NOT NULL
        )""")
        con.execute("""CREATE TABLE IF NOT EXISTS config_history (
            config_id TEXT PRIMARY KEY, timestamp INTEGER NOT NULL, payload TEXT NOT NULL
        )""")
        con.execute("CREATE TABLE IF NOT EXISTS meta (chave TEXT PRIMARY KEY, valor TEXT NOT NULL)")
        # Banco local é a fonte permanente dos dados; CSVs são cópias para consulta.
        con.execute("CREATE TABLE IF NOT EXISTS candles (timestamp INTEGER PRIMARY KEY, payload TEXT NOT NULL)")
        con.execute("CREATE TABLE IF NOT EXISTS indicadores (timestamp INTEGER PRIMARY KEY, payload TEXT NOT NULL)")
        con.execute("CREATE TABLE IF NOT EXISTS padroes (timestamp INTEGER NOT NULL, padrao TEXT NOT NULL, payload TEXT NOT NULL, PRIMARY KEY(timestamp,padrao))")
        con.execute("CREATE TABLE IF NOT EXISTS resultados (signal_id TEXT PRIMARY KEY, payload TEXT NOT NULL)")

def carregar_config():
    global TOLERANCIA_EXTREMOS_PCT_RANGE, PAVIO_MINIMO_FRACAO_RANGE
    global MIN_DESACELERACAO, PONTUACAO_MINIMA_EARLY
    global PONTUACAO_MINIMA_CONFIRMED_EARLY, SCORE_EARLY_DIRECAO, CONFIG_ID_ATUAL
    if not CONFIG_PATH.exists():
        salvar_config("BASELINE")
        return
    try:
        d = json.loads(CONFIG_PATH.read_text(encoding="utf-8"))
        TOLERANCIA_EXTREMOS_PCT_RANGE = float(d.get("tolerancia", TOLERANCIA_EXTREMOS_PCT_RANGE))
        PAVIO_MINIMO_FRACAO_RANGE = float(d.get("pavio_minimo", PAVIO_MINIMO_FRACAO_RANGE))
        MIN_DESACELERACAO = float(d.get("min_desaceleracao", MIN_DESACELERACAO))
        PONTUACAO_MINIMA_EARLY = int(d.get("score_early", PONTUACAO_MINIMA_EARLY))
        PONTUACAO_MINIMA_CONFIRMED_EARLY = int(d.get("score_confirmed", PONTUACAO_MINIMA_CONFIRMED_EARLY))
        SCORE_EARLY_DIRECAO.update(d.get("score_early_direcao", {}))
        CONFIG_ID_ATUAL = d.get("config_id", "CARREGADA")
        log.info("Configuração carregada: %s", CONFIG_ID_ATUAL)
    except Exception as e:
        log.warning("Configuração inválida; usando baseline: %s", e)
        salvar_config("BASELINE")

def config_atual():
    return {
        "config_id": CONFIG_ID_ATUAL,
        "score_early_direcao": SCORE_EARLY_DIRECAO,
        "tolerancia": TOLERANCIA_EXTREMOS_PCT_RANGE,
        "pavio_minimo": PAVIO_MINIMO_FRACAO_RANGE,
        "min_desaceleracao": MIN_DESACELERACAO,
        "score_early": PONTUACAO_MINIMA_EARLY,
        "score_confirmed": PONTUACAO_MINIMA_CONFIRMED_EARLY,
        "ema_curta": EMA_CURTA, "ema_longa": EMA_LONGA,
        "momentum_periodo": MOMENTUM_PERIODO, "atr_periodo": ATR_PERIODO,
        "timeframe": TIMEFRAME, "ativo": ATIVO, "conta": CONTA
    }

def salvar_config(motivo="INICIAL"):
    global CONFIG_ID_ATUAL
    if motivo == "ATUAL":
        return CONFIG_ID_ATUAL
    if CONFIG_ID_ATUAL == "BASELINE" or motivo.startswith("AUTOCALIBRACAO"):
        CONFIG_ID_ATUAL = str(uuid.uuid4())[:12]
    d = config_atual()
    d["config_id"] = CONFIG_ID_ATUAL
    if motivo != "INICIAL":
        d["motivo"] = motivo
    CONFIG_PATH.write_text(json.dumps(d, indent=2, ensure_ascii=False), encoding="utf-8")
    with db() as con:
        con.execute("INSERT OR REPLACE INTO config_history(config_id,timestamp,payload) VALUES(?,?,?)",
                    (d["config_id"], agora(), json.dumps(d, ensure_ascii=False)))
    return d["config_id"]

def parametros_snapshot():
    cid = salvar_config("SNAPSHOT")
    gravar_csv("parametros", {
        "timestamp": agora(), "datetime": data_hora(agora()), "config_id": cid,
        "ativo": ATIVO, "timeframe": TIMEFRAME, "conta": CONTA,
        "tolerancia_extremos_pct_range": TOLERANCIA_EXTREMOS_PCT_RANGE,
        "separacao_minima_pivos": SEPARACAO_MINIMA_PIVOS,
        "separacao_maxima_pivos": SEPARACAO_MAXIMA_PIVOS,
        "pavio_minimo": PAVIO_MINIMO_FRACAO_RANGE,
        "fechamento_rejeicao": FECHAMENTO_REJEICAO_FRACAO,
        "min_desaceleracao": MIN_DESACELERACAO,
        "pontuacao_early": PONTUACAO_MINIMA_EARLY,
        "pontuacao_confirmed_early": PONTUACAO_MINIMA_CONFIRMED_EARLY,
        "atr_periodo": ATR_PERIODO, "ema_curta": EMA_CURTA, "ema_longa": EMA_LONGA,
        "momentum_periodo": MOMENTUM_PERIODO,
        "distancia_minima_alvo_atr": DISTANCIA_MINIMA_ALVO_ATR,
        "extremo_invalidacao_atr": EXTREMO_INVALIDACAO_ATR,
        "intervalo_consulta_api": INTERVALO_CONSULTA_API,
        "calibracao_ativa": CALIBRACAO_ATIVA, "modo": MODO
    })
    return cid

def candle_normalizado(raw):
    ts = int(raw.get("from", raw.get("at", 0)))
    o = float(raw.get("open", 0)); h = float(raw.get("max", raw.get("high", 0)))
    lo = float(raw.get("min", raw.get("low", 0))); cl = float(raw.get("close", 0))
    to = int(raw.get("to", ts + TIMEFRAME - 1))
    if ts <= 0 or not all(math.isfinite(v) for v in (o,h,lo,cl)):
        raise ValueError("Candle contém timestamp/preço inválido.")
    if h < max(o,cl,lo) or lo > min(o,cl,h):
        raise ValueError("OHLC inconsistente recebido da API.")
    return {"timestamp":ts,"open":o,"high":h,"low":lo,"close":cl,
            "volume":float(raw.get("volume",0) or 0),"to":to}

def ema(vals, periodo):
    if not vals: return 0.0
    a = 2.0/(periodo+1.0); out = float(vals[0])
    for v in vals[1:]: out = a*float(v)+(1-a)*out
    return out

def calcular_atr(cs, periodo=ATR_PERIODO):
    trs=[]
    for i in range(1,len(cs)):
        c,p=cs[i],cs[i-1]
        trs.append(max(c["high"]-c["low"],abs(c["high"]-p["close"]),abs(c["low"]-p["close"])))
    return mean(trs[-periodo:]) if trs else 0.0

def calcular_rsi(closes, periodo=14):
    if len(closes)<periodo+1: return 50.0
    ds=[closes[i]-closes[i-1] for i in range(len(closes)-periodo,len(closes))]
    g=mean([max(x,0) for x in ds]); p=mean([max(-x,0) for x in ds])
    if p==0: return 100.0 if g>0 else 50.0
    return 100-(100/(1+g/p))

def indicadores(cs):
    closes=[x["close"] for x in cs]; c=cs[-1]
    rg=max(c["high"]-c["low"],1e-12)
    corpo=abs(c["close"]-c["open"])
    up=c["high"]-max(c["open"],c["close"])
    low=min(c["open"],c["close"])-c["low"]
    mom=closes[-1]-closes[-1-MOMENTUM_PERIODO] if len(closes)>MOMENTUM_PERIODO else 0
    mp=closes[-2]-closes[-2-MOMENTUM_PERIODO] if len(closes)>MOMENTUM_PERIODO+1 else mom
    desac=max(0,(abs(mp)-abs(mom))/abs(mp)) if abs(mp)>1e-12 else 0
    ranges=[x["high"]-x["low"] for x in cs[-ATR_PERIODO:]]
    return {"ema_curta":ema(closes[-max(EMA_LONGA*3,30):],EMA_CURTA),
            "ema_longa":ema(closes[-max(EMA_LONGA*3,30):],EMA_LONGA),
            "momentum":mom,"momentum_anterior":mp,"desaceleracao":desac,
            "atr":calcular_atr(cs),"range_medio":mean(ranges) if ranges else 0,
            "rsi_aprox":calcular_rsi(closes),"forca_corpo":corpo/rg,
            "pavio_superior_frac":up/rg,"pavio_inferior_frac":low/rg}

def gravar_candle(c, ind):
    rg=c["high"]-c["low"]; body=abs(c["close"]-c["open"])
    up=c["high"]-max(c["open"],c["close"])
    low=min(c["open"],c["close"])-c["low"]
    candle_row={"timestamp":c["timestamp"],"datetime":data_hora(c["timestamp"]),
        "ativo":ATIVO,"timeframe":TIMEFRAME,"open":c["open"],"high":c["high"],
        "low":c["low"],"close":c["close"],"volume":c["volume"],"range":rg,"body":body,
        "upper_wick":up,"lower_wick":low,
        "direction":"ALTA" if c["close"]>c["open"] else "BAIXA" if c["close"]<c["open"] else "DOJI"}
    ind_row={"timestamp":c["timestamp"],"ativo":ATIVO,"timeframe":TIMEFRAME,"close":c["close"],**ind}
    with db() as con:
        cur=con.execute("INSERT OR IGNORE INTO candles(timestamp,payload) VALUES(?,?)",
                        (c["timestamp"],json.dumps(candle_row,ensure_ascii=False)))
        novo=cur.rowcount==1
        con.execute("INSERT OR IGNORE INTO indicadores(timestamp,payload) VALUES(?,?)",
                    (c["timestamp"],json.dumps(ind_row,ensure_ascii=False)))
    if novo:
        gravar_csv("candles",candle_row)
        gravar_csv("indicadores",ind_row)
    return novo

def pivotos_confirmados(cs, lado):
    out=[]; w=JANELA_PIVO
    for i in range(w,len(cs)-w):
        x=cs[i]
        if lado=="TOPO":
            if all(x["high"]>=cs[j]["high"] for j in range(i-w,i+w+1) if j!=i): out.append((i,x["high"]))
        else:
            if all(x["low"]<=cs[j]["low"] for j in range(i-w,i+w+1) if j!=i): out.append((i,x["low"]))
    return out

def avaliar_padrao(cs, ind, lado):
    if len(cs)<2*JANELA_PIVO+10: return None
    atual=cs[-1]; atr=max(ind["atr"],ind["range_medio"],1e-12)
    piv=pivotos_confirmados(cs[:-1],lado)
    if not piv: return None
    i1,p1=piv[-1]; sep=(len(cs)-1)-i1
    if sep<SEPARACAO_MINIMA_PIVOS or sep>SEPARACAO_MAXIMA_PIVOS: return None
    if lado=="TOPO":
        p2=atual["high"]; reje=ind["pavio_superior_frac"]
        reje_ok=(reje>=PAVIO_MINIMO_FRACAO_RANGE and
                 atual["close"]<=atual["low"]+(atual["high"]-atual["low"])*(1-FECHAMENTO_REJEICAO_FRACAO))
        neck=min(x["low"] for x in cs[i1+1:-1]) if i1+1<len(cs)-1 else atual["low"]
        direcao="PUT"; mom_contra=ind["momentum"]<0 or ind["desaceleracao"]>=MIN_DESACELERACAO
        inval=p2+atr*EXTREMO_INVALIDACAO_ATR; padrao="TOPO_DUPLO"; alvo=neck
    else:
        p2=atual["low"]; reje=ind["pavio_inferior_frac"]
        reje_ok=(reje>=PAVIO_MINIMO_FRACAO_RANGE and
                 atual["close"]>=atual["low"]+(atual["high"]-atual["low"])*FECHAMENTO_REJEICAO_FRACAO)
        neck=max(x["high"] for x in cs[i1+1:-1]) if i1+1<len(cs)-1 else atual["high"]
        direcao="CALL"; mom_contra=ind["momentum"]>0 or ind["desaceleracao"]>=MIN_DESACELERACAO
        inval=p2-atr*EXTREMO_INVALIDACAO_ATR; padrao="FUNDO_DUPLO"; alvo=neck
    diff=abs(p2-p1); tol=max(ind["range_medio"]*TOLERANCIA_EXTREMOS_PCT_RANGE,atr*0.12)
    if diff>tol: return None
    score=30; motivos=["segundo teste próximo do primeiro extremo"]
    if reje_ok: score+=25; motivos.append("rejeição por pavio/fechamento")
    else: motivos.append("rejeição fraca")
    if mom_contra: score+=20; motivos.append("momentum contrário ou desaceleração")
    else: motivos.append("momentum ainda não virou")
    if (direcao=="PUT" and ind["ema_curta"]<ind["ema_longa"]) or (direcao=="CALL" and ind["ema_curta"]>ind["ema_longa"]):
        score+=10; motivos.append("EMAs alinhadas à reversão")
    if (direcao=="PUT" and atual["close"]<atual["open"]) or (direcao=="CALL" and atual["close"]>atual["open"]):
        score+=10; motivos.append("candle alinhado à reversão")
    dist=abs(alvo-atual["close"]); dist_atr=dist/atr if atr else 0
    if dist_atr>=DISTANCIA_MINIMA_ALVO_ATR: score+=5; motivos.append("espaço mínimo até neckline")
    else: motivos.append("espaço até neckline reduzido")
    alinhado=(direcao=="PUT" and atual["close"]<atual["open"]) or (direcao=="CALL" and atual["close"]>atual["open"])
    limite_early = int(SCORE_EARLY_DIRECAO.get(direcao, PONTUACAO_MINIMA_EARLY))
    if (score>=max(PONTUACAO_MINIMA_CONFIRMED_EARLY, limite_early) and reje_ok and mom_contra and alinhado): estado="CONFIRMED_EARLY"
    elif score>=limite_early and not SOMENTE_PADROES_ASSERTIVOS: estado="EARLY"
    else: estado="OBSERVACAO"
    if dist_atr<DISTANCIA_MINIMA_ALVO_ATR:
        estado="CANCELADO_ALVO_PROXIMO"; motivos.append("cancelado: pouco espaço até alvo")
    if (direcao=="PUT" and atual["close"]<neck) or (direcao=="CALL" and atual["close"]>neck):
        estado="CANCELADO_MOVIMENTO_JA_ROMPIDO"; motivos.append("cancelado: neckline já rompida")
    return {"padrao":padrao,"estado":estado,"direcao":direcao,"p1":p1,"p2":p2,
        "diff":diff,"separacao":sep,"neckline":neck,"rejeicao":reje,"score":min(score,100),
        "motivos":"; ".join(motivos),"alvo":alvo,"distancia_alvo":dist,
        "distancia_alvo_atr":dist_atr,"invalidacao":inval,"atr":ind["atr"]}

def gravar_padrao(c,r,ind,cid):
    row={"timestamp":c["timestamp"],"datetime":data_hora(c["timestamp"]),
        "ativo":ATIVO,"timeframe":TIMEFRAME,"padrao":r["padrao"],"estado":r["estado"],
        "direcao":r["direcao"],"preco_extremo_1":r["p1"],"preco_extremo_2":r["p2"],
        "diferenca_extremos":r["diff"],"separacao_candles":r["separacao"],
        "neckline":r["neckline"],"distancia_neckline":r["distancia_alvo"],
        "rejeicao":r["rejeicao"],"desaceleracao":ind["desaceleracao"],
        "pontuacao":r["score"],"motivos":r["motivos"],"preco_referencia":c["close"],
        "alvo_estimado":r["alvo"],"distancia_alvo":r["distancia_alvo"],
        "distancia_alvo_atr":r["distancia_alvo_atr"],"invalidacao":r["invalidacao"],"config_id":cid}
    with db() as con:
        cur=con.execute("INSERT OR IGNORE INTO padroes(timestamp,padrao,payload) VALUES(?,?,?)",
                        (c["timestamp"],r["padrao"],json.dumps(row,ensure_ascii=False)))
        novo=cur.rowcount==1
    if novo: gravar_csv("padroes",row)
    return novo

def salvar_sinal(c,r,ind,cid):
    # Apenas padrões assertivos: segundo teste + rejeição + desaceleração/momentum
    # contrário + candle alinhado. Nunca envia ordens.
    if r["estado"] != "CONFIRMED_EARLY":
        return
    entry_ts = int(c["timestamp"] + TIMEFRAME)  # sinal fica disponível no fechamento do candle
    expiry_ts = entry_ts + EXPIRACAO_SEGUNDOS
    sid=f"{ATIVO}_{TIMEFRAME}_{entry_ts}_{r['padrao']}"
    payload={"signal_id":sid,"timestamp":entry_ts,"datetime":data_hora(entry_ts),
        "entry_ts":entry_ts,"expiry_ts":expiry_ts,
        "horario_entrada":data_hora(entry_ts),"horario_expiracao":data_hora(expiry_ts),
        "ativo":ATIVO,"timeframe":TIMEFRAME,"expiracao_segundos":EXPIRACAO_SEGUNDOS,
        "direcao":r["direcao"],"padrao":r["padrao"],"estado":r["estado"],
        "preco":c["close"],"alvo":r["alvo"],"invalidez":r["invalidacao"],
        "atr":max(ind["atr"],1e-12),"score":r["score"],"config_id":cid,
        "indicadores":ind,"distancia_alvo":r["distancia_alvo"],
        "distancia_alvo_atr":r["distancia_alvo_atr"]}
    with db() as con:
        cur=con.execute("INSERT OR IGNORE INTO sinais(signal_id,timestamp,direcao,config_id,payload) VALUES(?,?,?,?,?)",
                    (sid,entry_ts,r["direcao"],cid,json.dumps(payload)))
        novo=cur.rowcount==1
        if novo:
            con.execute("INSERT OR IGNORE INTO pendentes(signal_id,payload,timestamp_sinal) VALUES(?,?,?)",
                        (sid,json.dumps(payload),entry_ts))
    if novo:
        gravar_csv("entradas", {"signal_id":sid,"timestamp":entry_ts,"datetime":data_hora(entry_ts),
        "ativo":ATIVO,"timeframe":TIMEFRAME,"evento":"SINAL_ASSERTIVO_30S","estado":r["estado"],
        "direcao":r["direcao"],"preco_sinal":c["close"],"pontuacao":r["score"],
        "padrao":r["padrao"],"alvo_estimado":r["alvo"],"distancia_alvo":r["distancia_alvo"],
        "distancia_alvo_atr":r["distancia_alvo_atr"],"stop_estrutural":r["invalidacao"],
        "motivo_aprovacao_cancelamento":r["motivos"],"config_id":cid,
        "horario_entrada":data_hora(entry_ts),"horario_expiracao":data_hora(expiry_ts),
        **{k:ind.get(k,"") for k in ("ema_curta","ema_longa","momentum","desaceleracao","atr","rsi_aprox","pavio_superior_frac","pavio_inferior_frac")}})
    return sid

def avaliar_pendentes(candle):
    """Valida cada sinal exatamente 30s após a entrada, usando fechamento do candle 5s."""
    with db() as con:
        rows=con.execute("SELECT * FROM pendentes ORDER BY timestamp_sinal").fetchall()
    candle_close_ts = int(candle["timestamp"] + TIMEFRAME)
    for row in rows:
        p=json.loads(row["payload"])
        entry_ts=int(p.get("entry_ts", int(p.get("timestamp", row["timestamp_sinal"])) + TIMEFRAME))
        expiry_ts=int(p.get("expiry_ts", entry_ts + EXPIRACAO_SEGUNDOS))
        if candle_close_ts < expiry_ts:
            continue
        # O candle precisa fechar exatamente no vencimento. Se houve lacuna,
        # não inventamos preço nem deslocamos a expiração.
        if candle_close_ts != expiry_ts:
            resultado="SEM_COTACAO_EXATA"
            preco_exp=""
            variacao=""
        else:
            preco_exp=float(candle["close"])
            preco_entrada=float(p["preco"])
            variacao=(preco_exp-preco_entrada) if p["direcao"]=="CALL" else (preco_entrada-preco_exp)
            resultado="VITORIA" if variacao>0 else "DERROTA" if variacao<0 else "EMPATE"
        delta = (preco_exp-float(p["preco"])) if preco_exp!="" else ""
        resultado_row={
            "signal_id":row["signal_id"],"timestamp_sinal":entry_ts,
            "datetime_sinal":data_hora(entry_ts),"ativo":p.get("ativo",ATIVO),
            "timeframe":TIMEFRAME,"direcao":p["direcao"],"padrao":p["padrao"],
            "estado":p["estado"],"preco_sinal":p["preco"],"alvo":p["alvo"],
            "invalidez":p["invalidez"],"atr_sinal":p["atr"],"config_id":p["config_id"],
            "resultado_1c":"","resultado_3c":"","resultado_6c":"","resultado_12c":"",
            "primeiro_evento":"","candles_ate_evento":"","preco_evento":"",
            "mfe_atr":"","mae_atr":"","fechamento_12c":"",
            "status":"CONCLUIDO_30S" if resultado!="SEM_COTACAO_EXATA" else "EXPIRACAO_SEM_COTACAO",
            "horario_entrada":data_hora(entry_ts),"horario_expiracao":data_hora(expiry_ts),
            "preco_expiracao":preco_exp,"resultado_30s":resultado,"variacao_30s":variacao
        }
        with db() as con:
            cur=con.execute("INSERT OR IGNORE INTO resultados(signal_id,payload) VALUES(?,?)",
                            (row["signal_id"],json.dumps(resultado_row,ensure_ascii=False)))
            if cur.rowcount==1:
                gravar_csv("resultados",resultado_row)
                gravar_csv("entradas",{
                    "signal_id":row["signal_id"],"timestamp":entry_ts,
                    "datetime":data_hora(entry_ts),"ativo":p.get("ativo",ATIVO),
                    "timeframe":TIMEFRAME,"evento":"VALIDACAO_EXPIRACAO_30S",
                    "estado":p["estado"],"direcao":p["direcao"],"preco_sinal":p["preco"],
                    "pontuacao":p["score"],"padrao":p["padrao"],
                    "config_id":p["config_id"],"horario_entrada":data_hora(entry_ts),
                    "horario_expiracao":data_hora(expiry_ts),"preco_expiracao":preco_exp,
                    "resultado_30s":resultado
                })
            con.execute("DELETE FROM pendentes WHERE signal_id=?",(row["signal_id"],))

def ler_resultados():
    with db() as con:
        rows=con.execute("SELECT payload FROM resultados ORDER BY json_extract(payload,'$.timestamp_sinal')").fetchall()
    return [json.loads(r["payload"]) for r in rows]

def taxa_sucesso(rows):
    valid=[r for r in rows if r.get("resultado_30s") in ("VITORIA","DERROTA")]
    if not valid: return 0.0,0
    wins=sum(1 for r in valid if r["resultado_30s"]=="VITORIA")
    return wins/len(valid),len(valid)

def aplicar_calibracao():
    """Auto-calibração conservadora: só resultados 30s completos e padrões assertivos."""
    global SCORE_EARLY_DIRECAO
    if not CALIBRACAO_ATIVA:
        return
    with db() as con:
        row=con.execute("SELECT valor FROM meta WHERE chave='ultima_calibracao'").fetchone()
    ultima=int(row["valor"]) if row else 0
    if agora()-ultima<INTERVALO_CALIBRACAO_SEGUNDOS:
        return
    rows=ler_resultados()
    eligible=[r for r in rows if r.get("resultado_30s") in ("VITORIA","DERROTA")]
    if not eligible:
        with db() as con:
            con.execute("INSERT OR REPLACE INTO meta(chave,valor) VALUES('ultima_calibracao',?)",(str(agora()),))
        return

    for direcao in ("CALL","PUT"):
        rr=[r for r in eligible if r.get("direcao")==direcao]
        rr=rr[-JANELA_CALIBRACAO_CANDLES:]
        if len(rr)<MIN_AMOSTRA_CALIBRACAO:
            continue
        split=int(len(rr)*0.70)
        treino,validacao=rr[:split],rr[split:]
        if len(validacao)<MIN_AMOSTRA_VALIDACAO:
            continue
        with db() as con:
            sigs=con.execute("SELECT payload FROM sinais WHERE direcao=?",(direcao,)).fetchall()
        byid={}
        for item in sigs:
            try:
                q=json.loads(item["payload"]); byid[q["signal_id"]]=q
            except Exception:
                continue

        def filtrar_por_score(amostra, limite):
            escolhidos=[]
            for resultado in amostra:
                q=byid.get(resultado.get("signal_id"))
                if q and float(q.get("score",0))>=limite:
                    escolhidos.append(resultado)
            return escolhidos

        limite_atual=max(PONTUACAO_MINIMA_CONFIRMED_EARLY,
                         int(SCORE_EARLY_DIRECAO.get(direcao,PONTUACAO_MINIMA_CONFIRMED_EARLY)))
        base_val=filtrar_por_score(validacao,limite_atual)
        taxa_base,n_base=taxa_sucesso(base_val)
        if n_base<MIN_AMOSTRA_VALIDACAO:
            continue
        opcoes=[]
        # Nunca relaxar abaixo do limite de padrão confirmado/forte.
        for limite in (78,82,86,90,94):
            amostra=filtrar_por_score(treino,limite)
            taxa,quantidade=taxa_sucesso(amostra)
            if quantidade>=MIN_AMOSTRA_VALIDACAO:
                opcoes.append((taxa,quantidade,limite))
        if not opcoes:
            continue
        # Prioriza taxa de acerto; em empate, maior amostra.
        taxa_treino,n_treino,limite_candidato=max(opcoes,key=lambda z:(z[0],z[1]))
        cand_val=filtrar_por_score(validacao,limite_candidato)
        taxa_cand,n_cand=taxa_sucesso(cand_val)
        antes=limite_atual
        decisao="MANTER"
        motivo="Candidato não comprovou melhora fora da amostra."
        cid=CONFIG_ID_ATUAL
        # Só aplica se validação independente mantém >=60% e melhora >=5 pontos percentuais.
        if (n_cand>=MIN_AMOSTRA_VALIDACAO and taxa_cand>=0.60 and
            taxa_cand>=taxa_base+0.05 and limite_candidato!=limite_atual):
            SCORE_EARLY_DIRECAO[direcao]=max(78,min(94,limite_candidato))
            cid=salvar_config("AUTOCALIBRACAO_ASSERTIVA_"+direcao)
            decisao="APLICAR_PROXIMOS_SINAIS"
            motivo="Aprovado em validação temporal independente: acerto >=60% e ganho >=5 p.p."
        gravar_csv("calibracao",{
            "timestamp":agora(),"datetime":data_hora(agora()),
            "config_id_anterior":CONFIG_ID_ATUAL,"config_id_novo":cid,"direcao":direcao,
            "amostra_total":len(rr),"amostra_treino":len(treino),"amostra_validacao":len(validacao),
            "acerto_baseline":round(taxa_base,4),"acerto_candidato":round(taxa_cand,4),
            "score_antes":antes,"score_depois":SCORE_EARLY_DIRECAO[direcao],
            "tolerancia_antes":TOLERANCIA_EXTREMOS_PCT_RANGE,
            "tolerancia_depois":TOLERANCIA_EXTREMOS_PCT_RANGE,
            "pavio_antes":PAVIO_MINIMO_FRACAO_RANGE,
            "pavio_depois":PAVIO_MINIMO_FRACAO_RANGE,
            "decisao":decisao,"motivo":motivo})
        log.info("AUTO-CALIBRAÇÃO ASSERTIVA %s | baseline %.1f%% (%d) | candidato %.1f%% (%d) | %s",
                 direcao,taxa_base*100,n_base,taxa_cand*100,n_cand,decisao)
    with db() as con:
        con.execute("INSERT OR REPLACE INTO meta(chave,valor) VALUES('ultima_calibracao',?)",(str(agora()),))

def conectar():
    try:
        from iqoptionapi.stable_api import IQ_Option
    except ImportError:
        raise RuntimeError("Biblioteca ausente. No Pydroid execute: pip install iqoptionapi")
    email=os.getenv("IQ_EMAIL") or input("E-mail IQ Option: ").strip()
    senha=os.getenv("IQ_PASSWORD") or getpass.getpass("Senha IQ Option (não será exibida): ")
    api=IQ_Option(email,senha)
    ok,reason=api.connect()
    if not ok: raise RuntimeError(f"Falha na conexão: {reason}")
    try: api.change_balance(CONTA)
    except Exception as e: log.warning("Não foi possível selecionar conta %s: %s",CONTA,e)
    log.info("Conectado | conta configurada %s | SOMENTE LEITURA",CONTA)
    return api

def obter_candles(api):
    raw=api.get_candles(ATIVO,TIMEFRAME,QUANTIDADE_CANDLES,time.time())
    if not raw: return []
    cs=[candle_normalizado(x) for x in raw]
    cs.sort(key=lambda x:x["timestamp"])
    limite=agora()-TIMEFRAME
    fechados=[c for c in cs if c["timestamp"]+TIMEFRAME<=limite]
    unicos={c["timestamp"]:c for c in fechados}
    return [unicos[k] for k in sorted(unicos)]

def validar_intervalo(cs):
    if len(cs)<40: return False,"Histórico insuficiente."
    diffs=[cs[i]["timestamp"]-cs[i-1]["timestamp"] for i in range(1,len(cs))]
    validos=[d for d in diffs if d>0]
    if not validos: return False,"Não foi possível validar intervalos."
    prop=sum(d==TIMEFRAME for d in validos)/len(validos)
    if prop<0.70:
        return False,f"API não confirmou candles reais de {TIMEFRAME}s. Intervalos: {sorted(set(validos))[:10]}"
    return True,"Candles reais de 5s validados."

def mostrar_painel(c,ind,r,cid):
    print("\n"+"="*72)
    print("       QMS REVERSAL RADAR V5 | ASSERTIVE AUTO-CALIBRATION")
    print("="*72)
    print(f"ATIVO {ATIVO} | TIMEFRAME {TIMEFRAME}s | EXPIRAÇÃO {EXPIRACAO_SEGUNDOS}s | CONTA {CONTA} | CONFIG {cid}")
    print(f"CANDLE FECHADO {data_hora(c['timestamp'])} | PREÇO {c['close']:.8f}")
    print(f"ATR {ind['atr']:.8f} | RSI {ind['rsi_aprox']:.1f} | MOMENTUM {ind['momentum']:.8f}")
    print(f"EMA {EMA_CURTA} {ind['ema_curta']:.8f} | EMA {EMA_LONGA} {ind['ema_longa']:.8f}")
    if r:
        print(f"{r['padrao']} | {r['direcao']} | {r['estado']} | SCORE {r['score']}/100")
        print(f"EXTREMOS {r['p1']:.8f} / {r['p2']:.8f} | NECKLINE/ALVO {r['alvo']:.8f}")
        print(f"DISTÂNCIA ALVO {r['distancia_alvo']:.8f} ({r['distancia_alvo_atr']:.2f} ATR)")
        print("CRITÉRIOS:",r["motivos"])
        if r["estado"] in ("EARLY","CONFIRMED_EARLY"):
            print("*** SINAL ANTECIPADO REGISTRADO; NÃO É ORDEM ***")
    else:
        print("Monitorando exclusivamente topo duplo e fundo duplo...")
    with db() as con:
        pend=con.execute("SELECT COUNT(*) AS n FROM pendentes").fetchone()["n"]
    print(f"AVALIAÇÕES PENDENTES: {pend}")
    print("SOMENTE LEITURA | SEM ENVIO DE ORDENS")
    print("="*72)

def consultar_historico_local():
    """Consulta o histórico persistido sem conectar à IQ Option."""
    with db() as con:
        counts={t:con.execute(f"SELECT COUNT(*) AS n FROM {t}").fetchone()["n"]
                for t in ("candles","indicadores","padroes","sinais","pendentes","resultados")}
        ultima=con.execute("SELECT MAX(timestamp) AS t FROM candles").fetchone()["t"]
        ultimos=con.execute("SELECT payload FROM padroes ORDER BY timestamp DESC LIMIT 10").fetchall()
    print("\n"+"="*64)
    print("QMS V5 | CONSULTA DO HISTÓRICO LOCAL (SEM CONEXÃO)")
    print("="*64)
    for k,v in counts.items(): print(f"{k.upper():18s}: {v}")
    print("Último candle salvo:", data_hora(ultima) if ultima else "nenhum")
    print("\nÚltimos padrões registrados:")
    if ultimos:
        for item in ultimos:
            q=json.loads(item["payload"])
            print(f"{data_hora(q['timestamp'])} | {q['padrao']} | {q['direcao']} | {q['estado']} | score {q['pontuacao']}")
    else:
        print("Nenhum padrão registrado ainda.")
    print("\nOs dados completos permanecem no arquivo qms_v5_estado.sqlite3.")


def main():
    garantir_csvs(); iniciar_banco(); carregar_config()
    print("\nQMS REVERSAL RADAR V5 | 5 SEGUNDOS")
    print("1 - Continuar monitoramento e coleta (retoma banco existente)")
    print("2 - Consultar somente os dados já salvos (sem conectar)")
    escolha=input("Escolha: ").strip() or "1"
    if escolha == "2":
        consultar_historico_local()
        return
    cid=parametros_snapshot()
    with db() as con:
        total_salvos=con.execute("SELECT COUNT(*) AS n FROM candles").fetchone()["n"]
        ultimo_salvo=con.execute("SELECT MAX(timestamp) AS t FROM candles").fetchone()["t"]
    log.info("Banco persistente carregado: %d candles | último: %s", total_salvos, data_hora(ultimo_salvo) if ultimo_salvo else "vazio")
    log.info("QMS V5 iniciado. Saída: %s",PASTA_SAIDA)
    log.info("Padrões exclusivos: topo duplo/fundo duplo | expiração fixa 30s | somente sinais assertivos.")
    api=conectar()
    ultimo=None
    ultimo_calibracao=0
    try:
        while True:
            try:
                cs=obter_candles(api)
                if len(cs)<40:
                    log.warning("Aguardando histórico suficiente: %d candles",len(cs))
                    time.sleep(INTERVALO_CONSULTA_API); continue
                ok,msg=validar_intervalo(cs)
                if not ok:
                    log.error(msg); log.error("Interrompido para impedir análise de timeframe incorreto."); break
                cache=cs[-QUANTIDADE_CANDLES:]
                # Na inicialização, reavaliar pendências históricas com candles desde o último.
                if ultimo is None:
                    with db() as con:
                        row=con.execute("SELECT MAX(timestamp) AS t FROM processados").fetchone()
                    ultimo=int(row["t"]) if row and row["t"] else cache[-1]["timestamp"]-TIMEFRAME
                    if cache[0]["timestamp"] > ultimo + TIMEFRAME:
                        log.warning("Há uma lacuna entre o último registro salvo e o histórico retornado pela API. A API fornece apenas os candles recentes disponíveis; o programa não inventará candles ausentes.")
                novos=[c for c in cache if c["timestamp"]>ultimo]
                for c in novos:
                    # Avaliar pendências antes de analisar novo sinal.
                    avaliar_pendentes(c)
                    idx=next((i for i,x in enumerate(cache) if x["timestamp"]==c["timestamp"]),None)
                    if idx is None or idx<30:
                        marcar_processado(c["timestamp"]); ultimo=c["timestamp"]; continue
                    janela=cache[:idx+1]
                    ind=indicadores(janela)
                    gravar_candle(c,ind)
                    resultados=[avaliar_padrao(janela,ind,"TOPO"),avaliar_padrao(janela,ind,"FUNDO")]
                    resultados=[x for x in resultados if x is not None]
                    r=max(resultados,key=lambda x:x["score"]) if resultados else None
                    cid=CONFIG_ID_ATUAL
                    if r:
                        gravar_padrao(c,r,ind,cid)
                        evento="SINAL_ANTECIPADO" if r["estado"] in ("EARLY","CONFIRMED_EARLY") else "OBSERVACAO_OU_CANCELAMENTO"
                        if r["estado"] != "CONFIRMED_EARLY":
                            gravar_csv("entradas", {"timestamp":c["timestamp"],"datetime":data_hora(c["timestamp"]),
                                "ativo":ATIVO,"timeframe":TIMEFRAME,"evento":evento,"estado":r["estado"],
                                "direcao":r["direcao"],"preco_sinal":c["close"],"pontuacao":r["score"],
                                "padrao":r["padrao"],"alvo_estimado":r["alvo"],"distancia_alvo":r["distancia_alvo"],
                                "distancia_alvo_atr":r["distancia_alvo_atr"],"stop_estrutural":r["invalidacao"],
                                "motivo_aprovacao_cancelamento":r["motivos"],"config_id":cid,
                                **{k:ind.get(k,"") for k in ("ema_curta","ema_longa","momentum","desaceleracao","atr","rsi_aprox","pavio_superior_frac","pavio_inferior_frac")}})
                        if r["estado"] == "CONFIRMED_EARLY":
                            salvar_sinal(c,r,ind,cid)
                    mostrar_painel(c,ind,r,cid)
                    marcar_processado(c["timestamp"]); ultimo=c["timestamp"]
                if CALIBRACAO_ATIVA and agora()-ultimo_calibracao>=INTERVALO_CALIBRACAO_SEGUNDOS:
                    aplicar_calibracao(); ultimo_calibracao=agora()
                time.sleep(INTERVALO_CONSULTA_API)
            except KeyboardInterrupt:
                log.info("Encerrado pelo usuário."); break
            except Exception as exc:
                log.exception("Erro no ciclo: %s",exc); time.sleep(3)
    finally:
        try: api.close()
        except Exception: pass
        log.info("QMS V5 encerrado. Nenhuma ordem foi enviada.")

if __name__=="__main__":
    main()
