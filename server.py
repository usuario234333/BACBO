import json
import os
import random
import re
import secrets
import sqlite3
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import requests
from dotenv import load_dotenv
from flask import (
    Flask,
    jsonify,
    make_response,
    redirect,
    render_template,
    request,
)

load_dotenv()

BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = BASE_DIR / "dados"
DATA_DIR.mkdir(exist_ok=True)
EXEC_LOG_FILE = DATA_DIR / "execucoes_autoclick.jsonl"
SNAPSHOT_FILE = DATA_DIR / "snapshot_resultados.json"
SESSION_OVERRIDE_FILE = DATA_DIR / "session_override.json"
ACCESS_DB_FILE = DATA_DIR / "acessos.db"
ENV_FILE = BASE_DIR / ".env"

TEMPLATES_DIR = BASE_DIR / "templates"
if not TEMPLATES_DIR.exists() and (BASE_DIR / "templares").exists():
    TEMPLATES_DIR = BASE_DIR / "templares"
TEMPLATES_DIR.mkdir(exist_ok=True)

PRIMARY_API_URL = (
    "https://historic.com.br/api/player/results?gameType=1&limit=200"
)
AI_SIGNALS_API_URL = (
    "https://historic.com.br/api/player/ai-signals?gameType=1"
)
DEFAULT_LOGIN_URLS = [
    "https://api.historicbet.com/auth/login",
    "https://api.historicbet.com/login",
    "https://api.historicbet.com/signin",
    "https://api.historicbet.com/users/login",
]
DEFAULT_LOGIN_EMAIL = ""
DEFAULT_LOGIN_SENHA = ""

DEFAULT_PLATFORM_CONNECT_URL = (
    "https://trevora.net/conectar?p=5&state=049690f9773a4b6b63d9d8e10a945f45"
)
DEFAULT_PLATFORM_LOGIN_EMAIL = ""
DEFAULT_PLATFORM_LOGIN_SENHA = ""

try:
    TZ_BR = ZoneInfo("America/Sao_Paulo")
except ZoneInfoNotFoundError:
    TZ_BR = timezone(timedelta(hours=-3))


def _url_valida(raw: str | None) -> str:
    val = (raw or "").strip()
    return val if (val.startswith("http") and "](" not in val) else ""


API_URL_PRIMARY = (
    _url_valida(os.getenv("API_URL_PRIMARY"))
    or _url_valida(os.getenv("API_URL"))
    or PRIMARY_API_URL
)
API_URL = API_URL_PRIMARY
AI_SIGNALS_URL = _url_valida(os.getenv("AI_SIGNALS_URL")) or AI_SIGNALS_API_URL

HISTORIC_TOKEN = (
    os.getenv("HISTORIC_TOKEN")
    or os.getenv("API_TOKEN")
    or "a2df28d6e2232c1cb65ce5be5bcac308d9bc41e03c061321ef2b6bda191d8a6c"
).strip()
HISTORIC_COOKIE = (os.getenv("HISTORIC_COOKIE") or "").strip()
SERVER_API_KEY = (os.getenv("SERVER_API_KEY") or "").strip()
ADMIN_KEY = (os.getenv("ADMIN_KEY") or "troque-essa-chave-admin").strip()
REFERRAL_URL = (
    _url_valida(os.getenv("REFERRAL_URL"))
    or "https://trevora.net/conectar?p=5&state=049690f9773a4b6b63d9d8e10a945f45"
)
GATE_REQUIRED = (os.getenv("GATE_REQUIRED") or "true").strip().lower() in (
    "1",
    "true",
    "yes",
    "on",
)
SESSION_COOKIE_NAME = "lab_session"

INTERVALO = max(5, int(os.getenv("INTERVALO_SEGUNDOS", "15")))
AI_INTERVALO = max(3, int(os.getenv("AI_INTERVALO_SEGUNDOS", "8")))
SIGNAL_TTL_SEC = max(5, int(os.getenv("SIGNAL_TTL_SEGUNDOS", "25")))
STALE_AFTER_SEC = max(30, int(os.getenv("STALE_AFTER_SEGUNDOS", "90")))
PORT = int(os.getenv("SERVER_PORT", "5000"))

WEBHOOK_BASE_URL = (
    os.getenv("MACRODROID_WEBHOOK_BASE")
    or "https://trigger.macrodroid.com/4bf0ec61-3cc0-41ec-9f68-fc604e85d888"
).rstrip("/")
MACRODROID_WEBHOOKS: dict[str, str] = {
    "B": os.getenv("MACRODROID_WEBHOOK_B") or f"{WEBHOOK_BASE_URL}/bacbo_b",
    "P": os.getenv("MACRODROID_WEBHOOK_P") or f"{WEBHOOK_BASE_URL}/bacbo_p",
    "T": os.getenv("MACRODROID_WEBHOOK_T") or f"{WEBHOOK_BASE_URL}/bacbo_t",
}
WEBHOOK_TIMEOUT = float(os.getenv("MACRODROID_WEBHOOK_TIMEOUT", "3.0"))

BUTTON_MAP: dict[str, dict[str, str]] = {
    "P": {"side": "P", "label": "PLAYER", "color": "AZUL", "webhook_key": "P"},
    "B": {"side": "B", "label": "BANKER", "color": "VERMELHO", "webhook_key": "B"},
    "T": {"side": "T", "label": "TIE", "color": "AMARELO", "webhook_key": "T"},
}

LOGIN_URL_ENV = (os.getenv("LOGIN_URL") or "").strip()
LOGIN_URLS = [LOGIN_URL_ENV] if LOGIN_URL_ENV else DEFAULT_LOGIN_URLS
LOGIN_EMAIL = (os.getenv("LOGIN_EMAIL") or DEFAULT_LOGIN_EMAIL).strip()
LOGIN_SENHA = (os.getenv("LOGIN_SENHA") or DEFAULT_LOGIN_SENHA).strip()
LOGIN_EMAIL_FIELD = (os.getenv("LOGIN_EMAIL_FIELD") or "email").strip()
LOGIN_SENHA_FIELD = (os.getenv("LOGIN_SENHA_FIELD") or "password").strip()
LOGIN_TOKEN_KEYS = [
    k.strip()
    for k in (
        os.getenv("LOGIN_TOKEN_KEYS")
        or "accessToken,token,access_token,jwt,platformToken,connectToken,data.accessToken,data.token"
    ).split(",")
    if k.strip()
]

PLATFORM_CONNECT_URL = (
    _url_valida(os.getenv("PLATFORM_CONNECT_URL")) or DEFAULT_PLATFORM_CONNECT_URL
)
PLATFORM_CONNECT_ENABLED = (
    os.getenv("PLATFORM_CONNECT_ENABLED") or "true"
).strip().lower() in ("1", "true", "yes", "on")
PLATFORM_LOGIN_EMAIL = (
    os.getenv("PLATFORM_LOGIN_EMAIL") or DEFAULT_PLATFORM_LOGIN_EMAIL
).strip()
PLATFORM_LOGIN_SENHA = (
    os.getenv("PLATFORM_LOGIN_SENHA") or DEFAULT_PLATFORM_LOGIN_SENHA
).strip()
PLATFORM_COOLDOWN_SEC = max(30, int(os.getenv("PLATFORM_COOLDOWN_SEGUNDOS", "180")))

app = Flask(__name__, template_folder=str(TEMPLATES_DIR))

estado_lock = threading.Lock()
session_lock = threading.Lock()
webhook_lock = threading.Lock()
db_lock = threading.Lock()


def _init_access_db() -> None:
    with db_lock:
        conn = sqlite3.connect(ACCESS_DB_FILE)
        try:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS referrals (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    ref_code TEXT UNIQUE NOT NULL,
                    user_handle TEXT NOT NULL,
                    status TEXT NOT NULL DEFAULT 'pending',
                    session_token TEXT,
                    created_at TEXT NOT NULL
                )
                """
            )
            conn.commit()
        finally:
            conn.close()


def _criar_referral(user_handle: str) -> dict[str, str]:
    code = "REF-" + secrets.token_hex(3).upper()
    now_str = datetime.now(TZ_BR).strftime("%Y-%m-%d %H:%M:%S")
    with db_lock:
        conn = sqlite3.connect(ACCESS_DB_FILE)
        try:
            conn.execute(
                "INSERT INTO referrals (ref_code, user_handle, status, created_at) VALUES (?, ?, 'pending', ?)",
                (code, user_handle, now_str),
            )
            conn.commit()
        finally:
            conn.close()
    return {"ref_code": code, "status": "pending"}


def _buscar_referral(ref_code: str) -> dict[str, Any] | None:
    code = (ref_code or "").strip().upper()
    with db_lock:
        conn = sqlite3.connect(ACCESS_DB_FILE)
        conn.row_factory = sqlite3.Row
        try:
            row = conn.execute(
                "SELECT ref_code, user_handle, status, session_token, created_at FROM referrals WHERE ref_code = ?",
                (code,),
            ).fetchone()
            return dict(row) if row else None
        finally:
            conn.close()


def _decidir_referral(ref_code: str, action: str) -> dict[str, Any] | None:
    code = (ref_code or "").strip().upper()
    approved = action == "approve"
    status = "approved" if approved else "rejected"
    token = secrets.token_urlsafe(24) if approved else None
    with db_lock:
        conn = sqlite3.connect(ACCESS_DB_FILE)
        try:
            cur = conn.execute(
                "UPDATE referrals SET status = ?, session_token = ? WHERE ref_code = ?",
                (status, token, code),
            )
            if cur.rowcount == 0 and approved:
                now_str = datetime.now(TZ_BR).strftime("%Y-%m-%d %H:%M:%S")
                conn.execute(
                    "INSERT INTO referrals (ref_code, user_handle, status, session_token, created_at) VALUES (?, ?, ?, ?, ?)",
                    (code, "postback", status, token, now_str),
                )
            conn.commit()
        finally:
            conn.close()
    return _buscar_referral(code)


def _sessao_aprovada(req) -> bool:
    if not GATE_REQUIRED:
        return True
    token = (req.cookies.get(SESSION_COOKIE_NAME) or "").strip()
    if not token:
        return False
    with db_lock:
        conn = sqlite3.connect(ACCESS_DB_FILE)
        try:
            row = conn.execute(
                "SELECT id FROM referrals WHERE status = 'approved' AND session_token = ?",
                (token,),
            ).fetchone()
            return row is not None
        finally:
            conn.close()


def _atualizar_env_local(updates: dict[str, str]) -> None:
    linhas: list[str] = []
    if ENV_FILE.exists():
        linhas = ENV_FILE.read_text(encoding="utf-8").splitlines()
    chaves_vistas: set[str] = set()
    novas: list[str] = []
    for linha in linhas:
        if "=" in linha and not linha.lstrip().startswith("#"):
            chave = linha.split("=", 1)[0].strip()
            if chave in updates:
                val = updates[chave].replace("\r", "").replace("\n", "")
                novas.append(f"{chave}={val}")
                chaves_vistas.add(chave)
                continue
        novas.append(linha)
    for chave, val in updates.items():
        if chave not in chaves_vistas:
            val_clean = val.replace("\r", "").replace("\n", "")
            novas.append(f"{chave}={val_clean}")
    ENV_FILE.write_text("\n".join(novas) + "\n", encoding="utf-8")


estado_servidor: dict[str, Any] = {
    "online": False,
    "autenticado": False,
    "auth_etapa": "PENDENTE",
    "plataforma_conectada": False,
    "plataforma_url": PLATFORM_CONNECT_URL,
    "plataforma_falhas": 0,
    "cooldown_plataforma_ate": 0.0,
    "ultima_atualizacao": None,
    "ultima_atualizacao_ts": 0.0,
    "ultimo_avanco_ts": 0.0,
    "ultimo_topo_ts": 0.0,
    "data_lag_seconds": None,
    "feed_congelado": True,
    "feed_state": None,
    "ultimo_erro": None,
    "ultimo_diag": {},
    "bloqueado_ate": 0.0,
    "total_coletas": 0,
    "fonte_ativa": None,
    "status_apis": {},
    "payload": None,
    "resultados_filtrados": [],
    "historico_sessao": [],
    "ultima_rodada_id": None,
    "rodada_encerrada": False,
    "ai_online": False,
    "ai_ultima_atualizacao": None,
    "ai_ultimo_erro": None,
    "ai_payload": None,
    "ai_sinais": [],
    "ai_ultimo_sinal": None,
    "ai_total_coletas": 0,
}

reading_habilitada = True
ai_signals_habilitada = False
autoclick_habilitado = False
autoclick_config: dict[str, Any] = {
    "chip": 5,
    "g1": False,
    "tie_protection": False,
    "require_button_verify": True,
    "ttl_seconds": SIGNAL_TTL_SEC,
    "follow_ai_api": True,
}

ultimo_sinal: dict[str, Any] = {
    "round_seq": 0,
    "round_id": "",
    "round_closed": False,
    "signal_id": "",
    "active": False,
    "consumed": False,
    "expired": False,
    "side": None,
    "button_color": None,
    "button_verified": False,
    "chip": 5,
    "g1": False,
    "tie_protection": False,
    "source": "NONE",
    "created_at": 0.0,
    "expires_at": 0.0,
    "updated_at": 0.0,
    "click_status": "IDLE",
    "click_reason": None,
}

sinais_executados_ids: set[str] = set()
historico_execucoes: list[dict[str, Any]] = []
ultimo_webhook_log: dict[str, Any] = {
    "signal_id": None,
    "side": None,
    "url": None,
    "status": None,
    "body": None,
    "error": None,
    "timestamp": None,
}

token_atual = HISTORIC_TOKEN.removeprefix("Bearer ").removeprefix("bearer ").strip()
override_ativo = False
_override_mtime_aplicado = 0.0
_ultimo_login_tentativa_ts = 0.0
http_session = requests.Session()


@app.after_request
def add_cors_headers(response):
    response.headers["Access-Control-Allow-Origin"] = "*"
    response.headers["Access-Control-Allow-Headers"] = "Content-Type, Authorization"
    response.headers["Access-Control-Allow-Methods"] = "GET, POST, OPTIONS"
    return response


def _server_auth_ok() -> bool:
    if not SERVER_API_KEY:
        return True
    auth = (request.headers.get("Authorization") or "").strip()
    bearer = auth.removeprefix("Bearer ").removeprefix("bearer ").strip()
    return bearer == SERVER_API_KEY


class RateLimitError(RuntimeError):
    def __init__(self, mensagem: str, espera_segundos: int = 60):
        super().__init__(mensagem)
        self.espera_segundos = max(10, int(espera_segundos))


def _registrar_execucao_locked(entry: dict[str, Any]) -> None:
    historico_execucoes.append(entry)
    if len(historico_execucoes) > 200:
        del historico_execucoes[:-200]
    try:
        with EXEC_LOG_FILE.open("a", encoding="utf-8") as f:
            f.write(json.dumps(entry, ensure_ascii=False) + "\n")
    except Exception:
        pass


def _registrar_diag(etapa: str, resp: requests.Response | None = None, erro: str | None = None) -> None:
    info: dict[str, Any] = {
        "etapa": etapa,
        "timestamp": datetime.now(TZ_BR).strftime("%Y-%m-%d %H:%M:%S"),
    }
    if resp is not None:
        info["status_code"] = resp.status_code
        info["content_type"] = resp.headers.get("Content-Type", "")
        info["url_final"] = resp.url
        info["body_preview"] = (resp.text or "").replace("\n", " ").strip()[:180]
    if erro:
        info["erro"] = erro
    with estado_lock:
        estado_servidor["ultimo_diag"] = info


def _extrair_topo_ts(resultados: list[dict[str, Any]]) -> float:
    if not resultados:
        return 0.0
    topo = resultados[0]
    ts_raw = topo.get("timestamp")
    if isinstance(ts_raw, (int, float)) and ts_raw > 0:
        return float(ts_raw) / 1000.0
    return 0.0


def _calcular_lag_locked(now: float | None = None) -> tuple[int | None, bool]:
    agora = now if now is not None else time.time()
    topo_ts = float(estado_servidor.get("ultimo_topo_ts") or 0.0)
    if topo_ts <= 0:
        return None, True
    lag = max(0, int(agora - topo_ts))
    return lag, lag > STALE_AFTER_SEC


def _salvar_snapshot_disco(resultados: list[dict[str, Any]], atualizado_em: str, fonte: str) -> None:
    try:
        topo = resultados[0] if resultados else {}
        payload = {
            "saved_at": atualizado_em,
            "saved_at_ts": time.time(),
            "topo_ts": _extrair_topo_ts(resultados),
            "fonte": fonte,
            "last_id": topo.get("id"),
            "total": len(resultados),
            "resultados": resultados[:1000],
        }
        SNAPSHOT_FILE.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
    except Exception as exc:
        print(f"[SNAPSHOT AVISO] Falha ao salvar snapshot: {exc}", flush=True)


def _carregar_snapshot_disco() -> None:
    if not SNAPSHOT_FILE.exists():
        return
    try:
        data = json.loads(SNAPSHOT_FILE.read_text(encoding="utf-8"))
        lista = data.get("resultados")
        if isinstance(lista, list) and lista:
            topo_ts = float(data.get("topo_ts") or 0.0) or _extrair_topo_ts(lista)
            with estado_lock:
                estado_servidor["resultados_filtrados"] = lista
                estado_servidor["ultima_atualizacao"] = data.get("saved_at")
                estado_servidor["ultima_atualizacao_ts"] = float(data.get("saved_at_ts") or 0.0)
                estado_servidor["ultimo_topo_ts"] = topo_ts
                estado_servidor["ultima_rodada_id"] = data.get("last_id")
                estado_servidor["fonte_ativa"] = f"cache:{data.get('fonte') or 'snapshot'}"
                lag, congelado = _calcular_lag_locked()
                estado_servidor["data_lag_seconds"] = lag
                estado_servidor["feed_congelado"] = congelado
            print(f"[CACHE] Carregado snapshot com {len(lista)} itens ({data.get('saved_at')}) | lag={lag}s", flush=True)
    except Exception as exc:
        print(f"[CACHE AVISO] Falha ao carregar snapshot: {exc}", flush=True)


def _calcular_freshness_locked(now: float | None = None) -> tuple[int | None, bool]:
    agora = now if now is not None else time.time()
    lag, congelado = _calcular_lag_locked(agora)
    if lag is not None:
        return lag, congelado
    ref = float(estado_servidor.get("ultimo_avanco_ts") or estado_servidor.get("ultima_atualizacao_ts") or 0.0)
    if ref <= 0:
        return None, True
    age = max(0, int(agora - ref))
    return age, age > STALE_AFTER_SEC


def _parsear_cookies(raw: Any) -> dict[str, str]:
    if isinstance(raw, dict):
        return {str(k).strip(): str(v).strip() for k, v in raw.items() if k and v is not None}
    if not isinstance(raw, str) or not raw.strip():
        return {}
    texto = raw.strip()
    if texto.startswith("{"):
        try:
            data = json.loads(texto)
            if isinstance(data, dict):
                return _parsear_cookies(data)
        except ValueError:
            pass
    cookies: dict[str, str] = {}
    for parte in texto.split(";"):
        if "=" in parte:
            k, v = parte.split("=", 1)
            if k.strip():
                cookies[k.strip()] = v.strip()
    return cookies


def aplicar_credenciais_configuradas(forcar_arquivo: bool = False) -> bool:
    global _override_mtime_aplicado, override_ativo
    aplicou = False

    cookies_env = _parsear_cookies(HISTORIC_COOKIE)
    if cookies_env:
        with session_lock:
            for k, v in cookies_env.items():
                http_session.cookies.set(k, v, domain="historic.com.br", path="/")
        aplicou = True

    if HISTORIC_TOKEN and not get_token():
        set_token(HISTORIC_TOKEN, autenticado=True, etapa="ENV_TOKEN")
        aplicou = True

    if not SESSION_OVERRIDE_FILE.exists():
        return aplicou

    try:
        mtime = SESSION_OVERRIDE_FILE.stat().st_mtime
        if not forcar_arquivo and mtime <= _override_mtime_aplicado:
            return aplicou
        data = json.loads(SESSION_OVERRIDE_FILE.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            return aplicou
        novo_tok = str(data.get("token") or "").removeprefix("Bearer ").removeprefix("bearer ").strip()
        ck = _parsear_cookies(data.get("cookies") or data.get("cookie"))
        if ck:
            with session_lock:
                for k, v in ck.items():
                    http_session.cookies.set(k, v, domain="historic.com.br", path="/")
            aplicou = True
        if novo_tok:
            set_token(novo_tok, autenticado=True, etapa="OVERRIDE_OK")
            override_ativo = True
            aplicou = True
        if aplicou:
            _override_mtime_aplicado = mtime
            limpar_bloqueio_temporario()
            print("[SESSION OVERRIDE] Token/cookies aplicados de dados/session_override.json", flush=True)
        return aplicou
    except Exception as exc:
        print(f"[CREDENCIAIS AVISO] {exc}", flush=True)
        return aplicou


def resetar_sessao() -> None:
    global http_session
    with session_lock:
        try:
            http_session.close()
        except Exception:
            pass
        http_session = requests.Session()
    aplicar_credenciais_configuradas(forcar_arquivo=True)


def get_token() -> str:
    with estado_lock:
        return token_atual


def set_token(novo_token: str, autenticado: bool = True, etapa: str | None = None) -> str:
    global token_atual
    limpo = (novo_token or "").removeprefix("Bearer ").removeprefix("bearer ").strip()
    with estado_lock:
        token_atual = limpo
        estado_servidor["autenticado"] = autenticado if limpo else False
        if etapa:
            estado_servidor["auth_etapa"] = etapa
    return limpo


def definir_bloqueio_temporario(segundos: int, motivo: str) -> None:
    espera = max(10, int(segundos))
    ate = time.time() + espera
    with estado_lock:
        estado_servidor["bloqueado_ate"] = max(float(estado_servidor.get("bloqueado_ate") or 0.0), ate)
        estado_servidor["ultimo_erro"] = motivo
        estado_servidor["online"] = False


def limpar_bloqueio_temporario() -> None:
    with estado_lock:
        estado_servidor["bloqueado_ate"] = 0.0


def obter_segundos_bloqueio_restantes() -> int:
    with estado_lock:
        restante = float(estado_servidor.get("bloqueado_ate") or 0.0) - time.time()
        return max(0, int(restante))


def parece_bloqueio_cloudflare(status_code: int, texto: str) -> bool:
    corpo = (texto or "").lower()
    indicadores = (
        "cloudflare", "cf-ray", "turnstile", "challenge-platform",
        "attention required", "just a moment", "600010", '"code":600',
        '"code": 600', "error code 600",
    )
    if status_code in (403, 429, 503) and any(k in corpo for k in indicadores):
        return True
    return any(k in corpo for k in ("600010", '"code":600', '"code": 600', "challenge-platform"))


def base_headers() -> dict[str, str]:
    return {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
        "Accept": "application/json, text/plain, */*",
        "Accept-Language": "pt-BR,pt;q=0.9,en-US;q=0.8,en;q=0.7",
        "Origin": "https://historic.com.br",
        "Referer": "https://historic.com.br/",
    }


def montar_headers(token: str) -> dict[str, str]:
    headers = base_headers()
    limpo = (token or "").strip()
    if limpo:
        headers["Authorization"] = limpo if limpo.lower().startswith("bearer ") else f"Bearer {limpo}"
    return headers


def extrair_caminho(obj: Any, caminho: str) -> Any:
    atual = obj
    for parte in caminho.split("."):
        if isinstance(atual, dict) and parte in atual:
            atual = atual[parte]
        else:
            return None
    return atual


def buscar_jwt_recursivo(obj: Any) -> str:
    if isinstance(obj, dict):
        for k, v in obj.items():
            if k in ("accessToken", "token", "jwt", "platformToken", "connectToken") and isinstance(v, str) and len(v) > 20:
                return v.strip()
            achado = buscar_jwt_recursivo(v)
            if achado:
                return achado
    elif isinstance(obj, list):
        for item in obj:
            achado = buscar_jwt_recursivo(item)
            if achado:
                return achado
    return ""


def extrair_token(resposta_json: Any) -> str:
    if isinstance(resposta_json, dict):
        for chave in LOGIN_TOKEN_KEYS:
            valor = extrair_caminho(resposta_json, chave)
            if isinstance(valor, str) and valor.strip():
                return valor.strip()
    return buscar_jwt_recursivo(resposta_json)


def _extrair_token_de_texto_ou_url(texto: str, url_final: str) -> str:
    parsed = urlparse(url_final or "")
    qs = parse_qs(parsed.query or "")
    for key in ("token", "access_token", "accessToken", "code", "jwt"):
        vals = qs.get(key)
        if vals and len(vals[0]) > 12:
            return vals[0].strip()

    if texto:
        try:
            data = json.loads(texto)
            tok = extrair_token(data)
            if tok:
                return tok
        except ValueError:
            pass
        m = re.search(r'(?:token|accessToken|access_token|jwt)["\']?\s*[:=]\s*["\']?([A-Za-z0-9\-_\.]{24,})', texto)
        if m:
            return m.group(1).strip()
    return ""


def autenticar_plataforma_trevora(
    token_login: str,
    connect_url: str | None = None,
    platform_email: str | None = None,
    platform_senha: str | None = None,
    forcar: bool = False,
) -> str:
    url = _url_valida(connect_url) or PLATFORM_CONNECT_URL
    if not PLATFORM_CONNECT_ENABLED or not url:
        return token_login

    now = time.time()
    if not forcar:
        with estado_lock:
            cd_ate = float(estado_servidor.get("cooldown_plataforma_ate") or 0.0)
            if now < cd_ate:
                return token_login

    parsed = urlparse(url)
    origin = f"{parsed.scheme}://{parsed.netloc}" if parsed.scheme and parsed.netloc else "https://trevora.net"
    headers = montar_headers(token_login)
    headers["Origin"] = origin
    headers["Referer"] = url

    token_plataforma = token_login
    conectou = False

    try:
        with session_lock:
            resp = http_session.get(url, headers=headers, timeout=20, allow_redirects=True)
        _registrar_diag("trevora_get", resp=resp)
        if parece_bloqueio_cloudflare(resp.status_code, resp.text):
            with estado_lock:
                estado_servidor["cooldown_plataforma_ate"] = time.time() + PLATFORM_COOLDOWN_SEC
                estado_servidor["plataforma_falhas"] += 1
            return token_login

        if resp.status_code in (200, 201, 204, 302):
            conectou = True
            extraido = _extrair_token_de_texto_ou_url(resp.text or "", resp.url or url)
            if extraido:
                token_plataforma = extraido
    except requests.RequestException as exc:
        _registrar_diag("trevora_get", erro=str(exc))

    with estado_lock:
        estado_servidor["plataforma_conectada"] = conectou
        estado_servidor["plataforma_url"] = url
        if conectou:
            estado_servidor["plataforma_falhas"] = 0
            estado_servidor["cooldown_plataforma_ate"] = 0.0
            estado_servidor["auth_etapa"] = "PLATAFORMA_OK"
        else:
            falhas = int(estado_servidor.get("plataforma_falhas") or 0) + 1
            estado_servidor["plataforma_falhas"] = falhas
            if falhas >= 2:
                estado_servidor["cooldown_plataforma_ate"] = time.time() + PLATFORM_COOLDOWN_SEC
            estado_servidor["auth_etapa"] = "LOGIN_OK"

    return token_plataforma


def realizar_login(
    email_override: str | None = None,
    senha_override: str | None = None,
    connect_url_override: str | None = None,
    platform_email_override: str | None = None,
    platform_senha_override: str | None = None,
    forcar_plataforma: bool = False,
) -> str:
    global _ultimo_login_tentativa_ts
    if obter_segundos_bloqueio_restantes() > 0:
        rest = obter_segundos_bloqueio_restantes()
        raise RateLimitError(f"Cooldown Cloudflare ativo ({rest}s restantes)", espera_segundos=rest)

    agora = time.time()
    if not forcar_plataforma and (agora - _ultimo_login_tentativa_ts) < 120:
        return get_token()
    _ultimo_login_tentativa_ts = agora

    email = (email_override or LOGIN_EMAIL).strip()
    senha = (senha_override if senha_override is not None else LOGIN_SENHA).strip()
    if not email or not senha:
        with estado_lock:
            estado_servidor["autenticado"] = False
            estado_servidor["auth_etapa"] = "ERRO"
        raise RuntimeError("LOGIN_EMAIL / LOGIN_SENHA nao configurados")

    payload_login = {LOGIN_EMAIL_FIELD: email, LOGIN_SENHA_FIELD: senha}
    headers = base_headers()
    headers["Content-Type"] = "application/json"
    erros = []
    token_login = ""

    for url in LOGIN_URLS:
        try:
            with session_lock:
                resp = http_session.post(url, json=payload_login, headers=headers, timeout=20)
        except requests.RequestException as exc:
            erros.append(f"{url} -> {exc}")
            _registrar_diag("login_post", erro=f"{url}: {exc}")
            continue
        _registrar_diag("login_post", resp=resp)
        if parece_bloqueio_cloudflare(resp.status_code, resp.text):
            definir_bloqueio_temporario(60, f"Cloudflare/600* login ({resp.status_code})")
            raise RateLimitError("Bloqueio Cloudflare no login", espera_segundos=60)
        if resp.status_code == 429:
            retry_raw = resp.headers.get("Retry-After", "60").strip()
            retry_after = int(retry_raw) if retry_raw.isdigit() else 60
            definir_bloqueio_temporario(retry_after, f"429 login {url}")
            raise RateLimitError(f"429 login {url}", espera_segundos=retry_after)
        if resp.status_code in (200, 201):
            try:
                novo_token = extrair_token(resp.json())
                if novo_token:
                    token_login = novo_token
                    print(f"[LOGIN OK] Token obtido em {url}", flush=True)
                    break
            except ValueError:
                pass
        erros.append(f"{url} -> HTTP {resp.status_code}")

    if not token_login:
        with estado_lock:
            estado_servidor["autenticado"] = False
            estado_servidor["auth_etapa"] = "ERRO"
        raise RuntimeError("Falha no login: " + " | ".join(erros))

    autenticar_plataforma_trevora(
        token_login,
        connect_url=connect_url_override,
        platform_email=platform_email_override,
        platform_senha=platform_senha_override,
        forcar=forcar_plataforma,
    )

    if override_ativo and get_token() and not forcar_plataforma:
        return get_token()

    return set_token(token_login, autenticado=True, etapa=estado_servidor.get("auth_etapa") or "LOGIN_OK")


def extrair_lista_itens(payload: Any) -> list[dict[str, Any]]:
    if isinstance(payload, list):
        return [i for i in payload if isinstance(i, dict)]
    if isinstance(payload, dict):
        for chave in ("results", "data", "historyEntries", "items", "resultados"):
            valor = payload.get(chave)
            if isinstance(valor, list):
                return [i for i in valor if isinstance(i, dict)]
    return []


def _dado_valido(val: Any) -> int | None:
    if isinstance(val, bool) or val is None:
        return None
    try:
        n = int(float(val))
        return n if 1 <= n <= 6 else None
    except (ValueError, TypeError):
        return None


def _normalizar_lado(raw: Any) -> str | None:
    if not raw:
        return None
    s = str(raw).strip().upper()
    if s in ("P", "PLAYER", "AZUL", "BLUE"):
        return "P"
    if s in ("B", "BANKER", "VERMELHO", "RED"):
        return "B"
    if s in ("T", "TIE", "EMPATE", "AMARELO", "YELLOW"):
        return "T"
    return None


def _normalizar_winner(raw: Any) -> str | None:
    lado = _normalizar_lado(raw)
    if lado == "P":
        return "Player"
    if lado == "B":
        return "Banker"
    if lado == "T":
        return "Tie"
    return str(raw) if raw else None


def _parse_data_hora_br(raw_dt: str | None) -> tuple[datetime | None, int | None]:
    if not raw_dt or not isinstance(raw_dt, str):
        return None, None
    s = raw_dt.strip()
    if not s:
        return None, None
    try:
        if "T" in s or s.endswith("Z") or "+" in s[10:]:
            dt_utc = datetime.fromisoformat(s.replace("Z", "+00:00"))
            dt_br = dt_utc.astimezone(TZ_BR)
            return dt_br, int(dt_utc.timestamp() * 1000)
        dt_naive = datetime.fromisoformat(s)
        dt_br = dt_naive.replace(tzinfo=TZ_BR)
        return dt_br, int(dt_br.astimezone(timezone.utc).timestamp() * 1000)
    except ValueError:
        return None, None


def filtrar_horario_e_resultado(payload: Any) -> list[dict[str, Any]]:
    agora_br = datetime.now(TZ_BR)
    feed_last_at = None
    if isinstance(payload, dict) and isinstance(payload.get("feed"), dict):
        feed_last_at = payload["feed"].get("lastAt")

    items = extrair_lista_itens(payload)
    filtrados: list[dict[str, Any]] = []

    for idx, item in enumerate(items):
        created_raw = item.get("createdAt") or item.get("at") or (feed_last_at if idx == 0 else None)
        dt_br, timestamp_ms = _parse_data_hora_br(created_raw)

        if dt_br is not None:
            data_hora_str = dt_br.strftime("%Y-%m-%d %H:%M:%S")
            horario_str = dt_br.strftime("%H:%M:%S")
        else:
            horario_str = str(item.get("Hora") or "")
            data_hora_str = horario_str

        raw_dice = item.get("dice") or item.get("dices") or item.get("dados")
        d1 = _dado_valido(item.get("dice1") if item.get("dice1") is not None else item.get("Dice1"))
        d2 = _dado_valido(item.get("dice2") if item.get("dice2") is not None else item.get("Dice2"))
        d3 = _dado_valido(item.get("dice3") if item.get("dice3") is not None else item.get("Dice3"))
        d4 = _dado_valido(item.get("dice4") if item.get("dice4") is not None else item.get("Dice4"))

        dice_blue: list[int] = []
        dice_red: list[int] = []
        if isinstance(raw_dice, list) and len(raw_dice) >= 4:
            d1 = d1 if d1 is not None else _dado_valido(raw_dice[0])
            d2 = d2 if d2 is not None else _dado_valido(raw_dice[1])
            d3 = d3 if d3 is not None else _dado_valido(raw_dice[2])
            d4 = d4 if d4 is not None else _dado_valido(raw_dice[3])
            dice_blue = [v for v in (d1, d3) if v is not None]
            dice_red = [v for v in (d2, d4) if v is not None]

        p_sum = item.get("playerScore") if item.get("playerScore") is not None else (
            (d1 + d3) if (d1 is not None and d3 is not None) else None
        )
        b_sum = item.get("bankerScore") if item.get("bankerScore") is not None else (
            (d2 + d4) if (d2 is not None and d4 is not None) else None
        )

        score = item.get("Score") if item.get("Score") is not None else item.get("score")
        if score is None and (p_sum is not None or b_sum is not None):
            score = max(p_sum or 0, b_sum or 0)

        winner = _normalizar_winner(item.get("winner"))
        if not winner and p_sum is not None and b_sum is not None:
            winner = "Player" if p_sum > b_sum else ("Banker" if b_sum > p_sum else "Tie")

        round_closed = bool(winner in ("Player", "Banker", "Tie") and score is not None)
        item_id = item.get("id") or f"{data_hora_str}:{idx}:{winner}:{score}"

        filtrados.append({
            "id": item_id,
            "winner": winner,
            "round_closed": round_closed,
            "score": score,
            "sum": score,
            "playerScore": p_sum,
            "bankerScore": b_sum,
            "dice1": d1, "dice2": d2, "dice3": d3, "dice4": d4,
            "dices": {"blue": dice_blue, "red": dice_red},
            "bankerAmount": item.get("bankerAmount", 0),
            "playerAmount": item.get("playerAmount", 0),
            "tieAmount": item.get("tieAmount", 0),
            "totalAmount": item.get("totalAmount", 0),
            "timestamp": timestamp_ms,
            "data_hora": data_hora_str,
            "horario": horario_str,
            "is_today": (dt_br.date() == agora_br.date()) if dt_br else True,
            "resultado_soma": f"{winner} | Score: {score}",
        })
    return filtrados


def _chave_item(item: dict[str, Any]) -> str:
    item_id = item.get("id")
    if item_id is not None and str(item_id).strip():
        return f"id:{item_id}"
    return f"ts:{item.get('timestamp') or ''}|h:{item.get('horario') or ''}|w:{item.get('winner') or ''}|s:{item.get('score') or ''}"


def mesclar_resultados(listas_por_fonte: list[list[dict[str, Any]]]) -> list[dict[str, Any]]:
    mesclados: dict[str, dict[str, Any]] = {}
    ordem: list[str] = []
    for lista in listas_por_fonte:
        for item in lista:
            chave = _chave_item(item)
            if chave not in mesclados:
                mesclados[chave] = dict(item)
                ordem.append(chave)
            else:
                atual = mesclados[chave]
                for k, v in item.items():
                    if atual.get(k) in (None, "", 0) and v not in (None, "", 0):
                        atual[k] = v
    resultado = [mesclados[k] for k in ordem]
    resultado.sort(key=lambda r: (r.get("timestamp") or 0, str(r.get("id") or "")), reverse=True)
    return resultado[:1000]


def salvar_jsonl(payload: Any, fonte: str = "player_live") -> None:
    arquivo_log = DATA_DIR / "historico_api.jsonl"
    with arquivo_log.open("a", encoding="utf-8") as f:
        f.write(json.dumps({"coletado_em": datetime.now(timezone.utc).isoformat(), "fonte": fonte, "payload": payload}, ensure_ascii=False) + "\n")


def _fazer_get_api(url: str, token: str):
    with session_lock:
        return http_session.get(url, headers=montar_headers(token), timeout=20)


def _enviar_webhook_macrodroid(side: str, signal_id: str) -> dict[str, Any]:
    lado = (side or "").strip().upper()
    if lado == "TIE":
        lado = "T"
    url = MACRODROID_WEBHOOKS.get(lado)
    if not url:
        return {"disparado": False, "motivo": f"lado_sem_webhook:{lado}"}

    def _worker() -> None:
        global ultimo_webhook_log
        agora_str = datetime.now(TZ_BR).strftime("%Y-%m-%d %H:%M:%S")
        try:
            resp = requests.get(url, timeout=WEBHOOK_TIMEOUT)
            with webhook_lock:
                ultimo_webhook_log = {
                    "signal_id": signal_id, "side": lado, "url": url,
                    "status": resp.status_code, "body": (resp.text or "").strip()[:120],
                    "error": None, "timestamp": agora_str,
                }
            print(f"[WEBHOOK {lado}] signal_id={signal_id} -> HTTP {resp.status_code}", flush=True)
        except Exception as exc:
            with webhook_lock:
                ultimo_webhook_log = {
                    "signal_id": signal_id, "side": lado, "url": url,
                    "status": None, "body": None, "error": str(exc), "timestamp": agora_str,
                }
            print(f"[WEBHOOK ERRO {lado}] signal_id={signal_id} -> {exc}", flush=True)

    threading.Thread(target=_worker, daemon=True).start()
    return {"disparado": True, "side": lado, "url": url}


def _extrair_sinais_ia(payload: Any) -> list[dict[str, Any]]:
    candidatos: list[dict[str, Any]] = []
    if isinstance(payload, list):
        candidatos = [x for x in payload if isinstance(x, dict)]
    elif isinstance(payload, dict):
        for chave in ("signals", "aiSignals", "data", "results", "items"):
            val = payload.get(chave)
            if isinstance(val, list):
                candidatos = [x for x in val if isinstance(x, dict)]
                break
        if not candidatos and any(k in payload for k in ("side", "signal", "prediction", "target", "winner")):
            candidatos = [payload]

    normalizados: list[dict[str, Any]] = []
    for idx, item in enumerate(candidatos):
        raw_side = item.get("side") or item.get("signal") or item.get("prediction") or item.get("target") or item.get("winner")
        side = _normalizar_lado(raw_side)
        status_raw = str(item.get("status") or item.get("state") or "").strip().lower()
        active = bool(item.get("active", status_raw in ("active", "open", "live", "pending", "ready", "")))
        if side is None and not active:
            continue
        sig_id = str(
            item.get("id")
            or item.get("signalId")
            or item.get("signal_id")
            or item.get("roundId")
            or f"ai:{idx}:{side}:{item.get('createdAt') or item.get('at') or ''}"
        ).strip()
        normalizados.append({
            "id": sig_id,
            "side": side,
            "active": active and side is not None,
            "gale": item.get("gale") or item.get("step") or 0,
            "confidence": item.get("confidence") or item.get("score"),
            "status": status_raw or ("active" if active else "idle"),
            "raw": item,
        })
    return normalizados


def consultar_ai_signals_e_atualizar(forcar: bool = False) -> dict[str, Any]:
    if not forcar and not ai_signals_habilitada:
        with estado_lock:
            return {
                "ok": True,
                "ai_enabled": False,
                "online": False,
                "atualizado_em": estado_servidor.get("ai_ultima_atualizacao"),
                "signals": [],
                "signal": estado_servidor.get("ai_ultimo_sinal"),
            }

    aplicar_credenciais_configuradas()
    token = get_token()
    agora_iso = datetime.now(TZ_BR).strftime("%Y-%m-%d %H:%M:%S")

    try:
        resp = _fazer_get_api(AI_SIGNALS_URL, token)
    except requests.RequestException as exc:
        msg = f"ai_signals: erro de rede ({exc})"
        _registrar_diag("ai_signals", erro=str(exc))
        with estado_lock:
            estado_servidor["ai_online"] = False
            estado_servidor["ai_ultimo_erro"] = msg
        return {"ok": False, "ai_enabled": ai_signals_habilitada, "error": msg}

    if resp.status_code != 200:
        msg = f"ai_signals: HTTP {resp.status_code}"
        _registrar_diag("ai_signals_http", resp=resp)
        with estado_lock:
            estado_servidor["ai_online"] = False
            estado_servidor["ai_ultimo_erro"] = msg
        return {"ok": False, "ai_enabled": ai_signals_habilitada, "error": msg}

    try:
        payload = resp.json()
    except ValueError as exc:
        msg = f"ai_signals: resposta nao JSON ({exc})"
        _registrar_diag("ai_signals_json", resp=resp, erro=str(exc))
        with estado_lock:
            estado_servidor["ai_online"] = False
            estado_servidor["ai_ultimo_erro"] = msg
        return {"ok": False, "ai_enabled": ai_signals_habilitada, "error": msg}

    sinais = _extrair_sinais_ia(payload)
    topo_ai = sinais[0] if sinais else None

    with estado_lock:
        estado_servidor["ai_online"] = True
        estado_servidor["ai_ultima_atualizacao"] = agora_iso
        estado_servidor["ai_ultimo_erro"] = None
        estado_servidor["ai_payload"] = payload
        estado_servidor["ai_sinais"] = sinais
        estado_servidor["ai_ultimo_sinal"] = topo_ai
        estado_servidor["ai_total_coletas"] += 1

        seguir_ai = bool(autoclick_config.get("follow_ai_api", True))
        restante = max(0.0, float(estado_servidor.get("bloqueado_ate") or 0.0) - time.time())
        _, congelado = _calcular_lag_locked()
        read_ok = bool(reading_habilitada and estado_servidor.get("online") and restante == 0 and not congelado)

    webhook_info = None
    if topo_ai and topo_ai.get("active") and topo_ai.get("side"):
        sig_id = f"ai:{topo_ai['id']}"
        side = topo_ai["side"]
        deve_disparar = False
        with estado_lock:
            already = sig_id in sinais_executados_ids
            if seguir_ai and autoclick_habilitado and read_ok and not already:
                sinais_executados_ids.add(sig_id)
                btn_info = BUTTON_MAP.get(side, {})
                now = time.time()
                ttl = max(5, min(120, int(autoclick_config.get("ttl_seconds", SIGNAL_TTL_SEC) or SIGNAL_TTL_SEC)))
                ultimo_sinal.update({
                    "round_id": str(topo_ai.get("id") or ""),
                    "round_closed": True,
                    "signal_id": sig_id,
                    "active": True,
                    "consumed": False,
                    "expired": False,
                    "side": side,
                    "button_color": btn_info.get("color"),
                    "button_verified": True,
                    "chip": int(autoclick_config.get("chip", 5) or 5),
                    "g1": bool(autoclick_config.get("g1", False)),
                    "tie_protection": bool(autoclick_config.get("tie_protection", False)),
                    "source": "AI_API_FOLLOW",
                    "created_at": now,
                    "expires_at": now + ttl,
                    "updated_at": now,
                    "click_status": "READY_ONE_CLICK",
                    "click_reason": None,
                })
                _registrar_execucao_locked({
                    "timestamp": agora_iso,
                    "signal_id": sig_id,
                    "side": side,
                    "button_color": btn_info.get("color"),
                    "chip": ultimo_sinal["chip"],
                    "status": "DISPATCHED_ONCE",
                    "reason": "Sinal recebido da API IA",
                })
                deve_disparar = True
        if deve_disparar:
            webhook_info = _enviar_webhook_macrodroid(side, sig_id)

    return {
        "ok": True,
        "ai_enabled": ai_signals_habilitada,
        "online": True,
        "atualizado_em": agora_iso,
        "signals": sinais,
        "signal": topo_ai,
        "webhook": webhook_info,
    }


def consultar_api_e_atualizar(forcar: bool = False) -> dict[str, Any]:
    if not forcar and not reading_habilitada:
        with estado_lock:
            age, stale = _calcular_freshness_locked()
            return {
                "ok": True,
                "reading_habilitada": False,
                "atualizado_em": estado_servidor["ultima_atualizacao"],
                "age_seconds": age,
                "data_lag_seconds": age,
                "stale": stale,
                "feed_congelado": stale,
                "total": len(estado_servidor["resultados_filtrados"]),
                "resultados": estado_servidor["resultados_filtrados"],
            }

    aplicar_credenciais_configuradas()

    if not forcar:
        restante = obter_segundos_bloqueio_restantes()
        if restante > 0:
            raise RateLimitError(f"Pausa Cloudflare ativa ({restante}s)", espera_segundos=restante)

    token = get_token()
    url = API_URL_PRIMARY
    rotulo = "player_live"

    try:
        resp = _fazer_get_api(url, token)
    except requests.RequestException as exc:
        msg = f"{rotulo}: erro de rede ({exc})"
        _registrar_diag("api_player_live", erro=str(exc))
        with estado_lock:
            estado_servidor["status_apis"] = {rotulo: {"ok": False, "url": url, "erro": msg}}
        raise RuntimeError(msg)

    if resp.status_code == 401 and not parece_bloqueio_cloudflare(resp.status_code, resp.text):
        _registrar_diag("api_player_live_401", resp=resp)
        aplicar_credenciais_configuradas(forcar_arquivo=True)
        token = get_token()
        try:
            resp = _fazer_get_api(url, token)
        except requests.RequestException:
            resp = None

        if (resp is None or resp.status_code == 401) and not override_ativo:
            try:
                token = realizar_login()
                resp = _fazer_get_api(url, token)
            except RateLimitError:
                raise
            except Exception as auth_exc:
                msg = f"{rotulo}: 401 apos reautorizacao ({auth_exc})"
                with estado_lock:
                    estado_servidor["status_apis"] = {rotulo: {"ok": False, "url": url, "erro": msg}}
                raise RuntimeError(msg)

        if resp is not None and resp.status_code == 401:
            msg = f"{rotulo}: HTTP 401 (verifique token/cookies da historic.com.br)"
            with estado_lock:
                estado_servidor["status_apis"] = {rotulo: {"ok": False, "url": url, "erro": msg}}
            raise RuntimeError(msg)

    if parece_bloqueio_cloudflare(resp.status_code, resp.text):
        _registrar_diag("api_player_live_cf", resp=resp)
        definir_bloqueio_temporario(60, f"{rotulo}: Cloudflare/600* ({resp.status_code})")
        raise RateLimitError(f"{rotulo}: Cloudflare/600* ({resp.status_code})", espera_segundos=60)

    if resp.status_code == 429:
        retry_raw = resp.headers.get("Retry-After", "60").strip()
        espera = max(30, int(retry_raw) if retry_raw.isdigit() else 60)
        _registrar_diag("api_player_live_429", resp=resp)
        definir_bloqueio_temporario(espera, f"{rotulo}: HTTP 429 ({espera}s)")
        raise RateLimitError(f"{rotulo}: HTTP 429 ({espera}s)", espera_segundos=espera)

    if resp.status_code != 200:
        _registrar_diag("api_player_live_http", resp=resp)
        msg = f"{rotulo}: HTTP {resp.status_code}"
        with estado_lock:
            estado_servidor["status_apis"] = {rotulo: {"ok": False, "url": url, "erro": msg}}
        raise RuntimeError(msg)

    try:
        payload = resp.json()
    except ValueError as exc:
        _registrar_diag("api_player_live_json", resp=resp, erro=str(exc))
        msg = f"{rotulo}: resposta nao JSON ({exc})"
        with estado_lock:
            estado_servidor["status_apis"] = {rotulo: {"ok": False, "url": url, "erro": msg}}
        raise RuntimeError(msg)

    feed_state_lido = payload.get("feed", {}).get("state") if isinstance(payload, dict) and isinstance(payload.get("feed"), dict) else None
    filtrados_url = filtrar_horario_e_resultado(payload)
    resultados_limpos = mesclar_resultados([filtrados_url])

    salvar_jsonl(payload, fonte=rotulo)
    limpar_bloqueio_temporario()

    agora_ts = time.time()
    agora_iso = datetime.now(TZ_BR).strftime("%Y-%m-%d %H:%M:%S")
    topo = resultados_limpos[0] if resultados_limpos else {}
    novo_id = topo.get("id")
    topo_ts = _extrair_topo_ts(resultados_limpos)
    status_apis = {rotulo: {"ok": True, "url": url, "itens": len(filtrados_url)}}

    with estado_lock:
        id_anterior = estado_servidor.get("ultima_rodada_id")
        avancou = (novo_id is not None and novo_id != id_anterior) or (id_anterior is None and len(resultados_limpos) > 0)
        estado_servidor["online"] = True
        estado_servidor["autenticado"] = bool(token_atual) or True
        estado_servidor["ultima_atualizacao"] = agora_iso
        estado_servidor["ultima_atualizacao_ts"] = agora_ts
        if topo_ts > 0:
            estado_servidor["ultimo_topo_ts"] = topo_ts
        if avancou:
            estado_servidor["ultimo_avanco_ts"] = agora_ts
        estado_servidor["feed_state"] = feed_state_lido
        estado_servidor["ultimo_erro"] = None
        estado_servidor["bloqueado_ate"] = 0.0
        estado_servidor["total_coletas"] += 1
        coleta_num = estado_servidor["total_coletas"]
        estado_servidor["fonte_ativa"] = rotulo
        estado_servidor["status_apis"] = status_apis
        estado_servidor["payload"] = payload
        estado_servidor["resultados_filtrados"] = resultados_limpos
        estado_servidor["ultima_rodada_id"] = novo_id
        estado_servidor["rodada_encerrada"] = bool(topo.get("round_closed", False))
        estado_servidor["historico_sessao"].append({"atualizado_em": agora_iso, "fonte": rotulo, "dataCount": len(resultados_limpos), "avancou": avancou})
        estado_servidor["historico_sessao"] = estado_servidor["historico_sessao"][-50:]
        lag, congelado = _calcular_lag_locked(agora_ts)
        estado_servidor["data_lag_seconds"] = lag
        estado_servidor["feed_congelado"] = congelado

    _salvar_snapshot_disco(resultados_limpos, agora_iso, rotulo)

    print(
        f"[OK #{coleta_num}] {agora_iso} | Fonte: {rotulo} | Itens: {len(resultados_limpos)} | "
        f"Ultimo: {topo.get('horario', '-')} -> {topo.get('resultado_soma', '-')} | lag={lag}s | congelado={congelado}",
        flush=True,
    )

    return {
        "ok": True,
        "atualizado_em": agora_iso,
        "age_seconds": lag,
        "data_lag_seconds": lag,
        "stale": congelado,
        "feed_congelado": congelado,
        "feed_state": feed_state_lido,
        "fonte_ativa": rotulo,
        "status_apis": status_apis,
        "total": len(resultados_limpos),
        "resultados": resultados_limpos,
    }


def loop_coleta_background() -> None:
    falhas = 0
    while True:
        try:
            if reading_habilitada:
                consultar_api_e_atualizar(forcar=False)
                falhas = 0
                time.sleep(INTERVALO + random.uniform(1.0, 3.0))
            else:
                time.sleep(2.0)
        except RateLimitError as exc:
            falhas += 1
            with estado_lock:
                estado_servidor["online"] = False
                estado_servidor["ultimo_erro"] = str(exc)
            print(f"[COOLDOWN #{falhas}] {exc}", flush=True)
            time.sleep(min(exc.espera_segundos, 120))
        except Exception as exc:
            falhas += 1
            with estado_lock:
                estado_servidor["online"] = False
                estado_servidor["ultimo_erro"] = str(exc)
            print(f"[ERRO coleta #{falhas}] {exc}", flush=True)
            if falhas >= 3:
                resetar_sessao()
            time.sleep(min(INTERVALO * max(1, falhas), 60))


def loop_ai_signals_background() -> None:
    while True:
        try:
            if ai_signals_habilitada:
                consultar_ai_signals_e_atualizar(forcar=False)
                time.sleep(AI_INTERVALO)
            else:
                time.sleep(2.0)
        except Exception as exc:
            print(f"[ERRO ai_signals] {exc}", flush=True)
            time.sleep(AI_INTERVALO)


def _refresh_ttl_locked(now: float) -> None:
    exp = float(ultimo_sinal.get("expires_at") or 0.0)
    if ultimo_sinal.get("active") and exp > 0 and now > exp:
        ultimo_sinal["active"] = False
        ultimo_sinal["expired"] = True
        ultimo_sinal["click_status"] = "EXPIRED"
        ultimo_sinal["click_reason"] = "signal_ttl_expired"
        ultimo_sinal["updated_at"] = now


def _snapshot_sinal_locked() -> dict[str, Any]:
    now = time.time()
    _refresh_ttl_locked(now)
    restante = max(0.0, float(estado_servidor.get("bloqueado_ate") or 0.0) - now)
    lag, congelado = _calcular_lag_locked(now)
    read_ok = bool(reading_habilitada and estado_servidor.get("online") and restante == 0 and not congelado)
    payload = dict(ultimo_sinal)
    payload["reading_habilitada"] = reading_habilitada
    payload["ai_signals_habilitada"] = ai_signals_habilitada
    payload["read_online"] = read_ok
    payload["age_seconds"] = lag
    payload["data_lag_seconds"] = lag
    payload["stale"] = congelado
    payload["feed_congelado"] = congelado
    payload["autoclick_habilitado"] = autoclick_habilitado
    payload["config"] = dict(autoclick_config)
    payload["already_executed"] = bool(payload.get("signal_id") in sinais_executados_ids)
    payload["active"] = bool(payload["active"]) and autoclick_habilitado and read_ok and not bool(payload["consumed"]) and not payload["already_executed"]
    payload["ack"] = bool(payload["consumed"]) or payload["already_executed"]
    with webhook_lock:
        payload["last_webhook"] = dict(ultimo_webhook_log)
    return {
        "ok": True,
        "reading_habilitada": reading_habilitada,
        "ai_signals_habilitada": ai_signals_habilitada,
        "read_online": read_ok,
        "age_seconds": lag,
        "data_lag_seconds": lag,
        "stale": congelado,
        "feed_congelado": congelado,
        "autoclick_habilitado": autoclick_habilitado,
        "signal": payload,
        "ai_signal": estado_servidor.get("ai_ultimo_sinal"),
        "executions": list(reversed(historico_execucoes[-40:])),
        **payload,
    }


@app.route("/")
def home():
    return render_template("index.html")


@app.route("/setup")
def setup_page():
    if not _sessao_aprovada(request):
        return redirect("/")
    return render_template("index.html")


@app.route("/api/gate/status")
def api_gate_status():
    return jsonify({
        "ok": True,
        "gate_required": GATE_REQUIRED,
        "approved": _sessao_aprovada(request),
        "referral_url": REFERRAL_URL,
        "has_token": bool(get_token()),
    })


@app.route("/api/referral/submit", methods=["POST", "OPTIONS"])
def api_referral_submit():
    if request.method == "OPTIONS":
        return ("", 204)
    body = request.get_json(silent=True) or {}
    handle = str(body.get("user_handle") or body.get("handle") or "").strip()
    if len(handle) < 3:
        return jsonify({"ok": False, "error": "Informe ID, e-mail ou @ válido."}), 400
    created = _criar_referral(handle)
    return jsonify({"ok": True, "referral_url": REFERRAL_URL, **created})


@app.route("/api/referral/status/<ref_code>")
def api_referral_status(ref_code: str):
    row = _buscar_referral(ref_code)
    if not row:
        return jsonify({"ok": False, "error": "Código não encontrado."}), 404
    resp = make_response(jsonify({
        "ok": True,
        "ref_code": row["ref_code"],
        "status": row["status"],
        "approved": row["status"] == "approved",
    }))
    if row["status"] == "approved" and row.get("session_token"):
        resp.set_cookie(
            SESSION_COOKIE_NAME,
            row["session_token"],
            httponly=True,
            samesite="Lax",
            path="/",
            max_age=60 * 60 * 24 * 30,
        )
    return resp


@app.route("/api/referral/postback", methods=["POST", "GET"])
def api_referral_postback():
    data = request.values if request.method == "GET" else (request.get_json(silent=True) or request.form or {})
    code = str(data.get("ref_code") or "").strip().upper()
    event = str(data.get("event") or "signup").strip().lower()
    if not code:
        return jsonify({"ok": False, "error": "ref_code obrigatório"}), 400
    action = "approve" if event in ("signup", "deposit", "approved", "ftd") else "reject"
    row = _decidir_referral(code, action)
    return jsonify({"ok": True, "ref_code": code, "status": row["status"] if row else action})


@app.route("/api/config/setup", methods=["POST", "OPTIONS"])
def api_config_setup():
    global override_ativo, LOGIN_EMAIL, LOGIN_SENHA, PLATFORM_CONNECT_URL, REFERRAL_URL
    if request.method == "OPTIONS":
        return ("", 204)
    if not _sessao_aprovada(request):
        return jsonify({"ok": False, "error": "Cadastro por indicação pendente."}), 403
    if not _server_auth_ok():
        return jsonify({"ok": False, "error": "Unauthorized"}), 401

    body = request.get_json(silent=True) or {}
    email = str(body.get("email") or "").strip()
    senha = str(body.get("password") or "").strip()
    token_manual = str(body.get("token") or "").removeprefix("Bearer ").removeprefix("bearer ").strip()
    cookie_manual = str(body.get("cookie") or "").strip()
    connect_url = _url_valida(body.get("connect_url")) or PLATFORM_CONNECT_URL
    ref_url = _url_valida(body.get("referral_url")) or REFERRAL_URL

    override_payload: dict[str, Any] = {}
    env_updates: dict[str, str] = {
        "PLATFORM_CONNECT_URL": connect_url,
        "REFERRAL_URL": ref_url,
    }

    if email:
        LOGIN_EMAIL = email
        env_updates["LOGIN_EMAIL"] = email
    if senha:
        LOGIN_SENHA = senha
        env_updates["LOGIN_SENHA"] = senha
    if cookie_manual:
        override_payload["cookie"] = cookie_manual
        env_updates["HISTORIC_COOKIE"] = cookie_manual
    if token_manual:
        override_payload["token"] = token_manual
        env_updates["HISTORIC_TOKEN"] = token_manual

    if override_payload:
        SESSION_OVERRIDE_FILE.write_text(json.dumps(override_payload, ensure_ascii=False, indent=2), encoding="utf-8")
        aplicar_credenciais_configuradas(forcar_arquivo=True)
        override_ativo = True

    _atualizar_env_local(env_updates)
    PLATFORM_CONNECT_URL = connect_url
    REFERRAL_URL = ref_url

    auth_ok = bool(get_token())
    auth_erro = None
    if email and senha and not token_manual:
        try:
            realizar_login(email_override=email, senha_override=senha, connect_url_override=connect_url, forcar_plataforma=True)
            auth_ok = True
        except Exception as exc:
            auth_erro = str(exc)

    return jsonify({
        "ok": True,
        "saved": True,
        "auth_ok": auth_ok,
        "auth_error": auth_erro,
        "has_token": bool(get_token()),
    })


@app.route("/admin", methods=["GET", "POST"])
def admin_referrals():
    global REFERRAL_URL
    key = (request.args.get("key") or request.form.get("key") or "").strip()
    if key != ADMIN_KEY:
        return "Chave de admin inválida.", 401                                            
    if request.method == "POST":
        novo_ref = _url_valida(request.form.get("referral_url"))
        if novo_ref:
            REFERRAL_URL = novo_ref
            _atualizar_env_local({"REFERRAL_URL": novo_ref})
        code = str(request.form.get("ref_code") or "").strip().upper()
        action = str(request.form.get("action") or "").strip().lower()
        if code and action in ("approve", "reject"):
            _decidir_referral(code, action)
        return redirect(f"/admin?key={key}")

    with db_lock:
        conn = sqlite3.connect(ACCESS_DB_FILE)
        conn.row_factory = sqlite3.Row
        try:
            rows = conn.execute(
                "SELECT id, ref_code, user_handle, status, created_at FROM referrals ORDER BY id DESC"
            ).fetchall()
        finally:
            conn.close()

    rows_html = "".join(
        f"<tr><td>{r['id']}</td><td><b>{r['ref_code']}</b></td><td>{r['user_handle']}</td><td>{r['status']}</td><td>"
        f"<form method='post' style='display:inline'><input type='hidden' name='key' value='{key}'/>"
        f"<input type='hidden' name='ref_code' value='{r['ref_code']}'/>"
        f"<button name='action' value='approve'>Aprovar</button> "
        f"<button name='action' value='reject'>Recusar</button></form></td></tr>"
        for r in rows
    )
    return (
        "<!doctype html><meta charset='utf-8'><title>Admin Indicações</title>"
        "<body style='font-family:sans-serif;background:#060a13;color:#f1f5f9;padding:24px'>"
        f"<h2>Link de Indicação</h2><form method='post' style='margin-bottom:20px'>"
        f"<input type='hidden' name='key' value='{key}'/>"
        f"<input name='referral_url' value='{REFERRAL_URL}' style='width:380px;padding:8px'/>"
        f"<button type='submit'>Salvar Link</button></form>"
        "<h2>Cadastros Capturados</h2><table border='1' cellpadding='8' cellspacing='0' style='border-collapse:collapse;width:100%;max-width:860px'>"
        f"<tr><th>#</th><th>Código</th><th>Usuário/ID</th><th>Status</th><th>Ação</th></tr>{rows_html or '<tr><td colspan=5>Vazio</td></tr>'}</table></body>"
    )


@app.route("/api/login", methods=["POST", "OPTIONS"])
def api_login():
    if request.method == "OPTIONS":
        return ("", 204)
    if not _server_auth_ok():
        return jsonify({"ok": False, "error": "Unauthorized"}), 401
    body = request.get_json(silent=True) or {}
    email = str(body.get("email") or "").strip() or None
    senha = body.get("password")
    senha_str = str(senha) if senha is not None and str(senha) != "" else None
    connect_url = str(body.get("connect_url") or "").strip() or None
    plat_email = str(body.get("platform_email") or "").strip() or None
    plat_senha_raw = body.get("platform_password")
    plat_senha = str(plat_senha_raw) if plat_senha_raw is not None and str(plat_senha_raw) != "" else None
    try:
        tok = realizar_login(
            email_override=email,
            senha_override=senha_str,
            connect_url_override=connect_url,
            platform_email_override=plat_email,
            platform_senha_override=plat_senha,
            forcar_plataforma=True,
        )
        limpar_bloqueio_temporario()
        with estado_lock:
            etapa = estado_servidor["auth_etapa"]
            plat_ok = estado_servidor["plataforma_conectada"]
            plat_url = estado_servidor["plataforma_url"]
            diag = dict(estado_servidor["ultimo_diag"])
        return jsonify({
            "ok": True,
            "autenticado": True,
            "auth_etapa": etapa,
            "plataforma_conectada": plat_ok,
            "plataforma_url": plat_url,
            "ultimo_diag": diag,
            "token": tok,
        })
    except RateLimitError as exc:
        return jsonify({"ok": False, "error": str(exc)}), 429
    except Exception as exc:
        return jsonify({"ok": False, "error": str(exc)}), 401


@app.route("/api/status")
def api_status():
    if not _server_auth_ok():
        return jsonify({"ok": False, "error": "Unauthorized"}), 401
    restante = obter_segundos_bloqueio_restantes()
    with estado_lock:
        lag, congelado = _calcular_lag_locked()
        online_real = bool(estado_servidor["ultima_atualizacao"]) and restante == 0
        cd_plat = max(0, int(float(estado_servidor.get("cooldown_plataforma_ate") or 0.0) - time.time()))
        with webhook_lock:
            last_wh = dict(ultimo_webhook_log)
        return jsonify({
            "online": online_real,
            "reading_habilitada": reading_habilitada,
            "ai_signals_habilitada": ai_signals_habilitada,
            "ai_online": estado_servidor.get("ai_online"),
            "ai_ultima_atualizacao": estado_servidor.get("ai_ultima_atualizacao"),
            "ai_ultimo_erro": estado_servidor.get("ai_ultimo_erro"),
            "ai_url": AI_SIGNALS_URL,
            "autenticado": estado_servidor["autenticado"],
            "auth_etapa": estado_servidor["auth_etapa"],
            "plataforma_conectada": estado_servidor["plataforma_conectada"],
            "plataforma_url": estado_servidor["plataforma_url"],
            "plataforma_cooldown_segundos": cd_plat,
            "hasToken": bool(token_atual),
            "ultima_atualizacao": estado_servidor["ultima_atualizacao"],
            "age_seconds": lag,
            "data_lag_seconds": lag,
            "stale": congelado,
            "feed_congelado": congelado,
            "feed_state": estado_servidor.get("feed_state"),
            "total_coletas": estado_servidor["total_coletas"],
            "fonte_ativa": estado_servidor["fonte_ativa"],
            "status_apis": estado_servidor["status_apis"],
            "ultimo_erro": estado_servidor["ultimo_erro"],
            "ultimo_diag": dict(estado_servidor["ultimo_diag"]),
            "bloqueado_segundos": restante,
            "intervalo_segundos": INTERVALO,
            "ultima_rodada_id": estado_servidor["ultima_rodada_id"],
            "rodada_encerrada": estado_servidor["rodada_encerrada"],
            "api_url": API_URL_PRIMARY,
            "button_map": BUTTON_MAP,
            "autoclick_habilitado": autoclick_habilitado,
            "autoclick_config": dict(autoclick_config),
            "webhooks_configurados": {k: bool(v) for k, v in MACRODROID_WEBHOOKS.items()},
            "last_webhook": last_wh,
            "executions": list(reversed(historico_execucoes[-40:])),
        })


@app.route("/api/dados")
def api_dados():
    if not _server_auth_ok():
        return jsonify({"ok": False, "error": "Unauthorized"}), 401
    restante = obter_segundos_bloqueio_restantes()
    with estado_lock:
        lag, congelado = _calcular_lag_locked()
        online_real = bool(estado_servidor["ultima_atualizacao"]) and restante == 0
        return jsonify({
            "online": online_real,
            "reading_habilitada": reading_habilitada,
            "ai_signals_habilitada": ai_signals_habilitada,
            "ai_online": estado_servidor.get("ai_online"),
            "ai_signals": estado_servidor.get("ai_sinais"),
            "ai_signal": estado_servidor.get("ai_ultimo_sinal"),
            "auth_etapa": estado_servidor["auth_etapa"],
            "plataforma_conectada": estado_servidor["plataforma_conectada"],
            "hasToken": bool(token_atual),
            "atualizado_em": estado_servidor["ultima_atualizacao"],
            "age_seconds": lag,
            "data_lag_seconds": lag,
            "stale": congelado,
            "feed_congelado": congelado,
            "feed_state": estado_servidor.get("feed_state"),
            "total_coletas": estado_servidor["total_coletas"],
            "fonte_ativa": estado_servidor["fonte_ativa"],
            "status_apis": estado_servidor["status_apis"],
            "ultimo_erro": estado_servidor["ultimo_erro"],
            "ultimo_diag": dict(estado_servidor["ultimo_diag"]),
            "bloqueado_segundos": restante,
            "resultados": estado_servidor["resultados_filtrados"],
            "payload": estado_servidor["payload"],
            "historico_sessao": estado_servidor["historico_sessao"],
        })


@app.route("/api/history")
@app.route("/api/results")
@app.route("/api/historico")
def api_results():
    if not _server_auth_ok():
        return jsonify({"ok": False, "error": "Unauthorized"}), 401
    limit_param = request.args.get("limit", type=int)
    restante = obter_segundos_bloqueio_restantes()
    with estado_lock:
        lag, congelado = _calcular_lag_locked()
        online_real = bool(estado_servidor["ultima_atualizacao"]) and restante == 0
        lista = list(estado_servidor["resultados_filtrados"] or [])
        if limit_param and limit_param > 0:
            lista = lista[:limit_param]
        return jsonify({
            "ok": True,
            "online": online_real,
            "reading_habilitada": reading_habilitada,
            "ai_signals_habilitada": ai_signals_habilitada,
            "auth_etapa": estado_servidor["auth_etapa"],
            "plataforma_conectada": estado_servidor["plataforma_conectada"],
            "hasToken": bool(token_atual),
            "atualizado_em": estado_servidor["ultima_atualizacao"],
            "age_seconds": lag,
            "data_lag_seconds": lag,
            "stale": congelado,
            "feed_congelado": congelado,
            "feed_state": estado_servidor.get("feed_state"),
            "fonte_ativa": estado_servidor["fonte_ativa"],
            "ultimo_erro": estado_servidor["ultimo_erro"],
            "bloqueado_segundos": restante,
            "results": lista,
            "resultados": lista,
            "historico": lista,
            "history": lista,
        })


@app.route("/api/ai/status", methods=["GET", "POST", "OPTIONS"])
@app.route("/api/ai/signals", methods=["GET", "POST", "OPTIONS"])
def api_ai_status():
    global ai_signals_habilitada
    if request.method == "OPTIONS":
        return ("", 204)
    if request.method == "POST":
        if not _server_auth_ok():
            return jsonify({"ok": False, "error": "Unauthorized"}), 401
        data = request.get_json(silent=True) or {}
        if "enabled" in data:
            ai_signals_habilitada = bool(data.get("enabled"))
        elif "ai_enabled" in data:
            ai_signals_habilitada = bool(data.get("ai_enabled"))
        with estado_lock:
            if "follow_ai_api" in data:
                autoclick_config["follow_ai_api"] = bool(data.get("follow_ai_api"))
        if ai_signals_habilitada:
            res = consultar_ai_signals_e_atualizar(forcar=True)
            return jsonify(res)
    with estado_lock:
        return jsonify({
            "ok": True,
            "ai_enabled": ai_signals_habilitada,
            "follow_ai_api": bool(autoclick_config.get("follow_ai_api", True)),
            "online": estado_servidor.get("ai_online"),
            "atualizado_em": estado_servidor.get("ai_ultima_atualizacao"),
            "error": estado_servidor.get("ai_ultimo_erro"),
            "signals": estado_servidor.get("ai_sinais") or [],
            "signal": estado_servidor.get("ai_ultimo_sinal"),
        })


@app.route("/api/reading/status", methods=["GET", "POST", "OPTIONS"])
def api_reading_status():
    global reading_habilitada, ai_signals_habilitada
    if request.method == "OPTIONS":
        return ("", 204)
    if request.method == "POST":                                                                  data = request.get_json(silent=True) or {}
        if "enabled" in data:
            reading_habilitada = bool(data.get("enabled"))
        if "ai_enabled" in data:
            ai_signals_habilitada = bool(data.get("ai_enabled"))
        if not reading_habilitada:                                                                    with estado_lock:
                ultimo_sinal["active"] = False                                                            ultimo_sinal["click_status"] = "BLOCKED_READING_OFF"
                ultimo_sinal["click_reason"] = "reading_disabled"
                ultimo_sinal["updated_at"] = time.time()
    return jsonify({                                                                              "ok": True,
        "reading_habilitada": reading_habilitada,                                                 "ai_signals_habilitada": ai_signals_habilitada,
    })


@app.route("/api/autoclick/status", methods=["GET", "POST", "OPTIONS"])
def api_autoclick_status():
    global autoclick_habilitado, ai_signals_habilitada
    if request.method == "OPTIONS":
        return ("", 204)
    if request.method == "POST":
        if not _server_auth_ok():
            return jsonify({"ok": False, "error": "Unauthorized"}), 401
        data = request.get_json(silent=True) or {}
        enabled = bool(data.get("enabled", False))
        with estado_lock:
            autoclick_habilitado = enabled
            for k in ("chip", "g1", "tie_protection", "require_button_verify", "ttl_seconds", "follow_ai_api"):
                if k in data:
                    autoclick_config[k] = data[k]
            if "ai_enabled" in data:
                ai_signals_habilitada = bool(data.get("ai_enabled"))
            if not enabled:
                ultimo_sinal["active"] = False
                ultimo_sinal["click_status"] = "DISABLED"
                ultimo_sinal["click_reason"] = "autoclick_disabled"
                ultimo_sinal["updated_at"] = time.time()
        return jsonify({
            "ok": True,
            "autoclick_habilitado": enabled,
            "ai_signals_habilitada": ai_signals_habilitada,
            "config": dict(autoclick_config),
        })
    return jsonify({
        "ok": True,
        "autoclick_habilitado": autoclick_habilitado,
        "ai_signals_habilitada": ai_signals_habilitada,
        "config": dict(autoclick_config),
    })


@app.route("/api/autoclick/stop", methods=["POST", "OPTIONS"])
def api_autoclick_stop():
    global autoclick_habilitado, ai_signals_habilitada
    if request.method == "OPTIONS":
        return ("", 204)
    now = time.time()
    with estado_lock:
        autoclick_habilitado = False
        ai_signals_habilitada = False
        ultimo_sinal["active"] = False
        ultimo_sinal["consumed"] = True
        ultimo_sinal["click_status"] = "EMERGENCY_STOP"
        ultimo_sinal["click_reason"] = "manual_stop"
        ultimo_sinal["updated_at"] = now
        _registrar_execucao_locked({
            "timestamp": datetime.now(TZ_BR).strftime("%Y-%m-%d %H:%M:%S"),
            "signal_id": ultimo_sinal.get("signal_id") or "",
            "side": ultimo_sinal.get("side"),
            "status": "EMERGENCY_STOP",
            "reason": "Parada imediata acionada",
        })
    return jsonify({"ok": True, "autoclick_habilitado": False, "ai_signals_habilitada": False, "executions": list(reversed(historico_execucoes[-40:]))})


@app.route("/api/signal", methods=["GET", "POST", "OPTIONS"])
def api_signal():
    global ultimo_sinal
    if request.method == "OPTIONS":
        return ("", 204)

    if request.method == "GET":
        with estado_lock:
            return jsonify(_snapshot_sinal_locked())

    data = request.get_json(silent=True) or {}
    side_raw = str(data.get("side") or "").strip().upper()
    side = _normalizar_lado(side_raw)

    chip = int(data.get("chip", autoclick_config.get("chip", 5)) or 5)
    if chip not in (5, 10, 15, 20, 25):
        chip = 5
    round_seq = max(0, int(data.get("round_seq", 0) or 0))
    round_id = str(data.get("round_id") or "").strip()
    round_closed = bool(data.get("round_closed", False))
    button_verified = bool(data.get("button_verified", False))
    g1 = bool(data.get("g1", autoclick_config.get("g1", False)))
    tie_protection = bool(data.get("tie_protection", autoclick_config.get("tie_protection", False)))
    signal_id = str(data.get("signal_id") or "").strip()
    active_req = bool(data.get("active", False)) and side is not None
    ttl_sec = max(5, min(120, int(data.get("ttl_seconds", autoclick_config.get("ttl_seconds", SIGNAL_TTL_SEC)) or SIGNAL_TTL_SEC)))

    if active_req and not signal_id:
        signal_id = f"{round_seq}:{round_id}:{side}:{int(g1)}:{int(tie_protection)}"

    now = time.time()
    deve_disparar = False
    block_reason = None

    with estado_lock:
        restante = max(0.0, float(estado_servidor.get("bloqueado_ate") or 0.0) - now)
        _, congelado = _calcular_lag_locked(now)
        read_ok = bool(reading_habilitada and estado_servidor.get("online") and restante == 0 and not congelado)

        if active_req:
            if not autoclick_habilitado:
                block_reason = "autoclick_disabled"
            elif not read_ok:
                block_reason = "feed_congelado_ou_offline"
            elif not round_closed:
                block_reason = "round_not_closed"
            elif autoclick_config.get("require_button_verify", True) and not button_verified:
                block_reason = "button_not_verified"
            elif signal_id in sinais_executados_ids:
                block_reason = "duplicate_signal_id"

        already_done = bool(signal_id and signal_id in sinais_executados_ids)
        can_activate = bool(active_req and block_reason is None and not already_done)

        btn_info = BUTTON_MAP.get(side or "", {})
        ultimo_sinal = {
            "round_seq": round_seq,
            "round_id": round_id,
            "round_closed": round_closed,
            "signal_id": signal_id or str(ultimo_sinal.get("signal_id") or ""),
            "active": can_activate,                                                                   "consumed": already_done,
            "expired": False,
            "side": side,
            "button_color": btn_info.get("color"),
            "button_verified": button_verified,
            "chip": chip,
            "g1": g1,
            "tie_protection": tie_protection,
            "source": str(data.get("source") or "INDEX_CONFIRMED"),
            "created_at": now,
            "expires_at": now + ttl_sec if active_req else 0.0,
            "updated_at": now,
            "click_status": "READY_ONE_CLICK" if can_activate else (block_reason or "IDLE").upper(),
            "click_reason": block_reason,
        }

        if can_activate and signal_id:
            sinais_executados_ids.add(signal_id)
            if len(sinais_executados_ids) > 3000:
                sinais_executados_ids.clear()
                sinais_executados_ids.add(signal_id)
            deve_disparar = True
            _registrar_execucao_locked({
                "timestamp": datetime.now(TZ_BR).strftime("%Y-%m-%d %H:%M:%S"),
                "signal_id": signal_id,
                "round_seq": round_seq,
                "side": side,
                "button_color": btn_info.get("color"),
                "chip": chip,
                "g1": g1,
                "tie_protection": tie_protection,
                "status": "DISPATCHED_ONCE",
                "reason": "Confirmado e enviado ao executor",
            })
        elif active_req and block_reason:                                                             _registrar_execucao_locked({
                "timestamp": datetime.now(TZ_BR).strftime("%Y-%m-%d %H:%M:%S"),
                "signal_id": signal_id,
                "round_seq": round_seq,
                "side": side,
                "button_color": btn_info.get("color"),
                "chip": chip,
                "status": "BLOCKED",
                "reason": block_reason,
            })

        snapshot = _snapshot_sinal_locked()
                                                                                              wh_info = {"disparado": False, "motivo": block_reason or "sem_disparo"}
    if deve_disparar and side:
        wh_info = _enviar_webhook_macrodroid(side, signal_id)

    snapshot["webhook"] = wh_info
    return jsonify(snapshot)


@app.route("/api/signal/active", methods=["GET", "POST", "OPTIONS"])
def api_signal_active():
    if request.method == "OPTIONS":
        return ("", 204)
    if request.method == "POST":
        return api_signal()
    with estado_lock:
        return jsonify(_snapshot_sinal_locked())
                                                                                          
@app.route("/api/signal/consume", methods=["GET", "POST", "OPTIONS"])
@app.route("/api/signal/ack", methods=["GET", "POST", "OPTIONS"])
@app.route("/api/webhook/ack", methods=["GET", "POST", "OPTIONS"])                        def api_signal_ack():
    if request.method == "OPTIONS":
        return ("", 204)
    data = request.args if request.method == "GET" else (request.get_json(silent=True) or {})                                                                                           ack_id = str(data.get("signal_id") or "").strip()
    executor_status = str(data.get("status") or "CLICKED_ONCE").strip().upper()
    button_ok = data.get("button_verified", True)

    with estado_lock:
        if not ack_id or ultimo_sinal.get("signal_id") == ack_id:
            if ack_id:
                sinais_executados_ids.add(ack_id)
            ultimo_sinal["consumed"] = True
            ultimo_sinal["active"] = False
            ultimo_sinal["button_verified"] = bool(button_ok)                                         ultimo_sinal["click_status"] = executor_status
            ultimo_sinal["updated_at"] = time.time()
            _registrar_execucao_locked({
                "timestamp": datetime.now(TZ_BR).strftime("%Y-%m-%d %H:%M:%S"),
                "signal_id": ack_id or ultimo_sinal.get("signal_id"),
                "side": ultimo_sinal.get("side"),
                "status": executor_status,
                "reason": "ACK recebido do executor",
            })
        return jsonify(_snapshot_sinal_locked())                                          

@app.route("/api/token", methods=["POST"])
def api_set_token():
    global override_ativo
    if not _server_auth_ok():
        return jsonify({"ok": False, "error": "Unauthorized"}), 401
    body = request.get_json(silent=True) or {}
    novo_token = str(body.get("token") or "").removeprefix("Bearer ").removeprefix("bearer ").strip()
    if not novo_token:
        return jsonify({"ok": False, "erro": "Token vazio"}), 400
    override_ativo = True
    set_token(novo_token, autenticado=True, etapa="OVERRIDE_OK")
    autenticar_plataforma_trevora(novo_token, forcar=False)
    limpar_bloqueio_temporario()
    try:
        res = consultar_api_e_atualizar(forcar=True)
        return jsonify({
            "ok": True,
            "mensagem": "Token aplicado com sucesso",
            "total": res["total"],
            "stale": res.get("stale"),
            "data_lag_seconds": res.get("data_lag_seconds"),
        })
    except Exception as exc:
        with estado_lock:
            estado_servidor["online"] = False
            estado_servidor["ultimo_erro"] = str(exc)
        return jsonify({"ok": False, "erro": str(exc)}), 500


@app.route("/api/atualizar", methods=["POST"])
def api_atualizar():
    if not _server_auth_ok():
        return jsonify({"ok": False, "error": "Unauthorized"}), 401
    try:
        resultado = consultar_api_e_atualizar(forcar=True)
        return jsonify(resultado)
    except RateLimitError as exc:
        with estado_lock:
            estado_servidor["online"] = False
            estado_servidor["ultimo_erro"] = str(exc)
        return jsonify({"ok": False, "erro": str(exc)}), 429
    except Exception as exc:
        with estado_lock:                                                                             estado_servidor["online"] = False
            estado_servidor["ultimo_erro"] = str(exc)
        return jsonify({"ok": False, "erro": str(exc)}), 500


if __name__ == "__main__":
    _init_access_db()
    _carregar_snapshot_disco()
    aplicar_credenciais_configuradas(forcar_arquivo=True)

    threading.Thread(target=loop_coleta_background, daemon=True).start()
    threading.Thread(target=loop_ai_signals_background, daemon=True).start()
    print(f"Servidor rodando em http://127.0.0.1:{PORT} (Gate={GATE_REQUIRED} / Admin=/admin?key={ADMIN_KEY})", flush=True)
    app.run(host="0.0.0.0", port=PORT, debug=False)