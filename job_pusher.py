import asyncio
import httpx
import logging
from typing import List
import time
from urllib.parse import urlparse

# ---------- CONFIG (hardcoded) ----------
# Substitua estes valores apenas se precisar.
# ATENÇÃO: token no código é inseguro — recomendado usar variáveis de ambiente.
ROBLOX_PLACE_ID = 109983668079237

# URL completa do endpoint que recebe os job_ids (inclua path se necessário)
TARGET_ADD_POOL_URL = "https://lastchance-je16.onrender.com/add-pool"

# Token para o header X-Token (o token que você passou)
X_TOKEN = "Qe4pVJZy7Wn82Xs0bL6tCFAiR3S9dUEq"
# -----------------------------

ROBLOX_SERVERS_URL = "https://games.roblox.com/v1/games/{place_id}/servers/Public?sortOrder=Asc&limit={limit}"
LIMIT_PER_FETCH = 100                  # quantos servers pedir por chamada (<=100)
POLL_INTERVAL_SECONDS = 20             # a cada 20 segundos
REQUEST_TIMEOUT = 10                   # segundos
MAX_RETRIES = 3
RETRY_BACKOFF_FACTOR = 2               # exponencial: 1,2,4s...

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("job_pusher")

# Validação rápida do TARGET_ADD_POOL_URL
if TARGET_ADD_POOL_URL:
    parsed = urlparse(TARGET_ADD_POOL_URL)
    if not parsed.scheme:
        logger.warning("TARGET_ADD_POOL_URL sem esquema; adicionando 'https://' automaticamente.")
        TARGET_ADD_POOL_URL = "https://" + TARGET_ADD_POOL_URL
else:
    logger.warning("TARGET_ADD_POOL_URL não definido. Defina TARGET_ADD_POOL_URL se quiser enviar job_ids.")

if not X_TOKEN:
    logger.warning("X_TOKEN não configurado. Requests autenticados podem falhar.")


async def fetch_job_ids_from_roblox(client: httpx.AsyncClient, place_id: int, limit: int = 100) -> List[str]:
    url = ROBLOX_SERVERS_URL.format(place_id=place_id, limit=limit)
    attempt = 0
    while attempt < MAX_RETRIES:
        try:
            resp = await client.get(url, timeout=REQUEST_TIMEOUT)
            if resp.status_code != 200:
                logger.warning(f"Roblox API não retornou 200 (status={resp.status_code}). Body: {resp.text[:200]}")
                attempt += 1
                await asyncio.sleep(RETRY_BACKOFF_FACTOR ** attempt)
                continue

            data = resp.json()
            servers = data.get("data", [])
            job_ids = [s["id"] for s in servers if isinstance(s, dict) and "id" in s]
            job_ids = [str(j) for j in job_ids]
            logger.info(f"Peguei {len(job_ids)} job-ids da Roblox (place_id={place_id})")
            return job_ids

        except (httpx.HTTPError, ValueError) as e:
            attempt += 1
            logger.error(f"Erro ao buscar Roblox (attempt {attempt}/{MAX_RETRIES}): {e}")
            await asyncio.sleep(RETRY_BACKOFF_FACTOR ** attempt)

    logger.error("Falhou em obter job-ids da Roblox após múltiplas tentativas.")
    return []


async def post_job_ids_to_target(client: httpx.AsyncClient, url: str, token: str, job_ids: List[str]) -> bool:
    if not job_ids:
        logger.debug("Nenhum job-id para enviar — pulando POST")
        return False

    payload = {"job_ids": job_ids}
    headers = {
        "X-Token": token,
        "Content-Type": "application/json"
    }

    attempt = 0
    while attempt < MAX_RETRIES:
        try:
            resp = await client.post(url, json=payload, headers=headers, timeout=REQUEST_TIMEOUT)
            if resp.status_code in (200, 201):
                logger.info(f"Enviado {len(job_ids)} job-ids para {url} — status {resp.status_code}")
                try:
                    logger.debug("Resposta do servidor: %s", resp.json())
                except Exception:
                    pass
                return True
            else:
                logger.warning(f"POST retornou status {resp.status_code}. Body: {resp.text[:200]}")
                attempt += 1
                await asyncio.sleep(RETRY_BACKOFF_FACTOR ** attempt)
        except httpx.HTTPError as e:
            attempt += 1
            logger.error(f"Erro no POST para target (attempt {attempt}/{MAX_RETRIES}): {e}")
            await asyncio.sleep(RETRY_BACKOFF_FACTOR ** attempt)

    logger.error("Não foi possível enviar job-ids para o servidor após múltiplas tentativas.")
    return False


async def worker_loop():
    async with httpx.AsyncClient() as client:
        logger.info("Iniciando loop de fetching -> push")
        try:
            while True:
                start_ts = time.time()
                job_ids = await fetch_job_ids_from_roblox(client, ROBLOX_PLACE_ID, LIMIT_PER_FETCH)

                unique_job_ids = list(dict.fromkeys(job_ids))  # mantém ordem, remove duplicatas
                if not unique_job_ids:
                    logger.info("Nenhum job-id obtido nesta rodada. Aguardando próximo intervalo.")
                else:
                    if not TARGET_ADD_POOL_URL:
                        logger.error("TARGET_ADD_POOL_URL não configurado — pulando envio.")
                    else:
                        sent = await post_job_ids_to_target(client, TARGET_ADD_POOL_URL, X_TOKEN, unique_job_ids)
                        if not sent:
                            logger.warning("Envio falhou — será tentado novamente na próxima iteração.")

                elapsed = time.time() - start_ts
                sleep_for = max(0, POLL_INTERVAL_SECONDS - elapsed)
                await asyncio.sleep(sleep_for)
        except asyncio.CancelledError:
            logger.info("worker_loop recebido CancelledError — saindo graciosamente")
            raise
        except Exception as e:
            logger.exception("Erro não esperado no worker_loop: %s", e)
            await asyncio.sleep(5)


def main():
    try:
        asyncio.run(worker_loop())
    except KeyboardInterrupt:
        logger.info("Recebido KeyboardInterrupt — finalizando.")
    except Exception as e:
        logger.exception("Erro fatal no main: %s", e)


if __name__ == "__main__":
    main()
