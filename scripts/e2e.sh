#!/usr/bin/env bash
# Roteiro ponta a ponta do CLI do DaedalusPy, numa pasta temporária.
#
# Cria uma lib com dado pessoal, governa como uma pessoa faria depois do create-data e roda o
# fluxo inteiro: create → check → run → erros → build → grafo → show → backfill → freshness →
# arquivo a arquivo → docs → LGPD → audit lake → governança → retenção → upgrade → wheel num
# venv sem daedaluspy. Cada caso é uma linha com o código esperado e o obtido.
#
# Canários (CPF com dígito calculado, e-mail, nome, chave da máscara, segredo de conexão e
# SEGREDO_AUDITOR) entram pelo raw e pelo ambiente. A varredura decodifica Parquet (todas as
# colunas como texto, metadata e estatísticas) e lê os outros arquivos em bytes; roda antes da
# retenção (com clear e model no lake) e no fim. Só o raw pode ter o dado aberto. O próprio
# roteiro prova que a varredura detecta: planta um canário num texto e num Parquet comprimido.
#
# A seção "Correções da auditoria da onda 3" cobre o contrato do CLI nas correções dos
# achados AUD-01..19 (--dry-run, códigos de uso, máscara, doctor, entidade sem dono e o órfão do
# audit lake); o test do dado gravado (AUD-04) está na E2E-12. Para entrega em andamento
# noutro ramo, um caso pode levar PENDENTE="achado · dono": se falha, mostra o achado e o dono;
# sem E2E_TOLERAR_PENDENTES=1, pendente também reprova o roteiro.
#
# Uso:   bash scripts/e2e.sh
#        DAEDALUSPY=/caminho/daedaluspy PYTHON=/caminho/python E2E_KEEP=1 bash scripts/e2e.sh
# Variáveis: E2E_KEEP=1 mantém a pasta; E2E_FAIL_FAST=1 para no primeiro caso que falha;
#            E2E_TOLERAR_PENDENTES=1 sai com 0 mesmo com pendentes; AZURITE_BLOB_BIN=<.../azurite-blob>
#            roda também tests/test_cloud_e2e_azurite.py (E2E-28; com ela, teste pulado é falha e o node
#            precisa estar no PATH); E2E_CTRL_C_APOS=4 é o tempo até o
#            SIGINT do E2E-11; E2E_PYCACHE troca o cache de bytecode (padrão ~/.cache/daedaluspy-e2e).
#
# Precisa de: daedaluspy no PATH (ou DAEDALUSPY) e um python com ele, o extra dev (pytest,
# jsonschema, defusedxml) e azure-storage-blob e azure-identity para o doctor, porque as entidades
# do roteiro usam --cloud azure (pip install -e '.[dev,cloud-tests]', como no CI). Nada sai da
# máquina: o lake é local (LAKE_LOCAL_ROOT), o segredo de conexão é falso e o venv do E2E-25
# instala o wheel sem rede (--no-index). O apoio em Python fica em scripts/e2e_apoio.py.
# Alvo: menos de 2 minutos sem Azurite.
set -euo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO="$(cd "$HERE/.." && pwd)"
APOIO="$HERE/e2e_apoio.py"
DAEDALUSPY="${DAEDALUSPY:-daedaluspy}"
PYTHON="${PYTHON:-python3}"
KEEP="${E2E_KEEP:-0}"
FAIL_FAST="${E2E_FAIL_FAST:-0}"
TOLERAR="${E2E_TOLERAR_PENDENTES:-0}"
DATE="2026-12-18"
PREVIOUS="2026-12-17"
FIRST="2026-12-16"
PIPELINE="crm_cliente_ativo_clear"
MODEL_PIPELINE="crm_clientes_por_uf_model"
FILES_PIPELINE="fiscal_item_nota_clear"
STARTED=$SECONDS

WORK="$(mktemp -d "${TMPDIR:-/tmp}/daedaluspy-e2e.XXXXXX")"
PROJECT="$WORK/projeto"
OUT="$WORK/saidas"
PEND="$WORK/pendentes"  # saídas que vazam hoje (AUD-01/02): têm varredura própria
mkdir -p "$PROJECT" "$OUT" "$PEND"

cleanup() {
    chmod -R u+rwX "$WORK" 2>/dev/null || true
    if [ -n "${PYCACHE:-}" ]; then rm -rf "$PYCACHE$WORK"; fi  # bytecode do projeto temporário
    if [ "$KEEP" = "1" ]; then
        echo "pasta mantida: $WORK"
    else
        rm -rf "$WORK"
    fi
}
trap cleanup EXIT

apoio() { "$PYTHON" -I "$APOIO" "$@"; }

# --- canários -------------------------------------------------------------------------
# CPF fictício com dígito verificador calculado (nada de CPF literal no repositório).
cpf_from() {
    local base="$1" i size total
    local -a d=()
    for ((i = 0; i < 9; i++)); do d+=("${base:i:1}"); done
    for size in 9 10; do
        total=0
        for ((i = 0; i < size; i++)); do total=$((total + d[i] * (size + 1 - i))); done
        d+=($(((total * 10 % 11) % 10)))
    done
    printf '%s' "${d[@]}"
}

UUID="$(cat /proc/sys/kernel/random/uuid 2>/dev/null || "$PYTHON" -c 'import uuid; print(uuid.uuid4())')"
CANARY_CPF="$(cpf_from 528193746)"
CANARY_CPF_FMT="${CANARY_CPF:0:3}.${CANARY_CPF:3:3}.${CANARY_CPF:6:3}-${CANARY_CPF:9:2}"
# AUD-36: as formas que um sistema dá ao CPF ao limpar um nome de arquivo ("_" ou espaço entre os blocos)
CANARY_CPF_SUB="${CANARY_CPF:0:3}_${CANARY_CPF:3:3}_${CANARY_CPF:6:3}_${CANARY_CPF:9:2}"
CANARY_CPF_ESP="${CANARY_CPF:0:3} ${CANARY_CPF:3:3} ${CANARY_CPF:6:3} ${CANARY_CPF:9:2}"
CANARY_EMAIL="canario.${UUID:0:8}@example.com"
CANARY_NAME="Canarina Ponta-a-Ponta"
CANARY_KEY="chave-e2e-canario-${UUID:9:4}-5f4e3d2c1b0a-nunca-sai"
CANARY_SECRET="c2VncmVkby1lMmUtY2FuYXJpby01MjgxOTM="
CANARY_AUDITOR="canario-${UUID}"
OTHER_CPF="$(cpf_from 100200300)"

unset DAEDALUS_ENV SECRETS_PROVIDER DAEDALUSPY_ARTIFACTS_DIR
export LAKE_LOCAL_ROOT="$WORK/lake"
export DATA_MASK_KEY="$CANARY_KEY"
export DAEDALUSPY_RUN_RESULTS_DIR="$WORK/run_results"
export AZURE_STORAGE_CONNECTION_STRING="DefaultEndpointsProtocol=https;AccountName=conta;AccountKey=${CANARY_SECRET};EndpointSuffix=core.windows.net"
export SEGREDO_AUDITOR="$CANARY_AUDITOR"
# O notebook e os trechos de lib do roteiro leem a chave pelo MaskConfig (DOTENV), como o engenheiro faz
# no dev: o .env fica fora das pastas varridas.
mkdir -p "$WORK/segredos"
E2E_ENV_FILE="$WORK/segredos/e2e.env"
printf 'DATA_MASK_KEY=%s\n' "$CANARY_KEY" >"$E2E_ENV_FILE"
export E2E_ENV_FILE
NOTEBOOK="$WORK/segredos/notebook.py"
cat >"$NOTEBOOK" <<'PY'
"""
O que o notebook do Synapse ou o job faz, sem o daedaluspy: monta o lake, a chave da máscara (MaskConfig)
e o logger, passa ao config do pipeline e roda a linha de comando do flow.
Uso: notebook.py <lib> <pipeline> <arquivo .env> <pasta do run_results> [--date D] [--until S] [--file F]
"""
import importlib
import os
import sys

lib, pipeline, env_file, run_results_dir, *argv = sys.argv[1:]
settings = importlib.import_module(f"{lib}.config.config")
base = importlib.import_module(f"{pipeline}.base")
logging = importlib.import_module(f"{lib}.tools.logger")
config_module = importlib.import_module(f"{pipeline}.config")
flow_module = importlib.import_module(f"{pipeline}.flowbuilder")


def declared(module, kind):
    return next(c for c in vars(module).values()
                if isinstance(c, type) and issubclass(c, kind) and c is not kind and c.__module__ == module.__name__)


lake = settings.LocalConfig.from_env(os.environ, "datalake")
mask_key = settings.MaskConfig(env_source=settings.EnvSource.DOTENV, env_file_path=env_file).mask_key()
logger = logging.Logger([logging.ConsoleDestination()])
config = declared(config_module, base.PipelineConfig)(lake=lake, mask_key=mask_key, logger=logger)
sys.exit(declared(flow_module, base.FlowBuilder)(config, run_results_dir=run_results_dir).cli(argv))
PY
# Bytecode fora da árvore do projeto (nada de __pycache__ nos arquivos gerados) e num cache que fica
# entre execuções: polars, pandas e pyarrow não recompilam a cada roteiro. O que é da pasta temporária sai
# na limpeza. E2E_PYCACHE troca o lugar do cache.
unset PYTHONDONTWRITEBYTECODE
PYCACHE="${E2E_PYCACHE:-${XDG_CACHE_HOME:-$HOME/.cache}/daedaluspy-e2e/pycache}"
export PYTHONPYCACHEPREFIX="$PYCACHE"
# temporários dos comandos (o build isolado do build-wheel, o pip) também ficam na pasta do roteiro
export TMPDIR="$WORK/tmp"
mkdir -p "$TMPDIR"
LAKE="$LAKE_LOCAL_ROOT/datalake"
RR="$DAEDALUSPY_RUN_RESULTS_DIR/run_results.json"

# --- casos ------------------------------------------------------------------------------
N=0
PASSED=0
FAILED=()
PENDING_FAILED=()
PENDING_PASSED=0

# Hash de nomes, pastas e conteúdo (ignora __pycache__, .pytest_cache e .daedaluspy abaixo da raiz).
arvore() {
    local item
    for item in "$@"; do
        if [ -f "$item" ]; then
            printf 'arquivo %s ' "$item"
            sha256sum <"$item"
        elif [ -d "$item" ]; then
            # o log do run (<container>/logs/<pipeline>/, um por execução, também na falha) fica fora:
            # INTACTO confere o dado; o log da falha tem caso próprio (LOG-01)
            (cd "$item" && find . \( -name __pycache__ -o -name .pytest_cache -o -name .daedaluspy -o -path './*/logs' \) \
                -prune -o -type d -print | LC_ALL=C sort &&
                find . \( -name __pycache__ -o -name .pytest_cache -o -name .daedaluspy -o -path './*/logs' \) -prune \
                    -o -type f -print0 | LC_ALL=C sort -z | xargs -0 -r sha256sum)
        else
            echo "ausente $item"
        fi
    done | sha256sum | cut -c1-64
}

tem_canario() {
    grep -aqF -e "$CANARY_CPF" -e "$CANARY_CPF_FMT" -e "$CANARY_CPF_SUB" -e "$CANARY_CPF_ESP" -e "$CANARY_EMAIL" \
        -e "$CANARY_NAME" -e "$CANARY_KEY" -e "$CANARY_SECRET" -e "$CANARY_AUDITOR" "$@" 2>/dev/null
}
sem_canario() { ! tem_canario "$@"; }

# Tempo de cada caso (bash 5: EPOCHREALTIME; sem ele, a coluna fica vazia).
agora_us() { local t="${EPOCHREALTIME:-}"; printf '%s' "${t//[.,]/}"; }
T0=""
inicia() { T0="$(agora_us)"; }
duracao() {  # "1,2s" desde o inicia
    local now
    now="$(agora_us)"
    if [ -z "$T0" ] || [ -z "$now" ]; then return 0; fi
    local tenths=$(((now - T0) / 100000))
    printf '%d,%ds' $((tenths / 10)) $((tenths % 10))
}

# registra <esperado> <obtido> <rótulo> <motivo da falha ou vazio> [arquivo base da saída]
registra() {
    local expected="$1" got="$2" label="$3" why="$4" base="${5:-}"
    local shown="esperado $expected, obtido $got" took
    took="$(duracao)"
    if [ -z "$why" ]; then
        PASSED=$((PASSED + 1))
        if [ -n "${PENDENTE:-}" ]; then PENDING_PASSED=$((PENDING_PASSED + 1)); fi
        printf 'ok      %-26s %6s  %s\n' "$shown" "$took" "$label"
        return 0
    fi
    if [ -n "${PENDENTE:-}" ]; then
        PENDING_FAILED+=("[$PENDENTE] $label: ${why#; }")
        printf 'PEND    %-26s %6s  %s  [%s]: %s\n' "$shown" "$took" "$label" "$PENDENTE" "${why#; }"
        return 0
    fi
    FAILED+=("$label: ${why#; }")
    printf 'FALHOU  %-26s %6s  %s: %s\n' "$shown" "$took" "$label" "${why#; }"
    if [ -n "$base" ]; then
        if tem_canario "$base".out "$base".err; then
            echo "  (saída omitida: tem um canário; veja $base.* com E2E_KEEP=1)"
        else
            cat "$base".out "$base".err 2>/dev/null | tail -n 25 | sed 's/^/  | /'
        fi
    fi
    KEEP=1
    if [ "$FAIL_FAST" = "1" ]; then exit 1; fi
    return 0
}

# caso <esperado> <rótulo> -- comando...
# Opções por variável, só para esta chamada:
#   ONDE=pasta (padrão: o projeto)   ENTRADA=texto do stdin   MOSTRA=$'texto\noutro' (stdout+stderr)
#   NAO_MOSTRA=$'texto'   INTACTO="pastas ou arquivos" (hash igual antes e depois)   AUSENTE=caminho
# Com --json nos argumentos, o stdout tem de ser um único JSON com exit_code igual ao do processo.
caso() {
    local expected="$1" label="$2"
    shift 3
    N=$((N + 1))
    inicia
    local base slug="${label//[^a-zA-Z0-9_-]/_}"
    base="$(printf '%s/%03d-%s' "$OUT" "$N" "${slug:0:80}")"
    local before="" code=0 why="" line arg
    if [ -n "${INTACTO:-}" ]; then
        # shellcheck disable=SC2086
        before="$(arvore $INTACTO)"
    fi
    if [ -n "${ENTRADA+x}" ]; then
        if printf '%s' "$ENTRADA" | (cd "${ONDE:-$PROJECT}" && "$@") >"$base.out" 2>"$base.err"; then code=0; else code=$?; fi
    else
        if (cd "${ONDE:-$PROJECT}" && "$@") >"$base.out" 2>"$base.err" </dev/null; then code=0; else code=$?; fi
    fi
    if [ "$code" -ne "$expected" ]; then why="saiu com $code"; fi
    if [ -n "${MOSTRA:-}" ]; then
        while IFS= read -r line; do
            [ -z "$line" ] && continue
            grep -aqiF -- "$line" "$base.out" "$base.err" || why="$why; não mostrou '$line'"
        done <<<"$MOSTRA"
    fi
    if [ -n "${NAO_MOSTRA:-}" ]; then
        while IFS= read -r line; do
            [ -z "$line" ] && continue
            if grep -aqiF -- "$line" "$base.out" "$base.err"; then why="$why; mostrou '$line'"; fi
        done <<<"$NAO_MOSTRA"
    fi
    if [ -n "${INTACTO:-}" ]; then
        # shellcheck disable=SC2086
        [ "$before" = "$(arvore $INTACTO)" ] || why="$why; o hash de antes e depois mudou"
    fi
    if [ -n "${AUSENTE:-}" ] && [ -e "$AUSENTE" ]; then why="$why; criou $AUSENTE"; fi
    for arg in "$@"; do
        if [ "$arg" = "--json" ]; then
            local msg
            msg="$(apoio json "$base.out" "$code" 2>&1)" || why="$why; JSON: $msg"
            break
        fi
    done
    LAST="$base"
    registra "$expected" "$code" "$label" "$why" "$base"
}

# verifica <rótulo> -- comando...: passa se o comando sair com 0 (a saída dele vira o motivo)
verifica() {
    local label="$1"
    shift 2
    N=$((N + 1))
    inicia
    local out code=0
    out="$("$@" 2>&1)" || code=$?
    if [ "$code" -eq 0 ]; then
        registra "ok" "ok" "$label" ""
    else
        if printf '%s' "$out" | tem_canario; then out="(detalhe omitido: tem um canário)"; fi
        registra "ok" "falha" "$label" "$(printf '%s' "${out:-sem detalhe}" | tail -n 3 | tr '\n' ' ')"
    fi
}

secao() { printf '\n== [%ss] %s\n' "$((SECONDS - STARTED))" "$*"; }

# trocar <arquivo> <regex de linha> <linha nova>: edição por regex (o template pode mudar o comentário)
trocar() { apoio trocar "$@"; }

# replace_in <arquivo> <texto atual> <texto novo>: edição literal; falha se o texto não existe
replace_in() {
    "$PYTHON" - "$1" "$2" "$3" <<'PY'
import sys
from pathlib import Path

path, old, new = Path(sys.argv[1]), sys.argv[2], sys.argv[3]
text = path.read_text(encoding="utf-8")
if old not in text:
    sys.exit(f"replace_in: texto não encontrado em {path}: {old!r}")
path.write_text(text.replace(old, new), encoding="utf-8")
PY
}

# Caminhos do lake que o roteiro usa, todos pelo 'daedaluspy path --json' (o mesmo main(), num processo
# só: um processo por caminho custava segundos). lake_path <Entidade> <data> [arquivo] lê a tabela.
PATHS="$WORK/caminhos.tsv"
lake_path() {
    local key="$1@$2${3:+@$3}" found
    found="$(awk -F '\t' -v k="$key" '$1 == k {print $2}' "$PATHS")"
    [ -n "$found" ] || { echo "lake_path: $key fora da tabela" >&2; return 1; }
    printf '%s/%s' "$LAKE_LOCAL_ROOT" "$found"
}

contem() { grep -aqF -- "$1" "${@:2}"; }
# saida_igual <esperado> -- comando...: o stdout do comando é exatamente o esperado
saida_igual() {
    local expected="$1" got
    shift 2
    got="$("$@")" || return 1
    [ "$got" = "$expected" ] || { echo "obtido: $(printf '%s' "$got" | tr '\n' '|')"; return 1; }
}
# saida_casa <regex> -- comando...: alguma linha do stdout casa com a regex
saida_casa() {
    local pattern="$1"
    shift 2
    "$@" | grep -qE -- "$pattern" || { echo "nenhuma linha casa com $pattern"; return 1; }
}
# so_token <parquet> <colunas...>: as colunas só têm token, nunca o canário aberto
so_token() { printf '%s\n%s\n%s\n' "$CANARY_CPF" "$CANARY_CPF_FMT" "$CANARY_EMAIL" | apoio tokens "$@"; }
# detecta <comando...>: o comando tem de sair com 1 (a varredura achou o canário plantado)
detecta() { if "$@" >/dev/null 2>&1; then echo "não detectou"; return 1; fi; }

SCHEMAS="$("$PYTHON" -c 'import daedaluspy, os; print(os.path.join(os.path.dirname(daedaluspy.__file__), "schemas"))' 2>/dev/null || echo "$REPO/daedaluspy/schemas")"
VERSION="$("$DAEDALUSPY" --version | awk '{print $2}')"
# o carimbo da base só muda quando a base muda: numa correção do pacote ele fica atrás da versão
TEMPLATE="$("$PYTHON" -c 'from daedaluspy.lib_template import TEMPLATE_VERSION; print(TEMPLATE_VERSION)')"
echo "daedaluspy: $(command -v "$DAEDALUSPY" || echo "$DAEDALUSPY") $VERSION"
echo "pasta: $WORK"

# =========================================================================================
secao "E2E-00 ajuda e versão"
MOSTRA="daedaluspy 2." caso 0 "E2E-00 --version mostra 2.x" -- "$DAEDALUSPY" --version
MOSTRA="--help" caso 2 "E2E-00 sem comando sai com 2 e aponta o --help" -- "$DAEDALUSPY"
# --help de todos os comandos e subcomandos pelo mesmo main() do executável, num processo só
HELP_DIR="$OUT/ajuda"
HELP_CMDS=(create-lib discover create-data create-service create-pipeline create-step build-wheel install-library check run
    test doctor path upgrade ls lineage build backfill freshness show monitor docs "docs generate" "docs serve" privacy
    "privacy ropa" "privacy subject" "privacy erase" "privacy incident" "privacy ripd" retention governance "governance export" "governance quality" "governance report"
    "governance contract" audit "audit lake")
apoio ajuda "$HELP_DIR" "${HELP_CMDS[@]}"
ajuda_ok() {  # ajuda_ok <comando>: --help saiu com 0 e tem "Exemplos:"
    local file="$HELP_DIR/${1// /_}" code why=""
    N=$((N + 1))
    T0=""  # o --help de todos rodou num processo só, antes
    code="$(cat "$file.rc")"
    [ "$code" = "0" ] || why="saiu com $code"
    grep -qF "Exemplos:" "$file.out" || why="$why; sem 'Exemplos:'"
    registra 0 "$code" "UX-17 $1 --help com Exemplos:" "$why"
}
for cmd in "${HELP_CMDS[@]}"; do ajuda_ok "$cmd"; done

# =========================================================================================
secao "E2E-01/03 criação"
LIB="$PROJECT/corp_data"
caso 0 "E2E-01 create-lib" -- "$DAEDALUSPY" create-lib corp_data
INTACTO="$PROJECT" MOSTRA="--force" \
    caso 1 "E2E-01 create-lib de novo sai com 1, pede --force e não altera nada" -- "$DAEDALUSPY" create-lib corp_data
verifica "UX-29 .daedaluspy/ no .gitignore da lib" -- contem ".daedaluspy" "$LIB/.gitignore"
MOSTRA=$'nenhum nó no projeto\ndaedaluspy create-data' \
    caso 0 "LS-01 ls num projeto só com a lib sai com 0 e dá o próximo passo" -- "$DAEDALUSPY" ls
caso 2 "SEL-05 seleção explícita vazia num projeto sem nós continua 2" -- "$DAEDALUSPY" ls --select tier:raw
caso 0 "E2E-03 create-data raw com dado pessoal" -- "$DAEDALUSPY" create-data Cliente --tier raw --cloud azure \
    --columns id_cliente:int,cpf,email,nome,uf,data_cadastro:date --primary-key id_cliente
caso 0 "E2E-03 create-data clear com dado pessoal" -- "$DAEDALUSPY" create-data ClienteAtivo --tier clear --cloud azure \
    --columns id_cliente:int,cpf,email,uf,data_cadastro:date --primary-key id_cliente
caso 0 "E2E-03 create-data model (descrição com <script>)" -- "$DAEDALUSPY" create-data ClientesPorUf --tier model \
    --cloud azure --columns uf,clientes:int --primary-key uf --description "Clientes por UF <script>alert(1)</script>"
caso 0 "E2E-03 create-data raw xml arquivo a arquivo" -- "$DAEDALUSPY" create-data NotaXml --tier raw --cloud azure \
    --extension xml --save-by file
caso 0 "E2E-03 create-data clear arquivo a arquivo" -- "$DAEDALUSPY" create-data ItemNota --tier clear --cloud azure \
    --save-by file --columns chave:str,item:int,cpf,valor:decimal --primary-key chave item
verifica "E2E-03 colunas pessoais nascem com Category.TODO" -- contem "Personal(Category.TODO" \
    "$LIB/data/raw/cliente.py" "$LIB/data/clear/item_nota.py"
caso 2 "E2E-03 create-data snowflake sem stage sai com 2" -- "$DAEDALUSPY" create-data Outra --tier raw --cloud snowflake
caso 0 "E2E-03 create-service" -- "$DAEDALUSPY" create-service Crm --type api --models uf:str regiao:str
caso 0 "E2E-07 create-pipeline clear" -- "$DAEDALUSPY" create-pipeline crm ClienteAtivo --tier clear --sources clientes=Cliente
caso 0 "E2E-07 create-step" -- "$DAEDALUSPY" create-step "$PIPELINE" RemoveNome --reads clientes \
    --description "Tira o nome, que o clear não guarda."
caso 0 "E2E-14 create-pipeline model" -- "$DAEDALUSPY" create-pipeline crm ClientesPorUf --tier model --sources ativos=ClienteAtivo
caso 0 "E2E-17 create-pipeline arquivo a arquivo" -- "$DAEDALUSPY" create-pipeline fiscal ItemNota --tier clear \
    --sources notas=NotaXml
GENERATED_TESTS=(corp_data/tests "$PIPELINE/tests" "$MODEL_PIPELINE/tests")
caso 0 "CRT-06 testes gerados passam no pytest sem editar" -- "$PYTHON" -m pytest -q -p no:cacheprovider "${GENERATED_TESTS[@]}"
verifica "CRT-07 código gerado não importa daedaluspy" -- \
    bash -c '! grep -rnE "^\s*(import daedaluspy|from daedaluspy)" "$0" --include=*.py' "$PROJECT"
verifica "SEC-08 lib gerada e daedaluspy instalado pedem Python >= 3.11" -- bash -c \
    'grep -qF "python_requires=\">=3.11\"" "$0/setup.py" && test "$("$1" -c "import importlib.metadata as m; print(m.metadata(\"daedaluspy\")[\"Requires-Python\"])")" = ">=3.11"' \
    "$LIB" "$PYTHON"

# =========================================================================================
secao "E2E-04 check antes e depois da governança"
caso 3 "E2E-04 check com governança pendente sai com 3" -- "$DAEDALUSPY" check
caso 3 "E2E-04 check --json pendente" -- "$DAEDALUSPY" check --json
verifica "E2E-04 achados PRIV-01, PRIV-05, PRIV-06, PRIV-10 e GOV-01 no JSON" -- bash -c \
    'for c in PRIV-01 PRIV-05 PRIV-06 PRIV-10 GOV-01; do grep -qF "\"$c\"" "$1" || { echo "sem $c"; exit 1; }; done' _ "$LAST.out"

# A pessoa decide: domínio, finalidades, categoria, titulares, guarda, organização e certificação.
cat >>"$LIB/governance/domains.py" <<'PY'

    CRM = Domain(
        "crm",
        description="Cadastro e relacionamento com clientes.",
        owner=Role("Gerência de relacionamento", contact="dados-crm@example.com"),
        steward=Role("Engenharia de dados de CRM", contact="eng-dados-crm@example.com"),
    )
PY
cat >>"$LIB/governance/purposes.py" <<'PY'

    ATENDIMENTO = Purpose("Atender o cliente nos canais de suporte", legal_basis=(LGPD.CONTRATO, GDPR.CONTRACT))
PY
trocar "$LIB/governance/organization.py" '^    ORGANIZATION: Optional\[Organization\] = .*$' '    ORGANIZATION: Optional[Organization] = Organization(
        "Empresa Exemplo Ltda.",
        tax_id="00.000.000/0001-00",
        laws=(LGPD, GDPR),
        dpo=Role("Encarregado de dados (DPO)", contact="dpo@example.com"),
        contact=Role("Atendimento ao titular", contact="privacidade@example.com"),
    )'

GOV_IMPORT="from corp_data.governance import LGPD, Category, Domains, Freshness, LegalHold, Personal, Purposes, Retention, Subjects"
governa() {  # governa <arquivo> <retenção ou vazio> <linhas extras>
    local file="$1"
    trocar "$file" '^from corp_data\.governance import .*$' "" >/dev/null || true
    trocar "$file" '^class (\w+)\(BaseEntity\):' "$GOV_IMPORT

from corp_data.data.base import rules  # noqa: E402


class \1(BaseEntity):"
    # o create-data gera self.domain = None: a pessoa aponta o domínio do registro (GOV-01)
    trocar "$file" '^([ \t]*)self\.domain = .*$' "\1self.domain = Domains.CRM$3"
    if [ -n "$2" ]; then
        trocar "$file" '^([ \t]*)self\.retention = .*$' "\1self.retention = $2
\1self.subjects = Subjects.CUSTOMERS"
    fi
}
personal() {  # personal <arquivo> <coluna> <CONSTANTE> <categoria>
    trocar "$1" "^([ \t]*)$3 = Column\(\"$2\".*\$" "\1$3 = Column(\"$2\", str, personal=Personal(Category.$4, purposes=[Purposes.ATENDIMENTO]))"
}
governa "$LIB/data/raw/cliente.py" "Retention(years=5, after=self.Columns.DATA_CADASTRO)" ""
personal "$LIB/data/raw/cliente.py" cpf CPF IDENTIFIER
personal "$LIB/data/raw/cliente.py" email EMAIL CONTACT
personal "$LIB/data/raw/cliente.py" nome NOME IDENTIFICATION
trocar "$LIB/data/raw/cliente.py" '^(\s*)UF = Column\("uf".*$' '\1UF = Column("uf", str, rules=[rules.accepted("SP", "BA", "RS")])'
governa "$LIB/data/clear/cliente_ativo.py" "Retention(years=5, after=self.Columns.DATA_CADASTRO)" "
        self.freshness = Freshness(warn_after_hours=26, error_after_hours=50)"
personal "$LIB/data/clear/cliente_ativo.py" cpf CPF IDENTIFIER
personal "$LIB/data/clear/cliente_ativo.py" email EMAIL CONTACT
governa "$LIB/data/model/clientes_por_uf.py" "" "
        self.certified_by = Domains.CRM.steward
        self.freshness = Freshness(warn_after_hours=26, error_after_hours=50)"
governa "$LIB/data/raw/nota_xml.py" "" ""
governa "$LIB/data/clear/item_nota.py" \
    'Retention(years=5, legal_hold=LegalHold(LGPD.GUARDA_OBRIGACAO_LEGAL, "guarda fiscal: CTN, art. 173"))' ""
personal "$LIB/data/clear/item_nota.py" cpf CPF IDENTIFIER

# Steps escritos à mão (o arquivo inteiro: o roteiro não depende do texto do template).
# RemoveNome aceita três falhas injetadas pelo ambiente, para os casos de erro do E2E-11 e do AUD-02.
cat >"$PROJECT/$PIPELINE/steps.py" <<'PY'
"""Steps do pipeline crm_cliente_ativo_clear: cada step faz uma coisa só, na ordem do FlowBuilder."""
import os
import time

import polars as pl

from .base import PipelineData, ProcessStep, Source


class CriaClienteAtivo(ProcessStep):
    """Começa o alvo ClienteAtivo a partir das fontes."""

    def __init__(self, clientes: Source) -> None:
        super().__init__(reads=[clientes])
        self.clientes = clientes

    def execute(self, data: PipelineData) -> pl.DataFrame:
        return data.read(self.clientes)


class RemoveNome(ProcessStep):
    """Tira o nome, que o clear não guarda."""

    def __init__(self, clientes: Source) -> None:
        super().__init__(reads=[clientes])
        self.clientes = clientes

    def execute(self, data: PipelineData) -> pl.DataFrame:
        if os.environ.get("E2E_FALHA_STEP"):  # scripts/e2e.sh: step que levanta exceção
            raise RuntimeError("falha injetada pelo e2e")
        if os.environ.get("E2E_FALHA_COM_VALOR"):  # scripts/e2e.sh: erro com o valor da coluna na mensagem
            data.target["cpf"].cast(pl.Int64)
        if os.environ.get("E2E_DORME"):  # scripts/e2e.sh: tempo para o Ctrl-C chegar no meio do run
            with open(os.environ["E2E_MARCA"], "w", encoding="utf-8") as marca:
                marca.write("step 2/2 em execução\n")  # prova de que o SIGINT chegou com o step rodando
            time.sleep(float(os.environ["E2E_DORME"]))
        return data.target.drop("nome")
PY
cat >"$PROJECT/$PIPELINE/tests/test_remove_nome.py" <<'PY'
"""Teste do step RemoveNome: o clear não guarda o nome."""
from corp_data.data.raw.cliente import Cliente

from ..base import PipelineData, Source
from ..steps import RemoveNome


def test_remove_nome():
    clientes = Source(Cliente)
    data = PipelineData.for_test(target=Cliente.fake(rows=20, seed=1)).add(clientes, Cliente.fake(rows=20, seed=1))
    result = RemoveNome(clientes=clientes).run(data)
    assert result.success
    assert "nome" not in result.output.columns
PY
cat >"$PROJECT/$MODEL_PIPELINE/steps.py" <<'PY'
"""Steps do pipeline crm_clientes_por_uf_model."""
import polars as pl

from .base import PipelineData, ProcessStep, Source


class CriaClientesPorUf(ProcessStep):
    """Conta os clientes ativos por UF."""

    def __init__(self, ativos: Source) -> None:
        super().__init__(reads=[ativos])
        self.ativos = ativos

    def execute(self, data: PipelineData) -> pl.DataFrame:
        return data.read(self.ativos).group_by("uf").agg(clientes=pl.col("id_cliente").count())
PY
cat >"$PROJECT/$FILES_PIPELINE/steps.py" <<'PY'
"""Steps do pipeline fiscal_item_nota_clear: uma nota XML por arquivo."""
from decimal import Decimal

import polars as pl
from defusedxml import ElementTree  # XML que vem de fora: sem entidade externa nem bomba de expansão

from .base import PipelineData, ProcessStep, Source


class CriaItemNota(ProcessStep):
    """Uma linha por <item> do XML da nota."""

    def __init__(self, notas: Source) -> None:
        super().__init__(reads=[notas])
        self.notas = notas

    def execute(self, data: PipelineData) -> pl.DataFrame:
        nota = ElementTree.parse(data.read(self.notas)).getroot()  # XML quebrado falha aqui (ParseError)
        itens = [
            {"chave": nota.get("chave"), "item": int(item.get("n")), "cpf": nota.get("cpf"),
             "valor": Decimal(item.get("valor"))}
            for item in nota.findall("item")
        ]
        return pl.DataFrame(itens, schema=["chave", "item", "cpf", "valor"])
PY
cat >"$PROJECT/$FILES_PIPELINE/tests/test_steps.py" <<'PY'
"""Teste do step CriaItemNota com um XML pequeno, sem tocar no lake."""
from io import BytesIO

from corp_data.data.raw.nota_xml import NotaXml

from ..base import PipelineData, Source
from ..steps import CriaItemNota

XML = b'<nota chave="NF9" cpf="00000000000"><item n="1" valor="1.50"/><item n="2" valor="2.00"/></nota>'


def test_cria_item_nota():
    notas = Source.each_file(NotaXml)
    result = CriaItemNota(notas=notas).run(PipelineData.for_test().add(notas, BytesIO(XML)))
    assert result.success and len(result.output) == 2
PY

caso 0 "E2E-04 check governado sai com 0" -- "$DAEDALUSPY" check
caso 0 "E2E-04 check --json governado" -- "$DAEDALUSPY" check --json
CHECK_JSON="$LAST.out"
verifica "CHK-09 findings com code, severity, message, fix, file e line; summary com errors e warnings" -- \
    "$PYTHON" -c 'import json, sys
r = json.load(open(sys.argv[1]))["result"]
assert set(r["summary"]) >= {"errors", "warnings"}, r["summary"]
missing = [k for f in r["findings"] for k in ("code", "severity", "message", "fix", "file", "line") if k not in f]
assert not missing, sorted(set(missing))' "$LAST.out"
caso 0 "E2E-07 testes da lib e dos pipelines depois das edições" -- "$PYTHON" -m pytest -q -p no:cacheprovider \
    "${GENERATED_TESTS[@]}" "$FILES_PIPELINE/tests"
caso 0 "UX-19 test sem argumentos roda o pytest da lib e dos pipelines" -- "$DAEDALUSPY" test
caso 0 "UX-19 test --unit (o mesmo pytest, pelo nome novo)" -- "$DAEDALUSPY" test --unit

# =========================================================================================
secao "E2E-08 dado no raw, onde o path diz"
apoio caminhos "$PROJECT" Cliente@2026-12-14 "Cliente@$FIRST" "Cliente@$PREVIOUS" "Cliente@$DATE" \
    Cliente@2026-12-15 Cliente@2019-01-10 "ClienteAtivo@$DATE" ClienteAtivo@2026-12-15 "ClientesPorUf@$DATE" \
    "NotaXml@$DATE@nfe_001.xml" >"$PATHS"
seed_raw() {  # seed_raw <data> [linha extra]: o raw guarda o dado aberto (acesso pelo RBAC do storage)
    local target
    target="$(lake_path Cliente "$1")"
    mkdir -p "$(dirname "$target")"
    {
        echo "id_cliente,cpf,email,nome,uf,data_cadastro"
        echo "1,${CANARY_CPF},${CANARY_EMAIL},${CANARY_NAME},SP,2020-01-10"
        echo "2,${OTHER_CPF},bruno@example.com,Bruno Lima,BA,2021-03-05"
        echo "3,$(cpf_from 400500600),carla@example.com,Carla Dias,RS,2026-11-30"
        if [ -n "${2:-}" ]; then echo "$2"; fi
    } >"$target"
}
for day in "$FIRST" "$PREVIOUS" "$DATE"; do seed_raw "$day"; done
seed_raw 2026-12-14 "4,$(cpf_from 700800900),dani@example.com,Dani Souza,XX,2026-12-01"  # UF fora da regra (TST-02)
RAW_D="$(lake_path Cliente "$DATE")"
CLEAR_D="$(lake_path ClienteAtivo "$DATE")"
MODEL_D="$(lake_path ClientesPorUf "$DATE")"
verifica "E2E-08 raw no caminho do path" -- contem "$CANARY_CPF" "$LAKE/raw/cliente/2026/12/2026.12.18/cliente.csv"

secao "E2E-05/06 path e doctor"
MOSTRA="clear/cliente_ativo/2026/12/2026.12.18/cliente_ativo.parquet" caso 0 "E2E-05 path igual ao teste gerado" -- \
    "$DAEDALUSPY" path ClienteAtivo --date "$DATE"
verifica "PTH-01 o teste gerado trava o mesmo caminho" -- \
    contem "clear/cliente_ativo/2026/12/2026.12.18/cliente_ativo.parquet" "$LIB/tests/data/test_cliente_ativo.py"
# arquivo a arquivo (2.1): o nome de origem não sai do raw (pode ter nome ou CPF do titular), e o path do raw o
# mostra como ***.<ext>; fora do raw a saída de cada arquivo se chama <filename da entidade>_<timestamp UTC>
MOSTRA=$'raw/nota_xml/2026/12/2026.12.18/***.xml\nno raw o arquivo fica com o nome de origem' NAO_MOSTRA="nfe_001" \
    caso 0 "E2E-05 path arquivo a arquivo com --file: no raw o nome sai ***" -- \
    "$DAEDALUSPY" path NotaXml --date "$DATE" --file nfe_001.xml
MOSTRA="clear/item_nota/2026/12/2026.12.18/item_nota_<timestamp UTC>.parquet" \
    caso 0 "E2E-05 path da saída arquivo a arquivo: <filename>_<timestamp UTC>" -- "$DAEDALUSPY" path ItemNota --date "$DATE"
caso 2 "E2E-05 path com parâmetro de outro layout sai com 2" -- "$DAEDALUSPY" path ClienteAtivo --sufix x
MOSTRA="ClienteAtivo" caso 2 "PTH-03 path de entidade inexistente sai com 2 e sugere" -- \
    "$DAEDALUSPY" path ClienteAtiva --date "$DATE"
caso 0 "E2E-06 doctor com a chave" -- "$DAEDALUSPY" doctor --offline
caso 0 "DOC-05 doctor --json" -- "$DAEDALUSPY" doctor --offline --json

# =========================================================================================
secao "E2E-09/10 run"
caso 0 "E2E-09 run grava o clear" -- "$DAEDALUSPY" run "$PIPELINE" --date "$DATE"
verifica "E2E-09 Parquet no caminho do path com CPF e e-mail em token" -- so_token "$CLEAR_D" cpf email
cp "$CLEAR_D" "$WORK/clear-primeira.parquet"
caso 0 "E2E-09 run de novo" -- "$DAEDALUSPY" run "$PIPELINE" --date "$DATE"
verifica "E2E-09 a segunda execução grava o mesmo conteúdo" -- apoio tabelas-iguais "$WORK/clear-primeira.parquet" "$CLEAR_D"
verifica "RUN-02 run_results valida no JSON Schema" -- apoio schema "$RR" "$SCHEMAS/run_results.schema.json"
INTACTO="$LAKE_LOCAL_ROOT" MOSTRA="***" \
    caso 0 "E2E-10 run --until mostra amostra mascarada e não grava" -- "$DAEDALUSPY" run "$PIPELINE" --date "$DATE" --until RemoveNome
MOSTRA="RemoveNome" caso 2 "E2E-10 run --until de step inexistente sai com 2 e lista os steps" -- \
    "$DAEDALUSPY" run "$PIPELINE" --date "$DATE" --until Nada
caso 2 "RUN-09 run sem --date sai com 2" -- "$DAEDALUSPY" run "$PIPELINE"
MOSTRA="Você quis dizer" caso 2 "RUN-09 pipeline inexistente sai com 2 e sugere" -- \
    "$DAEDALUSPY" run crm_cliente_ativo_clean --date "$DATE"
MOSTRA="2026-12-18" caso 2 "UX-04 data fora do ISO sai com 2 e mostra exemplo" -- \
    "$DAEDALUSPY" run "$PIPELINE" --date 18/12/2026

secao "E2E-11 erros do run (a partição anterior fica intacta)"
# Em cada erro, o hash do lake inteiro (o raw é preparado antes de medir): a partição anterior do
# clear fica igual e nada de arquivo novo ou parcial aparece em lugar nenhum.
CLEAR_DIR_D="$(dirname "$CLEAR_D")"
MOSTRA="raw/cliente/2026/12/2026.12.10" \
    caso 1 "E2E-11 partição de Cliente ausente sai com 1 e mostra o caminho" -- "$DAEDALUSPY" run "$PIPELINE" --date 2026-12-10
caso 1 "E2E-27 o mesmo erro em --json sai com 1" -- "$DAEDALUSPY" run "$PIPELINE" --date 2026-12-10 --json
cp "$RAW_D" "$WORK/raw-d.csv"
echo "1,${CANARY_CPF_FMT},outro.${CANARY_EMAIL},${CANARY_NAME},SP,2020-01-10" >>"$RAW_D"  # id_cliente 1 de novo
INTACTO="$LAKE_LOCAL_ROOT" MOSTRA="id_cliente" \
    caso 3 "E2E-11 PK duplicada sai com 3, amostra mascarada e partição anterior intacta (hash)" -- \
    "$DAEDALUSPY" run "$PIPELINE" --date "$DATE"
cp "$WORK/raw-d.csv" "$RAW_D"
INTACTO="$LAKE_LOCAL_ROOT" MOSTRA="step 2/2" \
    caso 1 "E2E-11 step que levanta exceção sai com 1 e diz o step n/N" -- \
    env E2E_FALHA_STEP=1 "$DAEDALUSPY" run "$PIPELINE" --date "$DATE"
# Ctrl-C: SIGINT pelo timeout depois de E2E_CTRL_C_APOS segundos, com o step 2/2 dormindo
MARCA="$WORK/ctrl-c.marca"
INTACTO="$LAKE_LOCAL_ROOT" NAO_MOSTRA="Traceback" \
    caso 130 "E2E-11 Ctrl-C (timeout -s INT) no meio do run sai com 130 sem arquivo parcial" -- \
    env E2E_DORME=60 E2E_MARCA="$MARCA" \
    timeout --preserve-status -s INT "${E2E_CTRL_C_APOS:-4}" "$DAEDALUSPY" run "$PIPELINE" --date "$DATE"
verifica "E2E-11 o SIGINT chegou com o step 2/2 em execução (não antes do run começar)" -- test -f "$MARCA"
verifica "RUN-11 run_results registra a interrupção" -- bash -c \
    'grep -qE "\"status\": \"interrupted\"" "$0" && grep -qE "\"exit_code\": 130" "$0"' "$RR"
verifica "LOG-01 o logger do run gravou no lake o sucesso e cada falha (PK duplicada = 3, step = 1), com a mensagem do config" -- \
    "$PYTHON" -c 'import json, pathlib, sys
logs = [json.loads(p.read_text(encoding="utf-8")) for p in pathlib.Path(sys.argv[1]).rglob("*.json")]
seen = {(log["status"], log["context"].get("exit_code"), log["context"].get("error_type")) for log in logs}
wanted = {("success", 0, None), ("error", 3, "ContractError"), ("error", 1, "RuntimeError")}
ok = wanted <= seen and all(log["message"].endswith("Processamento de ClienteAtivo no crm.") for log in logs)
sys.exit(0 if ok else f"logs: {sorted(seen, key=str)}")' "$LAKE/logs/$PIPELINE"

# =========================================================================================
secao "E2E-14 grafo: build, seleção e dependente PULADO"
caso 0 "BLD-01 build: check, run e test do dado gravado" -- "$DAEDALUSPY" build --select +ClienteAtivo --date "$DATE"
caso 0 "E2E-14 run --select +ClientesPorUf" -- "$DAEDALUSPY" run --select +ClientesPorUf --date "$DATE"
verifica "SEL-04 ordem topológica: clear antes do model" -- saida_igual \
    "$(printf '%s\n%s' "$PIPELINE run success" "$MODEL_PIPELINE run success")" -- apoio nos-run "$RR"
caso 0 "E2E-14 ls --select ClienteAtivo+ --json" -- "$DAEDALUSPY" ls --select ClienteAtivo+ --json
verifica "SEL-01 ClienteAtivo+ traz o pipeline e a entidade a jusante" -- \
    bash -c 'grep -qF "crm_clientes_por_uf_model" "$0" && grep -qF "ClientesPorUf" "$0"' "$LAST.out"
INTACTO="$(dirname "$MODEL_D")" MOSTRA="PULADO" \
    caso 1 "E2E-14 build com falha no produtor: o dependente fica PULADO" -- \
    env E2E_FALHA_STEP=1 "$DAEDALUSPY" build --select ClienteAtivo+ --date "$DATE"
verifica "BLD-03 run_results traz o dependente skipped" -- saida_casa "^$MODEL_PIPELINE .* skipped$" -- apoio nos-run "$RR"
caso 0 "LS-01 ls" -- "$DAEDALUSPY" ls
caso 0 "LS-02 ls --select tier:clear --json" -- "$DAEDALUSPY" ls --select tier:clear --json
MOSTRA="gerencia-de-relacionamento" caso 0 "SEL-02 ls --select owner:<slug do papel> mostra o dono em slug" -- \
    "$DAEDALUSPY" ls --select owner:gerencia-de-relacionamento
MOSTRA="Tags: clear" caso 2 "SEL-05 seletor que não acha nada sai com 2" -- "$DAEDALUSPY" ls --select tag:inexistente
MOSTRA="tier" caso 2 "SEL-06 método desconhecido sai com 2 e lista os métodos" -- "$DAEDALUSPY" ls --select foo:x --json
caso 0 "LIN-01 lineage com --upstream e --pii" -- "$DAEDALUSPY" lineage ClienteAtivo --upstream --pii
MOSTRA="graph LR" caso 0 "LIN-02 lineage --format mermaid" -- "$DAEDALUSPY" lineage --format mermaid
caso 0 "LIN-02 lineage --format json" -- "$DAEDALUSPY" lineage ClienteAtivo --format json

# =========================================================================================
secao "E2E-12 test do dado gravado (antes da retenção, com o clear no lake)"
INTACTO="$LAKE_LOCAL_ROOT" MOSTRA=$'Cliente\nOK=1 AVISO=0 ERRO=0' \
    caso 0 "TST-01 test Cliente --date D lê o dado gravado e sai com 0" -- "$DAEDALUSPY" test Cliente --date "$DATE"
INTACTO="$LAKE_LOCAL_ROOT" MOSTRA="accepted" NAO_MOSTRA=$'Dani Souza\ndani@example.com' \
    caso 3 "TST-02 regra error falhando sai com 3 (amostra mascarada)" -- "$DAEDALUSPY" test Cliente --date 2026-12-14
MOSTRA="raw/cliente/2026/12/2026.12.13" \
    caso 1 "TST-03 partição ausente sai com 1 e mostra o caminho" -- "$DAEDALUSPY" test Cliente --date 2026-12-13
MOSTRA="Você quis dizer" caso 2 "TST-03 entidade inexistente sai com 2 e sugere" -- "$DAEDALUSPY" test Clientes --date "$DATE"
INTACTO="$LAKE_LOCAL_ROOT" \
    caso 0 "TST-06 test --select com várias entidades" -- "$DAEDALUSPY" test --select Cliente ClienteAtivo --date "$DATE" --json
verifica "TST-04 run_results registra o test" -- bash -c \
    'grep -qE "\"command\": \"test\"" "$0"' "$RR"
INTACTO="$LAKE_LOCAL_ROOT" \
    caso 0 "TST-06 test --select owner:<slug do papel> --exclude type:pipeline --json" -- "$DAEDALUSPY" test \
    --select owner:gerencia-de-relacionamento --exclude type:pipeline ItemNota NotaXml --date "$DATE" --json

# =========================================================================================
secao "E2E-13 show"
MOSTRA="***" caso 0 "E2E-13 show mascara o dado pessoal" -- "$DAEDALUSPY" show ClienteAtivo --date "$DATE"
caso 0 "SHW-02 show raw --json também mascara" -- "$DAEDALUSPY" show Cliente --date "$DATE" --json
caso 2 "E2E-13 show --unmask sai com 2" -- "$DAEDALUSPY" show Cliente --date "$DATE" --unmask
caso 1 "E2E-13 show sem a chave sai com 1" -- env -u DATA_MASK_KEY "$DAEDALUSPY" show Cliente --date "$DATE"
MOSTRA="raw/cliente/2026/12/2026.12.10" caso 1 "SHW-04 show de partição ausente sai com 1 e mostra o caminho" -- \
    "$DAEDALUSPY" show Cliente --date 2026-12-10

secao "E2E-15/16 backfill e freshness"
caso 0 "E2E-15 backfill de 3 datas" -- "$DAEDALUSPY" backfill "$PIPELINE" --from "$FIRST" --to "$DATE"
verifica "E2E-15 uma partição por data" -- bash -c 'for d in 16 17 18; do
    test -f "$0/clear/cliente_ativo/2026/12/2026.12.$d/cliente_ativo.parquet" || { echo "sem $d"; exit 1; }; done' "$LAKE"
RAW_PREV="$(lake_path Cliente "$PREVIOUS")"
mv "$RAW_PREV" "$WORK/raw-anterior.csv"
MOSTRA=$'2026-12-17\n--dates 2026-12-17' \
    caso 1 "E2E-15 backfill sem o raw de um dia segue, sai com 1 e dá o comando de reprocesso" -- \
    "$DAEDALUSPY" backfill "$PIPELINE" --from "$FIRST" --to "$DATE"
MOSTRA=$'2026-12-16 OK, 2026-12-17 FALHOU, 2026-12-18 não executada\n--dates 2026-12-17,2026-12-18\nAs não executadas (2026-12-18) não rodaram nem gravaram nada.' \
    NAO_MOSTRA="As outras datas rodaram" \
    caso 1 "BKF-02 backfill --fail-fast mostra a data que não rodou e a põe no --dates (AUD-21)" -- \
    "$DAEDALUSPY" backfill "$PIPELINE" --from "$FIRST" --to "$DATE" --fail-fast
mv "$WORK/raw-anterior.csv" "$RAW_PREV"
caso 2 "BKF-04 --from depois de --to sai com 2" -- "$DAEDALUSPY" backfill "$PIPELINE" --from "$DATE" --to "$FIRST"
caso 0 "E2E-16 freshness com partição nova" -- "$DAEDALUSPY" freshness --select tier:clear
caso 4 "E2E-16 freshness vencida sai com 4" -- "$DAEDALUSPY" freshness --select ClienteAtivo --now 2027-03-01T00:00:00Z
verifica "UX-27 freshness.json valida no JSON Schema" -- apoio schema "$PROJECT/.daedaluspy/freshness.json" "$SCHEMAS/freshness.schema.json"

# =========================================================================================
secao "E2E-17 arquivo a arquivo"
FILES_CONFIG="$PROJECT/$FILES_PIPELINE/config.py"
CLEAR_XML_DIR="$LAKE/clear/item_nota/2026/12/2026.12.18"
FILES_CONTROL="$LAKE/_control/$FILES_PIPELINE/arquivos.parquet"
# 2.1: fora do raw a saída de cada arquivo de origem se chama <filename da entidade>_<timestamp UTC>.parquet (o
# instante da gravação, em UTC, com microssegundos); o nome de origem fica só no raw. O roteiro troca o timestamp
# por <ts> para comparar, e acha a saída de um arquivo de origem pelo path (que lê o controle do pipeline).
STAMP_RE='[0-9]{8}T[0-9]{12}Z'
arquivos() { apoio arquivos-run "$RR" | sed -E "s/_${STAMP_RE}\\./_<ts>./"; }
saidas() { ls "$CLEAR_XML_DIR" | sed -E "s/_${STAMP_RE}\\./_<ts>./"; }
saida_de() {
    "$DAEDALUSPY" path ItemNota --root "$PROJECT" --date "$DATE" --file "$1" --json |
        "$PYTHON" -c 'import json, sys; print(json.load(sys.stdin)["result"]["path"].rsplit("/", 1)[-1])'
}
arquivos_ordenados() { arquivos | LC_ALL=C sort; }
sucessos() { apoio arquivos-run "$RR" | awk '$NF == "success" {print $1}' | LC_ALL=C sort; }
falhado() { apoio arquivos-run "$RR" | awk '$NF == "failed" {print $1}'; }
nao_reusa() { ! apoio arquivos-run "$RR" | grep -qF -- "$1"; }  # o último run não usou este nome de saída
quantas_saidas() { ls "$CLEAR_XML_DIR" | wc -l | tr -d ' '; }
# so_saidas: todo arquivo do clear de ItemNota se chama <filename>_<timestamp UTC>.parquet
so_saidas() { ! ls "$CLEAR_XML_DIR" | grep -vE "^item_nota_${STAMP_RE}\\.parquet$"; }
verifica "FILE-08 o create-pipeline não declara file_names (saiu na 2.1)" -- bash -c \
    '! grep -qF "file_names" "$0" && grep -qF "Source.each_file(NotaXml, client=lake)" "$0"' "$FILES_CONFIG"
verifica "FILE-08 a entidade gerada fora do raw declara o filename da saída" -- \
    contem 'self.filename = "item_nota"' "$LIB/data/clear/item_nota.py"
XML_DIR="$(dirname "$(lake_path NotaXml "$DATE" nfe_001.xml)")"
mkdir -p "$XML_DIR"
printf '<nota chave="NF001" cpf="%s"><item n="1" valor="10.50"/><item n="2" valor="3.00"/></nota>' "$CANARY_CPF_FMT" >"$XML_DIR/nfe_001.xml"
printf '<nota chave="NF002" cpf="%s"><item n="1" valor="7.25"/></nota>' "$CANARY_CPF" >"$XML_DIR/nfe_002.xml"
printf '<nota chave="NF003" cpf="%s"><item n=' "$OTHER_CPF" >"$XML_DIR/nfe_003.xml"  # XML quebrado
MOSTRA=$'2 ok · 1 falhou\n--file item_nota_' NAO_MOSTRA="nfe_00" \
    caso 1 "E2E-17 3 XML com 1 ruim: 2 ok, 1 falhou, sai com 1, sem o nome de origem" -- \
    "$DAEDALUSPY" run "$FILES_PIPELINE" --date "$DATE"
verifica "FILE-01 controle: 2 novos com sucesso e 1 falhou, com o nome da saída" -- \
    saida_igual $'item_nota_<ts>.parquet novo success\nitem_nota_<ts>.parquet novo success\nitem_nota_<ts>.parquet novo failed' -- arquivos
verifica "FILE-02 uma saída por arquivo, <filename>_<timestamp UTC>.parquet" -- \
    saida_igual $'item_nota_<ts>.parquet\nitem_nota_<ts>.parquet' -- saidas
verifica "FILE-02 o nome no controle é o do arquivo gravado no clear" -- \
    saida_igual "$(ls "$CLEAR_XML_DIR" | LC_ALL=C sort)" -- sucessos
verifica "FILE-01 o controle não guarda o nome de origem (chave HMAC do caminho, etag, saída, instante, status)" -- \
    "$PYTHON" -c 'import sys, pyarrow.parquet as pq
table = pq.ParquetFile(sys.argv[1]).read()
text = str(table.to_pylist())
sys.exit("nome de origem no controle" if "nfe_00" in text else 0 if "output_name" in table.column_names else "sem output_name")' \
    "$FILES_CONTROL"
FAILED_NAME="$(falhado)"
caso 1 "E2E-17 de novo: só o ruim é tentado" -- "$DAEDALUSPY" run "$FILES_PIPELINE" --date "$DATE"
verifica "FILE-04 só nfe_003 como nova tentativa" -- saida_igual "item_nota_<ts>.parquet nova tentativa failed" -- arquivos
verifica "FILE-04 cada tentativa ganha um nome novo (o instante da gravação)" -- nao_reusa "$FAILED_NAME"
FAILED_NAME="$(falhado)"
MOSTRA="--file item_nota_" INTACTO="$LAKE/clear" \
    caso 1 "E2E-17 run --file pelo nome da saída que falhou: tenta de novo o mesmo arquivo" -- \
    "$DAEDALUSPY" run "$FILES_PIPELINE" --date "$DATE" --file "$FAILED_NAME"
verifica "FILE-04 o --file pelo nome da saída falhada força o mesmo arquivo" -- \
    saida_igual "item_nota_<ts>.parquet forçado failed" -- arquivos
printf '<nota chave="NF003" cpf="%s"><item n="1" valor="2.00"/></nota>' "$OTHER_CPF" >"$XML_DIR/nfe_003.xml"
MOSTRA="· 1 alterado" caso 0 "E2E-17 XML corrigido aparece como alterado" -- "$DAEDALUSPY" run "$FILES_PIPELINE" --date "$DATE"
verifica "FILE-05 nfe_003 alterado e com sucesso" -- saida_igual "item_nota_<ts>.parquet alterado success" -- arquivos
verifica "FILE-05 três saídas no clear, todas <filename>_<timestamp UTC>" -- saida_igual 3 -- quantas_saidas
verifica "FILE-05 nenhum arquivo fora do padrão no clear" -- so_saidas
OUT1="$(saida_de nfe_001.xml)"
verifica "FILE-06 o path acha a saída de nfe_001.xml pelo controle" -- test -f "$CLEAR_XML_DIR/$OUT1"
caso 0 "E2E-17 run --file força o reprocesso (nome original)" -- \
    "$DAEDALUSPY" run "$FILES_PIPELINE" --date "$DATE" --file nfe_001.xml
verifica "FILE-06 nfe_001 forçado" -- saida_igual "item_nota_<ts>.parquet forçado success" -- arquivos
OUT1_NEW="$(saida_de nfe_001.xml)"
verifica "FILE-06 saída nova com outro timestamp; a antiga foi apagada; continuam 3" -- bash -c \
    'test "$1" != "$2" && test -f "$0/$2" && test ! -e "$0/$1" && test "$(ls "$0" | wc -l)" -eq 3' \
    "$CLEAR_XML_DIR" "$OUT1" "$OUT1_NEW"
verifica "FILE-06 o run_results diz qual saída antiga foi apagada" -- \
    contem "\"replaced_output\": \"clear/item_nota/2026/12/2026.12.18/$OUT1\"" "$RR"
verifica "FILE-06 o run_results guarda o --file como *** (pode ser o nome de origem)" -- \
    bash -c '! grep -aqF "nfe_001" "$0"' "$RR"
caso 0 "E2E-17 run --file pelo nome da saída" -- "$DAEDALUSPY" run "$FILES_PIPELINE" --date "$DATE" --file "$OUT1_NEW"
verifica "FILE-06 forçado pelo nome da saída também" -- saida_igual "item_nota_<ts>.parquet forçado success" -- arquivos
verifica "FILE-06 a saída anterior some e continuam 3" -- bash -c \
    'test ! -e "$0/$1" && test "$(ls "$0" | wc -l)" -eq 3' "$CLEAR_XML_DIR" "$OUT1_NEW"
verifica "FILE-06 o run_results guarda o --file que é nome da saída" -- contem "$OUT1_NEW" "$RR"
NAO_MOSTRA="nfe_01" INTACTO="$LAKE_LOCAL_ROOT" MOSTRA=$'--file\nnomes de saída: item_nota_' \
    caso 2 "E2E-17 --file inexistente sai com 2, sem repetir o nome digitado" -- \
    "$DAEDALUSPY" run "$FILES_PIPELINE" --date "$DATE" --file nfe_01.xml
verifica "FILE-07 controle em _control/<pipeline>/arquivos.parquet, um registro por arquivo de origem (3)" -- \
    saida_igual 3 -- apoio linhas "$FILES_CONTROL"
caso 0 "LAKE-13 audit lake depois dos reprocessos" -- "$DAEDALUSPY" audit lake --date "$DATE" --json
verifica "LAKE-13 nenhum LAKE-06, LAKE-12 nem LAKE-13 em item_nota" -- \
    apoio achados "$LAST.out" "!LAKE-06:item_nota" "!LAKE-12:item_nota" "!LAKE-13:item_nota"
# LAKE-13: saída de antes da 2.1 (o nome de origem, ou pii-<token>) ou gravada sem a lib, no clear de uma entidade
# por arquivo; LAKE-12: a forma de CPF no nome. Os dois são erro, com o nome trocado por *** no achado.
cp "$CLEAR_XML_DIR/$(ls "$CLEAR_XML_DIR" | head -n 1)" "$CLEAR_XML_DIR/nfe_001.parquet"
cp "$CLEAR_XML_DIR/nfe_001.parquet" "$CLEAR_XML_DIR/pii-abcdefghijkl.parquet"
cp "$CLEAR_XML_DIR/nfe_001.parquet" "$CLEAR_XML_DIR/nfe_${CANARY_CPF}.parquet"
caso 3 "LAKE-13 audit lake acha a saída fora do padrão (LAKE-13) e o CPF no nome (LAKE-12)" -- \
    "$DAEDALUSPY" audit lake --date "$DATE" --json
verifica "LAKE-13 achado para nfe_001.parquet e pii-..., LAKE-12 para o CPF, os dois com o nome em ***" -- \
    apoio achados "$LAST.out" "LAKE-13:clear/item_nota/2026/12/2026.12.18/***.parquet" \
    "LAKE-12:clear/item_nota/2026/12/2026.12.18/***.parquet" "!LAKE-13:nfe_001" "!LAKE-13:pii-"
verifica "LAKE-13 dois LAKE-13 e um LAKE-12 em item_nota" -- "$PYTHON" -c 'import json, sys
found = json.load(open(sys.argv[1], encoding="utf-8"))["result"]["findings"]
codes = sorted(f["code"] for f in found if f["code"] in ("LAKE-12", "LAKE-13") and "item_nota" in f["path"])
sys.exit(0 if codes == ["LAKE-12", "LAKE-13", "LAKE-13"] else f"achados: {codes}")' "$LAST.out"
verifica "LAKE-13 o audit lake não mostra o nome de origem nem o CPF" -- bash -c \
    '! grep -aqF -e "nfe_001" -e "pii-abc" "$0" "$1" && ! grep -aqF "$2" "$0" "$1"' "$LAST.out" "$LAST.err" "$CANARY_CPF"
rm -f "$CLEAR_XML_DIR/nfe_001.parquet" "$CLEAR_XML_DIR/pii-abcdefghijkl.parquet" "$CLEAR_XML_DIR/nfe_${CANARY_CPF}.parquet"
# AUD-30/AUD-36: nome de pessoa e CPF no nome do arquivo de origem, em várias formas (CPF sem e com pontuação, com "_",
# com espaço, com %20, entre colchetes e o nome inteiro). Fora do raw só sai o nome da saída: clear, controle,
# run_results e mensagens; run --file, show e path aceitam o nome de origem. A varredura do E2E-26 confere nome e
# conteúdo de tudo o que ficou fora do raw (audit, retenção, privacy subject e export inclusos).
printf '<nota chave="NF004" cpf="%s"><item n="1" valor="4.00"/></nota>' "$CANARY_CPF" >"$XML_DIR/nfe_${CANARY_CPF}.xml"
printf '<nota chave="NF005" cpf="%s"><item n=' "$CANARY_CPF_FMT" >"$XML_DIR/contrato_${CANARY_CPF_FMT}.xml"  # quebrado
MOSTRA=$'1 ok · 1 falhou\n--file item_nota_' \
    caso 1 "AUD-36 CPF canário no nome do arquivo de origem: 1 ok, 1 falhou, só com o nome da saída" -- \
    "$DAEDALUSPY" run "$FILES_PIPELINE" --date "$DATE"
verifica "AUD-36 stdout e stderr do run sem canário" -- sem_canario "$LAST.out" "$LAST.err"
verifica "AUD-36 controle e run_results só com o nome da saída" -- \
    saida_igual $'item_nota_<ts>.parquet novo failed\nitem_nota_<ts>.parquet novo success' -- arquivos_ordenados
verifica "AUD-36 run_results sem canário (o Parquet do controle a varredura do E2E-26 decodifica)" -- sem_canario "$RR"
verifica "AUD-36 4 saídas no clear, sem canário no nome" -- bash -c \
    'test "$(ls "$0" | wc -l)" -eq 4 && ! ls "$0" | grep -qF -e "$1" -e "$2"' "$CLEAR_XML_DIR" "$CANARY_CPF" "$CANARY_CPF_FMT"
verifica "AUD-36 nenhum arquivo fora do padrão no clear" -- so_saidas
caso 0 "AUD-36 run --file com o nome original do arquivo de origem" -- \
    "$DAEDALUSPY" run "$FILES_PIPELINE" --date "$DATE" --file "nfe_${CANARY_CPF}.xml"
verifica "AUD-36 forçado pelo nome original, registrado com o nome da saída" -- \
    saida_igual "item_nota_<ts>.parquet forçado success" -- arquivos
verifica "AUD-36 run --file sem canário na saída nem nos args do run_results" -- sem_canario "$LAST.out" "$LAST.err" "$RR"
printf '<nota chave="NF005" cpf="%s"><item n="1" valor="5.00"/></nota>' "$CANARY_CPF_FMT" \
    >"$XML_DIR/contrato_${CANARY_CPF_FMT}.xml"
MOSTRA="· 1 alterado" caso 0 "AUD-36 contrato corrigido: o controle reconhece o arquivo pela chave e o etag" -- \
    "$DAEDALUSPY" run "$FILES_PIPELINE" --date "$DATE"
verifica "AUD-36 contrato alterado e com sucesso" -- saida_igual "item_nota_<ts>.parquet alterado success" -- arquivos
FILES_NAMES=("Curriculo ${CANARY_NAME}.xml" "nota_${CANARY_CPF_SUB}.xml" "doc ${CANARY_CPF_ESP}.xml"
    "contrato%20${CANARY_CPF_FMT}.xml" "extrato [${CANARY_NAME}] ${CANARY_CPF}.xml")
for i in "${!FILES_NAMES[@]}"; do
    printf '<nota chave="NF0%s" cpf="%s"><item n="1" valor="1.00"/></nota>' "$((i + 60))" "$OTHER_CPF" \
        >"$XML_DIR/${FILES_NAMES[$i]}"
done
MOSTRA="5 novos" caso 0 "AUD-36 nome de pessoa e CPF com _, espaço, %20 e [ ] no nome do XML: 5 ok" -- \
    "$DAEDALUSPY" run "$FILES_PIPELINE" --date "$DATE"
verifica "AUD-36 stdout, stderr e run_results sem canário" -- sem_canario "$LAST.out" "$LAST.err" "$RR"
verifica "AUD-36 controle e run_results com o nome da saída de cada XML" -- saida_igual \
    "$(for _ in 1 2 3 4 5; do echo "item_nota_<ts>.parquet novo success"; done)" -- arquivos
verifica "AUD-36 uma saída por XML de origem (10)" -- saida_igual 10 -- quantas_saidas
verifica "AUD-36 nenhum arquivo fora do padrão no clear depois dos nomes com canário" -- so_saidas
caso 0 "AUD-36 run --file pelo nome original com nome de pessoa" -- \
    "$DAEDALUSPY" run "$FILES_PIPELINE" --date "$DATE" --file "${FILES_NAMES[0]}"
verifica "AUD-36 forçado, registrado com o nome da saída" -- saida_igual "item_nota_<ts>.parquet forçado success" -- arquivos
verifica "AUD-36 run --file sem canário na saída nem nos args do run_results" -- sem_canario "$LAST.out" "$LAST.err" "$RR"
verifica "AUD-36 o nome de origem fica no raw" -- test -f "$XML_DIR/${FILES_NAMES[0]}"
MOSTRA=$'raw/nota_xml/2026/12/2026.12.18/***.xml\nsaída em ItemNota ('"$FILES_PIPELINE"$'): clear/item_nota/2026/12/2026.12.18/item_nota_' \
    caso 0 "AUD-36 path do raw com o nome de pessoa: *** e a saída no clear" -- \
    "$DAEDALUSPY" path NotaXml --date "$DATE" --file "${FILES_NAMES[4]}"
verifica "AUD-36 path do raw sem canário" -- sem_canario "$LAST.out" "$LAST.err"
MOSTRA="clear/item_nota/2026/12/2026.12.18/item_nota_" \
    caso 0 "AUD-36 path ItemNota --file pelo nome de origem: o caminho da saída" -- \
    "$DAEDALUSPY" path ItemNota --date "$DATE" --file "${FILES_NAMES[1]}"
verifica "AUD-36 path ItemNota sem canário" -- sem_canario "$LAST.out" "$LAST.err"
caso 0 "AUD-36 show ItemNota --file pelo nome de origem com nome de pessoa" -- \
    "$DAEDALUSPY" show ItemNota --date "$DATE" --file "${FILES_NAMES[0]}"
verifica "AUD-36 show sem canário (CPF mascarado, _arquivo é o nome da saída)" -- sem_canario "$LAST.out" "$LAST.err"
# AUD-37: o int() do step leva o valor do XML (um nome de pessoa) na mensagem; o que sai e o que é gravado
# (stdout, run_results, controle) só tem o tipo, o nome da saída e steps.py:<linha>
printf '<nota chave="NF070" cpf="%s"><item n="%s" valor="1.00"/></nota>' "$OTHER_CPF" "$CANARY_NAME" >"$XML_DIR/nfe_070.xml"
MOSTRA=$'ValueError no arquivo item_nota_\n(steps.py:\n--verbose' NAO_MOSTRA="nfe_070" \
    caso 1 "AUD-37 exceção de step com nome de pessoa: só tipo, nome da saída e linha" -- \
    "$DAEDALUSPY" run "$FILES_PIPELINE" --date "$DATE"
verifica "AUD-37 a mensagem traz o nome da saída inteiro" -- \
    saida_casa "ValueError no arquivo item_nota_${STAMP_RE}\\.parquet \\(steps\\.py:[0-9]+\\)" -- cat "$LAST.out" "$LAST.err"
verifica "AUD-37 stdout, stderr e run_results sem o nome" -- sem_canario "$LAST.out" "$LAST.err" "$RR"
printf '<nota chave="NF070" cpf="%s"><item n="1" valor="1.00"/></nota>' "$OTHER_CPF" >"$XML_DIR/nfe_070.xml"
MOSTRA="· 1 alterado" caso 0 "AUD-37 XML corrigido passa" -- "$DAEDALUSPY" run "$FILES_PIPELINE" --date "$DATE"
# AUD-44: o step deixa a conversão para o contrato (o alvo declara item:int, o jeito idiomático) e o XML traz
# um nome de pessoa no número do item. O erro de tipo diz a coluna, o tipo esperado, o encontrado, quantas
# linhas e quais, nunca o valor: stdout, os run_results, o controle no lake e o gov_quality do export
cp "$PROJECT/$FILES_PIPELINE/steps.py" "$WORK/steps-arquivos.py"
replace_in "$PROJECT/$FILES_PIPELINE/steps.py" '"item": int(item.get("n"))' '"item": item.get("n")'
printf '<nota chave="NF071" cpf="%s"><item n="%s" valor="1.00"/></nota>' "$OTHER_CPF" "$CANARY_NAME" >"$XML_DIR/nfe_071.xml"
MOSTRA=$'ItemNota.item: 1 de 1 linha não converte para int (tipo encontrado: str; linha 1\no valor não é mostrado' \
    caso 3 "AUD-44 nome de pessoa numa coluna int do contrato: coluna, tipos e linha, sem o valor (exit 3)" -- \
    "$DAEDALUSPY" run "$FILES_PIPELINE" --date "$DATE"
verifica "AUD-44 stdout, stderr e run_results sem o nome" -- sem_canario "$LAST.out" "$LAST.err" "$RR"
caso 0 "AUD-44 governance export com o erro de tipo no gov_quality" -- \
    "$DAEDALUSPY" governance export --date "$DATE" --to "$WORK/gov_aud44"
verifica "AUD-44 gov_quality traz a regra de tipo de ItemNota.item" -- "$PYTHON" -c 'import sys, pyarrow.parquet as pq
rows = pq.ParquetFile(sys.argv[1]).read().to_pylist()
sys.exit(0 if any(r["rule"] == "tipo" and "não converte para int" in (r["message"] or "") for r in rows) else "sem a regra")' \
    "$WORK/gov_aud44/gov_quality/snapshot_date=$DATE/gov_quality.parquet"
# o controle e os run_results do estado com o arquivo falhado (o próximo run os regrava): a varredura do E2E-26
# decodifica esta cópia (Parquet inclusive) junto com o resto
mkdir -p "$WORK/aud44"
cp -r "$LAKE/_control" "$DAEDALUSPY_RUN_RESULTS_DIR" "$PROJECT/.daedaluspy" "$WORK/aud44/"
cp "$WORK/steps-arquivos.py" "$PROJECT/$FILES_PIPELINE/steps.py"
printf '<nota chave="NF071" cpf="%s"><item n="1" valor="1.00"/></nota>' "$OTHER_CPF" >"$XML_DIR/nfe_071.xml"
MOSTRA="· 1 alterado" caso 0 "AUD-44 XML corrigido passa" -- "$DAEDALUSPY" run "$FILES_PIPELINE" --date "$DATE"
# AUD-44 na leitura do raw (R04/R05 do auditor): CSV de origem com a linha deslocada, o nome no id_cliente (int).
# O show e o test falham dizendo a coluna e a linha; o nome não vai para a tela nem para o run_results
SHIFTED="$(lake_path Cliente 2026-12-14)"
cp "$SHIFTED" "$WORK/raw-1214.csv"
seed_raw 2026-12-14 "${CANARY_NAME},${OTHER_CPF},fulano@example.com,Fulano,SP,2026-12-01"
MOSTRA="Cliente.id_cliente: 1 de 4 linhas não converte para int (tipo encontrado: str; linha 4" \
    caso 1 "AUD-44 show do raw com nome numa coluna int: coluna e linha, sem o valor" -- \
    "$DAEDALUSPY" show Cliente --date 2026-12-14
verifica "AUD-44 show sem o nome" -- sem_canario "$LAST.out" "$LAST.err"
MOSTRA="não converte para int" caso 1 "AUD-44 test do raw com nome numa coluna int" -- \
    "$DAEDALUSPY" test Cliente --date 2026-12-14
verifica "AUD-44 test sem o nome na saída nem no run_results" -- sem_canario "$LAST.out" "$LAST.err" "$RR"
# O nome cabe no tipo (uf é texto), mas não no accepted: a amostra mostra o id (int) e uf=***.
seed_raw 2026-12-14 "4,$(cpf_from 700800900),dani@example.com,Dani Souza,${CANARY_NAME},2026-12-01"
MOSTRA=$'uf: accepted\nid_cliente=4 uf=***' caso 3 "AUD-44 test do raw com nome numa coluna de texto: amostra sem o valor" -- \
    "$DAEDALUSPY" test Cliente --date 2026-12-14
verifica "AUD-44 amostra sem o nome na saída nem no run_results" -- sem_canario "$LAST.out" "$LAST.err" "$RR"
cp "$WORK/raw-1214.csv" "$SHIFTED"

# =========================================================================================
secao "E2E-18 docs"
caso 0 "E2E-18 docs generate" -- "$DAEDALUSPY" docs generate
cp -r "$PROJECT/.daedaluspy/docs" "$WORK/docs-primeira"
cp "$PROJECT/.daedaluspy/manifest.json" "$WORK/manifest-primeira.json"
caso 0 "E2E-18 docs generate de novo" -- "$DAEDALUSPY" docs generate
verifica "E2E-18 o site sai idêntico" -- diff -r "$WORK/docs-primeira" "$PROJECT/.daedaluspy/docs"
verifica "E2E-18 manifest igual fora de generated_at e invocation_id" -- \
    apoio manifest-igual "$WORK/manifest-primeira.json" "$PROJECT/.daedaluspy/manifest.json"
verifica "E2E-18 manifest valida no JSON Schema" -- apoio schema "$PROJECT/.daedaluspy/manifest.json" "$SCHEMAS/manifest.schema.json"
verifica "DOCS-03 <script> da descrição sai escapado no HTML" -- bash -c \
    'grep -qF "&lt;script&gt;alert(1)" "$0" && ! grep -qF "<script>alert(1)" "$0"' "$PROJECT/.daedaluspy/docs/index.html"
verifica "MSK-10 o site diz que a máscara não substitui o controle de acesso" -- \
    contem "não substitui o controle de acesso" "$PROJECT/.daedaluspy/docs/index.html"
verifica "MON-01 o painel mostra a última execução de cada pipeline, freshness e audit" -- bash -c \
    'grep -qF "Última execução de cada pipeline" "$0" && grep -qF "<h3>Freshness</h3>" "$0" && grep -qF "<h3>Audit lake</h3>" "$0"' \
    "$PROJECT/.daedaluspy/docs/index.html"
verifica "MON-02 cada run de pipeline fica no histórico" -- bash -c \
    'compgen -G "$0/pipelines/*/history/*.json" >/dev/null' "$DAEDALUSPY_RUN_RESULTS_DIR"
verifica "E2E-18 docs serve escuta só em 127.0.0.1 e Ctrl-C encerra limpo" -- apoio docs-serve "$DAEDALUSPY" "$PROJECT"

verifica "UX-26 check, ls, lineage, path, docs generate, privacy ropa e upgrade sem credencial nem rede" -- \
    env -u AZURE_STORAGE_CONNECTION_STRING -u DATA_MASK_KEY -u LAKE_LOCAL_ROOT "$PYTHON" -I "$APOIO" so-codigo "$PROJECT" \
    check ls "lineage ClienteAtivo" "path ClienteAtivo --date $DATE" "docs generate" "privacy ropa" "upgrade --dry-run"

# =========================================================================================
secao "E2E-20/21 privacidade"
caso 0 "E2E-20 privacy ropa" -- "$DAEDALUSPY" privacy ropa
verifica "E2E-20 ROPA em HTML, Parquet e JSON, com o aviso de rascunho" -- bash -c \
    'test -f "$0/ropa.json" && test -f "$0/ropa.parquet" && grep -qF "Rascunho técnico" "$0/ropa.html"' \
    "$PROJECT/.daedaluspy/ropa"
verifica "ROPA-01 uma linha por coluna pessoal × finalidade × lei (12)" -- saida_igual 12 -- \
    apoio linhas "$PROJECT/.daedaluspy/ropa/ropa.parquet"
verifica "ROPA-02 campos do registro preenchidos em toda linha" -- "$PYTHON" -c 'import json, sys
rows = json.load(open(sys.argv[1], encoding="utf-8"))["rows"]
need = ("organizacao", "encarregado", "encarregado_contato", "finalidade", "lei", "artigo", "base_legal", "categorias_titulares",
        "categoria_dado", "compartilhamento", "medidas_seguranca", "retencao")
bad = sorted({k for r in rows for k in need if r.get(k) in (None, "")})
sys.exit(f"campos vazios: {bad}" if bad or not rows else 0)' "$PROJECT/.daedaluspy/ropa/ropa.json"
ENTRADA="$CANARY_CPF_FMT" caso 0 "E2E-21 privacy subject acha o titular (CPF pelo stdin)" -- "$DAEDALUSPY" privacy subject --json
verifica "E2E-21 achou em Cliente (raw), ClienteAtivo e ItemNota (clear)" -- saida_igual "Cliente ClienteAtivo ItemNota" -- \
    "$PYTHON" -c 'import json, sys; print(*sorted(json.load(open(sys.argv[1]))["result"]["found"]))' "$LAST.out"
# AUD-22: o identificador é validado pelo tipo do subject_key (aqui só CPF). E-mail, texto qualquer ou CPF
# com dígito errado saem com 2 sem pesquisar e sem ecoar o valor: um "não encontrado" seria falso.
ENTRADA="$CANARY_EMAIL" MOSTRA=$'nenhuma entidade do escopo tem subject_key de e-mail\nCliente.cpf (CPF)\nNada foi pesquisado' \
    NAO_MOSTRA=$'Titular não encontrado\n'"$CANARY_EMAIL" \
    caso 2 "AUD-22 e-mail sem subject_key de e-mail: sai com 2 e não pesquisa" -- "$DAEDALUSPY" privacy subject
ENTRADA="abc" MOSTRA="SUBJECT_IDENTIFIER_INVALID" NAO_MOSTRA=$'"abc"\nnot_found' \
    caso 2 "AUD-22 texto que não é CPF: sai com 2, código no JSON" -- "$DAEDALUSPY" privacy subject --json
ENTRADA="${CANARY_CPF:0:9}$(((${CANARY_CPF:9:1} + 1) % 10))${CANARY_CPF:10:1}" \
    MOSTRA=$'dígito verificador não confere\nNada foi pesquisado' NAO_MOSTRA="Titular não encontrado" \
    caso 2 "AUD-22 CPF com dígito errado: sai com 2 e não pesquisa" -- "$DAEDALUSPY" privacy subject
ENTRADA="$(cpf_from 987654321)" MOSTRA=$'Titular não encontrado\nProcurado (CPF) em:\nCliente (cpf)' \
    caso 0 "E2E-21 CPF que não está no lake: 0, não encontrado e onde procurou" -- "$DAEDALUSPY" privacy subject
cp "$RAW_PREV" "$WORK/raw-anterior.csv"
if [ "$(id -u)" != "0" ]; then
    chmod 000 "$RAW_PREV"
    UNREADABLE="permissão negada"
else  # root lê qualquer arquivo: a partição ilegível vira bytes que não são texto
    printf '\377\376\000\201ilegivel\n' >"$RAW_PREV"
    UNREADABLE="bytes inválidos; root ignora chmod"
fi
ENTRADA="$CANARY_CPF" MOSTRA="busca incompleta" \
    caso 1 "E2E-21 partição ilegível ($UNREADABLE): sai com 1 e busca incompleta" -- "$DAEDALUSPY" privacy subject
chmod 644 "$RAW_PREV"
cp "$WORK/raw-anterior.csv" "$RAW_PREV"
caso 2 "SUB-01 CPF em argumento sai com 2" -- "$DAEDALUSPY" privacy subject "$CANARY_CPF"
ENTRADA="" caso 2 "SUB-01 stdin vazio sai com 2" -- "$DAEDALUSPY" privacy subject
ENTRADA="$CANARY_CPF" caso 1 "SUB-02 sem a chave sai com 1" -- env -u DATA_MASK_KEY "$DAEDALUSPY" privacy subject

# =========================================================================================
secao "E2E-19 audit lake com achados plantados"
caso 0 "E2E-19 audit lake só com avisos sai com 0" -- "$DAEDALUSPY" audit lake --date "$DATE"
ORPHAN="$LAKE/raw/sem_dono/2026/12/2026.12.18/planilha.csv"
DRIFT="$(lake_path Cliente 2026-12-15)"
EXPIRED="$(lake_path Cliente 2019-01-10)"
OUTSIDE="$(lake_path ClienteAtivo 2026-12-15)"
mkdir -p "$(dirname "$ORPHAN")" "$(dirname "$DRIFT")" "$(dirname "$EXPIRED")"
printf 'a,b\n1,2\n' >"$ORPHAN"
printf 'id_cliente,cpf,email,nome,uf,data_cadastro,telefone\n5,%s,eva@example.com,Eva Reis,SP,2026-12-01,11999990000\n' \
    "$(cpf_from 111222333)" >"$DRIFT"
printf 'id_cliente,cpf,email,nome,uf,data_cadastro\n6,%s,ivo@example.com,Ivo Melo,SP,2010-05-01\n' \
    "$(cpf_from 444555666)" >"$EXPIRED"
apoio parquet-sem-lib "$OUTSIDE"
INTACTO="$LAKE_LOCAL_ROOT" caso 3 "E2E-19 audit lake: órfão, coluna não declarada, vencida e Parquet sem a lib" -- \
    "$DAEDALUSPY" audit lake --date "$DATE" --json
verifica "E2E-19 os 4 achados (LAKE-02, 03, 04 e 05)" -- apoio achados "$LAST.out" "LAKE-02:sem_dono" \
    "LAKE-03:telefone" "LAKE-04:2019.01.10" "LAKE-05:2026.12.15/cliente_ativo.parquet"
# AUD-20: coluna fora do contrato nunca sai aberta. O canário vai numa coluna que o contrato não declara,
# no raw (CSV da origem com coluna nova) e no clear (Parquet gravado fora da lib); show, show --json e
# run --until mostram *** e dizem como declarar. A varredura do E2E-26 também lê estas saídas ($OUT).
printf 'id_cliente,cpf,email,nome,uf,data_cadastro,telefone,observacao\n5,%s,eva@example.com,Eva Reis,SP,2026-12-01,11999990000,%s\n' \
    "$(cpf_from 111222333)" "$CANARY_CPF_FMT" >"$DRIFT"
"$PYTHON" -I - "$OUTSIDE" "$CANARY_NAME" "$CANARY_EMAIL" <<'PY'
import sys

import pyarrow as pa
import pyarrow.parquet as pq

path, name, email = sys.argv[1:]
table = pq.ParquetFile(path).read()
pq.write_table(table.append_column("documento", pa.array([f"{name} <{email}>"] * table.num_rows, pa.string())), path)
PY
MOSTRA=$'fora do contrato, ocultas: telefone, observacao\nCliente.Columns' \
    caso 0 "AUD-20 show do raw com coluna fora do contrato: *** e aviso de como declarar" -- \
    "$DAEDALUSPY" show Cliente --date 2026-12-15
verifica "AUD-20 show do raw sem canário" -- sem_canario "$LAST.out" "$LAST.err"
caso 0 "AUD-20 show --json do raw" -- "$DAEDALUSPY" show Cliente --date 2026-12-15 --json
verifica "AUD-20 no JSON, telefone e observacao só com *** e listadas como fora do contrato" -- "$PYTHON" -c 'import json, sys
data = json.load(open(sys.argv[1], encoding="utf-8"))["result"]
values = {row[c] for row in data["rows"] for c in ("telefone", "observacao")}
sys.exit(0 if values == {"***"} and data["undeclared_columns"] == ["telefone", "observacao"] else f"{values} {data}")' \
    "$LAST.out"
verifica "AUD-20 show --json sem canário" -- sem_canario "$LAST.out" "$LAST.err"
MOSTRA="documento" caso 0 "AUD-20 show do clear gravado fora da lib com coluna a mais" -- \
    "$DAEDALUSPY" show ClienteAtivo --date 2026-12-15
verifica "AUD-20 show do clear sem canário" -- sem_canario "$LAST.out" "$LAST.err"
MOSTRA="observacao" caso 0 "AUD-20 run --until mostra a coluna da fonte fora do contrato como ***" -- \
    "$DAEDALUSPY" run "$PIPELINE" --date 2026-12-15 --until CriaClienteAtivo
verifica "AUD-20 run --until sem canário" -- sem_canario "$LAST.out" "$LAST.err"
# AUD-23: a partição de fora da lib vira um Parquet com marcador, chave e h1 copiados de uma partição boa
# e o CPF aberto. Pelo min/max do rodapé o audit acusa LAKE-10 (sai com 3) sem mostrar o valor.
"$PYTHON" -I - "$CLEAR_D" "$OUTSIDE" "$CANARY_CPF" <<'PY'
import sys

import pyarrow as pa
import pyarrow.parquet as pq

good, forged, cpf = sys.argv[1:]
table = pq.ParquetFile(good).read()
opened = table.set_column(table.schema.get_field_index("cpf"), "cpf", pa.array([cpf] * table.num_rows, pa.string()))
pq.write_table(opened.replace_schema_metadata(table.schema.metadata), forged)  # daedalus.masked, mask_key e h1 de antes
PY
INTACTO="$LAKE_LOCAL_ROOT" caso 3 "AUD-23 audit lake: marcador forjado com CPF aberto sai com 3" -- \
    "$DAEDALUSPY" audit lake --date "$DATE" --json
verifica "AUD-23 LAKE-10 na partição forjada (com marcador: não é LAKE-05) e nenhum na boa" -- apoio achados "$LAST.out" \
    "LAKE-10:2026.12.15/cliente_ativo.parquet" "!LAKE-05:2026.12.15/cliente_ativo.parquet" "!LAKE-10:${DATE//-/.}/"
verifica "AUD-23 audit lake sem canário (saída e audit_lake.json)" -- \
    sem_canario "$LAST.out" "$LAST.err" "$PROJECT/.daedaluspy/audit_lake.json"
MOSTRA=$'LAKE-10\nforma e verificador conferidos com a chave' \
    caso 3 "AUD-23 audit lake em texto diz que conferiu o verificador do token" -- "$DAEDALUSPY" audit lake --date "$DATE"
verifica "AUD-23 texto sem canário" -- sem_canario "$LAST.out" "$LAST.err"
rm -rf "$LAKE/raw/sem_dono" "$(dirname "$DRIFT")" "$LAKE/raw/cliente/2019" "$(dirname "$OUTSIDE")"

secao "E2E-23 governance export"
caso 0 "E2E-23 governance export" -- "$DAEDALUSPY" governance export --to "$WORK/gov" --date 2026-12-20
caso 0 "E2E-23 governance export de novo no mesmo dia" -- "$DAEDALUSPY" governance export --to "$WORK/gov" --date 2026-12-20
verifica "E2E-23 tabelas gov_*, contagens do manifest e um snapshot só" -- \
    apoio gov-contagens "$WORK/gov" 2026-12-20 "$PROJECT/.daedaluspy/manifest.json"
caso 0 "GEX-03 governance export --select domain:crm" -- "$DAEDALUSPY" governance export --to "$WORK/gov_crm" \
    --date 2026-12-20 --select domain:crm --exclude tier:raw

# =========================================================================================
secao "E2E-26 varredura de canários (1/2): antes da retenção, com clear e model no lake"
TOKEN_SPEC="$("$PYTHON" - "$CANARY_KEY" "$CANARY_CPF" "$CANARY_EMAIL" "$CANARY_NAME" <<'PY'
import hashlib, hmac, json, sys

key, cpf, email, name = sys.argv[1:]
try:  # o token como a lib calcula; sem a lib, o HMAC-SHA256 da forma normalizada
    from daedaluspy.lib_template.governance.masks import Category, hmac_token
    tokens = {"token do CPF": hmac_token(cpf, key.encode(), Category.IDENTIFIER),
              "token do e-mail": hmac_token(email, key.encode(), Category.CONTACT),
              "token do nome": hmac_token(name, key.encode(), Category.IDENTIFICATION)}
except Exception:
    tokens = {"token do CPF": hmac.new(key.encode(), cpf.encode(), hashlib.sha256).hexdigest(),
              "token do e-mail": hmac.new(key.encode(), email.lower().encode(), hashlib.sha256).hexdigest(),
              "token do nome": hmac.new(key.encode(), name.encode(), hashlib.sha256).hexdigest()}
print(json.dumps(tokens))
PY
)"
# varredura <pastas...>: canário aberto em lugar nenhum; token só no dado das pastas de PERMITIDO
varredura() {
    # shellcheck disable=SC2086
    "$PYTHON" - "$TOKEN_SPEC" ${PERMITIDO:-$LAKE/clear $LAKE/model $WORK/lake-venv/datalake/clear} <<PY | apoio varrer "$@"
import json, sys
print(json.dumps({
    "aberto": {"CPF": "$CANARY_CPF", "CPF formatado": "$CANARY_CPF_FMT", "CPF com _": "$CANARY_CPF_SUB",
               "CPF com espaços": "$CANARY_CPF_ESP", "e-mail": "$CANARY_EMAIL",
               "nome": "$CANARY_NAME", "chave da máscara": "$CANARY_KEY", "segredo de conexão": "$CANARY_SECRET",
               "SEGREDO_AUDITOR": "$CANARY_AUDITOR"},
    "token": json.loads(sys.argv[1]),
    "token_permitido_em": sys.argv[2:],
}))
PY
}
# varre <rótulo> <pastas...>: um caso com a varredura; no sucesso, mostra quantos arquivos e quantos
# Parquet ela decodificou (a prova de que olhou dentro do Parquet, e não só nos bytes)
varre() {
    local label="$1" out code=0
    shift
    N=$((N + 1))
    inicia
    out="$(varredura "$@" 2>&1)" || code=$?
    if [ "$code" -eq 0 ]; then
        registra "ok" "ok" "$label" ""
        printf '        %s\n' "$(printf '%s\n' "$out" | tail -n 1)"
    else
        registra "ok" "falha" "$label" "$(printf '%s\n' "$out" | tail -n 3 | tr '\n' ' ')"
    fi
}
fora_do_raw() {  # tudo o que o roteiro gerou, menos o raw do lake (o único lugar com dado aberto)
    local dir
    printf '%s\n' "$OUT" "$PROJECT/.daedaluspy" "$DAEDALUSPY_RUN_RESULTS_DIR" "$WORK/gov" "$WORK/gov_crm" \
        "$WORK/gov_aud44" "$WORK/aud44"
    for dir in "$LAKE"/*; do
        if [ "$(basename "$dir")" != "raw" ]; then printf '%s\n' "$dir"; fi
    done
}
mapfile -t SCAN < <(fora_do_raw)
verifica "E2E-26 clear e model existem para a varredura" -- bash -c \
    'test -n "$(find "$0" -name "*.parquet")" && test -n "$(find "$1" -name "*.parquet")"' "$LAKE/clear" "$LAKE/model"
varre "E2E-26 nenhum canário fora do raw (Parquet decodificado)" "${SCAN[@]}"

# =========================================================================================
secao "E2E-22 retenção"
INTACTO="$LAKE_LOCAL_ROOT" MOSTRA="RETIDO" caso 0 "E2E-22 retention mostra o plano (e o legal_hold) sem tocar no lake" -- \
    "$DAEDALUSPY" retention --select tier:clear --date 2032-06-01
INTACTO="$LAKE/clear/item_nota" caso 0 "E2E-22 retention --apply (ItemNota em legal_hold fica intacta)" -- \
    "$DAEDALUSPY" retention --select tier:clear --date 2032-06-01 --apply --json
caso 0 "RET-06 audit lake depois do --apply (só avisos)" -- "$DAEDALUSPY" audit lake --date 2032-06-01 --json
verifica "RET-06 nenhuma partição vencida do clear (LAKE-04) depois do --apply" -- \
    apoio achados "$LAST.out" "!LAKE-04:clear/cliente_ativo" "!LAKE-04:clear/item_nota"
INTACTO="$LAKE/clear $LAKE/model" caso 0 "E2E-22 segundo --apply não muda nada" -- \
    "$DAEDALUSPY" retention --select tier:clear --date 2032-06-01 --apply

# AUD-29: anonimização da retenção com colunas fora do contrato. Numa cópia do projeto e num lake só dela,
# para não mexer na retenção do E2E-22: o Cliente do raw passa a ANONYMIZE com guarda de 1 ano, e o raw
# ganha telefone e observação (fora do contrato) com canário e, noutra partição, o cpf repetido no cabeçalho.
secao "AUD-29 retenção com ANONYMIZE (projeto e lake à parte)"
ANON="$WORK/anonimiza"
ANON_LAKE="$WORK/lake-anonimiza"
cp -r "$PROJECT" "$ANON"
rm -rf "$ANON/.daedaluspy"
replace_in "$ANON/corp_data/data/raw/cliente.py" "Domains, Freshness," "Domains, Erasure, Freshness,"
replace_in "$ANON/corp_data/data/raw/cliente.py" "Retention(years=5, after=self.Columns.DATA_CADASTRO)" \
    "Retention(years=1, after=self.Columns.DATA_CADASTRO, then=Erasure.ANONYMIZE)"
replace_in "$ANON/corp_data/data/raw/nota_xml.py" "Domains, Freshness," "Domains, Erasure, Freshness,"
trocar "$ANON/corp_data/data/raw/nota_xml.py" '^([ \t]*)self\.domain = (.*)$' '\1self.domain = \2
\1self.retention = Retention(years=1, then=Erasure.ANONYMIZE)'  # o XML sem dado pessoal não tinha guarda
CANARY_PHONE="$(printf '+55 11 9%04d-%04d' "$((RANDOM % 10000))" "$((RANDOM % 10000))")"
anon_path() { local full; full="$(lake_path "$@")" && printf '%s/%s' "$ANON_LAKE" "${full#"$LAKE_LOCAL_ROOT"/}"; }
ANON_ONE="$(anon_path Cliente "$FIRST")"
ANON_REPEATED="$(anon_path Cliente "$PREVIOUS")"
ANON_XML="$(dirname "$(anon_path NotaXml "$DATE" nfe_001.xml)")/nfe_001.xml"  # o path do raw mostra ***.xml
KEPT_ROW="2,${OTHER_CPF},bruno@example.com,Bruno Lima,BA,2026-11-30,0011223344,cliente desde novembro"
mkdir -p "$(dirname "$ANON_ONE")" "$(dirname "$ANON_REPEATED")" "$(dirname "$ANON_XML")"
{
    echo "id_cliente,cpf,email,nome,uf,data_cadastro,telefone,observacao"
    echo "1,${CANARY_CPF},${CANARY_EMAIL},${CANARY_NAME},SP,2020-01-10,${CANARY_PHONE},cliente ${CANARY_CPF_FMT} pediu troca"
    echo "$KEPT_ROW"
} >"$ANON_ONE"
{
    echo "id_cliente,cpf,email,nome,uf,data_cadastro,cpf"
    echo "1,${CANARY_CPF},${CANARY_EMAIL},${CANARY_NAME},SP,2020-01-10,${CANARY_CPF_FMT}"
} >"$ANON_REPEATED"
printf '<nota chave="NF001"><item n="1" valor="10.00"/></nota>' >"$ANON_XML"
verifica "AUD-29 o raw da cópia tem os canários antes da retenção" -- bash -c \
    'grep -aqF "$0" "$2" && grep -aqF "$1" "$2" && grep -aqF "$1" "$3"' "$CANARY_PHONE" "$CANARY_CPF_FMT" "$ANON_ONE" "$ANON_REPEATED"
ONDE="$ANON" INTACTO="$ANON_LAKE" MOSTRA=$'anonimizar\nfora do contrato, tratadas como ***: telefone, observacao\ncpf.1' \
    caso 0 "AUD-29 retention (plano) lista as colunas fora do contrato e não toca no lake" -- \
    env LAKE_LOCAL_ROOT="$ANON_LAKE" "$DAEDALUSPY" retention --select Cliente --date "$DATE"
ONDE="$ANON" MOSTRA=$'fora do contrato, tratadas como ***: telefone, observacao\ncpf.1\n[feito]' \
    caso 0 "AUD-29 retention --apply com ANONYMIZE apaga também as colunas fora do contrato" -- \
    env LAKE_LOCAL_ROOT="$ANON_LAKE" "$DAEDALUSPY" retention --select Cliente --date "$DATE" --apply
PERMITIDO="$ANON_LAKE/nenhum" varre "AUD-29 raw anonimizado sem canário (CPF, CPF formatado, e-mail, nome)" "$ANON_LAKE/datalake/raw"
verifica "AUD-29 telefone canário some do raw anonimizado" -- bash -c '! grep -raqF "$0" "$1"' "$CANARY_PHONE" "$ANON_LAKE"
verifica "AUD-29 a linha que fica (não vencida) volta igual" -- contem "$KEPT_ROW" "$ANON_ONE"
verifica "AUD-29 o cpf repetido mantém o cabeçalho original (sem cpf.1)" -- saida_igual \
    "id_cliente,cpf,email,nome,uf,data_cadastro,cpf" -- head -n 1 "$ANON_REPEATED"
ONDE="$ANON" INTACTO="$ANON_LAKE/datalake/raw" MOSTRA="já anonimizado" NAO_MOSTRA="nada vencido" \
    caso 0 "AUD-29 segundo --apply: já anonimizado, nada regravado" -- \
    env LAKE_LOCAL_ROOT="$ANON_LAKE" "$DAEDALUSPY" retention --select Cliente --date "$DATE" --apply
ONDE="$ANON" INTACTO="$ANON_XML" MOSTRA=$'impossível\nthen=Erasure.DELETE' \
    caso 1 "AUD-29 ANONYMIZE em XML (não tabular) é impossível: sai com 1 e pede then=Erasure.DELETE" -- \
    env LAKE_LOCAL_ROOT="$ANON_LAKE" "$DAEDALUSPY" retention --select NotaXml --date 2032-06-01 --apply

# =========================================================================================
secao "E2E-24 upgrade"
TEXTO="$LIB/tools/text.py"
PIPE_BASE="$PROJECT/$PIPELINE/base/__init__.py"
verifica "E2E-24 a base do pipeline é a pasta base/ dele, com carimbo, e a lib não tem pipeline/" -- bash -c \
    'head -1 "$0" | grep -qF "# daedaluspy-template: base/__init__.py v" && [ ! -d "$1/pipeline" ]' "$PIPE_BASE" "$LIB"
trocar "$TEXTO" '^(# daedaluspy-template: tools/text\.py) v[0-9.]+ (.*)$' '\1 v2.0.0 \2'
trocar "$PIPE_BASE" '^(# daedaluspy-template: base/__init__\.py) v[0-9.]+ (.*)$' '\1 v2.0.0 \2'
INTACTO="$PROJECT" MOSTRA=$'v2.0.0 → v'"$TEMPLATE"$'\n+++ b/tools/text.py\n+++ b/base/__init__.py' \
    caso 0 "E2E-24 upgrade --dry-run com carimbo rebaixado mostra o diff e não grava" -- "$DAEDALUSPY" upgrade --dry-run
PROTECTED="$LIB/data/raw $LIB/data/clear $LIB/data/model $LIB/service $LIB/governance/domains.py $LIB/governance/purposes.py $LIB/governance/policies.py $PROJECT/$PIPELINE/config.py $PROJECT/$PIPELINE/steps.py $PROJECT/$PIPELINE/flowbuilder.py $PROJECT/$PIPELINE/main.py $PROJECT/$PIPELINE/tests"
INTACTO="$PROTECTED" caso 0 "E2E-24 upgrade atualiza a base e não toca entidades, steps nem governança" -- \
    "$DAEDALUSPY" upgrade
verifica "E2E-24 o carimbo volta para a versão da base instalada (lib e pipeline)" -- bash -c \
    'head -1 "$0" | grep -qF " v$2 " && head -1 "$1" | grep -qF " v$2 "' "$TEXTO" "$PIPE_BASE" "$TEMPLATE"
caso 0 "UPG-05 check passa depois do upgrade" -- "$DAEDALUSPY" check
INTACTO="$PROJECT" MOSTRA="nada a fazer" caso 0 "UPG-04 upgrade de novo: nada a fazer" -- "$DAEDALUSPY" upgrade
printf '\n# editado à mão pelo e2e\n' >>"$LIB/data/base/entity.py"
INTACTO="$PROJECT" MOSTRA="--force" caso 1 "E2E-24 base editada à mão: upgrade sai com 1 e pede --force" -- "$DAEDALUSPY" upgrade
caso 0 "UPG-02 upgrade --force substitui a base editada" -- "$DAEDALUSPY" upgrade --force
caso 0 "UPG-05 check depois do --force" -- "$DAEDALUSPY" check
caso 0 "UPG-05 testes gerados passam depois do upgrade" -- "$PYTHON" -m pytest -q -p no:cacheprovider \
    "${GENERATED_TESTS[@]}" "$FILES_PIPELINE/tests"

# =========================================================================================
secao "E2E-25 wheel da lib num venv sem daedaluspy"
caso 0 "E2E-25 build-wheel corp_data" -- "$DAEDALUSPY" build-wheel corp_data
WHEEL="$(ls "$LIB"/dist/corp_data-*.whl | head -1)"
VENV="$WORK/venv-lib"
"$PYTHON" -m venv --without-pip "$VENV"
"$PYTHON" -m pip --python "$VENV/bin/python" install -q --no-deps --no-index "$WHEEL"
# polars, pandas, pyarrow e as dependências obrigatórias deles vêm do Python do roteiro, sem rede: links numa
# pasta só com esses pacotes, apontada por um .pth. O site-packages de origem não entra, então nem a
# instalação editável nem uma instalação normal do daedaluspy chegam ao venv.
"$PYTHON" - "$VENV" "$WORK/dependencias-venv" <<'PY'
import importlib.metadata as md
import re
import subprocess
import sys
from pathlib import Path

venv, overlay = Path(sys.argv[1]), Path(sys.argv[2])
overlay.mkdir()
# defusedxml: o step de XML do FILE-07; python-dotenv: o extra [dotenv], o notebook lê a chave de um .env
wanted, todo = set(), ["polars", "pandas", "pyarrow", "defusedxml", "python-dotenv"]
while todo:  # fecho das dependências obrigatórias (sem extras)
    name = re.sub(r"[-_.]+", "-", todo.pop()).lower()
    if name in wanted:
        continue
    wanted.add(name)
    for req in md.requires(name) or []:
        if "extra ==" not in req and ("sys_platform" not in req or sys.platform in req):
            todo.append(re.split(r"[ ;<>=!~\[(]", req, maxsplit=1)[0])
for name in sorted(wanted):
    dist = md.distribution(name)
    tops = {Path(str(f)).parts[0] for f in dist.files or [] if not str(f).startswith("..")}
    for top in sorted(tops):
        source = Path(dist.locate_file(top))
        if source.exists() and not top.endswith(".pth") and top != "__pycache__":
            (overlay / top).symlink_to(source)
purelib = subprocess.run([str(venv / "bin/python"), "-c", "import sysconfig; print(sysconfig.get_paths()['purelib'])"],
                         capture_output=True, text=True, check=True).stdout.strip()
(Path(purelib) / "_dependencias_do_e2e.pth").write_text(f"{overlay}\n", encoding="utf-8")
print("info    E2E-25 dependências do venv (links, sem rede):", ", ".join(sorted(wanted)))
PY
JOBS="$WORK/jobs"
mkdir -p "$JOBS" "$WORK/lake-venv/datalake/raw/cliente/2026/12/2026.12.18"
cp -r "$PROJECT/$PIPELINE" "$JOBS/"
cp "$RAW_D" "$WORK/lake-venv/datalake/raw/cliente/2026/12/2026.12.18/"
MOSTRA="No module named 'daedaluspy'" ONDE="$JOBS" \
    caso 1 "E2E-25 import daedaluspy falha no venv da lib" -- "$VENV/bin/python" -c "import daedaluspy"
ONDE="$JOBS" caso 0 "IND-01 o pipeline roda no venv sem daedaluspy, montado como o notebook (storage local)" -- \
    env LAKE_LOCAL_ROOT="$WORK/lake-venv" PYTHONPATH="$JOBS" \
    "$VENV/bin/python" "$NOTEBOOK" corp_data "$PIPELINE" "$E2E_ENV_FILE" "$WORK/run_results_venv" --date "$DATE"
ONDE="$JOBS" MOSTRA="site-packages/corp_data" caso 0 "IND-01 corp_data vem do wheel instalado no venv" -- \
    "$VENV/bin/python" -c "import corp_data; print(corp_data.__file__)"
verifica "IND-01 o clear gravado no venv tem CPF e e-mail em token" -- \
    so_token "$WORK/lake-venv/datalake/clear/cliente_ativo/2026/12/2026.12.18/cliente_ativo.parquet" cpf email
ONDE="$JOBS" caso 2 "IND-01 sem --date sai com 2" -- env PYTHONPATH="$JOBS" \
    "$VENV/bin/python" "$NOTEBOOK" corp_data "$PIPELINE" "$E2E_ENV_FILE" "$WORK/run_results_venv"
ONDE="$JOBS" MOSTRA="Nada foi executado." caso 2 "IND-01 o main não roda sozinho: sem os clientes, explica e sai com 2" -- \
    "$VENV/bin/python" -m "$PIPELINE.main" --date "$DATE"
# FILE-07 sem o daedaluspy: o main arquivo a arquivo grava cada saída (<filename>_<timestamp UTC>) e o controle
cp -r "$PROJECT/$FILES_PIPELINE" "$JOBS/"
VENV_XML="$WORK/lake-venv/datalake/raw/nota_xml/2026/12/2026.12.18"
mkdir -p "$VENV_XML"
cp "$XML_DIR/nfe_001.xml" "$XML_DIR/nfe_002.xml" "$VENV_XML/"
ONDE="$JOBS" caso 0 "IND-01 · FILE-07 main arquivo a arquivo roda no venv sem daedaluspy" -- \
    env LAKE_LOCAL_ROOT="$WORK/lake-venv" PYTHONPATH="$JOBS" \
    "$VENV/bin/python" "$NOTEBOOK" corp_data "$FILES_PIPELINE" "$E2E_ENV_FILE" "$WORK/run_results_venv" --date "$DATE"
verifica "FILE-07 no venv: uma saída por XML e o controle confirma cada uma (success), sem o nome de origem" -- \
    "$PYTHON" -c 'import re, sys, pathlib, pyarrow.parquet as pq
lake = pathlib.Path(sys.argv[1])
names = sorted(p.name for p in (lake / "clear/item_nota/2026/12/2026.12.18").iterdir())
rows = pq.ParquetFile(lake / "_control" / sys.argv[2] / "arquivos.parquet").read().to_pylist()
ok = (len(names) == 2 and all(re.fullmatch(r"item_nota_[0-9]{8}T[0-9]{12}Z[.]parquet", n) for n in names)
      and sorted(r["output_name"] for r in rows) == names and {r["status"] for r in rows} == {"success"}
      and "nfe_0" not in str(rows))
sys.exit(0 if ok else "saídas %s; controle %s" % (names, [(r["output_name"], r["status"]) for r in rows]))' \
    "$WORK/lake-venv/datalake" "$FILES_PIPELINE"

# =========================================================================================
secao "Correções da auditoria da onda 3 (AUD-01..19 e o órfão do audit lake)"
COPY="$WORK/copia"
cp -r "$PROJECT" "$COPY"
rm -rf "$COPY/.daedaluspy"

NAO_MOSTRA="LAKE-02" \
    caso 0 "E2E-19 audit lake --select tier:clear não acusa de órfão o raw de entidade declarada (AUD-01b)" -- \
    "$DAEDALUSPY" audit lake --select tier:clear --date 2032-06-01
# a data de referência sem --date é a de hoje (UTC), dita na saída e gravada no JSON (nada de now() escondido)
MOSTRA="(hoje, UTC: sem --date" caso 0 "AUD-04 audit lake sem --date mostra a data de referência usada" -- \
    "$DAEDALUSPY" audit lake --select tier:clear
verifica "AUD-04 audit_lake.json grava a origem da data (today_utc)" -- saida_igual today_utc -- \
    apoio jget "$PROJECT/.daedaluspy/audit_lake.json" date_reference_source
AUSENTE="$WORK/gov_hoje" MOSTRA="(hoje, UTC: sem --date" \
    caso 0 "GEX-04 governance export sem --date mostra o snapshot usado" -- \
    "$DAEDALUSPY" governance export --to "$WORK/gov_hoje" --dry-run

INTACTO="$PROJECT" MOSTRA=$'--force\n--dry-run' \
    caso 1 "CRT-02 create-lib repetido sai com 1 e sugere --force ou --dry-run" -- "$DAEDALUSPY" create-lib corp_data

# UX-21: todo comando que grava aceita --dry-run, sai com 0 e não toca em nada. Hash da árvore: o
# projeto, o lake e o destino do export. A .daedaluspy/ fica de fora porque os comandos de grafo
# regravam o manifest (MAN-01); no docs generate, que grava ali, ela entra.
ARVORE="$PROJECT $LAKE_LOCAL_ROOT $WORK/gov"
INTACTO="$ARVORE" MOSTRA="inalterado" \
    caso 0 "UX-21 create-lib --force --dry-run lista a ação por arquivo e não toca em nada" -- \
    "$DAEDALUSPY" create-lib corp_data --force --dry-run
INTACTO="$ARVORE" MOSTRA="criar" caso 0 "UX-21 create-data --dry-run" -- \
    "$DAEDALUSPY" create-data Nova --tier raw --cloud azure --columns a:int --dry-run
INTACTO="$ARVORE" MOSTRA="criar" caso 0 "UX-21 create-service --dry-run" -- \
    "$DAEDALUSPY" create-service Erp --type api --dry-run
INTACTO="$ARVORE" MOSTRA="criar" caso 0 "UX-21 create-pipeline --dry-run" -- \
    "$DAEDALUSPY" create-pipeline outro ClientesPorUf --tier model --sources ativos=ClienteAtivo --dry-run
INTACTO="$ARVORE" MOSTRA="criar" caso 0 "UX-21 create-step --dry-run" -- \
    "$DAEDALUSPY" create-step "$PIPELINE" OutroStep --dry-run
# sem --select o raw entra, e em 2032 as linhas dele já venceram: um --apply de verdade mudaria o lake
INTACTO="$ARVORE" \
    caso 0 "UX-21 retention --apply --dry-run (raw vencido em 2032) não apaga nada" -- \
    "$DAEDALUSPY" retention --date 2032-06-01 --apply --dry-run
cp "$TEXTO" "$WORK/text.py"
trocar "$TEXTO" '^(# daedaluspy-template: tools/text\.py) v[0-9.]+ (.*)$' '\1 v2.0.0 \2'
INTACTO="$ARVORE" MOSTRA="+++ b/tools/text.py" \
    caso 0 "UX-21 upgrade --dry-run com o que sobrescreveria" -- "$DAEDALUSPY" upgrade --dry-run
cp "$WORK/text.py" "$TEXTO"
INTACTO="$ARVORE $PROJECT/.daedaluspy" MOSTRA="manifest.json" \
    caso 0 "UX-21 docs generate --dry-run" -- "$DAEDALUSPY" docs generate --dry-run
INTACTO="$ARVORE" MOSTRA=$'clear/cliente_ativo/2026/12/2026.12.16/cliente_ativo.parquet\nclear/cliente_ativo/2026/12/2026.12.18/cliente_ativo.parquet' \
    caso 0 "UX-21 · BKF-03 backfill --dry-run lista as datas e os caminhos" -- \
    "$DAEDALUSPY" backfill "$PIPELINE" --from "$FIRST" --to "$DATE" --dry-run
INTACTO="$ARVORE" AUSENTE="$WORK/gov_dry" MOSTRA="gov_column" \
    caso 0 "UX-21 · GEX-03 governance export --dry-run mostra tabelas e contagens (destino novo)" -- \
    "$DAEDALUSPY" governance export --to "$WORK/gov_dry" --date 2026-12-20 --dry-run
INTACTO="$ARVORE" caso 0 "UX-21 governance export --dry-run sobre um export existente" -- \
    "$DAEDALUSPY" governance export --to "$WORK/gov" --date 2026-12-21 --dry-run

GOVERNED="$COPY/corp_data/governance/domains.py $COPY/corp_data/governance/purposes.py $COPY/corp_data/governance/organization.py $COPY/corp_data/governance/policies.py $COPY/corp_data/data/raw $COPY/corp_data/data/clear $COPY/corp_data/data/model"
ONDE="$COPY" INTACTO="$GOVERNED" \
    caso 0 "AUD-05 create-lib --force não toca governança nem entidades" -- "$DAEDALUSPY" create-lib corp_data --force
ONDE="$COPY" caso 0 "AUD-05 check continua 0 depois do create-lib --force" -- "$DAEDALUSPY" check
ONDE="$COPY" INTACTO="$COPY/corp_data" caso 0 "UX-22 create-lib --force de novo gera os mesmos bytes" -- \
    "$DAEDALUSPY" create-lib corp_data --force

for name in "../fora" "class" "1lib" "Corp Data"; do
    INTACTO="$PROJECT" AUSENTE="$WORK/fora" \
        caso 2 "CRT-03 create-lib '$name' sai com 2 e nada é criado" -- "$DAEDALUSPY" create-lib "$name"
done
INTACTO="$PROJECT" caso 2 "CRT-03 create-data clear com --extension csv sai com 2" -- \
    "$DAEDALUSPY" create-data Xis --tier clear --cloud azure --extension csv
INTACTO="$PROJECT" caso 2 "CRT-03 create-data com tipo inválido sai com 2" -- \
    "$DAEDALUSPY" create-data Xis --tier raw --cloud azure --columns x:tipoinvalido
INTACTO="$PROJECT" MOSTRA="clientes" caso 2 "UX-15 create-step --reads inexistente sai com 2 e sugere" -- \
    "$DAEDALUSPY" create-step "$PIPELINE" Outro --reads clientez
INTACTO="$PROJECT" MOSTRA="Você quis dizer 'Cliente'?" \
    caso 2 "UX-15 create-pipeline com fonte inexistente sai com 2, sugere e não cria nada (AUD-26)" -- \
    "$DAEDALUSPY" create-pipeline crm Outro --tier clear --sources x=Clinete
INTACTO="$PROJECT" MOSTRA="PessoaRuim" \
    caso 2 "UX-15 create-data em snake_case sai com 2 e sugere (nunca corrige sozinho)" -- \
    "$DAEDALUSPY" create-data pessoa_ruim --tier raw --cloud azure
caso 2 "UX-07 build-wheel de caminho inexistente sai com 2" -- "$DAEDALUSPY" build-wheel naoexiste
caso 2 "UX-07 install-library de caminho inexistente sai com 2" -- "$DAEDALUSPY" install-library naoexiste
printf '\ndef quebrado(:\n    pass\n' >>"$COPY/$MODEL_PIPELINE/steps.py"
ONDE="$COPY" MOSTRA="steps.py:" \
    caso 1 "CHK-03 SyntaxError num steps.py: check sai com 1 e aponta arquivo:linha" -- "$DAEDALUSPY" check

NAO_MOSTRA="Traceback" caso 0 "UX-14 saída em cp1252 sem traceback" -- \
    env PYTHONIOENCODING=cp1252 "$DAEDALUSPY" lineage ClienteAtivo --upstream
caso 0 "UX-03 --quiet aceito" -- "$DAEDALUSPY" check --quiet
caso 0 "UX-03 -q antes do comando" -- "$DAEDALUSPY" -q check

MOSTRA="chave" \
    caso 1 "E2E-06 doctor sem a chave da máscara sai com 1" -- env -u DATA_MASK_KEY "$DAEDALUSPY" doctor --offline

verifica "UX-27 audit_lake.json valida no JSON Schema do pacote" -- \
    apoio schema "$PROJECT/.daedaluspy/audit_lake.json" "$SCHEMAS/audit_lake.schema.json"
verifica "CHK-09 findings trazem o campo object" -- \
    "$PYTHON" -c 'import json, sys; f = json.load(open(sys.argv[1]))["result"]["findings"]; sys.exit(0 if f and all("object" in x for x in f) else 1)' "$CHECK_JSON"

# AUD-02: um step que falha com o valor mascarado na mensagem não pode vazar o token
mkdir -p "$PEND/aud02"
OUT_MAIN="$OUT"
OUT="$PEND/aud02"
caso 1 "AUD-02 step que falha com o valor da coluna na mensagem sai com 1" -- \
    env E2E_FALHA_COM_VALOR=1 DAEDALUSPY_RUN_RESULTS_DIR="$PEND/aud02/rr" "$DAEDALUSPY" run "$PIPELINE" --date "$DATE"
OUT="$OUT_MAIN"
varre "UX-25 token HMAC fora das mensagens de erro e do run_results" "$PEND/aud02"

# AUD-01: a lib não pode confiar no marcador "já mascarado" sem conferir o valor
ENTRADA="$CANARY_CPF" \
    caso 0 "MSK-05 valor aberto num DataFrame marcado como mascarado não vai aberto ao clear" -- \
    env LAKE_LOCAL_ROOT="$PEND/lake" "$PYTHON" -c '
import sys
from datetime import datetime

import os

import polars as pl

from corp_data.config.config import EnvSource, LocalConfig, MaskConfig
from corp_data.data.clear.cliente_ativo import ClienteAtivo
from corp_data.tools.frames import frame_attrs, with_attrs

cpf, client = sys.stdin.read(), LocalConfig.from_env(os.environ, "datalake")
key = MaskConfig(env_source=EnvSource.DOTENV, env_file_path=os.environ["E2E_ENV_FILE"]).mask_key()
ClienteAtivo(datetime(2026, 12, 18)).write_data_by_date(ClienteAtivo.fake(rows=3, seed=5), client, key)
df = ClienteAtivo(datetime(2026, 12, 18)).read_data_by_date(client, key)
df = with_attrs(df.with_columns(cpf=pl.lit(cpf)), frame_attrs(df))  # o marcador continua dizendo "hmac"
try:
    ClienteAtivo(datetime(2026, 12, 19)).write_data_by_date(df, client, key)
except Exception as exc:  # recusar (falha fechado) também cumpre a regra 6
    print("gravação recusada:", type(exc).__name__)
    sys.exit(0)
back = ClienteAtivo(datetime(2026, 12, 19)).read_data_by_date(client, key)
print("lido de volta:", "ABERTO" if (back["cpf"] == cpf).any() else "mascarado")
sys.exit(1 if (back["cpf"] == cpf).any() else 0)'
PERMITIDO="$PEND/lake/datalake/clear" \
    varre "MSK-01 nenhum CPF aberto no clear gravado pela lib" "$PEND/lake/datalake/clear"

# CRT-05, entidade sem dono: GOV-01/GOV-02 são aviso no check (em
# qualquer ambiente); run e build saem com 3 até declarar domínio e dono; depois, 0.
NEW="$WORK/novo"
mkdir -p "$NEW"
ONDE="$NEW" caso 0 "CRT-05 create-lib num projeto novo" -- "$DAEDALUSPY" create-lib corp_novo
verifica "CRT-05 create-lib não semeia dono provisório (registro de domínios vazio)" -- "$PYTHON" -c '
import sys
text = open(sys.argv[1], encoding="utf-8").read()
sys.exit("domínio semeado" if "= Domain(" in text.split("class Domains:", 1)[1] or "PENDING" in text else 0)' \
    "$NEW/corp_novo/governance/domains.py"
ONDE="$NEW" MOSTRA="build e run saem com 3" \
    caso 0 "CRT-05 create-data clear sem dado pessoal (diz como declarar o dono)" -- "$DAEDALUSPY" create-data \
    VendaLimpa --tier clear --cloud azure --columns id_venda:int,uf,valor:decimal --primary-key id_venda
ONDE="$NEW" caso 0 "CRT-05 create-data model sem dado pessoal" -- "$DAEDALUSPY" create-data VendaResumo --tier model \
    --cloud azure --columns uf,total:decimal --primary-key uf
ONDE="$NEW" MOSTRA="--lib_name está descontinuada; use --lib-name" \
    caso 0 "CRT-05 create-pipeline model (UX-02: --lib_name aceita, com aviso)" -- \
    "$DAEDALUSPY" create-pipeline loja VendaResumo --tier model --sources vendas=VendaLimpa --lib_name corp_novo
ONDE="$NEW" caso 0 "CRT-05 testes gerados passam no pytest" -- "$PYTHON" -m pytest -q -p no:cacheprovider \
    corp_novo/tests loja_venda_resumo_model/tests
ONDE="$NEW" caso 2 "DOCS-05 docs serve sem docs generate sai com 2" -- "$DAEDALUSPY" docs serve
NEW_TARGET="$WORK/lake-novo/datalake/model/venda_resumo"
ONDE="$NEW" caso 0 "CRT-05 o clear de entrada vai para o lake (pela lib)" -- \
    env LAKE_LOCAL_ROOT="$WORK/lake-novo" "$PYTHON" -c '
import os
from datetime import datetime

from corp_novo.config.config import EnvSource, LocalConfig, MaskConfig
from corp_novo.data.clear.venda_limpa import VendaLimpa

key = MaskConfig(env_source=EnvSource.DOTENV, env_file_path=os.environ["E2E_ENV_FILE"]).mask_key()
VendaLimpa(datetime(2026, 12, 18)).write_data_by_date(VendaLimpa.fake(rows=6, seed=3),
                                                      LocalConfig.from_env(os.environ, "datalake"), key)'
# o step gerado só copia a fonte; o resumo de verdade soma por UF (o alvo tem uf como chave)
trocar "$NEW/loja_venda_resumo_model/steps.py" '^([ \t]*)return data\.read\(self\.vendas\)$' \
    '\1return data.read(self.vendas).group_by("uf").agg(total=pl.col("valor").sum())'
ONDE="$NEW" MOSTRA=$'AVISO GOV-01\nAVISO GOV-02\nbuild e run saem com 3' \
    caso 0 "CRT-05 check de pipeline novo sem PII sai com 0 e avisa a falta de dono" -- "$DAEDALUSPY" check
ONDE="$NEW" MOSTRA="AVISO GOV-01" \
    caso 0 "CRT-05 com DAEDALUS_ENV=prod a falta de dono continua aviso no check" -- \
    env DAEDALUS_ENV=prod "$DAEDALUSPY" check
ONDE="$NEW" MOSTRA=$'sem dono na seleção\ncorrigir: declare o domínio em governance/domains.py\nNada foi executado nem gravado.' \
    AUSENTE="$NEW_TARGET" caso 3 "CRT-05 run de entidade sem dono sai com 3 e não roda nada" -- \
    env LAKE_LOCAL_ROOT="$WORK/lake-novo" "$DAEDALUSPY" run loja_venda_resumo_model --date "$DATE"
ONDE="$NEW" MOSTRA="OWNER_MISSING" AUSENTE="$NEW_TARGET" \
    caso 3 "CRT-05 build de entidade sem dono sai com 3 (JSON com OWNER_MISSING)" -- \
    env LAKE_LOCAL_ROOT="$WORK/lake-novo" "$DAEDALUSPY" build loja_venda_resumo_model --date "$DATE" --json
ONDE="$NEW" MOSTRA="FALHOU na governança" AUSENTE="$NEW_TARGET" \
    caso 3 "CRT-05 pipeline gerado montado como o notebook (sem o daedaluspy) sai com 3 sem dono" -- \
    env LAKE_LOCAL_ROOT="$WORK/lake-novo" PYTHONPATH="$NEW" \
    "$PYTHON" "$NOTEBOOK" corp_novo loja_venda_resumo_model "$E2E_ENV_FILE" "$WORK/run_results_novo" --date "$DATE"
# A pessoa declara domínio, dono e steward, e quem certificou a model.
cat >>"$NEW/corp_novo/governance/domains.py" <<'PY'

    VENDAS = Domain(
        "vendas",
        description="Vendas por loja e UF.",
        owner=Role("Gerência comercial", contact="dados-vendas@example.com"),
        steward=Role("Engenharia de dados de vendas", contact="eng-vendas@example.com"),
    )
PY
for file in "$NEW/corp_novo/data/clear/venda_limpa.py" "$NEW/corp_novo/data/model/venda_resumo.py"; do
    trocar "$file" '^class (\w+)\(BaseEntity\):' 'from corp_novo.governance import Domains  # noqa: E402


class \1(BaseEntity):'
done
trocar "$NEW/corp_novo/data/clear/venda_limpa.py" '^([ \t]*)self\.domain = .*$' '\1self.domain = Domains.VENDAS'
trocar "$NEW/corp_novo/data/model/venda_resumo.py" '^([ \t]*)self\.domain = .*$' '\1self.domain = Domains.VENDAS
\1self.certified_by = Domains.VENDAS.steward'
ONDE="$NEW" NAO_MOSTRA=$'GOV-01\nGOV-02' caso 0 "CRT-05 depois de declarar o dono, o check não avisa GOV-01/GOV-02" -- \
    "$DAEDALUSPY" check
ONDE="$NEW" caso 0 "CRT-05 depois de declarar o dono, o run sai com 0" -- \
    env LAKE_LOCAL_ROOT="$WORK/lake-novo" "$DAEDALUSPY" run loja_venda_resumo_model --date "$DATE"
ONDE="$NEW" caso 0 "CRT-05 depois de declarar o dono, o build sai com 0" -- \
    env LAKE_LOCAL_ROOT="$WORK/lake-novo" "$DAEDALUSPY" build loja_venda_resumo_model --date "$DATE"
verifica "CRT-05 o run gravou o model" -- test -d "$NEW_TARGET"

verifica "UX-11 nenhuma saída tem código de cor (o stdout aqui nunca é TTY)" -- "$PYTHON" -c 'import pathlib, sys
bad = [str(p) for p in pathlib.Path(sys.argv[1]).rglob("*") if p.is_file() and b"\x1b[" in p.read_bytes()]
sys.exit("com cor: " + ", ".join(bad[:3]) if bad else 0)' "$OUT"

# =========================================================================================
secao "E2E-26 varredura de canários (2/2): no fim, e a prova de que ela detecta"
mapfile -t SCAN < <(fora_do_raw)
varre "E2E-26 nenhum canário fora do raw no fim" "${SCAN[@]}" "$JOBS" "$WORK/run_results_venv" \
    "$WORK/lake-venv/datalake/clear" "$NEW" "$COPY/.daedaluspy" "$ANON/.daedaluspy" "$ANON_LAKE" "$TMPDIR"
PROOF="$WORK/prova"
mkdir -p "$PROOF/texto" "$PROOF/parquet"
cp "$PROJECT/.daedaluspy/manifest.json" "$PROOF/texto/manifest.json"  # um artefato real, com o canário plantado
printf '\n"descricao": "%s"\n' "$CANARY_EMAIL" >>"$PROOF/texto/manifest.json"
printf '%s' "$CANARY_CPF" | apoio plantar-parquet "$PROOF/parquet/gzip.parquet" >/dev/null || true
verifica "E2E-26 a varredura acha o canário plantado numa cópia do manifest (sai com 1)" -- detecta varredura "$PROOF/texto"
verifica "E2E-26 o canário no Parquet gzip não aparece nos bytes (grep -a não acha)" -- \
    detecta grep -aqF "$CANARY_CPF" "$PROOF/parquet/gzip.parquet"
verifica "E2E-26 a varredura decodifica e acha o canário nesse Parquet (sai com 1)" -- detecta varredura "$PROOF/parquet"
mkdir -p "$PROOF/nome" "$PROOF/nome_limpo"  # AUD-30: canário só no nome do arquivo (o conteúdo é limpo)
printf '<nota chave="NF009"><item n="1" valor="1.00"/></nota>' >"$PROOF/nome_limpo/nfe_009.xml"
cp "$PROOF/nome_limpo/nfe_009.xml" "$PROOF/nome/nfe_${CANARY_CPF_FMT}.xml"
verifica "AUD-30 o mesmo conteúdo com nome comum passa na varredura" -- varredura "$PROOF/nome_limpo"
verifica "AUD-30 a varredura acha o canário no nome de um arquivo de conteúdo limpo (sai com 1)" -- \
    detecta varredura "$PROOF/nome"

# =========================================================================================
secao "E2E-28 Azurite"
if [ -n "${AZURITE_BLOB_BIN:-}" ]; then
    # AUD-35: quem define AZURITE_BLOB_BIN pediu o Azurite, então teste pulado é falha. O azurite-blob é um
    # script do node: sem o node no PATH ele sai com 127, o fixture pula os testes e o pytest sai com 0.
    AZURITE_FALTA=""
    if [ ! -x "$AZURITE_BLOB_BIN" ]; then
        AZURITE_FALTA="AZURITE_BLOB_BIN=$AZURITE_BLOB_BIN não é um executável (npm install azurite; AZURITE_BLOB_BIN=<pasta>/node_modules/.bin/azurite-blob)"
    elif ! command -v node >/dev/null 2>&1; then
        AZURITE_FALTA="AZURITE_BLOB_BIN está definido, mas o node não está no PATH: o azurite-blob não sobe e os testes seriam pulados (instale o Node.js ou ponha a pasta do node no PATH)"
    fi
    if [ -n "$AZURITE_FALTA" ]; then
        N=$((N + 1))
        inicia
        registra 0 "pulado" "E2E-28 Azurite pedido e indisponível" "$AZURITE_FALTA"
    else
        ONDE="$REPO" MOSTRA="passed" NAO_MOSTRA="skipped" caso 0 "E2E-28 tests/test_cloud_e2e_azurite.py (run, until, show, build, backfill, freshness, audit, subject, export e retention contra o Azurite; pulado é falha)" -- \
            "$PYTHON" -m pytest -q -rs -p no:cacheprovider --no-cov tests/test_cloud_e2e_azurite.py  # a cobertura mínima é da suíte inteira, não de um arquivo
    fi
else
    echo "pulado  E2E-28 Azurite: AZURITE_BLOB_BIN não definido (npm install azurite; AZURITE_BLOB_BIN=<pasta>/node_modules/.bin/azurite-blob)"
fi

# =========================================================================================
ELAPSED=$((SECONDS - STARTED))
echo
echo "Resumo: $N caso(s) em ${ELAPSED}s · $((PASSED - PENDING_PASSED)) ok · ${#FAILED[@]} falharam · $PENDING_PASSED pendente(s) já entregue(s) · ${#PENDING_FAILED[@]} pendente(s) ainda falhando"
if [ ${#FAILED[@]} -gt 0 ]; then
    echo "Falharam:"
    printf '  - %s\n' "${FAILED[@]}"
fi
if [ ${#PENDING_FAILED[@]} -gt 0 ]; then
    echo "Pendentes (dependem de entrega de outro agente nesta rodada):"
    printf '  - %s\n' "${PENDING_FAILED[@]}"
fi
if [ ${#FAILED[@]} -gt 0 ]; then exit 1; fi
if [ ${#PENDING_FAILED[@]} -gt 0 ] && [ "$TOLERAR" != "1" ]; then
    echo "Pendentes reprovam o roteiro (E2E_TOLERAR_PENDENTES=1 para tolerar durante a integração)."
    KEEP=1
    exit 1
fi
if [ ${#PENDING_FAILED[@]} -gt 0 ]; then
    echo "Pendentes tolerados (E2E_TOLERAR_PENDENTES=1): o roteiro não está aprovado, só sem regressão."
    echo "Canários: nenhum fora do raw nas saídas do roteiro; os vazamentos conhecidos estão nos pendentes acima."
else
    echo "Canários: nenhum fora do raw (varredura com Parquet decodificado antes da retenção e no fim)."
fi
