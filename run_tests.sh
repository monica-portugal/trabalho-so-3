#!/usr/bin/env bash
# Testes de memoria virtual (vindos do Trabalho 2): cada cenario com os 5 algoritmos de substituicao.
#
# dar primeiro permissao:  chmod +x run_tests.sh
#
#   ./run_tests.sh          (= all: corre os 5 testes e mostra tabelas + provas de eviccao)
#   ./run_tests.sh 4        (corre apenas o teste 4)
#   ./run_tests.sh evicts   (volta a mostrar as provas de eviccao dos ultimos logs, sem correr nada)
#
#   Teste 1: basico.csv               (pframes=8, threshold=2)
#   Teste 2: localidade_lru.csv       (pframes=5, threshold=1)  -> LRU deve ter menos faults que FIFO
#   Teste 3: dirty_nru.csv            (pframes=5, threshold=1)  -> NRU prefere paginas limpas
#   Teste 4: segunda_chance_clock.csv (pframes=5, threshold=1)  -> CLOCK da 2a oportunidade
#   Teste 5: RR com 3 apps em simultaneo (pframes=16, threshold=3)
set -u

# Garante que corre a partir da pasta onde o script esta localizado
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR" || exit 1

# Escolhe automaticamente o binario mais recente entre build/ e cmake-build-debug/
BIN=""
if [ -x "./build/ossim" ] && [ -x "./cmake-build-debug/ossim" ]; then
  if [ "./build/ossim" -nt "./cmake-build-debug/ossim" ]; then
    BIN="./build"
  else
    BIN="./cmake-build-debug"
  fi
elif [ -x "./build/ossim" ]; then
  BIN="./build"
elif [ -x "./cmake-build-debug/ossim" ]; then
  BIN="./cmake-build-debug"
elif [ -x "./ossim" ]; then
  BIN="."
else
  echo "Erro: executaveis 'ossim' e 'application' nao encontrados. Compila primeiro:"
  echo "  cmake -S . -B build && cmake --build build --target ossim application"
  exit 1
fi

LOG_DIR="/tmp/ossim_logs"
mkdir -p "$LOG_DIR"
ALGOS="FIFO RANDOM LRU NRU CLOCK"

# Encerra o ossim em seguranca caso a execucao seja interrompida (Ctrl+C)
PID_SIM=""
cleanup() {
  if [ -n "$PID_SIM" ]; then
    kill -INT "$PID_SIM" 2>/dev/null
    wait "$PID_SIM" 2>/dev/null
  fi
}
trap cleanup EXIT INT TERM

start_sim() { # start_sim <log> <args do ossim...>
  local log="$1"; shift
  rm -f /tmp/scheduler.sock
  "$BIN/ossim" "$@" > "$log" 2>&1 &
  PID_SIM=$!
  local tries=0
  while [ ! -S /tmp/scheduler.sock ]; do
    if ! kill -0 "$PID_SIM" 2>/dev/null; then
      echo "ERRO: ossim terminou ao arrancar! Output:"
      cat "$log"
      PID_SIM=""
      exit 1
    fi
    tries=$((tries + 1))
    if [ "$tries" -gt 30 ]; then
      echo "ERRO: timeout a esperar pelo socket"
      cleanup
      exit 1
    fi
    sleep 0.1
  done
}

# segundos decorridos desde <t0> (obtido com date +%s.%N), com 2 casas decimais
elapsed() {
  awk -v a="$1" -v b="$(date +%s.%N)" 'BEGIN { printf "%.2f", b - a }'
}

stop_sim() {
  sleep 0.2
  kill -INT "$PID_SIM" 2>/dev/null
  wait "$PID_SIM" 2>/dev/null
  PID_SIM=""
}

# ------------------------------------------------------------------
# Execucao dos testes
# ------------------------------------------------------------------
# Um cenario, uma app, os 5 algoritmos (escalonador FIFO)
run_single() { # run_single <n> <cenario> <pframes> <threshold>
  local n="$1" scen="$2" pf="$3" th="$4"
  echo "A correr TESTE $n ($scen, 5 algoritmos)..."
  for algo in $ALGOS; do
    printf "  a correr vm=%-6s ... " "$algo"
    t0=$(date +%s.%N)
    rm -f "$LOG_DIR/t${n}_${algo}"_*.log
    start_sim "$LOG_DIR/t${n}_${algo}_sim.log" \
      --vpages 30 --pframes "$pf" --threshold "$th" --sched FIFO --vm "$algo"
    "$BIN/application" "$scen" > "$LOG_DIR/t${n}_${algo}_app1.log" 2>&1
    stop_sim
    echo "feito (em $(elapsed "$t0") segundos)"
  done
}

# RR com 3 apps em simultaneo, os 5 algoritmos
run_rr() {
  echo "A correr TESTE 5 (RR, 3 apps em simultaneo, 5 algoritmos)..."
  for algo in $ALGOS; do
    printf "  a correr vm=%-6s ... " "$algo"
    t0=$(date +%s.%N)
    rm -f "$LOG_DIR/t5_${algo}"_*.log
    start_sim "$LOG_DIR/t5_${algo}_sim.log" \
      --vpages 30 --pframes 16 --threshold 3 --sched RR --vm "$algo"
    "$BIN/application" cenarios/app_cpu_intenso.csv    > "$LOG_DIR/t5_${algo}_app1.log" 2>&1 & P1=$!
    "$BIN/application" cenarios/app_escrita_pesada.csv > "$LOG_DIR/t5_${algo}_app2.log" 2>&1 & P2=$!
    "$BIN/application" cenarios/app_localidade.csv     > "$LOG_DIR/t5_${algo}_app3.log" 2>&1 & P3=$!
    wait "$P1" "$P2" "$P3"
    stop_sim
    echo "feito (em $(elapsed "$t0") segundos)"
  done
}

run_test() {
  case "$1" in
    1) run_single 1 cenarios/basico.csv 8 2 ;;
    2) run_single 2 cenarios/localidade_lru.csv 5 1 ;;
    3) run_single 3 cenarios/dirty_nru.csv 5 1 ;;
    4) run_single 4 cenarios/segunda_chance_clock.csv 5 1 ;;
    5) run_rr ;;
  esac
}

# ------------------------------------------------------------------
# Tabelas de resultados (uma linha por algoritmo)
# ------------------------------------------------------------------
field() { # field <nome> <linha stats>
  echo "$2" | grep -o "$1=[0-9.]*" | cut -d= -f2
}

# estado de uma execucao: OK se todas as apps terminaram, o ossim encerrou limpo e nao houve erros
run_state() { # run_state <tag> <n apps>
  local tag="$1" napps="$2" sim="$LOG_DIR/${1}_sim.log"
  local nfin nerr
  nfin=$(cat "$LOG_DIR/${tag}"_app*.log 2>/dev/null | grep -c "finished at time")
  nerr=$(grep -ciE "ERROR|not found in swap|Segmentation|Broken pipe" "$sim")
  if [ "$nfin" -eq "$napps" ] && [ "$nerr" -eq 0 ] && grep -q "Shutdown complete" "$sim"; then
    echo "OK"
  else
    echo "FALHOU (apps=$nfin/$napps, erros=$nerr)"
  fi
}

TEST_TITLE=(
  ""
  "TESTE 1: basico.csv (vpages=30, pframes=8, threshold=2, sched=FIFO)"
  "TESTE 2: localidade_lru.csv (vpages=30, pframes=5, threshold=1, sched=FIFO) - LRU aproveita o working set {1,2,3}"
  "TESTE 3: dirty_nru.csv (vpages=30, pframes=5, threshold=1, sched=FIFO) - NRU prefere expulsar paginas limpas"
  "TESTE 4: segunda_chance_clock.csv (vpages=30, pframes=5, threshold=1, sched=FIFO) - CLOCK da 2a oportunidade"
  "TESTE 5: RR com 3 apps em simultaneo (vpages=30, pframes=16, threshold=3, sched=RR)"
)

show_table() { # show_table <n>
  local n="$1" napps=1
  [ "$n" -eq 5 ] && napps=3
  echo ""
  echo "=== ${TEST_TITLE[$n]} ==="
  printf "%-7s %8s %7s %8s %9s %10s   %s\n" \
    "vm" "acessos" "faults" "swap-in" "swap-out" "fault-rate" "estado"
  for algo in $ALGOS; do
    local tag="t${n}_${algo}" sim="$LOG_DIR/t${n}_${algo}_sim.log"
    if [ ! -f "$sim" ]; then
      printf "%-7s (sem log: corre o teste primeiro)\n" "$algo"
      continue
    fi
    local st
    st=$(grep "stats:" "$sim" | tail -n 1)
    printf "%-7s %8s %7s %8s %9s %10s   %s\n" "$algo" \
      "$(field accesses "$st")" "$(field faults "$st")" "$(field swap-in "$st")" \
      "$(field swap-out "$st")" "$(field fault-rate "$st")" "$(run_state "$tag" "$napps")"
  done
}

legend() {
  echo ""
  echo "================ RESULTADOS ================"
  echo "acessos/faults/swap-in/swap-out/fault-rate: estatisticas de memoria virtual do ossim no fim da simulacao"
  echo "estado: OK = todas as apps terminaram, o ossim encerrou limpo e nao houve erros no log"
}

final_check() {
  local nsim=0 nok=0
  for sim in "$LOG_DIR"/t*_sim.log; do
    [ -f "$sim" ] || continue
    nsim=$((nsim + 1))
    local tag napps=1
    tag=$(basename "$sim" _sim.log)
    case "$tag" in t5_*) napps=3 ;; esac
    [ "$(run_state "$tag" "$napps")" = "OK" ] && nok=$((nok + 1))
  done
  echo ""
  echo "================ VERIFICACAO: $nok/$nsim simulacoes OK ================"
}

# ------------------------------------------------------------------
# Provas de eviccao (linhas [EVICT] dos logs, com explicacao)
# ------------------------------------------------------------------
evicts_of() { # evicts_of <n> <algo>
  grep "\[EVICT $2\]" "$LOG_DIR/t${1}_${2}_sim.log" 2>/dev/null
}

show_evicts() {
  local alvo="${1:-all}"
  echo ""
  echo "================ PROVAS DE EVICCAO ([EVICT]) ================"

  if [ "$alvo" = "all" ] || [ "$alvo" = "1" ]; then
    echo ""
    echo "--- Teste 1 (basico.csv): FIFO (todas) ---"
    echo "    (threshold=2: o ossim expulsa paginas para manter sempre 2 frames livres; sai a mais antiga)"
    evicts_of 1 FIFO
  fi

  if [ "$alvo" = "all" ] || [ "$alvo" = "2" ]; then
    echo ""
    echo "--- Teste 2 (localidade_lru.csv): FIFO (primeiras 6) ---"
    echo "    (FIFO ignora os acessos: expulsa paginas do working set {1,2,3} mesmo que estejam sempre a ser usadas)"
    evicts_of 2 FIFO | head -n 6
    echo ""
    echo "--- Teste 2 (localidade_lru.csv): LRU (todas) ---"
    echo "    (LRU expulsa a pagina com menor last_acc: as paginas frias saem, o working set fica)"
    evicts_of 2 LRU
  fi

  if [ "$alvo" = "all" ] || [ "$alvo" = "3" ]; then
    echo ""
    echo "--- Teste 3 (dirty_nru.csv): NRU (ultimas 6) ---"
    echo "    (classe = 2*ref + dirty; sai a de classe mais baixa: 0 = ref=0 dirty=0 antes de qualquer outra)"
    evicts_of 3 NRU | tail -n 6
  fi

  if [ "$alvo" = "all" ] || [ "$alvo" = "4" ]; then
    echo ""
    echo "--- Teste 4 (segunda_chance_clock.csv): CLOCK (todas) ---"
    echo "    (o ponteiro passa por paginas com ref=1, poe-nas a 0 e da-lhes 2a oportunidade; sai a 1a com ref=0)"
    evicts_of 4 CLOCK
  fi

  if [ "$alvo" = "all" ] || [ "$alvo" = "5" ]; then
    echo ""
    echo "--- Teste 5 (RR 3 apps): NRU (ultimas 8) ---"
    echo "    (varios PIDs a competir pelas mesmas frames fisicas)"
    evicts_of 5 NRU | tail -n 8
    echo "    Eviccoes por processo: $(evicts_of 5 NRU | grep -o "pid=[0-9]*" | sort | uniq -c | awk '{printf "%s:%s  ", $2, $1}')"
  fi
}

case "${1:-all}" in
  1|2|3|4|5)
    run_test "$1"
    legend
    show_table "$1"
    show_evicts "$1"
    ;;
  evicts)
    show_evicts all
    ;;
  all)
    rm -f "$LOG_DIR"/t*_*.log
    for n in 1 2 3 4 5; do run_test "$n"; done
    legend
    for n in 1 2 3 4 5; do show_table "$n"; done
    final_check
    show_evicts all
    ;;
  *)
    echo "Uso: ./run_tests.sh [all|1|2|3|4|5|evicts]"
    exit 1
    ;;
esac

echo ""
echo "Logs completos em: $LOG_DIR"
echo "PARTE 2 run_tests.sh"
