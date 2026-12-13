#!/usr/bin/env bash
# Testes do Trabalho 3 (simulador concorrente).
#
# dar primeiro permissao:  chmod +x run_tests_tp3.sh
#
#   ./run_tests_tp3.sh          (= all: corre as 17 combinacoes e mostra tabelas + provas)
#   ./run_tests_tp3.sh quick    (versao curta: 4 combinacoes)
#   ./run_tests_tp3.sh 1        (so o teste 1: escalonador FIFO com os 5 algoritmos de VM)
#   ./run_tests_tp3.sh 2        (so o teste 2: escalonador RR   com os 5 algoritmos de VM)
#   ./run_tests_tp3.sh 3        (so o teste 3: escalonador MLFQ com os 5 algoritmos de VM)
#   ./run_tests_tp3.sh 4        (so o teste 4: 1, 2 e 3 cores com MLFQ + LRU)
#   ./run_tests_tp3.sh provas   (volta a mostrar as provas dos ultimos logs, sem correr nada)
#
# Em todos os testes correm 3 aplicacoes EM SIMULTANEO no mesmo ossim:
#   tp3_cpu_pesada.csv, tp3_io_interativa.csv e tp3_mista.csv
set -u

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

APPS=(cenarios/tp3_cpu_pesada.csv cenarios/tp3_io_interativa.csv cenarios/tp3_mista.csv)
for f in "${APPS[@]}"; do
  if [ ! -f "$f" ]; then
    echo "Erro: ficheiro de cenario nao encontrado: $f"
    exit 1
  fi
done

VPAGES=30
PFRAMES=12
THRESHOLD=2
LOG_DIR="/tmp/ossim_tp3_logs"
mkdir -p "$LOG_DIR"

PID_SIM=""
cleanup() {
  if [ -n "$PID_SIM" ]; then
    kill -INT "$PID_SIM" 2>/dev/null
    wait "$PID_SIM" 2>/dev/null
  fi
}
trap cleanup EXIT INT TERM

# ------------------------------------------------------------------
# Corre uma combinacao (cores, escalonador, VM) com as 3 apps em simultaneo
# ------------------------------------------------------------------
run_combo() {
  local cores="$1" sched="$2" vm="$3"
  local tag="c${cores}_${sched}_${vm}"
  printf "  a correr cores=%s sched=%-4s vm=%-6s ... " "$cores" "$sched" "$vm"
  local t0
  t0=$(date +%s.%N)
  rm -f /tmp/scheduler.sock "$LOG_DIR/${tag}"_*.log

  "$BIN/ossim" --cores "$cores" --sched "$sched" --vm "$vm" \
    --vpages "$VPAGES" --pframes "$PFRAMES" --threshold "$THRESHOLD" \
    > "$LOG_DIR/${tag}_sim.log" 2>&1 &
  PID_SIM=$!

  local tries=0
  while [ ! -S /tmp/scheduler.sock ]; do
    if ! kill -0 "$PID_SIM" 2>/dev/null; then
      echo "ERRO: ossim terminou ao arrancar! Output:"
      cat "$LOG_DIR/${tag}_sim.log"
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

  local pids=() i=1
  for app in "${APPS[@]}"; do
    "$BIN/application" "$app" > "$LOG_DIR/${tag}_app${i}.log" 2>&1 &
    pids+=($!)
    i=$((i + 1))
  done
  wait "${pids[@]}"

  sleep 0.2
  kill -INT "$PID_SIM" 2>/dev/null
  wait "$PID_SIM" 2>/dev/null
  PID_SIM=""
  echo "feito (em $(elapsed "$t0") segundos)"
}

# segundos decorridos desde <t0> (obtido com date +%s.%N), com 2 casas decimais
elapsed() {
  awk -v a="$1" -v b="$(date +%s.%N)" 'BEGIN { printf "%.2f", b - a }'
}

# ------------------------------------------------------------------
# Tabelas de resultados (uma linha por combinacao)
# ------------------------------------------------------------------
field() { # field <nome> <linha stats>
  echo "$2" | grep -o "$1=[0-9.]*" | cut -d= -f2
}

app_end() { # tempo (ms) em que a app terminou, ou "--" se nao terminou
  local t
  t=$(grep -o "finished at time [0-9]*" "$1" 2>/dev/null | grep -o "[0-9]*$")
  echo "${t:---}"
}

table_header() {
  echo ""
  echo "=== $1 ==="
  printf "%-6s %-5s %-7s %8s %7s %8s %9s %10s   %-11s %-11s %-11s %s\n" \
    "cores" "sched" "vm" "acessos" "faults" "swap-in" "swap-out" "fault-rate" \
    "fim cpu_p" "fim io_int" "fim mista" "estado"
}

table_row() {
  local cores="$1" sched="$2" vm="$3"
  local tag="c${cores}_${sched}_${vm}"
  local sim="$LOG_DIR/${tag}_sim.log"
  if [ ! -f "$sim" ]; then
    printf "%-6s %-5s %-7s (sem log: corre o teste primeiro)\n" "$cores" "$sched" "$vm"
    return
  fi
  local st e1 e2 e3 nfin nerr estado
  st=$(grep "stats:" "$sim" | tail -n 1)
  e1=$(app_end "$LOG_DIR/${tag}_app1.log")
  e2=$(app_end "$LOG_DIR/${tag}_app2.log")
  e3=$(app_end "$LOG_DIR/${tag}_app3.log")
  nfin=$(cat "$LOG_DIR/${tag}"_app*.log 2>/dev/null | grep -c "finished at time")
  nerr=$(grep -ciE "ERROR|not found in swap|Segmentation|Broken pipe" "$sim")
  if [ "$nfin" -eq 3 ] && [ "$nerr" -eq 0 ] && grep -q "Shutdown complete" "$sim"; then
    estado="OK"
  else
    estado="FALHOU (apps=$nfin/3, erros=$nerr)"
  fi
  printf "%-6s %-5s %-7s %8s %7s %8s %9s %10s   %-11s %-11s %-11s %s\n" \
    "$cores" "$sched" "$vm" \
    "$(field accesses "$st")" "$(field faults "$st")" "$(field swap-in "$st")" \
    "$(field swap-out "$st")" "$(field fault-rate "$st")" \
    "${e1} ms" "${e2} ms" "${e3} ms" "$estado"
}

run_sched_test() { # run_sched_test <n> <sched>
  echo "A correr TESTE $1 (escalonador $2, 2 cores, 5 algoritmos de VM)..."
  for vm in FIFO RANDOM LRU NRU CLOCK; do run_combo 2 "$2" "$vm"; done
}

show_sched_test() {
  table_header "TESTE $1: escalonador $2 em 2 cores, com cada algoritmo de substituicao"
  for vm in FIFO RANDOM LRU NRU CLOCK; do table_row 2 "$2" "$vm"; done
}

run_cores_test() {
  echo "A correr TESTE 4 (MLFQ + LRU com 1, 2 e 3 cores)..."
  for c in 1 2 3; do run_combo "$c" MLFQ LRU; done
}

show_cores_test() {
  table_header "TESTE 4: efeito do numero de cores (MLFQ + LRU) - mais cores => apps acabam mais cedo"
  for c in 1 2 3; do table_row "$c" MLFQ LRU; done
}

legend() {
  echo ""
  echo "================ RESULTADOS (3 apps em simultaneo, vpages=$VPAGES, pframes=$PFRAMES, threshold=$THRESHOLD) ================"
  echo "acessos/faults/swap-in/swap-out/fault-rate: estatisticas de memoria virtual do ossim no fim da simulacao"
  echo "fim cpu_p / fim io_int / fim mista: instante (ms) em que cada app terminou (tp3_cpu_pesada, tp3_io_interativa, tp3_mista)"
  echo "estado: OK = as 3 apps terminaram, o ossim encerrou limpo e nao houve erros no log"
}

final_check() {
  local nsim=0 nok=0
  for sim in "$LOG_DIR"/c*_sim.log; do
    [ -f "$sim" ] || continue
    nsim=$((nsim + 1))
    local tag
    tag=$(basename "$sim" _sim.log)
    local nfin nerr
    nfin=$(cat "$LOG_DIR/${tag}"_app*.log 2>/dev/null | grep -c "finished at time")
    nerr=$(grep -ciE "ERROR|not found in swap|Segmentation|Broken pipe" "$sim")
    if [ "$nfin" -eq 3 ] && [ "$nerr" -eq 0 ] && grep -q "Shutdown complete" "$sim"; then
      nok=$((nok + 1))
    fi
  done
  echo ""
  echo "================ VERIFICACAO: $nok/$nsim simulacoes OK ================"
}

# ------------------------------------------------------------------
# Provas para a defesa (linhas dos logs com explicacao)
# ------------------------------------------------------------------
show_proofs() {
  echo ""
  echo "================ PROVAS (THREADS, ESCALONAMENTO E EVICCOES) ================"

  local f="$LOG_DIR/c3_MLFQ_LRU_sim.log"
  [ -f "$f" ] || f="$LOG_DIR/c2_MLFQ_CLOCK_sim.log"
  if [ -f "$f" ]; then
    echo ""
    echo "--- 1. Threads lancadas ($(basename "$f" _sim.log)) ---"
    echo "    (1 command_worker + 1 block_worker + 1 core_worker por core, cada uma com o seu tid)"
    grep "\[THREAD" "$f" | grep Started
    echo "    Despachos feitos por cada core (prova de que os cores trabalham em paralelo):"
    grep -o "^\[CORE [0-9]*\] \[SCHED [A-Z]*\] Dispatch" "$f" | sort | uniq -c | sed 's/^/   /'
  fi

  f="$LOG_DIR/c2_MLFQ_CLOCK_sim.log"
  if [ -f "$f" ]; then
    echo ""
    echo "--- 2. MLFQ em 2 cores (primeiras 10 decisoes) ---"
    echo "    (quanta 200/400/800 ms; quem esgota o quantum desce de prioridade: 'prio 0 -> 1')"
    grep "\[SCHED MLFQ\]" "$f" | head -n 10
    echo "    Boosts de prioridade (de 2000 em 2000 ms quem desceu volta a prio 0), em qualquer teste MLFQ:"
    local boosts
    boosts=$(grep -H "Priority boost" "$LOG_DIR"/c*_MLFQ_*_sim.log 2>/dev/null | head -n 3 \
             | sed "s#^$LOG_DIR/\(c[^:]*\)_sim.log:#(\1) #")
    echo "${boosts:-    (nenhum boost: nenhuma app ficou a correr mais de 2000 ms em prio baixa)}"
  fi

  f="$LOG_DIR/c2_RR_NRU_sim.log"
  if [ -f "$f" ]; then
    echo ""
    echo "--- 3. RR em 2 cores (primeiras 8 decisoes) ---"
    echo "    (quantum de 500 ms; quem o esgota e 'Preempted' e volta ao fim da ready_queue)"
    grep "\[SCHED RR\]" "$f" | head -n 8
  fi

  f="$LOG_DIR/c2_FIFO_FIFO_sim.log"
  if [ -f "$f" ]; then
    echo ""
    echo "--- 4. FIFO em 2 cores (primeiras 6 decisoes) ---"
    echo "    (sem preempcao: cada burst corre ate ao fim - nunca aparece 'Preempted')"
    grep "\[SCHED FIFO\]" "$f" | head -n 6
  fi

  for vm in FIFO LRU NRU CLOCK RANDOM; do
    f="$LOG_DIR/c2_FIFO_${vm}_sim.log"
    [ -f "$f" ] || continue
    echo ""
    case "$vm" in
      FIFO)   echo "--- 5. Eviccoes FIFO (primeiras 6): sai a pagina carregada ha mais tempo ---" ;;
      LRU)    echo "--- 6. Eviccoes LRU (primeiras 6): sai a pagina com menor last_acc (usada ha mais tempo) ---" ;;
      NRU)    echo "--- 7. Eviccoes NRU (primeiras 6): sai a de classe mais baixa (ref=0 antes de ref=1; limpa antes de dirty) ---" ;;
      CLOCK)  echo "--- 8. Eviccoes CLOCK (primeiras 6): o ponteiro salta paginas com ref=1 (2a oportunidade) e sai a 1a com ref=0 ---" ;;
      RANDOM) echo "--- 9. Eviccoes RANDOM (primeiras 6): vitima aleatoria ---" ;;
    esac
    grep "\[EVICT $vm\]" "$f" | head -n 6
    echo "    Eviccoes por core: $(grep -o "^\[CORE [0-9]*\] \[EVICT" "$f" | grep -o "[0-9]*" | sort | uniq -c | awk '{printf "CORE %s=%s  ", $2, $1}')"
  done
}

case "${1:-all}" in
  1) run_sched_test 1 FIFO; legend; show_sched_test 1 FIFO ;;
  2) run_sched_test 2 RR;   legend; show_sched_test 2 RR ;;
  3) run_sched_test 3 MLFQ; legend; show_sched_test 3 MLFQ ;;
  4) run_cores_test;        legend; show_cores_test ;;
  quick)
    echo "A correr versao curta (4 combinacoes)..."
    run_combo 2 FIFO LRU
    run_combo 2 RR NRU
    run_combo 2 MLFQ CLOCK
    run_combo 1 MLFQ CLOCK
    legend
    table_header "QUICK: uma combinacao de cada escalonador + 1 core vs 2 cores"
    table_row 2 FIFO LRU
    table_row 2 RR NRU
    table_row 2 MLFQ CLOCK
    table_row 1 MLFQ CLOCK
    final_check
    show_proofs
    ;;
  all)
    rm -f "$LOG_DIR"/c*_*.log
    run_sched_test 1 FIFO
    run_sched_test 2 RR
    run_sched_test 3 MLFQ
    run_cores_test
    legend
    show_sched_test 1 FIFO
    show_sched_test 2 RR
    show_sched_test 3 MLFQ
    show_cores_test
    final_check
    show_proofs
    ;;
  provas) show_proofs ;;
  *)
    echo "Uso: ./run_tests_tp3.sh [all|quick|1|2|3|4|provas]"
    exit 1
    ;;
esac

echo ""
echo "Logs completos em: $LOG_DIR"
echo "PARTE 3 run_tests_tp3"