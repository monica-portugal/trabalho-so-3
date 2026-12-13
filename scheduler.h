#ifndef SCHEDULER_H
#define SCHEDULER_H

#include "queue.h"

// Time-slice para RR (ms)
#define TIME_SLICE_MS 500

// Parametros do MLFQ (3 niveis de prioridade + priority boost periodico)
#define MLFQ_LEVELS 3
#define MLFQ_BOOST_PERIOD_MS 2000

// Escalonadores disponiveis (prefixo SIM_ evita conflito com <sched.h> de pthread.h)
typedef enum {
    SIM_SCHED_FIFO = 0,
    SIM_SCHED_RR,
    SIM_SCHED_MLFQ
} sched_algo_en;

int set_sched_algo(const char *name);   // -1 se o nome for invalido
const char *get_sched_algo_str(void);
sched_algo_en get_sched_algo(void);

/**
 * @brief Devolve o time-slice (em ms) atribuido a tarefa consoante o algoritmo e prioridade.
 */
uint32_t get_time_slice_ms(const pcb_t *task);

/**
 * @brief Bloqueia na ready_queue ate existir uma tarefa (ou shutdown) e escolhe a proxima
 *        de acordo com o escalonador configurado (FIFO, RR ou MLFQ).
 */
pcb_t *scheduler_next_task(queue_t *rq);

/**
 * @brief Envia DONE a aplicacao e devolve o PCB a command_queue.
 */
void finish_burst(uint32_t current_time_ms, queue_t *cq, pcb_t *task);

/**
 * @brief Conclui um burst ou faz preempcao (RR / MLFQ) apos executar uma fatia num core.
 */
void scheduler_complete_slice(int core_id, uint32_t current_time_ms,
                              queue_t *rq, queue_t *cq, pcb_t *task, uint32_t slice_ms);

#endif //SCHEDULER_H