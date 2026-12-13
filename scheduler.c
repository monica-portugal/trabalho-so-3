#include "scheduler.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <unistd.h>

#include "msg.h"

static const char *SCHED_NAMES[] = { "FIFO", "RR", "MLFQ", NULL };
static const uint32_t MLFQ_SLICES[MLFQ_LEVELS] = { 200, 400, 800 };
static sched_algo_en sched_algo = SIM_SCHED_FIFO;

int set_sched_algo(const char *name) {
    for (int i = 0; SCHED_NAMES[i] != NULL; i++) {
        if (strcasecmp(SCHED_NAMES[i], name) == 0) {
            sched_algo = (sched_algo_en) i;
            return sched_algo;
        }
    }
    return -1;
}

const char *get_sched_algo_str(void) {
    return SCHED_NAMES[sched_algo];
}

sched_algo_en get_sched_algo(void) {
    return sched_algo;
}

uint32_t get_time_slice_ms(const pcb_t *task) {
    if (!task) return TIME_SLICE_MS;
    switch (sched_algo) {
        case SIM_SCHED_FIFO:
            return (task->time_ms > task->ellapsed_time_ms)
                   ? (task->time_ms - task->ellapsed_time_ms)
                   : 0;
        case SIM_SCHED_RR:
            return TIME_SLICE_MS;
        case SIM_SCHED_MLFQ: {
            int prio = task->priority;
            if (prio < 0) prio = 0;
            if (prio >= MLFQ_LEVELS) prio = MLFQ_LEVELS - 1;
            return MLFQ_SLICES[prio];
        }
    }
    return TIME_SLICE_MS;
}

pcb_t *scheduler_next_task(queue_t *rq) {
    if (sched_algo == SIM_SCHED_MLFQ) {
        return dequeue_pcb_mlfq_wait(rq, MLFQ_BOOST_PERIOD_MS);
    }
    return dequeue_pcb_wait(rq);
}

void finish_burst(uint32_t current_time_ms, queue_t *cq, pcb_t *task) {
    msg_t msg = {
        .pid = task->pid,
        .request = PROCESS_REQUEST_DONE,
        .time_ms = current_time_ms
    };
    if (write(task->sockfd, &msg, sizeof(msg_t)) != sizeof(msg_t)) {
        perror("write");
    }
    task->status = TASK_COMMAND;
    enqueue_pcb_safe(cq, task);
}

void scheduler_complete_slice(int core_id, uint32_t current_time_ms,
                              queue_t *rq, queue_t *cq, pcb_t *task, uint32_t slice_ms) {
    if (task->ellapsed_time_ms >= task->time_ms) {
        printf("[CORE %d] [SCHED %s] Finished burst PID=%d (prio=%d, elapsed=%u/%u ms) at t=%u ms\n",
               core_id, get_sched_algo_str(), task->pid, task->priority,
               task->ellapsed_time_ms, task->time_ms, current_time_ms);
        finish_burst(current_time_ms, cq, task);
    } else {
        int old_prio = task->priority;
        if (sched_algo == SIM_SCHED_MLFQ && task->priority < MLFQ_LEVELS - 1) {
            task->priority++;
        }
        printf("[CORE %d] [SCHED %s] Preempted PID=%d (prio %d -> %d, elapsed=%u/%u ms, slice=%u ms) at t=%u ms\n",
               core_id, get_sched_algo_str(), task->pid, old_prio, task->priority,
               task->ellapsed_time_ms, task->time_ms, slice_ms, current_time_ms);
        enqueue_pcb_safe(rq, task);
    }
}