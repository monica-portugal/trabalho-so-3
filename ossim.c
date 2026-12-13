#include <pthread.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/errno.h>
#include <unistd.h>

#include "msg.h"
#include "queue.h"
#include "scheduler.h"
#include "virtmem.h"

#define NRU_RESET_PERIOD_MS 200

static volatile sig_atomic_t keep_running = 1;

typedef struct {
    queue_t command_queue;
    queue_t ready_queue;
    queue_t blocked_queue;
    frame_table_t *frame_table;
    swap_hash_t swap;
    int server_fd;
    int num_vpages;
    int num_pframes;
    int threshold;
    int num_cores;
} sim_ctx_t;

typedef struct {
    sim_ctx_t *ctx;
    int core_id;
} core_arg_t;

void handle_signal(int sig) {
    (void)sig;
    keep_running = 0;
}

int parse_uint_arg(const char *name, const char *val, int min, int *out) {
    char *endptr;
    errno = 0;
    long v = strtol(val, &endptr, 10);
    if (errno != 0 || *endptr != '\0' || v < min) {
        fprintf(stderr, "Error: invalid number for %s: %s\n", name, val);
        return -1;
    }
    *out = (int)v;
    return 0;
}

int parse_args(int argc, char *argv[], int *vpages, int *pframes, int *threshold, int *cores) {
    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "--vpages") == 0) {
            if (i + 1 >= argc || parse_uint_arg("--vpages", argv[++i], 1, vpages) < 0) return -1;
        } else if (strcmp(argv[i], "--pframes") == 0) {
            if (i + 1 >= argc || parse_uint_arg("--pframes", argv[++i], 1, pframes) < 0) return -1;
        } else if (strcmp(argv[i], "--threshold") == 0) {
            if (i + 1 >= argc || parse_uint_arg("--threshold", argv[++i], 0, threshold) < 0) return -1;
        } else if (strcmp(argv[i], "--cores") == 0) {
            if (i + 1 >= argc || parse_uint_arg("--cores", argv[++i], 1, cores) < 0) return -1;
        } else if (strcmp(argv[i], "--vm") == 0) {
            if (i + 1 >= argc) {
                fprintf(stderr, "Error: --vm requires a name [FIFO, RANDOM, LRU, NRU, CLOCK]\n");
                return -1;
            }
            if (set_eviction_algo(argv[++i]) < 0) {
                fprintf(stderr, "Error: invalid / unimplemented eviction algo: %s\n", argv[i]);
                return -1;
            }
        } else if (strcmp(argv[i], "--sched") == 0) {
            if (i + 1 >= argc || set_sched_algo(argv[++i]) < 0) {
                fprintf(stderr, "Error: --sched requires FIFO, RR or MLFQ\n");
                return -1;
            }
        } else if (strcmp(argv[i], "--help") == 0) {
            printf("Usage: %s [--cores N] [--sched FIFO|RR|MLFQ] [--vpages N] [--pframes N] "
                   "[--threshold N] [--vm FIFO|RANDOM|LRU|NRU|CLOCK]\n", argv[0]);
            return 1;
        } else {
            fprintf(stderr, "Unknown option: %s\nTry --help\n", argv[i]);
            return -1;
        }
    }
    return 0;
}

/**
 * Serve the page list of the burst placed on a core (thread-safe via vm_access_page).
 */
void handle_pages(int core_id, pcb_t *task, frame_table_t *frame_table,
                  swap_hash_t *swap, int threshold) {
    for (uint32_t i = 0; i < task->requested_pages.count; i++) {
        int vpn = task->requested_pages.ids[i];
        int is_write = 0;
        if (vpn < 0) {
            is_write = 1;
            vpn = -vpn;
        }
        vm_access_page(core_id, task, frame_table, swap, threshold, vpn, is_write);
    }
}

/* ------------------------------------------------------------------ */
/* Threads do simulador concorrente                                   */
/* ------------------------------------------------------------------ */

void *command_worker(void *arg) {
    sim_ctx_t *ctx = (sim_ctx_t *)arg;
    uint32_t last_nru_reset_ms = 0;

    printf("[THREAD command_worker] Started (tid=%lu)\n", (unsigned long)pthread_self());

    while (keep_running) {
        uint32_t now = now_ms();

        if (get_eviction_algo() == NRU && (now - last_nru_reset_ms) >= NRU_RESET_PERIOD_MS) {
            reset_referenced_bits(ctx->frame_table);
            last_nru_reset_ms = now;
        }

        check_new_commands(&ctx->command_queue, &ctx->blocked_queue, &ctx->ready_queue,
                           ctx->server_fd, now, ctx->frame_table, &ctx->swap, ctx->num_vpages);

        usleep(TICKS_MS * 1000);
    }

    printf("[THREAD command_worker] Exiting\n");
    return NULL;
}

void *block_worker(void *arg) {
    sim_ctx_t *ctx = (sim_ctx_t *)arg;

    printf("[THREAD block_worker] Started (tid=%lu)\n", (unsigned long)pthread_self());

    while (keep_running) {
        pthread_mutex_lock(&ctx->blocked_queue.mutex);
        while (ctx->blocked_queue.size == 0 && !ctx->blocked_queue.shutdown) {
            pthread_cond_wait(&ctx->blocked_queue.cond, &ctx->blocked_queue.mutex);
        }
        if (ctx->blocked_queue.shutdown || !keep_running) {
            pthread_mutex_unlock(&ctx->blocked_queue.mutex);
            break;
        }
        pthread_mutex_unlock(&ctx->blocked_queue.mutex);

        usleep(TICKS_MS * 1000);
        check_blocked_queue(&ctx->blocked_queue, &ctx->command_queue, now_ms());
    }

    printf("[THREAD block_worker] Exiting\n");
    return NULL;
}

void *core_worker(void *arg) {
    core_arg_t *carg = (core_arg_t *)arg;
    sim_ctx_t *ctx = carg->ctx;
    int core_id = carg->core_id;

    printf("[THREAD core_worker %d] Started (tid=%lu)\n", core_id, (unsigned long)pthread_self());

    while (keep_running) {
        pcb_t *task = scheduler_next_task(&ctx->ready_queue);
        if (!task) {
            break; // shutdown sinalizado
        }

        uint32_t remaining = (task->time_ms > task->ellapsed_time_ms)
                             ? (task->time_ms - task->ellapsed_time_ms)
                             : 0;
        uint32_t slice = get_time_slice_ms(task);
        uint32_t run_ms = (remaining < slice) ? remaining : slice;
        task->slice_start_ms = now_ms();

        printf("[CORE %d] [SCHED %s] Dispatch PID=%d (prio=%d, remaining=%u ms, slice=%u ms) at t=%u ms\n",
               core_id, get_sched_algo_str(), task->pid, task->priority,
               remaining, run_ms, task->slice_start_ms);

        handle_pages(core_id, task, ctx->frame_table, &ctx->swap, ctx->threshold);

        /* Simula execucao no CPU em passos de TICKS_MS para responder rapidamente a SIGINT */
        uint32_t executed = 0;
        while (executed < run_ms && keep_running) {
            uint32_t step = (run_ms - executed < TICKS_MS) ? (run_ms - executed) : TICKS_MS;
            usleep(step * 1000);
            executed += step;
            task->ellapsed_time_ms += step;
        }

        if (!keep_running) {
            /* Devolve o PCB a command_queue para limpeza limpa no encerramento */
            enqueue_pcb_safe(&ctx->command_queue, task);
            break;
        }

        scheduler_complete_slice(core_id, now_ms(), &ctx->ready_queue,
                                 &ctx->command_queue, task, slice);
    }

    printf("[THREAD core_worker %d] Exiting\n", core_id);
    return NULL;
}

int main(int argc, char *argv[]) {
    sim_ctx_t ctx = {0};
    ctx.num_vpages = 16;
    ctx.num_pframes = 10;
    ctx.threshold = 3;
    ctx.num_cores = 1;

    setvbuf(stdout, NULL, _IOLBF, 0);

    int res = parse_args(argc, argv, &ctx.num_vpages, &ctx.num_pframes,
                         &ctx.threshold, &ctx.num_cores);
    if (res > 0) return EXIT_SUCCESS;
    if (res < 0) return EXIT_FAILURE;

    signal(SIGINT, handle_signal);
    signal(SIGTERM, handle_signal);
    /* Se uma app morrer a meio, write() no seu socket devolve EPIPE em vez de matar o simulador */
    signal(SIGPIPE, SIG_IGN);

    printf("OSSIM: cores=%d, scheduler=%s, eviction=%s, vpages=%d, pframes=%d, threshold=%d\n",
           ctx.num_cores, get_sched_algo_str(), get_eviction_algo_str(),
           ctx.num_vpages, ctx.num_pframes, ctx.threshold);

    if (queue_init(&ctx.command_queue) < 0 ||
        queue_init(&ctx.ready_queue) < 0 ||
        queue_init(&ctx.blocked_queue) < 0 ||
        vm_init() != 0) {
        fprintf(stderr, "Failed to initialize synchronization primitives\n");
        return EXIT_FAILURE;
    }

    ctx.frame_table = create_frame_table(ctx.num_pframes);
    if (ctx.frame_table == NULL) {
        fprintf(stderr, "Failed to create frame table\n");
        return EXIT_FAILURE;
    }

    ctx.server_fd = setup_server_socket(SOCKET_PATH);
    if (ctx.server_fd < 0) {
        fprintf(stderr, "Failed to set up server socket\n");
        destroy_frame_table(ctx.frame_table);
        return EXIT_FAILURE;
    }
    printf("Scheduler server listening on %s...\n", SOCKET_PATH);
    reset_time();

    /* Lancamento das threads: command_worker, block_worker e N core_workers */
    pthread_t cmd_thread;
    pthread_t blk_thread;
    pthread_t *core_threads = calloc((size_t)ctx.num_cores, sizeof(pthread_t));
    core_arg_t *core_args = calloc((size_t)ctx.num_cores, sizeof(core_arg_t));
    if (!core_threads || !core_args) {
        fprintf(stderr, "Failed to allocate thread structures\n");
        return EXIT_FAILURE;
    }

    if (pthread_create(&cmd_thread, NULL, command_worker, &ctx) != 0) {
        perror("pthread_create command_worker");
        return EXIT_FAILURE;
    }
    if (pthread_create(&blk_thread, NULL, block_worker, &ctx) != 0) {
        perror("pthread_create block_worker");
        return EXIT_FAILURE;
    }
    for (int i = 0; i < ctx.num_cores; i++) {
        core_args[i].ctx = &ctx;
        core_args[i].core_id = i;
        if (pthread_create(&core_threads[i], NULL, core_worker, &core_args[i]) != 0) {
            perror("pthread_create core_worker");
            return EXIT_FAILURE;
        }
    }

    /* Thread principal aguarda sinal de terminacao (SIGINT / SIGTERM) */
    while (keep_running) {
        usleep(TICKS_MS * 1000);
    }

    printf("\n[Signal] Stopping simulator (%d cores)...\n", ctx.num_cores);

    /* Acordar todas as threads bloqueadas em variaveis de condicao */
    queue_shutdown(&ctx.ready_queue);
    queue_shutdown(&ctx.blocked_queue);

    /* Aguardar terminacao ordenada de todas as threads */
    pthread_join(cmd_thread, NULL);
    pthread_join(blk_thread, NULL);
    for (int i = 0; i < ctx.num_cores; i++) {
        pthread_join(core_threads[i], NULL);
    }

    free(core_threads);
    free(core_args);

    printf("[Scheduler] Cleaning up and shutting down...\n");
    queue_cleanup_pcbs(&ctx.command_queue, ctx.frame_table, &ctx.swap);
    queue_cleanup_pcbs(&ctx.ready_queue, ctx.frame_table, &ctx.swap);
    queue_cleanup_pcbs(&ctx.blocked_queue, ctx.frame_table, &ctx.swap);

    queue_destroy(&ctx.command_queue);
    queue_destroy(&ctx.ready_queue);
    queue_destroy(&ctx.blocked_queue);
    vm_destroy();

    close(ctx.server_fd);
    unlink(SOCKET_PATH);
    destroy_frame_table(ctx.frame_table);
    destroy_swap(&ctx.swap);

    printf("[Scheduler] Shutdown complete.\n");
    return 0;
}