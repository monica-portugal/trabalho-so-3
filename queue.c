#include "queue.h"

#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>
#include <sys/errno.h>
#include <sys/socket.h>
#include <sys/un.h>

#include "debug.h"
#include "virtmem.h"

static uint32_t PID = 0;
static uint32_t start_time_ms = 0;

void reset_time(void) {
    start_time_ms = 0;
    start_time_ms = now_ms();
}

uint32_t now_ms(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return ((uint32_t)(uint64_t)ts.tv_sec * 1000
         + (uint64_t)ts.tv_nsec / 1000000) - start_time_ms;
}

int queue_init(queue_t *q) {
    if (!q) return -1;
    q->head = NULL;
    q->tail = NULL;
    q->size = 0;
    q->shutdown = 0;
    if (pthread_mutex_init(&q->mutex, NULL) != 0) {
        perror("pthread_mutex_init");
        return -1;
    }
    if (pthread_cond_init(&q->cond, NULL) != 0) {
        perror("pthread_cond_init");
        pthread_mutex_destroy(&q->mutex);
        return -1;
    }
    return 0;
}

void queue_destroy(queue_t *q) {
    if (!q) return;
    pthread_cond_destroy(&q->cond);
    pthread_mutex_destroy(&q->mutex);
}

void queue_shutdown(queue_t *q) {
    if (!q) return;
    pthread_mutex_lock(&q->mutex);
    q->shutdown = 1;
    pthread_cond_broadcast(&q->cond);
    pthread_mutex_unlock(&q->mutex);
}

void queue_cleanup_pcbs(queue_t *q, frame_table_t *frame_table, swap_hash_t *swap) {
    if (!q) return;
    pcb_t *pcb;
    while ((pcb = dequeue_pcb(q)) != NULL) {
        if (frame_table && swap) {
            free_pages(frame_table, swap, pcb);
        }
        free(pcb->page_table.ptes);
        close(pcb->sockfd);
        free(pcb);
    }
}

pcb_t *new_pcb(int32_t pid, uint32_t sockfd, uint32_t time_ms, int num_vpages) {
    pcb_t *new_task = malloc(sizeof(pcb_t));
    if (!new_task) return NULL;

    new_task->pid = pid;
    new_task->status = TASK_COMMAND;
    new_task->slice_start_ms = 0;
    new_task->sockfd = sockfd;
    new_task->time_ms = time_ms;
    new_task->ellapsed_time_ms = 0;
    new_task->last_update_time_ms = 0;
    new_task->priority = 0;
    new_task->last_boost_ms = now_ms();

    new_task->requested_pages.count = 0;
    for (int i = 0; i < MAX_PAGES; i++) new_task->requested_pages.ids[i] = 0;

    int pages = (num_vpages > 0) ? num_vpages : MAX_PAGES;
    if (create_page_table(&new_task->page_table, pages) < 0) {
        free(new_task);
        return NULL;
    }
    return new_task;
}

int enqueue_pcb(queue_t *q, pcb_t *task) {
    queue_elem_t *elem = malloc(sizeof(queue_elem_t));
    if (!elem) return 0;

    elem->pcb = task;
    elem->next = NULL;

    if (q->tail) {
        q->tail->next = elem;
    } else {
        q->head = elem;
    }
    q->tail = elem;
    q->size++;
    return 1;
}

pcb_t *dequeue_pcb(queue_t *q) {
    if (!q || !q->head) return NULL;

    queue_elem_t *node = q->head;
    pcb_t *task = node->pcb;

    q->head = node->next;
    if (!q->head)
        q->tail = NULL;

    free(node);
    q->size--;
    return task;
}

queue_elem_t *remove_queue_elem(queue_t *q, queue_elem_t *elem) {
    queue_elem_t *it = q->head;
    queue_elem_t *prev = NULL;
    while (it != NULL) {
        if (it == elem) {
            if (prev) {
                prev->next = it->next;
            } else {
                q->head = it->next;
            }
            if (it == q->tail) {
                q->tail = prev;
            }
            q->size--;
            return it;
        }
        prev = it;
        it = it->next;
    }
    printf("Queue element not found in queue\n");
    return NULL;
}

int enqueue_pcb_safe(queue_t *q, pcb_t *task) {
    if (!q || !task) return 0;
    pthread_mutex_lock(&q->mutex);
    int res = enqueue_pcb(q, task);
    if (res) {
        pthread_cond_signal(&q->cond);
    }
    pthread_mutex_unlock(&q->mutex);
    return res;
}

pcb_t *dequeue_pcb_wait(queue_t *q) {
    if (!q) return NULL;
    pthread_mutex_lock(&q->mutex);
    while (q->size == 0 && !q->shutdown) {
        pthread_cond_wait(&q->cond, &q->mutex);
    }
    if (q->shutdown || q->size == 0) {
        pthread_mutex_unlock(&q->mutex);
        return NULL;
    }
    pcb_t *task = dequeue_pcb(q);
    pthread_mutex_unlock(&q->mutex);
    return task;
}

pcb_t *dequeue_pcb_mlfq_wait(queue_t *q, uint32_t boost_period_ms) {
    if (!q) return NULL;
    pthread_mutex_lock(&q->mutex);
    while (q->size == 0 && !q->shutdown) {
        pthread_cond_wait(&q->cond, &q->mutex);
    }
    if (q->shutdown || q->size == 0) {
        pthread_mutex_unlock(&q->mutex);
        return NULL;
    }

    uint32_t now = now_ms();

    /* Priority boost periodico para evitar starvation em MLFQ */
    for (queue_elem_t *it = q->head; it != NULL; it = it->next) {
        pcb_t *p = it->pcb;
        if (boost_period_ms > 0 && (now - p->last_boost_ms) >= boost_period_ms) {
            if (p->priority > 0) {
                printf("[SCHED MLFQ] Priority boost PID=%d (prio %d -> 0) at t=%u ms\n",
                       p->pid, p->priority, now);
                p->priority = 0;
            }
            p->last_boost_ms = now;
        }
    }

    /* Seleciona o primeiro PCB com maior prioridade (menor numero de nivel) */
    queue_elem_t *best = q->head;
    for (queue_elem_t *it = q->head->next; it != NULL; it = it->next) {
        if (it->pcb->priority < best->pcb->priority) {
            best = it;
            if (best->pcb->priority == 0) break;
        }
    }

    pcb_t *task = best->pcb;
    remove_queue_elem(q, best);
    free(best);
    pthread_mutex_unlock(&q->mutex);
    return task;
}

/**
 * @brief Set up the server socket for the scheduler.
 */
int setup_server_socket(const char *socket_path) {
    int server_fd;
    struct sockaddr_un addr;

    unlink(socket_path);

    if ((server_fd = socket(AF_UNIX, SOCK_STREAM, 0)) < 0) {
        perror("socket");
        return -1;
    }

    memset(&addr, 0, sizeof(struct sockaddr_un));
    addr.sun_family = AF_UNIX;
    strncpy(addr.sun_path, socket_path, sizeof(addr.sun_path) - 1);

    if (bind(server_fd, (struct sockaddr *) &addr, sizeof(struct sockaddr_un)) < 0) {
        perror("bind");
        close(server_fd);
        return -1;
    }

    if (listen(server_fd, MAX_CLIENTS) < 0) {
        perror("listen");
        close(server_fd);
        return -1;
    }

    int flags = fcntl(server_fd, F_GETFL, 0);
    if (flags != -1) {
        if (fcntl(server_fd, F_SETFL, flags | O_NONBLOCK) == -1) {
            perror("fcntl: set non-blocking");
        }
    }
    return server_fd;
}

/**
 * Loop until full message arrives, 0 if no data (non-blocking), -1 on error / close.
 */
ssize_t receive_msg(int sockfd, void *msg, ssize_t msg_len) {
    ssize_t want = msg_len;
    ssize_t off = 0;

    while (off < want) {
        ssize_t n = read(sockfd, ((char*)msg) + off, want - off);
        if (n > 0) {
            off += n;
            if (off == want) return off;
        }
        if (n == 0)  return -1; // peer closed
        if (n < 0) {
            if (errno == EINTR) continue;
            if (errno == EAGAIN || errno == EWOULDBLOCK) return 0;
            perror("read");
            return -1;
        }
    }
    return off;
}

/**
 * @brief Accept new client connections and service the COMMAND queue (thread-safe).
 *
 * Para evitar qualquer risco de deadlock (sem manter dois locks em simultaneo),
 * os elementos da command_queue sao retirados para uma lista local sob mutex,
 * processados fora do lock, e os que ainda aguardam mensagens sao devolvidos.
 */
void check_new_commands(queue_t *command_queue, queue_t *blocked_queue, queue_t *ready_queue,
                        int server_fd, uint32_t current_time_ms,
                        frame_table_t *frame_table, swap_hash_t *swap, int num_vpages)
{
    // 1. Aceitar novas ligacoes de clientes
    int client_fd;
    do {
        client_fd = accept(server_fd, NULL, NULL);
        if (client_fd < 0) {
            if (errno == EMFILE || errno == ENFILE) {
                perror("accept: too many fds");
                break;
            }
            if (errno == EINTR)        continue;
            if (errno == ECONNABORTED) continue;
            if ((errno != EAGAIN) && (errno != EWOULDBLOCK)) {
                perror("accept");
            }
            break;
        }
        int flags = fcntl(client_fd, F_GETFL, 0);
        if (flags != -1) {
            if (fcntl(client_fd, F_SETFL, flags | O_NONBLOCK) == -1) {
                perror("fcntl: set non-blocking");
            }
        }
        int fdflags = fcntl(client_fd, F_GETFD, 0);
        if (fdflags != -1) {
            fcntl(client_fd, F_SETFD, fdflags | FD_CLOEXEC);
        }

        DBG("[Scheduler] New client connected: fd=%d", client_fd);

        pcb_t *pcb = new_pcb(++PID, client_fd, 0, num_vpages);
        if (pcb) {
            enqueue_pcb_safe(command_queue, pcb);
        } else {
            close(client_fd);
        }
    } while (client_fd > 0);

    // 2. Retirar lista atual da command_queue sob mutex
    pthread_mutex_lock(&command_queue->mutex);
    queue_elem_t *local_head = command_queue->head;
    command_queue->head = NULL;
    command_queue->tail = NULL;
    command_queue->size = 0;
    pthread_mutex_unlock(&command_queue->mutex);

    // 3. Processar cada PCB fora do lock da command_queue
    queue_elem_t *keep_head = NULL;
    queue_elem_t *keep_tail = NULL;
    ssize_t keep_count = 0;

    queue_elem_t *elem = local_head;
    while (elem != NULL) {
        queue_elem_t *next = elem->next;
        elem->next = NULL;
        pcb_t *current_pcb = elem->pcb;
        msg_t msg;

        ssize_t n = receive_msg(current_pcb->sockfd, &msg, sizeof(msg_t));
        if (n == 0) {
            // Ainda sem mensagem: volta para a command_queue
            if (keep_tail) keep_tail->next = elem;
            else keep_head = elem;
            keep_tail = elem;
            keep_count++;
            elem = next;
            continue;
        }

        if (n < 0) {
            DBG("Connection closed by client (fd=%d)", current_pcb->sockfd);
            free_pages(frame_table, swap, current_pcb);
            free(current_pcb->page_table.ptes);
            close(current_pcb->sockfd);
            free(current_pcb);
            free(elem);
            elem = next;
            continue;
        }

        if (msg.request == PROCESS_REQUEST_RUN) {
            current_pcb->pid = msg.pid;
            current_pcb->time_ms = msg.time_ms;
            current_pcb->ellapsed_time_ms = 0;
            current_pcb->status = TASK_RUNNING;
            current_pcb->requested_pages = msg.pages;

            // Enviar ACK ANTES de colocar na ready_queue para garantir ordem ACK -> DONE
            msg_t ack_msg = {
                .pid = current_pcb->pid,
                .request = PROCESS_REQUEST_ACK,
                .time_ms = current_time_ms
            };
            if (write(current_pcb->sockfd, &ack_msg, sizeof(msg_t)) != sizeof(msg_t)) {
                perror("write");
            }

            printf("[COMMAND_WORKER] PID=%d RUN (%u ms, %u pages) -> ready_queue at t=%u ms\n",
                   current_pcb->pid, current_pcb->time_ms, current_pcb->requested_pages.count, current_time_ms);
            enqueue_pcb_safe(ready_queue, current_pcb);
            free(elem);

        } else if (msg.request == PROCESS_REQUEST_BLOCK) {
            current_pcb->pid = msg.pid;
            current_pcb->time_ms = msg.time_ms;
            current_pcb->status = TASK_BLOCKED;
            current_pcb->last_update_time_ms = current_time_ms;

            // Enviar ACK ANTES de colocar na blocked_queue para garantir ordem ACK -> DONE
            msg_t ack_msg = {
                .pid = current_pcb->pid,
                .request = PROCESS_REQUEST_ACK,
                .time_ms = current_time_ms
            };
            if (write(current_pcb->sockfd, &ack_msg, sizeof(msg_t)) != sizeof(msg_t)) {
                perror("write");
            }

            printf("[COMMAND_WORKER] PID=%d BLOCK (%u ms) -> blocked_queue at t=%u ms\n",
                   current_pcb->pid, current_pcb->time_ms, current_time_ms);
            enqueue_pcb_safe(blocked_queue, current_pcb);
            free(elem);

        } else {
            printf("Unexpected message received from client\n");
            if (keep_tail) keep_tail->next = elem;
            else keep_head = elem;
            keep_tail = elem;
            keep_count++;
        }

        elem = next;
    }

    // 4. Devolver os PCBs que ainda aguardam comandos a command_queue
    if (keep_head != NULL) {
        pthread_mutex_lock(&command_queue->mutex);
        if (command_queue->tail) {
            command_queue->tail->next = keep_head;
        } else {
            command_queue->head = keep_head;
        }
        command_queue->tail = keep_tail;
        command_queue->size += keep_count;
        pthread_mutex_unlock(&command_queue->mutex);
    }
}

/**
 * @brief Advance PCBs in the BLOCKED queue and release the ones whose I/O is done (thread-safe).
 *
 * Atualiza os temporizadores sob o lock da blocked_queue, extrai os PCBs concluidos
 * para uma lista local e, fora do lock, envia DONE e coloca-os na command_queue.
 */
void check_blocked_queue(queue_t *blocked_queue, queue_t *command_queue, uint32_t current_time_ms) {
    queue_elem_t *done_head = NULL;
    queue_elem_t *done_tail = NULL;

    pthread_mutex_lock(&blocked_queue->mutex);
    queue_elem_t *elem = blocked_queue->head;
    while (elem != NULL) {
        queue_elem_t *next = elem->next;
        pcb_t *pcb = elem->pcb;

        if (pcb->time_ms > TICKS_MS) {
            pcb->time_ms -= TICKS_MS;
        } else {
            pcb->time_ms = 0;
        }
        pcb->last_update_time_ms = current_time_ms;

        if (pcb->time_ms == 0) {
            remove_queue_elem(blocked_queue, elem);
            elem->next = NULL;
            if (done_tail) done_tail->next = elem;
            else done_head = elem;
            done_tail = elem;
        }
        elem = next;
    }
    pthread_mutex_unlock(&blocked_queue->mutex);

    /* Enviar DONE e mover para command_queue fora do lock da blocked_queue */
    elem = done_head;
    while (elem != NULL) {
        queue_elem_t *next = elem->next;
        pcb_t *pcb = elem->pcb;

        msg_t msg = {
            .pid = pcb->pid,
            .request = PROCESS_REQUEST_DONE,
            .time_ms = current_time_ms
        };
        if (write(pcb->sockfd, &msg, sizeof(msg_t)) != sizeof(msg_t)) {
            perror("write");
        }
        pcb->status = TASK_COMMAND;
        pcb->last_update_time_ms = current_time_ms;

        printf("[BLOCK_WORKER] PID=%d I/O finished -> command_queue at t=%u ms\n",
               pcb->pid, current_time_ms);
        enqueue_pcb_safe(command_queue, pcb);

        free(elem);
        elem = next;
    }
}