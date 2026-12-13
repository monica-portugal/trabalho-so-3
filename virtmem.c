//
// Subsistema de memoria virtual (thread-safe — Trabalho 3).
//

#include "virtmem_types.h"
#include "virtmem.h"

#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <stdint.h>
#include <string.h>
#include <strings.h>
#include <time.h>

#include "queue.h"

const char *eviction_algo_str[] = { "FIFO", "RANDOM", "LRU", "NRU", "CLOCK", NULL };

static eviction_algo_en eviction_algo = FIFO;

/* Mutex global que garante exclusao mutua sobre frame_table, swap, contadores e relogio LRU */
static pthread_mutex_t vm_mutex = PTHREAD_MUTEX_INITIALIZER;

static int npageacc = 0;
static int npagefaults = 0;
static int nswapin = 0;
static int nswapout = 0;

/* Relogio monotonico para desempatar acessos ocorridos no mesmo milissegundo */
static uint32_t last_access_clock = 0;

static uint32_t next_access_timestamp(uint32_t current_time_ms) {
    if (current_time_ms <= last_access_clock) {
        last_access_clock++;
    } else {
        last_access_clock = current_time_ms;
    }
    return last_access_clock;
}

int vm_init(void) {
    return pthread_mutex_init(&vm_mutex, NULL);
}

void vm_destroy(void) {
    pthread_mutex_destroy(&vm_mutex);
}

int set_eviction_algo(const char *ev_str) {
    for (int i = 0; eviction_algo_str[i] != NULL; i++) {
        if (strcasecmp(eviction_algo_str[i], ev_str) == 0) {
            eviction_algo = (eviction_algo_en) i;
            return eviction_algo;
        }
    }
    return -1;
}

const char *get_eviction_algo_str(void) {
    return eviction_algo_str[eviction_algo];
}

eviction_algo_en get_eviction_algo(void) {
    return eviction_algo;
}

/* ------------------------------------------------------------------ */
/* Criacao e destruicao de estruturas                                 */
/* ------------------------------------------------------------------ */

frame_table_t *create_frame_table(int num_pframes) {
    if (num_pframes <= 0) {
        printf("create_frame_table: invalid num_pframes=%d\n", num_pframes);
        return NULL;
    }

    frame_table_t *ft = malloc(sizeof(frame_table_t));
    if (!ft) {
        printf("Cannot allocate memory for frame table\n");
        return NULL;
    }

    ft->frames = calloc((size_t)num_pframes, sizeof(frame_desc_t));
    if (!ft->frames) {
        printf("Cannot allocate memory for frame descriptors\n");
        free(ft);
        return NULL;
    }
    ft->num_pframes = num_pframes;
    for (int i = 0; i < num_pframes; ++i) {
        ft->frames[i].pid = -1;
        ft->frames[i].pte = NULL;
        ft->frames[i].vpn = 0;
    }

    if (init_free_stack(&ft->free_stack, num_pframes) < 0) {
        free(ft->frames);
        free(ft);
        return NULL;
    }
    if (init_eviction_arr(&ft->eviction_order, num_pframes) < 0) {
        printf("Cannot allocate memory for eviction order\n");
        free(ft->free_stack.ids);
        free(ft->frames);
        free(ft);
        return NULL;
    }
    return ft;
}

void destroy_frame_table(frame_table_t *ft) {
    if (!ft) return;
    free(ft->eviction_order.ids);
    free(ft->free_stack.ids);
    free(ft->frames);
    free(ft);
}

int create_page_table(page_table_t *pt, int num_vpages) {
    if (pt == NULL || num_vpages <= 0) {
        printf("Invalid page table\n");
        return -1;
    }
    pt->ptes = malloc((size_t)num_vpages * sizeof(pte_t));
    if (pt->ptes == NULL) {
        printf("Cannot allocate memory for page table\n");
        return -1;
    }
    pt->nvalid = (uint32_t)num_vpages;
    for (int i = 0; i < num_vpages; ++i) {
        pt->ptes[i].pfn = INVALID_PFN;
        pt->ptes[i].present = 0;
        pt->ptes[i].referenced = 0;
        pt->ptes[i].dirty = 0;
        pt->ptes[i].last_accessed = 0;
    }
    return 0;
}

int is_active(pte_t *page) {
    return page != NULL && page->present;
}

int is_valid(pte_t *page) {
    return page != NULL && page->pfn != INVALID_PFN;
}

pte_t *find_page(page_table_t *pt, int32_t vpn) {
    if (pt == NULL || vpn <= 0 || (uint32_t)vpn > pt->nvalid) {
        return NULL;
    }
    return &pt->ptes[vpn - 1];
}

/* ------------------------------------------------------------------ */
/* Pilha de frames livres                                             */
/* ------------------------------------------------------------------ */

int init_free_stack(free_stack_t *stack, int num_pframes) {
    if (stack == NULL || num_pframes <= 0) {
        printf("Invalid free stack\n");
        return -1;
    }
    stack->ids = malloc((size_t)num_pframes * sizeof(uint32_t));
    if (stack->ids == NULL) {
        printf("Cannot allocate memory for free stack\n");
        return -1;
    }
    stack->top = num_pframes - 1;
    stack->max_size = num_pframes;
    for (int i = 0; i < num_pframes; ++i) stack->ids[i] = (uint32_t)i;
    return 0;
}

int push_free_frame(free_stack_t *stack, int pfn) {
    if (stack == NULL || pfn < 0 || stack->top >= (stack->max_size - 1)) {
        return 0;
    }
    stack->ids[++(stack->top)] = (uint32_t)pfn;
    return 1;
}

// FIFO na pratica: devolve o elemento mais antigo (fundo) e faz shift.
int pop_free_frame(free_stack_t *stack) {
    if (stack == NULL || stack->top < 0) return INVALID_PFN;
    int pfn = (int)stack->ids[0];
    for (int i = 1; i <= stack->top; ++i) stack->ids[i - 1] = stack->ids[i];
    stack->top--;
    return pfn;
}

/* ------------------------------------------------------------------ */
/* Swap (backing store)                                               */
/* ------------------------------------------------------------------ */

int swap_out(swap_hash_t *swap, frame_desc_t *fd) {
    pte_t *pte = fd->pte;
    uint64_t page_key = (((uint64_t)(uint32_t)fd->pid) << 32) | ((uint64_t)fd->vpn);

    swapped_page_t *existing = NULL;
    HASH_FIND(hh, swap->pages, &page_key, sizeof(uint64_t), existing);
    if (existing) {
        existing->dirty = pte->dirty;
        existing->last_accessed = pte->last_accessed;
        nswapout++;
        return 0;
    }

    swapped_page_t *swapped_page = malloc(sizeof(swapped_page_t));
    if (!swapped_page) {
        printf("Cannot allocate memory for swapped page\n");
        return -1;
    }
    swapped_page->page_id = page_key;
    swapped_page->dirty = pte->dirty;
    swapped_page->last_accessed = pte->last_accessed;
    HASH_ADD(hh, swap->pages, page_id, sizeof(uint64_t), swapped_page);
    swap->num_swapped += 1;
    nswapout++;
    return 0;
}

void destroy_swap(swap_hash_t *swap) {
    if (swap == NULL) return;
    swapped_page_t *swapped_page, *tmp;
    HASH_ITER(hh, swap->pages, swapped_page, tmp) {
        HASH_DEL(swap->pages, swapped_page);
        free(swapped_page);
    }
    swap->num_swapped = 0;
}

int swap_in(swap_hash_t *swap, frame_desc_t *fd) {
    pte_t *pte = fd->pte;
    uint64_t page_key = (((uint64_t)(uint32_t)fd->pid) << 32) | ((uint64_t)fd->vpn);
    swapped_page_t *swapped_page = NULL;
    HASH_FIND(hh, swap->pages, &page_key, sizeof(uint64_t), swapped_page);
    if (!swapped_page) {
        printf("vpn %d of process %d not found in swap\n", fd->vpn, fd->pid);
        return -1;
    }
    pte->dirty = 0;
    pte->last_accessed = swapped_page->last_accessed;
    nswapin++;
    return 0;
}

/* ------------------------------------------------------------------ */
/* Pedido e eviccao de paginas (helpers internos sob vm_mutex)        */
/* ------------------------------------------------------------------ */

static pte_t *page_request_unlocked(pcb_t *pcb, frame_table_t *frame_table, swap_hash_t *swap, int vpn) {
    uint32_t access_ts = next_access_timestamp(now_ms());
    npageacc++;

    pte_t *pte = find_page(&pcb->page_table, vpn);
    if (pte == NULL) {
        printf("ERROR: invalid vpn %d for process %d\n", vpn, pcb->pid);
        return NULL;
    }

    if (is_active(pte)) {                       // page hit
        pte->last_accessed = access_ts;
        update_eviction_array(&frame_table->eviction_order, pte->pfn, access_ts);
        return pte;
    }

    npagefaults++;

    if (is_valid(pte)) {                        // esta em swap
        int32_t next_pfn = pop_free_frame(&frame_table->free_stack);
        if (next_pfn == INVALID_PFN) {
            printf("ERROR: no free pframe to swap in vpn %d of process %d\n", vpn, pcb->pid);
            return NULL;
        }
        frame_desc_t *fd = &frame_table->frames[next_pfn];
        fd->pte = pte;
        fd->pid = pcb->pid;
        fd->vpn = (uint32_t)vpn;
        if (swap_in(swap, fd) < 0) {
            printf("WARNING: swap-in failed for vpn %d of process %d\n", vpn, pcb->pid);
        }
        pte->pfn = next_pfn;
        pte->last_accessed = access_ts;
        update_eviction_array(&frame_table->eviction_order, next_pfn, access_ts);
        return pte;
    }

    // Pagina nunca alocada -> alocar frame livre
    int32_t next_pfn = pop_free_frame(&frame_table->free_stack);
    if (next_pfn == INVALID_PFN) {
        printf("ERROR: no free pframe to allocate vpn %d of process %d\n", vpn, pcb->pid);
        return NULL;
    }
    frame_desc_t *fd = &frame_table->frames[next_pfn];
    pte->pfn = next_pfn;
    fd->pte = pte;
    fd->pid = pcb->pid;
    fd->vpn = (uint32_t)vpn;
    fd->pte->dirty = 1;                          // paginas novas nascem "dirty"
    pte->last_accessed = access_ts;
    update_eviction_array(&frame_table->eviction_order, next_pfn, access_ts);
    return pte;
}

static int page_eviction_unlocked(int core_id, frame_table_t *frame_table,
                                  swap_hash_t *swap, int32_t min_pages_threshold) {
    while (frame_table->free_stack.top + 1 < min_pages_threshold) {
        int evict_pfn = evict_frame(frame_table);
        if (evict_pfn == INVALID_PFN) {
            printf("No pframe to evict!\n");
            return -1;
        }
        frame_desc_t *fd = &frame_table->frames[evict_pfn];
        pte_t *pte = fd->pte;
        if (!pte) {
            printf("pfn %d has no valid vpn to evict!\n", evict_pfn);
            continue;
        }
        printf("[CORE %d] [EVICT %s] pfn=%d pid=%d vpn=%u dirty=%d ref=%d last_acc=%u (free_before=%d/%d)\n",
               core_id, get_eviction_algo_str(), evict_pfn, fd->pid, fd->vpn,
               pte->dirty, pte->referenced, pte->last_accessed,
               frame_table->free_stack.top + 1, frame_table->num_pframes);

        pte->present = 0;
        pte->referenced = 0;
        if (pte->dirty) {
            if (swap_out(swap, fd) < 0) {
                printf("Failed to swap out vpn %d of process %d\n", fd->vpn, fd->pid);
            }
        }
        fd->pte = NULL;
        fd->pid = -1;
        fd->vpn = 0;
        push_free_frame(&frame_table->free_stack, evict_pfn);
    }
    return 0;
}

void vm_access_page(int core_id, pcb_t *task, frame_table_t *frame_table,
                    swap_hash_t *swap, int threshold, int vpn, int is_write) {
    pthread_mutex_lock(&vm_mutex);
    /* So se liberta espaco quando o acesso vai ser um page fault: um hit nunca causa eviccao */
    if (!is_active(find_page(&task->page_table, vpn))) {
        page_eviction_unlocked(core_id, frame_table, swap, threshold);
    }
    pte_t *pte = page_request_unlocked(task, frame_table, swap, vpn);
    if (pte) {
        pte->present = 1;
        pte->referenced = 1;
        if (is_write) pte->dirty = 1;
    }
    pthread_mutex_unlock(&vm_mutex);
}

int page_eviction(frame_table_t *frame_table, swap_hash_t *swap, int32_t min_pages_threshold) {
    pthread_mutex_lock(&vm_mutex);
    int res = page_eviction_unlocked(-1, frame_table, swap, min_pages_threshold);
    pthread_mutex_unlock(&vm_mutex);
    return res;
}

pte_t *page_request(pcb_t *pcb, frame_table_t *frame_table, swap_hash_t *swap, int vpn) {
    pthread_mutex_lock(&vm_mutex);
    pte_t *pte = page_request_unlocked(pcb, frame_table, swap, vpn);
    pthread_mutex_unlock(&vm_mutex);
    return pte;
}

/* ------------------------------------------------------------------ */
/* Libertacao de paginas quando o processo termina                    */
/* ------------------------------------------------------------------ */

int free_frames_from_memory(frame_table_t *frame_table, int32_t pid) {
    int count = 0;
    for (int i = 0; i < frame_table->num_pframes; i++) {
        frame_desc_t *fd = &frame_table->frames[i];
        if (fd->pid == pid) {
            push_free_frame(&frame_table->free_stack, i);
            remove_from_eviction_array(&frame_table->eviction_order, i);
            if (fd->pte) fd->pte->pfn = INVALID_PFN;
            fd->pte = NULL;
            fd->pid = -1;
            fd->vpn = 0;
            count++;
        }
    }
    return count;
}

int swap_del(swap_hash_t *swap, int32_t pid, int32_t vpn) {
    uint64_t page_key = (((uint64_t)(uint32_t)pid) << 32) | ((uint64_t)(uint32_t)vpn);
    swapped_page_t *swapped_page = NULL;
    HASH_FIND(hh, swap->pages, &page_key, sizeof(uint64_t), swapped_page);
    if (!swapped_page) return 0;
    HASH_DEL(swap->pages, swapped_page);
    free(swapped_page);
    swap->num_swapped -= 1;
    return 1;
}

int free_frames_from_swap(swap_hash_t *swap, int32_t pid, int32_t pages) {
    int count = 0;
    for (int i = 0; i < pages; i++) {
        count += swap_del(swap, pid, i + 1);
    }
    return count;
}

void free_pages(frame_table_t *frame_table, swap_hash_t *swap, pcb_t *pcb) {
    pthread_mutex_lock(&vm_mutex);
    int mem = free_frames_from_memory(frame_table, pcb->pid);
    int sw  = free_frames_from_swap(swap, pcb->pid, (int32_t)pcb->page_table.nvalid);
    for (uint32_t i = 0; i < pcb->page_table.nvalid; i++) {
        pcb->page_table.ptes[i].pfn = INVALID_PFN;
        pcb->page_table.ptes[i].present = 0;
    }
    printf("Process %d terminated: freed %d pframes from RAM, %d vpages from swap\n", pcb->pid, mem, sw);
    printf("%s stats: accesses=%d faults=%d swap-in=%d swap-out=%d fault-rate=%.3f\n",
           get_eviction_algo_str(), npageacc, npagefaults, nswapin, nswapout,
           npageacc ? (float)npagefaults / (float)npageacc : 0.0f);
    pthread_mutex_unlock(&vm_mutex);
}

/* ------------------------------------------------------------------ */
/* Estrutura de ordem de eviccao                                      */
/* ------------------------------------------------------------------ */

int init_eviction_arr(array_t *array, int num_pframes) {
    if (array == NULL || num_pframes <= 0) return -1;
    array->ids = malloc((size_t)num_pframes * sizeof(array_elem_t));
    if (array->ids == NULL) {
        printf("Cannot allocate memory for eviction array\n");
        return -1;
    }
    array->top = -1;
    array->max_size = num_pframes;
    array->last_index = 0;
    srand((unsigned)time(NULL));   // usado pelo RANDOM
    return 0;
}

static void remove_eviction_index(array_t *arr, int idx) {
    for (int i = idx + 1; i <= arr->top; ++i) {
        arr->ids[i - 1] = arr->ids[i];
    }
    arr->top--;
    /* O ponteiro do relogio continua a apontar para o mesmo elemento apos o shift */
    if (idx < arr->last_index) {
        arr->last_index--;
    }
    if (arr->top < 0 || arr->last_index > arr->top) {
        arr->last_index = 0;
    }
}

/*
 * CLOCK classico: a vitima nao sai do anel; o seu slot fica vazio (CLOCK_HOLE)
 * e a proxima pagina carregada ocupa esse mesmo slot, avancando o ponteiro.
 */
#define CLOCK_HOLE UINT32_MAX

static int clock_has_pages(const array_t *arr) {
    for (int i = 0; i <= arr->top; ++i) {
        if (arr->ids[i].pfn != CLOCK_HOLE) return 1;
    }
    return 0;
}

/* Procura um slot vazio a partir do ponteiro do relogio; devolve -1 se nao houver */
static int clock_find_hole(const array_t *arr) {
    int n = arr->top + 1;
    if (n <= 0) return -1;
    int start = (arr->last_index >= 0 && arr->last_index < n) ? arr->last_index : 0;
    for (int k = 0; k < n; ++k) {
        int i = (start + k) % n;
        if (arr->ids[i].pfn == CLOCK_HOLE) return i;
    }
    return -1;
}

int32_t fifo_eviction(array_t *fifo) {
    if (fifo == NULL || fifo->top < 0) return INVALID_PFN;
    int32_t pfn = (int32_t)fifo->ids[0].pfn;
    remove_eviction_index(fifo, 0);
    return pfn;
}

int32_t random_eviction(array_t *arr) {
    if (arr == NULL || arr->top < 0) return INVALID_PFN;
    int idx = rand() % (arr->top + 1);
    int32_t pfn = (int32_t)arr->ids[idx].pfn;
    remove_eviction_index(arr, idx);
    return pfn;
}

int32_t lru_eviction(array_t *arr) {
    if (arr == NULL || arr->top < 0) return INVALID_PFN;
    int min_idx = 0;
    uint32_t min_time = arr->ids[0].last_accessed;
    for (int i = 1; i <= arr->top; ++i) {
        if (arr->ids[i].last_accessed < min_time) {
            min_time = arr->ids[i].last_accessed;
            min_idx = i;
        }
    }
    int32_t pfn = (int32_t)arr->ids[min_idx].pfn;
    remove_eviction_index(arr, min_idx);
    return pfn;
}

int32_t nru_eviction(frame_table_t *ft) {
    if (ft == NULL || ft->eviction_order.top < 0) return INVALID_PFN;
    array_t *arr = &ft->eviction_order;

    int best_idx = 0;
    int best_class = 4;

    for (int i = 0; i <= arr->top; ++i) {
        uint32_t pfn = arr->ids[i].pfn;
        pte_t *pte = ft->frames[pfn].pte;
        int r = arr->ids[i].use_bit ? 1 : 0;
        int d = (pte && pte->dirty) ? 1 : 0;
        int cls = (r << 1) | d;

        if (cls < best_class) {
            best_class = cls;
            best_idx = i;
            if (best_class == 0) break;
        }
    }

    int32_t pfn = (int32_t)arr->ids[best_idx].pfn;
    remove_eviction_index(arr, best_idx);
    return pfn;
}

int32_t clock_eviction(array_t *arr) {
    if (arr == NULL || arr->top < 0 || !clock_has_pages(arr)) return INVALID_PFN;
    if (arr->last_index < 0 || arr->last_index > arr->top) {
        arr->last_index = 0;
    }

    while (1) {
        array_elem_t *e = &arr->ids[arr->last_index];
        if (e->pfn == CLOCK_HOLE || e->use_bit == 1) {
            e->use_bit = 0;
            arr->last_index = (arr->last_index + 1) % (arr->top + 1);
        } else {
            int32_t pfn = (int32_t)e->pfn;
            e->pfn = CLOCK_HOLE;          // o slot fica a espera da proxima pagina
            return pfn;
        }
    }
}

void reset_referenced_bits(frame_table_t *frame_table) {
    if (!frame_table) return;
    pthread_mutex_lock(&vm_mutex);
    array_t *arr = &frame_table->eviction_order;
    for (int i = 0; i <= arr->top; ++i) {
        arr->ids[i].use_bit = 0;
        uint32_t pfn = arr->ids[i].pfn;
        if (pfn < (uint32_t)frame_table->num_pframes && frame_table->frames[pfn].pte) {
            frame_table->frames[pfn].pte->referenced = 0;
        }
    }
    pthread_mutex_unlock(&vm_mutex);
}

int update_eviction_array(array_t *eviction_arr, int pfn, uint32_t current_time_ms) {
    if (eviction_arr == NULL || pfn < 0) return 0;

    /* Pagina ja presente na estrutura: acesso (hit) */
    for (int i = 0; i <= eviction_arr->top; i++) {
        if (eviction_arr->ids[i].pfn == (uint32_t)pfn) {
            eviction_arr->ids[i].last_accessed = current_time_ms;
            eviction_arr->ids[i].use_bit = 1;
            return 1;
        }
    }

    /* CLOCK: a pagina nova ocupa o slot deixado pela vitima e o ponteiro avanca */
    if (eviction_algo == CLOCK) {
        int hole = clock_find_hole(eviction_arr);
        if (hole >= 0) {
            eviction_arr->ids[hole].pfn           = (uint32_t)pfn;
            eviction_arr->ids[hole].last_accessed = current_time_ms;
            eviction_arr->ids[hole].use_bit       = 1;
            eviction_arr->last_index = (hole + 1) % (eviction_arr->top + 1);
            return 1;
        }
    }

    if (eviction_arr->top >= (eviction_arr->max_size - 1)) return 0;
    eviction_arr->top++;
    eviction_arr->ids[eviction_arr->top].pfn           = (uint32_t)pfn;
    eviction_arr->ids[eviction_arr->top].last_accessed = current_time_ms;
    eviction_arr->ids[eviction_arr->top].use_bit       = 1;
    return 1;
}

void remove_from_eviction_array(array_t *eviction_arr, int pfn) {
    if (eviction_arr == NULL) return;
    for (int i = 0; i <= eviction_arr->top; i++) {
        if (eviction_arr->ids[i].pfn == (uint32_t)pfn) {
            remove_eviction_index(eviction_arr, i);
            return;
        }
    }
}

int evict(array_t *eviction_arr) {
    switch (eviction_algo) {
        case FIFO:
            return fifo_eviction(eviction_arr);
        case RANDOM:
            return random_eviction(eviction_arr);
        case LRU:
            return lru_eviction(eviction_arr);
        case CLOCK:
            return clock_eviction(eviction_arr);
        default:
            printf("Eviction algorithm '%s' requires frame table\n", get_eviction_algo_str());
            return INVALID_PFN;
    }
}

static int32_t clock_eviction_ft(frame_table_t *ft) {
    if (ft == NULL || ft->eviction_order.top < 0) return INVALID_PFN;
    array_t *arr = &ft->eviction_order;
    if (!clock_has_pages(arr)) return INVALID_PFN;
    if (arr->last_index < 0 || arr->last_index > arr->top) {
        arr->last_index = 0;
    }

    while (1) {
        array_elem_t *e = &arr->ids[arr->last_index];
        uint32_t pfn = e->pfn;
        if (pfn == CLOCK_HOLE) {                 // slot vazio: salta
            arr->last_index = (arr->last_index + 1) % (arr->top + 1);
        } else if (e->use_bit == 1) {            // segunda oportunidade
            e->use_bit = 0;
            if (pfn < (uint32_t)ft->num_pframes && ft->frames[pfn].pte) {
                ft->frames[pfn].pte->referenced = 0;
            }
            arr->last_index = (arr->last_index + 1) % (arr->top + 1);
        } else {                                 // vitima: o slot fica vazio
            e->pfn = CLOCK_HOLE;
            return (int32_t)pfn;
        }
    }
}

int evict_frame(frame_table_t *frame_table) {
    if (!frame_table) return INVALID_PFN;
    if (eviction_algo == NRU) {
        return nru_eviction(frame_table);
    }
    if (eviction_algo == CLOCK) {
        return clock_eviction_ft(frame_table);
    }
    return evict(&frame_table->eviction_order);
}