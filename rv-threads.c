#include <stdio.h>
#include <pthread.h>
#include <mpi.h>

#define NUM_PROCS 3
#define BUFFER_SIZE 16
#define TAG_MSG 0
#define TAG_MARKER 1

typedef struct Clock {
    int p[NUM_PROCS];
} Clock;

typedef struct QueueMsg {
    int dest;      /* usado na fila de envio */
    int src;       /* preenchido na recepcao */
    int tag;
    Clock clock;
} QueueMsg;

typedef struct BoundedQueue {
    QueueMsg buf[BUFFER_SIZE];
    int count;
    int done;
    pthread_mutex_t mutex;
    pthread_cond_t condFull;
    pthread_cond_t condEmpty;
} BoundedQueue;

typedef enum { INTERNAL, SEND, RECEIVE, SNAPSHOT } Action;

typedef struct {
    Action action;
    int peer;
} Step;

/* Ordem local dos eventos no diagrama. Cada RECEIVE identifica o canal. */
static const Step flowP0[] = {
    {.action = INTERNAL}, {SEND, 1}, {.action = SNAPSHOT}, {RECEIVE, 1}, {SEND, 2},
    {RECEIVE, 2}, {SEND, 1}, {.action = INTERNAL}, {SEND, 2}, {RECEIVE, 1},
    {SEND, 2}, {RECEIVE, 2}, {SEND, 1}
};
static const Step flowP1[] = {
    {SEND, 0}, {RECEIVE, 0}, {RECEIVE, 0}, {RECEIVE, 2},
    {SEND, 0}, {.action = INTERNAL}, {RECEIVE, 0}, {SEND, 2}
};
static const Step flowP2[] = {
    {.action = INTERNAL}, {SEND, 0}, {RECEIVE, 0}, {SEND, 1},
    {RECEIVE, 0}, {SEND, 0}, {RECEIVE, 0}, {RECEIVE, 1}
};

typedef struct {
    const Step *steps;
    int length;
} Flow;

static const Flow flows[NUM_PROCS] = {
    {flowP0, sizeof(flowP0) / sizeof(Step)},
    {flowP1, sizeof(flowP1) / sizeof(Step)},
    {flowP2, sizeof(flowP2) / sizeof(Step)}
};

typedef struct {
    int started;
    Clock local;
    int marked[NUM_PROCS];
    int openChannels;
    QueueMsg *inTransit;
    int count;
} Snapshot;

typedef struct ProcContext {
    int rank;
    BoundedQueue recvQueue;
    BoundedQueue sendQueue;
    Snapshot snapshot;
} ProcContext;

void initQueue(BoundedQueue *q) {
    q->count = 0;
    q->done = 0;
    pthread_mutex_init(&q->mutex, NULL);
    pthread_cond_init(&q->condFull, NULL);
    pthread_cond_init(&q->condEmpty, NULL);
}

void destroyQueue(BoundedQueue *q) {
    pthread_mutex_destroy(&q->mutex);
    pthread_cond_destroy(&q->condFull);
    pthread_cond_destroy(&q->condEmpty);
}

void putQueue(BoundedQueue *q, QueueMsg item) {
    pthread_mutex_lock(&q->mutex);
    while (q->count == BUFFER_SIZE) {
        pthread_cond_wait(&q->condFull, &q->mutex);
    }
    q->buf[q->count] = item;
    q->count++;
    pthread_mutex_unlock(&q->mutex);
    pthread_cond_signal(&q->condEmpty);
}

int getQueue(BoundedQueue *q, QueueMsg *out) {
    pthread_mutex_lock(&q->mutex);
    while (q->count == 0 && !q->done) {
        pthread_cond_wait(&q->condEmpty, &q->mutex);
    }
    if (q->count == 0 && q->done) {
        pthread_mutex_unlock(&q->mutex);
        return 0;
    }
    *out = q->buf[0];
    for (int i = 0; i < q->count - 1; i++) {
        q->buf[i] = q->buf[i + 1];
    }
    q->count--;
    pthread_mutex_unlock(&q->mutex);
    pthread_cond_signal(&q->condFull);
    return 1;
}

void finishQueue(BoundedQueue *q) {
    pthread_mutex_lock(&q->mutex);
    q->done = 1;
    pthread_cond_broadcast(&q->condEmpty);
    pthread_mutex_unlock(&q->mutex);
}

void PrintClock(int pid, const char *acao, Clock *clock) {
    printf("[Atualizado por P%d] %s -> Clock = (%d,%d,%d)\n",
           pid, acao, clock->p[0], clock->p[1], clock->p[2]);
    fflush(stdout);
}

void Event(int pid, Clock *clock) {
    clock->p[pid]++;
    PrintClock(pid, "Evento interno", clock);
}

void Send(ProcContext *ctx, int dest, Clock *clock) {
    clock->p[ctx->rank]++;

    QueueMsg msg = {.dest = dest, .tag = TAG_MSG, .clock = *clock};
    putQueue(&ctx->sendQueue, msg);
    char info[64];
    snprintf(info, sizeof(info), "Envio para P%d", dest);
    PrintClock(ctx->rank, info, clock);
}

static void printSnapshot(int rank, const Snapshot *snapshot) {
    Clock c = snapshot->local;
    printf("[Snapshot] P%d | relógio local = (%d,%d,%d)\n",
           rank, c.p[0], c.p[1], c.p[2]);
    for (int src = 0; src < NUM_PROCS; src++) {
        if (src == rank) {
            continue;
        }
        int count = 0;
        for (int i = 0; i < snapshot->count; i++) {
            if (snapshot->inTransit[i].src == src) {
                c = snapshot->inTransit[i].clock;
                printf("[Snapshot] Canal P%d -> P%d | mensagem %d = (%d,%d,%d)\n",
                       src, rank, ++count, c.p[0], c.p[1], c.p[2]);
            }
        }
        if (count == 0) {
            printf("[Snapshot] Canal P%d -> P%d | vazio\n", src, rank);
        }
    }
    fflush(stdout);
}

/* Só a thread central altera o relógio e o snapshot. A mesma fila FIFO
   coloca os marcadores depois dos envios anteriores ao corte local. */
static void startSnapshot(ProcContext *ctx, const Clock *clock) {
    ctx->snapshot.local = *clock;
    ctx->snapshot.started = 1;
    ctx->snapshot.openChannels = NUM_PROCS - 1;
    for (int dest = 0; dest < NUM_PROCS; dest++) {
        if (dest != ctx->rank) {
            QueueMsg marker = {.dest = dest, .tag = TAG_MARKER};
            putQueue(&ctx->sendQueue, marker);
        }
    }
}

static void handleMarker(ProcContext *ctx, int src, const Clock *clock) {
    if (!ctx->snapshot.started) {
        startSnapshot(ctx, clock);
    }
    ctx->snapshot.marked[src] = 1;
    if (--ctx->snapshot.openChannels == 0) {
        printSnapshot(ctx->rank, &ctx->snapshot);
    }
}

void Receive(ProcContext *ctx, Clock *clock) {
    QueueMsg msg;
    while (getQueue(&ctx->recvQueue, &msg)) {
        if (msg.tag == TAG_MARKER) {
            handleMarker(ctx, msg.src, clock);
            continue;
        }

        Snapshot *snapshot = &ctx->snapshot;
        if (snapshot->started && !snapshot->marked[msg.src]) {
            snapshot->inTransit[snapshot->count++] = msg;
        }
        for (int i = 0; i < NUM_PROCS; i++) {
            if (msg.clock.p[i] > clock->p[i]) {
                clock->p[i] = msg.clock.p[i];
            }
        }
        clock->p[ctx->rank]++;
        char info[64];
        snprintf(info, sizeof(info), "Recebimento de mensagem (de P%d)", msg.src);
        PrintClock(ctx->rank, info, clock);
        return;
    }
}

static int receiveIntoQueue(ProcContext *ctx, int src) {
    QueueMsg msg = {0};
    MPI_Status status;
    /* Um marcador de outro canal também pode avançar. A sondagem aceita
       qualquer tag para que o marcador nunca ultrapasse dados da sua origem. */
    MPI_Probe(MPI_ANY_SOURCE, MPI_ANY_TAG, MPI_COMM_WORLD, &status);
    if (status.MPI_TAG == TAG_MARKER) {
        src = status.MPI_SOURCE;
    }
    MPI_Recv(msg.clock.p, NUM_PROCS, MPI_INT, src, MPI_ANY_TAG,
             MPI_COMM_WORLD, &status);
    msg.src = status.MPI_SOURCE;
    msg.tag = status.MPI_TAG;
    putQueue(&ctx->recvQueue, msg);
    return msg.tag;
}

void *receiverThread(void *arg) {
    ProcContext *ctx = arg;
    const Flow *flow = &flows[ctx->rank];
    int markers = 0;

    /* Apenas um relógio da origem prevista satisfaz um RECEIVE do fluxo. */
    for (int i = 0; i < flow->length; i++) {
        if (flow->steps[i].action == RECEIVE) {
            while (receiveIntoQueue(ctx, flow->steps[i].peer) == TAG_MARKER) {
                markers++;
            }
        }
    }
    /* Os canais sem mais dados também precisam entregar seu marcador. */
    while (markers < NUM_PROCS - 1) {
        if (receiveIntoQueue(ctx, MPI_ANY_SOURCE) == TAG_MARKER) {
            markers++;
        }
    }
    finishQueue(&ctx->recvQueue);
    return NULL;
}

void *senderThread(void *arg) {
    ProcContext *ctx = arg;
    /* No máximo um envio por passo, mais um marcador por vizinho. */
    int capacity = flows[ctx->rank].length + NUM_PROCS - 1;
    Clock payloads[capacity];
    MPI_Request pending[capacity];
    int count = 0;
    QueueMsg msg;

    while (getQueue(&ctx->sendQueue, &msg)) {
        payloads[count] = msg.clock;
        int size = msg.tag == TAG_MARKER ? 0 : NUM_PROCS;
        MPI_Isend(payloads[count].p, size, MPI_INT, msg.dest, msg.tag,
                  MPI_COMM_WORLD, &pending[count]);
        count++;
    }
    MPI_Waitall(count, pending, MPI_STATUSES_IGNORE);
    return NULL;
}

void *centralThread(void *arg) {
    ProcContext *ctx = arg;
    const Flow *flow = &flows[ctx->rank];
    Clock clock = {{0}};
    PrintClock(ctx->rank, "Estado inicial", &clock);
    for (int i = 0; i < flow->length; i++) {
        Step step = flow->steps[i];
        switch (step.action) {
            case INTERNAL: Event(ctx->rank, &clock); break;
            case SEND:     Send(ctx, step.peer, &clock); break;
            case RECEIVE:  Receive(ctx, &clock); break;
            case SNAPSHOT: startSnapshot(ctx, &clock); break;
        }
    }
    QueueMsg marker;
    while (getQueue(&ctx->recvQueue, &marker)) {
        handleMarker(ctx, marker.src, &clock);
    }
    finishQueue(&ctx->sendQueue);
    return NULL;
}

int main(int argc, char **argv) {
    int provided = 0;
    MPI_Init_thread(&argc, &argv, MPI_THREAD_MULTIPLE, &provided);

    int rank = 0, size = 0;
    MPI_Comm_rank(MPI_COMM_WORLD, &rank);
    MPI_Comm_size(MPI_COMM_WORLD, &size);

    if (size != NUM_PROCS) {
        if (rank == 0) {
            fprintf(stderr, "Execute com exatamente %d processos (-np %d).\n",
                    NUM_PROCS, NUM_PROCS);
        }
        MPI_Finalize();
        return 1;
    }

    if (provided < MPI_THREAD_MULTIPLE) {
        if (rank == 0) {
            fprintf(stderr, "Ambiente MPI sem suporte suficiente a threads (provided=%d).\n",
                    provided);
        }
        MPI_Finalize();
        return 1;
    }

    /* Cada mensagem em trânsito corresponde a um RECEIVE do fluxo local. */
    QueueMsg inTransit[flows[rank].length];
    ProcContext ctx = {.rank = rank, .snapshot.inTransit = inTransit};
    initQueue(&ctx.recvQueue);
    initQueue(&ctx.sendQueue);

    pthread_t t_recv, t_central, t_send;
    if (pthread_create(&t_recv, NULL, receiverThread, &ctx) != 0 ||
        pthread_create(&t_central, NULL, centralThread, &ctx) != 0 ||
        pthread_create(&t_send, NULL, senderThread, &ctx) != 0) {
        fprintf(stderr, "P%d: falha ao iniciar as threads.\n", rank);
        MPI_Abort(MPI_COMM_WORLD, 1);
    }

    pthread_join(t_central, NULL);
    pthread_join(t_send, NULL);
    pthread_join(t_recv, NULL);

    destroyQueue(&ctx.recvQueue);
    destroyQueue(&ctx.sendQueue);

    MPI_Finalize();
    return 0;
}
