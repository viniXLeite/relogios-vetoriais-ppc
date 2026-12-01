#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <pthread.h>
#include <mpi.h>

#define NUM_PROCS 3
#define BUFFER_SIZE 16
#define TAG_MSG 0
#define TAG_STOP 99

typedef struct Clock {
    int p[3];
} Clock;

typedef struct QueueMsg {
    int dest;      /* usado na fila de envio */
    int src;       /* preenchido na recepcao */
    int stop;      /* 1 para encerrar thread */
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

typedef struct ProcContext {
    int rank;
    BoundedQueue recvQueue;
    BoundedQueue sendQueue;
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

    QueueMsg msg;
    memset(&msg, 0, sizeof(msg));
    msg.dest = dest;
    msg.src = ctx->rank;
    msg.clock = *clock;

    putQueue(&ctx->sendQueue, msg);
    PrintClock(ctx->rank, "Enfileirado para envio", clock);
}

void Receive(ProcContext *ctx, Clock *clock) {
    QueueMsg msg;
    if (!getQueue(&ctx->recvQueue, &msg)) {
        return;
    }

    clock->p[ctx->rank]++;
    for (int i = 0; i < 3; i++) {
        if (msg.clock.p[i] > clock->p[i]) {
            clock->p[i] = msg.clock.p[i];
        }
    }

    char info[64];
    snprintf(info, sizeof(info), "Recebimento de mensagem (de P%d)", msg.src);
    PrintClock(ctx->rank, info, clock);
}

void *receiverThread(void *arg) {
    ProcContext *ctx = (ProcContext *)arg;

    while (1) {
        Clock incoming;
        MPI_Status status;
        MPI_Recv(incoming.p, 3, MPI_INT, MPI_ANY_SOURCE, MPI_ANY_TAG,
                 MPI_COMM_WORLD, &status);

        if (status.MPI_TAG == TAG_STOP) {
            break;
        }

        QueueMsg msg;
        memset(&msg, 0, sizeof(msg));
        msg.src = status.MPI_SOURCE;
        msg.dest = ctx->rank;
        msg.clock = incoming;
        putQueue(&ctx->recvQueue, msg);
    }

    finishQueue(&ctx->recvQueue);
    return NULL;
}

void *senderThread(void *arg) {
    ProcContext *ctx = (ProcContext *)arg;
    QueueMsg msg;

    while (getQueue(&ctx->sendQueue, &msg)) {
        if (msg.stop) {
            break;
        }
        MPI_Send(msg.clock.p, 3, MPI_INT, msg.dest, TAG_MSG, MPI_COMM_WORLD);
    }

    return NULL;
}

void runFlowP0(ProcContext *ctx) {
    Clock clock = {{0, 0, 0}};
    PrintClock(0, "Estado inicial", &clock);

    Event(0, &clock);
    Send(ctx, 1, &clock);
    Receive(ctx, &clock);
    Send(ctx, 2, &clock);
    Receive(ctx, &clock);
    Send(ctx, 1, &clock);
    Event(0, &clock);
}

void runFlowP1(ProcContext *ctx) {
    Clock clock = {{0, 0, 0}};
    PrintClock(1, "Estado inicial", &clock);

    Send(ctx, 0, &clock);
    Receive(ctx, &clock);
    Receive(ctx, &clock);
}

void runFlowP2(ProcContext *ctx) {
    Clock clock = {{0, 0, 0}};
    PrintClock(2, "Estado inicial", &clock);

    Event(2, &clock);
    Send(ctx, 0, &clock);
    Receive(ctx, &clock);
}

void *centralThread(void *arg) {
    ProcContext *ctx = (ProcContext *)arg;

    if (ctx->rank == 0) {
        runFlowP0(ctx);
    } else if (ctx->rank == 1) {
        runFlowP1(ctx);
    } else if (ctx->rank == 2) {
        runFlowP2(ctx);
    }

    /* Encerra a fila de envio e avisa a thread emissora */
    finishQueue(&ctx->sendQueue);

    /* Garante que todas as mensagens MPI anteriores foram enviadas antes do STOP */
    MPI_Barrier(MPI_COMM_WORLD);

    /* Envia mensagem de parada para o proprio rank destravar a thread receptora */
    int dummy[3] = {0, 0, 0};
    MPI_Send(dummy, 3, MPI_INT, ctx->rank, TAG_STOP, MPI_COMM_WORLD);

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

    if (provided < MPI_THREAD_SERIALIZED) {
        if (rank == 0) {
            fprintf(stderr, "Ambiente MPI sem suporte suficiente a threads (provided=%d).\n",
                    provided);
        }
        MPI_Finalize();
        return 1;
    }

    ProcContext ctx;
    ctx.rank = rank;
    initQueue(&ctx.recvQueue);
    initQueue(&ctx.sendQueue);

    pthread_t t_recv, t_central, t_send;
    pthread_create(&t_recv, NULL, receiverThread, &ctx);
    pthread_create(&t_central, NULL, centralThread, &ctx);
    pthread_create(&t_send, NULL, senderThread, &ctx);

    pthread_join(t_central, NULL);
    pthread_join(t_send, NULL);
    pthread_join(t_recv, NULL);

    destroyQueue(&ctx.recvQueue);
    destroyQueue(&ctx.sendQueue);

    MPI_Finalize();
    return 0;
}