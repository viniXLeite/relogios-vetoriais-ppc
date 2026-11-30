#include <stdio.h>
#include <string.h>
#include <mpi.h>

typedef struct Clock {
    int p[3];
} Clock;


void PrintClock(const char *acao, Clock *clock) {
    int pid;
    MPI_Comm_rank(MPI_COMM_WORLD, &pid);
    printf("[Atualizado por P%d] %s -> Clock = (%d,%d,%d)\n",
           pid, acao, clock->p[0], clock->p[1], clock->p[2]);
    fflush(stdout);
}


void Event(Clock *clock) {
    int pid;
    MPI_Comm_rank(MPI_COMM_WORLD, &pid);
    clock->p[pid]++;
    
    PrintClock("Evento interno", clock);
}


void Send(int dest, Clock *clock) {
    int pid;
    MPI_Comm_rank(MPI_COMM_WORLD, &pid);
    
    // 1. Incrementar clock local (evento de envio)
    clock->p[pid]++;
    
    // 2. Enviar vetor via MPI_Isend (não-bloqueante)
    MPI_Request request;
    MPI_Isend(clock->p, 3, MPI_INT, dest, 0, MPI_COMM_WORLD, &request);
    MPI_Request_free(&request);
    
    PrintClock("Envio de mensagem", clock);
}


void Receive(int src, Clock *clock) {
    int pid;
    MPI_Comm_rank(MPI_COMM_WORLD, &pid);
    int temp_p[3];
    
    // 1. Receber vetor remoto via MPI_Recv
    MPI_Recv(temp_p, 3, MPI_INT, src, 0, MPI_COMM_WORLD, MPI_STATUS_IGNORE);
    
    
    clock->p[pid]++;
    
    
    for (int i = 0; i < 3; i++) {
        if (temp_p[i] > clock->p[i]) {
            clock->p[i] = temp_p[i];
        }
    }
    
    PrintClock("Recebimento de mensagem", clock);
}


void process0() {
    Clock clock = {{0,0,0}};
    PrintClock("Estado inicial", &clock);

    Event(&clock);      
    Send(1, &clock);   
    Receive(1, &clock);
    Send(2, &clock);    
    Receive(2, &clock); 
    Send(1, &clock);    
    Event(&clock);     
}

/*
 * Sequência de eventos do Processo 1 (P1)
 */
void process1() {
    Clock clock = {{0,0,0}};
    PrintClock("Estado inicial", &clock);

    Send(0, &clock);
    Receive(0, &clock);
    Receive(0, &clock); 
}


void process2() {
    Clock clock = {{0,0,0}};
    PrintClock("Estado inicial", &clock);

    Event(&clock); 
    Send(0, &clock);
    Receive(0, &clock);
}

int main(void) {
    int my_rank;

    MPI_Init(NULL, NULL);
    MPI_Comm_rank(MPI_COMM_WORLD, &my_rank);

    if (my_rank == 0)
        process0();
    else if (my_rank == 1)
        process1();
    else if (my_rank == 2)
        process2();

    MPI_Finalize();
    return 0;
}