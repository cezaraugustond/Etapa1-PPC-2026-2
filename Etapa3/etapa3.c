/*
 * Compile:  mpicc -g -Wall -o etapa3 etapa3.c -lpthread
 * Usage:    mpiexec -n 3 --oversubscribe ./etapa3
 */
#include <stdio.h>
#include <pthread.h>
#include <mpi.h>

#define BUFFER_SIZE 10   // Número máximo de itens em cada fila

// Estrutura do relógio vetorial
typedef struct Clock {
   int p[3];
} Clock;

// Item das filas: o relógio e o processo de destino (envio) ou de origem (recepção)
typedef struct Mensagem {
   Clock relogio;
   int processo;
} Mensagem;

// Fila com o seu próprio mutex e variáveis de condição
typedef struct ClockQueue {
   Mensagem buffer[BUFFER_SIZE];
   int clockCount;
   pthread_mutex_t mutex;
   pthread_cond_t condFull;
   pthread_cond_t condEmpty;
} ClockQueue;

ClockQueue recepcao;   // thread receptora -> thread central
ClockQueue envio;      // thread central -> thread emissora

int my_rank;
int qtdEnvia;     // Quantos relógios este processo envia
int qtdRecebe;    // Quantos relógios este processo recebe

void initQueue(ClockQueue *q){
   q->clockCount = 0;
   pthread_mutex_init(&q->mutex, NULL);
   pthread_cond_init(&q->condFull, NULL);
   pthread_cond_init(&q->condEmpty, NULL);
}

void destroyQueue(ClockQueue *q){
   pthread_mutex_destroy(&q->mutex);
   pthread_cond_destroy(&q->condFull);
   pthread_cond_destroy(&q->condEmpty);
}

/* Retira o primeiro item da fila */
Mensagem getClock(ClockQueue *q){
   pthread_mutex_lock(&q->mutex);

   while (q->clockCount == 0){
      pthread_cond_wait(&q->condEmpty, &q->mutex);
   }

   Mensagem m = q->buffer[0];
   int i;
   for (i = 0; i < q->clockCount - 1; i++){
      q->buffer[i] = q->buffer[i+1];
   }
   q->clockCount--;

   pthread_mutex_unlock(&q->mutex);
   pthread_cond_signal(&q->condFull);
   return m;
}

/* Coloca um item no fim da fila */
void submitClock(ClockQueue *q, Mensagem m){
   pthread_mutex_lock(&q->mutex);

   while (q->clockCount == BUFFER_SIZE){
      pthread_cond_wait(&q->condFull, &q->mutex);
   }

   q->buffer[q->clockCount] = m;
   q->clockCount++;

   pthread_mutex_unlock(&q->mutex);
   pthread_cond_signal(&q->condEmpty);
}

void PrintClock(const char *acao, Clock *clock) {
   printf("[Atualizado por P%d] %s -> Clock = (%d,%d,%d)\n", my_rank, acao, clock->p[0], clock->p[1], clock->p[2]);
}

void Event(Clock *clock) {
   clock->p[my_rank]++;
   PrintClock("Evento interno", clock);
}

/* Incrementa o relógio e coloca uma cópia na fila de envio */
void Send(int dest, Clock *clock) {
    clock->p[my_rank]++;

    char acao[50];
    sprintf(acao, "Envio de mensagem para P%d", dest);
    PrintClock(acao, clock);

    Mensagem m;
    m.relogio = *clock;
    m.processo = dest;
    submitClock(&envio, m);
}

/* Pega o próximo relógio da fila de recepção, venha de onde vier */
void Receive(Clock *clock) {
   Mensagem m = getClock(&recepcao);

   clock->p[my_rank]++;

   for (int i = 0; i < 3; i++) {
      if (m.relogio.p[i] > clock->p[i])
         clock->p[i] = m.relogio.p[i];
   }

   char acao[50];
   sprintf(acao, "Recebimento de mensagem de P%d", m.processo);
   PrintClock(acao, clock);
}

void process0() {
    Clock clock = {{0, 0, 0}};
    Event(&clock);          
    Send(1, &clock);        
    Receive(&clock);        
    Send(2, &clock);        
    Receive(&clock);        
    Send(1, &clock);        
    Event(&clock);       
}

void process1() {
    Clock clock = {{0, 0, 0}};
    Send(0, &clock);        
    Receive(&clock);        
    Receive(&clock);        
}

void process2() {
    Clock clock = {{0, 0, 0}};
    Event(&clock);          
    Send(0, &clock);        
    Receive(&clock);
}

/* Thread central: executa o fluxo do processo */
void *threadCentral(void* args){
   if (my_rank == 0)
      process0();
   else if (my_rank == 1)
      process1();
   else if (my_rank == 2)
      process2();
   return NULL;
}

/* Thread receptora: recebe relógios via MPI e coloca na fila de recepção */
void *threadReceptora(void* args){
   int i;
   for (i = 0; i < qtdRecebe; i++){
      Mensagem m;
      MPI_Status status;
      MPI_Recv(m.relogio.p, 3, MPI_INT, MPI_ANY_SOURCE, 0, MPI_COMM_WORLD, &status);
      m.processo = status.MPI_SOURCE;
      submitClock(&recepcao, m);
   }
   return NULL;
}

/* Thread emissora: retira relógios da fila de envio e envia via MPI */
void *threadEmissora(void* args){
    int i;
    for (i = 0; i < qtdEnvia; i++){
        Mensagem m = getClock(&envio);
        MPI_Send(m.relogio.p, 3, MPI_INT, m.processo, 0, MPI_COMM_WORLD);
    }

    return NULL;
}

int main(void) {
    int provided;
    // MPI_THREAD_MULTIPLE porque a receptora e a emissora usam MPI ao mesmo tempo
    MPI_Init_thread(NULL, NULL, MPI_THREAD_MULTIPLE, &provided);
    MPI_Comm_rank(MPI_COMM_WORLD, &my_rank);

    if (my_rank == 0) { 
    qtdEnvia = 3; qtdRecebe = 2; 
    }
    else if (my_rank == 1) { 
        qtdEnvia = 1; qtdRecebe = 2; 
    }
    else { 
        qtdEnvia = 1; qtdRecebe = 1; 
    }

    initQueue(&recepcao);
    initQueue(&envio);

    pthread_t receptora, central, emissora;
    pthread_create(&receptora, NULL, &threadReceptora, NULL);
    pthread_create(&central, NULL, &threadCentral, NULL);
    pthread_create(&emissora, NULL, &threadEmissora, NULL);

    pthread_join(receptora, NULL);
    pthread_join(central, NULL);
    pthread_join(emissora, NULL);

    destroyQueue(&recepcao);
    destroyQueue(&envio);

    MPI_Finalize();
    return 0;
}
