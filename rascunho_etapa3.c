/*
 * Compile:  gcc -g -Wall -o etapa3 etapa3.c -lpthread -lrt
 * Usage:    ./etapa3
 */
#include <stdio.h>
#include <stdlib.h>
#include <pthread.h>
#include <unistd.h>
#include <time.h>

#define NUM_THREAD 3    // Quantidade de threads
#define BUFFER_SIZE 10  // Número máximo de relógios na fila

int tx_prod = 2;   // Cada produtor coloca 1 relógio na fila a cada tx_prod segundos
int tx_cons = 1;   // Cada consumidor retira 1 relógio da fila a cada tx_cons segundos

// Estrutura do relógio vetorial. 
typedef struct Clock {
   int p[3];
} Clock;

// Estrutura para criar as FIFOs
typedef struct clockQueue {
    Clock [BUFFER_SIZE];
    int clockCount = 0;
    pthread_mutex_t mutex;
    pthread_cond_t condFull;
    pthread_cond_t condEmpty;
} clockQueue;

// Cria uma FIFO para recepção e uma FIFO para envio
clockQueue recepcao;
clockQueue envio;

/* Retira o primeiro relógio da fila */
Clock getClock(ClockQueue *q, long id){
    pthread_mutex_lock(&q->mutex);

    while (q->clockCount == 0){
        printf("(Consumidor %ld) Fila vazia, aguardando...\n", id);
        pthread_cond_wait(&q->condEmpty, &q->mutex);
    }

    Clock relogio = q->clockQueue[0];
    int i;
    for (i = 0; i < q->clockCount - 1; i++){
        q->clockQueue[i] = q->clockQueue[i+1];
    }
    q->clockCount--;

    pthread_mutex_unlock(&q->mutex);
    pthread_cond_signal(&q->condFull); 
    return relogio;
}

/* Coloca um relógio no fim da fila */
void submitClock(ClockQueue *q, Clock relogio, long id) {
    pthread_mutex_lock(&q->mutex);

    while (q->clockCount == BUFFER_SIZE) {
        printf("(Produtora %ld) Fila cheia, aguardando...\n", id);
        pthread_cond_wait(&q->condFull, &q->mutex);
    }

    q->buffer[q->clockCount] = relogio;
    q->clockCount++;

    pthread_mutex_unlock(&q->mutex);
    pthread_cond_signal(&q->condEmpty);
}


// Thread Receptora
void *startReceptora(void* args){
   long id = (long) args;
   while (1){
      Clock relogio = getClock(id);
      printf("(Consumidor %ld) Consumiu Clock = (%d,%d,%d)\n", id, relogio.p[0], relogio.p[1], relogio.p[2]);
      sleep(tx_cons);
   }
   return NULL;
}

// Thread Emissora
void *startEmissora(void* args){
   long id = (long) args;
   while (1){
      Clock relogio = gerarRelogio(id);
      submitClock(relogio, id);
      printf("(Produtor %ld) Produziu Clock = (%d,%d,%d)\n", id, relogio.p[0], relogio.p[1], relogio.p[2]);
      sleep(tx_prod);
   }
   return NULL;
}

// Thread Emissora
void *startEmissora(void* args){
   long id = (long) args;
   while (1){
      Clock relogio = gerarRelogio(id);
      submitClock(relogio, id);
      printf("(Produtor %ld) Produziu Clock = (%d,%d,%d)\n", id, relogio.p[0], relogio.p[1], relogio.p[2]);
      sleep(tx_prod);
   }
   return NULL;
}


int main(int argc, char* argv[]) {
   pthread_mutex_init(&mutex, NULL);

   pthread_cond_init(&condEmpty, NULL);
   pthread_cond_init(&condFull, NULL);

   srand(time(NULL));

   pthread_t produtores[NUM_PRODUTORES];
   pthread_t consumidores[NUM_CONSUMIDORES];
   long i;
   for (i = 0; i < NUM_PRODUTORES; i++){
      if (pthread_create(&produtores[i], NULL, &startProducer, (void*) i) != 0) {
         perror("Erro ao criar a thread produtora");
      }
   }
   for (i = 0; i < NUM_CONSUMIDORES; i++){
      if (pthread_create(&consumidores[i], NULL, &startConsumer, (void*) i) != 0) {
         perror("Erro ao criar a thread consumidora");
      }
   }

   for (i = 0; i < NUM_PRODUTORES; i++){
      if (pthread_join(produtores[i], NULL) != 0) {
         perror("Erro ao esperar a thread produtora");
      }
   }
   for (i = 0; i < NUM_CONSUMIDORES; i++){
      if (pthread_join(consumidores[i], NULL) != 0) {
         perror("Erro ao esperar a thread consumidora");
      }
   }

   pthread_mutex_destroy(&mutex);
   pthread_cond_destroy(&condEmpty);
   pthread_cond_destroy(&condFull);
   return 0;
}
