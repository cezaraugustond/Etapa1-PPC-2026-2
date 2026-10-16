/*
 * Compile:  gcc -g -Wall -o pth_prod_cons pth_prod_cons.c -lpthread -lrt
 * Usage:    ./pth_prod_cons
 */
#include <stdio.h>
#include <stdlib.h>
#include <pthread.h>
#include <unistd.h>
#include <time.h>

#define NUM_PRODUTORES 3      // Número de threads produtoras
#define NUM_CONSUMIDORES 3    // Número de threads consumidoras 
#define BUFFER_SIZE 10        // Número máximo de relógios na fila

int tx_prod = 1;   // Cada produtor coloca 1 relógio na fila a cada tx_prod segundos
int tx_cons = 2;   // Cada consumidor retira 1 relógio da fila a cada tx_cons segundos

// Estrutura do relógio vetorial. 
typedef struct Clock {
   int p[3];
} Clock;

Clock clockQueue[BUFFER_SIZE];
int clockCount = 0;

pthread_mutex_t mutex;
pthread_cond_t condFull;
pthread_cond_t condEmpty;

/* Retira o primeiro relógio da fila */
Clock getClock(long id){
   pthread_mutex_lock(&mutex);

   while (clockCount == 0){
      printf("(Consumidor %ld) Fila vazia, aguardando...\n", id);
      pthread_cond_wait(&condEmpty, &mutex);
   }

   Clock relogio = clockQueue[0];
   int i;
   for (i = 0; i < clockCount - 1; i++){
      clockQueue[i] = clockQueue[i+1];
   }
   clockCount--;

   pthread_mutex_unlock(&mutex);
   pthread_cond_signal(&condFull);
   return relogio;
}

/* Coloca um relógio no fim da fila */
void submitClock(Clock relogio, long id){
   pthread_mutex_lock(&mutex);

   while (clockCount == BUFFER_SIZE){
      printf("(Produtora %ld) Fila cheia, aguardando...\n", id);
      pthread_cond_wait(&condFull, &mutex);
   }

   clockQueue[clockCount] = relogio;
   clockCount++;

   pthread_mutex_unlock(&mutex);
   pthread_cond_signal(&condEmpty);
}

// Função de gerar relógio
Clock gerarRelogio(int id) {
   Clock relogio;
   srand(time(NULL) + id);
   relogio.p[0] = rand() % 12;
   relogio.p[1] = rand() % 60;
   relogio.p[2] = rand() % 60;
   return relogio;
}

/* Thread consumidora */
void *startConsumer(void* args){
   long id = (long) args;
   while (1){
      Clock relogio = getClock(id);
      printf("(Consumidor %ld) Consumiu Clock = (%d,%d,%d)\n", id, relogio.p[0], relogio.p[1], relogio.p[2]);
      sleep(tx_cons);
   }
   return NULL;
}

// Thread produtora
void *startProducer(void* args){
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
