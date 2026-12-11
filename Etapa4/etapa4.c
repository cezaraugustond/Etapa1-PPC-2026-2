/*
 * Compile:  mpicc -g -Wall -o etapa4 etapa4.c -lpthread
 * Usage:    mpiexec -n 3 --oversubscribe ./etapa4
 */
#include <stdio.h>
#include <pthread.h>
#include <mpi.h>

#define BUFFER_SIZE 10   // Número máximo de itens em cada fila
#define MAX_CANAL 10     // Número máximo de relógios guardados por canal no snapshot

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

// Relógio do processo: a central altera e a receptora lê no snapshot
Clock relogio;
pthread_mutex_t mutexRelogio;
pthread_cond_t condProcessado;
int processados = 0;   // Relógios da fila de recepção já aplicados pela central

// Estado do snapshot
pthread_mutex_t mutexSnap;
int snapIniciado = 0;
int marcadores = 0;            // Marcadores recebidos
Clock estadoSalvo;
int gravando[3];               // 1 enquanto o canal i -> my_rank não recebeu marcador
Clock canal[3][MAX_CANAL];
int qtdCanal[3];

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
   pthread_mutex_lock(&mutexRelogio);
   clock->p[my_rank]++;
   pthread_mutex_unlock(&mutexRelogio);
   PrintClock("Evento interno", clock);
}

/* Incrementa o relógio e coloca uma cópia na fila de envio */
void Send(int dest, Clock *clock) {
   pthread_mutex_lock(&mutexRelogio);
   clock->p[my_rank]++;

   Mensagem m;
   m.relogio = *clock;
   m.processo = dest;
   submitClock(&envio, m);
   pthread_mutex_unlock(&mutexRelogio);

   char acao[50];
   sprintf(acao, "Envio de mensagem para P%d", dest);
   PrintClock(acao, clock);
}

/* Pega o próximo relógio da fila de recepção, venha de onde vier */
void Receive(Clock *clock) {
   Mensagem m = getClock(&recepcao);

   pthread_mutex_lock(&mutexRelogio);
   clock->p[my_rank]++;

   for (int i = 0; i < 3; i++) {
      if (m.relogio.p[i] > clock->p[i])
         clock->p[i] = m.relogio.p[i];
   }

   processados++;
   pthread_cond_signal(&condProcessado);
   pthread_mutex_unlock(&mutexRelogio);

   char acao[50];
   sprintf(acao, "Recebimento de mensagem de P%d", m.processo);
   PrintClock(acao, clock);
}

/* Guarda o relógio no canal de origem, se esse canal ainda está sendo gravado */
void GuardaNoCanal(Mensagem m){
   int o = m.processo;
   if (snapIniciado && gravando[o] && qtdCanal[o] < MAX_CANAL){
      canal[o][qtdCanal[o]] = m.relogio;
      qtdCanal[o]++;
   }
}

/* Começa a gravar todos os canais de entrada */
void IniciaGravacao(){
   int i;
   snapIniciado = 1;
   for (i = 0; i < 3; i++){
      gravando[i] = (i != my_rank);
      qtdCanal[i] = 0;
   }
}

/* Coloca um marcador (-1,-1,-1) para cada um dos outros processos na fila de envio */
void EnviaMarcadores(){
   int i;
   Mensagem m;
   m.relogio.p[0] = m.relogio.p[1] = m.relogio.p[2] = -1;
   for (i = 0; i < 3; i++){
      if (i != my_rank){
         m.processo = i;
         submitClock(&envio, m);
      }
   }
}

/* Monta o resultado num texto só e imprime de uma vez, para não misturar com a central */
void ImprimeSnapshot(){
   char texto[1000];
   int i, j, n = 0;
   n += sprintf(texto + n, "[Snapshot P%d] Estado salvo = (%d,%d,%d)\n", my_rank, estadoSalvo.p[0], estadoSalvo.p[1], estadoSalvo.p[2]);
   for (i = 0; i < 3; i++){
      if (i == my_rank)
         continue;
      n += sprintf(texto + n, "[Snapshot P%d] Canal %d->%d = {", my_rank, i, my_rank);
      for (j = 0; j < qtdCanal[i]; j++)
         n += sprintf(texto + n, "%s(%d,%d,%d)", j ? ", " : "", canal[i][j].p[0], canal[i][j].p[1], canal[i][j].p[2]);
      n += sprintf(texto + n, "}\n");
   }
   printf("%s", texto);
}

/* Iniciador: salva o relógio, grava os canais e envia os marcadores */
void Snapshot(Clock *clock){
   int i;
   pthread_mutex_lock(&mutexSnap);
   estadoSalvo = *clock;
   IniciaGravacao();

   // Relógios que já estão na fila de recepção ainda não foram processados: estão em trânsito
   pthread_mutex_lock(&recepcao.mutex);
   for (i = 0; i < recepcao.clockCount; i++)
      GuardaNoCanal(recepcao.buffer[i]);
   pthread_mutex_unlock(&recepcao.mutex);

   EnviaMarcadores();
   pthread_mutex_unlock(&mutexSnap);
   PrintClock("Snapshot iniciado", clock);
}

/* Marcador vindo de origem. No primeiro, o participante entra no snapshot */
void RecebeMarcador(int origem, int entregues){
   pthread_mutex_lock(&mutexSnap);
   if (!snapIniciado){
      pthread_mutex_lock(&mutexRelogio);
      // A central precisa processar tudo que já estava na fila antes de salvar o relógio
      while (processados < entregues)
         pthread_cond_wait(&condProcessado, &mutexRelogio);
      estadoSalvo = relogio;
      IniciaGravacao();
      EnviaMarcadores();
      pthread_mutex_unlock(&mutexRelogio);
   }

   gravando[origem] = 0;
   marcadores++;
   if (marcadores == 2)
      ImprimeSnapshot();
   pthread_mutex_unlock(&mutexSnap);
}

void process0() {
   Event(&relogio);
   Send(1, &relogio);
   Snapshot(&relogio);
   Receive(&relogio);
   Send(2, &relogio);
   Receive(&relogio);
   Send(1, &relogio);
   Event(&relogio);
   Event(&relogio);
   Receive(&relogio);
   Send(2, &relogio);
   Receive(&relogio);
   Send(1, &relogio);
}

void process1() {
   Send(0, &relogio);
   Receive(&relogio);
   Receive(&relogio);
   Receive(&relogio);
   Send(0, &relogio);
   Event(&relogio);
   Receive(&relogio);
   Send(2, &relogio);
}

void process2() {
   Event(&relogio);
   Send(0, &relogio);
   Receive(&relogio);
   Send(1, &relogio);
   Event(&relogio);
   Send(0, &relogio);
   Receive(&relogio);
   Receive(&relogio);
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

/* Thread receptora: recebe relógios e marcadores via MPI */
void *threadReceptora(void* args){
   int i, entregues = 0;
   for (i = 0; i < qtdRecebe + 2; i++){
      Mensagem m;
      MPI_Status status;
      MPI_Recv(m.relogio.p, 3, MPI_INT, MPI_ANY_SOURCE, 0, MPI_COMM_WORLD, &status);
      m.processo = status.MPI_SOURCE;

      if (m.relogio.p[0] == -1){
         RecebeMarcador(m.processo, entregues);
      }
      else {
         pthread_mutex_lock(&mutexSnap);
         GuardaNoCanal(m);
         submitClock(&recepcao, m);
         pthread_mutex_unlock(&mutexSnap);
         entregues++;
      }
   }
   return NULL;
}

/* Thread emissora: retira relógios e marcadores da fila de envio e envia via MPI */
void *threadEmissora(void* args){
   int i;
   for (i = 0; i < qtdEnvia + 2; i++){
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

   // Mensagens do diagrama, sem contar os 2 marcadores
   if (my_rank == 0){ qtdEnvia = 5; qtdRecebe = 4; }
   else if (my_rank == 1){ qtdEnvia = 3; qtdRecebe = 4; }
   else { qtdEnvia = 3; qtdRecebe = 3; }

   initQueue(&recepcao);
   initQueue(&envio);
   pthread_mutex_init(&mutexRelogio, NULL);
   pthread_cond_init(&condProcessado, NULL);
   pthread_mutex_init(&mutexSnap, NULL);

   pthread_t receptora, central, emissora;
   pthread_create(&receptora, NULL, &threadReceptora, NULL);
   pthread_create(&central, NULL, &threadCentral, NULL);
   pthread_create(&emissora, NULL, &threadEmissora, NULL);

   pthread_join(receptora, NULL);
   pthread_join(central, NULL);
   pthread_join(emissora, NULL);

   destroyQueue(&recepcao);
   destroyQueue(&envio);
   pthread_mutex_destroy(&mutexRelogio);
   pthread_cond_destroy(&condProcessado);
   pthread_mutex_destroy(&mutexSnap);

   MPI_Finalize();
   return 0;
}
