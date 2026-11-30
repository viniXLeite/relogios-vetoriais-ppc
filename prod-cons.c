#include <stdio.h>
#include <stdlib.h>
#include <pthread.h>
#include <unistd.h>

#define NUM_THREADS 3
#define BUFFER_SIZE 5
#define ITEMS_PER_PRODUCER 6

typedef struct Item {
   int producer_id;
   int value;
} Item;

Item queue[BUFFER_SIZE];
int itemCount = 0;

int prodSleep = 1;
int consSleep = 2;

pthread_mutex_t mutex;
pthread_cond_t condFull;
pthread_cond_t condEmpty;

void putItem(Item item) {
   pthread_mutex_lock(&mutex);

   while (itemCount == BUFFER_SIZE) {
      printf("[produtor %d] fila cheia (%d/%d), esperando...\n",
             item.producer_id, itemCount, BUFFER_SIZE);
      fflush(stdout);
      pthread_cond_wait(&condFull, &mutex);
   }

   queue[itemCount] = item;
   itemCount++;

   printf("[produtor %d] produziu item %d | Fila: %d/%d\n",
          item.producer_id, item.value, itemCount, BUFFER_SIZE);
   fflush(stdout);

   pthread_mutex_unlock(&mutex);
   pthread_cond_signal(&condEmpty);
}

Item getItem(int consId) {
   pthread_mutex_lock(&mutex);

   while (itemCount == 0) {
      printf("[consumidor %d] fila vazia (%d/%d), esperando...\n",
             consId, itemCount, BUFFER_SIZE);
      fflush(stdout);
      pthread_cond_wait(&condEmpty, &mutex);
   }

   Item item = queue[0];
   for (int i = 0; i < itemCount - 1; i++) {
      queue[i] = queue[i + 1];
   }
   itemCount--;

   printf("[consumidor %d] consumiu item %d (do produtor %d) | Fila: %d/%d\n",
          consId, item.value, item.producer_id, itemCount, BUFFER_SIZE);
   fflush(stdout);

   pthread_mutex_unlock(&mutex);
   pthread_cond_signal(&condFull);
   return item;
}

void *producer(void *arg) {
   long id = (long) arg;

   for (int i = 1; i <= ITEMS_PER_PRODUCER; i++) {
      sleep(prodSleep);
      Item item = {
         .producer_id = (int) id,
         .value = i
      };
      putItem(item);
   }

   return NULL;
}

void *consumer(void *arg) {
   long id = (long) arg;
   int totalItems = NUM_THREADS * ITEMS_PER_PRODUCER;

   for (int i = 0; i < totalItems; i++) {
      Item item = getItem((int) id);
      (void) item;
      sleep(consSleep);
   }

   return NULL;
}

int main(int argc, char *argv[]) {
   int cenario = 1;
   if (argc > 1) {
      cenario = atoi(argv[1]);
   }

   if (cenario == 1) {
      // fila cheia, produtor a cada 1s e consumidor a cada 2s
      prodSleep = 1;
      consSleep = 2;
   } else if (cenario == 2) {
      // fila vazia, produtor a cada 2s e consumidor a cada 1s
      prodSleep = 2;
      consSleep = 1;
   } else {
      printf("Uso: %s [1|2]\n  1 = fila cheia\n  2 = fila vazia\n", argv[0]);
      return 1;
   }

   pthread_mutex_init(&mutex, NULL);
   pthread_cond_init(&condFull, NULL);
   pthread_cond_init(&condEmpty, NULL);

   pthread_t prod[NUM_THREADS];
   pthread_t cons[NUM_THREADS];

   for (long i = 0; i < NUM_THREADS; i++) {
      pthread_create(&prod[i], NULL, producer, (void *) i);
      pthread_create(&cons[i], NULL, consumer, (void *) i);
   }

   for (long i = 0; i < NUM_THREADS; i++) {
      pthread_join(prod[i], NULL);
   }

   for (long i = 0; i < NUM_THREADS; i++) {
      pthread_join(cons[i], NULL);
   }

   pthread_mutex_destroy(&mutex);
   pthread_cond_destroy(&condFull);
   pthread_cond_destroy(&condEmpty);

   return 0;
}