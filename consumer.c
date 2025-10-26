#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#include <sys/ipc.h>
#include <sys/shm.h>
#include <sys/sem.h>
#include <string.h>
#include <time.h>
#include <pthread.h>

#define BUFFER_SIZE 2
#define MAX_ITEMS 10
#define NUM_CONSUMER_THREADS 2

// for shared memory
typedef struct {
    int buffer[BUFFER_SIZE];
    int in;
    int out;
    int count;
} shared_data_t;

int shmid;
int semid;
shared_data_t *data;
pthread_t consumer_threads[NUM_CONSUMER_THREADS];
int total_consumed = 0;

void sem_op(int semid, int sem_num, int op) {
    struct sembuf sem_buf;
    sem_buf.sem_num = sem_num;
    sem_buf.sem_op = op;
    sem_buf.sem_flg = 0;
    semop(semid, &sem_buf, 1);
}

// wait on semaphore
void sem_wait(int semid, int sem_num) {
    sem_op(semid, sem_num, -1);
}

// signal semaphore
void sem_signal(int semid, int sem_num) {
    sem_op(semid, sem_num, 1);
}

// Consumer thread function
void* consumer_thread(void* arg) {
    int id = *(int*)arg;
    int val;
    int count = 0;
    printf("Consumer thread %d started (TID: %p)\n", id, (void*)pthread_self());
    
    // keep consuming until we're done
    while (total_consumed < MAX_ITEMS) {
        // wait for items and get mutex
        sem_wait(semid, 1);
        sem_wait(semid, 2);
        
        // take item from buffer if there's something there
        if (data->count > 0 && total_consumed < MAX_ITEMS) {
            val = data->buffer[data->out];
            printf("Consumer thread %d consumed item %d from position %d\n", 
                   id, val, data->out);
            data->buffer[data->out] = 0;
            data->out = (data->out + 1) % BUFFER_SIZE;
            data->count--;
            count++;
            total_consumed++;
        }
        
        // release mutex and signal empty slot
        sem_signal(semid, 2);
        sem_signal(semid, 0);
        usleep(750000);
    }
    
    printf("Consumer thread %d finished consuming %d items\n", id, count);
    return NULL;
}

int main() {
    key_t key = 1234;
    int ids[NUM_CONSUMER_THREADS];
    int i;
    
    printf("Consumer process started (PID: %d)\n", getpid());
    
    // get shared memory
    shmid = shmget(key, sizeof(shared_data_t), 0666);
    if (shmid == -1) {
        perror("shmget failed");
        exit(1);
    }
    
    // use shared memory
    data = (shared_data_t*)shmat(shmid, NULL, 0);
    if (data == (void*)-1) {
        perror("shmat failed");
        exit(1);
    }
    
    // get semaphores
    semid = semget(key, 3, 0666);
    if (semid == -1) {
        perror("semget failed");
        exit(1);
    }
    
    printf("Creating %d consumer threads\n", NUM_CONSUMER_THREADS);
    
    // creating the threads
    for (i = 0; i < NUM_CONSUMER_THREADS; i++) {
        ids[i] = i + 1;
        pthread_create(&consumer_threads[i], NULL, consumer_thread, &ids[i]);
    }
    
    // wait for threads
    for (i = 0; i < NUM_CONSUMER_THREADS; i++) {
        pthread_join(consumer_threads[i], NULL);
    }
    
    printf("Consumer finished consuming %d items total\n", total_consumed);
    printf("Consumer process finished\n");
    
    shmdt(data);
    
    return 0;
}
