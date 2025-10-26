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
#define NUM_PRODUCER_THREADS 3

// struct shared memory
typedef struct {
    int buffer[BUFFER_SIZE];
    int in;
    int out;
    int count;
} shared_data_t;

// global vars
int shmid;
int semid;
shared_data_t *data;
pthread_t producer_threads[NUM_PRODUCER_THREADS];
int total_produced = 0;

//semaphore usage
void sem_op(int semid, int sem_num, int op) {
    struct sembuf sem_buf;
    sem_buf.sem_num = sem_num;
    sem_buf.sem_op = op;
    sem_buf.sem_flg = 0;
    semop(semid, &sem_buf, 1);
}
// wait 
void sem_wait(int semid, int sem_num) {
    sem_op(semid, sem_num, -1);
}
// signal 
void sem_signal(int semid, int sem_num) {
    sem_op(semid, sem_num, 1);
}

// thread function
void* producer_thread(void* arg) {


    int id = *(int*)arg;
    int val = 1;
    int count = 0;
    printf("Producer thread %d started (TID: %p)\n", id, (void*)pthread_self());
    
    while (total_produced < MAX_ITEMS) { // keep producing until we hit the limit
        // wait for empty slot and get mutex
        sem_wait(semid, 0);
        sem_wait(semid, 2);
        
        // add item to buffer if there's space
        if (data->count < BUFFER_SIZE && total_produced < MAX_ITEMS) {
            data->buffer[data->in] = val;
            printf("Producer thread %d produced item %d at position %d\n", 
                   id, val, data->in);
            data->in = (data->in + 1) % BUFFER_SIZE;
            data->count++;
            val++;
            count++;
            total_produced++;
        }
        sem_signal(semid, 2);
        sem_signal(semid, 1);
        usleep(500000);
    }
    
    printf("Producer thread %d finished producing %d items\n", id, count);
    return NULL;
}

int main() {
    key_t key = 1234;
    int ids[NUM_PRODUCER_THREADS];
    int i;
    
    printf("Producer process started (PID: %d)\n", getpid());

    shmid = shmget(key, sizeof(shared_data_t), IPC_CREAT | 0666);// get shared memory
    if (shmid == -1) {
        perror("shmget failed");
        exit(1);
    }
    
    data = (shared_data_t*)shmat(shmid, NULL, 0);  // use shared memory
    if (data == (void*)-1) {
        perror("shmat failed");
        exit(1);
    }
    
    // create shared data
    data->in = 0;
    data->out = 0;
    data->count = 0;
    memset(data->buffer, 0, sizeof(data->buffer));
    
    //make semaphores
    semid = semget(key, 3, IPC_CREAT | 0666);
    if (semid == -1) {
        perror("semget failed");
        exit(1);
    }
    
    // init semaphores
    semctl(semid, 0, SETVAL, BUFFER_SIZE);
    semctl(semid, 1, SETVAL, 0);
    semctl(semid, 2, SETVAL, 1);
    
    printf("Creating %d producer threads\n", NUM_PRODUCER_THREADS);
    
    for (i = 0; i < NUM_PRODUCER_THREADS; i++) {// create threads
        ids[i] = i + 1;
        pthread_create(&producer_threads[i], NULL, producer_thread, &ids[i]);
    }
    
    for (i = 0; i < NUM_PRODUCER_THREADS; i++) { // wait for threads
        pthread_join(producer_threads[i], NULL);
    }
    
    printf("Producer finished producing %d items total\n", total_produced);
    printf("Producer process finished\n");
    
    shmdt(data);// clear chared memory
    
    return 0;
}
