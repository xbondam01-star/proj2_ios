#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#include <string.h>
#include <stdarg.h>
#include <errno.h>
#include <limits.h>
#include <sys/mman.h>
#include <semaphore.h>
#include <fcntl.h>
#include <sys/wait.h>
#include <time.h>

#define MAP_FLAGS MAP_SHARED | MAP_ANONYMOUS
#define PROT_FLAGS PROT_READ | PROT_WRITE

typedef struct {
    int action_counter;
    int visitors_unserved;
    int is_park_open;
    int current_ride_capacity;
    int boarding_counter;
    int unboarding_counter;
    int load_ticket_dispenser;
    int current_unload_ticket;
    int V; 


    sem_t sem_print;
    sem_t sem_mutex;
    sem_t sem_cart_ready;
    sem_t sem_dispatch_load;
    sem_t sem_cart_departed;
    sem_t sem_boardQueue;
    sem_t sem_allAboard;
    sem_t sem_unboardQueue;
    sem_t sem_allAshore;
    sem_t sem_unload_turn[100]; 
} SharedMem;


SharedMem *shared;
FILE *output_file;


static int parse_int_arg(const char *arg, int *out) {
    char *end;
    errno = 0;
    long val = strtol(arg, &end, 10);
    if (errno == ERANGE || end == arg || *end != '\0' || val < INT_MIN || val > INT_MAX)
        return 0;
    *out = (int)val;
    return 1;
}


#define PARSE_ARG(idx, var, label)                                    \
    do {                                                              \
        if (!parse_int_arg(argv[(idx)], &(var))) {                    \
            fprintf(stderr, "Error: Invalid " label " argument\n");  \
            return 1;                                                 \
        }                                                             \
    } while (0)


#define CHECK_RANGE(var, lo, hi, msg)                                 \
    do {                                                              \
        if ((var) < (lo) || (var) > (hi)) {                           \
            fprintf(stderr, "Error: " msg "\n");                      \
            return 1;                                                 \
        }                                                             \
    } while (0)


void cleanup() {
    if (output_file != NULL) {
        fclose(output_file);
        output_file = NULL;
    }
    if (shared != NULL) {

        sem_t *sems[] = {
            &shared->sem_print, &shared->sem_mutex, &shared->sem_cart_ready,
            &shared->sem_dispatch_load, &shared->sem_cart_departed,
            &shared->sem_boardQueue, &shared->sem_allAboard,
            &shared->sem_unboardQueue, &shared->sem_allAshore,
        };
        for (int i = 0; i < (int)(sizeof(sems) / sizeof(sems[0])); i++)
            sem_destroy(sems[i]);
        for (int i = 0; i < shared->V; i++)
            sem_destroy(&shared->sem_unload_turn[i]);
        munmap(shared, sizeof(SharedMem));
        shared = NULL;
    }
}


void protected_print(const char *format, ...) {
    va_list args;
    sem_wait(&shared->sem_print);

    fprintf(output_file, "%d: ", shared->action_counter++);

    va_start(args, format);
    vfprintf(output_file, format, args);
    va_end(args);

    fprintf(output_file, "\n");
    fflush(output_file);

    sem_post(&shared->sem_print);
}


static int fork_children(int count, pid_t *pids, void (*worker)(int, void *), void *ctx) {
    for (int i = 0; i < count; i++) {
        pid_t pid = fork();
        if (pid == 0) {
            worker(i + 1, ctx);
            _exit(0); // safety net
        } else if (pid < 0) {
            fprintf(stderr, "Error: fork failed\n");
            return -1;
        }
        pids[i] = pid;
    }
    return 0;
}

static void wait_all(pid_t *pids, int count) {
    for (int i = 0; i < count; i++)
        waitpid(pids[i], NULL, 0);
}


typedef struct { int V; int K; int TV; int TN; int O; } Params;

void visitor_worker(int id, void *ctx) {
    Params *p = ctx;
    srand(time(NULL) ^ getpid());
    protected_print("N %d: started", id);

    usleep(rand() % (p->TN + 1));

    protected_print("N %d: queue", id);

    sem_wait(&shared->sem_boardQueue);
    protected_print("N %d: boarding", id);

    sem_wait(&shared->sem_mutex);
    shared->boarding_counter++;
    if (shared->boarding_counter == shared->current_ride_capacity)
        sem_post(&shared->sem_allAboard);
    sem_post(&shared->sem_mutex);

    sem_wait(&shared->sem_unboardQueue);
    protected_print("N %d: leaving", id);

    sem_wait(&shared->sem_mutex);
    shared->unboarding_counter++;
    if (shared->unboarding_counter == shared->current_ride_capacity)
        sem_post(&shared->sem_allAshore);
    sem_post(&shared->sem_mutex);

    _exit(0);
}

void dispatcher_worker(int id, void *ctx) {
    (void)id;
    Params *p = ctx;
    srand(time(NULL) ^ getpid());
    protected_print("D: started");

    while (1) {
        sem_wait(&shared->sem_cart_ready);
        protected_print("D: next cart");

        sem_post(&shared->sem_dispatch_load);

        sem_wait(&shared->sem_cart_departed);

        sem_wait(&shared->sem_mutex);
        int unserved = shared->visitors_unserved;
        sem_post(&shared->sem_mutex);

        if (unserved == 0) {
            protected_print("D: closing");
            sem_wait(&shared->sem_mutex);
            shared->is_park_open = 0;
            sem_post(&shared->sem_mutex);

            for (int i = 0; i < p->V; i++)
                sem_post(&shared->sem_dispatch_load);
            break;
        }

        usleep(p->O);
    }

    _exit(0);
}

// Cart process
void cart_worker(int id, void *ctx) {
    Params *p = ctx;
    srand(time(NULL) ^ getpid());
    protected_print("V %d: started", id);

    while (1) {
        sem_post(&shared->sem_cart_ready);

        sem_wait(&shared->sem_dispatch_load);

        sem_wait(&shared->sem_mutex);
        if (shared->is_park_open == 0) {
            sem_post(&shared->sem_mutex);
            protected_print("V %d: closed", id);
            _exit(0);
        }

        int M = (p->K < shared->visitors_unserved) ? p->K : shared->visitors_unserved;
        shared->visitors_unserved -= M;
        shared->current_ride_capacity = M;
        shared->boarding_counter = 0;

        int my_load_ticket = shared->load_ticket_dispenser++;
        sem_post(&shared->sem_mutex);

        protected_print("V %d: boarding started", id);
        for (int i = 0; i < M; i++)
            sem_post(&shared->sem_boardQueue);
        if (M > 0)
            sem_wait(&shared->sem_allAboard);
        protected_print("V %d: boarding complete", id);

        sem_post(&shared->sem_cart_departed);

        if (p->TV > 0) {
            int ride_time = (p->TV / 2) + (rand() % (p->TV - p->TV / 2 + 1));
            usleep(ride_time);
        }

        sem_wait(&shared->sem_mutex);
        while (my_load_ticket != shared->current_unload_ticket) {
            sem_post(&shared->sem_mutex);
            sem_wait(&shared->sem_unload_turn[my_load_ticket % p->V]);
            sem_wait(&shared->sem_mutex);
        }

        shared->unboarding_counter = 0;
        sem_post(&shared->sem_mutex);

        protected_print("V %d: leaving started", id);
        for (int i = 0; i < M; i++)
            sem_post(&shared->sem_unboardQueue);
        if (M > 0)
            sem_wait(&shared->sem_allAshore);
        protected_print("V %d: leaving complete", id);

        sem_wait(&shared->sem_mutex);
        shared->current_unload_ticket++;
        sem_post(&shared->sem_unload_turn[(shared->current_unload_ticket) % p->V]);
        sem_post(&shared->sem_mutex);
    }

    _exit(0);
}

int main(int argc, char *argv[]) {
    if (argc != 7) {
        fprintf(stderr, "Error: Expected 6 arguments\n");
        return 1;
    }

    int V, N, K, TV, TN, O;
    PARSE_ARG(1, V,  "V");
    PARSE_ARG(2, N,  "N");
    PARSE_ARG(3, K,  "K");
    PARSE_ARG(4, TV, "TV");
    PARSE_ARG(5, TN, "TN");
    PARSE_ARG(6, O,  "O");

    CHECK_RANGE(V,  1,  9,    "V must be 0 < V < 10");
    CHECK_RANGE(N,  1,  9999, "N must be 0 < N < 10000");
    CHECK_RANGE(K,  4,  40,   "K must be 4 <= K <= 40");
    CHECK_RANGE(TV, 0,  1000, "TV must be 0 <= TV <= 1000");
    CHECK_RANGE(TN, 0,  1000, "TN must be 0 <= TN <= 1000");
    CHECK_RANGE(O,  1,  100,  "O must be 0 < O <= 100");

    output_file = fopen("proj2.out", "w");
    if (output_file == NULL) {
        fprintf(stderr, "Error: Cannot open output file\n");
        return 1;
    }

    shared = mmap(NULL, sizeof(SharedMem), PROT_FLAGS, MAP_FLAGS, -1, 0);
    if (shared == MAP_FAILED) {
        fprintf(stderr, "Error: mmap failed\n");
        fclose(output_file);
        return 1;
    }

    *shared = (SharedMem){
        .action_counter = 1,
        .visitors_unserved = N,
        .is_park_open = 1,
        .V = V,
    };

    struct { sem_t *sem; int value; } sem_inits[] = {
        { &shared->sem_print,          1 },
        { &shared->sem_mutex,          1 },
        { &shared->sem_cart_ready,     0 },
        { &shared->sem_dispatch_load,  0 },
        { &shared->sem_cart_departed,  0 },
        { &shared->sem_boardQueue,     0 },
        { &shared->sem_allAboard,      0 },
        { &shared->sem_unboardQueue,   0 },
        { &shared->sem_allAshore,      0 },
    };
    for (int i = 0; i < (int)(sizeof(sem_inits) / sizeof(sem_inits[0])); i++)
        sem_init(sem_inits[i].sem, 1, sem_inits[i].value);
    for (int i = 0; i < V; i++)
        sem_init(&shared->sem_unload_turn[i], 1, 0);

    Params params = { .V = V, .K = K, .TV = TV, .TN = TN, .O = O };

    pid_t dispatcher_pid;
    if (fork_children(1, &dispatcher_pid, dispatcher_worker, &params) < 0) {
        cleanup();
        return 1;
    }

    pid_t *cart_pids = malloc(V * sizeof(pid_t));
    pid_t *visitor_pids = malloc(N * sizeof(pid_t));
    if (!cart_pids || !visitor_pids) {
        fprintf(stderr, "Error: malloc failed\n");
        free(cart_pids);
        free(visitor_pids);
        cleanup();
        return 1;
    }

    if (fork_children(V, cart_pids, cart_worker, &params) < 0 ||
        fork_children(N, visitor_pids, visitor_worker, &params) < 0) {
        free(cart_pids);
        free(visitor_pids);
        cleanup();
        return 1;
    }

    waitpid(dispatcher_pid, NULL, 0);
    wait_all(cart_pids, V);
    wait_all(visitor_pids, N);

    free(cart_pids);
    free(visitor_pids);
    cleanup();

    return 0;
}
