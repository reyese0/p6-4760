#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/ipc.h>
#include <sys/msg.h>
#include <sys/shm.h>
#include <time.h>
#include <unistd.h>

#include "shared.h"

// Return true once the worker's maximum simulated lifetime has expired
static int time_reached(const MyClock *myClock, unsigned int endSec, unsigned int endNano) {
    return myClock->seconds > endSec || (myClock->seconds == endSec && myClock->nanoseconds >= endNano);
}

// Convert a fractional number of seconds into the clock's format
static void add_seconds(unsigned int sec, unsigned int nano, double add, unsigned int *outSec, unsigned int *outNano) {
    unsigned int whole = (unsigned int)add;
    unsigned int frac = (unsigned int)((add - whole) * BILLION);

    *outSec = sec + whole;
    *outNano = nano + frac;
    if (*outNano >= BILLION) {
        (*outSec)++;
        *outNano -= BILLION;
    }
}

int main(int argc, char *argv[]) {
    int pcbIndex;
    double maxLifetime;
    int shmId;
    int msgId;
    MyClock *myClock;
    unsigned int endSec;
    unsigned int endNano;

    if (argc < 3) {
        fprintf(stderr, "user: missing arguments\n");
        return EXIT_FAILURE;
    }

    pcbIndex = atoi(argv[1]);
    maxLifetime = atof(argv[2]);
    if (pcbIndex < 0 || pcbIndex >= MAX_PCBS || maxLifetime <= 0.0) {
        return EXIT_FAILURE;
    }

    shmId = shmget(SHM_KEY, sizeof(MyClock), 0666);
    if (shmId == -1) {
        perror("user shmget");
        return EXIT_FAILURE;
    }

    myClock = (MyClock *)shmat(shmId, NULL, 0);
    if (myClock == (void *)-1) {
        perror("user shmat");
        return EXIT_FAILURE;
    }

    msgId = msgget(MSG_KEY, 0666);
    if (msgId == -1) {
        perror("msgget in child");
        shmdt(myClock);
        return EXIT_FAILURE;
    }

    srand((unsigned int)(time(NULL) ^ getpid() ^ (pcbIndex << 8)));
    add_seconds(myClock->seconds, myClock->nanoseconds, maxLifetime, &endSec, &endNano);

    while (1) {
        OssMessage in;
        UserMessage out;
        int page;
        int offset;

        if (msgrcv(msgId, &in, sizeof(OssMessage) - sizeof(long), (long)getpid(), 0) == -1) {
            if (errno == EINTR) {
                continue;
            }
            break;
        }

        if (in.command == OSS_TERMINATE || time_reached(myClock, endSec, endNano)) {
            out.mtype = 1;
            out.pcbIndex = pcbIndex;
            out.action = MEM_TERMINATE;
            out.address = -1;
            msgsnd(msgId, &out, sizeof(UserMessage) - sizeof(long), 0);
            break;
        }

        // Pick a virtual address by choosing a page and an offset within that page
        page = rand() % PAGES_PER_PROCESS;
        offset = rand() % PAGE_SIZE;
        out.mtype = 1;
        out.pcbIndex = pcbIndex;    
        out.action = ((rand() % 100) < 75) ? MEM_READ : MEM_WRITE;  // Reads are more common than writes
        out.address = (page * PAGE_SIZE) + offset;
        msgsnd(msgId, &out, sizeof(UserMessage) - sizeof(long), 0);
    }

    shmdt(myClock);
    return EXIT_SUCCESS;
}
