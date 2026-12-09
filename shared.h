#ifndef SHARED_H
#define SHARED_H

#include <sys/types.h>

#define SHM_KEY 1234
#define MSG_KEY 2345

#define MAX_PCBS 20
#define MAX_TOTAL_PROCESSES 40
#define PAGE_SIZE 1024
#define PAGES_PER_PROCESS 32
#define PROCESS_MEMORY_SIZE (PAGE_SIZE * PAGES_PER_PROCESS)
#define FRAME_COUNT 64
#define BILLION 1000000000U

typedef struct {
    unsigned int seconds;
    unsigned int nanoseconds;
} MyClock;

// Message from oss to one worker
typedef struct {
    long mtype;
    int pcbIndex;
    int command;
} OssMessage;

// Message from a worker back to oss
typedef struct {
    long mtype;
    int pcbIndex;
    int action; // MEM_READ, MEM_WRITE, or MEM_TERMINATE
    int address;
} UserMessage;

enum {
    OSS_CONTINUE = 1,
    OSS_TERMINATE = 2
};

enum {
    MEM_TERMINATE = 0,
    MEM_READ = 1,
    MEM_WRITE = 2
};

#endif
