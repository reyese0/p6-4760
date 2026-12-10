#include <errno.h>
#include <signal.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/ipc.h>
#include <sys/msg.h>
#include <sys/shm.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>

#include "shared.h"

#define LOOP_STEP_NS 10000000U
#define MEMORY_ACCESS_NS 100U
#define HALF_SECOND_NS 500000000U
#define DISK_SERVICE_NS 14000000U

typedef struct {
    int occupied;
    pid_t pid;
    unsigned int startSeconds;
    unsigned int startNano;
    unsigned int eventWaitSec;
    unsigned int eventWaitNano;
    int blocked;
    int pendingPage;
    int pendingAddress;
    int pendingAction;
    int pageTable[PAGES_PER_PROCESS];
    unsigned long accesses;
    unsigned long pageFaults;
    unsigned long long memoryTimeNs;
} PCB;

typedef struct {
    int occupied;
    int reserved;
    int dirty;
    int process;
    int page;
    unsigned int LRUs;
    unsigned int LRUn;
} Frame;

typedef struct {
    int pcbIndex;
    int page;
    int address;
    int action;
    int frame;
    unsigned int serviceNs;
    unsigned int readySeconds;
    unsigned int readyNano;
} DiskRequest;

static FILE *logFile = NULL;
static const char *logFileName = "oss.log";
static MyClock *myClock = NULL;
static int shmId = -1;
static int msgId = -1;
static PCB processTable[MAX_PCBS];
static Frame frameTable[FRAME_COUNT];
static DiskRequest diskQueue[MAX_PCBS * 2];
static int diskHead = 0;
static int diskTail = 0;
static int diskCount = 0;
static volatile sig_atomic_t running = 1;

static int totalToLaunch = 20;
static int maxSimultaneous = 5;
static double timeLimit = 1.0;
static double launchInterval = 0.1;

static int launched = 0;
static int active = 0;
static int nextScheduleIndex = 0;
static unsigned int nextLaunchSec = 0;
static unsigned int nextLaunchNano = 0;
static unsigned int nextTableSec = 0;
static unsigned int nextTableNano = HALF_SECOND_NS;

static unsigned long totalRequests = 0;
static unsigned long totalReads = 0;
static unsigned long totalWrites = 0;
static unsigned long totalPageFaults = 0;
static unsigned long dirtyBitFlips = 0;

static void log_both(const char *fmt, ...) {
    va_list args;
    va_list copy;

    va_start(args, fmt);
    va_copy(copy, args);
    vprintf(fmt, args);
    if (logFile != NULL) {
        vfprintf(logFile, fmt, copy);
        fflush(logFile);
    }
    va_end(copy);
    va_end(args);
    fflush(stdout);
}

static void print_help(void) {
    printf("Usage: oss [-h] [-n proc] [-s simul] [-t timeLimitForChildren] [-i fractionOfSecondToLaunchChildren] [-f logfile]\n");
    printf("  -h        Show help\n");
    printf("  -n proc   Total number of child processes to launch (max %d)\n", MAX_TOTAL_PROCESSES);
    printf("  -s simul  Maximum children allowed simultaneously (max %d)\n", MAX_PCBS);
    printf("  -t value  Maximum simulated seconds a child may exist\n");
    printf("  -i value  Simulated seconds between launch attempts\n");
    printf("  -f file   Log file name\n");
}

static int compare_time(unsigned int leftSec, unsigned int leftNano, unsigned int rightSec, unsigned int rightNano) {
    if (leftSec != rightSec) {
        return leftSec < rightSec ? -1 : 1;
    }
    if (leftNano != rightNano) {
        return leftNano < rightNano ? -1 : 1;
    }
    return 0;
}

static void add_ns(unsigned int *sec, unsigned int *nano, unsigned int ns) {
    *nano += ns;
    while (*nano >= BILLION) {
        (*sec)++;
        *nano -= BILLION;
    }
}

static void add_seconds_to_time(unsigned int sec, unsigned int nano, double add, unsigned int *outSec, unsigned int *outNano) {
    unsigned int whole = (unsigned int)add;
    unsigned int frac = (unsigned int)((add - whole) * BILLION);

    *outSec = sec + whole;
    *outNano = nano + frac;
    if (*outNano >= BILLION) {
        (*outSec)++;
        *outNano -= BILLION;
    }
}

static int current_time_reached(unsigned int sec, unsigned int nano) {
    return compare_time(myClock->seconds, myClock->nanoseconds, sec, nano) >= 0;
}

static void cleanup_ipc(void) {
    if (myClock != NULL && myClock != (void *)-1) {
        shmdt(myClock);
        myClock = NULL;
    }
    if (shmId != -1) {
        shmctl(shmId, IPC_RMID, NULL);
        shmId = -1;
    }
    if (msgId != -1) {
        msgctl(msgId, IPC_RMID, NULL);
        msgId = -1;
    }
    if (logFile != NULL) {
        fclose(logFile);
        logFile = NULL;
    }
}

static void signal_handler(int sig) {
    printf("\nReceived SIGALRM (5 second timeout). Cleaning up...\n");
    
    // Send kill signal to all children based on their PIDs in process table
    for (int i = 0; i < MAX_PCBS; i++) {
        if (processTable[i].occupied && processTable[i].pid > 0) {
            printf("Killing child process %d\n", processTable[i].pid);
            kill(processTable[i].pid, SIGTERM);
        }
    }
    running = 0;
    printf("OSS terminated due to 5 second timeout\n");
    exit(1);
}

static void init_pcb(int index) {
    memset(&processTable[index], 0, sizeof(PCB));
    processTable[index].pendingPage = -1;
    processTable[index].pendingAddress = -1;
    processTable[index].pendingAction = MEM_READ;
    for (int i = 0; i < PAGES_PER_PROCESS; i++) {
        processTable[index].pageTable[i] = -1;
    }
}

static int find_free_pcb(void) {
    for (int i = 0; i < MAX_PCBS; i++) {
        if (!processTable[i].occupied) {
            return i;
        }
    }
    return -1;
}

static void send_worker_message(int index, int command) {
    OssMessage out;

    if (!processTable[index].occupied || processTable[index].pid <= 0) {
        return;
    }

    out.mtype = (long)processTable[index].pid;
    out.pcbIndex = index;
    out.command = command;
    if (msgsnd(msgId, &out, sizeof(OssMessage) - sizeof(long), 0) == -1 && errno != EIDRM) {
        perror("oss msgsnd");
    }
}

static int find_free_frame(void) {
    // A frame is available only if it is empty and not already promised to a pending disk request
    for (int i = 0; i < FRAME_COUNT; i++) {
        if (!frameTable[i].occupied && !frameTable[i].reserved) {
            return i;
        }
    }
    return -1;
}

static int select_lru_frame(void) {
    int victim = -1;

    // LRU - select the occupied frame with the oldest reference timestamp
    for (int frame = 0; frame < FRAME_COUNT; frame++) {
        if (!frameTable[frame].occupied) {
            continue;
        }
        if (victim < 0 ||
            compare_time(frameTable[frame].LRUs, frameTable[frame].LRUn,
                         frameTable[victim].LRUs, frameTable[victim].LRUn) < 0) {
            victim = frame;
        }
    }
    return victim;
}

static void touch_frame(int frame) {
    frameTable[frame].LRUs = myClock->seconds;
    frameTable[frame].LRUn = myClock->nanoseconds;
}

static void release_process_frames(int index) {
    for (int page = 0; page < PAGES_PER_PROCESS; page++) {
        processTable[index].pageTable[page] = -1;
    }

    // Free any physical frames owned or reserved by this process
    for (int frame = 0; frame < FRAME_COUNT; frame++) {
        if ((frameTable[frame].occupied || frameTable[frame].reserved) &&
            frameTable[frame].process == index) {
            frameTable[frame].occupied = 0;
            frameTable[frame].reserved = 0;
            frameTable[frame].dirty = 0;
            frameTable[frame].process = -1;
            frameTable[frame].page = -1;
            frameTable[frame].LRUs = 0;
            frameTable[frame].LRUn = 0;
        }
    }
}

static void terminate_process(int index) {
    double effective = 0.0;

    if (processTable[index].accesses > 0) {
        effective = (double)processTable[index].memoryTimeNs / (double)processTable[index].accesses;
    }

    log_both("oss: P%d terminating at time %u:%09u after %lu memory accesses, EMAT %.2f ns\n",
             index, myClock->seconds, myClock->nanoseconds,
             processTable[index].accesses, effective);

    release_process_frames(index);
    waitpid(processTable[index].pid, NULL, 0);
    init_pcb(index);
    if (active > 0) {
        active--;
    }
}

static void launch_child(void) {
    int index = find_free_pcb();
    pid_t pid;
    char indexArg[16];
    char limitArg[32];

    if (index < 0 || active >= maxSimultaneous || launched >= totalToLaunch) {
        return;
    }

    pid = fork();
    if (pid == -1) {
        perror("fork");
        return;
    }

    if (pid == 0) {
        snprintf(indexArg, sizeof(indexArg), "%d", index);
        snprintf(limitArg, sizeof(limitArg), "%.6f", timeLimit);
        execl("./user", "user", indexArg, limitArg, (char *)NULL);
        perror("execl user");
        _exit(EXIT_FAILURE);
    }

    init_pcb(index);
    processTable[index].occupied = 1;
    processTable[index].pid = pid;
    processTable[index].startSeconds = myClock->seconds;
    processTable[index].startNano = myClock->nanoseconds;
    launched++;
    active++;

    log_both("oss: launched P%d pid %d at time %u:%09u\n", index, (int)pid, myClock->seconds, myClock->nanoseconds);
}

static int select_unblocked_process(void) {
    for (int count = 0; count < MAX_PCBS; count++) {
        int index = (nextScheduleIndex + count) % MAX_PCBS;
        if (processTable[index].occupied && !processTable[index].blocked) {
            nextScheduleIndex = (index + 1) % MAX_PCBS;
            return index;
        }
    }
    return -1;
}

static int has_unblocked_process(void) {
    for (int i = 0; i < MAX_PCBS; i++) {
        if (processTable[i].occupied && !processTable[i].blocked) {
            return 1;
        }
    }
    return 0;
}

static void set_head_ready_time(void) {
    if (diskCount <= 0) {
        return;
    }

    // Disk service starts only when a request reaches the head of the device queue
    diskQueue[diskHead].readySeconds = myClock->seconds;
    diskQueue[diskHead].readyNano = myClock->nanoseconds;
    add_ns(&diskQueue[diskHead].readySeconds, &diskQueue[diskHead].readyNano, diskQueue[diskHead].serviceNs);
}

static void enqueue_disk_request(DiskRequest request) {
    int wasEmpty = diskCount == 0;

    diskQueue[diskTail] = request;
    diskTail = (diskTail + 1) % (MAX_PCBS * 2);
    diskCount++;
    if (wasEmpty) {
        set_head_ready_time();
        processTable[diskQueue[diskHead].pcbIndex].eventWaitSec = diskQueue[diskHead].readySeconds;
        processTable[diskQueue[diskHead].pcbIndex].eventWaitNano = diskQueue[diskHead].readyNano;
    }
}

static void complete_disk_requests(void) {
    while (diskCount > 0 &&
           current_time_reached(diskQueue[diskHead].readySeconds, diskQueue[diskHead].readyNano)) {
        DiskRequest request = diskQueue[diskHead];
        PCB *pcb = &processTable[request.pcbIndex];
        Frame *frame = &frameTable[request.frame];

        diskHead = (diskHead + 1) % (MAX_PCBS * 2);
        diskCount--;

        if (request.pcbIndex >= 0 && request.pcbIndex < MAX_PCBS && pcb->occupied) {
            frame->occupied = 1;
            frame->reserved = 0;
            frame->dirty = request.action == MEM_WRITE;
            if (request.action == MEM_WRITE) {
                dirtyBitFlips++;
            }
            frame->process = request.pcbIndex;
            frame->page = request.page;
            pcb->pageTable[request.page] = request.frame;
            pcb->blocked = 0;
            pcb->pendingPage = -1;
            pcb->pendingAddress = -1;
            pcb->pendingAction = MEM_READ;
            pcb->memoryTimeNs += request.serviceNs;

            // The page has just been referenced by the waiting process
            touch_frame(request.frame);

            log_both("oss: Indicating to P%d that %s has happened to address %05d at time %u:%09u\n",
                     request.pcbIndex,
                     request.action == MEM_WRITE ? "write" : "read",
                     request.address, myClock->seconds, myClock->nanoseconds);
        }

        if (diskCount > 0) {
            set_head_ready_time();
            processTable[diskQueue[diskHead].pcbIndex].eventWaitSec = diskQueue[diskHead].readySeconds;
            processTable[diskQueue[diskHead].pcbIndex].eventWaitNano = diskQueue[diskHead].readyNano;
        }
    }
}

static void queue_page_fault(int index, int address, int action, int page) {
    DiskRequest request;
    int frame = find_free_frame();
    unsigned int serviceNs = DISK_SERVICE_NS;

    // Prefer an unused frame
    if (frame < 0) {
        frame = select_lru_frame();
    }

    if (frame < 0) {
        return;
    }

    if (frameTable[frame].occupied) {
        int oldProcess = frameTable[frame].process;
        int oldPage = frameTable[frame].page;

        log_both("oss: Clearing frame %d and swapping in P%d page %d\n", frame, index, page);
        if (frameTable[frame].dirty) {
            serviceNs += DISK_SERVICE_NS;
            log_both("oss: Dirty bit of frame %d set, adding additional time to the clock\n", frame);
        }
        if (oldProcess >= 0 && oldProcess < MAX_PCBS &&
            oldPage >= 0 && oldPage < PAGES_PER_PROCESS) {
            processTable[oldProcess].pageTable[oldPage] = -1;
        }
    } else {
        log_both("oss: Using empty frame %d and swapping in P%d page %d\n", frame, index, page);
    }

    frameTable[frame].occupied = 0;
    frameTable[frame].reserved = 1;
    frameTable[frame].dirty = 0;
    frameTable[frame].process = index;
    frameTable[frame].page = page;
    frameTable[frame].LRUs = 0;
    frameTable[frame].LRUn = 0;

    processTable[index].blocked = 1;
    processTable[index].pendingPage = page;
    processTable[index].pendingAddress = address;
    processTable[index].pendingAction = action;
    processTable[index].eventWaitSec = 0;
    processTable[index].eventWaitNano = 0;

    request.pcbIndex = index;
    request.page = page;
    request.address = address;
    request.action = action;
    request.frame = frame;
    request.serviceNs = serviceNs;
    request.readySeconds = 0;
    request.readyNano = 0;
    enqueue_disk_request(request);
}

static void handle_user_message(const UserMessage *msg) {
    int index = msg->pcbIndex;
    int address = msg->address;
    int action = msg->action;
    int page;
    int frame;

    if (index < 0 || index >= MAX_PCBS || !processTable[index].occupied) {
        return;
    }

    if (action == MEM_TERMINATE) {
        terminate_process(index);
        return;
    }

    if (address < 0 || address >= PROCESS_MEMORY_SIZE ||
        (action != MEM_READ && action != MEM_WRITE)) {
        log_both("oss: Ignoring invalid request from P%d at time %u:%09u\n", index, myClock->seconds, myClock->nanoseconds);
        send_worker_message(index, OSS_CONTINUE);
        return;
    }

    page = address / PAGE_SIZE;
    frame = processTable[index].pageTable[page];
    totalRequests++;
    processTable[index].accesses++;
    if (action == MEM_WRITE) {
        totalWrites++;
    } else {
        totalReads++;
    }

    log_both("oss: P%d requesting %s of address %05d at time %u:%09u\n",
             index, action == MEM_WRITE ? "write" : "read",
             address, myClock->seconds, myClock->nanoseconds);

    if (frame >= 0 && frame < FRAME_COUNT && frameTable[frame].occupied &&
        frameTable[frame].process == index && frameTable[frame].page == page) {
        add_ns(&myClock->seconds, &myClock->nanoseconds, MEMORY_ACCESS_NS);
        processTable[index].memoryTimeNs += MEMORY_ACCESS_NS;
        if (action == MEM_WRITE) {
            if (!frameTable[frame].dirty) {
                frameTable[frame].dirty = 1;
                dirtyBitFlips++;
            }
            log_both("oss: Address %05d in frame %d, writing data to frame at time %u:%09u\n",
                     address, frame, myClock->seconds, myClock->nanoseconds);
        } else {
            log_both("oss: Address %05d in frame %d, giving data to P%d at time %u:%09u\n",
                     address, frame, index, myClock->seconds, myClock->nanoseconds);
        }
        return;
    }

    // OSS blocks the worker, reserves a frame, and queues simulated disk service to load the page
    totalPageFaults++;
    processTable[index].pageFaults++;
    log_both("oss: Address %05d is not in a frame, pagefault\n", address);
    queue_page_fault(index, address, action, page);
}

int main(int argc, char *argv[]) {
    int opt;

    while ((opt = getopt(argc, argv, "hn:s:t:i:f:")) != -1) {
        switch (opt) {
            case 'h':
                print_help();
                exit(EXIT_SUCCESS);
            case 'n':
                totalToLaunch = atoi(optarg);
                break;
            case 's':
                maxSimultaneous = atoi(optarg);
                break;
            case 't':
                timeLimit = atof(optarg);
                break;
            case 'i':
                launchInterval = atof(optarg);
                break;
            case 'f':
                logFileName = optarg;
                break;
            default:
                print_help();
                exit(EXIT_FAILURE);
        }
    }

    if (totalToLaunch < 1) {
        totalToLaunch = 1;
    }
    if (totalToLaunch > MAX_TOTAL_PROCESSES) {
        totalToLaunch = MAX_TOTAL_PROCESSES;
    }
    if (maxSimultaneous < 1) {
        maxSimultaneous = 1;
    }
    if (maxSimultaneous > MAX_PCBS) {
        maxSimultaneous = MAX_PCBS;
    }
    if (timeLimit <= 0.0) {
        timeLimit = 1.0;
    }
    if (launchInterval < 0.0) {
        launchInterval = 0.0;
    }

    signal(SIGINT, signal_handler);
    signal(SIGTERM, signal_handler);
    signal(SIGALRM, signal_handler);

    logFile = fopen(logFileName, "w");
    if (logFile == NULL) {
        perror("fopen");
        return EXIT_FAILURE;
    }

    for (int i = 0; i < MAX_PCBS; i++) {
        init_pcb(i);
    }
    for (int i = 0; i < FRAME_COUNT; i++) {
        frameTable[i].occupied = 0;
        frameTable[i].reserved = 0;
        frameTable[i].dirty = 0;
        frameTable[i].process = -1;
        frameTable[i].page = -1;
        frameTable[i].LRUs = 0;
        frameTable[i].LRUn = 0;
    }

    shmId = shmget(SHM_KEY, sizeof(MyClock), IPC_CREAT | 0666);
    if (shmId == -1) {
        perror("oss shmget");
        cleanup_ipc();
        return EXIT_FAILURE;
    }

    myClock = (MyClock *)shmat(shmId, NULL, 0);
    if (myClock == (void *)-1) {
        perror("oss shmat");
        cleanup_ipc();
        return EXIT_FAILURE;
    }

    myClock->seconds = 0;
    myClock->nanoseconds = 0;

    msgId = msgget(MSG_KEY, IPC_CREAT | 0666);
    if (msgId == -1) {
        perror("msgget in oss");
        cleanup_ipc();
        return EXIT_FAILURE;
    }

    alarm(5);

    while (running && (launched < totalToLaunch || active > 0)) {
        int status;
        pid_t pid;
        int index;

        while ((pid = waitpid(-1, &status, WNOHANG)) > 0) {
            for (int i = 0; i < MAX_PCBS; i++) {
                if (processTable[i].occupied && processTable[i].pid == pid) {
                    release_process_frames(i);
                    init_pcb(i);
                    if (active > 0) {
                        active--;
                    }
                    break;
                }
            }
        }

        if (launched < totalToLaunch && active < maxSimultaneous && current_time_reached(nextLaunchSec, nextLaunchNano)) {
            launch_child();
            add_seconds_to_time(myClock->seconds, myClock->nanoseconds, launchInterval, &nextLaunchSec, &nextLaunchNano);
        }

        complete_disk_requests();

        if (diskCount > 0 && !has_unblocked_process()) {
            if (compare_time(myClock->seconds, myClock->nanoseconds,
                            diskQueue[diskHead].readySeconds, diskQueue[diskHead].readyNano) < 0) {
                myClock->seconds = diskQueue[diskHead].readySeconds;
                myClock->nanoseconds = diskQueue[diskHead].readyNano;
            }

            complete_disk_requests();
        }

        add_ns(&myClock->seconds, &myClock->nanoseconds, LOOP_STEP_NS);

        index = select_unblocked_process();
        if (index >= 0) {
            UserMessage in;

            send_worker_message(index, OSS_CONTINUE);
            if (msgrcv(msgId, &in, sizeof(UserMessage) - sizeof(long), 1, 0) == -1) {
                if (errno != EINTR && errno != EIDRM) {
                    perror("oss msgrcv");
                }
            } else {
                handle_user_message(&in);
            }
        }

        complete_disk_requests();
        add_ns(&myClock->seconds, &myClock->nanoseconds, LOOP_STEP_NS);

        if (current_time_reached(nextTableSec, nextTableNano)) {
            log_both("\nProcess table at time %u:%09u\n", myClock->seconds, myClock->nanoseconds);
            log_both("Entry Occupied PID      StartS StartN     Blocked PendingAddr PendingPage\n");
            for (int i = 0; i < MAX_PCBS; i++) {
                log_both("%-5d %-8d %-8d %-6u %-10u %-7d %-11d %-11d\n", i,
                        processTable[i].occupied,
                        processTable[i].occupied ? (int)processTable[i].pid : 0,
                        processTable[i].startSeconds,
                        processTable[i].startNano,
                        processTable[i].blocked,
                        processTable[i].pendingAddress,
                        processTable[i].pendingPage);
            }

            log_both("Blocked processes:");
            for (int i = 0; i < MAX_PCBS; i++) {
                if (processTable[i].occupied && processTable[i].blocked) {
                    log_both(" P%d(addr %d page %d)", i, processTable[i].pendingAddress, processTable[i].pendingPage);
                }
            }
            log_both("\n");

            // Print memory layout
            log_both("\nCurrent memory layout at time %u:%09u is:\n", myClock->seconds, myClock->nanoseconds);
            log_both("Occupied DirtyBit Process Page LRUs LRUn\n");
            for (int i = 0; i < FRAME_COUNT; i++) {
                if (frameTable[i].occupied) {
                    log_both("Frame %-2d: Yes %d %d %d %u %u\n", i, frameTable[i].dirty, frameTable[i].process, frameTable[i].page, frameTable[i].LRUs, frameTable[i].LRUn);
                } else if (frameTable[i].reserved) {
                    log_both("Frame %-2d: Rsv %d %d %d %u %u\n", i, frameTable[i].dirty, frameTable[i].process, frameTable[i].page, frameTable[i].LRUs, frameTable[i].LRUn);
                } else {
                    log_both("Frame %-2d: No  0 -1 -1 0 0\n", i);
                }
            }

            for (int i = 0; i < MAX_PCBS; i++) {
                if (!processTable[i].occupied) {
                    continue;
                }
                log_both("P%d page table: [", i);
                for (int page = 0; page < PAGES_PER_PROCESS; page++) {
                    log_both(" %d", processTable[i].pageTable[page]);
                }
                log_both(" ]\n");
            }

            log_both("\n");

            add_ns(&nextTableSec, &nextTableNano, HALF_SECOND_NS);
        }
    }

    for (int i = 0; i < MAX_PCBS; i++) {
        if (processTable[i].occupied && processTable[i].pid > 0) {
            kill(processTable[i].pid, SIGTERM);
        }
    }
    while (waitpid(-1, NULL, 0) > 0) {
    }

    log_both("\nOSS ending report\n");
    log_both("Total memory requests: %lu\n", totalRequests);
    log_both("Total reads: %lu\n", totalReads);
    log_both("Total writes: %lu\n", totalWrites);
    log_both("Total page faults: %lu\n", totalPageFaults);
    log_both("Total dirty bit flips: %lu\n", dirtyBitFlips);
    if (totalRequests > 0) {
        log_both("Page fault percentage: %.2f%%\n", (100.0 * (double)totalPageFaults) / (double)totalRequests);
    } else {
        log_both("Page fault percentage: 0.00%%\n");
    }

    cleanup_ipc();
    return EXIT_SUCCESS;
}