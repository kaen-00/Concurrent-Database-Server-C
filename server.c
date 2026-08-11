/* server.c — POSIX TCP server, pthread thread pool, protocol parser, + main() */
#define _POSIX_C_SOURCE 200809L
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <errno.h>
#include <assert.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <pthread.h>
#include "db.h"
#include "tx.h"

#define POOL_SIZE   8
#define MAX_LINE  512
#define DB_FILE   "database.db"
#define WAL_FILE  "database.wal"
#define BUF_FRAMES 128

/* ══════════════════════════════════════════════════════════
   Thread-safe job queue
   ══════════════════════════════════════════════════════════ */
typedef struct Job { int fd; struct Job *next; } Job;
typedef struct {
    Job            *head, *tail;
    pthread_mutex_t mu;
    pthread_cond_t  cv;
} Queue;

static Queue    q;
static BTree   *g_tree;

static void q_push(int fd) {
    Job *j = malloc(sizeof *j); j->fd = fd; j->next = NULL;
    pthread_mutex_lock(&q.mu);
    if (q.tail) q.tail->next = j; else q.head = j;
    q.tail = j;
    pthread_cond_signal(&q.cv);
    pthread_mutex_unlock(&q.mu);
}
static int q_pop(void) {
    pthread_mutex_lock(&q.mu);
    while (!q.head) pthread_cond_wait(&q.cv, &q.mu);
    Job *j = q.head; int fd = j->fd;
    q.head = j->next; if (!q.head) q.tail = NULL;
    free(j);
    pthread_mutex_unlock(&q.mu);
    return fd;
}

/* ══════════════════════════════════════════════════════════
   Protocol helpers
   ══════════════════════════════════════════════════════════ */
static bool read_line(int fd, char *buf, size_t max) {
    size_t i = 0;
    while (i < max-1) {
        char c; ssize_t n = read(fd, &c, 1);
        if (n <= 0) return false;
        if (c == '\n') { buf[i]='\0'; return true; }
        if (c != '\r') buf[i++] = c;
    }
    buf[i]='\0'; return true;
}

static void send_str(int fd, const char *s) {
    write(fd, s, strlen(s));
}

/* ══════════════════════════════════════════════════════════
   Worker thread: handles one client connection
   ══════════════════════════════════════════════════════════ */
static void *worker(void *arg) {
    (void)arg;
    for (;;) {
        int fd = q_pop();
        uint32_t txid = 0;
        char line[MAX_LINE];

        while (read_line(fd, line, MAX_LINE)) {
            /* trim trailing whitespace */
            int len = (int)strlen(line);
            while (len>0 && line[len-1]==' ') line[--len]='\0';

            if (!strcmp(line, "BEGIN")) {
                if (txid) { send_str(fd,"ERROR already in tx\n"); continue; }
                txid = tx_begin();
                char resp[32]; snprintf(resp,sizeof resp,"TXID %u\n",txid);
                send_str(fd, resp);

            } else if (!strcmp(line, "COMMIT")) {
                if (!txid) { send_str(fd,"ERROR no tx\n"); continue; }
                tx_commit(txid, g_tree->pm); txid=0;
                send_str(fd,"OK\n");

            } else if (!strcmp(line, "ABORT")) {
                if (!txid) { send_str(fd,"ERROR no tx\n"); continue; }
                tx_abort(txid, g_tree); txid=0;
                send_str(fd,"OK\n");

            } else if (!strncmp(line,"GET ",4)) {
                uint64_t key = strtoull(line+4,NULL,10);
                bool auto_tx = !txid;
                uint32_t atx = auto_tx ? tx_begin() : txid;

                if (!tx_lock(atx, g_tree->root, false)) {
                    if (auto_tx) tx_abort(atx,g_tree); else { tx_abort(txid,g_tree); txid=0; }
                    send_str(fd,"ABORTED\n"); continue;
                }
                uint8_t val[VALUE_SIZE];
                bool found = bt_get(g_tree, key, val);
                if (auto_tx) tx_commit(atx, g_tree->pm);

                if (found) {
                    char resp[VALUE_SIZE+16];
                    snprintf(resp,sizeof resp,"VALUE %s\n",(char*)val);
                    send_str(fd, resp);
                } else send_str(fd,"NOT_FOUND\n");

            } else if (!strncmp(line,"SET ",4)) {
                char *rest = line+4, *sp = strchr(rest,' ');
                if (!sp) { send_str(fd,"ERROR bad format\n"); continue; }
                *sp='\0';
                uint64_t key = strtoull(rest,NULL,10);
                char *valstr = sp+1;
                bool auto_tx = !txid;
                uint32_t atx = auto_tx ? tx_begin() : txid;

                if (!tx_lock(atx, g_tree->root, true)) {
                    if (auto_tx) tx_abort(atx,g_tree); else { tx_abort(txid,g_tree); txid=0; }
                    send_str(fd,"ABORTED\n"); continue;
                }
                uint8_t val[VALUE_SIZE], old[VALUE_SIZE];
                memset(val,0,VALUE_SIZE);
                strncpy((char*)val, valstr, VALUE_SIZE-1);
                bool exists = bt_get(g_tree, key, old);
                tx_log_write(atx, exists ? OP_UPDATE : OP_INSERT, key,
                             exists ? old : NULL, val);
                bt_put(g_tree, key, val);
                if (auto_tx) tx_commit(atx, g_tree->pm);
                send_str(fd,"OK\n");

            } else if (!strncmp(line,"DELETE ",7)) {
                uint64_t key = strtoull(line+7,NULL,10);
                bool auto_tx = !txid;
                uint32_t atx = auto_tx ? tx_begin() : txid;

                if (!tx_lock(atx, g_tree->root, true)) {
                    if (auto_tx) tx_abort(atx,g_tree); else { tx_abort(txid,g_tree); txid=0; }
                    send_str(fd,"ABORTED\n"); continue;
                }
                uint8_t old[VALUE_SIZE];
                bool found = bt_get(g_tree, key, old);
                if (found) {
                    tx_log_write(atx, OP_DELETE, key, old, NULL);
                    bt_del(g_tree, key);
                }
                if (auto_tx) tx_commit(atx, g_tree->pm);
                send_str(fd, found ? "OK\n" : "NOT_FOUND\n");

            } else {
                send_str(fd,"ERROR unknown command\n");
            }
        }

        if (txid) tx_abort(txid, g_tree);
        close(fd);
    }
    return NULL;
}

/* ══════════════════════════════════════════════════════════
   Test suite (no network, no threads)
   ══════════════════════════════════════════════════════════ */
static void run_tests(void) {
    remove("test.db"); remove("test.wal");
    printf("[TEST] opening db...\n");
    PageMgr *pm = pm_open("test.db", 64); assert(pm);
    BTree   *t  = bt_open(pm);            assert(t);
    tx_init("test.wal");

    /* basic insert / get */
    uint8_t val[VALUE_SIZE], ret[VALUE_SIZE];
    memset(val,0,VALUE_SIZE); strcpy((char*)val,"hello");
    assert(bt_put(t,1,val));
    assert(bt_get(t,1,ret));
    assert(!strcmp((char*)ret,"hello"));
    assert(!bt_get(t,99,NULL));

    /* delete */
    assert(bt_del(t,1));
    assert(!bt_get(t,1,NULL));
    printf("[TEST] B-Tree OK\n");

    /* committed transaction */
    uint32_t tx1 = tx_begin();
    memset(val,0,VALUE_SIZE); strcpy((char*)val,"tx1val");
    tx_lock(tx1, t->root, true);
    tx_log_write(tx1, OP_INSERT, 100, NULL, val);
    bt_put(t, 100, val);
    tx_commit(tx1, pm);

    /* aborted transaction */
    uint32_t tx2 = tx_begin();
    memset(val,0,VALUE_SIZE); strcpy((char*)val,"tx2val");
    tx_lock(tx2, t->root, true);
    tx_log_write(tx2, OP_INSERT, 200, NULL, val);
    bt_put(t, 200, val);
    tx_abort(tx2, t);
    assert(bt_get(t,100,ret));
    assert(!bt_get(t,200,NULL));
    printf("[TEST] Commit/Abort OK\n");

    /* crash recovery */
    uint32_t tx3 = tx_begin();
    memset(val,0,VALUE_SIZE); strcpy((char*)val,"tx3val");
    tx_lock(tx3, t->root, true);
    tx_log_write(tx3, OP_INSERT, 300, NULL, val);
    bt_put(t, 300, val);
    tx_commit(tx3, pm);

    uint32_t tx4 = tx_begin();
    memset(val,0,VALUE_SIZE); strcpy((char*)val,"tx4val");
    tx_lock(tx4, t->root, true);
    tx_log_write(tx4, OP_INSERT, 400, NULL, val);
    bt_put(t, 400, val);
    /* simulate crash: close without committing tx4 */
    bt_close(t); pm_close(pm); tx_shutdown();

    /* reopen */
    pm = pm_open("test.db", 64); assert(pm);
    t  = bt_open(pm);            assert(t);
    tx_init("test.wal");
    tx_recover(t);

    assert( bt_get(t,100,NULL));   /* committed  → must exist */
    assert(!bt_get(t,200,NULL));   /* aborted    → must not   */
    assert( bt_get(t,300,NULL));   /* committed  → must exist */
    assert(!bt_get(t,400,NULL));   /* uncommitted→ undone     */
    printf("[TEST] Crash Recovery OK\n");

    bt_close(t); pm_close(pm); tx_shutdown();
    remove("test.db"); remove("test.wal");
    printf("[TEST] ALL TESTS PASSED\n");
}

/* ══════════════════════════════════════════════════════════
   main()
   ══════════════════════════════════════════════════════════ */
int main(int argc, char **argv) {
    if (argc >= 3 && !strcmp(argv[1],"--server")) {
        int port = atoi(argv[2]);

        tx_init(WAL_FILE);
        PageMgr *pm = pm_open(DB_FILE, BUF_FRAMES);
        if (!pm) { fputs("cannot open db\n",stderr); return 1; }
        BTree *tree = bt_open(pm);
        g_tree = tree;

        printf("Running WAL recovery...\n");
        tx_recover(tree);
        printf("Recovery done.\n");

        /* start thread pool */
        pthread_t threads[POOL_SIZE];
        for (int i=0;i<POOL_SIZE;i++)
            pthread_create(&threads[i], NULL, worker, NULL);

        /* TCP listener */
        int srv = socket(AF_INET, SOCK_STREAM, 0);
        int opt=1; setsockopt(srv,SOL_SOCKET,SO_REUSEADDR,&opt,sizeof opt);
        struct sockaddr_in addr = {
            .sin_family=AF_INET,.sin_port=htons(port),.sin_addr.s_addr=INADDR_ANY
        };
        bind(srv,(struct sockaddr*)&addr,sizeof addr);
        listen(srv,128);
        printf("Listening on port %d...\n",port);

        for (;;) {
            int client = accept(srv,NULL,NULL);
            if (client>=0) q_push(client);
        }
        return 0;
    }

    /* default: run offline tests */
    run_tests();
    return 0;
}
