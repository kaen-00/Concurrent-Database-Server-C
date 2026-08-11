/* tx.c — WAL + Lock Manager (Strict 2PL) + Transaction Engine */
#define _POSIX_C_SOURCE 200809L
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <pthread.h>
#include <time.h>
#include "tx.h"

/* ══════════════════════════════════════════════════════════
   WAL state
   ══════════════════════════════════════════════════════════ */
static FILE           *wal_fp   = NULL;
static uint64_t        next_lsn = 1;
static pthread_mutex_t wal_mu   = PTHREAD_MUTEX_INITIALIZER;

/* ══════════════════════════════════════════════════════════
   Lock Manager state
   ══════════════════════════════════════════════════════════ */
#define LOCK_TIMEOUT_MS 1000

typedef struct LockEntry {
    page_id_t     resource;
    int           shared_cnt;
    bool          exclusive;
    uint32_t      excl_owner;
    struct LockEntry *next;
} LockEntry;

/* Per-transaction held locks */
typedef struct TxLock {
    page_id_t      resource;
    bool           exclusive;
    struct TxLock *next;
} TxLock;

/* Per-transaction undo actions */
typedef struct Undo {
    uint32_t    op;
    uint64_t    key;
    uint8_t     old_val[VALUE_SIZE];
    struct Undo *next;
} Undo;

typedef struct TxState {
    uint32_t       txid;
    TxLock        *locks;
    Undo          *undo;
    struct TxState *next;
} TxState;

static pthread_mutex_t  lk_mu  = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t   lk_cv  = PTHREAD_COND_INITIALIZER;
static LockEntry       *lock_list = NULL;
static TxState         *tx_list   = NULL;
static uint32_t         next_txid = 1;

/* ─── helpers ──────────────────────────────────────────── */
static LockEntry *find_lock(page_id_t r) {
    for (LockEntry *e = lock_list; e; e = e->next)
        if (e->resource == r) return e;
    LockEntry *e = calloc(1, sizeof *e);
    e->resource = r; e->next = lock_list; lock_list = e;
    return e;
}

static TxState *find_tx(uint32_t txid) {
    for (TxState *s = tx_list; s; s = s->next)
        if (s->txid == txid) return s;
    TxState *s = calloc(1, sizeof *s);
    s->txid = txid; s->next = tx_list; tx_list = s;
    return s;
}

static bool tx_holds(TxState *s, page_id_t r) {
    for (TxLock *l = s->locks; l; l = l->next)
        if (l->resource == r) return true;
    return false;
}

static bool tx_holds_shared_only(TxState *s, page_id_t r) {
    for (TxLock *l = s->locks; l; l = l->next)
        if (l->resource == r) return !l->exclusive;
    return false;
}

static void add_tx_lock(TxState *s, page_id_t r, bool excl) {
    /* upgrade if already held */
    for (TxLock *l = s->locks; l; l = l->next)
        if (l->resource == r) { l->exclusive = excl; return; }
    TxLock *l = malloc(sizeof *l);
    l->resource = r; l->exclusive = excl; l->next = s->locks; s->locks = l;
}

static struct timespec deadline_ms(int ms) {
    struct timespec ts;
    clock_gettime(CLOCK_REALTIME, &ts);
    ts.tv_sec  += ms / 1000;
    ts.tv_nsec += (ms % 1000) * 1000000L;
    if (ts.tv_nsec >= 1000000000L) { ts.tv_sec++; ts.tv_nsec -= 1000000000L; }
    return ts;
}

/* ══════════════════════════════════════════════════════════
   Public: init / shutdown
   ══════════════════════════════════════════════════════════ */
void tx_init(const char *wal_path) {
    wal_fp = fopen(wal_path, "a+b");
    if (!wal_fp) { perror("wal_init"); return; }
    fseek(wal_fp, 0, SEEK_END);
    next_lsn = (uint64_t)(ftell(wal_fp) / sizeof(WalRec)) + 1;
}

void tx_shutdown(void) {
    if (wal_fp) { fclose(wal_fp); wal_fp = NULL; }
}

/* ══════════════════════════════════════════════════════════
   Public: lock
   ══════════════════════════════════════════════════════════ */
bool tx_lock(uint32_t txid, page_id_t resource, bool exclusive) {
    pthread_mutex_lock(&lk_mu);
    TxState *s = find_tx(txid);
    struct timespec dl = deadline_ms(LOCK_TIMEOUT_MS);

    while (true) {
        LockEntry *e = find_lock(resource);

        if (exclusive) {
            /* grant if free, or owned exclusively by us, or upgrade */
            bool can = (e->shared_cnt == 0 && !e->exclusive) ||
                       (e->exclusive && e->excl_owner == txid) ||
                       (e->shared_cnt == 1 && tx_holds_shared_only(s, resource));
            if (can) {
                e->exclusive = true; e->shared_cnt = 0; e->excl_owner = txid;
                add_tx_lock(s, resource, true);
                pthread_mutex_unlock(&lk_mu);
                return true;
            }
        } else {
            if (!e->exclusive || e->excl_owner == txid) {
                if (!tx_holds(s, resource)) e->shared_cnt++;
                add_tx_lock(s, resource, false);
                pthread_mutex_unlock(&lk_mu);
                return true;
            }
        }

        int rc = pthread_cond_timedwait(&lk_cv, &lk_mu, &dl);
        if (rc != 0) { /* timeout → deadlock guard */
            pthread_mutex_unlock(&lk_mu);
            return false;
        }
    }
}

/* ══════════════════════════════════════════════════════════
   WAL write
   ══════════════════════════════════════════════════════════ */
static uint64_t wal_append(uint32_t txid, uint32_t op, uint64_t key,
                            const uint8_t *ov, const uint8_t *nv) {
    pthread_mutex_lock(&wal_mu);
    uint64_t lsn = next_lsn++;
    if (wal_fp) {
        WalRec r = {0}; r.lsn=lsn; r.txid=txid; r.op=op; r.key=key;
        if (ov) memcpy(r.old_val, ov, VALUE_SIZE);
        if (nv) memcpy(r.new_val, nv, VALUE_SIZE);
        fwrite(&r, sizeof r, 1, wal_fp);
    }
    pthread_mutex_unlock(&wal_mu);
    return lsn;
}

static void wal_fsync(void) {
    pthread_mutex_lock(&wal_mu);
    if (wal_fp) { fflush(wal_fp); fdatasync(fileno(wal_fp)); }
    pthread_mutex_unlock(&wal_mu);
}

/* ══════════════════════════════════════════════════════════
   Public: log write op
   ══════════════════════════════════════════════════════════ */
void tx_log_write(uint32_t txid, uint32_t op, uint64_t key,
                  const uint8_t *old_val, const uint8_t *new_val) {
    wal_append(txid, op, key, old_val, new_val);

    pthread_mutex_lock(&lk_mu);
    TxState *s = find_tx(txid);
    Undo *u = malloc(sizeof *u);
    u->op  = op; u->key = key;
    if (old_val) memcpy(u->old_val, old_val, VALUE_SIZE);
    else         memset(u->old_val, 0, VALUE_SIZE);
    u->next = s->undo; s->undo = u;
    pthread_mutex_unlock(&lk_mu);
}

/* ══════════════════════════════════════════════════════════
   Release all locks and free TxState
   ══════════════════════════════════════════════════════════ */
static void release_tx(uint32_t txid) {
    pthread_mutex_lock(&lk_mu);
    TxState *prev = NULL, *s = tx_list;
    while (s && s->txid != txid) { prev=s; s=s->next; }
    if (!s) { pthread_mutex_unlock(&lk_mu); return; }

    /* release locks */
    for (TxLock *l = s->locks, *nx; l; l = nx) {
        nx = l->next;
        LockEntry *e = find_lock(l->resource);
        if (l->exclusive) { e->exclusive=false; e->excl_owner=0; }
        else if (e->shared_cnt>0) e->shared_cnt--;
        free(l);
    }
    /* free undo chain */
    for (Undo *u = s->undo, *nx; u; u=nx) { nx=u->next; free(u); }

    if (prev) prev->next = s->next; else tx_list = s->next;
    free(s);
    pthread_cond_broadcast(&lk_cv);
    pthread_mutex_unlock(&lk_mu);
}

/* ══════════════════════════════════════════════════════════
   Public: begin / commit / abort
   ══════════════════════════════════════════════════════════ */
uint32_t tx_begin(void) {
    pthread_mutex_lock(&lk_mu);
    uint32_t id = next_txid++;
    find_tx(id);                /* create state */
    pthread_mutex_unlock(&lk_mu);
    wal_append(id, OP_BEGIN, 0, NULL, NULL);
    return id;
}

bool tx_commit(uint32_t txid, PageMgr *pm) {
    wal_append(txid, OP_COMMIT, 0, NULL, NULL);
    wal_fsync();
    pm_flush_all(pm);
    release_tx(txid);
    return true;
}

bool tx_abort(uint32_t txid, BTree *tree) {
    pthread_mutex_lock(&lk_mu);
    TxState *s = find_tx(txid);
    /* rollback in reverse order */
    for (Undo *u = s->undo; u; u = u->next) {
        pthread_mutex_unlock(&lk_mu);
        if (u->op == OP_INSERT)       bt_del(tree, u->key);
        else if (u->op == OP_UPDATE)  bt_put(tree, u->key, u->old_val);
        else if (u->op == OP_DELETE)  bt_put(tree, u->key, u->old_val);
        pthread_mutex_lock(&lk_mu);
    }
    pthread_mutex_unlock(&lk_mu);
    wal_append(txid, OP_ABORT, 0, NULL, NULL);
    wal_fsync();
    release_tx(txid);
    return true;
}

/* ══════════════════════════════════════════════════════════
   Public: crash recovery (redo committed, undo uncommitted)
   ══════════════════════════════════════════════════════════ */
void tx_recover(BTree *tree) {
    if (!wal_fp) return;
    fseek(wal_fp, 0, SEEK_SET);

    #define MAX_TX 65536
    uint32_t committed[MAX_TX]; size_t nc = 0;

    WalRec r;
    /* Pass 1: collect committed txids */
    while (fread(&r, sizeof r, 1, wal_fp) == 1)
        if (r.op == OP_COMMIT && nc < MAX_TX) committed[nc++] = r.txid;

    /* Pass 2: redo committed ops */
    fseek(wal_fp, 0, SEEK_SET);
    while (fread(&r, sizeof r, 1, wal_fp) == 1) {
        bool ok = false;
        for (size_t i=0;i<nc;i++) if(committed[i]==r.txid){ok=true;break;}
        if (!ok) continue;
        if      (r.op==OP_INSERT||r.op==OP_UPDATE) bt_put(tree,r.key,r.new_val);
        else if (r.op==OP_DELETE)                   bt_del(tree,r.key);
    }

    /* Pass 3: undo uncommitted (reverse scan) */
    long total = ftell(wal_fp) / (long)sizeof(WalRec);
    for (long i = total-1; i >= 0; i--) {
        fseek(wal_fp, i*(long)sizeof(WalRec), SEEK_SET);
        if (fread(&r, sizeof r, 1, wal_fp) != 1) continue;
        bool committed_tx = false;
        for (size_t j=0;j<nc;j++) if(committed[j]==r.txid){committed_tx=true;break;}
        if (committed_tx) continue;
        if      (r.op==OP_INSERT)  bt_del(tree,r.key);
        else if (r.op==OP_UPDATE||r.op==OP_DELETE) bt_put(tree,r.key,r.old_val);
    }

    fseek(wal_fp, 0, SEEK_END);
}
