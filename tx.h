/* tx.h — WAL, Lock Manager, and Transaction API */
#pragma once
#include <stdint.h>
#include <stdbool.h>
#include "db.h"

/* WAL record operation types */
#define OP_BEGIN   0
#define OP_COMMIT  1
#define OP_ABORT   2
#define OP_INSERT  3
#define OP_UPDATE  4
#define OP_DELETE  5

/* On-disk WAL record (packed, fixed-size) */
typedef struct __attribute__((packed)) {
    uint64_t lsn;
    uint32_t txid;
    uint32_t op;
    uint64_t key;
    uint8_t  old_val[VALUE_SIZE];
    uint8_t  new_val[VALUE_SIZE];
} WalRec;

/* Public API */
void tx_init(const char *wal_path);   /* call once at startup */
void tx_shutdown(void);

/* Recovery: redo committed, undo uncommitted records */
void tx_recover(BTree *tree);

/* Transaction lifecycle */
uint32_t tx_begin(void);
bool     tx_commit(uint32_t txid, PageMgr *pm);
bool     tx_abort(uint32_t txid, BTree *tree);

/* Log + undo tracking for write ops (call before modifying tree) */
void tx_log_write(uint32_t txid, uint32_t op, uint64_t key,
                  const uint8_t *old_val, const uint8_t *new_val);

/* Lock acquisition (Strict 2PL); returns false on timeout (deadlock guard) */
bool tx_lock(uint32_t txid, page_id_t resource, bool exclusive);
