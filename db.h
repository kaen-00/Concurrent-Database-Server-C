/* db.h — Page manager, buffer pool, and B-Tree node layout */
#pragma once
#include <stdint.h>
#include <stdbool.h>
#include <stddef.h>
#include <string.h>

/* ─── Page constants ───────────────────────────────────────────────────── */
#define PAGE_SIZE        4096
#define MAGIC_BYTES      0x44423031u   /* "DB01" */
#define INVALID_PAGE_ID  0xFFFFFFFFu

typedef uint32_t page_id_t;

/* Page 0: persistent file header (padded to exactly PAGE_SIZE bytes) */
typedef struct {
    uint32_t  magic;
    page_id_t free_head;    /* head of recycled-page linked list */
    page_id_t total_pages;  /* high-water mark (page count) */
    page_id_t root_page_id; /* current B-Tree root */
    uint8_t   _pad[PAGE_SIZE - 16];
} HeaderPage;

/* In-RAM buffer frame */
typedef struct {
    page_id_t page_id;
    uint32_t  pin_count;
    bool      dirty;
    bool      ref_bit;
    uint8_t  *data;         /* points into aligned memory pool */
} Frame;

/* Page (buffer) manager */
typedef struct {
    int         fd;
    size_t      cap;         /* number of frames */
    size_t      clock_hand;
    HeaderPage  hdr;
    Frame      *frames;
    uint8_t    *pool;        /* aligned memory block */
} PageMgr;

/* ─── B-Tree node layout (page-aligned raw bytes) ─────────────────────── */
#define VALUE_SIZE         128
#define LEAF_MAX_KEYS      30
#define INTERNAL_MAX_KEYS  340

/* byte offsets inside a node page */
#define OFF_TYPE    0   /* uint8  */
#define OFF_NKEYS   2   /* uint16 */
#define OFF_NEXT    4   /* page_id_t – leaf sibling link */
#define OFF_PARENT  8   /* page_id_t */
#define NODE_HDR   12   /* first byte of key array */

#define LEAF_KEYS_START      NODE_HDR
#define LEAF_VALS_START      (NODE_HDR + LEAF_MAX_KEYS * 8)          /* 252 */
#define INTERNAL_KEYS_START  NODE_HDR
#define INTERNAL_CHLD_START  (NODE_HDR + INTERNAL_MAX_KEYS * 8)      /* 2732 */

#define NODE_LEAF     1
#define NODE_INTERNAL 0

/* ─── Inline node accessors ────────────────────────────────────────────── */
static inline uint8_t    nd_type(const uint8_t *b)         { return b[OFF_TYPE]; }
static inline void       nd_set_type(uint8_t *b, uint8_t t){ b[OFF_TYPE]=t; }

static inline uint16_t   nd_nkeys(const uint8_t *b)        { uint16_t v; memcpy(&v,b+OFF_NKEYS,2); return v; }
static inline void       nd_set_nkeys(uint8_t *b,uint16_t n){ memcpy(b+OFF_NKEYS,&n,2); }

static inline page_id_t  nd_next(const uint8_t *b)          { page_id_t v; memcpy(&v,b+OFF_NEXT,4); return v; }
static inline void       nd_set_next(uint8_t *b,page_id_t p){ memcpy(b+OFF_NEXT,&p,4); }

static inline page_id_t  nd_parent(const uint8_t *b)            { page_id_t v; memcpy(&v,b+OFF_PARENT,4); return v; }
static inline void       nd_set_parent(uint8_t *b,page_id_t p)  { memcpy(b+OFF_PARENT,&p,4); }

static inline uint64_t leaf_key(const uint8_t *b,int i)
    { uint64_t k; memcpy(&k, b+LEAF_KEYS_START+i*8, 8); return k; }
static inline void leaf_set_key(uint8_t *b,int i,uint64_t k)
    { memcpy(b+LEAF_KEYS_START+i*8, &k, 8); }
static inline uint8_t *leaf_val(uint8_t *b,int i)
    { return b + LEAF_VALS_START + i*VALUE_SIZE; }

static inline uint64_t inode_key(const uint8_t *b,int i)
    { uint64_t k; memcpy(&k, b+INTERNAL_KEYS_START+i*8, 8); return k; }
static inline page_id_t inode_child(const uint8_t *b,int i)
    { page_id_t c; memcpy(&c, b+INTERNAL_CHLD_START+i*4, 4); return c; }
static inline void inode_set_child(uint8_t *b,int i,page_id_t c)
    { memcpy(b+INTERNAL_CHLD_START+i*4, &c, 4); }

/* ─── PageMgr API ──────────────────────────────────────────────────────── */
PageMgr  *pm_open(const char *path, size_t cap);
void      pm_close(PageMgr *pm);
page_id_t pm_alloc(PageMgr *pm);
uint8_t  *pm_fetch(PageMgr *pm, page_id_t id);
bool      pm_unpin(PageMgr *pm, page_id_t id, bool dirty);
bool      pm_flush_all(PageMgr *pm);

/* ─── B-Tree API ───────────────────────────────────────────────────────── */
typedef struct { PageMgr *pm; page_id_t root; } BTree;

BTree *bt_open(PageMgr *pm);
void   bt_close(BTree *t);
bool   bt_get(BTree *t, uint64_t key, uint8_t *out);   /* out: VALUE_SIZE */
bool   bt_put(BTree *t, uint64_t key, const uint8_t *val);
bool   bt_del(BTree *t, uint64_t key);
