/* db.c — Disk I/O (pread/pwrite) + Buffer Pool + B-Tree engine */
#define _POSIX_C_SOURCE 200809L
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <fcntl.h>
#include <errno.h>
#include "db.h"

/* ══════════════════════════════════════════════════════════
   SECTION 1: Raw disk I/O (pread / pwrite loops)
   ══════════════════════════════════════════════════════════ */
static bool disk_read(int fd, page_id_t id, void *buf) {
    off_t off = (off_t)id * PAGE_SIZE;
    uint8_t *p = buf; size_t left = PAGE_SIZE;
    while (left) {
        ssize_t n = pread(fd, p, left, off);
        if (n < 0) { if (errno==EINTR) continue; return false; }
        if (n == 0) return false;
        p += n; off += n; left -= n;
    }
    return true;
}

static bool disk_write(int fd, page_id_t id, const void *buf) {
    off_t off = (off_t)id * PAGE_SIZE;
    const uint8_t *p = buf; size_t left = PAGE_SIZE;
    while (left) {
        ssize_t n = pwrite(fd, p, left, off);
        if (n < 0) { if (errno==EINTR) continue; return false; }
        if (n == 0) return false;
        p += n; off += n; left -= n;
    }
    return true;
}

/* ══════════════════════════════════════════════════════════
   SECTION 2: Buffer Pool Manager
   ══════════════════════════════════════════════════════════ */
PageMgr *pm_open(const char *path, size_t cap) {
    int fd = open(path, O_RDWR|O_CREAT, 0644);
    if (fd < 0) { perror("pm_open"); return NULL; }

    PageMgr *pm = calloc(1, sizeof *pm);
    pm->fd  = fd;
    pm->cap = cap;

    off_t sz = lseek(fd, 0, SEEK_END);
    if (sz == 0) {                                 /* new file */
        pm->hdr.magic      = MAGIC_BYTES;
        pm->hdr.free_head  = INVALID_PAGE_ID;
        pm->hdr.total_pages= 1;
        pm->hdr.root_page_id = INVALID_PAGE_ID;
        disk_write(fd, 0, &pm->hdr);
    } else {
        disk_read(fd, 0, &pm->hdr);
        if (pm->hdr.magic != MAGIC_BYTES) { fprintf(stderr,"bad magic\n"); free(pm); close(fd); return NULL; }
    }

    pm->frames = calloc(cap, sizeof(Frame));
    if (posix_memalign((void**)&pm->pool, PAGE_SIZE, cap*PAGE_SIZE) != 0)
        { free(pm->frames); free(pm); close(fd); return NULL; }

    for (size_t i = 0; i < cap; i++) {
        pm->frames[i].page_id = INVALID_PAGE_ID;
        pm->frames[i].data    = pm->pool + i*PAGE_SIZE;
    }
    return pm;
}

void pm_close(PageMgr *pm) {
    if (!pm) return;
    for (size_t i = 0; i < pm->cap; i++)
        if (pm->frames[i].page_id != INVALID_PAGE_ID && pm->frames[i].dirty)
            disk_write(pm->fd, pm->frames[i].page_id, pm->frames[i].data);
    disk_write(pm->fd, 0, &pm->hdr);
    fdatasync(pm->fd);
    close(pm->fd);
    free(pm->pool);
    free(pm->frames);
    free(pm);
}

static int evict(PageMgr *pm) {
    size_t scanned = 0, max = pm->cap * 2;
    while (scanned++ < max) {
        size_t i = pm->clock_hand;
        pm->clock_hand = (i + 1) % pm->cap;
        Frame *f = &pm->frames[i];
        if (f->pin_count) continue;
        if (f->ref_bit)  { f->ref_bit = false; continue; }
        return (int)i;
    }
    return -1;
}

page_id_t pm_alloc(PageMgr *pm) {
    page_id_t id;
    if (pm->hdr.free_head != INVALID_PAGE_ID) {
        id = pm->hdr.free_head;
        page_id_t nxt = INVALID_PAGE_ID;
        disk_read(pm->fd, id, &nxt);
        pm->hdr.free_head = nxt;
    } else {
        id = pm->hdr.total_pages;
        uint8_t z[PAGE_SIZE] = {0};
        disk_write(pm->fd, id, z);
        pm->hdr.total_pages++;
    }
    disk_write(pm->fd, 0, &pm->hdr);
    return id;
}

uint8_t *pm_fetch(PageMgr *pm, page_id_t id) {
    for (size_t i = 0; i < pm->cap; i++) {
        if (pm->frames[i].page_id == id) {
            pm->frames[i].pin_count++;
            pm->frames[i].ref_bit = true;
            return pm->frames[i].data;
        }
    }
    /* find free or evict */
    int fi = -1;
    for (size_t i = 0; i < pm->cap && fi < 0; i++)
        if (pm->frames[i].page_id == INVALID_PAGE_ID) fi = (int)i;
    if (fi < 0) fi = evict(pm);
    if (fi < 0) { fprintf(stderr,"buffer pool full\n"); return NULL; }

    Frame *f = &pm->frames[fi];
    if (f->page_id != INVALID_PAGE_ID && f->dirty)
        disk_write(pm->fd, f->page_id, f->data);

    if (!disk_read(pm->fd, id, f->data)) { f->page_id = INVALID_PAGE_ID; return NULL; }
    f->page_id  = id;
    f->pin_count= 1;
    f->ref_bit  = true;
    f->dirty    = false;
    return f->data;
}

bool pm_unpin(PageMgr *pm, page_id_t id, bool dirty) {
    for (size_t i = 0; i < pm->cap; i++) {
        if (pm->frames[i].page_id == id) {
            if (dirty) pm->frames[i].dirty = true;
            if (pm->frames[i].pin_count > 0) pm->frames[i].pin_count--;
            return true;
        }
    }
    return false;
}

bool pm_flush_all(PageMgr *pm) {
    disk_write(pm->fd, 0, &pm->hdr);
    for (size_t i = 0; i < pm->cap; i++)
        if (pm->frames[i].page_id != INVALID_PAGE_ID && pm->frames[i].dirty) {
            disk_write(pm->fd, pm->frames[i].page_id, pm->frames[i].data);
            pm->frames[i].dirty = false;
        }
    return fdatasync(pm->fd) == 0;
}

/* ══════════════════════════════════════════════════════════
   SECTION 3: B-Tree node helpers (leaf + internal)
   ══════════════════════════════════════════════════════════ */
static void init_leaf(uint8_t *b) {
    memset(b, 0, PAGE_SIZE);
    nd_set_type(b, NODE_LEAF);
    nd_set_nkeys(b, 0);
    nd_set_next(b, INVALID_PAGE_ID);
    nd_set_parent(b, INVALID_PAGE_ID);
}
static void init_inode(uint8_t *b) {
    memset(b, 0, PAGE_SIZE);
    nd_set_type(b, NODE_INTERNAL);
    nd_set_nkeys(b, 0);
    nd_set_next(b, INVALID_PAGE_ID);
    nd_set_parent(b, INVALID_PAGE_ID);
}

/* Binary search: returns insertion index; exact_match set if key found */
static int bsearch_node(const uint8_t *b, uint64_t key, bool *exact) {
    int n = nd_nkeys(b), type = nd_type(b);
    int lo = 0, hi = n-1, idx = n;
    *exact = false;
    while (lo <= hi) {
        int mid = lo + (hi-lo)/2;
        uint64_t mk = (type==NODE_LEAF) ? leaf_key(b,mid) : inode_key(b,mid);
        if (mk == key) { *exact=true; return mid; }
        if (mk > key)  { idx=mid; hi=mid-1; }
        else             lo=mid+1;
    }
    return idx;
}

/* Sorted insert into leaf (handles overwrite) */
static bool leaf_insert(uint8_t *b, uint64_t key, const uint8_t *val) {
    int n = nd_nkeys(b);
    if (n >= LEAF_MAX_KEYS) return false;
    bool exact; int idx = bsearch_node(b, key, &exact);
    if (exact) { memcpy(leaf_val(b,idx), val, VALUE_SIZE); return true; }
    /* shift right */
    if (n > idx) {
        memmove(b+LEAF_KEYS_START+(idx+1)*8, b+LEAF_KEYS_START+idx*8, (n-idx)*8);
        memmove(leaf_val(b,idx+1), leaf_val(b,idx), (n-idx)*VALUE_SIZE);
    }
    leaf_set_key(b, idx, key);
    memcpy(leaf_val(b,idx), val, VALUE_SIZE);
    nd_set_nkeys(b, n+1);
    return true;
}

static bool leaf_delete(uint8_t *b, uint64_t key) {
    int n = nd_nkeys(b);
    bool exact; int idx = bsearch_node(b, key, &exact);
    if (!exact) return false;
    if (n-1-idx > 0) {
        memmove(b+LEAF_KEYS_START+idx*8, b+LEAF_KEYS_START+(idx+1)*8, (n-1-idx)*8);
        memmove(leaf_val(b,idx), leaf_val(b,idx+1), (n-1-idx)*VALUE_SIZE);
    }
    nd_set_nkeys(b, n-1);
    return true;
}

static bool inode_insert(uint8_t *b, uint64_t key, page_id_t right) {
    int n = nd_nkeys(b);
    if (n >= INTERNAL_MAX_KEYS) return false;
    bool exact; int idx = bsearch_node(b, key, &exact);
    if (n > idx) {
        memmove(b+INTERNAL_KEYS_START+(idx+1)*8, b+INTERNAL_KEYS_START+idx*8, (n-idx)*8);
        memmove(b+INTERNAL_CHLD_START+(idx+2)*4, b+INTERNAL_CHLD_START+(idx+1)*4, (n-idx)*4);
    }
    memcpy(b+INTERNAL_KEYS_START+idx*8, &key, 8);
    memcpy(b+INTERNAL_CHLD_START+(idx+1)*4, &right, 4);
    nd_set_nkeys(b, n+1);
    return true;
}

/* ══════════════════════════════════════════════════════════
   SECTION 4: B-Tree operations (search / insert / delete)
   ══════════════════════════════════════════════════════════ */
static bool insert_into_parent(BTree *t, page_id_t left, uint64_t key, page_id_t right);
static bool split_leaf(BTree *t, page_id_t lid, uint64_t key, const uint8_t *val);
static bool split_inode(BTree *t, page_id_t iid, uint64_t key, page_id_t rchild);

BTree *bt_open(PageMgr *pm) {
    BTree *t = malloc(sizeof *t);
    t->pm = pm;
    if (pm->hdr.total_pages == 1) {        /* brand new db */
        page_id_t rid = pm_alloc(pm);
        uint8_t *b = pm_fetch(pm, rid);
        init_leaf(b);
        pm_unpin(pm, rid, true);
        t->root = rid;
        pm->hdr.root_page_id = rid;
        disk_write(pm->fd, 0, &pm->hdr);
    } else {
        t->root = pm->hdr.root_page_id;
    }
    return t;
}

void bt_close(BTree *t) {
    if (t) { pm_flush_all(t->pm); free(t); }
}

bool bt_get(BTree *t, uint64_t key, uint8_t *out) {
    page_id_t cur = t->root;
    while (cur != INVALID_PAGE_ID) {
        uint8_t *b = pm_fetch(t->pm, cur);
        if (!b) return false;
        bool exact; int idx = bsearch_node(b, key, &exact);
        if (nd_type(b) == NODE_INTERNAL) {
            page_id_t next = inode_child(b, exact ? idx+1 : idx);
            pm_unpin(t->pm, cur, false);
            cur = next;
        } else {
            if (exact && out) memcpy(out, leaf_val(b,idx), VALUE_SIZE);
            pm_unpin(t->pm, cur, false);
            return exact;
        }
    }
    return false;
}

bool bt_put(BTree *t, uint64_t key, const uint8_t *val) {
    page_id_t cur = t->root;
    while (cur != INVALID_PAGE_ID) {
        uint8_t *b = pm_fetch(t->pm, cur);
        if (!b) return false;
        if (nd_type(b) == NODE_LEAF) {
            if (nd_nkeys(b) < LEAF_MAX_KEYS) {
                bool ok = leaf_insert(b, key, val);
                pm_unpin(t->pm, cur, true);
                return ok;
            }
            pm_unpin(t->pm, cur, false);
            return split_leaf(t, cur, key, val);
        }
        bool exact; int idx = bsearch_node(b, key, &exact);
        page_id_t next = inode_child(b, exact ? idx+1 : idx);
        pm_unpin(t->pm, cur, false);
        cur = next;
    }
    return false;
}

bool bt_del(BTree *t, uint64_t key) {
    page_id_t cur = t->root;
    while (cur != INVALID_PAGE_ID) {
        uint8_t *b = pm_fetch(t->pm, cur);
        if (!b) return false;
        if (nd_type(b) == NODE_LEAF) {
            bool ok = leaf_delete(b, key);
            pm_unpin(t->pm, cur, ok);
            return ok;
        }
        bool exact; int idx = bsearch_node(b, key, &exact);
        page_id_t next = inode_child(b, exact ? idx+1 : idx);
        pm_unpin(t->pm, cur, false);
        cur = next;
    }
    return false;
}

static bool split_leaf(BTree *t, page_id_t lid, uint64_t key, const uint8_t *val) {
    uint8_t *lb = pm_fetch(t->pm, lid); if (!lb) return false;

    /* save metadata before reinit */
    page_id_t old_next = nd_next(lb), parent = nd_parent(lb);

    /* build sorted 31-entry temp array */
    uint64_t tk[LEAF_MAX_KEYS+1];
    uint8_t  tv[LEAF_MAX_KEYS+1][VALUE_SIZE];
    int n = nd_nkeys(lb);
    bool ex; int ins = bsearch_node(lb, key, &ex);
    for (int i=0,src=0; i<=n; i++) {
        if (i==ins) { tk[i]=key; memcpy(tv[i],val,VALUE_SIZE); }
        else { tk[i]=leaf_key(lb,src); memcpy(tv[i],leaf_val(lb,src),VALUE_SIZE); src++; }
    }

    page_id_t rid = pm_alloc(t->pm);
    uint8_t *rb = pm_fetch(t->pm, rid); if (!rb) { pm_unpin(t->pm,lid,false); return false; }
    init_leaf(rb); init_leaf(lb);

    for (int i=0;  i<15; i++) leaf_insert(lb, tk[i], tv[i]);
    for (int i=15; i<31; i++) leaf_insert(rb, tk[i], tv[i]);

    nd_set_next(rb, old_next); nd_set_next(lb, rid);
    nd_set_parent(lb, parent); nd_set_parent(rb, parent);

    uint64_t promoted = leaf_key(rb, 0);
    pm_unpin(t->pm, lid, true); pm_unpin(t->pm, rid, true);
    return insert_into_parent(t, lid, promoted, rid);
}

static bool split_inode(BTree *t, page_id_t iid, uint64_t key, page_id_t rchild) {
    uint8_t *lb = pm_fetch(t->pm, iid); if (!lb) return false;
    page_id_t parent = nd_parent(lb);

    int n = nd_nkeys(lb);
    uint64_t  tk[INTERNAL_MAX_KEYS+1];
    page_id_t tc[INTERNAL_MAX_KEYS+2];
    bool ex; int ins = bsearch_node(lb, key, &ex);

    for (int i=0,ks=0; i<=n; i++)
        tk[i] = (i==ins) ? key : inode_key(lb, ks++);
    for (int i=0,cs=0; i<=n+1; i++)
        tc[i] = (i==ins+1) ? rchild : inode_child(lb, cs++);

    uint64_t promoted = tk[170];

    page_id_t rid = pm_alloc(t->pm);
    uint8_t *rb = pm_fetch(t->pm, rid); if (!rb) { pm_unpin(t->pm,iid,false); return false; }
    init_inode(lb); inode_set_child(lb,0,tc[0]);
    for (int i=0; i<170; i++) inode_insert(lb, tk[i], tc[i+1]);
    init_inode(rb); inode_set_child(rb,0,tc[171]);
    for (int i=171; i<341; i++) inode_insert(rb, tk[i], tc[i+1]);

    nd_set_parent(lb, parent); nd_set_parent(rb, parent);

    /* re-parent right-half children */
    int rnk = nd_nkeys(rb);
    for (int i=0; i<=rnk; i++) {
        page_id_t c = inode_child(rb,i);
        uint8_t *cb = pm_fetch(t->pm,c);
        if (cb) { nd_set_parent(cb,rid); pm_unpin(t->pm,c,true); }
    }

    pm_unpin(t->pm, iid, true); pm_unpin(t->pm, rid, true);
    return insert_into_parent(t, iid, promoted, rid);
}

static bool insert_into_parent(BTree *t, page_id_t left, uint64_t key, page_id_t right) {
    uint8_t *lb = pm_fetch(t->pm, left); if (!lb) return false;
    page_id_t parent = nd_parent(lb);
    pm_unpin(t->pm, left, false);

    if (parent == INVALID_PAGE_ID) {              /* new root */
        page_id_t nr = pm_alloc(t->pm);
        uint8_t *nb  = pm_fetch(t->pm, nr); if (!nb) return false;
        init_inode(nb);
        inode_set_child(nb,0,left); inode_insert(nb,key,right);

        uint8_t *a = pm_fetch(t->pm,left);  if(a){ nd_set_parent(a,nr); pm_unpin(t->pm,left,true); }
        uint8_t *b = pm_fetch(t->pm,right); if(b){ nd_set_parent(b,nr); pm_unpin(t->pm,right,true); }

        t->root = nr; t->pm->hdr.root_page_id = nr;
        pm_unpin(t->pm, nr, true);
        return true;
    }

    uint8_t *pb = pm_fetch(t->pm, parent); if (!pb) return false;
    if (nd_nkeys(pb) < INTERNAL_MAX_KEYS) {
        bool ok = inode_insert(pb, key, right);
        pm_unpin(t->pm, parent, true);
        return ok;
    }
    pm_unpin(t->pm, parent, false);
    return split_inode(t, parent, key, right);
}
