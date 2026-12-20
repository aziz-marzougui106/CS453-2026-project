#include <tm.h>
#include <stdlib.h>
#include <string.h>
#include <stdatomic.h>
#include <stdalign.h>
#include <stdbool.h>
#include <stdint.h>
#include <stddef.h>
#include <sched.h>
#define K 4                    // old versions per word (compile-time; start with 0, then 1, then 4)
#define LARGE_SEGMENT (1u<<20)   // segments with more words than this keep no old versions (memory!)

static inline void cpu_relax(void) {
#if defined(__x86_64__) || defined(__i386__)
    __builtin_ia32_pause();
#elif defined(__aarch64__)
    __asm__ volatile("yield");
#endif
}
static inline void spin_lock(atomic_flag* f) {
    while (atomic_flag_test_and_set_explicit(f, memory_order_acquire)) cpu_relax();
}
static inline void spin_unlock(atomic_flag* f) {
    atomic_flag_clear_explicit(f, memory_order_release);
}


// ---- address encoding: (segment id << OFFSET_BITS) | byte offset ---------- //
#define OFFSET_BITS  48
#define OFFSET_MASK  ((((uintptr_t)1) << OFFSET_BITS) - 1)
#define MAX_SEGMENTS (1u << 16)          // ids 1..65535; id 0 never valid
#define MAX_SLOTS 256
#define SLOT_IDLE UINT64_MAX             // a slot nobody uses
#define INITIAL_CAPACITY 4
#define WSET_LINEAR_MAX 16               // write set lookups: linear scan up to this size, hash index above
#define LOCKED_SPINS  1000               // RO: wait this long on a locked word (commits are short)
#define LOCKED_YIELDS 16                 // ...then yield this many times before aborting

typedef uint64_t vlock_t; //version|lock
#define LOCK_BIT  ((vlock_t)1)
#define VER(v)    ((v) >> 1)

typedef _Atomic uint64_t cell_t;
typedef struct {
    cell_t *cells;     // nwords * stride cells, calloc'd (all zero = valid)
    size_t nwords;
    unsigned kv;       // old versions kept per word in THIS segment (K, or 0 for a large segment)
    size_t stride;     // cells per word = (1+kv)*(1+n)
} segment;

// word i starts at cells + i*stride:
//   [0]                 vlock = (version<<1)|lock
//   [1 .. n]            current value
//   then K records of (ts, value[n]), newest first


typedef struct { uint32_t id; uint64_t wv; } retired_t;
typedef struct { alignas(64) _Atomic uint64_t v; } slot_t;

typedef struct {
    uint32_t* ids;             // segment ids
    size_t    count, cap;
} id_list;

typedef struct {
    alignas(64) _Atomic uint64_t gvc;     // global clock, alone on its cache line
    alignas(64)
    size_t size, align;
    size_t n;                  // 64-bit chunks per value = max(1, align/8)
    unsigned align_shift;

    _Atomic(segment*) segs[MAX_SEGMENTS];   // index = segment id

    atomic_flag lock;          // protects the next four fields only
    uint32_t next_id;//we will keep a property that next_id is >biggest used id
    id_list free_ids;
    retired_t *retired; size_t nret, capret;

    slot_t slots[MAX_SLOTS];   // each alignas(64): start clock of a running tx, or IDLE
}shared_region ;

typedef struct{
    cell_t *w;
    uint64_t ver;
}entry_t;

typedef struct{
    cell_t *w;
    uint64_t ver;
    unsigned kv;         // old versions of this word (needed at write-back)
}wentry_t;



typedef struct{
    uint64_t snap;       // photo of the clock (RW: extended on demand) is it al
    unsigned slot;       // index into r->slots
    bool ro;

    entry_t *rs;       // read set (RW only)
    size_t rn, rcap;

    wentry_t *ws;       // write set; ver = version the word had before we locked it (commit)
    uint64_t *wval;                                // wcap * n buffered values
    size_t wn, wcap;                               // lookup: linear scan while small, else hash index
    uint32_t* wtab; size_t wtab_cap;               // hash index into ws (idx+1, 0 = empty), size = power of 2
    bool wtab_on;

    id_list allocs;             // segments to undo on abort
    id_list frees;             // segments to retire on commit

}transaction;

static segment* segment_new(shared_region* shr, size_t nwords){
    unsigned kv= nwords>LARGE_SEGMENT?0:K;
    size_t stride= (1+kv)*(1+shr->n);
    if(nwords > SIZE_MAX/(stride*sizeof(cell_t))) return NULL;
    segment* s= malloc(sizeof(segment));
    if(!s) return NULL;
    if(!(s->cells=calloc(nwords*stride,sizeof(cell_t)))){free(s);return NULL;}
    s->nwords=nwords;
    s->kv=kv;
    s->stride=stride;
    return s;
}
static void segment_delete(segment* s){
    free(s->cells);
    free(s);
}
/** Create (i.e. allocate + init) a new shared memory region, with one first non-free-able allocated segment of the requested size and alignment.
 * @param size  Size of the first shared segment of memory to allocate (in bytes), must be a positive multiple of the alignment
 * @param align Alignment (in bytes, must be a power of 2) that the shared memory region must support
 * @return Opaque shared memory region handle, 'invalid_shared' on failure
**/
shared_t tm_create(size_t size, size_t align){
    // align must be a power of two, size a positive multiple of it
    if (align == 0 || (align & (align - 1)) != 0) return invalid_shared;
    if (size == 0 || size % align != 0)           return invalid_shared;
    shared_region* shr= aligned_alloc(alignof(shared_region),sizeof(shared_region));
    if(!shr) return invalid_shared;
    memset(shr,0,sizeof(shared_region));
    shr->align=align;shr->size=size;
    shr->n= 1>=(align/8)?1:align/8;
    shr->align_shift = (unsigned)__builtin_ctzll(align);   // log2(align): offset>>align_shift == offset/align
    atomic_init(&shr->gvc,1);atomic_flag_clear(&shr->lock);
    for(size_t i=0;i<MAX_SLOTS;++i) atomic_init(&shr->slots[i].v,SLOT_IDLE);

    if(!(shr->free_ids.ids=calloc(INITIAL_CAPACITY,sizeof(uint32_t)))) goto clear_shr;
    if(!(shr->retired=calloc(INITIAL_CAPACITY,sizeof(retired_t)))) goto clear_ids;
    shr->free_ids.cap=shr->capret=INITIAL_CAPACITY;

    segment* first= segment_new(shr,size/align);
    if(!first) goto clear_rets;
    atomic_store(&shr->segs[1],first);      // id 0 is never valid: the first segment is id 1
    shr->next_id=2;
    return shr;


    clear_rets:free(shr->retired);
    clear_ids:free(shr->free_ids.ids);
    clear_shr:free(shr);
    return invalid_shared;
}

 /** [thread-safe] Return the start address of the first allocated segment in the shared memory region.
 * @param shared Shared memory region to query
 * @return Start address of the first allocated segment
**/
void* tm_start(shared_t shared){
    //(void)shared;
    return (void*)((uintptr_t)1 << OFFSET_BITS);
}
size_t tm_size(shared_t shared)  { return ((shared_region*)shared)->size; }
size_t tm_align(shared_t shared) { return ((shared_region*)shared)->align; }

/** Destroy (i.e. clean-up + free) a given shared memory region.
 * @param shared Shared memory region to destroy, with no running transaction
**/
void tm_destroy(shared_t shared){
    shared_region* shr= (shared_region*) shared;
    if(!shr) return;
    for(size_t i= 1;i<shr->next_id;++i){
        segment* s = atomic_load_explicit(&shr->segs[i], memory_order_relaxed);
        if(s) segment_delete(s);
    }
    free(shr->free_ids.ids);free(shr->retired);
    free(shr);
}

static cell_t* word_of(shared_region* shr,uint64_t addr,unsigned* kv){
    size_t seg_id = addr>> OFFSET_BITS;
    size_t word_id= (addr&OFFSET_MASK)>> shr->align_shift;//i guess to return always the first byte of the word
    segment* s= atomic_load_explicit(&shr->segs[seg_id],memory_order_relaxed);
    *kv= s->kv;
    return s->cells +(s->stride*word_id);
}

static bool ids_append(id_list* dst, uint32_t const* src, size_t n) {
    if (dst->count + n > dst->cap) {
        size_t ncap = dst->cap ? dst->cap : INITIAL_CAPACITY;
        while (ncap < dst->count + n) ncap *= 2;
        uint32_t* p = realloc(dst->ids, ncap * sizeof(uint32_t));
        if (!p) return false;
        dst->ids = p; dst->cap = ncap;
    }
    memcpy(dst->ids + dst->count, src, n * sizeof(uint32_t));
    dst->count += n;
    return true;
}

// Free everything the transaction owns and give its slot back.
static void tx_release(transaction* trx,shared_region* shr){
    atomic_store_explicit(&shr->slots[trx->slot].v,SLOT_IDLE,memory_order_release);
    free(trx->rs);free(trx->ws);free(trx->wval);free(trx->wtab);
    free(trx->allocs.ids);
    free(trx->frees.ids);
    free(trx);
}

// Called with the write-set locks [0, nlocked) held.
static void tx_abort(transaction* trx,shared_region* shr, size_t nlocked){
    for (size_t i=0;i<nlocked;++i)      // unlock: put back the version the word had before we locked it
        atomic_store_explicit(&trx->ws[i].w[0],trx->ws[i].ver<<1,memory_order_release);
    for (size_t i=0;i<trx->allocs.count;++i){
        uint32_t id = trx->allocs.ids[i];
        segment* seg= atomic_load(&shr->segs[id]);
        segment_delete(seg);
        atomic_store(& shr->segs[id],NULL);
    }
    spin_lock(&shr->lock);
    // give the ids back (under the lock, as free_ids is protected by it)
    ids_append(&shr->free_ids, trx->allocs.ids, trx->allocs.count);
    //next_id stays as it is: it only grows, recycled ids are handed out from free_ids first
    spin_unlock(&shr->lock);

    tx_release(trx,shr);
}
/** [thread-safe] Begin a new transaction on the given shared memory region.
 * @param shared Shared memory region to start a transaction on
 * @param is_ro  Whether the transaction is read-only
 * @return Opaque transaction ID, 'invalid_tx' on failure
**/
tx_t tm_begin(shared_t shared, bool is_ro){
    transaction* trx= calloc(1,sizeof(transaction));
    shared_region* shr = (shared_region*) shared;
    if(!trx) return invalid_tx;
    trx->ro=is_ro;
    if(!(trx->ws = calloc(INITIAL_CAPACITY,sizeof(wentry_t)))) goto free_trx;
    if(!(trx->rs=calloc(INITIAL_CAPACITY,sizeof(entry_t)))) goto free_ws;
    if(!(trx->wval=calloc(INITIAL_CAPACITY*shr->n,sizeof(uint64_t)))) goto free_rs;
    trx->wn=trx->rn=0;
    trx->wcap=trx->rcap=INITIAL_CAPACITY;
    if(!(trx->allocs.ids= calloc(INITIAL_CAPACITY,sizeof(uint32_t)))) goto free_wval;
    if(!(trx->frees.ids= calloc(INITIAL_CAPACITY,sizeof(uint32_t)))) goto free_allocs;
    trx->allocs.count=trx->frees.count=0;
    trx->allocs.cap=trx->frees.cap=INITIAL_CAPACITY;

    // Announce: claim a slot with 0 (blocks reclamation), THEN sample the clock.
    static _Thread_local unsigned slot_hint=0;
    unsigned s= slot_hint;
    for(;;){
        uint64_t idle= SLOT_IDLE;
        if(atomic_load_explicit(&shr->slots[s].v,memory_order_relaxed)==SLOT_IDLE &&
           atomic_compare_exchange_strong(&shr->slots[s].v,&idle,0)) break;
        s=(s+1)%MAX_SLOTS;
    }
    slot_hint=s;
    trx->slot=s;
    trx->snap= atomic_load(&shr->gvc);
    atomic_store(&shr->slots[s].v,trx->snap);
    return (tx_t)trx;

    free_allocs:free(trx->allocs.ids);
    free_wval:free(trx->wval);
    free_rs:free(trx->rs);
    free_ws:free(trx->ws);
    free_trx:free(trx);
    return invalid_tx;
}

static inline size_t wtab_hash(cell_t* obj, size_t cap) {
    return (size_t)((((uintptr_t)obj >> 4) * 0x9E3779B97F4A7C15ull) >> 20) & (cap - 1);
}
// (Re)build the hash index so that it holds all wn entries with load factor <= 1/2.
static bool wtab_build(transaction* trx) {
    size_t cap = trx->wtab_cap ? trx->wtab_cap : 64;
    while (cap < 2 * trx->wn) cap *= 2;
    uint32_t* tab = calloc(cap, sizeof(uint32_t));
    if (!tab) return false;
    free(trx->wtab);
    trx->wtab = tab; trx->wtab_cap = cap;
    for (size_t i = 0; i < trx->wn; ++i) {
        size_t h = wtab_hash(trx->ws[i].w, cap);
        while (tab[h]) h = (h + 1) & (cap - 1);
        tab[h] = (uint32_t)(i + 1);
    }
    trx->wtab_on = true;
    return true;
}
static inline long wset_find(transaction const* trx, cell_t* obj) {
    if (!trx->wtab_on) {
        for (size_t i = 0; i < trx->wn; ++i)
            if (trx->ws[i].w == obj) return (long)i;
        return -1;
    }
    size_t h = wtab_hash(obj, trx->wtab_cap);
    for (;;) {
        uint32_t e = trx->wtab[h];
        if (!e) return -1;
        if (trx->ws[e - 1].w == obj) return (long)e - 1;
        h = (h + 1) & (trx->wtab_cap - 1);
    }
}
static bool validate(transaction* trx,shared_region* shr, bool committing) {
    for (size_t i = 0; i < trx->rn; ++i) {
        cell_t*  obj  = trx->rs[i].w;
        uint64_t seen = trx->rs[i].ver;                       // VER() recorded at read time
        vlock_t  cur  = atomic_load_explicit(&obj[0], memory_order_acquire);

        if (cur & LOCK_BIT) {
            if (!committing) return false;                    // another tx is committing it
            // At commit, our own write set is locked by us: compare the version
            // the word had before WE locked it.
            long w = wset_find(trx, obj);
            if (w < 0 || trx->ws[w].ver != seen) return false;
        } else if (VER(cur) != seen) {
            return false;
        }
    }
    return true;
}

static bool extend(transaction* trx,shared_region* shr){   // true: snap moved forward; false: must abort
    uint64_t now = atomic_load(&shr->gvc);
    if (!validate(trx,shr, false)) return false;
    trx->snap = now;
    return true;
}

// Consistent read of the current value of one word.
// true : *v1_out = lock word seen (unlocked); dst holds the value at VER(*v1_out).
// false: the word is locked by a committer (caller decides: spin or abort).
static inline bool seq_read(cell_t* obj, size_t n, size_t align,
                            void* dst, vlock_t* v1_out)
{
    size_t const bytes = align < 8 ? align : 8;       // bytes to copy per 64-bit chunk
    for (;;) {
        vlock_t v1 = atomic_load_explicit(&obj[0], memory_order_acquire);
        if (v1 & LOCK_BIT) return false;

        for (size_t j = 0; j < n; ++j) {
            uint64_t c = atomic_load_explicit(&obj[1 + j], memory_order_relaxed);
            memcpy((char*)dst + j * 8, &c, bytes);
        }

        atomic_thread_fence(memory_order_acquire);    // value loads stay before the re-check
        if (atomic_load_explicit(&obj[0], memory_order_relaxed) == v1) {
            *v1_out = v1;
            return true;
        }
        // lock word changed while we read: retry
    }
}

// Find the value that was current at snapshot S among the old records.
static inline bool read_old(cell_t* obj, size_t n, size_t align, uint64_t S, void* dst, unsigned kv)
{
    size_t const bytes = align < 8 ? align : 8;
    cell_t* rec = obj + 1 + n;                         // first old record
    for (unsigned j = 0; j < kv; ++j, rec += 1 + n) {
        if (atomic_load_explicit(&rec[0], memory_order_acquire) <= S) {   // newest with ts <= S
            for (size_t c = 0; c < n; ++c) {
                uint64_t x = atomic_load_explicit(&rec[1 + c], memory_order_relaxed);
                memcpy((char*)dst + c * 8, &x, bytes);
            }
            return true;
        }
    }
    return false;                                      // every kept version is newer than S
}

static inline bool append_read(transaction* trx,cell_t* obj,vlock_t v){//v=VER(real version)
    if(trx->rn==trx->rcap){
        entry_t* p= realloc(trx->rs,2*trx->rcap*sizeof(entry_t));
        if(!p) return false;
        trx->rs=p;
        trx->rcap*=2;
    }
    entry_t* entry = trx->rs+trx->rn;
    trx->rn+=1;
    entry->w=obj;
    entry->ver=v;
    return true;
}
/** [thread-safe] Read operation in the given transaction, source in the shared region and target in a private region.
 * @param shared Shared memory region associated with the transaction
 * @param tx     Transaction to use
 * @param source Source start address (in the shared region)
 * @param size   Length to copy (in bytes), must be a positive multiple of the alignment
 * @param target Target start address (in a private region)
 * @return Whether the whole transaction can continue
**/
bool tm_read(shared_t shared, tx_t tx, void const* source, size_t size, void* target){
    shared_region* shr= (shared_region*) shared;
    transaction* trx= (transaction*) tx;
    size_t steps= size>>shr->align_shift;
    for(size_t i=0;i<steps;++i){
        unsigned kv;
        cell_t *c = word_of(shr,(uintptr_t)source+i*shr->align,&kv);
        char* dst= (char*)target+i*shr->align;
        vlock_t v1;
        if(trx->ro){
            for(unsigned spins=0;;){
                v1= atomic_load_explicit(&c[0], memory_order_acquire);
                if(v1&LOCK_BIT){                    // a committer is writing it: wait a bit
                    if(++spins>LOCKED_SPINS+LOCKED_YIELDS){tx_abort(trx,shr,0);return false;}
                    if(spins>LOCKED_SPINS) sched_yield();
                    else cpu_relax();
                    continue;
                }
                if(VER(v1)<=trx->snap){
                    if(!seq_read(c,shr->n,shr->align,dst,&v1)) continue;   // got locked meanwhile
                    if(VER(v1)>trx->snap) continue;   // overwritten meanwhile: next round goes back in time
                }else{
                    bool found=read_old(c,shr->n,shr->align,trx->snap,dst,kv);
                    atomic_thread_fence(memory_order_acquire);
                    if (atomic_load_explicit(&c[0], memory_order_relaxed) != v1) continue;  // commit shifted records
                    if(!found){tx_abort(trx,shr,0);return false;}
                }
                break;
            }
        }else{//update transaction
            long w= wset_find(trx,c);
            if(w>=0){
                memcpy(dst,trx->wval +(size_t)w*shr->n,shr->align);
                continue;
            }
            for(;;){
                if(!seq_read(c,shr->n,shr->align,dst,&v1)){tx_abort(trx,shr,0);return false;};
                if(VER(v1)>trx->snap){
                    if(!extend(trx,shr)){tx_abort(trx,shr,0);return false;}
                    continue;     // re-read: this word was not in the read set when extend validated
                }
                if(!append_read(trx,c,VER(v1))){tx_abort(trx,shr,0);return false;};
                break;
            }
        }
    }
    return true;
}

/** [thread-safe] Write operation in the given transaction, source in a private region and target in the shared region.
 * @param shared Shared memory region associated with the transaction
 * @param tx     Transaction to use
 * @param source Source start address (in a private region)
 * @param size   Length to copy (in bytes), must be a positive multiple of the alignment
 * @param target Target start address (in the shared region)
 * @return Whether the whole transaction can continue
**/
static inline void set_value(uint64_t* dst,void const* src,size_t align){
    if(align<8) dst[0]=0;               // words smaller than a chunk: no stale bytes
    memcpy(dst,src,align);
}
static inline bool append_write(transaction* trx,cell_t* obj,unsigned kv,void const* value,size_t nchunks,size_t align){
    if(trx->wn==trx->wcap){
        size_t ncap= 2*trx->wcap;
        wentry_t* ws= realloc(trx->ws,ncap*sizeof(wentry_t));
        if(!ws) return false;
        trx->ws= ws;
        uint64_t* wval= realloc(trx->wval,ncap*nchunks*sizeof(uint64_t));
        if(!wval) return false;
        trx->wval= wval;
        trx->wcap=ncap;
    }
    wentry_t* entry = trx->ws+trx->wn;
    entry->w=obj;
    entry->kv=kv;
    set_value(trx->wval+trx->wn*nchunks,value,align);
    trx->wn++;
    if(trx->wtab_on){
        if(2*trx->wn>trx->wtab_cap) return wtab_build(trx);       // grow the index
        size_t h= wtab_hash(obj,trx->wtab_cap);
        while(trx->wtab[h]) h=(h+1)&(trx->wtab_cap-1);
        trx->wtab[h]=(uint32_t)trx->wn;                           // index+1 of the entry just added
    }else if(trx->wn>WSET_LINEAR_MAX) return wtab_build(trx);
    return true;
}
bool tm_write(shared_t shared, tx_t tx, void const* source, size_t size, void* target){
    shared_region* shr= (shared_region*) shared;
    transaction* trx= (transaction*) tx;
    size_t steps= size>>shr->align_shift;
    for(size_t i=0;i<steps;++i){
        void const* value= (char const*)source+ i*shr->align;
        unsigned kv;
        cell_t* cell= word_of(shr,(uintptr_t)target+ i*shr->align,&kv);
        long w= wset_find(trx,cell);
        if(w>=0) set_value(trx->wval+(size_t)w*shr->n,value,shr->align);
        else if(!append_write(trx,cell,kv,value,shr->n,shr->align)){tx_abort(trx,shr,0);return false;}
    }
    return true;
}

// Write-back of one word, called with its lock held: old records move one place down
// (the oldest is dropped), the current value becomes old record 0 with ts = version it
// had, the new value becomes current, and the unlock publishes the new version.
static inline void shift_down_old(cell_t* obj,uint64_t wv,uint64_t old_ver,uint64_t* new_word,size_t n,unsigned kv){
    size_t rec= 1+n;
    for(size_t j=kv;j>1;--j){            // old record j-1 <- old record j-2 (old record j-1 sits at obj+rec*j)
        cell_t* record= obj+rec*j;
        cell_t* pre_record= obj+rec*(j-1);
        for(size_t c=0;c<rec;++c)
            atomic_store_explicit(&record[c],atomic_load_explicit(&pre_record[c],memory_order_relaxed),memory_order_relaxed);
    }
    if(kv>0){
        cell_t* first= obj+rec;
        atomic_store_explicit(&first[0],old_ver,memory_order_relaxed);   // ts = plain version, not the lock word
        for(size_t c=0;c<n;++c)
            atomic_store_explicit(&first[1+c],atomic_load_explicit(&obj[1+c],memory_order_relaxed),memory_order_relaxed);
    }
    for(size_t c=0;c<n;++c)
        atomic_store_explicit(&obj[1+c],new_word[c],memory_order_relaxed);
    atomic_store_explicit(&obj[0],wv<<1,memory_order_release);           // new version, lock bit cleared
}

static void reclaim(shared_region* shr);
/** [thread-safe] End the given transaction.
 * @param shared Shared memory region associated with the transaction
 * @param tx     Transaction to end
 * @return Whether the whole transaction committed
**/
bool tm_end(shared_t shared, tx_t tx){
    shared_region* shr= (shared_region*) shared;
    transaction* trx= (transaction*) tx;
    if (trx->ro || (trx->wn == 0 && trx->frees.count == 0)) {        // nothing to publish
        tx_release(trx,shr);
        return true;
    }
    for(size_t i =0;i<trx->wn;++i){
        cell_t* obj=trx->ws[i].w;
        vlock_t v = atomic_load_explicit(&obj[0], memory_order_relaxed);
        if(v&LOCK_BIT || !atomic_compare_exchange_strong_explicit(&obj[0],&v,v|LOCK_BIT,memory_order_acquire,memory_order_relaxed)){
            tx_abort(trx,shr,i);
            return false;
        }
        trx->ws[i].ver=VER(v);        // version before we locked it
    }
    atomic_thread_fence(memory_order_release);    // lock bits visible before new data
    uint64_t wv= atomic_fetch_add(&shr->gvc,1)+1;
    if(wv!=trx->snap+1){//someone committed in the meanwhile
        if(!validate(trx,shr,true)) {tx_abort(trx,shr,trx->wn);return false;}
    }
    for(size_t i =0;i<trx->wn;++i){
        shift_down_old(trx->ws[i].w,wv,trx->ws[i].ver,trx->wval+i*shr->n,shr->n,trx->ws[i].kv);
    }
    if(trx->frees.count>0){
        spin_lock(&shr->lock);
        for(size_t i=0;i<trx->frees.count;++i){
            if(shr->nret==shr->capret){
                retired_t* p= realloc(shr->retired,2*shr->capret*sizeof(retired_t));
                if(!p) break;      // out of memory: the segment is simply freed later, by tm_destroy
                shr->retired= p;
                shr->capret*=2;
            }
            shr->retired[shr->nret++]=(retired_t){trx->frees.ids[i],wv};
        }
        spin_unlock(&shr->lock);
    }
    tx_release(trx,shr);
    reclaim(shr);
    return true;
}

static inline uint64_t minimum_slot(slot_t* slots){
    uint64_t min=SLOT_IDLE;
    for(size_t i =0;i<MAX_SLOTS;++i){
        uint64_t v= atomic_load(&slots[i].v);
        if(v<min) min=v;
    }
    return min;
}
// Really free the retired segments that no running transaction can reach any more.
static void reclaim(shared_region* shr){
    if(atomic_flag_test_and_set_explicit(&shr->lock,memory_order_acquire)) return;   // someone else is at it
    if(shr->nret>0){
        uint64_t min= minimum_slot(shr->slots);
        size_t keep=0;
        for(size_t i=0;i<shr->nret;++i){
            retired_t e= shr->retired[i];
            if(e.wv<=min){      // every running tx started at or after the free committed
                segment* s= atomic_load_explicit(&shr->segs[e.id],memory_order_relaxed);
                atomic_store_explicit(&shr->segs[e.id],NULL,memory_order_relaxed);
                segment_delete(s);
                ids_append(&shr->free_ids,&e.id,1);   // if this fails the id is just lost
            }else shr->retired[keep++]=e;
        }
        shr->nret=keep;
    }
    spin_unlock(&shr->lock);
}
/** [thread-safe] Memory freeing in the given transaction.
 * @param shared Shared memory region associated with the transaction
 * @param tx     Transaction to use
 * @param target Address of the first byte of the previously allocated segment to deallocate
 * @return Whether the whole transaction can continue
**/
bool tm_free(shared_t shared, tx_t tx, void*target){
    shared_region* shr= (shared_region*) shared;
    transaction* trx= (transaction*) tx;
    uint32_t seg_id = (uint32_t)((uintptr_t)target>>OFFSET_BITS);   // offset part is 0
    if(!ids_append(&trx->frees,&seg_id,1)){tx_abort(trx,shr,0);return false;}
    return true;
}

/** [thread-safe] Memory allocation in the given transaction.
 * @param shared Shared memory region associated with the transaction
 * @param tx     Transaction to use
 * @param size   Allocation requested size (in bytes), must be a positive multiple of the alignment
 * @param target Pointer in private memory receiving the address of the first byte of the newly allocated, aligned segment
 * @return Whether the whole transaction can continue (success/nomem), or not (abort_alloc)
**/
alloc_t tm_alloc(shared_t shared, tx_t tx, size_t size, void** target){
    shared_region* shr= (shared_region*) shared;
    transaction* trx= (transaction*) tx;
    size_t nwords = size>> shr->align_shift;
    segment* new_seg = segment_new(shr,nwords);       // slow part first, outside the lock
    if(! new_seg) return nomem_alloc;
    uint32_t new;
    spin_lock(&shr->lock);
    if(shr->free_ids.count!=0){
        new=shr->free_ids.ids[--shr->free_ids.count];
    }else if(shr->next_id<MAX_SEGMENTS){
        new= shr->next_id++;
    }else{
        spin_unlock(&shr->lock);
        segment_delete(new_seg);
        return nomem_alloc;
    }
    spin_unlock(&shr->lock);
    if(!ids_append(&trx->allocs,&new,1)) goto tm_alloc_fail;
    atomic_store_explicit(&shr->segs[new], new_seg, memory_order_release);
    *target = (void*)((uintptr_t)new << OFFSET_BITS);
    return success_alloc;

    tm_alloc_fail:
    spin_lock(&shr->lock);
    ids_append(&shr->free_ids,&new,1);                // give the id back
    spin_unlock(&shr->lock);
    segment_delete(new_seg);
    return nomem_alloc;
}