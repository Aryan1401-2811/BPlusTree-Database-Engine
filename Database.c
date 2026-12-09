#ifdef __APPLE__
#define _DARWIN_C_SOURCE
#endif
#define _POSIX_C_SOURCE 200809L
#define _FILE_OFFSET_BITS 64
#include "Database.h"
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <strings.h>
#include <sys/stat.h>
#include <unistd.h>

_Noreturn void db_error(const char *message) {
    fprintf(stderr, "%s\n", message);
    exit(EXIT_FAILURE);
}

/* Fixed little-endian on-disk integer representation. */
uint32_t read_u32(const void *p) {
    const unsigned char *b = p;
    return (uint32_t)b[0] | ((uint32_t)b[1] << 8) |
           ((uint32_t)b[2] << 16) | ((uint32_t)b[3] << 24);
}
void write_u32(void *p, uint32_t value) {
    unsigned char *b = p;
    for (unsigned i = 0; i < 4; ++i) b[i] = (unsigned char)(value >> (8u * i));
}
void serialize_row(const Row *source, void *destination) {
    unsigned char *b = destination;
    write_u32(b + ID_OFFSET, source->id);
    memcpy(b + USERNAME_OFFSET, source->username, USERNAME_SIZE);
    memcpy(b + EMAIL_OFFSET, source->email, EMAIL_SIZE);
}
void deserialize_row(const void *source, Row *destination) {
    const unsigned char *b = source;
    destination->id = read_u32(b + ID_OFFSET);
    memcpy(destination->username, b + USERNAME_OFFSET, USERNAME_SIZE);
    memcpy(destination->email, b + EMAIL_OFFSET, EMAIL_SIZE);
    destination->username[COLUMN_USERNAME_SIZE] = '\0';
    destination->email[COLUMN_EMAIL_SIZE] = '\0';
}

static void *checked_calloc(size_t n, size_t size) {
    void *p = calloc(n, size);
    if (!p) db_error("Memory allocation failed.");
    return p;
}
_Static_assert(sizeof(off_t) >= 8, "64-bit file offsets required");

static void page_io(int fd, void *page, uint32_t number, bool writing) {
    size_t done = 0;
    while (done < PAGE_SIZE) {
        off_t offset = (off_t)number * PAGE_SIZE + (off_t)done;
        unsigned char *p = (unsigned char *)page + done;
        ssize_t n = writing ? pwrite(fd, p, PAGE_SIZE - done, offset)
                            : pread(fd, p, PAGE_SIZE - done, offset);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) db_error(writing ? "Error writing database page." : "Error reading database page.");
        done += (size_t)n;
    }
}
/* Redo-only, no-steal WAL: uncommitted page images never reach the main file.
 * A complete footer is the commit record. Durable WAL precedes database writes.
 * Recovery is idempotent; a checkpoint syncs the database before clearing WAL. */
#define WAL_HEADER 32u
#define WAL_RECORD (8u + PAGE_SIZE)
#define WAL_FOOTER 32u
static const unsigned char wal_magic[8] = {'B','P','W','A','L','0','1',0};
static const unsigned char commit_magic[8] = {'B','P','C','O','M','0','1',0};
static void put64(unsigned char *p, uint64_t n) {
    write_u32(p, (uint32_t)n); write_u32(p + 4, (uint32_t)(n >> 32));
}
static uint64_t get64(const unsigned char *p) {
    return read_u32(p) | ((uint64_t)read_u32(p + 4) << 32);
}
static uint32_t checksum(const unsigned char *p, size_t n) {
    uint32_t h = 2166136261u;
    for (size_t i = 0; i < n; ++i) h = (h ^ p[i]) * 16777619u;
    return h;
}
static void sync_fd(int fd) {
    while (fsync(fd) < 0) if (errno != EINTR) db_error("Unable to sync file.");
}
static void truncate_fd(int fd, off_t n) {
    while (ftruncate(fd, n) < 0) if (errno != EINTR) db_error("Unable to truncate file.");
}
static void wal_io(int fd, void *buf, size_t len, off_t offset, bool write) {
    unsigned char *b = buf;
    while (len) {
        ssize_t n = write ? pwrite(fd, b, len, offset) : pread(fd, b, len, offset);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) db_error("WAL I/O failed.");
        b += n; len -= (size_t)n; offset += n;
    }
}
static void crash_at(const char *point) {
    const char *env = getenv("DB_CRASH_AT");
    if (env && strcmp(env, point) == 0) _exit(86);
}
static off_t record_offset(uint64_t n) {
    if (n > (uint64_t)(INT64_MAX - WAL_HEADER - WAL_FOOTER) / WAL_RECORD)
        db_error("WAL exceeds file offset limit.");
    return (off_t)(WAL_HEADER + n * WAL_RECORD);
}
static void clear_wal(Pager *p) {
    truncate_fd(p->wal_fd, 0);
    sync_fd(p->wal_fd);
    free(p->wal_offsets); p->wal_offsets = NULL; p->wal_capacity = 0;
    p->wal_records = 0;
}
static void wal_header(Pager *p, unsigned char *h) {
    memset(h, 0, WAL_HEADER);
    memcpy(h, wal_magic, 8);
    put64(h + 8, p->db_dev); put64(h + 16, p->db_ino);
    write_u32(h + 24, PAGE_SIZE);
    write_u32(h + 28, checksum(h, 28));
}
static void wal_append(Pager *p, const PageSlot *s) {
    if (!p->txn_active) db_error("Dirty page outside a transaction.");
    size_t page = s->page_num;
    if (page >= p->wal_capacity) {
        size_t cap = p->wal_capacity ? p->wal_capacity : 64;
        while (cap <= page) {
            if (cap > SIZE_MAX / 2) db_error("WAL index too large.");
            cap *= 2;
        }
        if (cap > SIZE_MAX / sizeof(uint64_t)) db_error("WAL index too large.");
        uint64_t *index = realloc(p->wal_offsets, cap * sizeof *index);
        if (!index) db_error("WAL index allocation failed.");
        memset(index + p->wal_capacity, 0, (cap - p->wal_capacity) * sizeof *index);
        p->wal_offsets = index; p->wal_capacity = cap;
    }
    unsigned char rec[WAL_RECORD];
    write_u32(rec, s->page_num);
    memcpy(rec + 8, s->data, PAGE_SIZE);
    write_u32(rec + 4, checksum(rec + 8, PAGE_SIZE) ^ checksum(rec, 4));
    /* Coalesce page images before commit; no committed records are overwritten. */
    bool first = p->wal_offsets[page] == 0;
    off_t off = first ? record_offset(p->wal_records) : (off_t)p->wal_offsets[page];
    wal_io(p->wal_fd, rec, sizeof rec, off, true);
    p->wal_offsets[page] = (uint64_t)off;
    if (first) ++p->wal_records;
    ++p->wal_writes;
}
static void read_record(Pager *p, off_t off, unsigned char *rec) {
    wal_io(p->wal_fd, rec, WAL_RECORD, off, false);
    if (read_u32(rec + 4) != (checksum(rec + 8, PAGE_SIZE) ^ checksum(rec, 4)))
        db_error("WAL record checksum mismatch.");
}
static bool wal_load(Pager *p, uint32_t page, void *out) {
    if (page >= p->wal_capacity || !p->wal_offsets[page]) return false;
    unsigned char rec[WAL_RECORD];
    read_record(p, (off_t)p->wal_offsets[page], rec);
    if (read_u32(rec) != page) db_error("WAL index mismatch.");
    memcpy(out, rec + 8, PAGE_SIZE);
    ++p->wal_reads;
    return true;
}
static void wal_replay(Pager *p, uint64_t count, uint32_t pages, bool recovery) {
    unsigned char rec[WAL_RECORD];
    if (pages < 2 || !count) db_error("Invalid committed WAL size.");
    /* Validate every record before modifying the main file, including recovery. */
    for (uint64_t i = 0; i < count; ++i) {
        read_record(p, record_offset(i), rec);
        if (read_u32(rec) >= pages) db_error("WAL page outside committed size.");
    }
    for (uint64_t i = 0; i < count; ++i) {
        read_record(p, record_offset(i), rec);
        page_io(p->file_descriptor, rec + 8, read_u32(rec), true);
        ++p->disk_writes;
        if (!recovery && i == 0) crash_at("during_replay");
        if (recovery && i == 0) crash_at("during_recovery");
    }
    truncate_fd(p->file_descriptor, (off_t)pages * PAGE_SIZE);
    sync_fd(p->file_descriptor);
    p->file_pages = pages;
    if (!recovery) crash_at("after_db_sync");
    clear_wal(p);
    if (!recovery) crash_at("after_wal_clear");
}
static void wal_recover(Pager *p) {
    struct stat st;
    if (fstat(p->wal_fd, &st) < 0 || st.st_size < 0) db_error("Unable to stat WAL.");
    if (!st.st_size) return;
    unsigned char f[WAL_FOOTER], h[WAL_HEADER], expected[WAL_HEADER];
    wal_header(p, expected);
    size_t header_size = st.st_size < WAL_HEADER ? (size_t)st.st_size : WAL_HEADER;
    wal_io(p->wal_fd, h, header_size, 0, false);
    if (memcmp(h, expected, header_size)) db_error("WAL belongs to another database or is damaged.");
    if (st.st_size < (off_t)(WAL_HEADER + WAL_FOOTER)) { clear_wal(p); return; }
    /* A footer can only occur on its own record boundary. */
    if ((st.st_size - WAL_HEADER - WAL_FOOTER) % WAL_RECORD != 0) { clear_wal(p); return; }
    wal_io(p->wal_fd, f, sizeof f, st.st_size - WAL_FOOTER, false);
    if (memcmp(f, commit_magic, 8)) db_error("Invalid WAL commit marker.");
    if (read_u32(f + 28) != checksum(f, 28)) db_error("Invalid WAL commit checksum.");
    uint64_t count = get64(f + 8);
    uint32_t pages = read_u32(f + 16);
    if (record_offset(count) + WAL_FOOTER != st.st_size) db_error("Invalid committed WAL length.");
    /* Ensure a visible complete commit is durable before replay, even if the
       original process died between writing the footer and syncing it. */
    sync_fd(p->wal_fd);
    wal_replay(p, count, pages, true);
}
void txn_begin(Pager *p) {
    if (p->read_only || p->txn_active || p->scope || p->pinned_frames) db_error("Invalid transaction begin.");
    unsigned char h[WAL_HEADER]; wal_header(p, h);
    wal_io(p->wal_fd, h, sizeof h, 0, true);
    p->txn_active = true;
}

/* Hash chains index resident page numbers, while a doubly linked list
 * orders resident frames from most to least recently accessed. */
static size_t bucket_for(const Pager *p, uint32_t page) {
    return ((uint64_t)page * UINT64_C(2654435761)) % p->bucket_count;
}
static size_t find_frame(const Pager *p, uint32_t page) {
    for (size_t i = p->buckets[bucket_for(p, page)]; i != NO_FRAME; i = p->slots[i].hash_next)
        if (p->slots[i].page_num == page) return i;
    return NO_FRAME;
}
static void hash_add(Pager *p, size_t i) {
    size_t b = bucket_for(p, p->slots[i].page_num);
    p->slots[i].hash_next = p->buckets[b];
    p->buckets[b] = i;
}
static void hash_remove(Pager *p, size_t i) {
    size_t *link = &p->buckets[bucket_for(p, p->slots[i].page_num)];
    while (*link != NO_FRAME && *link != i) link = &p->slots[*link].hash_next;
    if (*link == NO_FRAME) db_error("Buffer hash invariant violated.");
    *link = p->slots[i].hash_next;
}
static void lru_remove(Pager *p, size_t i) {
    PageSlot *s = &p->slots[i];
    if (s->prev != NO_FRAME) p->slots[s->prev].next = s->next;
    else p->mru = s->next;
    if (s->next != NO_FRAME) p->slots[s->next].prev = s->prev;
    else p->lru = s->prev;
}
static void lru_front(Pager *p, size_t i) {
    PageSlot *s = &p->slots[i];
    s->prev = NO_FRAME;
    s->next = p->mru;
    if (p->mru != NO_FRAME) p->slots[p->mru].prev = i;
    else p->lru = i;
    p->mru = i;
}
void page_scope_begin(Pager *p, PageScope *scope) {
    scope->previous = p->scope;
    scope->count = 0;
    p->scope = scope;
}
void page_scope_end(Pager *p, PageScope *scope) {
    if (p->scope != scope) db_error("Invalid page scope nesting.");
    for (size_t j = 0; j < scope->count; ++j) {
        PageSlot *s = &p->slots[scope->frames[j]];
        if (!s->pins) db_error("Buffer pin underflow.");
        if (--s->pins == 0) --p->pinned_frames;
    }
    p->scope = scope->previous;
}
static void pin_frame(Pager *p, size_t i) {
    PageScope *scope = p->scope;
    if (!scope) db_error("Page access outside a pin scope.");
    for (size_t j = 0; j < scope->count; ++j) if (scope->frames[j] == i) return;
    if (scope->count == SCOPE_MAX_PINS) db_error("Too many pages in one pin scope.");
    scope->frames[scope->count++] = i;
    if (p->slots[i].pins++ == 0) {
        ++p->pinned_frames;
        if (p->pinned_frames > p->peak_pinned) p->peak_pinned = p->pinned_frames;
    }
}
static void flush_frame(Pager *p, size_t i) {
    PageSlot *s = &p->slots[i];
    if (!s->dirty) return;
    wal_append(p, s);
    s->dirty = false;
}
void txn_commit(Pager *p) {
    if (!p->txn_active || p->scope || p->pinned_frames) db_error("Invalid transaction commit.");
    for (size_t i = 0; i < p->cached_pages; ++i) flush_frame(p, i);
    if (p->wal_records) {
        /* Sync images before publishing the commit footer. */
        sync_fd(p->wal_fd);
        crash_at("before_commit_marker");
        unsigned char footer[WAL_FOOTER] = {0};
        memcpy(footer, commit_magic, 8);
        put64(footer + 8, p->wal_records);
        write_u32(footer + 16, p->num_of_pages);
        write_u32(footer + 28, checksum(footer, 28));
        wal_io(p->wal_fd, footer, sizeof footer, record_offset(p->wal_records), true);
        sync_fd(p->wal_fd);
        crash_at("after_wal_sync");
        wal_replay(p, p->wal_records, p->num_of_pages, false);
    } else clear_wal(p);
    p->txn_active = false; ++p->commits;
}
void txn_rollback(Pager *p) {
    if (!p->txn_active || p->scope || p->pinned_frames) db_error("Invalid transaction rollback.");
    /* Discard all resident frames, including those read from uncommitted WAL. */
    p->cached_pages = 0; p->mru = p->lru = NO_FRAME;
    for (size_t i = 0; i < p->bucket_count; ++i) p->buckets[i] = NO_FRAME;
    p->num_of_pages = p->file_pages;
    clear_wal(p); p->txn_active = false; ++p->rollbacks;
}
static size_t claim_frame(Pager *p, uint32_t page) {
    size_t i;
    if (p->cached_pages < p->capacity) {
        i = p->cached_pages++;
        if (p->cached_pages > p->peak_cached) p->peak_cached = p->cached_pages;
    } else {
        i = p->lru;
        while (i != NO_FRAME && p->slots[i].pins) i = p->slots[i].prev;
        if (i == NO_FRAME) db_error("Buffer pool exhausted: all frames pinned.");
        if (p->slots[i].dirty) { ++p->dirty_evictions; flush_frame(p, i); }
        ++p->evictions;
        hash_remove(p, i);
        lru_remove(p, i);
    }
    PageSlot *s = &p->slots[i];
    s->page_num = page;
    s->dirty = false;
    s->pins = 0;
    hash_add(p, i);
    lru_front(p, i);
    pin_frame(p, i);
    return i;
}
static void validate_loaded_page(Pager *pager, uint32_t page_num, void *data) {
    unsigned char *raw = data;
    if (raw[NODE_TYPE_OFFSET] == PAGE_FREE || raw[NODE_TYPE_OFFSET] == PAGE_META) {
        if (raw[FORMAT_OFFSET] != 'B' || raw[FORMAT_OFFSET + 1] != DB_FORMAT_VERSION ||
            raw[IS_ROOT_OFFSET] != 0 || read_u32(raw + PARENT_POINTER_OFFSET) != INVALID_PAGE_NUM ||
            (raw[NODE_TYPE_OFFSET] == PAGE_META ? page_num != META_PAGE : page_num <= META_PAGE))
            db_error("Invalid metadata or free page.");
        return;
    }
    if (page_num == META_PAGE) db_error("Invalid metadata page.");
    NodeType type = get_node_type(data);
    if (is_node_root(data) != (page_num == 0) ||
        (page_num == 0 ? node_parent(data) != INVALID_PAGE_NUM :
         node_parent(data) >= pager->num_of_pages))
        db_error("Invalid page parent/root metadata.");
    if (type == NODE_LEAF) {
        uint32_t n = leaf_node_num_cells(data);
        if (page_num && n < LEAF_NODE_RIGHT_SPLIT_COUNT) db_error("Underfull leaf.");
        if (leaf_node_next_leaf(data) >= pager->num_of_pages) db_error("Invalid next leaf.");
    } else {
        uint32_t n = internal_node_num_keys(data);
        if (!n || (page_num && n + 1u < (INTERNAL_NODE_MAX_CELLS + 2u) / 2u))
            db_error("Underfull internal node.");
    }
}
void *get_page(Pager *p, uint32_t page) {
    if (page >= p->num_of_pages) db_error("Invalid database page reference.");
    size_t i = find_frame(p, page);
    if (i != NO_FRAME) {
        ++p->hits;
        lru_remove(p, i);
        lru_front(p, i);
        pin_frame(p, i);
    } else {
        ++p->misses;
        i = claim_frame(p, page);
        if (!wal_load(p, page, p->slots[i].data)) {
            if (page >= p->file_pages) db_error("Missing in-memory page.");
            page_io(p->file_descriptor, p->slots[i].data, page, false);
            ++p->disk_reads;
        }
        validate_loaded_page(p, page, p->slots[i].data);
    }
    return p->slots[i].data;
}
static void init_special(void *page, unsigned char type) {
    unsigned char *raw = page;
    memset(raw, 0, PAGE_SIZE);
    raw[NODE_TYPE_OFFSET] = type;
    raw[FORMAT_OFFSET] = 'B';
    raw[FORMAT_OFFSET + 1] = DB_FORMAT_VERSION;
    write_u32(raw + PARENT_POINTER_OFFSET, INVALID_PAGE_NUM);
}
static unsigned char *metadata(Pager *pager) {
    unsigned char *m = get_page(pager, META_PAGE);
    if (m[NODE_TYPE_OFFSET] != PAGE_META) db_error("Invalid metadata page.");
    return m;
}
static uint32_t free_page_count_impl(Pager *pager);
uint32_t free_page_count(Pager *pager) {
    Pager *pin_pager = pager;
    PageScope scope;
    page_scope_begin(pin_pager, &scope);
    uint32_t result = free_page_count_impl(pager);
    page_scope_end(pin_pager, &scope);
    return result;
}
static uint32_t free_page_count_impl(Pager *pager) {
    uint32_t count = read_u32(metadata(pager) + FREE_COUNT_OFFSET);
    if (count > pager->num_of_pages - 2u) db_error("Invalid free page count.");
    return count;
}
static uint32_t free_page_head_impl(Pager *pager);
uint32_t free_page_head(Pager *pager) {
    Pager *pin_pager = pager;
    PageScope scope;
    page_scope_begin(pin_pager, &scope);
    uint32_t result = free_page_head_impl(pager);
    page_scope_end(pin_pager, &scope);
    return result;
}
static uint32_t free_page_head_impl(Pager *pager) {
    uint32_t head = read_u32(metadata(pager) + FREE_HEAD_OFFSET);
    if ((head && (head <= META_PAGE || head >= pager->num_of_pages)) ||
        ((head == 0) != (free_page_count(pager) == 0))) db_error("Invalid free page head.");
    return head;
}
static uint32_t free_page_next_impl(Pager *pager, uint32_t page);
uint32_t free_page_next(Pager *pager, uint32_t page) {
    Pager *pin_pager = pager;
    PageScope scope;
    page_scope_begin(pin_pager, &scope);
    uint32_t result = free_page_next_impl(pager, page);
    page_scope_end(pin_pager, &scope);
    return result;
}
static uint32_t free_page_next_impl(Pager *pager, uint32_t page) {
    unsigned char *raw = get_page(pager, page);
    if (page <= META_PAGE || raw[NODE_TYPE_OFFSET] != PAGE_FREE) db_error("Invalid free page reference.");
    uint32_t next = read_u32(raw + FREE_HEAD_OFFSET);
    if (next && (next <= META_PAGE || next >= pager->num_of_pages || next == page))
        db_error("Invalid free page link.");
    return next;
}
static void release_page_impl(Pager *pager, uint32_t page);
void release_page(Pager *pager, uint32_t page) {
    Pager *pin_pager = pager;
    PageScope scope;
    page_scope_begin(pin_pager, &scope);
    release_page_impl(pager, page);
    page_scope_end(pin_pager, &scope);
}
static void release_page_impl(Pager *pager, uint32_t page) {
    if (page <= META_PAGE) db_error("Cannot release reserved page.");
    unsigned char *raw = get_page(pager, page);
    (void)get_node_type(raw);
    uint32_t head = free_page_head(pager), count = free_page_count(pager);
    init_special(raw, PAGE_FREE);
    write_u32(raw + FREE_HEAD_OFFSET, head);
    unsigned char *m = metadata(pager);
    write_u32(m + FREE_HEAD_OFFSET, page);
    write_u32(m + FREE_COUNT_OFFSET, count + 1u);
    mark_dirty(pager, page);
    mark_dirty(pager, META_PAGE);
}
uint32_t allocate_page(Pager *pager) {
    if (!pager->txn_active) db_error("Allocation outside transaction.");
    if (pager->num_of_pages > META_PAGE) {
        uint32_t head = free_page_head(pager);
        if (head) {
            uint32_t next = free_page_next(pager, head), count = free_page_count(pager);
            if ((next == 0) != (count == 1u)) db_error("Invalid free page chain length.");
            unsigned char *m = metadata(pager);
            write_u32(m + FREE_HEAD_OFFSET, next);
            write_u32(m + FREE_COUNT_OFFSET, count - 1u);
            mark_dirty(pager, META_PAGE);
            memset(get_page(pager, head), 0, PAGE_SIZE);
            mark_dirty(pager, head);
            return head;
        }
    }
    if (pager->num_of_pages >= TABLE_MAX_PAGES) db_error("Database capacity exceeded.");
    uint32_t page_num = pager->num_of_pages;
    ++pager->num_of_pages;
    size_t i = claim_frame(pager, page_num);
    memset(pager->slots[i].data, 0, PAGE_SIZE);
    pager->slots[i].dirty = true;
    return page_num;
}
void mark_dirty(Pager *pager, uint32_t page_num) {
    if (!pager->txn_active) db_error("Modification outside transaction.");
    size_t i = find_frame(pager, page_num);
    if (i == NO_FRAME || !pager->slots[i].pins) db_error("Dirty page must be pinned.");
    pager->slots[i].dirty = true;
}
static size_t cache_capacity(void) {
    const char *env = getenv("DB_CACHE_PAGES");
    if (!env) return DEFAULT_CACHE_PAGES;
    if (!*env) db_error("DB_CACHE_PAGES must be an integer from 64 to 65536.");
    for (const char *c = env; *c; ++c)
        if (*c < '0' || *c > '9') db_error("DB_CACHE_PAGES must be an integer from 64 to 65536.");
    errno = 0;
    unsigned long n = strtoul(env, NULL, 10);
    if (errno || n < MIN_CACHE_PAGES || n > MAX_CACHE_PAGES)
        db_error("DB_CACHE_PAGES must be an integer from 64 to 65536.");
    return (size_t)n;
}
Table *db_open(const char *filename) {
    size_t cache_pages = cache_capacity();
    size_t filename_len = strlen(filename);
    if (filename_len >= 4 && !strcmp(filename + filename_len - 4, ".wal"))
        db_error("The .wal suffix is reserved for transaction logs.");
    int fd = open(filename, O_RDWR | O_CREAT | O_NOFOLLOW, S_IRUSR | S_IWUSR);
    if (fd < 0) db_error("Unable to open database file.");
    /* Single-process database: reject a second cooperating writer. */
    struct flock lock = {0};
    lock.l_type = F_WRLCK;
    lock.l_whence = SEEK_SET;
    if (fcntl(fd, F_SETLK, &lock) < 0) db_error("Unable to lock database file.");
    struct stat st;
    if (fstat(fd, &st) < 0 || !S_ISREG(st.st_mode) || st.st_nlink != 1)
        db_error("Database must be a regular file with one hard link.");
    Pager *pager = checked_calloc(1, sizeof *pager);
    pager->file_descriptor = fd;
    pager->db_dev = (uint64_t)st.st_dev; pager->db_ino = (uint64_t)st.st_ino;
    size_t path_len = strlen(filename);
    if (path_len > SIZE_MAX - 5) db_error("Database path too long.");
    char *wal_path = checked_calloc(path_len + 5, 1);
    memcpy(wal_path, filename, path_len); memcpy(wal_path + path_len, ".wal", 5);
    pager->wal_fd = open(wal_path, O_RDWR | O_CREAT | O_NOFOLLOW, S_IRUSR | S_IWUSR);
    if (pager->wal_fd < 0) db_error("Unable to open WAL.");
    struct stat ws;
    if (fstat(pager->wal_fd, &ws) < 0 || !S_ISREG(ws.st_mode) || ws.st_nlink != 1 ||
        (ws.st_dev == st.st_dev && ws.st_ino == st.st_ino)) db_error("Invalid WAL file.");
    /* Persist directory entries before the WAL can authorize database writes. */
    char *slash = strrchr(wal_path, '/');
    const char *dir = ".";
    if (slash) { *slash = '\0'; dir = slash == wal_path ? "/" : wal_path; }
    int dirfd = open(dir, O_RDONLY);
    if (dirfd < 0) db_error("Unable to open database directory.");
    sync_fd(dirfd);
    if (close(dirfd) < 0) db_error("Unable to close database directory.");
    free(wal_path);
    wal_recover(pager);
    if (fstat(fd, &st) < 0 || st.st_size < 0 || st.st_size % PAGE_SIZE != 0 ||
        st.st_size / PAGE_SIZE > TABLE_MAX_PAGES) db_error("Invalid database file size or database exceeds page limit.");
    pager->capacity = cache_pages;
    pager->bucket_count = cache_pages * 2u + 1u;
    pager->slots = checked_calloc(cache_pages, sizeof *pager->slots);
    pager->buckets = checked_calloc(pager->bucket_count, sizeof *pager->buckets);
    for (size_t i = 0; i < pager->bucket_count; ++i) pager->buckets[i] = NO_FRAME;
    pager->mru = pager->lru = NO_FRAME;
    PageScope scope;
    pager->file_pages = (uint32_t)(st.st_size / PAGE_SIZE);
    pager->num_of_pages = pager->file_pages;
    Table *table = checked_calloc(1, sizeof *table);
    table->pager = pager;
    table->root_page_num = 0;
    bool creating = pager->num_of_pages == 0;
    if (creating) txn_begin(pager);
    page_scope_begin(pager, &scope);
    if (creating) {
        uint32_t root = allocate_page(pager);
        initialize_leaf_node(get_page(pager, root), true, INVALID_PAGE_NUM);
        uint32_t meta = allocate_page(pager);
        if (meta != META_PAGE) db_error("Invalid metadata allocation.");
        init_special(get_page(pager, meta), PAGE_META);
    } else {
        if (pager->num_of_pages < 2u) db_error("Invalid database file size.");
        (void)get_node_type(get_page(pager, 0));
        (void)free_page_head(pager); /* Root and allocator metadata only. */
    }
    page_scope_end(pager, &scope);
    if (creating) txn_commit(pager);
    return table;
}
/* Caller holds a shared database lock, so the main file is a stable committed
 * view. Do not dup/open/close the database fd here: POSIX fcntl locks are
 * process-associated and closing any fd for the inode can release the lock. */
Table *db_reader_open(const Table *writer) {
    const Pager *source = writer->pager;
    if (source->txn_active) db_error("Cannot snapshot an active writer.");
    Pager *p = checked_calloc(1, sizeof *p);
    p->read_only = true;
    p->file_descriptor = source->file_descriptor;
    p->wal_fd = -1;
    p->file_pages = p->num_of_pages = source->file_pages;
    p->capacity = MIN_CACHE_PAGES;
    p->bucket_count = p->capacity * 2u + 1u;
    p->slots = checked_calloc(p->capacity, sizeof *p->slots);
    p->buckets = checked_calloc(p->bucket_count, sizeof *p->buckets);
    for (size_t i = 0; i < p->bucket_count; ++i) p->buckets[i] = NO_FRAME;
    p->mru = p->lru = NO_FRAME;
    Table *t = checked_calloc(1, sizeof *t);
    t->pager = p; t->root_page_num = writer->root_page_num;
    return t;
}
void db_close(Table *table) {
    Pager *pager = table->pager;
    if (pager->scope || pager->pinned_frames) db_error("Leaked page pins at close.");
    if (pager->txn_active) txn_rollback(pager);
    free(pager->slots);
    free(pager->buckets);
    if (!pager->read_only) {
        if (close(pager->wal_fd) < 0) db_error("Unable to close WAL.");
        if (close(pager->file_descriptor) < 0) db_error("Unable to close database file.");
    }
    free(pager);
    free(table);
}

static bool parse_id(const char *id, uint32_t *value) {
    if (!id || !*id) return false;
    for (const char *p = id; *p; ++p) if (*p < '0' || *p > '9') return false;
    errno = 0;
    char *end;
    uintmax_t n = strtoumax(id, &end, 10);
    if (errno == ERANGE || *end || n > UINT32_MAX) return false;
    *value = (uint32_t)n;
    return true;
}
static PrepareResult prepare_statement(char *line, Statement *statement) {
    const char *delim = " \t\r\n";
    char *save = NULL, *tokens[8];
    size_t n = 0;
    for (char *t = strtok_r(line, delim, &save); t; t = strtok_r(NULL, delim, &save)) {
        if (n == sizeof tokens / sizeof *tokens) return PREPARE_SYNTAX_ERROR;
        tokens[n++] = t;
    }
    if (!n) return PREPARE_SYNTAX_ERROR;
    const char *cmd = tokens[0];
    Row *row = &statement->row_to_insert;
    if (strcmp(cmd, "select") == 0) {
        if (n == 1) { statement->type = STATEMENT_SELECT; return PREPARE_SUCCESS; }
        if (n == 2 && strcmp(tokens[1], "count(*)") == 0) {
            statement->type = STATEMENT_COUNT; return PREPARE_SUCCESS;
        }
        if (n < 4 || strcmp(tokens[1], "where") || strcmp(tokens[2], "id")) return PREPARE_SYNTAX_ERROR;
        if (n == 5 && strcmp(tokens[3], "=") == 0) {
            if (!parse_id(tokens[4], &row->id)) return PREPARE_INVALID_ID;
            statement->type = STATEMENT_POINT; return PREPARE_SUCCESS;
        }
        if (n == 7 && strcmp(tokens[3], "between") == 0 && strcmp(tokens[5], "and") == 0) {
            if (!parse_id(tokens[4], &row->id) || !parse_id(tokens[6], &statement->upper)) return PREPARE_INVALID_ID;
            if (row->id > statement->upper) return PREPARE_SYNTAX_ERROR;
            statement->type = STATEMENT_RANGE; return PREPARE_SUCCESS;
        }
        return PREPARE_SYNTAX_ERROR;
    }
    if (strcmp(cmd, "delete") == 0) {
        if (n != 2) return PREPARE_SYNTAX_ERROR;
        if (!parse_id(tokens[1], &row->id)) return PREPARE_INVALID_ID;
        statement->type = STATEMENT_DELETE; return PREPARE_SUCCESS;
    }
    bool update = strcmp(cmd, "update") == 0;
    if (!update && strcmp(cmd, "insert")) return PREPARE_UNRECOGNIZED_STATEMENT;
    if (n != 4) return PREPARE_SYNTAX_ERROR;
    if (!parse_id(tokens[1], &row->id)) return PREPARE_INVALID_ID;
    if (strlen(tokens[2]) > COLUMN_USERNAME_SIZE || strlen(tokens[3]) > COLUMN_EMAIL_SIZE)
        return PREPARE_STRING_TOO_LONG;
    strcpy(row->username, tokens[2]);
    strcpy(row->email, tokens[3]);
    statement->type = update ? STATEMENT_UPDATE : STATEMENT_INSERT;
    return PREPARE_SUCCESS;
}
static ExecuteResult execute_insert_impl(const Statement *statement, Table *table);
static ExecuteResult execute_insert(const Statement *statement, Table *table) {
    Pager *pin_pager = table->pager;
    PageScope scope;
    page_scope_begin(pin_pager, &scope);
    ExecuteResult result = execute_insert_impl(statement, table);
    page_scope_end(pin_pager, &scope);
    return result;
}
static ExecuteResult execute_insert_impl(const Statement *statement, Table *table) {
    const Row *row = &statement->row_to_insert;
    Cursor *cursor = table_find(table, row->id);
    void *node = get_page(table->pager, cursor->page_num);
    if (cursor->cell_num < leaf_node_num_cells(node) && leaf_node_key(node, cursor->cell_num) == row->id) {
        free(cursor);
        return EXECUTE_DUPLICATE_KEY;
    }
    if (pages_needed_for_insert(cursor) > ((uint64_t)TABLE_MAX_PAGES - table->pager->num_of_pages + free_page_count(table->pager))) {
        free(cursor);
        return EXECUTE_TABLE_FULL;
    }
    leaf_node_insert(cursor, row->id, row);
    free(cursor);
    return EXECUTE_SUCCESS;
}
static void print_row_impl(Cursor *cursor, FILE *out);
static void print_row(Cursor *cursor, FILE *out) {
    Pager *pin_pager = cursor->table->pager;
    PageScope scope;
    page_scope_begin(pin_pager, &scope);
    print_row_impl(cursor, out);
    page_scope_end(pin_pager, &scope);
}
static void print_row_impl(Cursor *cursor, FILE *out) {
    Row row;
    deserialize_row(cursor_value(cursor), &row);
    fprintf(out, "(%" PRIu32 " , %s , %s)\n", row.id, row.username, row.email);
}
static bool cursor_matches_impl(Cursor *cursor, uint32_t id);
static bool cursor_matches(Cursor *cursor, uint32_t id) {
    Pager *pin_pager = cursor->table->pager;
    PageScope scope;
    page_scope_begin(pin_pager, &scope);
    bool result = cursor_matches_impl(cursor, id);
    page_scope_end(pin_pager, &scope);
    return result;
}
static bool cursor_matches_impl(Cursor *cursor, uint32_t id) {
    void *node = get_page(cursor->table->pager, cursor->page_num);
    return cursor->cell_num < leaf_node_num_cells(node) && leaf_node_key(node, cursor->cell_num) == id;
}
static ExecuteResult execute_statement_impl(const Statement *statement, Table *table, FILE *out);
static ExecuteResult execute_statement(const Statement *statement, Table *table, FILE *out) {
    Pager *pin_pager = table->pager;
    PageScope scope;
    page_scope_begin(pin_pager, &scope);
    ExecuteResult result = execute_statement_impl(statement, table, out);
    page_scope_end(pin_pager, &scope);
    return result;
}
static ExecuteResult execute_statement_impl(const Statement *statement, Table *table, FILE *out) {
    if (statement->type == STATEMENT_INSERT) return execute_insert(statement, table);
    uint32_t id = statement->row_to_insert.id;
    if (statement->type == STATEMENT_POINT || statement->type == STATEMENT_UPDATE || statement->type == STATEMENT_DELETE) {
        Cursor *cursor = table_find(table, id);
        if (!cursor_matches(cursor, id)) {
            free(cursor);
            return statement->type == STATEMENT_POINT ? EXECUTE_SUCCESS : EXECUTE_NOT_FOUND;
        }
        if (statement->type == STATEMENT_POINT) print_row(cursor, out);
        else if (statement->type == STATEMENT_UPDATE) {
            serialize_row(&statement->row_to_insert, cursor_value(cursor));
            mark_dirty(table->pager, cursor->page_num);
        } else leaf_node_delete(cursor);
        free(cursor);
        return EXECUTE_SUCCESS;
    }
    Cursor *cursor = statement->type == STATEMENT_RANGE ? table_find(table, id) : table_start(table);
    if (statement->type == STATEMENT_RANGE && !cursor->end_of_table &&
        cursor->cell_num == leaf_node_num_cells(get_page(table->pager, cursor->page_num))) cursor_advance(cursor);
    uint64_t count = 0;
    while (!cursor->end_of_table) {
        PageScope scan_scope;
        page_scope_begin(table->pager, &scan_scope);
        bool past_range = statement->type == STATEMENT_RANGE &&
            read_u32(cursor_value(cursor)) > statement->upper;
        if (!past_range && statement->type != STATEMENT_COUNT) print_row(cursor, out);
        page_scope_end(table->pager, &scan_scope);
        if (past_range) break;
        ++count;
        cursor_advance(cursor);
    }
    if (statement->type == STATEMENT_COUNT) fprintf(out, "Count: %" PRIu64 "\n", count);
    free(cursor);
    return EXECUTE_SUCCESS;
}
bool db_command(Table *table, char *input, FILE *out) {
    if (!*input) return true;
    if (strcmp(input, ".exit") == 0) return false;
    Pager *txn = table->pager;
    if (!strcasecmp(input, "begin") || !strcasecmp(input, "begin transaction")) {
        if (txn->read_only) fprintf(out, "Read-only session.\n");
        else if (txn->txn_active) fprintf(out, "%s\n", "Transaction already active.");
        else { txn_begin(txn); fprintf(out, "%s\n", "Transaction started."); }
        return true;
    }
    if (!strcasecmp(input, "commit")) {
        if (!txn->txn_active) fprintf(out, "%s\n", "No active transaction.");
        else { txn_commit(txn); fprintf(out, "%s\n", "Committed."); }
        return true;
    }
    if (!strcasecmp(input, "rollback")) {
        if (!txn->txn_active) fprintf(out, "%s\n", "No active transaction.");
        else { txn_rollback(txn); fprintf(out, "%s\n", "Rolled back."); }
        return true;
    }
    if (!strcmp(input, ".checkpoint")) {
        if (txn->read_only) fprintf(out, "Read-only session.\n");
        else if (txn->txn_active) fprintf(out, "%s\n", "Cannot checkpoint an active transaction.");
        else { sync_fd(txn->file_descriptor); fprintf(out, "%s\n", "Checkpoint complete."); }
        return true;
    }
    if (strcmp(input, ".check") == 0) {
        validate_tree(table);
        fprintf(out, "%s\n", "Tree integrity OK.");
        return true;
    }
    if (strcmp(input, ".stats") == 0) {
        Pager *p = table->pager;
        uint32_t free_count = free_page_count(p);
        uint64_t accesses = p->hits + p->misses;
        fprintf(out, "Pages: %" PRIu32 "\nCached pages: %zu\nLogical size: %" PRIu64
               " bytes\nInternal keys/page: %u\nFree pages: %" PRIu32 "\n",
               p->num_of_pages, p->cached_pages, (uint64_t)p->num_of_pages * PAGE_SIZE,
               INTERNAL_NODE_MAX_CELLS, free_count);
        fprintf(out, "Cache capacity: %zu\nCache payload capacity: %zu bytes\n"
               "Peak cached pages: %zu\nPinned frames: %zu\nPeak pinned frames: %zu\n"
               "Cache hits: %" PRIu64 "\nCache misses: %" PRIu64 "\nCache hit ratio: %.2f%%\n"
               "Evictions: %" PRIu64 "\nDirty evictions: %" PRIu64 "\n"
               "Disk page reads: %" PRIu64 "\nDisk page writes: %" PRIu64 "\n",
               p->capacity, p->capacity * PAGE_SIZE, p->peak_cached, p->pinned_frames,
               p->peak_pinned, p->hits, p->misses,
               accesses ? 100.0 * (double)p->hits / (double)accesses : 0.0,
               p->evictions, p->dirty_evictions, p->disk_reads, p->disk_writes);
        fprintf(out, "Transaction: %s\nWAL records: %" PRIu64 "\nWAL page reads: %" PRIu64
               "\nWAL page writes: %" PRIu64 "\nCommits: %" PRIu64 "\nRollbacks: %" PRIu64 "\n",
               p->txn_active ? "active" : "none", p->wal_records, p->wal_reads,
               p->wal_writes, p->commits, p->rollbacks);
        return true;
    }
    if (strcmp(input, ".btree") == 0) {
        validate_tree(table);
        fprintf(out, "%s\n", "B+ Tree:");
        print_tree(table->pager, table->root_page_num, 0, out);
        return true;
    }
    if (input[0] == '.') { fprintf(out, "Unrecognized command '%s'\n", input); return true; }
    Statement statement = {0};
    switch (prepare_statement(input, &statement)) {
        case PREPARE_SUCCESS: break;
        case PREPARE_INVALID_ID: fprintf(out, "%s\n", "ID must be an integer from 0 to 4294967295"); return true;
        case PREPARE_STRING_TOO_LONG: fprintf(out, "%s\n", "String is too long"); return true;
        case PREPARE_SYNTAX_ERROR: fprintf(out, "%s\n", "Syntax error"); return true;
        case PREPARE_UNRECOGNIZED_STATEMENT: fprintf(out, "Unrecognized keyword '%s'.\n", input); return true;
    }
    bool mutation = statement.type == STATEMENT_INSERT || statement.type == STATEMENT_UPDATE || statement.type == STATEMENT_DELETE;
    if (mutation && txn->read_only) { fprintf(out, "Read-only session.\n"); return true; }
    bool automatic = mutation && !txn->txn_active;
    if (automatic) txn_begin(txn);
    ExecuteResult outcome = execute_statement(&statement, table, out);
    if (table->pager->scope || table->pager->pinned_frames) db_error("Leaked page pins after statement.");
    if (automatic) { if (outcome == EXECUTE_SUCCESS) txn_commit(txn); else txn_rollback(txn); }
    switch (outcome) {
        case EXECUTE_SUCCESS: fprintf(out, "%s\n", "Executed."); break;
        case EXECUTE_TABLE_FULL: fprintf(out, "%s\n", "Table full."); break;
        case EXECUTE_DUPLICATE_KEY: fprintf(out, "%s\n", "Duplicate key."); break;
        case EXECUTE_NOT_FOUND: fprintf(out, "%s\n", "Key not found."); break;
    }
    return true;
}
int main(int argc, char *argv[]) {
    if (argc != 2) {
        fprintf(stderr, "Usage: %s <database-file>\n", argv[0]);
        return EXIT_FAILURE;
    }
    Table *table = db_open(argv[1]);
    char *line = NULL;
    size_t capacity = 0;
    int result = EXIT_SUCCESS;
    while (true) {
        printf("db > ");
        fflush(stdout);
        ssize_t n = getline(&line, &capacity, stdin);
        if (n < 0) {
            if (ferror(stdin)) { perror("Input error"); result = EXIT_FAILURE; }
            break;
        }
        if (memchr(line, '\0', (size_t)n)) { puts("Syntax error"); continue; }
        char *input = line + strspn(line, " \t\r\n");
        size_t len = strlen(input);
        while (len && strchr(" \t\r\n", input[len - 1])) input[--len] = '\0';
        if (!db_command(table, input, stdout)) break;
    }
    free(line);
    db_close(table);
    return result;
}
