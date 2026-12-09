#ifndef DATABASE_H
#define DATABASE_H

#include <stdio.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <sys/types.h>

#define COLUMN_USERNAME_SIZE 32u
#define COLUMN_EMAIL_SIZE 255u
#define ID_SIZE 4u
#define USERNAME_SIZE (COLUMN_USERNAME_SIZE + 1u)
#define EMAIL_SIZE (COLUMN_EMAIL_SIZE + 1u)
#define ID_OFFSET 0u
#define USERNAME_OFFSET ID_SIZE
#define EMAIL_OFFSET (USERNAME_OFFSET + USERNAME_SIZE)
#define ROW_SIZE (EMAIL_OFFSET + EMAIL_SIZE)
#define PAGE_SIZE 4096u
#define INVALID_PAGE_NUM UINT32_MAX
#define TABLE_MAX_PAGES INVALID_PAGE_NUM
#define MAX_TREE_DEPTH 32u
#define DB_FORMAT_VERSION 3u
#define META_PAGE 1u
#define PAGE_FREE 2u
#define PAGE_META 3u
#define FREE_HEAD_OFFSET 8u
#define FREE_COUNT_OFFSET 12u

/* Explicit byte layout; no compiler padding or unaligned pointer casts. */
#define NODE_TYPE_OFFSET 0u
#define IS_ROOT_OFFSET 1u
#define FORMAT_OFFSET 2u
#define PARENT_POINTER_OFFSET 4u
#define COMMON_NODE_HEADER_SIZE 8u
#define LEAF_NODE_NUM_CELLS_OFFSET 8u
#define LEAF_NODE_NEXT_LEAF_OFFSET 12u
#define LEAF_NODE_HEADER_SIZE 16u
#define LEAF_NODE_KEY_SIZE 4u
#define LEAF_NODE_CELL_SIZE (LEAF_NODE_KEY_SIZE + ROW_SIZE)
#define LEAF_NODE_MAX_CELLS ((PAGE_SIZE - LEAF_NODE_HEADER_SIZE) / LEAF_NODE_CELL_SIZE)
#define LEAF_NODE_LEFT_SPLIT_COUNT ((LEAF_NODE_MAX_CELLS + 2u) / 2u)
#define LEAF_NODE_RIGHT_SPLIT_COUNT (LEAF_NODE_MAX_CELLS + 1u - LEAF_NODE_LEFT_SPLIT_COUNT)
#define INTERNAL_NODE_NUM_KEYS_OFFSET 8u
#define INTERNAL_NODE_RIGHT_CHILD_OFFSET 12u
#define INTERNAL_NODE_HEADER_SIZE 16u
#define INTERNAL_NODE_CELL_SIZE 8u
#define INTERNAL_NODE_MAX_CELLS ((PAGE_SIZE - INTERNAL_NODE_HEADER_SIZE) / INTERNAL_NODE_CELL_SIZE)
_Static_assert(INTERNAL_NODE_MAX_CELLS >= 3u && INTERNAL_NODE_MAX_CELLS <= (PAGE_SIZE - INTERNAL_NODE_HEADER_SIZE) / INTERNAL_NODE_CELL_SIZE, "Invalid internal capacity");

typedef struct {
    uint32_t id;
    char username[USERNAME_SIZE];
    char email[EMAIL_SIZE];
} Row;

/* A fixed number of frames and a hash table: no per-disk-page cache metadata. */
#define DEFAULT_CACHE_PAGES 1024u
#define MIN_CACHE_PAGES 64u
#define MAX_CACHE_PAGES 65536u
#define NO_FRAME SIZE_MAX
#define SCOPE_MAX_PINS (MAX_TREE_DEPTH + 16u)

typedef struct {
    unsigned char data[PAGE_SIZE];
    uint32_t page_num;
    uint32_t pins;
    bool dirty;
    size_t hash_next, prev, next;
} PageSlot;

typedef struct PageScope {
    struct PageScope *previous;
    size_t count;
    size_t frames[SCOPE_MAX_PINS];
} PageScope;

typedef struct {
    int file_descriptor;
    int wal_fd;
    bool txn_active;
    bool read_only; /* Reader cache borrows the server-owned database fd. */
    uint64_t wal_records, wal_reads, wal_writes, commits, rollbacks;
    uint64_t *wal_offsets;
    size_t wal_capacity;
    uint64_t db_dev, db_ino;
    uint32_t file_pages;
    uint32_t num_of_pages;
    size_t capacity, cached_pages, bucket_count;
    PageSlot *slots;
    size_t *buckets;
    size_t mru, lru;
    PageScope *scope;
    uint64_t hits, misses, evictions, dirty_evictions, disk_reads, disk_writes;
    size_t peak_cached, pinned_frames, peak_pinned;
} Pager;

typedef struct { Pager *pager; uint32_t root_page_num; } Table;
typedef struct {
    Table *table;
    uint32_t page_num;
    uint32_t cell_num;
    bool end_of_table;
} Cursor;

typedef enum { NODE_INTERNAL = 0, NODE_LEAF = 1 } NodeType;
typedef enum { STATEMENT_INSERT, STATEMENT_SELECT, STATEMENT_POINT, STATEMENT_RANGE, STATEMENT_COUNT, STATEMENT_UPDATE, STATEMENT_DELETE } StatementType;
typedef struct { StatementType type; Row row_to_insert; uint32_t upper; } Statement;
typedef enum { PREPARE_SUCCESS, PREPARE_INVALID_ID, PREPARE_STRING_TOO_LONG,
               PREPARE_SYNTAX_ERROR, PREPARE_UNRECOGNIZED_STATEMENT } PrepareResult;
typedef enum { EXECUTE_SUCCESS, EXECUTE_TABLE_FULL, EXECUTE_DUPLICATE_KEY, EXECUTE_NOT_FOUND } ExecuteResult;

_Noreturn void db_error(const char *message);
uint32_t read_u32(const void *p);
void write_u32(void *p, uint32_t value);
void serialize_row(const Row *source, void *destination);
void deserialize_row(const void *source, Row *destination);
/* Returned pointers remain valid only until the current scope ends. */
void page_scope_begin(Pager *pager, PageScope *scope);
void page_scope_end(Pager *pager, PageScope *scope);
void *get_page(Pager *pager, uint32_t page_num);
uint32_t allocate_page(Pager *pager);
void release_page(Pager *pager, uint32_t page);
uint32_t free_page_count(Pager *pager);
uint32_t free_page_head(Pager *pager);
uint32_t free_page_next(Pager *pager, uint32_t page);
void mark_dirty(Pager *pager, uint32_t page_num);
Table *db_open(const char *filename);
void db_close(Table *table);
Table *db_reader_open(const Table *writer);
bool db_command(Table *table, char *input, FILE *out);
void txn_begin(Pager *p);
void txn_commit(Pager *p);
void txn_rollback(Pager *p);

NodeType get_node_type(const void *node);
bool is_node_root(const void *node);
uint32_t node_parent(const void *node);
void initialize_leaf_node(void *node, bool root, uint32_t parent);
uint32_t leaf_node_num_cells(const void *node);
uint32_t leaf_node_key(const void *node, uint32_t cell_num);
void *leaf_node_value(void *node, uint32_t cell_num);
uint32_t leaf_node_next_leaf(const void *node);
uint32_t internal_node_num_keys(const void *node);
uint32_t internal_node_key(const void *node, uint32_t key_num);
uint32_t internal_node_child(const void *node, uint32_t child_num);
uint32_t internal_node_find_child(const void *node, uint32_t key);
uint32_t pages_needed_for_insert(const Cursor *cursor);
void leaf_node_insert(Cursor *cursor, uint32_t key, const Row *value);
void leaf_node_delete(Cursor *cursor);
void print_tree(Pager *pager, uint32_t page_num, uint32_t level, FILE *out);
void validate_tree(Table *table);

Cursor *table_start(Table *table);
Cursor *table_find(Table *table, uint32_t key);
Cursor *leaf_node_find(Table *table, uint32_t page_num, uint32_t key);
void *cursor_value(Cursor *cursor);
void cursor_advance(Cursor *cursor);

#endif
