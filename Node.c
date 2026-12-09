#include "Database.h"
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static uint32_t field(const void *node, size_t offset) {
    return read_u32((const unsigned char *)node + offset);
}
static void set_field(void *node, size_t offset, uint32_t value) {
    write_u32((unsigned char *)node + offset, value);
}
static void check_format(const void *node) {
    const unsigned char *p = node;
    if (p[FORMAT_OFFSET] != 'B' || p[FORMAT_OFFSET + 1] != DB_FORMAT_VERSION || p[IS_ROOT_OFFSET] > 1)
        db_error("Unsupported or corrupt database format. Use a new database file.");
}
NodeType get_node_type(const void *node) {
    check_format(node);
    unsigned char type = ((const unsigned char *)node)[NODE_TYPE_OFFSET];
    if (type != NODE_LEAF && type != NODE_INTERNAL) db_error("Invalid node type.");
    return (NodeType)type;
}
bool is_node_root(const void *node) { return ((const unsigned char *)node)[IS_ROOT_OFFSET] != 0; }
uint32_t node_parent(const void *node) { return field(node, PARENT_POINTER_OFFSET); }
static void set_parent_impl(Pager *pager, uint32_t page, uint32_t parent);
static void set_parent(Pager *pager, uint32_t page, uint32_t parent) {
    Pager *pin_pager = pager;
    PageScope scope;
    page_scope_begin(pin_pager, &scope);
    set_parent_impl(pager, page, parent);
    page_scope_end(pin_pager, &scope);
}
static void set_parent_impl(Pager *pager, uint32_t page, uint32_t parent) {
    unsigned char *node = get_page(pager, page);
    node[IS_ROOT_OFFSET] = 0;
    set_field(node, PARENT_POINTER_OFFSET, parent);
    mark_dirty(pager, page);
}
static void initialize_node(void *node, NodeType type, bool root, uint32_t parent) {
    memset(node, 0, PAGE_SIZE);
    unsigned char *p = node;
    p[NODE_TYPE_OFFSET] = (unsigned char)type;
    p[IS_ROOT_OFFSET] = root ? 1 : 0;
    p[FORMAT_OFFSET] = 'B';
    p[FORMAT_OFFSET + 1] = DB_FORMAT_VERSION;
    set_field(node, PARENT_POINTER_OFFSET, parent);
}
void initialize_leaf_node(void *node, bool root, uint32_t parent) {
    initialize_node(node, NODE_LEAF, root, parent);
}
uint32_t leaf_node_num_cells(const void *node) {
    uint32_t n = field(node, LEAF_NODE_NUM_CELLS_OFFSET);
    if (n > LEAF_NODE_MAX_CELLS) db_error("Invalid leaf cell count.");
    return n;
}
static size_t leaf_offset(uint32_t i) {
    if (i >= LEAF_NODE_MAX_CELLS) db_error("Invalid leaf cell index.");
    return LEAF_NODE_HEADER_SIZE + (size_t)i * LEAF_NODE_CELL_SIZE;
}
static void *leaf_cell(void *node, uint32_t i) { return (unsigned char *)node + leaf_offset(i); }
uint32_t leaf_node_key(const void *node, uint32_t i) { return field(node, leaf_offset(i)); }
void *leaf_node_value(void *node, uint32_t i) { return (unsigned char *)leaf_cell(node, i) + LEAF_NODE_KEY_SIZE; }
uint32_t leaf_node_next_leaf(const void *node) { return field(node, LEAF_NODE_NEXT_LEAF_OFFSET); }
uint32_t internal_node_num_keys(const void *node) {
    uint32_t n = field(node, INTERNAL_NODE_NUM_KEYS_OFFSET);
    if (n > INTERNAL_NODE_MAX_CELLS) db_error("Invalid internal key count.");
    return n;
}
static size_t internal_offset(uint32_t i) {
    if (i >= INTERNAL_NODE_MAX_CELLS) db_error("Invalid internal cell index.");
    return INTERNAL_NODE_HEADER_SIZE + (size_t)i * INTERNAL_NODE_CELL_SIZE;
}
uint32_t internal_node_key(const void *node, uint32_t i) {
    if (i >= internal_node_num_keys(node)) db_error("Invalid internal key index.");
    return field(node, internal_offset(i) + 4u);
}
uint32_t internal_node_child(const void *node, uint32_t i) {
    uint32_t n = internal_node_num_keys(node);
    if (i > n) db_error("Invalid internal child index.");
    return field(node, i == n ? INTERNAL_NODE_RIGHT_CHILD_OFFSET : internal_offset(i));
}
static uint32_t node_max_key_impl(Pager *pager, uint32_t page);
static uint32_t node_max_key(Pager *pager, uint32_t page) {
    Pager *pin_pager = pager;
    PageScope scope;
    page_scope_begin(pin_pager, &scope);
    uint32_t result = node_max_key_impl(pager, page);
    page_scope_end(pin_pager, &scope);
    return result;
}
static uint32_t node_max_key_impl(Pager *pager, uint32_t page) {
    for (uint32_t depth = 0; depth < MAX_TREE_DEPTH; ++depth) {
        void *node = get_page(pager, page);
        if (get_node_type(node) == NODE_LEAF) {
            uint32_t n = leaf_node_num_cells(node);
            if (!n) db_error("Empty subtree.");
            return leaf_node_key(node, n - 1);
        }
        page = internal_node_child(node, internal_node_num_keys(node));
    }
    db_error("Cyclic tree reference.");
}
/* Rebuild an internal node from its ordered child page numbers. Each
 * separator is the maximum key of the child immediately to its left. */
static void write_internal_impl(Pager *pager, uint32_t page, bool root, uint32_t parent,
                           const uint32_t *children, uint32_t count);
static void write_internal(Pager *pager, uint32_t page, bool root, uint32_t parent,
                           const uint32_t *children, uint32_t count) {
    Pager *pin_pager = pager;
    PageScope scope;
    page_scope_begin(pin_pager, &scope);
    write_internal_impl(pager, page, root, parent, children, count);
    page_scope_end(pin_pager, &scope);
}
static void write_internal_impl(Pager *pager, uint32_t page, bool root, uint32_t parent,
                           const uint32_t *children, uint32_t count) {
    if (count < 2 || count > INTERNAL_NODE_MAX_CELLS + 1u) db_error("Invalid internal child count.");
    void *node = get_page(pager, page);
    initialize_node(node, NODE_INTERNAL, root, parent);
    set_field(node, INTERNAL_NODE_NUM_KEYS_OFFSET, count - 1);
    for (uint32_t i = 0; i < count; ++i) {
        set_parent(pager, children[i], page);
        if (i == count - 1) set_field(node, INTERNAL_NODE_RIGHT_CHILD_OFFSET, children[i]);
        else {
            set_field(node, internal_offset(i), children[i]);
            set_field(node, internal_offset(i) + 4u, node_max_key(pager, children[i]));
        }
    }
    mark_dirty(pager, page);
}
/* Keep page 0 as the root by moving the old root into a new left page. */
static void create_new_root_impl(Table *table, uint32_t right_page);
static void create_new_root(Table *table, uint32_t right_page) {
    Pager *pin_pager = table->pager;
    PageScope scope;
    page_scope_begin(pin_pager, &scope);
    create_new_root_impl(table, right_page);
    page_scope_end(pin_pager, &scope);
}
static void create_new_root_impl(Table *table, uint32_t right_page) {
    Pager *pager = table->pager;
    uint32_t root_page = table->root_page_num;
    uint32_t left_page = allocate_page(pager);
    void *left = get_page(pager, left_page);
    memcpy(left, get_page(pager, root_page), PAGE_SIZE);
    if (get_node_type(left) == NODE_INTERNAL) {
        uint32_t n = internal_node_num_keys(left);
        for (uint32_t i = 0; i <= n; ++i) set_parent(pager, internal_node_child(left, i), left_page);
    }
    uint32_t children[] = {left_page, right_page};
    write_internal(pager, root_page, true, INVALID_PAGE_NUM, children, 2);
}
static void insert_split_child_impl(Table *table, uint32_t left_page, uint32_t right_page);
static void insert_split_child(Table *table, uint32_t left_page, uint32_t right_page) {
    Pager *pin_pager = table->pager;
    PageScope scope;
    page_scope_begin(pin_pager, &scope);
    insert_split_child_impl(table, left_page, right_page);
    page_scope_end(pin_pager, &scope);
}
static void insert_split_child_impl(Table *table, uint32_t left_page, uint32_t right_page) {
    Pager *pager = table->pager;
    void *left = get_page(pager, left_page);
    if (is_node_root(left)) { create_new_root(table, right_page); return; }
    uint32_t parent_page = node_parent(left);
    void *parent = get_page(pager, parent_page);
    bool root = is_node_root(parent);
    uint32_t grandparent = node_parent(parent);
    uint32_t keys = internal_node_num_keys(parent);
    uint32_t left_max = node_max_key(pager, left_page);
    uint32_t index = internal_node_find_child(parent, left_max);
    if (internal_node_child(parent, index) != left_page)
        db_error("Split child not present in its parent.");
    /* The split changes only one child entry when the parent has space. */
    if (keys < INTERNAL_NODE_MAX_CELLS) {
        if (index < keys) {
            unsigned char *cells = (unsigned char *)parent + INTERNAL_NODE_HEADER_SIZE;
            memmove(cells + (size_t)(index + 1u) * INTERNAL_NODE_CELL_SIZE,
                    cells + (size_t)index * INTERNAL_NODE_CELL_SIZE,
                    (size_t)(keys - index) * INTERNAL_NODE_CELL_SIZE);
            set_field(parent, internal_offset(index + 1u), right_page);
            set_field(parent, internal_offset(index + 1u) + 4u, node_max_key(pager, right_page));
        } else {
            set_field(parent, INTERNAL_NODE_RIGHT_CHILD_OFFSET, right_page);
        }
        set_field(parent, internal_offset(index), left_page);
        set_field(parent, internal_offset(index) + 4u, left_max);
        set_field(parent, INTERNAL_NODE_NUM_KEYS_OFFSET, keys + 1u);
        set_parent(pager, right_page, parent_page);
        mark_dirty(pager, parent_page);
        return;
    }
    uint32_t children[INTERNAL_NODE_MAX_CELLS + 2u];
    uint32_t count = 0;
    for (uint32_t i = 0; i <= keys; ++i) {
        children[count++] = internal_node_child(parent, i);
        if (i == index) children[count++] = right_page;
    }
    uint32_t new_page = allocate_page(pager);
    uint32_t left_count = (count + 1u) / 2u;
    write_internal(pager, parent_page, root, grandparent, children, left_count);
    write_internal(pager, new_page, false, grandparent, children + left_count, count - left_count);
    insert_split_child(table, parent_page, new_page);
}
/* Reserve enough capacity for every split before changing any page. */
static uint32_t pages_needed_for_insert_impl(const Cursor *cursor);
uint32_t pages_needed_for_insert(const Cursor *cursor) {
    Pager *pin_pager = cursor->table->pager;
    PageScope scope;
    page_scope_begin(pin_pager, &scope);
    uint32_t result = pages_needed_for_insert_impl(cursor);
    page_scope_end(pin_pager, &scope);
    return result;
}
static uint32_t pages_needed_for_insert_impl(const Cursor *cursor) {
    Pager *pager = cursor->table->pager;
    void *node = get_page(pager, cursor->page_num);
    if (leaf_node_num_cells(node) < LEAF_NODE_MAX_CELLS) return 0;
    uint32_t pages = 1;
    for (uint32_t depth = 0; !is_node_root(node); ++depth) {
        if (depth >= MAX_TREE_DEPTH) db_error("Cyclic parent reference.");
        node = get_page(pager, node_parent(node));
        if (get_node_type(node) != NODE_INTERNAL) db_error("Invalid parent type.");
        if (internal_node_num_keys(node) < INTERNAL_NODE_MAX_CELLS) return pages;
        ++pages;
    }
    return pages + 1; /* root split also allocates the moved left root */
}
static void leaf_node_insert_impl(Cursor *cursor, uint32_t key, const Row *value);
void leaf_node_insert(Cursor *cursor, uint32_t key, const Row *value) {
    Pager *pin_pager = cursor->table->pager;
    PageScope scope;
    page_scope_begin(pin_pager, &scope);
    leaf_node_insert_impl(cursor, key, value);
    page_scope_end(pin_pager, &scope);
}
static void leaf_node_insert_impl(Cursor *cursor, uint32_t key, const Row *value) {
    Table *table = cursor->table;
    Pager *pager = table->pager;
    uint32_t page = cursor->page_num;
    void *node = get_page(pager, page);
    uint32_t n = leaf_node_num_cells(node), index = cursor->cell_num;
    if (index > n) db_error("Invalid insertion position.");
    if (n < LEAF_NODE_MAX_CELLS) {
        for (uint32_t i = n; i > index; --i)
            memcpy(leaf_cell(node, i), leaf_cell(node, i - 1), LEAF_NODE_CELL_SIZE);
        write_u32(leaf_cell(node, index), key);
        serialize_row(value, leaf_node_value(node, index));
        set_field(node, LEAF_NODE_NUM_CELLS_OFFSET, n + 1);
        mark_dirty(pager, page);
        /* A non-rightmost maximum cannot grow: routing uses child maxima.
         * Only the global rightmost path can grow, and it has no separators. */
        return;
    }
    /* A temporary ordered array prevents overlapping-copy corruption. */
    unsigned char cells[LEAF_NODE_MAX_CELLS + 1u][LEAF_NODE_CELL_SIZE];
    for (uint32_t i = 0; i <= n; ++i) {
        if (i == index) {
            write_u32(cells[i], key);
            serialize_row(value, cells[i] + LEAF_NODE_KEY_SIZE);
        } else {
            memcpy(cells[i], leaf_cell(node, i < index ? i : i - 1), LEAF_NODE_CELL_SIZE);
        }
    }
    uint32_t right_page = allocate_page(pager);
    void *right = get_page(pager, right_page);
    initialize_leaf_node(right, false, node_parent(node));
    set_field(right, LEAF_NODE_NEXT_LEAF_OFFSET, leaf_node_next_leaf(node));
    set_field(node, LEAF_NODE_NEXT_LEAF_OFFSET, right_page);
    for (uint32_t i = 0; i < LEAF_NODE_LEFT_SPLIT_COUNT; ++i)
        memcpy(leaf_cell(node, i), cells[i], LEAF_NODE_CELL_SIZE);
    for (uint32_t i = 0; i < LEAF_NODE_RIGHT_SPLIT_COUNT; ++i)
        memcpy(leaf_cell(right, i), cells[i + LEAF_NODE_LEFT_SPLIT_COUNT], LEAF_NODE_CELL_SIZE);
    memset((unsigned char *)node + LEAF_NODE_HEADER_SIZE + LEAF_NODE_LEFT_SPLIT_COUNT * LEAF_NODE_CELL_SIZE,
           0, PAGE_SIZE - LEAF_NODE_HEADER_SIZE - LEAF_NODE_LEFT_SPLIT_COUNT * LEAF_NODE_CELL_SIZE);
    set_field(node, LEAF_NODE_NUM_CELLS_OFFSET, LEAF_NODE_LEFT_SPLIT_COUNT);
    set_field(right, LEAF_NODE_NUM_CELLS_OFFSET, LEAF_NODE_RIGHT_SPLIT_COUNT);
    mark_dirty(pager, page);
    mark_dirty(pager, right_page);
    insert_split_child(table, page, right_page);
}

/* Deletion uses the same maximum-of-left-child separator convention as insertion. */
#define MIN_INTERNAL_CHILDREN ((INTERNAL_NODE_MAX_CELLS + 2u) / 2u)
static uint32_t child_index(const void *parent, uint32_t page) {
    uint32_t n = internal_node_num_keys(parent);
    for (uint32_t i = 0; i <= n; ++i)
        if (internal_node_child(parent, i) == page) return i;
    db_error("Child absent from parent.");
}
static uint32_t read_children(const void *node, uint32_t *children) {
    uint32_t n = internal_node_num_keys(node) + 1u;
    for (uint32_t i = 0; i < n; ++i) children[i] = internal_node_child(node, i);
    return n;
}
/* When the rightmost child's maximum changes, propagate to the first
 * ancestor that actually stores this subtree's maximum. */
static void refresh_max_impl(Pager *pager, uint32_t page);
static void refresh_max(Pager *pager, uint32_t page) {
    Pager *pin_pager = pager;
    PageScope scope;
    page_scope_begin(pin_pager, &scope);
    refresh_max_impl(pager, page);
    page_scope_end(pin_pager, &scope);
}
static void refresh_max_impl(Pager *pager, uint32_t page) {
    for (uint32_t depth = 0; depth < MAX_TREE_DEPTH; ++depth) {
        void *node = get_page(pager, page);
        if (is_node_root(node)) return;
        uint32_t parent_page = node_parent(node);
        void *parent = get_page(pager, parent_page);
        uint32_t i = child_index(parent, page);
        if (i < internal_node_num_keys(parent)) {
            set_field(parent, internal_offset(i) + 4u, node_max_key(pager, page));
            mark_dirty(pager, parent_page);
            return;
        }
        page = parent_page;
    }
    db_error("Cyclic parent chain.");
}
static void rebalance_internal(Pager *pager, uint32_t page);
static void remove_child_impl(Pager *pager, uint32_t parent_page, uint32_t removed);
static void remove_child(Pager *pager, uint32_t parent_page, uint32_t removed) {
    Pager *pin_pager = pager;
    PageScope scope;
    page_scope_begin(pin_pager, &scope);
    remove_child_impl(pager, parent_page, removed);
    page_scope_end(pin_pager, &scope);
}
static void remove_child_impl(Pager *pager, uint32_t parent_page, uint32_t removed) {
    void *parent = get_page(pager, parent_page);
    uint32_t children[INTERNAL_NODE_MAX_CELLS + 1u];
    uint32_t count = read_children(parent, children), i = child_index(parent, removed);
    memmove(children + i, children + i + 1u, (count - i - 1u) * sizeof *children);
    --count;
    if (is_node_root(parent) && count == 1u) {
        uint32_t child_page = children[0];
        void *child = get_page(pager, child_page);
        memcpy(parent, child, PAGE_SIZE);
        ((unsigned char *)parent)[IS_ROOT_OFFSET] = 1;
        set_field(parent, PARENT_POINTER_OFFSET, INVALID_PAGE_NUM);
        if (get_node_type(parent) == NODE_INTERNAL) {
            uint32_t n = internal_node_num_keys(parent);
            for (uint32_t j = 0; j <= n; ++j) set_parent(pager, internal_node_child(parent, j), parent_page);
        }
        mark_dirty(pager, parent_page);
        release_page(pager, child_page);
        return;
    }
    write_internal(pager, parent_page, is_node_root(parent), node_parent(parent), children, count);
    rebalance_internal(pager, parent_page);
}
static void rebalance_internal_impl(Pager *pager, uint32_t page);
static void rebalance_internal(Pager *pager, uint32_t page) {
    Pager *pin_pager = pager;
    PageScope scope;
    page_scope_begin(pin_pager, &scope);
    rebalance_internal_impl(pager, page);
    page_scope_end(pin_pager, &scope);
}
static void rebalance_internal_impl(Pager *pager, uint32_t page) {
    void *node = get_page(pager, page);
    uint32_t count = internal_node_num_keys(node) + 1u;
    if (is_node_root(node) || count >= MIN_INTERNAL_CHILDREN) { refresh_max(pager, page); return; }
    uint32_t parent_page = node_parent(node);
    void *parent = get_page(pager, parent_page);
    uint32_t i = child_index(parent, page), n = internal_node_num_keys(parent);
    uint32_t left = i ? internal_node_child(parent, i - 1u) : 0;
    uint32_t right = i < n ? internal_node_child(parent, i + 1u) : 0;
    uint32_t a[INTERNAL_NODE_MAX_CELLS + 1u], b[INTERNAL_NODE_MAX_CELLS + 1u];
    read_children(node, a);
    if (left && internal_node_num_keys(get_page(pager, left)) + 1u > MIN_INTERNAL_CHILDREN) {
        uint32_t m = read_children(get_page(pager, left), b);
        memmove(a + 1u, a, count * sizeof *a);
        a[0] = b[m - 1u];
        write_internal(pager, left, false, parent_page, b, m - 1u);
        write_internal(pager, page, false, parent_page, a, count + 1u);
        refresh_max(pager, left); refresh_max(pager, page);
    } else if (right && internal_node_num_keys(get_page(pager, right)) + 1u > MIN_INTERNAL_CHILDREN) {
        uint32_t m = read_children(get_page(pager, right), b);
        a[count] = b[0];
        write_internal(pager, page, false, parent_page, a, count + 1u);
        write_internal(pager, right, false, parent_page, b + 1u, m - 1u);
        refresh_max(pager, page); refresh_max(pager, right);
    } else if (left) {
        uint32_t m = read_children(get_page(pager, left), b);
        if (m + count > INTERNAL_NODE_MAX_CELLS + 1u) db_error("Internal merge overflow.");
        memcpy(b + m, a, count * sizeof *a);
        write_internal(pager, left, false, parent_page, b, m + count);
        remove_child(pager, parent_page, page);
        release_page(pager, page);
    } else if (right) {
        uint32_t m = read_children(get_page(pager, right), b);
        if (m + count > INTERNAL_NODE_MAX_CELLS + 1u) db_error("Internal merge overflow.");
        memcpy(a + count, b, m * sizeof *a);
        write_internal(pager, page, false, parent_page, a, count + m);
        remove_child(pager, parent_page, right);
        release_page(pager, right);
    } else db_error("Missing internal sibling.");
}
static void set_leaf_count_impl(Pager *pager, uint32_t page, uint32_t count);
static void set_leaf_count(Pager *pager, uint32_t page, uint32_t count) {
    Pager *pin_pager = pager;
    PageScope scope;
    page_scope_begin(pin_pager, &scope);
    set_leaf_count_impl(pager, page, count);
    page_scope_end(pin_pager, &scope);
}
static void set_leaf_count_impl(Pager *pager, uint32_t page, uint32_t count) {
    void *node = get_page(pager, page);
    set_field(node, LEAF_NODE_NUM_CELLS_OFFSET, count);
    memset((unsigned char *)node + LEAF_NODE_HEADER_SIZE + count * LEAF_NODE_CELL_SIZE,
           0, PAGE_SIZE - LEAF_NODE_HEADER_SIZE - count * LEAF_NODE_CELL_SIZE);
    mark_dirty(pager, page);
}
static void leaf_node_delete_impl(Cursor *cursor);
void leaf_node_delete(Cursor *cursor) {
    Pager *pin_pager = cursor->table->pager;
    PageScope scope;
    page_scope_begin(pin_pager, &scope);
    leaf_node_delete_impl(cursor);
    page_scope_end(pin_pager, &scope);
}
static void leaf_node_delete_impl(Cursor *cursor) {
    Pager *pager = cursor->table->pager;
    uint32_t page = cursor->page_num, i = cursor->cell_num;
    void *node = get_page(pager, page);
    uint32_t count = leaf_node_num_cells(node);
    if (i >= count) db_error("Invalid deletion position.");
    if (i + 1u < count)
        memmove(leaf_cell(node, i), leaf_cell(node, i + 1u), (count - i - 1u) * LEAF_NODE_CELL_SIZE);
    --count;
    set_leaf_count(pager, page, count);
    if (is_node_root(node)) return;
    if (count >= LEAF_NODE_RIGHT_SPLIT_COUNT) { if (i == count) refresh_max(pager, page); return; }
    uint32_t parent_page = node_parent(node);
    void *parent = get_page(pager, parent_page);
    uint32_t index = child_index(parent, page), n = internal_node_num_keys(parent);
    uint32_t left = index ? internal_node_child(parent, index - 1u) : 0;
    uint32_t right = index < n ? internal_node_child(parent, index + 1u) : 0;
    void *l = left ? get_page(pager, left) : NULL;
    void *r = right ? get_page(pager, right) : NULL;
    if (l && leaf_node_num_cells(l) > LEAF_NODE_RIGHT_SPLIT_COUNT) {
        uint32_t m = leaf_node_num_cells(l);
        memmove(leaf_cell(node, 1), leaf_cell(node, 0), count * LEAF_NODE_CELL_SIZE);
        memcpy(leaf_cell(node, 0), leaf_cell(l, m - 1u), LEAF_NODE_CELL_SIZE);
        set_leaf_count(pager, left, m - 1u);
        set_leaf_count(pager, page, count + 1u);
        refresh_max(pager, left); refresh_max(pager, page);
    } else if (r && leaf_node_num_cells(r) > LEAF_NODE_RIGHT_SPLIT_COUNT) {
        uint32_t m = leaf_node_num_cells(r);
        memcpy(leaf_cell(node, count), leaf_cell(r, 0), LEAF_NODE_CELL_SIZE);
        memmove(leaf_cell(r, 0), leaf_cell(r, 1), (m - 1u) * LEAF_NODE_CELL_SIZE);
        set_leaf_count(pager, page, count + 1u);
        set_leaf_count(pager, right, m - 1u);
        refresh_max(pager, page); refresh_max(pager, right);
    } else if (l) {
        uint32_t m = leaf_node_num_cells(l);
        if (m + count > LEAF_NODE_MAX_CELLS) db_error("Leaf merge overflow.");
        memcpy(leaf_cell(l, m), leaf_cell(node, 0), count * LEAF_NODE_CELL_SIZE);
        set_field(l, LEAF_NODE_NEXT_LEAF_OFFSET, leaf_node_next_leaf(node));
        set_leaf_count(pager, left, m + count);
        remove_child(pager, parent_page, page);
        release_page(pager, page);
    } else if (r) {
        uint32_t m = leaf_node_num_cells(r);
        if (m + count > LEAF_NODE_MAX_CELLS) db_error("Leaf merge overflow.");
        memcpy(leaf_cell(node, count), leaf_cell(r, 0), m * LEAF_NODE_CELL_SIZE);
        set_field(node, LEAF_NODE_NEXT_LEAF_OFFSET, leaf_node_next_leaf(r));
        set_leaf_count(pager, page, count + m);
        remove_child(pager, parent_page, right);
        release_page(pager, right);
    } else db_error("Missing leaf sibling.");
}

static void indent(uint32_t level, FILE *out) { for (uint32_t i = 0; i < level; ++i) fprintf(out, "    "); }
static void print_tree_impl(Pager *pager, uint32_t page, uint32_t level, FILE *out);
void print_tree(Pager *pager, uint32_t page, uint32_t level, FILE *out) {
    Pager *pin_pager = pager;
    PageScope scope;
    page_scope_begin(pin_pager, &scope);
    print_tree_impl(pager, page, level, out);
    page_scope_end(pin_pager, &scope);
}
static void print_tree_impl(Pager *pager, uint32_t page, uint32_t level, FILE *out) {
    if (level >= MAX_TREE_DEPTH) db_error("Cyclic tree reference.");
    void *node = get_page(pager, page);
    indent(level, out);
    if (get_node_type(node) == NODE_LEAF) {
        uint32_t n = leaf_node_num_cells(node);
        fprintf(out, "leaf (size %" PRIu32 ")\n", n);
        for (uint32_t i = 0; i < n; ++i) { indent(level + 1, out); fprintf(out, "-> %" PRIu32 "\n", leaf_node_key(node, i)); }
    } else {
        uint32_t n = internal_node_num_keys(node);
        fprintf(out, "internal (size %" PRIu32 ")\n", n);
        for (uint32_t i = 0; i <= n; ++i) {
            print_tree(pager, internal_node_child(node, i), level + 1, out);
            if (i < n) { indent(level + 1, out); fprintf(out, "-> key %" PRIu32 "\n", internal_node_key(node, i)); }
        }
    }
}
/* Check page reachability, parent links, occupancy, ordering, separators,
 * equal leaf depth, serialized IDs, and the linked list of leaves. */
typedef struct { bool *seen; uint32_t last_leaf; uint32_t leaf_depth; bool have_leaf; } Validation;
typedef struct { uint32_t min, max; } KeyRange;
static KeyRange validate_node_impl(Pager *pager, uint32_t page, uint32_t parent, uint32_t depth, Validation *v);
static KeyRange validate_node(Pager *pager, uint32_t page, uint32_t parent, uint32_t depth, Validation *v) {
    Pager *pin_pager = pager;
    PageScope scope;
    page_scope_begin(pin_pager, &scope);
    KeyRange result = validate_node_impl(pager, page, parent, depth, v);
    page_scope_end(pin_pager, &scope);
    return result;
}
static KeyRange validate_node_impl(Pager *pager, uint32_t page, uint32_t parent, uint32_t depth, Validation *v) {
    if (depth >= MAX_TREE_DEPTH || page >= pager->num_of_pages || v->seen[page]) db_error("Invalid or repeated tree page.");
    v->seen[page] = true;
    void *node = get_page(pager, page);
    NodeType type = get_node_type(node);
    bool root = parent == INVALID_PAGE_NUM;
    if (is_node_root(node) != root || node_parent(node) != parent) db_error("Invalid parent/root metadata.");
    if (type == NODE_LEAF) {
        uint32_t n = leaf_node_num_cells(node);
        if (!root && n < LEAF_NODE_RIGHT_SPLIT_COUNT) db_error("Underfull leaf.");
        if (v->have_leaf) {
            if (depth != v->leaf_depth || leaf_node_next_leaf(get_page(pager, v->last_leaf)) != page)
                db_error("Invalid leaf depth or chain.");
        } else { v->have_leaf = true; v->leaf_depth = depth; }
        v->last_leaf = page;
        for (uint32_t i = 0; i < n; ++i) {
            uint32_t key = leaf_node_key(node, i);
            unsigned char *row = leaf_node_value(node, i);
            if ((i && leaf_node_key(node, i - 1) >= key) || read_u32(row) != key ||
                row[USERNAME_OFFSET + COLUMN_USERNAME_SIZE] != 0 || row[EMAIL_OFFSET + COLUMN_EMAIL_SIZE] != 0)
                db_error("Invalid leaf contents.");
        }
        return (KeyRange){n ? leaf_node_key(node, 0) : 0, n ? leaf_node_key(node, n - 1) : 0};
    }
    uint32_t n = internal_node_num_keys(node);
    if (n == 0 || (!root && n + 1u < (INTERNAL_NODE_MAX_CELLS + 2u) / 2u)) db_error("Underfull internal node.");
    KeyRange range = {0, 0};
    for (uint32_t i = 0; i <= n; ++i) {
        KeyRange child = validate_node(pager, internal_node_child(node, i), page, depth + 1, v);
        if (i == 0) range.min = child.min;
        else if (range.max >= child.min) db_error("Overlapping child key ranges.");
        range.max = child.max;
        if (i < n && internal_node_key(node, i) != child.max) db_error("Invalid separator key.");
    }
    return range;
}
static void validate_tree_impl(Table *table);
void validate_tree(Table *table) {
    Pager *pin_pager = table->pager;
    PageScope scope;
    page_scope_begin(pin_pager, &scope);
    validate_tree_impl(table);
    page_scope_end(pin_pager, &scope);
}
static void validate_tree_impl(Table *table) {
    Pager *pager = table->pager;
    Validation v = {0};
    v.seen = calloc(pager->num_of_pages, sizeof *v.seen);
    if (!v.seen) db_error("Memory allocation failed.");
    (void)validate_node(pager, table->root_page_num, INVALID_PAGE_NUM, 0, &v);
    if (!v.have_leaf || leaf_node_next_leaf(get_page(pager, v.last_leaf)) != 0) db_error("Invalid final leaf.");
    v.seen[META_PAGE] = true;
    uint32_t free_count = 0;
    for (uint32_t page = free_page_head(pager); page; page = free_page_next(pager, page)) {
        if (v.seen[page]) db_error("Free list overlaps tree or contains a cycle.");
        v.seen[page] = true;
        ++free_count;
    }
    if (free_count != free_page_count(pager)) db_error("Free list count mismatch.");
    for (uint32_t i = 0; i < pager->num_of_pages; ++i)
        if (!v.seen[i]) db_error("Unreachable database page.");
    free(v.seen);
}
