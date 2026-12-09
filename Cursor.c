#include "Database.h"
#include <stdlib.h>

static Cursor *leaf_node_find_impl(Table *table, uint32_t page_num, uint32_t key);
Cursor *leaf_node_find(Table *table, uint32_t page_num, uint32_t key) {
    Pager *pin_pager = table->pager;
    PageScope scope;
    page_scope_begin(pin_pager, &scope);
    Cursor * result = leaf_node_find_impl(table, page_num, key);
    page_scope_end(pin_pager, &scope);
    return result;
}
static Cursor *leaf_node_find_impl(Table *table, uint32_t page_num, uint32_t key) {
    void *node = get_page(table->pager, page_num);
    Cursor *cursor = calloc(1, sizeof *cursor);
    if (!cursor) db_error("Memory allocation failed.");
    cursor->table = table;
    cursor->page_num = page_num;
    uint32_t low = 0, high = leaf_node_num_cells(node);
    while (low < high) {
        uint32_t mid = low + (high - low) / 2;
        if (leaf_node_key(node, mid) < key) low = mid + 1;
        else high = mid;
    }
    cursor->cell_num = low;
    cursor->end_of_table = low == leaf_node_num_cells(node) && leaf_node_next_leaf(node) == 0;
    return cursor;
}
uint32_t internal_node_find_child(const void *node, uint32_t key) {
    uint32_t low = 0, high = internal_node_num_keys(node);
    while (low < high) {
        uint32_t mid = low + (high - low) / 2;
        if (internal_node_key(node, mid) < key) low = mid + 1;
        else high = mid;
    }
    return low;
}
static Cursor *table_find_impl(Table *table, uint32_t key);
Cursor *table_find(Table *table, uint32_t key) {
    Pager *pin_pager = table->pager;
    PageScope scope;
    page_scope_begin(pin_pager, &scope);
    Cursor * result = table_find_impl(table, key);
    page_scope_end(pin_pager, &scope);
    return result;
}
static Cursor *table_find_impl(Table *table, uint32_t key) {
    uint32_t page = table->root_page_num;
    for (uint32_t depth = 0; depth < MAX_TREE_DEPTH; ++depth) {
        void *node = get_page(table->pager, page);
        if (get_node_type(node) == NODE_LEAF) return leaf_node_find(table, page, key);
        page = internal_node_child(node, internal_node_find_child(node, key));
    }
    db_error("Cyclic tree reference.");
}
static Cursor *table_start_impl(Table *table);
Cursor *table_start(Table *table) {
    Pager *pin_pager = table->pager;
    PageScope scope;
    page_scope_begin(pin_pager, &scope);
    Cursor * result = table_start_impl(table);
    page_scope_end(pin_pager, &scope);
    return result;
}
static Cursor *table_start_impl(Table *table) {
    Cursor *cursor = table_find(table, 0);
    cursor->end_of_table = leaf_node_num_cells(get_page(table->pager, cursor->page_num)) == 0;
    return cursor;
}
void *cursor_value(Cursor *cursor) {
    if (cursor->end_of_table) db_error("Cursor is past end of table.");
    void *node = get_page(cursor->table->pager, cursor->page_num);
    if (cursor->cell_num >= leaf_node_num_cells(node)) db_error("Invalid cursor position.");
    return leaf_node_value(node, cursor->cell_num);
}
static void cursor_advance_impl(Cursor *cursor);
void cursor_advance(Cursor *cursor) {
    Pager *pin_pager = cursor->table->pager;
    PageScope scope;
    page_scope_begin(pin_pager, &scope);
    cursor_advance_impl(cursor);
    page_scope_end(pin_pager, &scope);
}
static void cursor_advance_impl(Cursor *cursor) {
    if (cursor->end_of_table) return;
    void *node = get_page(cursor->table->pager, cursor->page_num);
    if (++cursor->cell_num < leaf_node_num_cells(node)) return;
    uint32_t next = leaf_node_next_leaf(node);
    if (next == 0) { cursor->end_of_table = true; return; }
    void *next_node = get_page(cursor->table->pager, next);
    if (get_node_type(next_node) != NODE_LEAF || leaf_node_num_cells(next_node) == 0 ||
        leaf_node_key(next_node, 0) <= leaf_node_key(node, leaf_node_num_cells(node) - 1u))
        db_error("Invalid next leaf.");
    cursor->page_num = next;
    cursor->cell_num = 0;
}
