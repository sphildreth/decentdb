/*
 * Optional native columnar fetch and Arrow C data interface helpers for the
 * DecentDB Python driver.
 *
 * This file is included by _fastdecode.c. It deliberately depends only on the
 * CPython C API, the C standard library, and the stable DecentDB C ABI. NumPy
 * and pyarrow are never required to build or use these paths.
 */

#ifndef DECENTDB_COLUMNAR_IMPL_H
#define DECENTDB_COLUMNAR_IMPL_H

#include <errno.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

enum {
    DDB_COLUMN_KIND_NULL = 0,
    DDB_COLUMN_KIND_INT64 = 1,
    DDB_COLUMN_KIND_FLOAT64 = 2,
    DDB_COLUMN_KIND_BOOL = 3,
    DDB_COLUMN_KIND_UTF8 = 4,
    DDB_COLUMN_KIND_BINARY = 5,
    DDB_COLUMN_KIND_OBJECT = 6
};

typedef struct {
    int kind;
    Py_ssize_t length;
    int has_nulls;
    void *values;      /* int64_t[] / double[] / uint8_t[] */
    uint8_t *validity; /* length bytes, 1 = valid; NULL when no NULLs */
    int64_t *offsets;  /* length + 1 entries for UTF8/BINARY */
    uint8_t *data;
    size_t data_len;
    PyObject *objects; /* list for OBJECT kind, otherwise NULL */
} DdbColumn;

typedef struct {
    int refcount;
    Py_ssize_t ncols;
    Py_ssize_t nrows;
    DdbColumn *cols;
    char **names;
} DdbBatchData;

typedef struct {
    PyObject_HEAD
    DdbBatchData *data;
} DdbColumnBatch;

typedef struct {
    PyObject_HEAD
    PyObject *batch;
    Py_ssize_t index;
    Py_ssize_t shape[2];
    Py_ssize_t strides[2];
} DdbColumnBuffer;

static char *ddb_columnar_strdup(const char *value) {
    size_t length;
    char *copy;
    if (value == NULL) {
        return NULL;
    }
    length = strlen(value);
    copy = (char *)malloc(length + 1u);
    if (copy == NULL) {
        return NULL;
    }
    memcpy(copy, value, length + 1u);
    return copy;
}

static void ddb_batch_data_free(DdbBatchData *data) {
    Py_ssize_t index;
    if (data == NULL) {
        return;
    }
    if (data->cols != NULL) {
        for (index = 0; index < data->ncols; index++) {
            DdbColumn *column = &data->cols[index];
            free(column->values);
            free(column->validity);
            free(column->offsets);
            free(column->data);
            /* Arrow streams never own Python objects; the Python wrapper
             * decrefs them before dropping its reference. */
            column->objects = NULL;
        }
        free(data->cols);
    }
    if (data->names != NULL) {
        for (index = 0; index < data->ncols; index++) {
            free(data->names[index]);
        }
        free(data->names);
    }
    free(data);
}

static void ddb_batch_data_unref(DdbBatchData *data) {
    if (data == NULL) {
        return;
    }
    if (--data->refcount <= 0) {
        ddb_batch_data_free(data);
    }
}

/* ------------------------------------------------------------------ */
/* Raw row arena                                                       */
/* ------------------------------------------------------------------ */

typedef struct {
    ddb_value_view_t *cells;
    size_t *data_offsets; /* SIZE_MAX when the cell carries no payload */
    size_t nrows;
    size_t ncols;
    size_t cap_rows;
    uint8_t *arena;
    size_t arena_len;
    size_t arena_cap;
} DdbRawRowSet;

static void ddb_raw_rowset_clear(DdbRawRowSet *rows) {
    free(rows->cells);
    free(rows->data_offsets);
    free(rows->arena);
    memset(rows, 0, sizeof(*rows));
}

static int ddb_raw_rowset_reserve(DdbRawRowSet *rows, size_t extra_rows) {
    size_t needed_rows = rows->nrows + extra_rows;
    size_t needed_cells;
    if (extra_rows == 0) {
        return 0;
    }
    if (needed_rows <= rows->cap_rows) {
        return 0;
    }
    {
        size_t cap = rows->cap_rows == 0 ? 4096u : rows->cap_rows;
        while (cap < needed_rows) {
            if (cap > (SIZE_MAX / 2u)) {
                cap = needed_rows;
                break;
            }
            cap *= 2u;
        }
        needed_cells = cap * rows->ncols;
        if (rows->ncols != 0 && needed_cells / rows->ncols != cap) {
            PyErr_NoMemory();
            return -1;
        }
        {
            ddb_value_view_t *cells = (ddb_value_view_t *)realloc(
                rows->cells, needed_cells * sizeof(ddb_value_view_t));
            size_t *offsets;
            if (cells == NULL) {
                PyErr_NoMemory();
                return -1;
            }
            rows->cells = cells;
            offsets = (size_t *)realloc(rows->data_offsets, needed_cells * sizeof(size_t));
            if (offsets == NULL) {
                PyErr_NoMemory();
                return -1;
            }
            rows->data_offsets = offsets;
        }
        rows->cap_rows = cap;
    }
    return 0;
}

static int ddb_raw_arena_append(
    DdbRawRowSet *rows,
    const uint8_t *data,
    size_t length,
    size_t *out_offset) {
    if (length == 0) {
        *out_offset = SIZE_MAX;
        return 0;
    }
    if (rows->arena_len + length > rows->arena_cap) {
        size_t cap = rows->arena_cap == 0 ? 65536u : rows->arena_cap;
        while (cap < rows->arena_len + length) {
            if (cap > (SIZE_MAX / 2u)) {
                cap = rows->arena_len + length;
                break;
            }
            cap *= 2u;
        }
        {
            uint8_t *arena = (uint8_t *)realloc(rows->arena, cap);
            if (arena == NULL) {
                PyErr_NoMemory();
                return -1;
            }
            rows->arena = arena;
            rows->arena_cap = cap;
        }
    }
    memcpy(rows->arena + rows->arena_len, data, length);
    *out_offset = rows->arena_len;
    rows->arena_len += length;
    return 0;
}

static int ddb_raw_rowset_append(
    DdbRawRowSet *rows,
    const ddb_value_view_t *views,
    size_t row_count,
    size_t column_count) {
    size_t row_index;
    if (row_count == 0) {
        return 0;
    }
    if (rows->ncols == 0) {
        rows->ncols = column_count;
    } else if (rows->ncols != column_count) {
        PyErr_SetString(PyExc_RuntimeError, "result column count changed while fetching");
        return -1;
    }
    if (ddb_raw_rowset_reserve(rows, row_count) < 0) {
        return -1;
    }
    for (row_index = 0; row_index < row_count; row_index++) {
        size_t column_index;
        size_t base = (rows->nrows + row_index) * column_count;
        for (column_index = 0; column_index < column_count; column_index++) {
            const ddb_value_view_t *source = &views[row_index * column_count + column_index];
            ddb_value_view_t target = *source;
            size_t offset = SIZE_MAX;
            if (source->data != NULL && source->len > 0) {
                if (ddb_raw_arena_append(rows, source->data, source->len, &offset) < 0) {
                    return -1;
                }
            }
            target.data = NULL;
            rows->cells[base + column_index] = target;
            rows->data_offsets[base + column_index] = offset;
        }
    }
    rows->nrows += row_count;
    return 0;
}

static void ddb_raw_rowset_resolve(DdbRawRowSet *rows) {
    size_t index;
    size_t total = rows->nrows * rows->ncols;
    for (index = 0; index < total; index++) {
        size_t offset = rows->data_offsets[index];
        rows->cells[index].data = offset == SIZE_MAX ? NULL : rows->arena + offset;
    }
}

/* ------------------------------------------------------------------ */
/* Column inference and construction                                   */
/* ------------------------------------------------------------------ */

static int ddb_kind_for_tag(uint32_t tag) {
    switch (tag) {
        case DDB_VALUE_NULL:
            return DDB_COLUMN_KIND_NULL;
        case DDB_VALUE_INT64:
            return DDB_COLUMN_KIND_INT64;
        case DDB_VALUE_FLOAT64:
            return DDB_COLUMN_KIND_FLOAT64;
        case DDB_VALUE_BOOL:
            return DDB_COLUMN_KIND_BOOL;
        case DDB_VALUE_TEXT:
            return DDB_COLUMN_KIND_UTF8;
        case DDB_VALUE_BLOB:
        case DDB_VALUE_GEOMETRY:
        case DDB_VALUE_GEOGRAPHY:
            return DDB_COLUMN_KIND_BINARY;
        default:
            return DDB_COLUMN_KIND_OBJECT;
    }
}

static int ddb_merge_kind(int current, int next) {
    if (next == DDB_COLUMN_KIND_NULL) {
        return current;
    }
    if (current == DDB_COLUMN_KIND_NULL) {
        return next;
    }
    if (current == next) {
        return current;
    }
    if ((current == DDB_COLUMN_KIND_INT64 && next == DDB_COLUMN_KIND_FLOAT64) ||
        (current == DDB_COLUMN_KIND_FLOAT64 && next == DDB_COLUMN_KIND_INT64)) {
        return DDB_COLUMN_KIND_FLOAT64;
    }
    return DDB_COLUMN_KIND_OBJECT;
}

static int ddb_column_has_nulls(
    const ddb_value_view_t *cells, size_t nrows, size_t ncols, size_t column_index) {
    size_t row_index;
    for (row_index = 0; row_index < nrows; row_index++) {
        if (cells[row_index * ncols + column_index].tag == DDB_VALUE_NULL) {
            return 1;
        }
    }
    return 0;
}

static int ddb_column_infer_kind(
    const ddb_value_view_t *cells, size_t nrows, size_t ncols, size_t column_index) {
    size_t row_index;
    int kind = DDB_COLUMN_KIND_NULL;
    for (row_index = 0; row_index < nrows; row_index++) {
        const ddb_value_view_t *cell =
            &cells[row_index * ncols + column_index];
        kind = ddb_merge_kind(kind, ddb_kind_for_tag(cell->tag));
        if (kind == DDB_COLUMN_KIND_OBJECT) {
            return kind;
        }
    }
    return kind;
}

static int ddb_build_column(
    DdbColumn *column,
    const ddb_value_view_t *cells,
    size_t nrows,
    size_t ncols,
    size_t column_index) {
    size_t row_index;
    int kind = ddb_column_infer_kind(cells, nrows, ncols, column_index);
    column->kind = kind;
    column->length = (Py_ssize_t)nrows;
    column->has_nulls = ddb_column_has_nulls(cells, nrows, ncols, column_index);
    column->objects = NULL;
    if (kind == DDB_COLUMN_KIND_NULL) {
        return 0;
    }
    if (kind == DDB_COLUMN_KIND_OBJECT) {
        column->objects = PyList_New((Py_ssize_t)nrows);
        if (column->objects == NULL) {
            return -1;
        }
        for (row_index = 0; row_index < nrows; row_index++) {
            const ddb_value_view_t *cell =
                &cells[row_index * ncols + column_index];
            PyObject *item = decode_value_generic(cell);
            if (item == NULL) {
                return -1;
            }
            PyList_SET_ITEM(column->objects, (Py_ssize_t)row_index, item);
        }
        return 0;
    }
    if (column->has_nulls) {
        column->validity = (uint8_t *)calloc(nrows == 0 ? 1 : nrows, 1);
        if (column->validity == NULL) {
            PyErr_NoMemory();
            return -1;
        }
    }
    switch (kind) {
        case DDB_COLUMN_KIND_INT64: {
            int64_t *values =
                (int64_t *)malloc((nrows == 0 ? 1 : nrows) * sizeof(int64_t));
            if (values == NULL) {
                PyErr_NoMemory();
                return -1;
            }
            column->values = values;
            for (row_index = 0; row_index < nrows; row_index++) {
                const ddb_value_view_t *cell =
                    &cells[row_index * ncols + column_index];
                if (cell->tag == DDB_VALUE_INT64) {
                    values[row_index] = cell->int64_value;
                } else {
                    values[row_index] = 0;
                }
                if (cell->tag == DDB_VALUE_NULL) {
                    column->validity[row_index] = 0;
                } else if (column->validity != NULL) {
                    column->validity[row_index] = 1;
                }
            }
            return 0;
        }
        case DDB_COLUMN_KIND_FLOAT64: {
            double *values =
                (double *)malloc((nrows == 0 ? 1 : nrows) * sizeof(double));
            if (values == NULL) {
                PyErr_NoMemory();
                return -1;
            }
            column->values = values;
            for (row_index = 0; row_index < nrows; row_index++) {
                const ddb_value_view_t *cell =
                    &cells[row_index * ncols + column_index];
                if (cell->tag == DDB_VALUE_FLOAT64) {
                    values[row_index] = cell->float64_value;
                } else if (cell->tag == DDB_VALUE_INT64) {
                    values[row_index] = (double)cell->int64_value;
                } else {
                    values[row_index] = 0.0;
                }
                if (cell->tag == DDB_VALUE_NULL) {
                    column->validity[row_index] = 0;
                } else if (column->validity != NULL) {
                    column->validity[row_index] = 1;
                }
            }
            return 0;
        }
        case DDB_COLUMN_KIND_BOOL: {
            uint8_t *values =
                (uint8_t *)malloc(nrows == 0 ? 1 : nrows);
            if (values == NULL) {
                PyErr_NoMemory();
                return -1;
            }
            column->values = values;
            for (row_index = 0; row_index < nrows; row_index++) {
                const ddb_value_view_t *cell =
                    &cells[row_index * ncols + column_index];
                values[row_index] = cell->tag == DDB_VALUE_BOOL && cell->bool_value != 0;
                if (cell->tag == DDB_VALUE_NULL) {
                    column->validity[row_index] = 0;
                } else if (column->validity != NULL) {
                    column->validity[row_index] = 1;
                }
            }
            return 0;
        }
        default: {
            size_t data_len = 0;
            int64_t *offsets;
            uint8_t *data;
            for (row_index = 0; row_index < nrows; row_index++) {
                const ddb_value_view_t *cell =
                    &cells[row_index * ncols + column_index];
                if (cell->tag != DDB_VALUE_NULL) {
                    data_len += cell->len;
                }
            }
            offsets = (int64_t *)malloc(
                (nrows + 1) * sizeof(int64_t));
            data = (uint8_t *)malloc(data_len == 0 ? 1 : data_len);
            if (offsets == NULL || data == NULL) {
                free(offsets);
                free(data);
                PyErr_NoMemory();
                return -1;
            }
            column->offsets = offsets;
            column->data = data;
            column->data_len = data_len;
            {
                size_t position = 0;
                for (row_index = 0; row_index < nrows; row_index++) {
                    const ddb_value_view_t *cell =
                        &cells[row_index * ncols + column_index];
                    offsets[row_index] = (int64_t)position;
                    if (cell->tag == DDB_VALUE_NULL) {
                        column->validity[row_index] = 0;
                    } else {
                        if (column->validity != NULL) {
                            column->validity[row_index] = 1;
                        }
                        if (cell->len > 0) {
                            memcpy(data + position, cell->data, cell->len);
                            position += cell->len;
                        }
                    }
                }
                offsets[nrows] = (int64_t)position;
            }
            return 0;
        }
    }
}

static DdbBatchData *ddb_batch_data_from_rows(
    const ddb_value_view_t *cells,
    size_t row_count,
    size_t column_count,
    PyObject *names,
    Py_ssize_t expected_columns) {
    DdbBatchData *data;
    Py_ssize_t column_index;
    if (column_count != 0 && (Py_ssize_t)column_count != expected_columns) {
        PyErr_Format(
            PyExc_RuntimeError,
            "expected %zd result columns but the statement returned %zu",
            expected_columns,
            column_count);
        return NULL;
    }
    data = (DdbBatchData *)calloc(1, sizeof(DdbBatchData));
    if (data == NULL) {
        PyErr_NoMemory();
        return NULL;
    }
    data->refcount = 1;
    data->ncols = expected_columns;
    data->nrows = (Py_ssize_t)row_count;
    data->cols = (DdbColumn *)calloc(
        expected_columns == 0 ? 1 : (size_t)expected_columns, sizeof(DdbColumn));
    data->names = (char **)calloc(
        expected_columns == 0 ? 1 : (size_t)expected_columns, sizeof(char *));
    if (data->cols == NULL || data->names == NULL) {
        ddb_batch_data_free(data);
        PyErr_NoMemory();
        return NULL;
    }
    if (names != NULL && names != Py_None) {
        PyObject *sequence = PySequence_Fast(names, "column names must be a sequence");
        if (sequence == NULL) {
            ddb_batch_data_free(data);
            return NULL;
        }
        if (PySequence_Fast_GET_SIZE(sequence) != expected_columns) {
            Py_DECREF(sequence);
            ddb_batch_data_free(data);
            PyErr_SetString(PyExc_ValueError, "column names do not match the result width");
            return NULL;
        }
        for (column_index = 0; column_index < expected_columns; column_index++) {
            PyObject *name = PySequence_Fast_GET_ITEM(sequence, column_index);
            PyObject *text = PyObject_Str(name);
            const char *utf8;
            if (text == NULL) {
                Py_DECREF(sequence);
                ddb_batch_data_free(data);
                return NULL;
            }
            utf8 = PyUnicode_AsUTF8(text);
            if (utf8 == NULL) {
                Py_DECREF(text);
                Py_DECREF(sequence);
                ddb_batch_data_free(data);
                return NULL;
            }
            data->names[column_index] = ddb_columnar_strdup(utf8);
            Py_DECREF(text);
            if (data->names[column_index] == NULL) {
                Py_DECREF(sequence);
                ddb_batch_data_free(data);
                PyErr_NoMemory();
                return NULL;
            }
        }
        Py_DECREF(sequence);
    }
    for (column_index = 0; column_index < expected_columns; column_index++) {
        if (column_count == 0) {
            data->cols[column_index].kind = DDB_COLUMN_KIND_NULL;
            data->cols[column_index].length = 0;
        } else if (ddb_build_column(
                       &data->cols[column_index],
                       cells,
                       row_count,
                       column_count,
                       (size_t)column_index) < 0) {
            ddb_batch_data_free(data);
            return NULL;
        }
    }
    return data;
}

/* ------------------------------------------------------------------ */
/* Python objects                                                      */
/* ------------------------------------------------------------------ */

static int ddb_column_buffer_getbuffer(PyObject *exporter, Py_buffer *view, int flags) {
    DdbColumnBuffer *buffer = (DdbColumnBuffer *)exporter;
    DdbBatchData *data;
    DdbColumn *column;
    const char *format;
    Py_ssize_t itemsize;
    void *pointer;
    Py_ssize_t length;
    if (buffer->batch == NULL) {
        PyErr_SetString(PyExc_RuntimeError, "column buffer has no backing batch");
        return -1;
    }
    data = ((DdbColumnBatch *)buffer->batch)->data;
    if (buffer->index < 0 || buffer->index >= data->ncols) {
        PyErr_SetString(PyExc_IndexError, "column index out of range");
        return -1;
    }
    column = &data->cols[buffer->index];
    switch (column->kind) {
        case DDB_COLUMN_KIND_INT64:
            pointer = column->values;
            itemsize = (Py_ssize_t)sizeof(int64_t);
            format = "q";
            length = column->length;
            break;
        case DDB_COLUMN_KIND_FLOAT64:
            pointer = column->values;
            itemsize = (Py_ssize_t)sizeof(double);
            format = "d";
            length = column->length;
            break;
        case DDB_COLUMN_KIND_BOOL:
            pointer = column->values;
            itemsize = 1;
            format = "?";
            length = column->length;
            break;
        case DDB_COLUMN_KIND_UTF8:
        case DDB_COLUMN_KIND_BINARY:
            pointer = column->data;
            itemsize = 1;
            format = "B";
            length = (Py_ssize_t)column->data_len;
            break;
        default:
            PyErr_SetString(
                PyExc_TypeError,
                "this column type does not expose a PEP 3118 buffer");
            return -1;
    }
    if ((flags & PyBUF_WRITABLE) == PyBUF_WRITABLE) {
        PyErr_SetString(PyExc_BufferError, "column buffers are read-only");
        return -1;
    }
    if ((flags & PyBUF_FORMAT) == 0) {
        format = NULL;
    }
    if ((flags & PyBUF_ND) == 0) {
        buffer->shape[0] = 0;
        buffer->strides[0] = 0;
    } else {
        buffer->shape[0] = length;
        buffer->strides[0] = (Py_ssize_t)(itemsize * (length != 0));
    }
    view->buf = pointer;
    view->obj = exporter;
    Py_INCREF(exporter);
    view->len = length * itemsize;
    view->readonly = 1;
    view->itemsize = itemsize;
    view->format = (char *)format;
    view->ndim = (flags & PyBUF_ND) == 0 ? 0 : 1;
    view->shape = (flags & PyBUF_ND) == 0 ? NULL : buffer->shape;
    view->strides = (flags & PyBUF_STRIDES) == 0 ? NULL : buffer->strides;
    view->suboffsets = NULL;
    view->internal = NULL;
    return 0;
}

static void ddb_column_buffer_dealloc(DdbColumnBuffer *self) {
    Py_XDECREF(self->batch);
    Py_TYPE(self)->tp_free((PyObject *)self);
}

static PyObject *ddb_column_buffer_get_length(PyObject *self, void *closure) {
    DdbColumnBuffer *buffer = (DdbColumnBuffer *)self;
    DdbColumn *column;
    (void)closure;
    if (buffer->batch == NULL) {
        return PyLong_FromLong(0);
    }
    column = &((DdbColumnBatch *)buffer->batch)->data->cols[buffer->index];
    return PyLong_FromSsize_t(column->length);
}

static const char *ddb_column_kind_name(int kind) {
    switch (kind) {
        case DDB_COLUMN_KIND_INT64:
            return "int64";
        case DDB_COLUMN_KIND_FLOAT64:
            return "float64";
        case DDB_COLUMN_KIND_BOOL:
            return "bool";
        case DDB_COLUMN_KIND_UTF8:
            return "utf8";
        case DDB_COLUMN_KIND_BINARY:
            return "binary";
        case DDB_COLUMN_KIND_OBJECT:
            return "object";
        default:
            return "null";
    }
}

static PyObject *ddb_column_buffer_get_dtype(PyObject *self, void *closure) {
    DdbColumnBuffer *buffer = (DdbColumnBuffer *)self;
    DdbColumn *column;
    (void)closure;
    if (buffer->batch == NULL) {
        return PyUnicode_FromString("null");
    }
    column = &((DdbColumnBatch *)buffer->batch)->data->cols[buffer->index];
    return PyUnicode_FromString(ddb_column_kind_name(column->kind));
}

static PyObject *ddb_column_buffer_get_has_nulls(PyObject *self, void *closure) {
    DdbColumnBuffer *buffer = (DdbColumnBuffer *)self;
    DdbColumn *column;
    (void)closure;
    if (buffer->batch == NULL) {
        Py_RETURN_FALSE;
    }
    column = &((DdbColumnBatch *)buffer->batch)->data->cols[buffer->index];
    if (column->has_nulls) {
        Py_RETURN_TRUE;
    }
    Py_RETURN_FALSE;
}

static PyObject *ddb_column_buffer_get_null_mask(PyObject *self, void *closure) {
    DdbColumnBuffer *buffer = (DdbColumnBuffer *)self;
    DdbColumn *column;
    (void)closure;
    if (buffer->batch == NULL) {
        Py_RETURN_NONE;
    }
    column = &((DdbColumnBatch *)buffer->batch)->data->cols[buffer->index];
    if (column->validity == NULL || !column->has_nulls) {
        Py_RETURN_NONE;
    }
    return PyMemoryView_FromMemory(
        (char *)column->validity, column->length, PyBUF_READ);
}

static PyObject *ddb_column_buffer_get_offsets(PyObject *self, void *closure) {
    DdbColumnBuffer *buffer = (DdbColumnBuffer *)self;
    DdbColumn *column;
    (void)closure;
    if (buffer->batch == NULL) {
        Py_RETURN_NONE;
    }
    column = &((DdbColumnBatch *)buffer->batch)->data->cols[buffer->index];
    if (column->offsets == NULL) {
        Py_RETURN_NONE;
    }
    return PyMemoryView_FromMemory(
        (char *)column->offsets,
        (column->length + 1) * (Py_ssize_t)sizeof(int64_t),
        PyBUF_READ);
}

static PyObject *ddb_column_buffer_get_data(PyObject *self, void *closure) {
    DdbColumnBuffer *buffer = (DdbColumnBuffer *)self;
    DdbColumn *column;
    Py_ssize_t byte_length = 0;
    (void)closure;
    if (buffer->batch == NULL) {
        Py_RETURN_NONE;
    }
    column = &((DdbColumnBatch *)buffer->batch)->data->cols[buffer->index];
    if (column->kind == DDB_COLUMN_KIND_UTF8 || column->kind == DDB_COLUMN_KIND_BINARY) {
        return PyMemoryView_FromMemory(
            (char *)column->data, (Py_ssize_t)column->data_len, PyBUF_READ);
    }
    if (column->kind == DDB_COLUMN_KIND_NULL || column->values == NULL) {
        Py_RETURN_NONE;
    }
    switch (column->kind) {
        case DDB_COLUMN_KIND_INT64:
            byte_length = column->length * (Py_ssize_t)sizeof(int64_t);
            break;
        case DDB_COLUMN_KIND_FLOAT64:
            byte_length = column->length * (Py_ssize_t)sizeof(double);
            break;
        default:
            byte_length = column->length;
            break;
    }
    return PyMemoryView_FromMemory((char *)column->values, byte_length, PyBUF_READ);
}

static PyObject *ddb_column_buffer_get_objects(PyObject *self, void *closure) {
    DdbColumnBuffer *buffer = (DdbColumnBuffer *)self;
    DdbColumn *column;
    (void)closure;
    if (buffer->batch == NULL) {
        Py_RETURN_NONE;
    }
    column = &((DdbColumnBatch *)buffer->batch)->data->cols[buffer->index];
    if (column->objects != NULL) {
        Py_INCREF(column->objects);
        return column->objects;
    }
    if (column->kind == DDB_COLUMN_KIND_NULL) {
        PyObject *list = PyList_New(column->length);
        Py_ssize_t index;
        if (list == NULL) {
            return NULL;
        }
        for (index = 0; index < column->length; index++) {
            Py_INCREF(Py_None);
            PyList_SET_ITEM(list, index, Py_None);
        }
        return list;
    }
    Py_RETURN_NONE;
}

static PyGetSetDef ddb_column_buffer_getset[] = {
    {"length", ddb_column_buffer_get_length, NULL, "Number of rows.", NULL},
    {"dtype", ddb_column_buffer_get_dtype, NULL, "Column dtype name.", NULL},
    {"has_nulls", ddb_column_buffer_get_has_nulls, NULL, "Whether NULLs are present.", NULL},
    {"null_mask", ddb_column_buffer_get_null_mask, NULL, "Validity bytemask (1 = valid).", NULL},
    {"offsets", ddb_column_buffer_get_offsets, NULL, "UTF-8/binary offsets.", NULL},
    {"data", ddb_column_buffer_get_data, NULL, "Raw data buffer.", NULL},
    {"objects", ddb_column_buffer_get_objects, NULL, "Python object fallback list.", NULL},
    {NULL, NULL, NULL, NULL, NULL},
};

static PyTypeObject DdbColumnBufferType = {
    PyVarObject_HEAD_INIT(NULL, 0)
    .tp_name = "_fastdecode.ColumnBuffer",
    .tp_basicsize = sizeof(DdbColumnBuffer),
    .tp_dealloc = (destructor)ddb_column_buffer_dealloc,
    .tp_flags = Py_TPFLAGS_DEFAULT,
    .tp_doc = "Columnar buffer returned by Cursor.fetch_columns().",
    .tp_getset = ddb_column_buffer_getset,
    .tp_as_buffer = &(PyBufferProcs){
        .bf_getbuffer = ddb_column_buffer_getbuffer,
    },
};

static PyObject *ddb_column_buffer_new(DdbColumnBatch *batch, Py_ssize_t index) {
    DdbColumnBuffer *buffer = PyObject_New(DdbColumnBuffer, &DdbColumnBufferType);
    if (buffer == NULL) {
        return NULL;
    }
    Py_INCREF(batch);
    buffer->batch = (PyObject *)batch;
    buffer->index = index;
    buffer->shape[0] = 0;
    buffer->shape[1] = 0;
    buffer->strides[0] = 0;
    buffer->strides[1] = 0;
    return (PyObject *)buffer;
}

static void ddb_column_batch_dealloc(DdbColumnBatch *self) {
    if (self->data != NULL) {
        Py_ssize_t index;
        for (index = 0; index < self->data->ncols; index++) {
            Py_CLEAR(self->data->cols[index].objects);
        }
        ddb_batch_data_unref(self->data);
        self->data = NULL;
    }
    Py_TYPE(self)->tp_free((PyObject *)self);
}

static PyObject *ddb_column_batch_column(PyObject *self, PyObject *args) {
    DdbColumnBatch *batch = (DdbColumnBatch *)self;
    Py_ssize_t index;
    if (!PyArg_ParseTuple(args, "n", &index)) {
        return NULL;
    }
    if (batch->data == NULL || index < 0 || index >= batch->data->ncols) {
        PyErr_SetString(PyExc_IndexError, "column index out of range");
        return NULL;
    }
    return ddb_column_buffer_new(batch, index);
}

static PyObject *ddb_column_batch_get_column_count(PyObject *self, void *closure) {
    DdbColumnBatch *batch = (DdbColumnBatch *)self;
    (void)closure;
    return PyLong_FromSsize_t(batch->data == NULL ? 0 : batch->data->ncols);
}

static PyObject *ddb_column_batch_get_row_count(PyObject *self, void *closure) {
    DdbColumnBatch *batch = (DdbColumnBatch *)self;
    (void)closure;
    return PyLong_FromSsize_t(batch->data == NULL ? 0 : batch->data->nrows);
}

static PyObject *ddb_column_batch_get_names(PyObject *self, void *closure) {
    DdbColumnBatch *batch = (DdbColumnBatch *)self;
    PyObject *names;
    Py_ssize_t index;
    (void)closure;
    if (batch->data == NULL || batch->data->names == NULL) {
        return PyTuple_New(0);
    }
    names = PyTuple_New(batch->data->ncols);
    if (names == NULL) {
        return NULL;
    }
    for (index = 0; index < batch->data->ncols; index++) {
        const char *name = batch->data->names[index];
        PyObject *item = PyUnicode_FromString(name == NULL ? "" : name);
        if (item == NULL) {
            Py_DECREF(names);
            return NULL;
        }
        PyTuple_SET_ITEM(names, index, item);
    }
    return names;
}

static Py_ssize_t ddb_column_batch_length(PyObject *self) {
    DdbColumnBatch *batch = (DdbColumnBatch *)self;
    return batch->data == NULL ? 0 : batch->data->ncols;
}

static PyGetSetDef ddb_column_batch_getset[] = {
    {"column_count", ddb_column_batch_get_column_count, NULL, "Number of columns.", NULL},
    {"row_count", ddb_column_batch_get_row_count, NULL, "Number of rows.", NULL},
    {"names", ddb_column_batch_get_names, NULL, "Column names.", NULL},
    {NULL, NULL, NULL, NULL, NULL},
};

static PyMethodDef ddb_column_batch_methods[] = {
    {"column", ddb_column_batch_column, METH_VARARGS, "Return one column buffer by index."},
    {NULL, NULL, 0, NULL},
};

static PySequenceMethods ddb_column_batch_sequence = {
    .sq_length = ddb_column_batch_length,
};

static PyTypeObject DdbColumnBatchType = {
    PyVarObject_HEAD_INIT(NULL, 0)
    .tp_name = "_fastdecode.ColumnBatch",
    .tp_basicsize = sizeof(DdbColumnBatch),
    .tp_dealloc = (destructor)ddb_column_batch_dealloc,
    .tp_flags = Py_TPFLAGS_DEFAULT,
    .tp_doc = "Native columnar batch returned by fetch_columns().",
    .tp_methods = ddb_column_batch_methods,
    .tp_getset = ddb_column_batch_getset,
    .tp_as_sequence = &ddb_column_batch_sequence,
};

/* ------------------------------------------------------------------ */
/* Arrow C data interface                                              */
/* ------------------------------------------------------------------ */

typedef struct ArrowSchema {
    const char *format;
    const char *name;
    const char *metadata;
    int64_t flags;
    int64_t n_children;
    struct ArrowSchema **children;
    struct ArrowSchema *dictionary;
    void (*release)(struct ArrowSchema *);
    void *private_data;
} ArrowSchema;

typedef struct ArrowArray {
    int64_t length;
    int64_t null_count;
    int64_t offset;
    int64_t n_buffers;
    int64_t n_children;
    const void **buffers;
    struct ArrowArray **children;
    struct ArrowArray *dictionary;
    void (*release)(struct ArrowArray *);
    void *private_data;
} ArrowArray;

typedef struct ArrowArrayStream {
    int (*get_schema)(struct ArrowArrayStream *, struct ArrowSchema *);
    int (*get_next)(struct ArrowArrayStream *, struct ArrowArray *);
    const char *(*get_last_error)(struct ArrowArrayStream *);
    void (*release)(struct ArrowArrayStream *);
    void *private_data;
} ArrowArrayStream;

typedef struct {
    void **items;
    size_t count;
    size_t capacity;
} DdbArrowAllocList;

static int ddb_arrow_alloc_track(DdbArrowAllocList *list, void *pointer) {
    if (pointer == NULL) {
        return -1;
    }
    if (list->count == list->capacity) {
        size_t capacity = list->capacity == 0 ? 8u : list->capacity * 2u;
        void **items = (void **)realloc(list->items, capacity * sizeof(void *));
        if (items == NULL) {
            return -1;
        }
        list->items = items;
        list->capacity = capacity;
    }
    list->items[list->count++] = pointer;
    return 0;
}

static void ddb_arrow_alloc_list_free(DdbArrowAllocList *list) {
    size_t index;
    if (list == NULL) {
        return;
    }
    for (index = 0; index < list->count; index++) {
        free(list->items[index]);
    }
    free(list->items);
    free(list);
}

static void ddb_arrow_schema_release(ArrowSchema *schema) {
    int64_t index;
    if (schema == NULL || schema->release == NULL) {
        return;
    }
    free((void *)schema->format);
    free((void *)schema->name);
    free((void *)schema->metadata);
    if (schema->children != NULL) {
        for (index = 0; index < schema->n_children; index++) {
            ArrowSchema *child = schema->children[index];
            if (child != NULL) {
                if (child->release != NULL) {
                    child->release(child);
                }
                free(child);
            }
        }
        free(schema->children);
    }
    if (schema->dictionary != NULL) {
        if (schema->dictionary->release != NULL) {
            schema->dictionary->release(schema->dictionary);
        }
        free(schema->dictionary);
    }
    schema->format = NULL;
    schema->name = NULL;
    schema->metadata = NULL;
    schema->children = NULL;
    schema->n_children = 0;
    schema->dictionary = NULL;
    schema->private_data = NULL;
    schema->release = NULL;
}

static const char *ddb_arrow_format_for_kind(int kind) {
    switch (kind) {
        case DDB_COLUMN_KIND_INT64:
            return "l";
        case DDB_COLUMN_KIND_FLOAT64:
            return "g";
        case DDB_COLUMN_KIND_BOOL:
            return "b";
        case DDB_COLUMN_KIND_UTF8:
            return "u";
        case DDB_COLUMN_KIND_BINARY:
            return "z";
        case DDB_COLUMN_KIND_NULL:
            return "n";
        default:
            return NULL;
    }
}

static ArrowSchema *ddb_arrow_schema_child(const char *format, const char *name) {
    ArrowSchema *schema = (ArrowSchema *)calloc(1, sizeof(ArrowSchema));
    if (schema == NULL) {
        return NULL;
    }
    schema->format = ddb_columnar_strdup(format);
    schema->name = ddb_columnar_strdup(name == NULL ? "" : name);
    schema->metadata = NULL;
    schema->flags = 0;
    schema->n_children = 0;
    schema->children = NULL;
    schema->dictionary = NULL;
    schema->private_data = NULL;
    schema->release = ddb_arrow_schema_release;
    if (schema->format == NULL || schema->name == NULL) {
        ddb_arrow_schema_release(schema);
        free(schema);
        return NULL;
    }
    return schema;
}

static int ddb_arrow_fill_schema(DdbBatchData *data, ArrowSchema *out) {
    Py_ssize_t index;
    memset(out, 0, sizeof(*out));
    out->format = ddb_columnar_strdup("+s");
    out->name = ddb_columnar_strdup("");
    if (out->format == NULL || out->name == NULL) {
        free((void *)out->format);
        free((void *)out->name);
        out->format = NULL;
        out->name = NULL;
        PyErr_NoMemory();
        return -1;
    }
    out->metadata = NULL;
    out->flags = 0;
    out->n_children = data->ncols;
    out->dictionary = NULL;
    out->private_data = NULL;
    out->release = ddb_arrow_schema_release;
    out->children = (ArrowSchema **)calloc(
        data->ncols == 0 ? 1 : (size_t)data->ncols, sizeof(ArrowSchema *));
    if (out->children == NULL) {
        ddb_arrow_schema_release(out);
        PyErr_NoMemory();
        return -1;
    }
    for (index = 0; index < data->ncols; index++) {
        const char *format = ddb_arrow_format_for_kind(data->cols[index].kind);
        if (format == NULL) {
            PyErr_Format(
                PyExc_ValueError,
                "Arrow export does not support mixed-type column %zd",
                (Py_ssize_t)index);
            ddb_arrow_schema_release(out);
            return -1;
        }
        out->children[index] = ddb_arrow_schema_child(format, data->names[index]);
        if (out->children[index] == NULL) {
            ddb_arrow_schema_release(out);
            PyErr_NoMemory();
            return -1;
        }
    }
    return 0;
}

static void ddb_arrow_schema_capsule_destructor(PyObject *capsule) {
    ArrowSchema *schema = (ArrowSchema *)PyCapsule_GetPointer(capsule, "arrow_schema");
    if (schema == NULL) {
        PyErr_Clear();
        return;
    }
    if (schema->release != NULL) {
        schema->release(schema);
    }
    free(schema);
}

static PyObject *ddb_arrow_schema_capsule(PyObject *self, PyObject *args) {
    PyObject *batch_object;
    DdbColumnBatch *batch;
    ArrowSchema *schema;
    (void)self;
    if (!PyArg_ParseTuple(args, "O!", &DdbColumnBatchType, &batch_object)) {
        return NULL;
    }
    batch = (DdbColumnBatch *)batch_object;
    if (batch->data == NULL) {
        PyErr_SetString(PyExc_ValueError, "column batch is empty");
        return NULL;
    }
    schema = (ArrowSchema *)calloc(1, sizeof(ArrowSchema));
    if (schema == NULL) {
        return PyErr_NoMemory();
    }
    if (ddb_arrow_fill_schema(batch->data, schema) < 0) {
        free(schema);
        return NULL;
    }
    {
        PyObject *capsule = PyCapsule_New(
            schema, "arrow_schema", ddb_arrow_schema_capsule_destructor);
        if (capsule == NULL) {
            if (schema->release != NULL) {
                schema->release(schema);
            }
            free(schema);
        }
        return capsule;
    }
}

static void ddb_arrow_array_release(ArrowArray *array) {
    DdbArrowAllocList *list;
    int64_t index;
    if (array == NULL || array->release == NULL) {
        return;
    }
    list = (DdbArrowAllocList *)array->private_data;
    if (array->children != NULL) {
        for (index = 0; index < array->n_children; index++) {
            free(array->children[index]);
        }
        free(array->children);
    }
    free((void *)array->buffers);
    ddb_arrow_alloc_list_free(list);
    array->children = NULL;
    array->n_children = 0;
    array->buffers = NULL;
    array->n_buffers = 0;
    array->private_data = NULL;
    array->release = NULL;
}

static uint8_t *ddb_arrow_validity_bitmap(
    const DdbColumn *column,
    size_t start,
    size_t length,
    int64_t *out_null_count) {
    size_t bytes = (length + 7u) / 8u;
    uint8_t *bitmap = (uint8_t *)calloc(bytes == 0 ? 1u : bytes, 1u);
    size_t index;
    int64_t nulls = 0;
    if (bitmap == NULL) {
        return NULL;
    }
    for (index = 0; index < length; index++) {
        int valid = column->validity == NULL ? 1 : column->validity[start + index] != 0;
        if (valid) {
            bitmap[index >> 3] |= (uint8_t)(1u << (index & 7u));
        } else {
            nulls++;
        }
    }
    *out_null_count = nulls;
    return bitmap;
}

static int ddb_arrow_fill_child(
    ArrowArray *child,
    const DdbColumn *column,
    size_t start,
    size_t length,
    DdbArrowAllocList *list) {
    int64_t null_count = 0;
    memset(child, 0, sizeof(*child));
    child->length = (int64_t)length;
    child->offset = 0;
    child->dictionary = NULL;
    child->children = NULL;
    child->n_children = 0;
    child->release = NULL;
    child->private_data = NULL;
    if (column->kind == DDB_COLUMN_KIND_NULL) {
        child->n_buffers = 1;
        child->buffers = (const void **)calloc(1, sizeof(void *));
        if (child->buffers == NULL || ddb_arrow_alloc_track(list, (void *)child->buffers) < 0) {
            free((void *)child->buffers);
            return -1;
        }
        child->null_count = (int64_t)length;
        return 0;
    }
    if (column->has_nulls) {
        uint8_t *validity =
            ddb_arrow_validity_bitmap(column, start, length, &null_count);
        if (validity == NULL) {
            return -1;
        }
        child->null_count = null_count;
        if (null_count == 0) {
            free(validity);
            child->n_buffers = 2;
            child->buffers = (const void **)calloc(3, sizeof(void *));
            if (child->buffers == NULL || ddb_arrow_alloc_track(list, (void *)child->buffers) < 0) {
                free((void *)child->buffers);
                return -1;
            }
        } else {
            child->n_buffers = 2;
            child->buffers = (const void **)calloc(3, sizeof(void *));
            if (child->buffers == NULL || ddb_arrow_alloc_track(list, (void *)child->buffers) < 0) {
                free((void *)child->buffers);
                free(validity);
                return -1;
            }
            if (ddb_arrow_alloc_track(list, validity) < 0) {
                free(validity);
                return -1;
            }
            child->buffers[0] = validity;
        }
    } else {
        child->n_buffers = 2;
        /* Text/binary children add a third buffer below; always reserve the
         * full slot array so the UTF8/BINARY branch never writes past it. */
        child->buffers = (const void **)calloc(3, sizeof(void *));
        if (child->buffers == NULL || ddb_arrow_alloc_track(list, (void *)child->buffers) < 0) {
            free((void *)child->buffers);
            return -1;
        }
    }
    switch (column->kind) {
        case DDB_COLUMN_KIND_INT64: {
            int64_t *values = (int64_t *)malloc((length == 0 ? 1u : length) * sizeof(int64_t));
            if (values == NULL || ddb_arrow_alloc_track(list, values) < 0) {
                free(values);
                return -1;
            }
            if (length != 0) {
                memcpy(values, (const int64_t *)column->values + start, length * sizeof(int64_t));
            }
            child->buffers[1] = values;
            return 0;
        }
        case DDB_COLUMN_KIND_FLOAT64: {
            double *values = (double *)malloc((length == 0 ? 1u : length) * sizeof(double));
            if (values == NULL || ddb_arrow_alloc_track(list, values) < 0) {
                free(values);
                return -1;
            }
            if (length != 0) {
                memcpy(values, (const double *)column->values + start, length * sizeof(double));
            }
            child->buffers[1] = values;
            return 0;
        }
        case DDB_COLUMN_KIND_BOOL: {
            uint8_t *values = (uint8_t *)malloc(length == 0 ? 1u : length);
            if (values == NULL || ddb_arrow_alloc_track(list, values) < 0) {
                free(values);
                return -1;
            }
            if (length != 0) {
                memcpy(values, (const uint8_t *)column->values + start, length);
            }
            child->buffers[1] = values;
            return 0;
        }
        case DDB_COLUMN_KIND_UTF8:
        case DDB_COLUMN_KIND_BINARY: {
            int64_t begin = column->offsets[start];
            int64_t end = column->offsets[start + length];
            size_t data_length = (size_t)(end - begin);
            int32_t *offsets = (int32_t *)malloc(
                (length + 1) * sizeof(int32_t));
            uint8_t *data = (uint8_t *)malloc(data_length == 0 ? 1u : data_length);
            size_t index;
            if (data_length > (size_t)INT32_MAX) {
                free(offsets);
                free(data);
                errno = EOVERFLOW;
                return -1;
            }
            if (offsets == NULL || data == NULL) {
                free(offsets);
                free(data);
                return -1;
            }
            if (ddb_arrow_alloc_track(list, offsets) < 0) {
                free(offsets);
                free(data);
                return -1;
            }
            if (ddb_arrow_alloc_track(list, data) < 0) {
                free(data);
                return -1;
            }
            for (index = 0; index <= length; index++) {
                offsets[index] = (int32_t)(column->offsets[start + index] - begin);
            }
            if (data_length != 0) {
                memcpy(data, column->data + begin, data_length);
            }
            child->n_buffers = 3;
            child->buffers[1] = offsets;
            child->buffers[2] = data;
            return 0;
        }
        default:
            errno = EINVAL;
            return -1;
    }
}

static int ddb_arrow_fill_array(
    DdbBatchData *data,
    size_t start,
    size_t length,
    ArrowArray *out) {
    DdbArrowAllocList *list;
    Py_ssize_t index;
    memset(out, 0, sizeof(*out));
    list = (DdbArrowAllocList *)calloc(1, sizeof(DdbArrowAllocList));
    if (list == NULL) {
        errno = ENOMEM;
        return -1;
    }
    out->length = (int64_t)length;
    out->null_count = 0;
    out->offset = 0;
    out->n_buffers = 1;
    out->n_children = data->ncols;
    out->dictionary = NULL;
    out->release = ddb_arrow_array_release;
    out->private_data = list;
    out->buffers = (const void **)calloc(1, sizeof(void *));
    out->children = (ArrowArray **)calloc(
        data->ncols == 0 ? 1 : (size_t)data->ncols, sizeof(ArrowArray *));
    if (out->buffers == NULL || out->children == NULL) {
        ddb_arrow_array_release(out);
        errno = ENOMEM;
        return -1;
    }
    for (index = 0; index < data->ncols; index++) {
        ArrowArray *child = (ArrowArray *)calloc(1, sizeof(ArrowArray));
        if (child == NULL) {
            ddb_arrow_array_release(out);
            errno = ENOMEM;
            return -1;
        }
        out->children[index] = child;
        if (ddb_arrow_fill_child(
                child, &data->cols[index], start, length, list) < 0) {
            ddb_arrow_array_release(out);
            return -1;
        }
    }
    return 0;
}

typedef struct {
    DdbBatchData *data;
    size_t cursor;
    size_t batch_size;
    char last_error[512];
} DdbArrowStreamPrivate;

static int ddb_arrow_stream_get_schema(
    ArrowArrayStream *stream,
    ArrowSchema *out) {
    DdbArrowStreamPrivate *private_data =
        (DdbArrowStreamPrivate *)stream->private_data;
    if (private_data == NULL || private_data->data == NULL) {
        return EINVAL;
    }
    if (ddb_arrow_fill_schema(private_data->data, out) < 0) {
        return EINVAL;
    }
    return 0;
}

static int ddb_arrow_stream_get_next(
    ArrowArrayStream *stream,
    ArrowArray *out) {
    DdbArrowStreamPrivate *private_data =
        (DdbArrowStreamPrivate *)stream->private_data;
    size_t start;
    size_t length;
    if (private_data == NULL || private_data->data == NULL) {
        return EINVAL;
    }
    if (private_data->cursor >= (size_t)private_data->data->nrows) {
        memset(out, 0, sizeof(*out));
        out->release = NULL;
        return 0;
    }
    start = private_data->cursor;
    length = private_data->batch_size;
    if (length == 0 || start + length > (size_t)private_data->data->nrows) {
        length = (size_t)private_data->data->nrows - start;
    }
    if (ddb_arrow_fill_array(private_data->data, start, length, out) < 0) {
        snprintf(
            private_data->last_error,
            sizeof(private_data->last_error),
            "failed to build Arrow array batch: %s",
            strerror(errno));
        memset(out, 0, sizeof(*out));
        out->release = NULL;
        return EIO;
    }
    private_data->cursor += length;
    return 0;
}

static const char *ddb_arrow_stream_get_last_error(ArrowArrayStream *stream) {
    DdbArrowStreamPrivate *private_data =
        (DdbArrowStreamPrivate *)stream->private_data;
    if (private_data == NULL) {
        return "arrow stream is released";
    }
    return private_data->last_error;
}

static void ddb_arrow_stream_release(ArrowArrayStream *stream) {
    DdbArrowStreamPrivate *private_data;
    if (stream == NULL || stream->release == NULL) {
        return;
    }
    private_data = (DdbArrowStreamPrivate *)stream->private_data;
    if (private_data != NULL) {
        ddb_batch_data_unref(private_data->data);
        free(private_data);
    }
    stream->get_schema = NULL;
    stream->get_next = NULL;
    stream->get_last_error = NULL;
    stream->private_data = NULL;
    stream->release = NULL;
}

static void ddb_arrow_stream_capsule_destructor(PyObject *capsule) {
    ArrowArrayStream *stream =
        (ArrowArrayStream *)PyCapsule_GetPointer(capsule, "arrow_array_stream");
    if (stream == NULL) {
        PyErr_Clear();
        return;
    }
    if (stream->release != NULL) {
        stream->release(stream);
    }
    free(stream);
}

static PyObject *ddb_arrow_stream_capsule(PyObject *self, PyObject *args) {
    PyObject *batch_object;
    Py_ssize_t batch_size = 65536;
    DdbColumnBatch *batch;
    ArrowArrayStream *stream;
    DdbArrowStreamPrivate *private_data;
    Py_ssize_t index;
    (void)self;
    if (!PyArg_ParseTuple(args, "O!|n", &DdbColumnBatchType, &batch_object, &batch_size)) {
        return NULL;
    }
    batch = (DdbColumnBatch *)batch_object;
    if (batch->data == NULL) {
        PyErr_SetString(PyExc_ValueError, "column batch is empty");
        return NULL;
    }
    if (batch_size < 0) {
        PyErr_SetString(PyExc_ValueError, "batch_size must not be negative");
        return NULL;
    }
    for (index = 0; index < batch->data->ncols; index++) {
        if (ddb_arrow_format_for_kind(batch->data->cols[index].kind) == NULL) {
            PyErr_Format(
                PyExc_ValueError,
                "Arrow export does not support mixed-type column %zd",
                (Py_ssize_t)index);
            return NULL;
        }
    }
    stream = (ArrowArrayStream *)calloc(1, sizeof(ArrowArrayStream));
    private_data = (DdbArrowStreamPrivate *)calloc(1, sizeof(DdbArrowStreamPrivate));
    if (stream == NULL || private_data == NULL) {
        free(stream);
        free(private_data);
        return PyErr_NoMemory();
    }
    batch->data->refcount += 1;
    private_data->data = batch->data;
    private_data->cursor = 0;
    private_data->batch_size = (size_t)batch_size;
    private_data->last_error[0] = '\0';
    stream->get_schema = ddb_arrow_stream_get_schema;
    stream->get_next = ddb_arrow_stream_get_next;
    stream->get_last_error = ddb_arrow_stream_get_last_error;
    stream->release = ddb_arrow_stream_release;
    stream->private_data = private_data;
    {
        PyObject *capsule = PyCapsule_New(
            stream, "arrow_array_stream", ddb_arrow_stream_capsule_destructor);
        if (capsule == NULL) {
            stream->release(stream);
            free(stream);
        }
        return capsule;
    }
}

/* ------------------------------------------------------------------ */
/* Native columnar fetch entry point                                   */
/* ------------------------------------------------------------------ */

#define DDB_COLUMNAR_FETCH_BATCH 4096u

static int ddb_python_row_cell(
    DdbRawRowSet *rows,
    ddb_value_view_t *cell,
    size_t *data_offset,
    PyObject *value) {
    memset(cell, 0, sizeof(*cell));
    *data_offset = SIZE_MAX;
    if (value == Py_None) {
        cell->tag = DDB_VALUE_NULL;
        return 0;
    }
    if (PyBool_Check(value)) {
        cell->tag = DDB_VALUE_BOOL;
        cell->bool_value = value == Py_True ? 1u : 0u;
        return 0;
    }
    if (PyLong_Check(value)) {
        long long converted = PyLong_AsLongLong(value);
        if (converted == -1 && PyErr_Occurred()) {
            return -1;
        }
        cell->tag = DDB_VALUE_INT64;
        cell->int64_value = (int64_t)converted;
        return 0;
    }
    if (PyFloat_Check(value)) {
        cell->tag = DDB_VALUE_FLOAT64;
        cell->float64_value = PyFloat_AsDouble(value);
        if (cell->float64_value == -1.0 && PyErr_Occurred()) {
            return -1;
        }
        return 0;
    }
    if (PyUnicode_Check(value)) {
        Py_ssize_t length = 0;
        const char *utf8 = PyUnicode_AsUTF8AndSize(value, &length);
        if (utf8 == NULL) {
            return -1;
        }
        cell->tag = DDB_VALUE_TEXT;
        cell->len = (size_t)length;
        if (ddb_raw_arena_append(rows, (const uint8_t *)utf8, (size_t)length, data_offset) < 0) {
            return -1;
        }
        return 0;
    }
    if (PyBytes_Check(value) || PyByteArray_Check(value) || PyMemoryView_Check(value)) {
        Py_buffer view;
        int flags = PyBUF_SIMPLE;
        if (PyObject_GetBuffer(value, &view, flags) < 0) {
            return -1;
        }
        cell->tag = DDB_VALUE_BLOB;
        cell->len = (size_t)view.len;
        if (view.len > 0 &&
            ddb_raw_arena_append(
                rows, (const uint8_t *)view.buf, (size_t)view.len, data_offset) < 0) {
            PyBuffer_Release(&view);
            return -1;
        }
        PyBuffer_Release(&view);
        return 0;
    }
    PyErr_Format(
        PyExc_TypeError,
        "columnar fallback cannot encode a Python %s value",
        Py_TYPE(value)->tp_name);
    return -1;
}

static PyObject *batch_from_python_rows(PyObject *self, PyObject *args) {
    PyObject *rows_object = NULL;
    PyObject *names = NULL;
    PyObject *row_sequence = NULL;
    DdbRawRowSet rows;
    DdbBatchData *data;
    DdbColumnBatch *batch;
    Py_ssize_t row_count;
    Py_ssize_t column_count;
    Py_ssize_t row_index;
    (void)self;
    if (!PyArg_ParseTuple(args, "OO", &rows_object, &names)) {
        return NULL;
    }
    row_sequence = PySequence_Fast(rows_object, "rows must be a sequence");
    if (row_sequence == NULL) {
        return NULL;
    }
    column_count = PyObject_Length(names);
    if (column_count < 0) {
        Py_DECREF(row_sequence);
        return NULL;
    }
    row_count = PySequence_Fast_GET_SIZE(row_sequence);
    memset(&rows, 0, sizeof(rows));
    rows.ncols = (size_t)column_count;
    if (row_count > 0) {
        if (ddb_raw_rowset_reserve(&rows, (size_t)row_count) < 0) {
            Py_DECREF(row_sequence);
            return NULL;
        }
    }
    for (row_index = 0; row_index < row_count; row_index++) {
        PyObject *row_object = PySequence_Fast_GET_ITEM(row_sequence, row_index);
        PyObject *row = PySequence_Fast(row_object, "each row must be a sequence");
        Py_ssize_t column_index;
        if (row == NULL) {
            ddb_raw_rowset_clear(&rows);
            Py_DECREF(row_sequence);
            return NULL;
        }
        if (PySequence_Fast_GET_SIZE(row) != column_count) {
            PyErr_Format(
                PyExc_ValueError,
                "row %zd has %zd columns but %zd were expected",
                row_index,
                PySequence_Fast_GET_SIZE(row),
                column_count);
            Py_DECREF(row);
            ddb_raw_rowset_clear(&rows);
            Py_DECREF(row_sequence);
            return NULL;
        }
        for (column_index = 0; column_index < column_count; column_index++) {
            size_t base = (size_t)row_index * (size_t)column_count + (size_t)column_index;
            if (ddb_python_row_cell(
                    &rows,
                    &rows.cells[base],
                    &rows.data_offsets[base],
                    PySequence_Fast_GET_ITEM(row, column_index)) < 0) {
                Py_DECREF(row);
                ddb_raw_rowset_clear(&rows);
                Py_DECREF(row_sequence);
                return NULL;
            }
        }
        Py_DECREF(row);
    }
    rows.nrows = (size_t)row_count;
    Py_DECREF(row_sequence);
    ddb_raw_rowset_resolve(&rows);
    data = ddb_batch_data_from_rows(
        rows.cells, rows.nrows, rows.ncols, names, column_count);
    ddb_raw_rowset_clear(&rows);
    if (data == NULL) {
        return NULL;
    }
    batch = PyObject_New(DdbColumnBatch, &DdbColumnBatchType);
    if (batch == NULL) {
        ddb_batch_data_unref(data);
        return NULL;
    }
    batch->data = data;
    return (PyObject *)batch;
}

static PyObject *fetch_columns_native(PyObject *self, PyObject *args) {
    unsigned long long stmt_address = 0;
    int include_current_row = 0;
    Py_ssize_t max_rows = 0;
    Py_ssize_t expected_columns = 0;
    PyObject *names = NULL;
    PyObject *cursor = NULL;
    ddb_stmt_t *stmt;
    const ddb_value_view_t *views = NULL;
    size_t row_count = 0;
    size_t column_count = 0;
    DdbBatchData *data;
    DdbColumnBatch *batch;
    ddb_status_t code;
    (void)self;
    if (!PyArg_ParseTuple(
            args,
            "KinnOO",
            &stmt_address,
            &include_current_row,
            &max_rows,
            &expected_columns,
            &names,
            &cursor)) {
        return NULL;
    }
    if (stmt_address == 0) {
        PyErr_SetString(PyExc_ValueError, "statement pointer is null");
        return NULL;
    }
    if (max_rows < 0) {
        PyErr_SetString(PyExc_ValueError, "max_rows must not be negative");
        return NULL;
    }
    if (expected_columns < 0) {
        PyErr_SetString(PyExc_ValueError, "expected_columns must not be negative");
        return NULL;
    }
    stmt = (ddb_stmt_t *)(uintptr_t)stmt_address;
    Py_BEGIN_ALLOW_THREADS
    code = ddb_stmt_fetch_row_views(
        stmt,
        (uint8_t)(include_current_row != 0),
        (size_t)max_rows,
        &views,
        &row_count,
        &column_count);
    Py_END_ALLOW_THREADS
    if (code != DDB_OK) {
        return raise_via_cursor(cursor, code, "ddb_stmt_fetch_row_views");
    }
    /* `views` is borrowed from the statement and stays valid until the next
     * statement call. Building the columns copies value payloads, so no
     * intermediate per-row Python objects or arena copy are needed. */
    data = ddb_batch_data_from_rows(
        views, row_count, column_count, names, expected_columns);
    if (data == NULL) {
        return NULL;
    }
    batch = PyObject_New(DdbColumnBatch, &DdbColumnBatchType);
    if (batch == NULL) {
        ddb_batch_data_unref(data);
        return NULL;
    }
    batch->data = data;
    return (PyObject *)batch;
}


/* ------------------------------------------------------------------ */
/* Columnar INSERT                                                     */
/* ------------------------------------------------------------------ */

enum {
    DDB_INSERT_KIND_INT64 = 1,
    DDB_INSERT_KIND_FLOAT64 = 2,
    DDB_INSERT_KIND_BOOL = 3,
    DDB_INSERT_KIND_TEXT = 4,
    DDB_INSERT_KIND_BINARY = 5
};

#define DDB_INSERT_BATCH_ROWS 16384u

typedef struct {
    int kind;
    Py_buffer buffer;
    int has_buffer;
    PyObject *list;
    Py_buffer null_mask;
    int has_null_mask;
} DdbInsertColumn;

static void ddb_insert_columns_clear(DdbInsertColumn *columns, size_t count) {
    size_t index;
    for (index = 0; index < count; index++) {
        if (columns[index].has_buffer) {
            PyBuffer_Release(&columns[index].buffer);
        }
        if (columns[index].has_null_mask) {
            PyBuffer_Release(&columns[index].null_mask);
        }
        Py_XDECREF(columns[index].list);
    }
    free(columns);
}

static int ddb_insert_columns_init(
    DdbInsertColumn **out_columns,
    PyObject *specs,
    size_t *out_count,
    size_t *out_rows) {
    PyObject *sequence = PySequence_Fast(specs, "column specs must be a sequence");
    Py_ssize_t count;
    Py_ssize_t index;
    DdbInsertColumn *columns;
    size_t rows = 0;
    if (sequence == NULL) {
        return -1;
    }
    count = PySequence_Fast_GET_SIZE(sequence);
    if (count <= 0) {
        Py_DECREF(sequence);
        PyErr_SetString(PyExc_ValueError, "insert_columns requires at least one column");
        return -1;
    }
    columns = (DdbInsertColumn *)calloc((size_t)count, sizeof(DdbInsertColumn));
    if (columns == NULL) {
        Py_DECREF(sequence);
        PyErr_NoMemory();
        return -1;
    }
    for (index = 0; index < count; index++) {
        PyObject *spec = PySequence_Fast_GET_ITEM(sequence, index);
        int kind = 0;
        PyObject *buffer_object = Py_None;
        PyObject *list_object = Py_None;
        PyObject *mask_object = Py_None;
        DdbInsertColumn *column = &columns[index];
        if (!PyArg_ParseTuple(spec, "iOOO", &kind, &buffer_object, &list_object, &mask_object)) {
            Py_DECREF(sequence);
            ddb_insert_columns_clear(columns, (size_t)count);
            return -1;
        }
        column->kind = kind;
        if (buffer_object != Py_None) {
            if (PyObject_GetBuffer(buffer_object, &column->buffer, PyBUF_SIMPLE) < 0) {
                Py_DECREF(sequence);
                ddb_insert_columns_clear(columns, (size_t)count);
                return -1;
            }
            column->has_buffer = 1;
        }
        if (list_object != Py_None) {
            column->list = PySequence_Fast(list_object, "column lists must be sequences");
            if (column->list == NULL) {
                Py_DECREF(sequence);
                ddb_insert_columns_clear(columns, (size_t)count);
                return -1;
            }
        }
        if (mask_object != Py_None) {
            if (PyObject_GetBuffer(mask_object, &column->null_mask, PyBUF_SIMPLE) < 0) {
                Py_DECREF(sequence);
                ddb_insert_columns_clear(columns, (size_t)count);
                return -1;
            }
            column->has_null_mask = 1;
        }
        if (index == 0) {
            if (column->list != NULL) {
                rows = (size_t)PySequence_Fast_GET_SIZE(column->list);
            } else if (column->has_buffer) {
                size_t itemsize = 1;
                if (kind == DDB_INSERT_KIND_INT64 || kind == DDB_INSERT_KIND_FLOAT64) {
                    itemsize = 8;
                }
                rows = (size_t)column->buffer.len / itemsize;
            } else {
                PyErr_SetString(PyExc_ValueError, "column has neither a buffer nor a list");
                Py_DECREF(sequence);
                ddb_insert_columns_clear(columns, (size_t)count);
                return -1;
            }
        } else if (column->list != NULL &&
                   (size_t)PySequence_Fast_GET_SIZE(column->list) != rows) {
            PyErr_SetString(PyExc_ValueError, "all insert columns must have the same length");
            Py_DECREF(sequence);
            ddb_insert_columns_clear(columns, (size_t)count);
            return -1;
        }
        if (column->has_null_mask && (size_t)column->null_mask.len < rows) {
            PyErr_SetString(PyExc_ValueError, "null mask is shorter than the column");
            Py_DECREF(sequence);
            ddb_insert_columns_clear(columns, (size_t)count);
            return -1;
        }
    }
    Py_DECREF(sequence);
    *out_columns = columns;
    *out_count = (size_t)count;
    *out_rows = rows;
    return 0;
}

static PyObject *insert_columns_native(PyObject *self, PyObject *args) {
    unsigned long long stmt_address = 0;
    PyObject *specs = NULL;
    PyObject *cursor = NULL;
    ddb_stmt_t *stmt;
    DdbInsertColumn *columns = NULL;
    size_t column_count = 0;
    size_t row_count = 0;
    size_t offset = 0;
    uint64_t total_affected = 0;
    (void)self;
    if (!PyArg_ParseTuple(args, "KOO", &stmt_address, &specs, &cursor)) {
        return NULL;
    }
    if (stmt_address == 0) {
        PyErr_SetString(PyExc_ValueError, "statement pointer is null");
        return NULL;
    }
    if (ddb_insert_columns_init(&columns, specs, &column_count, &row_count) < 0) {
        return NULL;
    }
    stmt = (ddb_stmt_t *)(uintptr_t)stmt_address;
    {
        size_t max_batch = row_count < DDB_INSERT_BATCH_ROWS ? row_count : DDB_INSERT_BATCH_ROWS;
        ddb_value_t *flat = (ddb_value_t *)PyMem_Malloc(
            max_batch * column_count * sizeof(ddb_value_t));
        if (flat == NULL) {
            ddb_insert_columns_clear(columns, column_count);
            return PyErr_NoMemory();
        }
        while (offset < row_count) {
            size_t batch_rows = row_count - offset;
            size_t row_index;
            size_t column_index;
            ddb_status_t code;
            uint64_t affected = 0;
            if (batch_rows > DDB_INSERT_BATCH_ROWS) {
                batch_rows = DDB_INSERT_BATCH_ROWS;
            }
            for (row_index = 0; row_index < batch_rows; row_index++) {
                size_t source_row = offset + row_index;
                for (column_index = 0; column_index < column_count; column_index++) {
                    DdbInsertColumn *column = &columns[column_index];
                    ddb_value_t *slot = &flat[row_index * column_count + column_index];
                    if (column->has_null_mask &&
                        ((const uint8_t *)column->null_mask.buf)[source_row] == 0) {
                        slot->tag = DDB_VALUE_NULL;
                        continue;
                    }
                    switch (column->kind) {
                        case DDB_INSERT_KIND_INT64:
                            slot->tag = DDB_VALUE_INT64;
                            slot->int64_value =
                                ((const int64_t *)column->buffer.buf)[source_row];
                            break;
                        case DDB_INSERT_KIND_FLOAT64:
                            slot->tag = DDB_VALUE_FLOAT64;
                            slot->float64_value =
                                ((const double *)column->buffer.buf)[source_row];
                            break;
                        case DDB_INSERT_KIND_BOOL:
                            slot->tag = DDB_VALUE_BOOL;
                            slot->bool_value =
                                ((const uint8_t *)column->buffer.buf)[source_row] != 0;
                            break;
                        case DDB_INSERT_KIND_TEXT: {
                            PyObject *item =
                                PySequence_Fast_GET_ITEM(column->list, (Py_ssize_t)source_row);
                            if (item == Py_None) {
                                slot->tag = DDB_VALUE_NULL;
                            } else {
                                Py_ssize_t length = 0;
                                const char *utf8;
                                if (!PyUnicode_Check(item)) {
                                    PyMem_Free(flat);
                                    ddb_insert_columns_clear(columns, column_count);
                                    PyErr_SetString(
                                        PyExc_TypeError,
                                        "TEXT insert columns must contain str values");
                                    return NULL;
                                }
                                utf8 = PyUnicode_AsUTF8AndSize(item, &length);
                                if (utf8 == NULL) {
                                    PyMem_Free(flat);
                                    ddb_insert_columns_clear(columns, column_count);
                                    return NULL;
                                }
                                slot->tag = DDB_VALUE_TEXT;
                                slot->data = (uint8_t *)(uintptr_t)utf8;
                                slot->len = (size_t)length;
                            }
                            break;
                        }
                        case DDB_INSERT_KIND_BINARY: {
                            PyObject *item =
                                PySequence_Fast_GET_ITEM(column->list, (Py_ssize_t)source_row);
                            if (item == Py_None) {
                                slot->tag = DDB_VALUE_NULL;
                            } else {
                                char *bytes = NULL;
                                Py_ssize_t length = 0;
                                if (!PyBytes_Check(item)) {
                                    PyMem_Free(flat);
                                    ddb_insert_columns_clear(columns, column_count);
                                    PyErr_SetString(
                                        PyExc_TypeError,
                                        "BINARY insert columns must contain bytes values");
                                    return NULL;
                                }
                                if (PyBytes_AsStringAndSize(item, &bytes, &length) < 0) {
                                    PyMem_Free(flat);
                                    ddb_insert_columns_clear(columns, column_count);
                                    return NULL;
                                }
                                slot->tag = DDB_VALUE_BLOB;
                                slot->data = (uint8_t *)(uintptr_t)bytes;
                                slot->len = (size_t)length;
                            }
                            break;
                        }
                        default:
                            PyMem_Free(flat);
                            ddb_insert_columns_clear(columns, column_count);
                            PyErr_SetString(PyExc_ValueError, "unsupported insert column kind");
                            return NULL;
                    }
                }
            }
            Py_BEGIN_ALLOW_THREADS
            code = ddb_stmt_execute_batch_values(
                stmt, flat, batch_rows, column_count, &affected);
            Py_END_ALLOW_THREADS
            if (code != DDB_OK) {
                PyMem_Free(flat);
                ddb_insert_columns_clear(columns, column_count);
                return raise_via_cursor(cursor, code, "ddb_stmt_execute_batch_values");
            }
            total_affected += affected;
            offset += batch_rows;
        }
        PyMem_Free(flat);
    }
    ddb_insert_columns_clear(columns, column_count);
    return PyLong_FromUnsignedLongLong((unsigned long long)total_affected);
}

#endif /* DECENTDB_COLUMNAR_IMPL_H */
