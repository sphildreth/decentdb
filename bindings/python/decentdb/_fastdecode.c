#define PY_SSIZE_T_CLEAN
#include <Python.h>
#include <datetime.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include "decentdb.h"


static PyObject *decode_timestamp_micros_value(int64_t micros);
static PyObject *decode_decimal_value(int64_t scaled, unsigned int scale);
static PyObject *decode_time_micros_value(int64_t micros);

static PyObject *decode_i64_text_f64_values(
    int64_t id_value,
    const uint8_t *text_data,
    size_t text_len,
    double float_value);
static PyObject *decode_i64_text_values(
    int64_t id_value,
    const uint8_t *text_data,
    size_t text_len);
static PyObject *decode_i64_f64_values(int64_t id_value, double float_value);
static PyObject *decode_i64_text_f64_i64_values(
    int64_t id_value,
    const uint8_t *text_data,
    size_t text_len,
    double float_value,
    int64_t int2_value);
static PyObject *decode_i64_text_f64_date_values(
    int64_t id_value,
    const uint8_t *text_data,
    size_t text_len,
    double float_value,
    int32_t date_days);
static PyObject *decode_i64_text_f64_i64_i64_values(
    int64_t id_value,
    const uint8_t *text_data,
    size_t text_len,
    double float_value,
    int64_t int2_value,
    int64_t int3_value);
static PyObject *decode_i64_text_text_values(
    int64_t id_value,
    const uint8_t *text1_data,
    size_t text1_len,
    const uint8_t *text2_data,
    size_t text2_len);
static PyObject *decode_i64_f64_text_values(
    int64_t id_value,
    double float_value,
    const uint8_t *text_data,
    size_t text_len);
static PyObject *decode_text_i64_f64_values(
    const uint8_t *text_data,
    size_t text_len,
    int64_t id_value,
    double float_value);
static PyObject *decode_i64_f64_text_text_i64_f64_values(
    int64_t id_value,
    double float1_value,
    const uint8_t *text1_data,
    size_t text1_len,
    const uint8_t *text2_data,
    size_t text2_len,
    int64_t int2_value,
    double float2_value);
static PyObject *decode_i64_text_text_text_text_i64_values(
    int64_t id_value,
    const uint8_t *text1_data,
    size_t text1_len,
    const uint8_t *text2_data,
    size_t text2_len,
    const uint8_t *text3_data,
    size_t text3_len,
    const uint8_t *text4_data,
    size_t text4_len,
    int64_t int2_value);
static PyObject *raise_decentdb_error(ddb_status_t code, const char *context);
static PyObject *raise_via_cursor(
    PyObject *cursor,
    ddb_status_t code,
    const char *context);
static PyObject *execute_fetchall_generic_core(
    ddb_stmt_t *stmt,
    PyObject *params,
    PyObject *cursor);
static PyObject *decode_row_generic_values(
    const ddb_value_view_t *values,
    size_t columns);

static PyObject *decode_utf8_text_value(const uint8_t *text_data, size_t text_len) {
    if (text_data == NULL || text_len == 0) {
        return PyUnicode_New(0, 127);
    }
    return PyUnicode_FromStringAndSize((const char *)text_data, (Py_ssize_t)text_len);
}

static PyObject *decode_date_days_value(int32_t days) {
    int64_t z = (int64_t)days + 719468;
    int64_t era = (z >= 0 ? z : z - 146096) / 146097;
    uint64_t doe = (uint64_t)(z - era * 146097);
    uint64_t yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    int64_t y = (int64_t)yoe + era * 400;
    uint64_t doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    int64_t mp = (int64_t)((5 * doy + 2) / 153);
    int64_t d = (int64_t)doy - (153 * mp + 2) / 5 + 1;
    int64_t m = mp + (mp < 10 ? 3 : -9);
    y += m <= 2;
    return PyDate_FromDate((int)y, (int)m, (int)d);
}

static PyObject *decode_i64_text_f64_row(const ddb_value_view_t *row) {
    if (row[0].tag != DDB_VALUE_INT64 || row[1].tag != DDB_VALUE_TEXT ||
        row[2].tag != DDB_VALUE_FLOAT64) {
        PyErr_SetString(PyExc_ValueError, "row tags are not INT64/TEXT/FLOAT64");
        return NULL;
    }
    return decode_i64_text_f64_values(
        row[0].int64_value,
        row[1].data,
        row[1].len,
        row[2].float64_value);
}

static PyObject *decode_i64_text_f64_values(
    int64_t id_value,
    const uint8_t *text_data,
    size_t text_len,
    double float_value) {
    PyObject *tuple = PyTuple_New(3);
    if (tuple == NULL) {
        return NULL;
    }

    PyObject *id_obj = PyLong_FromLongLong(id_value);
    if (id_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 0, id_obj);

    PyObject *text_obj = decode_utf8_text_value(text_data, text_len);
    if (text_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 1, text_obj);

    PyObject *float_obj = PyFloat_FromDouble(float_value);
    if (float_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 2, float_obj);
    return tuple;
}

static PyObject *decode_uuid_text_row(const ddb_value_view_t *row) {
    if (row[0].tag != DDB_VALUE_UUID || row[1].tag != DDB_VALUE_TEXT) {
        PyErr_SetString(PyExc_ValueError, "row tags are not UUID/TEXT");
        return NULL;
    }
    PyObject *tuple = PyTuple_New(2);
    if (tuple == NULL) {
        return NULL;
    }

    PyObject *uuid_obj = PyBytes_FromStringAndSize(
        (const char *)row[0].uuid_bytes, 16);
    if (uuid_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 0, uuid_obj);

    PyObject *text_obj = decode_utf8_text_value(row[1].data, row[1].len);
    if (text_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 1, text_obj);
    return tuple;
}

static PyObject *decode_i64_text_row(const ddb_value_view_t *row) {
    if (row[0].tag != DDB_VALUE_INT64 || row[1].tag != DDB_VALUE_TEXT) {
        PyErr_SetString(PyExc_ValueError, "row tags are not INT64/TEXT");
        return NULL;
    }
    return decode_i64_text_values(row[0].int64_value, row[1].data, row[1].len);
}

static PyObject *decode_i64_text_values(
    int64_t id_value,
    const uint8_t *text_data,
    size_t text_len) {
    PyObject *tuple = PyTuple_New(2);
    if (tuple == NULL) {
        return NULL;
    }

    PyObject *id_obj = PyLong_FromLongLong(id_value);
    if (id_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 0, id_obj);

    PyObject *text_obj = decode_utf8_text_value(text_data, text_len);
    if (text_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 1, text_obj);
    return tuple;
}

static PyObject *decode_i64_f64_row(const ddb_value_view_t *row) {
    if (row[0].tag != DDB_VALUE_INT64 || row[1].tag != DDB_VALUE_FLOAT64) {
        PyErr_SetString(PyExc_ValueError, "row tags are not INT64/FLOAT64");
        return NULL;
    }
    return decode_i64_f64_values(row[0].int64_value, row[1].float64_value);
}

static PyObject *decode_i64_f64_values(int64_t id_value, double float_value) {
    PyObject *tuple = PyTuple_New(2);
    if (tuple == NULL) {
        return NULL;
    }

    PyObject *id_obj = PyLong_FromLongLong(id_value);
    if (id_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 0, id_obj);

    PyObject *float_obj = PyFloat_FromDouble(float_value);
    if (float_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 1, float_obj);
    return tuple;
}

static PyObject *decode_i64_text_f64_date_row(const ddb_value_view_t *row) {
    if (row[0].tag != DDB_VALUE_INT64 || row[1].tag != DDB_VALUE_TEXT ||
        row[2].tag != DDB_VALUE_FLOAT64 || row[3].tag != DDB_VALUE_DATE) {
        PyErr_SetString(PyExc_ValueError, "row tags are not INT64/TEXT/FLOAT64/DATE");
        return NULL;
    }
    return decode_i64_text_f64_date_values(
        row[0].int64_value,
        row[1].data,
        row[1].len,
        row[2].float64_value,
        row[3].date_days);
}

static PyObject *decode_i64_text_f64_date_values(
    int64_t id_value,
    const uint8_t *text_data,
    size_t text_len,
    double float_value,
    int32_t date_days) {
    PyObject *tuple = PyTuple_New(4);
    if (tuple == NULL) {
        return NULL;
    }

    PyObject *id_obj = PyLong_FromLongLong(id_value);
    if (id_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 0, id_obj);

    PyObject *text_obj = decode_utf8_text_value(text_data, text_len);
    if (text_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 1, text_obj);

    PyObject *float_obj = PyFloat_FromDouble(float_value);
    if (float_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 2, float_obj);

    PyObject *date_obj = decode_date_days_value(date_days);
    if (date_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 3, date_obj);
    return tuple;
}

static PyObject *decode_i64_text_f64_i64_row(const ddb_value_view_t *row) {
    if (row[0].tag != DDB_VALUE_INT64 || row[1].tag != DDB_VALUE_TEXT ||
        row[2].tag != DDB_VALUE_FLOAT64 || row[3].tag != DDB_VALUE_INT64) {
        PyErr_SetString(PyExc_ValueError, "row tags are not INT64/TEXT/FLOAT64/INT64");
        return NULL;
    }
    return decode_i64_text_f64_i64_values(
        row[0].int64_value,
        row[1].data,
        row[1].len,
        row[2].float64_value,
        row[3].int64_value);
}

static PyObject *decode_i64_text_f64_i64_values(
    int64_t id_value,
    const uint8_t *text_data,
    size_t text_len,
    double float_value,
    int64_t int2_value) {
    PyObject *tuple = PyTuple_New(4);
    if (tuple == NULL) {
        return NULL;
    }

    PyObject *id_obj = PyLong_FromLongLong(id_value);
    if (id_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 0, id_obj);

    PyObject *text_obj = decode_utf8_text_value(text_data, text_len);
    if (text_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 1, text_obj);

    PyObject *float_obj = PyFloat_FromDouble(float_value);
    if (float_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 2, float_obj);

    PyObject *int2_obj = PyLong_FromLongLong(int2_value);
    if (int2_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 3, int2_obj);
    return tuple;
}

static PyObject *decode_i64_text_f64_i64_i64_row(const ddb_value_view_t *row) {
    if (row[0].tag != DDB_VALUE_INT64 || row[1].tag != DDB_VALUE_TEXT ||
        row[2].tag != DDB_VALUE_FLOAT64 || row[3].tag != DDB_VALUE_INT64 ||
        row[4].tag != DDB_VALUE_INT64) {
        PyErr_SetString(PyExc_ValueError, "row tags are not INT64/TEXT/FLOAT64/INT64/INT64");
        return NULL;
    }
    return decode_i64_text_f64_i64_i64_values(
        row[0].int64_value,
        row[1].data,
        row[1].len,
        row[2].float64_value,
        row[3].int64_value,
        row[4].int64_value);
}

static PyObject *decode_i64_text_f64_i64_i64_values(
    int64_t id_value,
    const uint8_t *text_data,
    size_t text_len,
    double float_value,
    int64_t int2_value,
    int64_t int3_value) {
    PyObject *tuple = PyTuple_New(5);
    if (tuple == NULL) {
        return NULL;
    }

    PyObject *id_obj = PyLong_FromLongLong(id_value);
    if (id_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 0, id_obj);

    PyObject *text_obj = decode_utf8_text_value(text_data, text_len);
    if (text_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 1, text_obj);

    PyObject *float_obj = PyFloat_FromDouble(float_value);
    if (float_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 2, float_obj);

    PyObject *int2_obj = PyLong_FromLongLong(int2_value);
    if (int2_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 3, int2_obj);

    PyObject *int3_obj = PyLong_FromLongLong(int3_value);
    if (int3_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 4, int3_obj);
    return tuple;
}

static PyObject *decode_i64_text_text_values(
    int64_t id_value,
    const uint8_t *text1_data,
    size_t text1_len,
    const uint8_t *text2_data,
    size_t text2_len) {
    PyObject *tuple = PyTuple_New(3);
    if (tuple == NULL) {
        return NULL;
    }

    PyObject *id_obj = PyLong_FromLongLong(id_value);
    if (id_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 0, id_obj);

    PyObject *text1_obj = decode_utf8_text_value(text1_data, text1_len);
    if (text1_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 1, text1_obj);

    PyObject *text2_obj = decode_utf8_text_value(text2_data, text2_len);
    if (text2_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 2, text2_obj);
    return tuple;
}

static PyObject *decode_i64_f64_text_values(
    int64_t id_value,
    double float_value,
    const uint8_t *text_data,
    size_t text_len) {
    PyObject *tuple = PyTuple_New(3);
    if (tuple == NULL) {
        return NULL;
    }

    PyObject *id_obj = PyLong_FromLongLong(id_value);
    if (id_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 0, id_obj);

    PyObject *float_obj = PyFloat_FromDouble(float_value);
    if (float_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 1, float_obj);

    PyObject *text_obj = decode_utf8_text_value(text_data, text_len);
    if (text_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 2, text_obj);
    return tuple;
}

static PyObject *decode_text_i64_f64_values(
    const uint8_t *text_data,
    size_t text_len,
    int64_t id_value,
    double float_value) {
    PyObject *tuple = PyTuple_New(3);
    if (tuple == NULL) {
        return NULL;
    }

    PyObject *text_obj = decode_utf8_text_value(text_data, text_len);
    if (text_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 0, text_obj);

    PyObject *id_obj = PyLong_FromLongLong(id_value);
    if (id_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 1, id_obj);

    PyObject *float_obj = PyFloat_FromDouble(float_value);
    if (float_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 2, float_obj);
    return tuple;
}

static PyObject *decode_i64_text_text_row(const ddb_value_view_t *row) {
    if (row[0].tag != DDB_VALUE_INT64 || row[1].tag != DDB_VALUE_TEXT ||
        row[2].tag != DDB_VALUE_TEXT) {
        PyErr_SetString(PyExc_ValueError, "row tags are not INT64/TEXT/TEXT");
        return NULL;
    }
    return decode_i64_text_text_values(
        row[0].int64_value,
        row[1].data,
        row[1].len,
        row[2].data,
        row[2].len);
}

static PyObject *decode_i64_f64_text_row(const ddb_value_view_t *row) {
    if (row[0].tag != DDB_VALUE_INT64 || row[1].tag != DDB_VALUE_FLOAT64 ||
        row[2].tag != DDB_VALUE_TEXT) {
        PyErr_SetString(PyExc_ValueError, "row tags are not INT64/FLOAT64/TEXT");
        return NULL;
    }
    return decode_i64_f64_text_values(
        row[0].int64_value,
        row[1].float64_value,
        row[2].data,
        row[2].len);
}

static PyObject *decode_text_i64_f64_row(const ddb_value_view_t *row) {
    if (row[0].tag != DDB_VALUE_TEXT || row[1].tag != DDB_VALUE_INT64 ||
        row[2].tag != DDB_VALUE_FLOAT64) {
        PyErr_SetString(PyExc_ValueError, "row tags are not TEXT/INT64/FLOAT64");
        return NULL;
    }
    return decode_text_i64_f64_values(
        row[0].data,
        row[0].len,
        row[1].int64_value,
        row[2].float64_value);
}

static PyObject *decode_i64_row(const ddb_value_view_t *row) {
    if (row[0].tag != DDB_VALUE_INT64) {
        PyErr_SetString(PyExc_ValueError, "row tag is not INT64");
        return NULL;
    }
    PyObject *tuple = PyTuple_New(1);
    if (tuple == NULL) {
        return NULL;
    }
    PyObject *value = PyLong_FromLongLong(row[0].int64_value);
    if (value == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 0, value);
    return tuple;
}

static PyObject *decode_i64_f64_text_text_i64_f64_row(const ddb_value_view_t *row) {
    if (row[0].tag != DDB_VALUE_INT64 || row[1].tag != DDB_VALUE_FLOAT64 ||
        row[2].tag != DDB_VALUE_TEXT || row[3].tag != DDB_VALUE_TEXT ||
        row[4].tag != DDB_VALUE_INT64 || row[5].tag != DDB_VALUE_FLOAT64) {
        PyErr_SetString(
            PyExc_ValueError,
            "row tags are not INT64/FLOAT64/TEXT/TEXT/INT64/FLOAT64");
        return NULL;
    }
    return decode_i64_f64_text_text_i64_f64_values(
        row[0].int64_value,
        row[1].float64_value,
        row[2].data,
        row[2].len,
        row[3].data,
        row[3].len,
        row[4].int64_value,
        row[5].float64_value);
}

static PyObject *decode_i64_text_text_text_text_i64_row(const ddb_value_view_t *row) {
    if (row[0].tag != DDB_VALUE_INT64 || row[1].tag != DDB_VALUE_TEXT ||
        row[2].tag != DDB_VALUE_TEXT || row[3].tag != DDB_VALUE_TEXT ||
        row[4].tag != DDB_VALUE_TEXT || row[5].tag != DDB_VALUE_INT64) {
        PyErr_SetString(
            PyExc_ValueError,
            "row tags are not INT64/TEXT/TEXT/TEXT/TEXT/INT64");
        return NULL;
    }
    return decode_i64_text_text_text_text_i64_values(
        row[0].int64_value,
        row[1].data,
        row[1].len,
        row[2].data,
        row[2].len,
        row[3].data,
        row[3].len,
        row[4].data,
        row[4].len,
        row[5].int64_value);
}

static PyObject *decode_i64_f64_text_text_i64_f64_values(
    int64_t id_value,
    double float1_value,
    const uint8_t *text1_data,
    size_t text1_len,
    const uint8_t *text2_data,
    size_t text2_len,
    int64_t int2_value,
    double float2_value) {
    PyObject *tuple = PyTuple_New(6);
    if (tuple == NULL) {
        return NULL;
    }

    PyObject *id_obj = PyLong_FromLongLong(id_value);
    if (id_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 0, id_obj);

    PyObject *float1_obj = PyFloat_FromDouble(float1_value);
    if (float1_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 1, float1_obj);

    PyObject *text1_obj = decode_utf8_text_value(text1_data, text1_len);
    if (text1_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 2, text1_obj);

    PyObject *text2_obj = decode_utf8_text_value(text2_data, text2_len);
    if (text2_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 3, text2_obj);

    PyObject *int2_obj = PyLong_FromLongLong(int2_value);
    if (int2_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 4, int2_obj);

    PyObject *float2_obj = PyFloat_FromDouble(float2_value);
    if (float2_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 5, float2_obj);
    return tuple;
}

static PyObject *decode_i64_text_text_text_text_i64_values(
    int64_t id_value,
    const uint8_t *text1_data,
    size_t text1_len,
    const uint8_t *text2_data,
    size_t text2_len,
    const uint8_t *text3_data,
    size_t text3_len,
    const uint8_t *text4_data,
    size_t text4_len,
    int64_t int2_value) {
    PyObject *tuple = PyTuple_New(6);
    if (tuple == NULL) {
        return NULL;
    }

    PyObject *id_obj = PyLong_FromLongLong(id_value);
    if (id_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 0, id_obj);

    PyObject *text1_obj = decode_utf8_text_value(text1_data, text1_len);
    if (text1_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 1, text1_obj);

    PyObject *text2_obj = decode_utf8_text_value(text2_data, text2_len);
    if (text2_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 2, text2_obj);

    PyObject *text3_obj = decode_utf8_text_value(text3_data, text3_len);
    if (text3_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 3, text3_obj);

    PyObject *text4_obj = decode_utf8_text_value(text4_data, text4_len);
    if (text4_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 4, text4_obj);

    PyObject *int2_obj = PyLong_FromLongLong(int2_value);
    if (int2_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 5, int2_obj);
    return tuple;
}

static PyObject *decode_uuid_text_i64_text_f64_nullable_f64_text_i64_text_row(
    const ddb_value_view_t *row) {
    if (row[0].tag != DDB_VALUE_UUID || row[1].tag != DDB_VALUE_TEXT ||
        row[2].tag != DDB_VALUE_INT64 || row[3].tag != DDB_VALUE_TEXT ||
        row[4].tag != DDB_VALUE_FLOAT64 ||
        (row[5].tag != DDB_VALUE_NULL && row[5].tag != DDB_VALUE_FLOAT64) ||
        row[6].tag != DDB_VALUE_TEXT || row[7].tag != DDB_VALUE_INT64 ||
        row[8].tag != DDB_VALUE_TEXT) {
        PyErr_SetString(
            PyExc_ValueError,
            "row tags are not UUID/TEXT/INT64/TEXT/FLOAT64/(NULL|FLOAT64)/TEXT/INT64/TEXT");
        return NULL;
    }

    PyObject *tuple = PyTuple_New(9);
    if (tuple == NULL) {
        return NULL;
    }

    PyObject *uuid_obj = PyBytes_FromStringAndSize((const char *)row[0].uuid_bytes, 16);
    if (uuid_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 0, uuid_obj);

    PyObject *title_obj = decode_utf8_text_value(row[1].data, row[1].len);
    if (title_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 1, title_obj);

    PyObject *release_year_obj = PyLong_FromLongLong(row[2].int64_value);
    if (release_year_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 2, release_year_obj);

    PyObject *synopsis_obj = decode_utf8_text_value(row[3].data, row[3].len);
    if (synopsis_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 3, synopsis_obj);

    PyObject *budget_obj = PyFloat_FromDouble(row[4].float64_value);
    if (budget_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 4, budget_obj);

    PyObject *box_office_obj = NULL;
    if (row[5].tag == DDB_VALUE_NULL) {
        box_office_obj = Py_None;
        Py_INCREF(Py_None);
    } else {
        box_office_obj = PyFloat_FromDouble(row[5].float64_value);
        if (box_office_obj == NULL) {
            Py_DECREF(tuple);
            return NULL;
        }
    }
    PyTuple_SET_ITEM(tuple, 5, box_office_obj);

    PyObject *mpaa_rating_obj = decode_utf8_text_value(row[6].data, row[6].len);
    if (mpaa_rating_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 6, mpaa_rating_obj);

    PyObject *runtime_minutes_obj = PyLong_FromLongLong(row[7].int64_value);
    if (runtime_minutes_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 7, runtime_minutes_obj);

    PyObject *added_at_obj = decode_utf8_text_value(row[8].data, row[8].len);
    if (added_at_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 8, added_at_obj);
    return tuple;
}

static PyObject *decode_known_fast_row(const ddb_value_view_t *row, size_t columns) {
    if (row == NULL) {
        PyErr_SetString(PyExc_RuntimeError, "row view pointer is null");
        return NULL;
    }
    if (columns == 1) {
        return decode_i64_row(row);
    }
    if (columns == 2) {
        if (row[0].tag == DDB_VALUE_INT64 && row[1].tag == DDB_VALUE_TEXT) {
            return decode_i64_text_row(row);
        }
        if (row[0].tag == DDB_VALUE_UUID && row[1].tag == DDB_VALUE_TEXT) {
            return decode_uuid_text_row(row);
        }
        if (row[0].tag == DDB_VALUE_INT64 && row[1].tag == DDB_VALUE_FLOAT64) {
            return decode_i64_f64_row(row);
        }
    }
    if (columns == 3) {
        if (row[0].tag == DDB_VALUE_INT64 && row[1].tag == DDB_VALUE_TEXT &&
            row[2].tag == DDB_VALUE_FLOAT64) {
            return decode_i64_text_f64_row(row);
        }
        if (row[0].tag == DDB_VALUE_INT64 && row[1].tag == DDB_VALUE_TEXT &&
            row[2].tag == DDB_VALUE_TEXT) {
            return decode_i64_text_text_row(row);
        }
        if (row[0].tag == DDB_VALUE_INT64 && row[1].tag == DDB_VALUE_FLOAT64 &&
            row[2].tag == DDB_VALUE_TEXT) {
            return decode_i64_f64_text_row(row);
        }
        if (row[0].tag == DDB_VALUE_TEXT && row[1].tag == DDB_VALUE_INT64 &&
            row[2].tag == DDB_VALUE_FLOAT64) {
            return decode_text_i64_f64_row(row);
        }
    }
    if (columns == 4) {
        if (row[0].tag == DDB_VALUE_INT64 && row[1].tag == DDB_VALUE_TEXT &&
            row[2].tag == DDB_VALUE_FLOAT64 && row[3].tag == DDB_VALUE_INT64) {
            return decode_i64_text_f64_i64_row(row);
        }
        if (row[0].tag == DDB_VALUE_INT64 && row[1].tag == DDB_VALUE_TEXT &&
            row[2].tag == DDB_VALUE_FLOAT64 && row[3].tag == DDB_VALUE_DATE) {
            return decode_i64_text_f64_date_row(row);
        }
    }
    if (columns == 5) {
        if (row[0].tag == DDB_VALUE_INT64 && row[1].tag == DDB_VALUE_TEXT &&
            row[2].tag == DDB_VALUE_FLOAT64 && row[3].tag == DDB_VALUE_INT64 &&
            row[4].tag == DDB_VALUE_INT64) {
            return decode_i64_text_f64_i64_i64_row(row);
        }
    }
    if (columns == 6) {
        if (row[0].tag == DDB_VALUE_INT64 && row[1].tag == DDB_VALUE_FLOAT64 &&
            row[2].tag == DDB_VALUE_TEXT && row[3].tag == DDB_VALUE_TEXT &&
            row[4].tag == DDB_VALUE_INT64 && row[5].tag == DDB_VALUE_FLOAT64) {
            return decode_i64_f64_text_text_i64_f64_row(row);
        }
        if (row[0].tag == DDB_VALUE_INT64 && row[1].tag == DDB_VALUE_TEXT &&
            row[2].tag == DDB_VALUE_TEXT && row[3].tag == DDB_VALUE_TEXT &&
            row[4].tag == DDB_VALUE_TEXT && row[5].tag == DDB_VALUE_INT64) {
            return decode_i64_text_text_text_text_i64_row(row);
        }
    }
    if (columns == 9) {
        if (row[0].tag == DDB_VALUE_UUID && row[1].tag == DDB_VALUE_TEXT &&
            row[2].tag == DDB_VALUE_INT64 && row[3].tag == DDB_VALUE_TEXT &&
            row[4].tag == DDB_VALUE_FLOAT64 &&
            (row[5].tag == DDB_VALUE_NULL || row[5].tag == DDB_VALUE_FLOAT64) &&
            row[6].tag == DDB_VALUE_TEXT && row[7].tag == DDB_VALUE_INT64 &&
            row[8].tag == DDB_VALUE_TEXT) {
            return decode_uuid_text_i64_text_f64_nullable_f64_text_i64_text_row(row);
        }
    }
    /* Unknown schemas are common in user applications; decode them with the
     * schema-agnostic path instead of forcing callers back into Python. */
    return decode_row_generic_values(row, columns);
}

static PyObject *decode_known_fast_matrix(
    const ddb_value_view_t *values,
    size_t row_count,
    size_t columns) {
    if (row_count == 0) {
        return PyList_New(0);
    }
    if (values == NULL) {
        PyErr_SetString(PyExc_ValueError, "matrix pointer is null");
        return NULL;
    }

    PyObject *rows = PyList_New((Py_ssize_t)row_count);
    if (rows == NULL) {
        return NULL;
    }
    for (size_t i = 0; i < row_count; i++) {
        const ddb_value_view_t *row = values + (i * columns);
        PyObject *tuple = decode_known_fast_row(row, columns);
        if (tuple == NULL) {
            Py_DECREF(rows);
            return NULL;
        }
        PyList_SET_ITEM(rows, (Py_ssize_t)i, tuple);
    }
    return rows;
}

static PyObject *decode_compact_i64_row(const ddb_compact_value_t *row) {
    if (row[0].tag != DDB_VALUE_INT64) {
        PyErr_SetString(PyExc_ValueError, "row tag is not INT64");
        return NULL;
    }
    PyObject *tuple = PyTuple_New(1);
    if (tuple == NULL) {
        return NULL;
    }
    PyObject *value = PyLong_FromLongLong(row[0].value.int64_value);
    if (value == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 0, value);
    return tuple;
}

static PyObject *decode_compact_uuid_text_row(const ddb_compact_value_t *row) {
    if (row[0].tag != DDB_VALUE_UUID || row[1].tag != DDB_VALUE_TEXT) {
        PyErr_SetString(PyExc_ValueError, "row tags are not UUID/TEXT");
        return NULL;
    }
    PyObject *tuple = PyTuple_New(2);
    if (tuple == NULL) {
        return NULL;
    }
    PyObject *uuid_obj = PyBytes_FromStringAndSize(
        (const char *)row[0].value.uuid_bytes, 16);
    if (uuid_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 0, uuid_obj);
    PyObject *text_obj = decode_utf8_text_value(
        row[1].value.bytes.data, row[1].value.bytes.len);
    if (text_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 1, text_obj);
    return tuple;
}

static PyObject *decode_compact_i64_text_row(const ddb_compact_value_t *row) {
    if (row[0].tag != DDB_VALUE_INT64 || row[1].tag != DDB_VALUE_TEXT) {
        PyErr_SetString(PyExc_ValueError, "row tags are not INT64/TEXT");
        return NULL;
    }
    PyObject *tuple = PyTuple_New(2);
    if (tuple == NULL) {
        return NULL;
    }
    PyObject *id_obj = PyLong_FromLongLong(row[0].value.int64_value);
    if (id_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 0, id_obj);
    PyObject *text_obj = decode_utf8_text_value(
        row[1].value.bytes.data, row[1].value.bytes.len);
    if (text_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 1, text_obj);
    return tuple;
}

static PyObject *decode_compact_i64_f64_row(const ddb_compact_value_t *row) {
    if (row[0].tag != DDB_VALUE_INT64 || row[1].tag != DDB_VALUE_FLOAT64) {
        PyErr_SetString(PyExc_ValueError, "row tags are not INT64/FLOAT64");
        return NULL;
    }
    PyObject *tuple = PyTuple_New(2);
    if (tuple == NULL) {
        return NULL;
    }
    PyObject *id_obj = PyLong_FromLongLong(row[0].value.int64_value);
    if (id_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 0, id_obj);
    PyObject *float_obj = PyFloat_FromDouble(row[1].value.float64_value);
    if (float_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 1, float_obj);
    return tuple;
}

static PyObject *decode_compact_i64_text_f64_row(const ddb_compact_value_t *row) {
    if (row[0].tag != DDB_VALUE_INT64 || row[1].tag != DDB_VALUE_TEXT ||
        row[2].tag != DDB_VALUE_FLOAT64) {
        PyErr_SetString(PyExc_ValueError, "row tags are not INT64/TEXT/FLOAT64");
        return NULL;
    }
    PyObject *tuple = PyTuple_New(3);
    if (tuple == NULL) {
        return NULL;
    }
    PyObject *id_obj = PyLong_FromLongLong(row[0].value.int64_value);
    if (id_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 0, id_obj);
    PyObject *text_obj = decode_utf8_text_value(
        row[1].value.bytes.data, row[1].value.bytes.len);
    if (text_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 1, text_obj);
    PyObject *float_obj = PyFloat_FromDouble(row[2].value.float64_value);
    if (float_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 2, float_obj);
    return tuple;
}

static PyObject *decode_compact_uuid_text_i64_f64_row(
    const ddb_compact_value_t *row) {
    if (row[0].tag != DDB_VALUE_UUID || row[1].tag != DDB_VALUE_TEXT ||
        row[2].tag != DDB_VALUE_INT64 || row[3].tag != DDB_VALUE_FLOAT64) {
        PyErr_SetString(
            PyExc_ValueError, "row tags are not UUID/TEXT/INT64/FLOAT64");
        return NULL;
    }
    PyObject *tuple = PyTuple_New(4);
    if (tuple == NULL) {
        return NULL;
    }
    PyObject *uuid_obj = PyBytes_FromStringAndSize(
        (const char *)row[0].value.uuid_bytes, 16);
    if (uuid_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 0, uuid_obj);
    PyObject *text_obj = decode_utf8_text_value(
        row[1].value.bytes.data, row[1].value.bytes.len);
    if (text_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 1, text_obj);
    PyObject *priority_obj = PyLong_FromLongLong(row[2].value.int64_value);
    if (priority_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 2, priority_obj);
    PyObject *score_obj = PyFloat_FromDouble(row[3].value.float64_value);
    if (score_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 3, score_obj);
    return tuple;
}

static PyObject *decode_compact_uuid_text_i64_text_f64_nullable_f64_text_i64_text_row(
    const ddb_compact_value_t *row) {
    if (row[0].tag != DDB_VALUE_UUID || row[1].tag != DDB_VALUE_TEXT ||
        row[2].tag != DDB_VALUE_INT64 || row[3].tag != DDB_VALUE_TEXT ||
        row[4].tag != DDB_VALUE_FLOAT64 ||
        (row[5].tag != DDB_VALUE_NULL && row[5].tag != DDB_VALUE_FLOAT64) ||
        row[6].tag != DDB_VALUE_TEXT || row[7].tag != DDB_VALUE_INT64 ||
        row[8].tag != DDB_VALUE_TEXT) {
        PyErr_SetString(
            PyExc_ValueError,
            "row tags are not UUID/TEXT/INT64/TEXT/FLOAT64/(NULL|FLOAT64)/TEXT/INT64/TEXT");
        return NULL;
    }
    PyObject *tuple = PyTuple_New(9);
    if (tuple == NULL) {
        return NULL;
    }
    PyObject *uuid_obj = PyBytes_FromStringAndSize(
        (const char *)row[0].value.uuid_bytes, 16);
    if (uuid_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 0, uuid_obj);
    PyObject *title_obj = decode_utf8_text_value(
        row[1].value.bytes.data, row[1].value.bytes.len);
    if (title_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 1, title_obj);
    PyObject *year_obj = PyLong_FromLongLong(row[2].value.int64_value);
    if (year_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 2, year_obj);
    PyObject *synopsis_obj = decode_utf8_text_value(
        row[3].value.bytes.data, row[3].value.bytes.len);
    if (synopsis_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 3, synopsis_obj);
    PyObject *budget_obj = PyFloat_FromDouble(row[4].value.float64_value);
    if (budget_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 4, budget_obj);
    PyObject *box_office_obj = NULL;
    if (row[5].tag == DDB_VALUE_NULL) {
        box_office_obj = Py_None;
        Py_INCREF(box_office_obj);
    } else {
        box_office_obj = PyFloat_FromDouble(row[5].value.float64_value);
        if (box_office_obj == NULL) {
            Py_DECREF(tuple);
            return NULL;
        }
    }
    PyTuple_SET_ITEM(tuple, 5, box_office_obj);
    PyObject *rating_obj = decode_utf8_text_value(
        row[6].value.bytes.data, row[6].value.bytes.len);
    if (rating_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 6, rating_obj);
    PyObject *runtime_obj = PyLong_FromLongLong(row[7].value.int64_value);
    if (runtime_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 7, runtime_obj);
    PyObject *added_at_obj = decode_utf8_text_value(
        row[8].value.bytes.data, row[8].value.bytes.len);
    if (added_at_obj == NULL) {
        Py_DECREF(tuple);
        return NULL;
    }
    PyTuple_SET_ITEM(tuple, 8, added_at_obj);
    return tuple;
}

static PyObject *decode_compact_value(const ddb_compact_value_t *value) {
    switch (value->tag) {
        case DDB_VALUE_NULL:
            Py_RETURN_NONE;
        case DDB_VALUE_INT64:
            return PyLong_FromLongLong(value->value.int64_value);
        case DDB_VALUE_FLOAT64:
            return PyFloat_FromDouble(value->value.float64_value);
        case DDB_VALUE_BOOL:
            return PyBool_FromLong(value->bool_value != 0);
        case DDB_VALUE_TEXT:
            return decode_utf8_text_value(
                value->value.bytes.data, value->value.bytes.len);
        case DDB_VALUE_BLOB:
        case DDB_VALUE_GEOMETRY:
        case DDB_VALUE_GEOGRAPHY:
            if (value->value.bytes.data == NULL || value->value.bytes.len == 0) {
                return PyBytes_FromStringAndSize("", 0);
            }
            return PyBytes_FromStringAndSize(
                (const char *)value->value.bytes.data,
                (Py_ssize_t)value->value.bytes.len);
        case DDB_VALUE_DECIMAL:
            return decode_decimal_value(
                value->value.int64_value, value->decimal_scale);
        case DDB_VALUE_UUID:
            return PyBytes_FromStringAndSize(
                (const char *)value->value.uuid_bytes, 16);
        case DDB_VALUE_TIMESTAMP_MICROS:
        case DDB_VALUE_TIMESTAMPTZ_MICROS:
            return decode_timestamp_micros_value(value->value.int64_value);
        case DDB_VALUE_DATE:
            return decode_date_days_value((int32_t)value->value.int64_value);
        case DDB_VALUE_TIME:
            return decode_time_micros_value(value->value.int64_value);
        default:
            PyErr_Format(
                PyExc_ValueError,
                "generic decoder does not support DecentDB value tag %u",
                (unsigned int)value->tag);
            return NULL;
    }
}

static PyObject *decode_compact_row_generic(
    const ddb_compact_value_t *row,
    size_t columns) {
    PyObject *tuple = PyTuple_New((Py_ssize_t)columns);
    if (tuple == NULL) {
        return NULL;
    }
    for (size_t column = 0; column < columns; column++) {
        PyObject *item = decode_compact_value(row + column);
        if (item == NULL) {
            Py_DECREF(tuple);
            return NULL;
        }
        PyTuple_SET_ITEM(tuple, (Py_ssize_t)column, item);
    }
    return tuple;
}

static PyObject *decode_compact_known_fast_row(
    const ddb_compact_value_t *row,
    size_t columns) {
    if (row == NULL) {
        PyErr_SetString(PyExc_RuntimeError, "row view pointer is null");
        return NULL;
    }
    if (columns == 1) {
        if (row[0].tag == DDB_VALUE_INT64) {
            return decode_compact_i64_row(row);
        }
        return decode_compact_row_generic(row, columns);
    }
    if (columns == 2) {
        if (row[0].tag == DDB_VALUE_INT64 && row[1].tag == DDB_VALUE_TEXT) {
            return decode_compact_i64_text_row(row);
        }
        if (row[0].tag == DDB_VALUE_UUID && row[1].tag == DDB_VALUE_TEXT) {
            return decode_compact_uuid_text_row(row);
        }
        if (row[0].tag == DDB_VALUE_INT64 && row[1].tag == DDB_VALUE_FLOAT64) {
            return decode_compact_i64_f64_row(row);
        }
        return decode_compact_row_generic(row, columns);
    }
    if (columns == 3) {
        if (row[0].tag == DDB_VALUE_INT64 && row[1].tag == DDB_VALUE_TEXT &&
            row[2].tag == DDB_VALUE_FLOAT64) {
            return decode_compact_i64_text_f64_row(row);
        }
        return decode_compact_row_generic(row, columns);
    }
    if (columns == 4) {
        if (row[0].tag == DDB_VALUE_UUID && row[1].tag == DDB_VALUE_TEXT &&
            row[2].tag == DDB_VALUE_INT64 && row[3].tag == DDB_VALUE_FLOAT64) {
            return decode_compact_uuid_text_i64_f64_row(row);
        }
        return decode_compact_row_generic(row, columns);
    }
    if (columns == 9) {
        if (row[0].tag == DDB_VALUE_UUID && row[1].tag == DDB_VALUE_TEXT &&
            row[2].tag == DDB_VALUE_INT64 && row[3].tag == DDB_VALUE_TEXT &&
            row[4].tag == DDB_VALUE_FLOAT64 &&
            (row[5].tag == DDB_VALUE_NULL || row[5].tag == DDB_VALUE_FLOAT64) &&
            row[6].tag == DDB_VALUE_TEXT && row[7].tag == DDB_VALUE_INT64 &&
            row[8].tag == DDB_VALUE_TEXT) {
            return decode_compact_uuid_text_i64_text_f64_nullable_f64_text_i64_text_row(row);
        }
        return decode_compact_row_generic(row, columns);
    }
    return decode_compact_row_generic(row, columns);
}

static PyObject *decode_compact_matrix_values(
    const ddb_compact_value_t *values,
    size_t row_count,
    size_t columns) {
    if (row_count == 0) {
        return PyList_New(0);
    }
    if (values == NULL) {
        PyErr_SetString(PyExc_ValueError, "matrix pointer is null");
        return NULL;
    }
    PyObject *rows = PyList_New((Py_ssize_t)row_count);
    if (rows == NULL) {
        return NULL;
    }
    for (size_t row = 0; row < row_count; row++) {
        PyObject *tuple = decode_compact_known_fast_row(
            values + row * columns, columns);
        if (tuple == NULL) {
            Py_DECREF(rows);
            return NULL;
        }
        PyList_SET_ITEM(rows, (Py_ssize_t)row, tuple);
    }
    return rows;
}

static int parse_row_i64_text_f64(
    PyObject *row,
    int64_t *out_id,
    const char **out_text_ptr,
    size_t *out_text_len,
    double *out_float) {
    PyObject *id_obj = NULL;
    PyObject *text_obj = NULL;
    PyObject *float_obj = NULL;
    PyObject *row_fast = NULL;

    if (PyTuple_CheckExact(row)) {
        if (PyTuple_GET_SIZE(row) != 3) {
            PyErr_SetString(PyExc_ValueError, "each row must contain 3 values");
            return -1;
        }
        id_obj = PyTuple_GET_ITEM(row, 0);
        text_obj = PyTuple_GET_ITEM(row, 1);
        float_obj = PyTuple_GET_ITEM(row, 2);
    } else if (PyList_CheckExact(row)) {
        if (PyList_GET_SIZE(row) != 3) {
            PyErr_SetString(PyExc_ValueError, "each row must contain 3 values");
            return -1;
        }
        id_obj = PyList_GET_ITEM(row, 0);
        text_obj = PyList_GET_ITEM(row, 1);
        float_obj = PyList_GET_ITEM(row, 2);
    } else {
        row_fast = PySequence_Fast(row, "each row must be a sequence");
        if (row_fast == NULL) {
            return -1;
        }
        if (PySequence_Fast_GET_SIZE(row_fast) != 3) {
            Py_DECREF(row_fast);
            PyErr_SetString(PyExc_ValueError, "each row must contain 3 values");
            return -1;
        }
        id_obj = PySequence_Fast_GET_ITEM(row_fast, 0);
        text_obj = PySequence_Fast_GET_ITEM(row_fast, 1);
        float_obj = PySequence_Fast_GET_ITEM(row_fast, 2);
    }

    *out_id = PyLong_AsLongLong(id_obj);
    if (PyErr_Occurred()) {
        Py_XDECREF(row_fast);
        return -1;
    }

    Py_ssize_t text_len = 0;
    const char *text_ptr = PyUnicode_AsUTF8AndSize(text_obj, &text_len);
    if (text_ptr == NULL) {
        Py_XDECREF(row_fast);
        return -1;
    }
    *out_text_ptr = text_ptr;
    *out_text_len = (size_t)text_len;

    *out_float = PyFloat_AsDouble(float_obj);
    if (PyErr_Occurred()) {
        Py_XDECREF(row_fast);
        return -1;
    }

    Py_XDECREF(row_fast);
    return 0;
}

static int parse_row_i64(PyObject *row, int64_t *out_id) {
    PyObject *id_obj = NULL;
    PyObject *row_fast = NULL;

    if (PyTuple_CheckExact(row)) {
        if (PyTuple_GET_SIZE(row) != 1) {
            PyErr_SetString(PyExc_ValueError, "each row must contain 1 value");
            return -1;
        }
        id_obj = PyTuple_GET_ITEM(row, 0);
    } else if (PyList_CheckExact(row)) {
        if (PyList_GET_SIZE(row) != 1) {
            PyErr_SetString(PyExc_ValueError, "each row must contain 1 value");
            return -1;
        }
        id_obj = PyList_GET_ITEM(row, 0);
    } else {
        row_fast = PySequence_Fast(row, "each row must be a sequence");
        if (row_fast == NULL) {
            return -1;
        }
        if (PySequence_Fast_GET_SIZE(row_fast) != 1) {
            Py_DECREF(row_fast);
            PyErr_SetString(PyExc_ValueError, "each row must contain 1 value");
            return -1;
        }
        id_obj = PySequence_Fast_GET_ITEM(row_fast, 0);
    }

    *out_id = PyLong_AsLongLong(id_obj);
    Py_XDECREF(row_fast);
    if (PyErr_Occurred()) {
        return -1;
    }
    return 0;
}

static int execute_typed_row(
    ddb_stmt_t *stmt,
    PyObject *row,
    const char *signature,
    Py_ssize_t signature_len,
    uint64_t *out_affected) {
    ddb_status_t code = ddb_stmt_reset(stmt);
    if (code != DDB_OK) {
        raise_decentdb_error(code, "ddb_stmt_reset");
        return -1;
    }

    PyObject *row_fast = PySequence_Fast(row, "each row must be a sequence");
    if (row_fast == NULL) {
        return -1;
    }
    if (PySequence_Fast_GET_SIZE(row_fast) != signature_len) {
        Py_DECREF(row_fast);
        PyErr_Format(
            PyExc_ValueError,
            "each row must contain %zd values",
            signature_len);
        return -1;
    }

    for (Py_ssize_t i = 0; i < signature_len; i++) {
        PyObject *value = PySequence_Fast_GET_ITEM(row_fast, i);
        switch (signature[i]) {
            case 'i': {
                int64_t int_value = (int64_t)PyLong_AsLongLong(value);
                if (PyErr_Occurred()) {
                    Py_DECREF(row_fast);
                    return -1;
                }
                code = ddb_stmt_bind_int64(stmt, (size_t)(i + 1), int_value);
                if (code != DDB_OK) {
                    Py_DECREF(row_fast);
                    raise_decentdb_error(code, "ddb_stmt_bind_int64");
                    return -1;
                }
                break;
            }
            case 'f': {
                double float_value = PyFloat_AsDouble(value);
                if (PyErr_Occurred()) {
                    Py_DECREF(row_fast);
                    return -1;
                }
                code = ddb_stmt_bind_float64(stmt, (size_t)(i + 1), float_value);
                if (code != DDB_OK) {
                    Py_DECREF(row_fast);
                    raise_decentdb_error(code, "ddb_stmt_bind_float64");
                    return -1;
                }
                break;
            }
            case 't': {
                Py_ssize_t text_len = 0;
                const char *text_ptr = PyUnicode_AsUTF8AndSize(value, &text_len);
                if (text_ptr == NULL) {
                    Py_DECREF(row_fast);
                    return -1;
                }
                code = ddb_stmt_bind_text(stmt, (size_t)(i + 1), text_ptr, (size_t)text_len);
                if (code != DDB_OK) {
                    Py_DECREF(row_fast);
                    raise_decentdb_error(code, "ddb_stmt_bind_text");
                    return -1;
                }
                break;
            }
            default:
                Py_DECREF(row_fast);
                PyErr_Format(
                    PyExc_ValueError,
                    "unsupported signature character '%c'",
                    signature[i]);
                return -1;
        }
    }

    uint8_t has_row = 0;
    Py_BEGIN_ALLOW_THREADS
    code = ddb_stmt_step(stmt, &has_row);
    Py_END_ALLOW_THREADS
    if (code != DDB_OK) {
        Py_DECREF(row_fast);
        raise_decentdb_error(code, "ddb_stmt_step");
        return -1;
    }
    code = ddb_stmt_affected_rows(stmt, out_affected);
    if (code != DDB_OK) {
        Py_DECREF(row_fast);
        raise_decentdb_error(code, "ddb_stmt_affected_rows");
        return -1;
    }
    Py_DECREF(row_fast);
    return 0;
}

static PyObject *raise_decentdb_error(ddb_status_t code, const char *context) {
    const char *msg = ddb_last_error_message();
    if (msg != NULL && msg[0] != '\0') {
        PyErr_Format(
            PyExc_RuntimeError,
            "DecentDB error %u in %s: %s",
            (unsigned int)code,
            context,
            msg);
    } else {
        PyErr_Format(
            PyExc_RuntimeError,
            "DecentDB error %u in %s",
            (unsigned int)code,
            context);
    }
    return NULL;
}

static PyObject *decode_row_i64_text_f64(PyObject *self, PyObject *args) {
    unsigned long long addr = 0;
    if (!PyArg_ParseTuple(args, "K", &addr)) {
        return NULL;
    }
    if (addr == 0) {
        PyErr_SetString(PyExc_ValueError, "row pointer is null");
        return NULL;
    }
    const ddb_value_view_t *row = (const ddb_value_view_t *)(uintptr_t)addr;
    return decode_i64_text_f64_row(row);
}

static PyObject *decode_row_i64_text(PyObject *self, PyObject *args) {
    unsigned long long addr = 0;
    if (!PyArg_ParseTuple(args, "K", &addr)) {
        return NULL;
    }
    if (addr == 0) {
        PyErr_SetString(PyExc_ValueError, "row pointer is null");
        return NULL;
    }
    const ddb_value_view_t *row = (const ddb_value_view_t *)(uintptr_t)addr;
    return decode_i64_text_row(row);
}

static PyObject *decode_row_i64_f64(PyObject *self, PyObject *args) {
    unsigned long long addr = 0;
    if (!PyArg_ParseTuple(args, "K", &addr)) {
        return NULL;
    }
    if (addr == 0) {
        PyErr_SetString(PyExc_ValueError, "row pointer is null");
        return NULL;
    }
    const ddb_value_view_t *row = (const ddb_value_view_t *)(uintptr_t)addr;
    return decode_i64_f64_row(row);
}

static PyObject *decode_matrix_i64_text_f64(PyObject *self, PyObject *args) {
    unsigned long long addr = 0;
    Py_ssize_t row_count = 0;
    if (!PyArg_ParseTuple(args, "Kn", &addr, &row_count)) {
        return NULL;
    }
    if (row_count < 0) {
        PyErr_SetString(PyExc_ValueError, "row_count must be non-negative");
        return NULL;
    }
    if (row_count == 0) {
        return PyList_New(0);
    }
    if (addr == 0) {
        PyErr_SetString(PyExc_ValueError, "matrix pointer is null");
        return NULL;
    }

    const ddb_value_view_t *values = (const ddb_value_view_t *)(uintptr_t)addr;
    PyObject *rows = PyList_New(row_count);
    if (rows == NULL) {
        return NULL;
    }

    for (Py_ssize_t i = 0; i < row_count; i++) {
        const ddb_value_view_t *row = values + (i * 3);
        PyObject *tuple = decode_i64_text_f64_row(row);
        if (tuple == NULL) {
            Py_DECREF(rows);
            return NULL;
        }
        PyList_SET_ITEM(rows, i, tuple);
    }
    return rows;
}

static PyObject *decode_matrix_i64_text(PyObject *self, PyObject *args) {
    unsigned long long addr = 0;
    Py_ssize_t row_count = 0;
    if (!PyArg_ParseTuple(args, "Kn", &addr, &row_count)) {
        return NULL;
    }
    if (row_count < 0) {
        PyErr_SetString(PyExc_ValueError, "row_count must be non-negative");
        return NULL;
    }
    if (row_count == 0) {
        return PyList_New(0);
    }
    if (addr == 0) {
        PyErr_SetString(PyExc_ValueError, "matrix pointer is null");
        return NULL;
    }

    const ddb_value_view_t *values = (const ddb_value_view_t *)(uintptr_t)addr;
    PyObject *rows = PyList_New(row_count);
    if (rows == NULL) {
        return NULL;
    }

    for (Py_ssize_t i = 0; i < row_count; i++) {
        const ddb_value_view_t *row = values + (i * 2);
        PyObject *tuple = decode_known_fast_row(row, 2);
        if (tuple == NULL) {
            Py_DECREF(rows);
            return NULL;
        }
        PyList_SET_ITEM(rows, i, tuple);
    }
    return rows;
}

static PyObject *decode_matrix_i64_f64(PyObject *self, PyObject *args) {
    unsigned long long addr = 0;
    Py_ssize_t row_count = 0;
    if (!PyArg_ParseTuple(args, "Kn", &addr, &row_count)) {
        return NULL;
    }
    if (row_count < 0) {
        PyErr_SetString(PyExc_ValueError, "row_count must be non-negative");
        return NULL;
    }
    if (row_count == 0) {
        return PyList_New(0);
    }
    if (addr == 0) {
        PyErr_SetString(PyExc_ValueError, "matrix pointer is null");
        return NULL;
    }

    const ddb_value_view_t *values = (const ddb_value_view_t *)(uintptr_t)addr;
    PyObject *rows = PyList_New(row_count);
    if (rows == NULL) {
        return NULL;
    }

    for (Py_ssize_t i = 0; i < row_count; i++) {
        const ddb_value_view_t *row = values + (i * 2);
        PyObject *tuple = decode_known_fast_row(row, 2);
        if (tuple == NULL) {
            Py_DECREF(rows);
            return NULL;
        }
        PyList_SET_ITEM(rows, i, tuple);
    }
    return rows;
}

static PyObject *decode_matrix_i64_text_f64_date(PyObject *self, PyObject *args) {
    unsigned long long addr = 0;
    Py_ssize_t row_count = 0;
    if (!PyArg_ParseTuple(args, "Kn", &addr, &row_count)) {
        return NULL;
    }
    if (row_count < 0) {
        PyErr_SetString(PyExc_ValueError, "row_count must be non-negative");
        return NULL;
    }
    if (row_count == 0) {
        return PyList_New(0);
    }
    if (addr == 0) {
        PyErr_SetString(PyExc_ValueError, "matrix pointer is null");
        return NULL;
    }

    const ddb_value_view_t *values = (const ddb_value_view_t *)(uintptr_t)addr;
    PyObject *rows = PyList_New(row_count);
    if (rows == NULL) {
        return NULL;
    }

    for (Py_ssize_t i = 0; i < row_count; i++) {
        const ddb_value_view_t *row = values + (i * 4);
        PyObject *tuple = decode_i64_text_f64_date_row(row);
        if (tuple == NULL) {
            Py_DECREF(rows);
            return NULL;
        }
        PyList_SET_ITEM(rows, i, tuple);
    }
    return rows;
}

static PyObject *decode_matrix_i64_text_f64_i64_i64(PyObject *self, PyObject *args) {
    unsigned long long addr = 0;
    Py_ssize_t row_count = 0;
    if (!PyArg_ParseTuple(args, "Kn", &addr, &row_count)) {
        return NULL;
    }
    if (row_count < 0) {
        PyErr_SetString(PyExc_ValueError, "row_count must be non-negative");
        return NULL;
    }
    if (row_count == 0) {
        return PyList_New(0);
    }
    if (addr == 0) {
        PyErr_SetString(PyExc_ValueError, "matrix pointer is null");
        return NULL;
    }

    const ddb_value_view_t *values = (const ddb_value_view_t *)(uintptr_t)addr;
    PyObject *rows = PyList_New(row_count);
    if (rows == NULL) {
        return NULL;
    }

    for (Py_ssize_t i = 0; i < row_count; i++) {
        const ddb_value_view_t *row = values + (i * 5);
        PyObject *tuple = decode_i64_text_f64_i64_i64_row(row);
        if (tuple == NULL) {
            Py_DECREF(rows);
            return NULL;
        }
        PyList_SET_ITEM(rows, i, tuple);
    }
    return rows;
}

static PyObject *decode_row_i64_text_text(PyObject *self, PyObject *args) {
    unsigned long long addr = 0;
    if (!PyArg_ParseTuple(args, "K", &addr)) {
        return NULL;
    }
    if (addr == 0) {
        PyErr_SetString(PyExc_ValueError, "row pointer is null");
        return NULL;
    }
    const ddb_value_view_t *row = (const ddb_value_view_t *)(uintptr_t)addr;
    return decode_i64_text_text_row(row);
}

static PyObject *decode_matrix_i64_text_text(PyObject *self, PyObject *args) {
    unsigned long long addr = 0;
    Py_ssize_t row_count = 0;
    if (!PyArg_ParseTuple(args, "Kn", &addr, &row_count)) {
        return NULL;
    }
    if (row_count < 0) {
        PyErr_SetString(PyExc_ValueError, "row_count must be non-negative");
        return NULL;
    }
    if (row_count == 0) {
        return PyList_New(0);
    }
    if (addr == 0) {
        PyErr_SetString(PyExc_ValueError, "matrix pointer is null");
        return NULL;
    }

    const ddb_value_view_t *values = (const ddb_value_view_t *)(uintptr_t)addr;
    PyObject *rows = PyList_New(row_count);
    if (rows == NULL) {
        return NULL;
    }

    for (Py_ssize_t i = 0; i < row_count; i++) {
        const ddb_value_view_t *row = values + (i * 3);
        PyObject *tuple = decode_i64_text_text_row(row);
        if (tuple == NULL) {
            Py_DECREF(rows);
            return NULL;
        }
        PyList_SET_ITEM(rows, i, tuple);
    }
    return rows;
}

static PyObject *decode_row_i64_f64_text(PyObject *self, PyObject *args) {
    unsigned long long addr = 0;
    if (!PyArg_ParseTuple(args, "K", &addr)) {
        return NULL;
    }
    if (addr == 0) {
        PyErr_SetString(PyExc_ValueError, "row pointer is null");
        return NULL;
    }
    const ddb_value_view_t *row = (const ddb_value_view_t *)(uintptr_t)addr;
    return decode_i64_f64_text_row(row);
}

static PyObject *decode_matrix_i64_f64_text(PyObject *self, PyObject *args) {
    unsigned long long addr = 0;
    Py_ssize_t row_count = 0;
    if (!PyArg_ParseTuple(args, "Kn", &addr, &row_count)) {
        return NULL;
    }
    if (row_count < 0) {
        PyErr_SetString(PyExc_ValueError, "row_count must be non-negative");
        return NULL;
    }
    if (row_count == 0) {
        return PyList_New(0);
    }
    if (addr == 0) {
        PyErr_SetString(PyExc_ValueError, "matrix pointer is null");
        return NULL;
    }

    const ddb_value_view_t *values = (const ddb_value_view_t *)(uintptr_t)addr;
    PyObject *rows = PyList_New(row_count);
    if (rows == NULL) {
        return NULL;
    }

    for (Py_ssize_t i = 0; i < row_count; i++) {
        const ddb_value_view_t *row = values + (i * 3);
        PyObject *tuple = decode_i64_f64_text_row(row);
        if (tuple == NULL) {
            Py_DECREF(rows);
            return NULL;
        }
        PyList_SET_ITEM(rows, i, tuple);
    }
    return rows;
}

static PyObject *decode_row_text_i64_f64(PyObject *self, PyObject *args) {
    unsigned long long addr = 0;
    if (!PyArg_ParseTuple(args, "K", &addr)) {
        return NULL;
    }
    if (addr == 0) {
        PyErr_SetString(PyExc_ValueError, "row pointer is null");
        return NULL;
    }
    const ddb_value_view_t *row = (const ddb_value_view_t *)(uintptr_t)addr;
    return decode_text_i64_f64_row(row);
}

static PyObject *decode_matrix_text_i64_f64(PyObject *self, PyObject *args) {
    unsigned long long addr = 0;
    Py_ssize_t row_count = 0;
    if (!PyArg_ParseTuple(args, "Kn", &addr, &row_count)) {
        return NULL;
    }
    if (row_count < 0) {
        PyErr_SetString(PyExc_ValueError, "row_count must be non-negative");
        return NULL;
    }
    if (row_count == 0) {
        return PyList_New(0);
    }
    if (addr == 0) {
        PyErr_SetString(PyExc_ValueError, "matrix pointer is null");
        return NULL;
    }

    const ddb_value_view_t *values = (const ddb_value_view_t *)(uintptr_t)addr;
    PyObject *rows = PyList_New(row_count);
    if (rows == NULL) {
        return NULL;
    }

    for (Py_ssize_t i = 0; i < row_count; i++) {
        const ddb_value_view_t *row = values + (i * 3);
        PyObject *tuple = decode_text_i64_f64_row(row);
        if (tuple == NULL) {
            Py_DECREF(rows);
            return NULL;
        }
        PyList_SET_ITEM(rows, i, tuple);
    }
    return rows;
}

static PyObject *decode_row_i64(PyObject *self, PyObject *args) {
    unsigned long long addr = 0;
    if (!PyArg_ParseTuple(args, "K", &addr)) {
        return NULL;
    }
    if (addr == 0) {
        PyErr_SetString(PyExc_ValueError, "row pointer is null");
        return NULL;
    }
    const ddb_value_view_t *row = (const ddb_value_view_t *)(uintptr_t)addr;
    return decode_i64_row(row);
}

static PyObject *decode_matrix_i64(PyObject *self, PyObject *args) {
    unsigned long long addr = 0;
    Py_ssize_t row_count = 0;
    if (!PyArg_ParseTuple(args, "Kn", &addr, &row_count)) {
        return NULL;
    }
    if (row_count < 0) {
        PyErr_SetString(PyExc_ValueError, "row_count must be non-negative");
        return NULL;
    }
    if (row_count == 0) {
        return PyList_New(0);
    }
    if (addr == 0) {
        PyErr_SetString(PyExc_ValueError, "matrix pointer is null");
        return NULL;
    }

    const ddb_value_view_t *values = (const ddb_value_view_t *)(uintptr_t)addr;
    PyObject *rows = PyList_New(row_count);
    if (rows == NULL) {
        return NULL;
    }
    for (Py_ssize_t i = 0; i < row_count; i++) {
        const ddb_value_view_t *row = values + i;
        PyObject *tuple = decode_i64_row(row);
        if (tuple == NULL) {
            Py_DECREF(rows);
            return NULL;
        }
        PyList_SET_ITEM(rows, i, tuple);
    }
    return rows;
}

static PyObject *decode_row_i64_f64_text_text_i64_f64(PyObject *self, PyObject *args) {
    unsigned long long addr = 0;
    if (!PyArg_ParseTuple(args, "K", &addr)) {
        return NULL;
    }
    if (addr == 0) {
        PyErr_SetString(PyExc_ValueError, "row pointer is null");
        return NULL;
    }
    const ddb_value_view_t *row = (const ddb_value_view_t *)(uintptr_t)addr;
    return decode_i64_f64_text_text_i64_f64_row(row);
}

static PyObject *decode_matrix_i64_f64_text_text_i64_f64(PyObject *self, PyObject *args) {
    unsigned long long addr = 0;
    Py_ssize_t row_count = 0;
    if (!PyArg_ParseTuple(args, "Kn", &addr, &row_count)) {
        return NULL;
    }
    if (row_count < 0) {
        PyErr_SetString(PyExc_ValueError, "row_count must be non-negative");
        return NULL;
    }
    if (row_count == 0) {
        return PyList_New(0);
    }
    if (addr == 0) {
        PyErr_SetString(PyExc_ValueError, "matrix pointer is null");
        return NULL;
    }

    const ddb_value_view_t *values = (const ddb_value_view_t *)(uintptr_t)addr;
    PyObject *rows = PyList_New(row_count);
    if (rows == NULL) {
        return NULL;
    }
    for (Py_ssize_t i = 0; i < row_count; i++) {
        const ddb_value_view_t *row = values + (i * 6);
        PyObject *tuple = decode_i64_f64_text_text_i64_f64_row(row);
        if (tuple == NULL) {
            Py_DECREF(rows);
            return NULL;
        }
        PyList_SET_ITEM(rows, i, tuple);
    }
    return rows;
}

static PyObject *decode_row_i64_text_text_text_text_i64(PyObject *self, PyObject *args) {
    unsigned long long addr = 0;
    if (!PyArg_ParseTuple(args, "K", &addr)) {
        return NULL;
    }
    if (addr == 0) {
        PyErr_SetString(PyExc_ValueError, "row pointer is null");
        return NULL;
    }
    const ddb_value_view_t *row = (const ddb_value_view_t *)(uintptr_t)addr;
    return decode_i64_text_text_text_text_i64_row(row);
}

static PyObject *decode_matrix_i64_text_text_text_text_i64(PyObject *self, PyObject *args) {
    unsigned long long addr = 0;
    Py_ssize_t row_count = 0;
    if (!PyArg_ParseTuple(args, "Kn", &addr, &row_count)) {
        return NULL;
    }
    if (row_count < 0) {
        PyErr_SetString(PyExc_ValueError, "row_count must be non-negative");
        return NULL;
    }
    if (row_count == 0) {
        return PyList_New(0);
    }
    if (addr == 0) {
        PyErr_SetString(PyExc_ValueError, "matrix pointer is null");
        return NULL;
    }

    const ddb_value_view_t *values = (const ddb_value_view_t *)(uintptr_t)addr;
    PyObject *rows = PyList_New(row_count);
    if (rows == NULL) {
        return NULL;
    }
    for (Py_ssize_t i = 0; i < row_count; i++) {
        const ddb_value_view_t *row = values + (i * 6);
        PyObject *tuple = decode_i64_text_text_text_text_i64_row(row);
        if (tuple == NULL) {
            Py_DECREF(rows);
            return NULL;
        }
        PyList_SET_ITEM(rows, i, tuple);
    }
    return rows;
}

static PyObject *execute_batch_i64_text_f64(PyObject *self, PyObject *args) {
    unsigned long long stmt_addr = 0;
    PyObject *rows_obj = NULL;
    if (!PyArg_ParseTuple(args, "KO", &stmt_addr, &rows_obj)) {
        return NULL;
    }
    if (stmt_addr == 0) {
        PyErr_SetString(PyExc_ValueError, "statement pointer is null");
        return NULL;
    }

    PyObject *rows = PySequence_Fast(rows_obj, "rows must be a sequence");
    if (rows == NULL) {
        return NULL;
    }
    Py_ssize_t row_count = PySequence_Fast_GET_SIZE(rows);

    int64_t *ids = NULL;
    const char **text_ptrs = NULL;
    size_t *text_lens = NULL;
    double *floats = NULL;
    if (row_count > 0) {
        ids = PyMem_Malloc((size_t)row_count * sizeof(int64_t));
        text_ptrs = PyMem_Malloc((size_t)row_count * sizeof(const char *));
        text_lens = PyMem_Malloc((size_t)row_count * sizeof(size_t));
        floats = PyMem_Malloc((size_t)row_count * sizeof(double));
        if (ids == NULL || text_ptrs == NULL || text_lens == NULL || floats == NULL) {
            Py_DECREF(rows);
            PyMem_Free(ids);
            PyMem_Free(text_ptrs);
            PyMem_Free(text_lens);
            PyMem_Free(floats);
            return PyErr_NoMemory();
        }
    }

    for (Py_ssize_t i = 0; i < row_count; i++) {
        PyObject *row = PySequence_Fast_GET_ITEM(rows, i);
        if (parse_row_i64_text_f64(
                row,
                &ids[i],
                &text_ptrs[i],
                &text_lens[i],
                &floats[i]) != 0) {
            Py_DECREF(rows);
            PyMem_Free(ids);
            PyMem_Free(text_ptrs);
            PyMem_Free(text_lens);
            PyMem_Free(floats);
            return NULL;
        }
    }

    uint64_t affected = 0;
    ddb_status_t code = ddb_stmt_execute_batch_i64_text_f64(
        (ddb_stmt_t *)(uintptr_t)stmt_addr,
        (size_t)row_count,
        ids,
        text_ptrs,
        text_lens,
        floats,
        &affected);

    Py_DECREF(rows);
    PyMem_Free(ids);
    PyMem_Free(text_ptrs);
    PyMem_Free(text_lens);
    PyMem_Free(floats);

    if (code != DDB_OK) {
        return raise_decentdb_error(code, "ddb_stmt_execute_batch_i64_text_f64");
    }
    return PyLong_FromUnsignedLongLong(affected);
}

static PyObject *execute_batch_i64(PyObject *self, PyObject *args) {
    unsigned long long stmt_addr = 0;
    PyObject *rows_obj = NULL;
    if (!PyArg_ParseTuple(args, "KO", &stmt_addr, &rows_obj)) {
        return NULL;
    }
    if (stmt_addr == 0) {
        PyErr_SetString(PyExc_ValueError, "statement pointer is null");
        return NULL;
    }

    PyObject *rows = PySequence_Fast(rows_obj, "rows must be a sequence");
    if (rows == NULL) {
        return NULL;
    }
    Py_ssize_t row_count = PySequence_Fast_GET_SIZE(rows);

    int64_t *ids = NULL;
    if (row_count > 0) {
        ids = PyMem_Malloc((size_t)row_count * sizeof(int64_t));
        if (ids == NULL) {
            Py_DECREF(rows);
            return PyErr_NoMemory();
        }
    }

    for (Py_ssize_t i = 0; i < row_count; i++) {
        PyObject *row = PySequence_Fast_GET_ITEM(rows, i);
        if (parse_row_i64(row, &ids[i]) != 0) {
            Py_DECREF(rows);
            PyMem_Free(ids);
            return NULL;
        }
    }

    uint64_t affected = 0;
    ddb_status_t code = ddb_stmt_execute_batch_i64(
        (ddb_stmt_t *)(uintptr_t)stmt_addr,
        (size_t)row_count,
        ids,
        &affected);

    Py_DECREF(rows);
    PyMem_Free(ids);

    if (code != DDB_OK) {
        return raise_decentdb_error(code, "ddb_stmt_execute_batch_i64");
    }
    return PyLong_FromUnsignedLongLong(affected);
}

static PyObject *execute_batch_i64_text_f64_iter(PyObject *self, PyObject *args) {
    unsigned long long stmt_addr = 0;
    PyObject *first_row = NULL;
    PyObject *rows_iterable = NULL;
    Py_ssize_t batch_size = 8192;
    if (!PyArg_ParseTuple(args, "KOO|n", &stmt_addr, &first_row, &rows_iterable, &batch_size)) {
        return NULL;
    }
    if (stmt_addr == 0) {
        PyErr_SetString(PyExc_ValueError, "statement pointer is null");
        return NULL;
    }
    if (batch_size <= 0) {
        batch_size = 8192;
    }

    PyObject *iterator = PyObject_GetIter(rows_iterable);
    if (iterator == NULL) {
        return NULL;
    }

    const size_t cap = (size_t)batch_size;
    int64_t *ids = PyMem_Malloc(cap * sizeof(int64_t));
    const char **text_ptrs = PyMem_Malloc(cap * sizeof(const char *));
    size_t *text_lens = PyMem_Malloc(cap * sizeof(size_t));
    double *floats = PyMem_Malloc(cap * sizeof(double));
    PyObject **keepalive = PyMem_Malloc(cap * sizeof(PyObject *));
    if (ids == NULL || text_ptrs == NULL || text_lens == NULL || floats == NULL ||
        keepalive == NULL) {
        Py_DECREF(iterator);
        PyMem_Free(ids);
        PyMem_Free(text_ptrs);
        PyMem_Free(text_lens);
        PyMem_Free(floats);
        PyMem_Free(keepalive);
        return PyErr_NoMemory();
    }

    size_t in_batch = 0;
    uint64_t total_affected = 0;

    if (parse_row_i64_text_f64(first_row, &ids[0], &text_ptrs[0], &text_lens[0], &floats[0]) !=
        0) {
        Py_DECREF(iterator);
        PyMem_Free(ids);
        PyMem_Free(text_ptrs);
        PyMem_Free(text_lens);
        PyMem_Free(floats);
        PyMem_Free(keepalive);
        return NULL;
    }
    Py_INCREF(first_row);
    keepalive[0] = first_row;
    in_batch = 1;

    PyObject *row = NULL;
    while ((row = PyIter_Next(iterator)) != NULL) {
        if (parse_row_i64_text_f64(
                row,
                &ids[in_batch],
                &text_ptrs[in_batch],
                &text_lens[in_batch],
                &floats[in_batch]) != 0) {
            Py_DECREF(row);
            goto execute_batch_i64_text_f64_iter_error;
        }

        keepalive[in_batch] = row;
        in_batch += 1;
        if (in_batch == cap) {
            uint64_t affected = 0;
            ddb_status_t code = ddb_stmt_execute_batch_i64_text_f64(
                (ddb_stmt_t *)(uintptr_t)stmt_addr,
                in_batch,
                ids,
                text_ptrs,
                text_lens,
                floats,
                &affected);
            if (code != DDB_OK) {
                raise_decentdb_error(code, "ddb_stmt_execute_batch_i64_text_f64");
                goto execute_batch_i64_text_f64_iter_error;
            }
            total_affected += affected;
            for (size_t i = 0; i < in_batch; i++) {
                Py_DECREF(keepalive[i]);
            }
            in_batch = 0;
        }
    }

    if (PyErr_Occurred()) {
        goto execute_batch_i64_text_f64_iter_error;
    }

    if (in_batch > 0) {
        uint64_t affected = 0;
        ddb_status_t code = ddb_stmt_execute_batch_i64_text_f64(
            (ddb_stmt_t *)(uintptr_t)stmt_addr,
            in_batch,
            ids,
            text_ptrs,
            text_lens,
            floats,
            &affected);
        if (code != DDB_OK) {
            raise_decentdb_error(code, "ddb_stmt_execute_batch_i64_text_f64");
            goto execute_batch_i64_text_f64_iter_error;
        }
        total_affected += affected;
        for (size_t i = 0; i < in_batch; i++) {
            Py_DECREF(keepalive[i]);
        }
    }

    Py_DECREF(iterator);
    PyMem_Free(ids);
    PyMem_Free(text_ptrs);
    PyMem_Free(text_lens);
    PyMem_Free(floats);
    PyMem_Free(keepalive);
    return PyLong_FromUnsignedLongLong(total_affected);

execute_batch_i64_text_f64_iter_error:
    for (size_t i = 0; i < in_batch; i++) {
        Py_DECREF(keepalive[i]);
    }
    Py_DECREF(iterator);
    PyMem_Free(ids);
    PyMem_Free(text_ptrs);
    PyMem_Free(text_lens);
    PyMem_Free(floats);
    PyMem_Free(keepalive);
    return NULL;
}

static PyObject *execute_batch_i64_iter(PyObject *self, PyObject *args) {
    unsigned long long stmt_addr = 0;
    PyObject *first_row = NULL;
    PyObject *rows_iterable = NULL;
    Py_ssize_t batch_size = 8192;
    if (!PyArg_ParseTuple(args, "KOO|n", &stmt_addr, &first_row, &rows_iterable, &batch_size)) {
        return NULL;
    }
    if (stmt_addr == 0) {
        PyErr_SetString(PyExc_ValueError, "statement pointer is null");
        return NULL;
    }
    if (batch_size <= 0) {
        batch_size = 8192;
    }

    PyObject *iterator = PyObject_GetIter(rows_iterable);
    if (iterator == NULL) {
        return NULL;
    }

    const size_t cap = (size_t)batch_size;
    int64_t *ids = PyMem_Malloc(cap * sizeof(int64_t));
    PyObject **keepalive = PyMem_Malloc(cap * sizeof(PyObject *));
    if (ids == NULL || keepalive == NULL) {
        Py_DECREF(iterator);
        PyMem_Free(ids);
        PyMem_Free(keepalive);
        return PyErr_NoMemory();
    }

    size_t in_batch = 0;
    uint64_t total_affected = 0;

    if (parse_row_i64(first_row, &ids[0]) != 0) {
        Py_DECREF(iterator);
        PyMem_Free(ids);
        PyMem_Free(keepalive);
        return NULL;
    }
    Py_INCREF(first_row);
    keepalive[0] = first_row;
    in_batch = 1;

    PyObject *row = NULL;
    while ((row = PyIter_Next(iterator)) != NULL) {
        if (parse_row_i64(row, &ids[in_batch]) != 0) {
            Py_DECREF(row);
            goto execute_batch_i64_iter_error;
        }

        keepalive[in_batch] = row;
        in_batch += 1;
        if (in_batch == cap) {
            uint64_t affected = 0;
            ddb_status_t code = ddb_stmt_execute_batch_i64(
                (ddb_stmt_t *)(uintptr_t)stmt_addr,
                in_batch,
                ids,
                &affected);
            if (code != DDB_OK) {
                raise_decentdb_error(code, "ddb_stmt_execute_batch_i64");
                goto execute_batch_i64_iter_error;
            }
            total_affected += affected;
            for (size_t i = 0; i < in_batch; i++) {
                Py_DECREF(keepalive[i]);
            }
            in_batch = 0;
        }
    }

    if (PyErr_Occurred()) {
        goto execute_batch_i64_iter_error;
    }

    if (in_batch > 0) {
        uint64_t affected = 0;
        ddb_status_t code =
            ddb_stmt_execute_batch_i64((ddb_stmt_t *)(uintptr_t)stmt_addr, in_batch, ids, &affected);
        if (code != DDB_OK) {
            raise_decentdb_error(code, "ddb_stmt_execute_batch_i64");
            goto execute_batch_i64_iter_error;
        }
        total_affected += affected;
        for (size_t i = 0; i < in_batch; i++) {
            Py_DECREF(keepalive[i]);
        }
    }

    Py_DECREF(iterator);
    PyMem_Free(ids);
    PyMem_Free(keepalive);
    return PyLong_FromUnsignedLongLong(total_affected);

execute_batch_i64_iter_error:
    for (size_t i = 0; i < in_batch; i++) {
        Py_DECREF(keepalive[i]);
    }
    Py_DECREF(iterator);
    PyMem_Free(ids);
    PyMem_Free(keepalive);
    return NULL;
}

static PyObject *execute_batch_typed_iter(PyObject *self, PyObject *args) {
    unsigned long long stmt_addr = 0;
    PyObject *first_row = NULL;
    PyObject *rows_iterable = NULL;
    const char *signature = NULL;
    if (!PyArg_ParseTuple(args, "KOOs", &stmt_addr, &first_row, &rows_iterable, &signature)) {
        return NULL;
    }
    if (stmt_addr == 0) {
        PyErr_SetString(PyExc_ValueError, "statement pointer is null");
        return NULL;
    }
    if (signature == NULL || signature[0] == '\0') {
        PyErr_SetString(PyExc_ValueError, "signature must not be empty");
        return NULL;
    }

    PyObject *iterator = PyObject_GetIter(rows_iterable);
    if (iterator == NULL) {
        return NULL;
    }

    ddb_stmt_t *stmt = (ddb_stmt_t *)(uintptr_t)stmt_addr;
    const Py_ssize_t signature_len = (Py_ssize_t)strlen(signature);
    uint64_t total_affected = 0;
    uint64_t affected = 0;
    if (execute_typed_row(stmt, first_row, signature, signature_len, &affected) != 0) {
        Py_DECREF(iterator);
        return NULL;
    }
    total_affected += affected;

    PyObject *row = NULL;
    while ((row = PyIter_Next(iterator)) != NULL) {
        if (execute_typed_row(stmt, row, signature, signature_len, &affected) != 0) {
            Py_DECREF(row);
            Py_DECREF(iterator);
            return NULL;
        }
        total_affected += affected;
        Py_DECREF(row);
    }
    if (PyErr_Occurred()) {
        Py_DECREF(iterator);
        return NULL;
    }

    Py_DECREF(iterator);
    return PyLong_FromUnsignedLongLong(total_affected);
}

static PyObject *fetch_rows_i64_text_f64(PyObject *self, PyObject *args) {
    unsigned long long stmt_addr = 0;
    unsigned int include_current_row = 0;
    unsigned long long max_rows = 0;
    if (!PyArg_ParseTuple(args, "KIK", &stmt_addr, &include_current_row, &max_rows)) {
        return NULL;
    }
    if (stmt_addr == 0) {
        PyErr_SetString(PyExc_ValueError, "statement pointer is null");
        return NULL;
    }

    const ddb_row_i64_text_f64_view_t *rows_ptr = NULL;
    size_t row_count = 0;
    ddb_status_t code = ddb_stmt_fetch_rows_i64_text_f64(
        (ddb_stmt_t *)(uintptr_t)stmt_addr,
        (uint8_t)(include_current_row ? 1 : 0),
        (size_t)max_rows,
        &rows_ptr,
        &row_count);
    if (code != DDB_OK) {
        return raise_decentdb_error(code, "ddb_stmt_fetch_rows_i64_text_f64");
    }

    PyObject *rows = PyList_New((Py_ssize_t)row_count);
    if (rows == NULL) {
        return NULL;
    }
    for (size_t i = 0; i < row_count; i++) {
        PyObject *tuple = decode_i64_text_f64_values(
            rows_ptr[i].int64_value,
            rows_ptr[i].text_data,
            rows_ptr[i].text_len,
            rows_ptr[i].float64_value);
        if (tuple == NULL) {
            Py_DECREF(rows);
            return NULL;
        }
        PyList_SET_ITEM(rows, (Py_ssize_t)i, tuple);
    }
    return rows;
}

static PyObject *bind_int64_step_i64_text_f64(PyObject *self, PyObject *args) {
    unsigned long long stmt_addr = 0;
    long long value = 0;
    if (!PyArg_ParseTuple(args, "KL", &stmt_addr, &value)) {
        return NULL;
    }
    if (stmt_addr == 0) {
        PyErr_SetString(PyExc_ValueError, "statement pointer is null");
        return NULL;
    }

    int64_t out_int64 = 0;
    const uint8_t *out_text_data = NULL;
    size_t out_text_len = 0;
    double out_float64 = 0.0;
    uint8_t has_row = 0;
    ddb_status_t code = ddb_stmt_bind_int64_step_i64_text_f64(
        (ddb_stmt_t *)(uintptr_t)stmt_addr,
        1,
        (int64_t)value,
        &out_int64,
        &out_text_data,
        &out_text_len,
        &out_float64,
        &has_row);
    if (code != DDB_OK) {
        return raise_decentdb_error(code, "ddb_stmt_bind_int64_step_i64_text_f64");
    }
    if (has_row == 0) {
        Py_RETURN_NONE;
    }
    return decode_i64_text_f64_values(out_int64, out_text_data, out_text_len, out_float64);
}

static PyObject *bind_int64_step_row_view(PyObject *self, PyObject *args) {
    unsigned long long stmt_addr = 0;
    long long value = 0;
    if (!PyArg_ParseTuple(args, "KL", &stmt_addr, &value)) {
        return NULL;
    }
    if (stmt_addr == 0) {
        PyErr_SetString(PyExc_ValueError, "statement pointer is null");
        return NULL;
    }

    const ddb_value_view_t *values = NULL;
    size_t columns = 0;
    uint8_t has_row = 0;
    ddb_status_t code;
    Py_BEGIN_ALLOW_THREADS
    code = ddb_stmt_bind_int64_step_row_view(
        (ddb_stmt_t *)(uintptr_t)stmt_addr,
        1,
        (int64_t)value,
        &values,
        &columns,
        &has_row);
    Py_END_ALLOW_THREADS
    if (code != DDB_OK) {
        return raise_decentdb_error(code, "ddb_stmt_bind_int64_step_row_view");
    }
    if (has_row == 0) {
        Py_RETURN_NONE;
    }
    return decode_known_fast_row(values, columns);
}

static PyObject *bind_text_step_row_view(PyObject *self, PyObject *args) {
    unsigned long long stmt_addr = 0;
    const char *text_ptr = NULL;
    Py_ssize_t text_len = 0;
    if (!PyArg_ParseTuple(args, "Ks#", &stmt_addr, &text_ptr, &text_len)) {
        return NULL;
    }
    if (stmt_addr == 0) {
        PyErr_SetString(PyExc_ValueError, "statement pointer is null");
        return NULL;
    }

    const ddb_value_view_t *values = NULL;
    size_t columns = 0;
    uint8_t has_row = 0;
    ddb_status_t code;
    Py_BEGIN_ALLOW_THREADS
    code = ddb_stmt_bind_text_step_row_view(
        (ddb_stmt_t *)(uintptr_t)stmt_addr,
        1,
        text_ptr,
        (size_t)text_len,
        &values,
        &columns,
        &has_row);
    Py_END_ALLOW_THREADS
    if (code != DDB_OK) {
        return raise_decentdb_error(code, "ddb_stmt_bind_text_step_row_view");
    }
    if (has_row == 0) {
        Py_RETURN_NONE;
    }
    return decode_known_fast_row(values, columns);
}

static PyObject *bind_i64_text_step(PyObject *self, PyObject *args) {
    unsigned long long stmt_addr = 0;
    long long id_value = 0;
    const char *text_ptr = NULL;
    Py_ssize_t text_len = 0;
    if (!PyArg_ParseTuple(args, "KLs#", &stmt_addr, &id_value, &text_ptr, &text_len)) {
        return NULL;
    }
    if (stmt_addr == 0) {
        PyErr_SetString(PyExc_ValueError, "statement pointer is null");
        return NULL;
    }

    ddb_stmt_t *stmt = (ddb_stmt_t *)(uintptr_t)stmt_addr;
    ddb_status_t code = ddb_stmt_bind_int64(stmt, 1, (int64_t)id_value);
    if (code != DDB_OK) {
        return raise_decentdb_error(code, "ddb_stmt_bind_int64");
    }
    code = ddb_stmt_bind_text(stmt, 2, text_ptr, (size_t)text_len);
    if (code != DDB_OK) {
        return raise_decentdb_error(code, "ddb_stmt_bind_text");
    }
    uint8_t has_row = 0;
    Py_BEGIN_ALLOW_THREADS
    code = ddb_stmt_step(stmt, &has_row);
    Py_END_ALLOW_THREADS
    if (code != DDB_OK) {
        return raise_decentdb_error(code, "ddb_stmt_step");
    }
    return PyBool_FromLong((long)(has_row != 0));
}

static PyObject *bind_int64_step_affected(PyObject *self, PyObject *args) {
    unsigned long long stmt_addr = 0;
    long long id_value = 0;
    if (!PyArg_ParseTuple(args, "KL", &stmt_addr, &id_value)) {
        return NULL;
    }
    if (stmt_addr == 0) {
        PyErr_SetString(PyExc_ValueError, "statement pointer is null");
        return NULL;
    }

    ddb_stmt_t *stmt = (ddb_stmt_t *)(uintptr_t)stmt_addr;
    ddb_status_t code = ddb_stmt_bind_int64(stmt, 1, (int64_t)id_value);
    if (code != DDB_OK) {
        return raise_decentdb_error(code, "ddb_stmt_bind_int64");
    }
    uint8_t has_row = 0;
    Py_BEGIN_ALLOW_THREADS
    code = ddb_stmt_step(stmt, &has_row);
    Py_END_ALLOW_THREADS
    if (code != DDB_OK) {
        return raise_decentdb_error(code, "ddb_stmt_step");
    }
    uint64_t affected = 0;
    code = ddb_stmt_affected_rows(stmt, &affected);
    if (code != DDB_OK) {
        return raise_decentdb_error(code, "ddb_stmt_affected_rows");
    }
    PyObject *result = PyTuple_New(2);
    if (result == NULL) {
        return NULL;
    }
    PyTuple_SET_ITEM(result, 0, PyLong_FromUnsignedLongLong((unsigned long long)affected));
    PyTuple_SET_ITEM(result, 1, PyBool_FromLong((long)(has_row != 0)));
    return result;
}

static PyObject *reset_bind_int64_step_affected(PyObject *self, PyObject *args) {
    unsigned long long stmt_addr = 0;
    long long id_value = 0;
    if (!PyArg_ParseTuple(args, "KL", &stmt_addr, &id_value)) {
        return NULL;
    }
    if (stmt_addr == 0) {
        PyErr_SetString(PyExc_ValueError, "statement pointer is null");
        return NULL;
    }

    ddb_stmt_t *stmt = (ddb_stmt_t *)(uintptr_t)stmt_addr;
    uint64_t affected = 0;
    ddb_status_t code = ddb_stmt_rebind_int64_execute(stmt, (int64_t)id_value, &affected);
    if (code != DDB_OK) {
        return raise_decentdb_error(code, "ddb_stmt_rebind_int64_execute");
    }
    PyObject *result = PyTuple_New(2);
    if (result == NULL) {
        return NULL;
    }
    PyTuple_SET_ITEM(result, 0, PyLong_FromUnsignedLongLong((unsigned long long)affected));
    PyTuple_SET_ITEM(result, 1, Py_False);
    Py_INCREF(Py_False);
    return result;
}

static PyObject *bind_text_step_affected(PyObject *self, PyObject *args) {
    unsigned long long stmt_addr = 0;
    const char *text_ptr = NULL;
    Py_ssize_t text_len = 0;
    if (!PyArg_ParseTuple(args, "Ks#", &stmt_addr, &text_ptr, &text_len)) {
        return NULL;
    }
    if (stmt_addr == 0) {
        PyErr_SetString(PyExc_ValueError, "statement pointer is null");
        return NULL;
    }

    ddb_stmt_t *stmt = (ddb_stmt_t *)(uintptr_t)stmt_addr;
    ddb_status_t code = ddb_stmt_bind_text(stmt, 1, text_ptr, (size_t)text_len);
    if (code != DDB_OK) {
        return raise_decentdb_error(code, "ddb_stmt_bind_text");
    }
    uint8_t has_row = 0;
    Py_BEGIN_ALLOW_THREADS
    code = ddb_stmt_step(stmt, &has_row);
    Py_END_ALLOW_THREADS
    if (code != DDB_OK) {
        return raise_decentdb_error(code, "ddb_stmt_step");
    }
    uint64_t affected = 0;
    code = ddb_stmt_affected_rows(stmt, &affected);
    if (code != DDB_OK) {
        return raise_decentdb_error(code, "ddb_stmt_affected_rows");
    }
    PyObject *result = PyTuple_New(2);
    if (result == NULL) {
        return NULL;
    }
    PyTuple_SET_ITEM(result, 0, PyLong_FromUnsignedLongLong((unsigned long long)affected));
    PyTuple_SET_ITEM(result, 1, PyBool_FromLong((long)(has_row != 0)));
    return result;
}

static PyObject *reset_bind_text_step_affected(PyObject *self, PyObject *args) {
    unsigned long long stmt_addr = 0;
    const char *text_ptr = NULL;
    Py_ssize_t text_len = 0;
    if (!PyArg_ParseTuple(args, "Ks#", &stmt_addr, &text_ptr, &text_len)) {
        return NULL;
    }
    if (stmt_addr == 0) {
        PyErr_SetString(PyExc_ValueError, "statement pointer is null");
        return NULL;
    }

    ddb_stmt_t *stmt = (ddb_stmt_t *)(uintptr_t)stmt_addr;
    uint64_t affected = 0;
    ddb_status_t code = ddb_stmt_reset(stmt);
    if (code != DDB_OK) {
        return raise_decentdb_error(code, "ddb_stmt_reset");
    }
    code = ddb_stmt_bind_text(stmt, 1, text_ptr, (size_t)text_len);
    if (code != DDB_OK) {
        return raise_decentdb_error(code, "ddb_stmt_bind_text");
    }
    uint8_t has_row = 0;
    Py_BEGIN_ALLOW_THREADS
    code = ddb_stmt_step(stmt, &has_row);
    Py_END_ALLOW_THREADS
    if (code != DDB_OK) {
        return raise_decentdb_error(code, "ddb_stmt_step");
    }
    code = ddb_stmt_affected_rows(stmt, &affected);
    if (code != DDB_OK) {
        return raise_decentdb_error(code, "ddb_stmt_affected_rows");
    }
    PyObject *result = PyTuple_New(2);
    if (result == NULL) {
        return NULL;
    }
    PyTuple_SET_ITEM(result, 0, PyLong_FromUnsignedLongLong((unsigned long long)affected));
    PyTuple_SET_ITEM(result, 1, PyBool_FromLong((long)(has_row != 0)));
    return result;
}

static PyObject *reset_bind_int64_fetch_all_row_views(PyObject *self, PyObject *args) {
    unsigned long long stmt_addr = 0;
    long long id_value = 0;
    if (!PyArg_ParseTuple(args, "KL", &stmt_addr, &id_value)) {
        return NULL;
    }
    if (stmt_addr == 0) {
        PyErr_SetString(PyExc_ValueError, "statement pointer is null");
        return NULL;
    }

    ddb_stmt_t *stmt = (ddb_stmt_t *)(uintptr_t)stmt_addr;
    ddb_status_t code = ddb_stmt_reset(stmt);
    if (code != DDB_OK) {
        return raise_decentdb_error(code, "ddb_stmt_reset");
    }
    code = ddb_stmt_bind_int64(stmt, 1, (int64_t)id_value);
    if (code != DDB_OK) {
        return raise_decentdb_error(code, "ddb_stmt_bind_int64");
    }
    uint8_t has_row = 0;
    Py_BEGIN_ALLOW_THREADS
    code = ddb_stmt_step(stmt, &has_row);
    Py_END_ALLOW_THREADS
    if (code != DDB_OK) {
        return raise_decentdb_error(code, "ddb_stmt_step");
    }
    if (has_row == 0) {
        return PyList_New(0);
    }

    const ddb_value_view_t *values = NULL;
    size_t row_count = 0;
    size_t column_count = 0;
    Py_BEGIN_ALLOW_THREADS
    code = ddb_stmt_fetch_row_views(
        stmt, 1, 0, &values, &row_count, &column_count);
    Py_END_ALLOW_THREADS
    if (code != DDB_OK) {
        return raise_decentdb_error(code, "ddb_stmt_fetch_row_views");
    }
    return decode_known_fast_matrix(values, row_count, column_count);
}

static PyObject *bind_int64_fetch_all_row_views(PyObject *self, PyObject *args) {
    unsigned long long stmt_addr = 0;
    long long id_value = 0;
    if (!PyArg_ParseTuple(args, "KL", &stmt_addr, &id_value)) {
        return NULL;
    }
    if (stmt_addr == 0) {
        PyErr_SetString(PyExc_ValueError, "statement pointer is null");
        return NULL;
    }

    ddb_stmt_t *stmt = (ddb_stmt_t *)(uintptr_t)stmt_addr;
    ddb_status_t code = ddb_stmt_bind_int64(stmt, 1, (int64_t)id_value);
    if (code != DDB_OK) {
        return raise_decentdb_error(code, "ddb_stmt_bind_int64");
    }
    uint8_t has_row = 0;
    Py_BEGIN_ALLOW_THREADS
    code = ddb_stmt_step(stmt, &has_row);
    Py_END_ALLOW_THREADS
    if (code != DDB_OK) {
        return raise_decentdb_error(code, "ddb_stmt_step");
    }
    if (has_row == 0) {
        return PyList_New(0);
    }

    const ddb_value_view_t *values = NULL;
    size_t row_count = 0;
    size_t column_count = 0;
    Py_BEGIN_ALLOW_THREADS
    code = ddb_stmt_fetch_row_views(
        stmt, 1, 0, &values, &row_count, &column_count);
    Py_END_ALLOW_THREADS
    if (code != DDB_OK) {
        return raise_decentdb_error(code, "ddb_stmt_fetch_row_views");
    }
    return decode_known_fast_matrix(values, row_count, column_count);
}

static PyObject *reset_step_fetch_all_row_views_core(
    ddb_stmt_t *stmt,
    PyObject *cursor) {
    const ddb_compact_value_t *values = NULL;
    size_t row_count = 0;
    size_t column_count = 0;
    ddb_status_t code;
    Py_BEGIN_ALLOW_THREADS
    code = ddb_stmt_reset_step_fetch_compact_row_views(
        stmt, &values, &row_count, &column_count);
    Py_END_ALLOW_THREADS
    if (code != DDB_OK) {
        if (cursor != NULL) {
            return raise_via_cursor(
                cursor, code, "ddb_stmt_reset_step_fetch_compact_row_views");
        }
        return raise_decentdb_error(
            code, "ddb_stmt_reset_step_fetch_compact_row_views");
    }
    if (row_count == 0) {
        return PyList_New(0);
    }
    return decode_compact_matrix_values(values, row_count, column_count);
}

static PyObject *reset_step_fetch_all_row_views(PyObject *self, PyObject *args) {
    unsigned long long stmt_addr = 0;
    if (!PyArg_ParseTuple(args, "K", &stmt_addr)) {
        return NULL;
    }
    if (stmt_addr == 0) {
        PyErr_SetString(PyExc_ValueError, "statement pointer is null");
        return NULL;
    }
    return reset_step_fetch_all_row_views_core(
        (ddb_stmt_t *)(uintptr_t)stmt_addr, NULL);
}
static PyObject *attr_select_fast_info = NULL;
static PyObject *attr_last_sql = NULL;
static PyObject *attr_cursor_stmt_slots = NULL;
static PyObject *attr_bound_param_count = NULL;
static PyObject *attr_metadata_cache = NULL;
static PyObject *attr_last_column_batch = NULL;
static PyObject *attr_last_operation = NULL;
static PyObject *attr_last_fast_zero_params = NULL;
static PyObject *attr_db = NULL;
static PyObject *attr_stats = NULL;
static PyObject *attr_prepare_count = NULL;
static PyObject *attr_stmt_cache = NULL;
static PyObject *attr_stmt_cache_size = NULL;
static PyObject *attr_stmt = NULL;
static PyObject *attr_stmt_value = NULL;
static PyObject *attr_connection = NULL;
static PyObject *attr_connection_closed = NULL;
static PyObject *attr_in_explicit_txn = NULL;
static PyObject *attr_fast_repeat_cache = NULL;
static PyObject *attr_has_buffered_row = NULL;
static PyObject *attr_buffered_row = NULL;
static PyObject *attr_prefetched_rows = NULL;
static PyObject *attr_query_active = NULL;
static PyObject *attr_description = NULL;
static PyObject *attr_col_count = NULL;
static PyObject *attr_rowcount = NULL;
static PyObject *py_minus_one = NULL;
static PyObject *py_zero = NULL;
static PyObject *py_one = NULL;
static PyObject *py_eight = NULL;
static PyObject *py_nonquery_metadata = NULL;
static PyObject *ctypes_c_void_p_type = NULL;

static int set_cursor_attr_if_different(
    PyObject *cursor,
    PyObject *attr,
    PyObject *wanted) {
    PyObject *current = PyObject_GetAttr(cursor, attr);
    if (current == NULL) {
        if (PyErr_ExceptionMatches(PyExc_AttributeError)) {
            PyErr_Clear();
            return PyObject_SetAttr(cursor, attr, wanted);
        }
        return -1;
    }
    int same = (current == wanted);
    Py_DECREF(current);
    if (same) {
        return 0;
    }
    return PyObject_SetAttr(cursor, attr, wanted);
}

static int set_fast_repeat_cursor_state(PyObject *cursor, PyObject *rows) {
    if (set_cursor_attr_if_different(
            cursor, attr_has_buffered_row, Py_False) < 0) {
        return -1;
    }
    if (set_cursor_attr_if_different(cursor, attr_buffered_row, Py_None) < 0) {
        return -1;
    }
    if (PyObject_SetAttr(cursor, attr_prefetched_rows, rows) < 0) {
        return -1;
    }
    if (set_cursor_attr_if_different(cursor, attr_query_active, Py_True) < 0) {
        return -1;
    }
    return 0;
}

static int set_fast_repeat_dml_cursor_state(PyObject *cursor, uint64_t affected) {
    if (set_cursor_attr_if_different(
            cursor, attr_has_buffered_row, Py_False) < 0) {
        return -1;
    }
    if (set_cursor_attr_if_different(cursor, attr_query_active, Py_False) < 0) {
        return -1;
    }
    PyObject *rowcount_obj = NULL;
    if (affected == 1) {
        Py_INCREF(py_one);
        rowcount_obj = py_one;
    } else if (affected == 0) {
        Py_INCREF(py_zero);
        rowcount_obj = py_zero;
    } else {
        rowcount_obj = PyLong_FromUnsignedLongLong((unsigned long long)affected);
        if (rowcount_obj == NULL) {
            return -1;
        }
    }
    int rc = PyObject_SetAttr(cursor, attr_rowcount, rowcount_obj);
    Py_DECREF(rowcount_obj);
    return rc;
}

static int ddb_ascii_space(unsigned char c) {
    return c == ' ' || c == '\t' || c == '\n' || c == '\r' ||
        c == '\f' || c == '\v';
}

static int ddb_prefix_keyword(const char *text, const char *keyword) {
    size_t index = 0;
    for (; keyword[index] != '\0'; index++) {
        if (text[index] == '\0') {
            return 0;
        }
        unsigned char actual = (unsigned char)text[index];
        if (actual >= 'A' && actual <= 'Z') {
            actual = (unsigned char)(actual - 'A' + 'a');
        }
        if (actual != (unsigned char)keyword[index]) {
            return 0;
        }
    }
    return ddb_ascii_space((unsigned char)text[index]);
}

static int ddb_contains_ci(const char *haystack, const char *needle) {
    size_t needle_len = strlen(needle);
    if (needle_len == 0) {
        return 1;
    }
    for (const char *candidate = haystack; *candidate != '\0'; candidate++) {
        size_t index = 0;
        for (; index < needle_len; index++) {
            unsigned char actual = (unsigned char)candidate[index];
            if (actual == '\0') {
                break;
            }
            if (actual >= 'A' && actual <= 'Z') {
                actual = (unsigned char)(actual - 'A' + 'a');
            }
            if (actual != (unsigned char)needle[index]) {
                break;
            }
        }
        if (index == needle_len) {
            return 1;
        }
    }
    return 0;
}

static int ddb_simple_dml_sql_safe(const char *sql) {
    if (sql == NULL || strchr(sql, '?') != NULL || strchr(sql, ';') != NULL) {
        return 0;
    }
    const char *start = sql;
    while (*start != '\0' && ddb_ascii_space((unsigned char)*start)) {
        start++;
    }
    if (!ddb_prefix_keyword(start, "insert") &&
        !ddb_prefix_keyword(start, "update") &&
        !ddb_prefix_keyword(start, "delete")) {
        return 0;
    }
    if (ddb_contains_ci(start, "returning")) {
        return 0;
    }
    return 1;
}

static int ddb_attr_truthy(PyObject *obj, PyObject *attribute, int *out) {
    PyObject *value = PyObject_GetAttr(obj, attribute);
    if (value == NULL) {
        return -1;
    }
    int truthy = PyObject_IsTrue(value);
    Py_DECREF(value);
    if (truthy < 0) {
        return -1;
    }
    *out = truthy;
    return 0;
}

static PyObject *ddb_make_stmt_wrapper(ddb_stmt_t *stmt) {
    PyObject *address = PyLong_FromVoidPtr((void *)stmt);
    if (address == NULL) {
        return NULL;
    }
    PyObject *wrapper = PyObject_CallFunctionObjArgs(
        ctypes_c_void_p_type, address, NULL);
    Py_DECREF(address);
    return wrapper;
}

static unsigned long long ddb_stmt_object_pointer(PyObject *stmt_obj) {
    if (stmt_obj == NULL || stmt_obj == Py_None) {
        return 0;
    }
    PyObject *value = PyObject_GetAttr(stmt_obj, attr_stmt_value);
    if (value == NULL) {
        PyErr_Clear();
        return 0;
    }
    if (value == Py_None) {
        Py_DECREF(value);
        return 0;
    }
    unsigned long long address = PyLong_AsUnsignedLongLong(value);
    Py_DECREF(value);
    if (PyErr_Occurred()) {
        PyErr_Clear();
        return 0;
    }
    return address;
}

static void ddb_free_stmt_object(PyObject *stmt_obj) {
    unsigned long long address = ddb_stmt_object_pointer(stmt_obj);
    if (address == 0) {
        return;
    }
    ddb_stmt_t *stmt = (ddb_stmt_t *)(uintptr_t)address;
    ddb_stmt_free(&stmt);
}

/* Mirrors Connection._recycle_statement for the hot statement-switch path.
 * Cleanup failures are deliberately swallowed: a failed cache insertion must
 * not turn a successful user statement into an error. */
static void ddb_recycle_statement_native(
    PyObject *connection,
    PyObject *sql,
    PyObject *stmt_obj) {
    int closed = 0;
    if (ddb_attr_truthy(connection, attr_connection_closed, &closed) < 0) {
        PyErr_Clear();
        return;
    }
    if (closed) {
        return;
    }
    unsigned long long address = ddb_stmt_object_pointer(stmt_obj);
    if (address == 0) {
        return;
    }
    ddb_stmt_t *stmt = (ddb_stmt_t *)(uintptr_t)address;
    if (ddb_stmt_reset(stmt) != DDB_OK) {
        ddb_stmt_free(&stmt);
        return;
    }
    if (ddb_stmt_clear_bindings(stmt) != DDB_OK) {
        ddb_stmt_free(&stmt);
        return;
    }
    PyObject *cache_size_obj = PyObject_GetAttr(connection, attr_stmt_cache_size);
    if (cache_size_obj == NULL) {
        PyErr_Clear();
        ddb_stmt_free(&stmt);
        return;
    }
    long cache_size = PyLong_AsLong(cache_size_obj);
    Py_DECREF(cache_size_obj);
    if (cache_size == -1 && PyErr_Occurred()) {
        PyErr_Clear();
        ddb_stmt_free(&stmt);
        return;
    }
    if (cache_size <= 0) {
        ddb_stmt_free(&stmt);
        return;
    }
    PyObject *cache = PyObject_GetAttr(connection, attr_stmt_cache);
    if (cache == NULL || !PyDict_Check(cache)) {
        Py_XDECREF(cache);
        PyErr_Clear();
        ddb_stmt_free(&stmt);
        return;
    }
    PyObject *existing = PyDict_GetItemWithError(cache, sql);
    if (existing == NULL && PyErr_Occurred()) {
        PyErr_Clear();
        Py_DECREF(cache);
        ddb_stmt_free(&stmt);
        return;
    }
    if (existing != NULL) {
        Py_INCREF(existing);
        if (PyDict_DelItem(cache, sql) < 0) {
            PyErr_Clear();
            Py_DECREF(existing);
            Py_DECREF(cache);
            ddb_stmt_free(&stmt);
            return;
        }
        ddb_free_stmt_object(existing);
        Py_DECREF(existing);
    }
    if (PyDict_SetItem(cache, sql, stmt_obj) < 0) {
        PyErr_Clear();
        Py_DECREF(cache);
        ddb_stmt_free(&stmt);
        return;
    }
    while (PyDict_Size(cache) > cache_size) {
        PyObject *item = PyObject_CallMethod(cache, "popitem", "i", 0);
        if (item == NULL) {
            PyErr_Clear();
            break;
        }
        if (PyTuple_Check(item) && PyTuple_GET_SIZE(item) == 2) {
            PyObject *old = PyTuple_GET_ITEM(item, 1);
            Py_INCREF(old);
            ddb_free_stmt_object(old);
            Py_DECREF(old);
        }
        Py_DECREF(item);
    }
    Py_DECREF(cache);
}

static int ddb_move_current_statement_to_slots(
    PyObject *cursor,
    PyObject *connection) {
    PyObject *stmt = PyObject_GetAttr(cursor, attr_stmt);
    if (stmt == NULL) {
        return -1;
    }
    if (stmt == Py_None) {
        Py_DECREF(stmt);
        return 0;
    }
    PyObject *last_sql = PyObject_GetAttr(cursor, attr_last_sql);
    if (last_sql == NULL) {
        Py_DECREF(stmt);
        return -1;
    }
    PyObject *slots = PyObject_GetAttr(cursor, attr_cursor_stmt_slots);
    if (slots == NULL) {
        Py_DECREF(last_sql);
        Py_DECREF(stmt);
        return -1;
    }
    if (!PyList_Check(slots)) {
        PyErr_SetString(PyExc_TypeError, "_cursor_stmt_slots must be a list");
        Py_DECREF(slots);
        Py_DECREF(last_sql);
        Py_DECREF(stmt);
        return -1;
    }
    PyObject *entry = PyTuple_Pack(2, last_sql, stmt);
    if (entry == NULL) {
        Py_DECREF(slots);
        Py_DECREF(last_sql);
        Py_DECREF(stmt);
        return -1;
    }
    int result = -1;
    PyObject *evicted = NULL;
    if (PyList_GET_SIZE(slots) < 4) {
        if (PyList_Append(slots, entry) < 0) {
            goto cleanup;
        }
    } else {
        evicted = PySequence_GetItem(slots, 0);
        if (evicted == NULL) {
            goto cleanup;
        }
        if (PySequence_DelItem(slots, 0) < 0) {
            goto cleanup;
        }
        if (!PyTuple_Check(evicted) || PyTuple_GET_SIZE(evicted) != 2) {
            PyErr_SetString(PyExc_TypeError, "invalid cursor statement slot");
            goto cleanup;
        }
        PyObject *evicted_sql = PyTuple_GET_ITEM(evicted, 0);
        ddb_recycle_statement_native(
            connection,
            evicted_sql,
            PyTuple_GET_ITEM(evicted, 1));
        PyObject *repeat_cache = PyObject_GetAttr(cursor, attr_fast_repeat_cache);
        if (repeat_cache != NULL) {
            if (PyDict_Check(repeat_cache) && PyDict_Size(repeat_cache) > 0) {
                PyObject *stale_keys = PyList_New(0);
                if (stale_keys != NULL) {
                    PyObject *k = NULL;
                    PyObject *v = NULL;
                    Py_ssize_t pos = 0;
                    int clear_all = 0;
                    while (PyDict_Next(repeat_cache, &pos, &k, &v)) {
                        if (!PyTuple_CheckExact(v) || PyTuple_GET_SIZE(v) < 3) {
                            clear_all = 1;
                            break;
                        }
                        PyObject *entry_sql = PyTuple_GET_ITEM(v, 2);
                        int eq = (entry_sql == evicted_sql)
                            ? 1
                            : PyObject_RichCompareBool(entry_sql, evicted_sql, Py_EQ);
                        if (eq < 0) {
                            PyErr_Clear();
                            clear_all = 1;
                            break;
                        }
                        if (eq && PyList_Append(stale_keys, k) < 0) {
                            PyErr_Clear();
                            clear_all = 1;
                            break;
                        }
                    }
                    if (clear_all) {
                        PyDict_Clear(repeat_cache);
                    } else {
                        Py_ssize_t n_stale = PyList_GET_SIZE(stale_keys);
                        for (Py_ssize_t si = 0; si < n_stale; si++) {
                            if (PyDict_DelItem(
                                    repeat_cache, PyList_GET_ITEM(stale_keys, si)) < 0) {
                                PyErr_Clear();
                            }
                        }
                    }
                    Py_DECREF(stale_keys);
                } else {
                    PyErr_Clear();
                    PyDict_Clear(repeat_cache);
                }
            }
            Py_DECREF(repeat_cache);
        } else {
            PyErr_Clear();
        }
        if (PyList_Append(slots, entry) < 0) {
            goto cleanup;
        }
    }
    result = 0;
cleanup:
    Py_XDECREF(evicted);
    Py_XDECREF(entry);
    Py_XDECREF(slots);
    Py_XDECREF(last_sql);
    Py_XDECREF(stmt);
    if (result != 0) {
        return -1;
    }
    if (PyObject_SetAttr(cursor, attr_stmt, Py_None) < 0) {
        return -1;
    }
    if (PyObject_SetAttr(cursor, attr_last_sql, Py_None) < 0) {
        return -1;
    }
    if (PyObject_SetAttr(cursor, attr_bound_param_count, Py_None) < 0) {
        return -1;
    }
    return 0;
}

static int ddb_increment_prepare_count(PyObject *stats) {
    PyObject *current = PyDict_GetItemWithError(stats, attr_prepare_count);
    if (current == NULL) {
        if (PyErr_Occurred()) {
            return -1;
        }
        return PyDict_SetItem(stats, attr_prepare_count, py_one);
    }
    PyObject *next = PyNumber_Add(current, py_one);
    if (next == NULL) {
        return -1;
    }
    int result = PyDict_SetItem(stats, attr_prepare_count, next);
    Py_DECREF(next);
    return result;
}

static int ddb_set_early_dml_state(
    PyObject *cursor,
    PyObject *operation,
    PyObject *metadata_cache,
    PyObject *stats,
    unsigned long long affected) {
    if (PyDict_SetItem(metadata_cache, operation, py_nonquery_metadata) < 0) {
        return -1;
    }
    if (ddb_increment_prepare_count(stats) < 0) {
        return -1;
    }
    if (PyObject_SetAttr(cursor, attr_bound_param_count, py_zero) < 0) {
        return -1;
    }
    if (PyObject_SetAttr(cursor, attr_last_sql, operation) < 0) {
        return -1;
    }
    if (PyObject_SetAttr(cursor, attr_col_count, py_zero) < 0) {
        return -1;
    }
    if (PyObject_SetAttr(cursor, attr_description, Py_None) < 0) {
        return -1;
    }
    if (PyObject_SetAttr(cursor, attr_query_active, Py_False) < 0) {
        return -1;
    }
    if (PyObject_SetAttr(cursor, attr_has_buffered_row, Py_False) < 0) {
        return -1;
    }
    if (PyObject_SetAttr(cursor, attr_buffered_row, Py_None) < 0) {
        return -1;
    }
    if (PyObject_SetAttr(cursor, attr_prefetched_rows, Py_None) < 0) {
        return -1;
    }
    if (PyObject_SetAttr(cursor, attr_last_column_batch, Py_None) < 0) {
        return -1;
    }
    if (PyObject_SetAttr(cursor, attr_last_operation, Py_None) < 0) {
        return -1;
    }
    if (PyObject_SetAttr(cursor, attr_last_fast_zero_params, Py_False) < 0) {
        return -1;
    }
    PyObject *rowcount = PyLong_FromUnsignedLongLong(affected);
    if (rowcount == NULL) {
        return -1;
    }
    int result = PyObject_SetAttr(cursor, attr_rowcount, rowcount);
    Py_DECREF(rowcount);
    return result;
}

static PyObject *execute_first_simple_dml(PyObject *self, PyObject *args) {
    (void)self;
    PyObject *cursor = NULL;
    PyObject *operation = NULL;
    PyObject *parameters = NULL;
    PyObject *cache = NULL;
    if (!PyArg_ParseTuple(args, "OOOO", &cursor, &operation, &parameters, &cache)) {
        return NULL;
    }
    if (!PyDict_Check(cache) || !PyUnicode_Check(operation) ||
        !(PyTuple_Check(parameters) || PyList_Check(parameters))) {
        Py_RETURN_FALSE;
    }
    Py_ssize_t parameter_count = PyTuple_Check(parameters)
        ? PyTuple_GET_SIZE(parameters)
        : PyList_GET_SIZE(parameters);
    if (parameter_count != 0) {
        Py_RETURN_FALSE;
    }
    const char *sql = PyUnicode_AsUTF8(operation);
    if (sql == NULL) {
        return NULL;
    }
    if (!ddb_simple_dml_sql_safe(sql)) {
        Py_RETURN_FALSE;
    }
    PyObject *op_id = PyLong_FromVoidPtr(operation);
    if (op_id == NULL) {
        return NULL;
    }
    int in_cache = PyDict_Contains(cache, op_id);
    if (in_cache < 0) {
        Py_DECREF(op_id);
        return NULL;
    }
    if (in_cache) {
        Py_DECREF(op_id);
        Py_RETURN_FALSE;
    }

    int outcome = 0;
    int adopted = 0;
    PyObject *connection = NULL;
    PyObject *metadata_cache = NULL;
    PyObject *stats = NULL;
    PyObject *stmt_wrapper = NULL;
    ddb_stmt_t *stmt_handle = NULL;

    int cursor_closed = 0;
    if (ddb_attr_truthy(cursor, attr_connection_closed, &cursor_closed) < 0) {
        goto fail;
    }
    if (cursor_closed) {
        goto cleanup;
    }
    connection = PyObject_GetAttr(cursor, attr_connection);
    if (connection == NULL) {
        goto fail;
    }
    int connection_closed = 0;
    if (ddb_attr_truthy(connection, attr_connection_closed, &connection_closed) < 0) {
        goto fail;
    }
    if (connection_closed) {
        goto cleanup;
    }
    PyObject *db_obj = PyObject_GetAttr(connection, attr_db);
    if (db_obj == NULL) {
        goto fail;
    }
    PyObject *db_value_obj = PyObject_GetAttr(db_obj, attr_stmt_value);
    Py_DECREF(db_obj);
    if (db_value_obj == NULL) {
        goto fail;
    }
    if (db_value_obj == Py_None) {
        Py_DECREF(db_value_obj);
        goto cleanup;
    }
    unsigned long long db_addr = PyLong_AsUnsignedLongLong(db_value_obj);
    Py_DECREF(db_value_obj);
    if (db_addr == 0) {
        if (PyErr_Occurred()) {
            PyErr_Clear();
        }
        goto cleanup;
    }
    metadata_cache = PyObject_GetAttr(cursor, attr_metadata_cache);
    if (metadata_cache == NULL) {
        goto fail;
    }
    if (!PyDict_Check(metadata_cache)) {
        PyErr_SetString(PyExc_TypeError, "_metadata_cache must be a dict");
        goto fail;
    }
    stats = PyObject_GetAttr(connection, attr_stats);
    if (stats == NULL) {
        goto fail;
    }
    if (!PyDict_Check(stats)) {
        PyErr_SetString(PyExc_TypeError, "_stats must be a dict");
        goto fail;
    }
    if (ddb_move_current_statement_to_slots(cursor, connection) < 0) {
        goto fail;
    }
    ddb_status_t code = ddb_db_prepare(
        (ddb_db_t *)(uintptr_t)db_addr, sql, &stmt_handle);
    if (code != DDB_OK) {
        raise_via_cursor(cursor, code, "ddb_db_prepare");
        goto fail;
    }
    uint64_t affected = 0;
    code = ddb_stmt_rebind_values_execute(stmt_handle, NULL, 0, &affected);
    if (code != DDB_OK) {
        raise_via_cursor(cursor, code, "ddb_stmt_rebind_values_execute");
        goto fail;
    }
    stmt_wrapper = ddb_make_stmt_wrapper(stmt_handle);
    if (stmt_wrapper == NULL) {
        goto fail;
    }
    if (ddb_set_early_dml_state(
            cursor, operation, metadata_cache, stats, affected) < 0) {
        goto fail;
    }
    if (PyObject_SetAttr(cursor, attr_stmt, stmt_wrapper) < 0) {
        goto fail;
    }
    adopted = 1;
    PyObject *entry = PyTuple_Pack(3, py_eight, operation, operation);
    if (entry == NULL) {
        goto fail;
    }
    if (PyDict_SetItem(cache, op_id, entry) < 0) {
        Py_DECREF(entry);
        goto fail;
    }
    Py_DECREF(entry);
    outcome = 1;
    goto cleanup;

fail:
    outcome = -1;
cleanup:
    if (!adopted && stmt_handle != NULL) {
        ddb_stmt_free(&stmt_handle);
    }
    Py_XDECREF(stmt_wrapper);
    Py_XDECREF(stats);
    Py_XDECREF(metadata_cache);
    Py_XDECREF(connection);
    Py_DECREF(op_id);
    if (outcome > 0) {
        Py_RETURN_TRUE;
    }
    if (outcome == 0) {
        Py_RETURN_FALSE;
    }
    return NULL;
}


static int fill_core_param_array(
    PyObject *params,
    ddb_value_t *stack_values,
    size_t stack_capacity,
    ddb_value_t **out_values,
    size_t *out_count,
    int *out_heap);

static PyObject *execute_fast_repeat_with_entry(
    PyObject *cursor,
    PyObject *operation,
    PyObject *parameters,
    PyObject *cache,
    PyObject *entry) {
    if (!PyTuple_Check(entry)) {
        Py_RETURN_FALSE;
    }
    Py_ssize_t entry_len = PyTuple_GET_SIZE(entry);
    if (entry_len != 3 && entry_len != 4) {
        Py_RETURN_FALSE;
    }
    PyObject *frc_obj = PyTuple_GET_ITEM(entry, 0);
    PyObject *op_ref = PyTuple_GET_ITEM(entry, 1);
    PyObject *cached_sql = PyTuple_GET_ITEM(entry, 2);
    if (op_ref != operation) {
        Py_RETURN_FALSE;
    }
    long frc = PyLong_AsLong(frc_obj);
    if (frc == -1 && PyErr_Occurred()) {
        return NULL;
    }
    if (frc != 1 && frc != 2 && frc != 3 && frc != 5 && frc != 8 && frc != 10) {
        Py_RETURN_FALSE;
    }
    if (frc == 5) {
        int zero_parameters = 0;
        if (parameters == Py_None) {
            zero_parameters = 1;
        } else if (PyTuple_Check(parameters)) {
            zero_parameters = (PyTuple_GET_SIZE(parameters) == 0);
        } else if (PyList_Check(parameters)) {
            zero_parameters = (PyList_GET_SIZE(parameters) == 0);
        }
        if (!zero_parameters) {
            Py_RETURN_FALSE;
        }
    } else if (!PyTuple_Check(parameters) && !PyList_Check(parameters)) {
        Py_RETURN_FALSE;
    }

    PyObject *connection = PyObject_GetAttr(cursor, attr_connection);
    if (connection == NULL) {
        return NULL;
    }
    PyObject *closed = PyObject_GetAttr(connection, attr_connection_closed);
    if (closed == NULL) {
        Py_DECREF(connection);
        return NULL;
    }
    int is_closed = (closed == Py_True)
        ? 1
        : (closed == Py_False ? 0 : PyObject_IsTrue(closed));
    Py_DECREF(closed);
    if (is_closed < 0) {
        Py_DECREF(connection);
        return NULL;
    }
    if (is_closed) {
        Py_DECREF(connection);
        Py_RETURN_FALSE;
    }
    int in_explicit_txn = 0;
    PyObject *in_txn_obj = PyObject_GetAttr(connection, attr_in_explicit_txn);
    Py_DECREF(connection);
    if (in_txn_obj == NULL) {
        PyErr_Clear();
    } else {
        if (in_txn_obj == Py_True) {
            in_explicit_txn = 1;
        } else if (in_txn_obj != Py_False) {
            int t = PyObject_IsTrue(in_txn_obj);
            if (t < 0) {
                PyErr_Clear();
            } else {
                in_explicit_txn = t;
            }
        }
        Py_DECREF(in_txn_obj);
    }

    unsigned long long stmt_addr = 0;
    if (entry_len == 4) {
        stmt_addr = PyLong_AsUnsignedLongLong(PyTuple_GET_ITEM(entry, 3));
        if (stmt_addr == 0) {
            if (PyErr_Occurred()) {
                PyErr_Clear();
            }
            Py_RETURN_FALSE;
        }
    } else {
        PyObject *last_sql = PyObject_GetAttr(cursor, attr_last_sql);
        if (last_sql == NULL) {
            return NULL;
        }
        int sql_matches = (last_sql == cached_sql)
            ? 1
            : PyObject_RichCompareBool(last_sql, cached_sql, Py_EQ);
        Py_DECREF(last_sql);
        if (sql_matches < 0) {
            return NULL;
        }
        PyObject *stmt_obj = NULL;
        if (sql_matches) {
            stmt_obj = PyObject_GetAttr(cursor, attr_stmt);
            if (stmt_obj == NULL) {
                return NULL;
            }
        } else {
            PyObject *slots = PyObject_GetAttr(cursor, attr_cursor_stmt_slots);
            if (slots == NULL) {
                return NULL;
            }
            if (PyList_CheckExact(slots)) {
                Py_ssize_t n_slots = PyList_GET_SIZE(slots);
                for (Py_ssize_t i = 0; i < n_slots; i++) {
                    PyObject *slot = PyList_GET_ITEM(slots, i);
                    if (!PyTuple_CheckExact(slot) || PyTuple_GET_SIZE(slot) != 2) {
                        continue;
                    }
                    PyObject *slot_sql = PyTuple_GET_ITEM(slot, 0);
                    int slot_match = (slot_sql == cached_sql)
                        ? 1
                        : PyObject_RichCompareBool(slot_sql, cached_sql, Py_EQ);
                    if (slot_match < 0) {
                        Py_DECREF(slots);
                        return NULL;
                    }
                    if (slot_match) {
                        stmt_obj = PyTuple_GET_ITEM(slot, 1);
                        Py_INCREF(stmt_obj);
                        break;
                    }
                }
            }
            Py_DECREF(slots);
            if (stmt_obj == NULL) {
                Py_RETURN_FALSE;
            }
        }
        if (stmt_obj == Py_None) {
            Py_DECREF(stmt_obj);
            Py_RETURN_FALSE;
        }
        PyObject *stmt_value_obj = PyObject_GetAttr(stmt_obj, attr_stmt_value);
        Py_DECREF(stmt_obj);
        if (stmt_value_obj == NULL) {
            return NULL;
        }
        if (stmt_value_obj == Py_None) {
            Py_DECREF(stmt_value_obj);
            Py_RETURN_FALSE;
        }
        stmt_addr = PyLong_AsUnsignedLongLong(stmt_value_obj);
        Py_DECREF(stmt_value_obj);
        if (stmt_addr == 0) {
            if (PyErr_Occurred()) {
                PyErr_Clear();
            }
            Py_RETURN_FALSE;
        }
    }

    ddb_stmt_t *stmt = (ddb_stmt_t *)(uintptr_t)stmt_addr;
    if (frc == 1 || frc == 2 || frc == 3 || frc == 8) {
        Py_ssize_t param_count = PyTuple_Check(parameters)
            ? PyTuple_GET_SIZE(parameters)
            : PyList_GET_SIZE(parameters);
        uint64_t affected = 0;
        ddb_status_t code = DDB_OK;
        const char *op_name = NULL;
        if (frc == 1) {
            if (param_count != 1) {
                Py_RETURN_FALSE;
            }
            PyObject *p0 = PyTuple_Check(parameters)
                ? PyTuple_GET_ITEM(parameters, 0)
                : PyList_GET_ITEM(parameters, 0);
            if (!PyLong_CheckExact(p0)) {
                Py_RETURN_FALSE;
            }
            int overflow = 0;
            long long v0 = PyLong_AsLongLongAndOverflow(p0, &overflow);
            if (overflow != 0 || (v0 == -1 && PyErr_Occurred())) {
                if (PyErr_Occurred()) {
                    PyErr_Clear();
                }
                Py_RETURN_FALSE;
            }
            if (!in_explicit_txn) {
                Py_BEGIN_ALLOW_THREADS
                code = ddb_stmt_rebind_int64_execute(stmt, (int64_t)v0, &affected);
                Py_END_ALLOW_THREADS
            } else {
                code = ddb_stmt_rebind_int64_execute(stmt, (int64_t)v0, &affected);
            }
            op_name = "ddb_stmt_rebind_int64_execute";
        } else if (frc == 2) {
            if (param_count != 2) {
                Py_RETURN_FALSE;
            }
            PyObject *p0 = PyTuple_Check(parameters)
                ? PyTuple_GET_ITEM(parameters, 0)
                : PyList_GET_ITEM(parameters, 0);
            PyObject *p1 = PyTuple_Check(parameters)
                ? PyTuple_GET_ITEM(parameters, 1)
                : PyList_GET_ITEM(parameters, 1);
            if (!PyUnicode_CheckExact(p0) || !PyLong_CheckExact(p1)) {
                Py_RETURN_FALSE;
            }
            Py_ssize_t text_len = 0;
            const char *text_ptr = PyUnicode_AsUTF8AndSize(p0, &text_len);
            if (text_ptr == NULL) {
                PyErr_Clear();
                Py_RETURN_FALSE;
            }
            int overflow = 0;
            long long v1 = PyLong_AsLongLongAndOverflow(p1, &overflow);
            if (overflow != 0 || (v1 == -1 && PyErr_Occurred())) {
                if (PyErr_Occurred()) {
                    PyErr_Clear();
                }
                Py_RETURN_FALSE;
            }
            if (!in_explicit_txn) {
                Py_BEGIN_ALLOW_THREADS
                code = ddb_stmt_rebind_text_int64_execute(
                    stmt, text_ptr, (size_t)text_len, (int64_t)v1, &affected);
                Py_END_ALLOW_THREADS
            } else {
                code = ddb_stmt_rebind_text_int64_execute(
                    stmt, text_ptr, (size_t)text_len, (int64_t)v1, &affected);
            }
            op_name = "ddb_stmt_rebind_text_int64_execute";
        } else if (frc == 3) {
            if (param_count != 2) {
                Py_RETURN_FALSE;
            }
            PyObject *p0 = PyTuple_Check(parameters)
                ? PyTuple_GET_ITEM(parameters, 0)
                : PyList_GET_ITEM(parameters, 0);
            PyObject *p1 = PyTuple_Check(parameters)
                ? PyTuple_GET_ITEM(parameters, 1)
                : PyList_GET_ITEM(parameters, 1);
            if (!PyLong_CheckExact(p0) || !PyUnicode_CheckExact(p1)) {
                Py_RETURN_FALSE;
            }
            int overflow = 0;
            long long v0 = PyLong_AsLongLongAndOverflow(p0, &overflow);
            if (overflow != 0 || (v0 == -1 && PyErr_Occurred())) {
                if (PyErr_Occurred()) {
                    PyErr_Clear();
                }
                Py_RETURN_FALSE;
            }
            Py_ssize_t text_len = 0;
            const char *text_ptr = PyUnicode_AsUTF8AndSize(p1, &text_len);
            if (text_ptr == NULL) {
                PyErr_Clear();
                Py_RETURN_FALSE;
            }
            if (!in_explicit_txn) {
                Py_BEGIN_ALLOW_THREADS
                code = ddb_stmt_rebind_int64_text_execute(
                    stmt, (int64_t)v0, text_ptr, (size_t)text_len, &affected);
                Py_END_ALLOW_THREADS
            } else {
                code = ddb_stmt_rebind_int64_text_execute(
                    stmt, (int64_t)v0, text_ptr, (size_t)text_len, &affected);
            }
            op_name = "ddb_stmt_rebind_int64_text_execute";
        } else {
            if (!PyTuple_CheckExact(parameters) && !PyList_CheckExact(parameters)) {
                Py_RETURN_FALSE;
            }
            ddb_value_t stack_values[32];
            ddb_value_t *values = NULL;
            size_t value_count = 0;
            int heap = 0;
            int filled = fill_core_param_array(
                parameters,
                stack_values,
                sizeof(stack_values) / sizeof(stack_values[0]),
                &values,
                &value_count,
                &heap);
            if (filled < 0) {
                PyDict_Clear(cache);
                return NULL;
            }
            if (!filled) {
                Py_RETURN_FALSE;
            }
            if (!in_explicit_txn) {
                Py_BEGIN_ALLOW_THREADS
                code = ddb_stmt_rebind_values_execute(stmt, values, value_count, &affected);
                Py_END_ALLOW_THREADS
            } else {
                code = ddb_stmt_rebind_values_execute(stmt, values, value_count, &affected);
            }
            if (heap) {
                PyMem_Free(values);
            }
            op_name = "ddb_stmt_rebind_values_execute";
        }
        if (code != DDB_OK) {
            PyDict_Clear(cache);
            return raise_via_cursor(cursor, code, op_name);
        }
        if (set_fast_repeat_dml_cursor_state(cursor, affected) < 0) {
            PyDict_Clear(cache);
            return NULL;
        }
        Py_RETURN_TRUE;
    }

    PyObject *rows = NULL;
    if (frc == 5) {
        rows = reset_step_fetch_all_row_views_core(stmt, cursor);
    } else {
        rows = execute_fetchall_generic_core(stmt, parameters, cursor);
    }
    if (rows == NULL) {
        PyDict_Clear(cache);
        return NULL;
    }
    if (rows == Py_None) {
        Py_DECREF(rows);
        PyDict_Clear(cache);
        Py_RETURN_FALSE;
    }
    if (set_fast_repeat_cursor_state(cursor, rows) < 0) {
        Py_DECREF(rows);
        PyDict_Clear(cache);
        return NULL;
    }
    Py_DECREF(rows);
    Py_RETURN_TRUE;
}
static PyObject *execute_fast_repeat(PyObject *self, PyObject *args) {
    (void)self;
    PyObject *cursor = NULL;
    PyObject *operation = NULL;
    PyObject *parameters = NULL;
    PyObject *cache = NULL;
    if (!PyArg_ParseTuple(args, "OOOO", &cursor, &operation, &parameters, &cache)) {
        return NULL;
    }
    if (!PyDict_Check(cache)) {
        Py_RETURN_FALSE;
    }
    PyObject *op_id = PyLong_FromVoidPtr(operation);
    if (op_id == NULL) {
        return NULL;
    }
    PyObject *entry = PyDict_GetItem(cache, op_id);
    Py_DECREF(op_id);
    if (entry == NULL) {
        Py_RETURN_FALSE;
    }
    return execute_fast_repeat_with_entry(
        cursor, operation, parameters, cache, entry);
}

static PyObject *execute_fast_repeat_entry(PyObject *self, PyObject *args) {
    (void)self;
    PyObject *cursor = NULL;
    PyObject *operation = NULL;
    PyObject *parameters = NULL;
    PyObject *cache = NULL;
    PyObject *entry = NULL;
    if (!PyArg_ParseTuple(
            args, "OOOOO", &cursor, &operation, &parameters, &cache, &entry)) {
        return NULL;
    }
    if (!PyDict_Check(cache)) {
        Py_RETURN_FALSE;
    }
    return execute_fast_repeat_with_entry(
        cursor, operation, parameters, cache, entry);
}


static PyObject *step_fetch_all_row_views(PyObject *self, PyObject *args) {
    unsigned long long stmt_addr = 0;
    if (!PyArg_ParseTuple(args, "K", &stmt_addr)) {
        return NULL;
    }
    if (stmt_addr == 0) {
        PyErr_SetString(PyExc_ValueError, "statement pointer is null");
        return NULL;
    }

    ddb_stmt_t *stmt = (ddb_stmt_t *)(uintptr_t)stmt_addr;
    uint8_t has_row = 0;
    ddb_status_t code = ddb_stmt_step(stmt, &has_row);
    if (code != DDB_OK) {
        return raise_decentdb_error(code, "ddb_stmt_step");
    }
    if (has_row == 0) {
        return PyList_New(0);
    }

    const ddb_value_view_t *values = NULL;
    size_t row_count = 0;
    size_t column_count = 0;
    Py_BEGIN_ALLOW_THREADS
    code = ddb_stmt_fetch_row_views(stmt, 1, 0, &values, &row_count, &column_count);
    Py_END_ALLOW_THREADS
    if (code != DDB_OK) {
        return raise_decentdb_error(code, "ddb_stmt_fetch_row_views");
    }
    return decode_known_fast_matrix(values, row_count, column_count);
}

static PyObject *bind_float64_float64_fetch_all_row_views(PyObject *self, PyObject *args) {
    unsigned long long stmt_addr = 0;
    double first_value = 0.0;
    double second_value = 0.0;
    if (!PyArg_ParseTuple(args, "Kdd", &stmt_addr, &first_value, &second_value)) {
        return NULL;
    }
    if (stmt_addr == 0) {
        PyErr_SetString(PyExc_ValueError, "statement pointer is null");
        return NULL;
    }

    ddb_stmt_t *stmt = (ddb_stmt_t *)(uintptr_t)stmt_addr;
    ddb_status_t code = ddb_stmt_bind_float64(stmt, 1, first_value);
    if (code != DDB_OK) {
        return raise_decentdb_error(code, "ddb_stmt_bind_float64");
    }
    code = ddb_stmt_bind_float64(stmt, 2, second_value);
    if (code != DDB_OK) {
        return raise_decentdb_error(code, "ddb_stmt_bind_float64");
    }
    uint8_t has_row = 0;
    Py_BEGIN_ALLOW_THREADS
    code = ddb_stmt_step(stmt, &has_row);
    Py_END_ALLOW_THREADS
    if (code != DDB_OK) {
        return raise_decentdb_error(code, "ddb_stmt_step");
    }
    if (has_row == 0) {
        return PyList_New(0);
    }

    const ddb_value_view_t *values = NULL;
    size_t row_count = 0;
    size_t column_count = 0;
    Py_BEGIN_ALLOW_THREADS
    code = ddb_stmt_fetch_row_views(stmt, 1, 0, &values, &row_count, &column_count);
    Py_END_ALLOW_THREADS
    if (code != DDB_OK) {
        return raise_decentdb_error(code, "ddb_stmt_fetch_row_views");
    }
    return decode_known_fast_matrix(values, row_count, column_count);
}

static PyObject *bind_text_i64_step(PyObject *self, PyObject *args) {
    unsigned long long stmt_addr = 0;
    const char *text_ptr = NULL;
    Py_ssize_t text_len = 0;
    long long id_value = 0;
    if (!PyArg_ParseTuple(args, "Ks#L", &stmt_addr, &text_ptr, &text_len, &id_value)) {
        return NULL;
    }
    if (stmt_addr == 0) {
        PyErr_SetString(PyExc_ValueError, "statement pointer is null");
        return NULL;
    }

    ddb_stmt_t *stmt = (ddb_stmt_t *)(uintptr_t)stmt_addr;
    ddb_status_t code = ddb_stmt_bind_text(stmt, 1, text_ptr, (size_t)text_len);
    if (code != DDB_OK) {
        return raise_decentdb_error(code, "ddb_stmt_bind_text");
    }
    code = ddb_stmt_bind_int64(stmt, 2, (int64_t)id_value);
    if (code != DDB_OK) {
        return raise_decentdb_error(code, "ddb_stmt_bind_int64");
    }
    uint8_t has_row = 0;
    Py_BEGIN_ALLOW_THREADS
    code = ddb_stmt_step(stmt, &has_row);
    Py_END_ALLOW_THREADS
    if (code != DDB_OK) {
        return raise_decentdb_error(code, "ddb_stmt_step");
    }
    return PyBool_FromLong((long)(has_row != 0));
}

static PyObject *bind_i64_text_step_affected(PyObject *self, PyObject *args) {
    unsigned long long stmt_addr = 0;
    long long id_value = 0;
    const char *text_ptr = NULL;
    Py_ssize_t text_len = 0;
    if (!PyArg_ParseTuple(args, "KLs#", &stmt_addr, &id_value, &text_ptr, &text_len)) {
        return NULL;
    }
    if (stmt_addr == 0) {
        PyErr_SetString(PyExc_ValueError, "statement pointer is null");
        return NULL;
    }

    ddb_stmt_t *stmt = (ddb_stmt_t *)(uintptr_t)stmt_addr;
    ddb_status_t code = ddb_stmt_bind_int64(stmt, 1, (int64_t)id_value);
    if (code != DDB_OK) {
        return raise_decentdb_error(code, "ddb_stmt_bind_int64");
    }
    code = ddb_stmt_bind_text(stmt, 2, text_ptr, (size_t)text_len);
    if (code != DDB_OK) {
        return raise_decentdb_error(code, "ddb_stmt_bind_text");
    }
    uint8_t has_row = 0;
    Py_BEGIN_ALLOW_THREADS
    code = ddb_stmt_step(stmt, &has_row);
    Py_END_ALLOW_THREADS
    if (code != DDB_OK) {
        return raise_decentdb_error(code, "ddb_stmt_step");
    }
    uint64_t affected = 0;
    code = ddb_stmt_affected_rows(stmt, &affected);
    if (code != DDB_OK) {
        return raise_decentdb_error(code, "ddb_stmt_affected_rows");
    }
    PyObject *result = PyTuple_New(2);
    if (result == NULL) {
        return NULL;
    }
    PyTuple_SET_ITEM(result, 0, PyLong_FromUnsignedLongLong((unsigned long long)affected));
    PyTuple_SET_ITEM(result, 1, PyBool_FromLong((long)(has_row != 0)));
    return result;
}

static PyObject *reset_bind_i64_text_step_affected(PyObject *self, PyObject *args) {
    unsigned long long stmt_addr = 0;
    long long id_value = 0;
    const char *text_ptr = NULL;
    Py_ssize_t text_len = 0;
    if (!PyArg_ParseTuple(args, "KLs#", &stmt_addr, &id_value, &text_ptr, &text_len)) {
        return NULL;
    }
    if (stmt_addr == 0) {
        PyErr_SetString(PyExc_ValueError, "statement pointer is null");
        return NULL;
    }

    ddb_stmt_t *stmt = (ddb_stmt_t *)(uintptr_t)stmt_addr;
    uint64_t affected = 0;
    ddb_status_t code = ddb_stmt_rebind_int64_text_execute(
        stmt, (int64_t)id_value, text_ptr, (size_t)text_len, &affected);
    if (code != DDB_OK) {
        return raise_decentdb_error(code, "ddb_stmt_rebind_int64_text_execute");
    }
    PyObject *result = PyTuple_New(2);
    if (result == NULL) {
        return NULL;
    }
    PyTuple_SET_ITEM(result, 0, PyLong_FromUnsignedLongLong((unsigned long long)affected));
    PyTuple_SET_ITEM(result, 1, Py_False);
    Py_INCREF(Py_False);
    return result;
}

static PyObject *bind_text_i64_step_affected(PyObject *self, PyObject *args) {
    unsigned long long stmt_addr = 0;
    const char *text_ptr = NULL;
    Py_ssize_t text_len = 0;
    long long id_value = 0;
    if (!PyArg_ParseTuple(args, "Ks#L", &stmt_addr, &text_ptr, &text_len, &id_value)) {
        return NULL;
    }
    if (stmt_addr == 0) {
        PyErr_SetString(PyExc_ValueError, "statement pointer is null");
        return NULL;
    }

    ddb_stmt_t *stmt = (ddb_stmt_t *)(uintptr_t)stmt_addr;
    ddb_status_t code = ddb_stmt_bind_text(stmt, 1, text_ptr, (size_t)text_len);
    if (code != DDB_OK) {
        return raise_decentdb_error(code, "ddb_stmt_bind_text");
    }
    code = ddb_stmt_bind_int64(stmt, 2, (int64_t)id_value);
    if (code != DDB_OK) {
        return raise_decentdb_error(code, "ddb_stmt_bind_int64");
    }
    uint8_t has_row = 0;
    Py_BEGIN_ALLOW_THREADS
    code = ddb_stmt_step(stmt, &has_row);
    Py_END_ALLOW_THREADS
    if (code != DDB_OK) {
        return raise_decentdb_error(code, "ddb_stmt_step");
    }
    uint64_t affected = 0;
    code = ddb_stmt_affected_rows(stmt, &affected);
    if (code != DDB_OK) {
        return raise_decentdb_error(code, "ddb_stmt_affected_rows");
    }
    PyObject *result = PyTuple_New(2);
    if (result == NULL) {
        return NULL;
    }
    PyTuple_SET_ITEM(result, 0, PyLong_FromUnsignedLongLong((unsigned long long)affected));
    PyTuple_SET_ITEM(result, 1, PyBool_FromLong((long)(has_row != 0)));
    return result;
}

static PyObject *reset_bind_text_i64_step_affected(PyObject *self, PyObject *args) {
    unsigned long long stmt_addr = 0;
    const char *text_ptr = NULL;
    Py_ssize_t text_len = 0;
    long long id_value = 0;
    if (!PyArg_ParseTuple(args, "Ks#L", &stmt_addr, &text_ptr, &text_len, &id_value)) {
        return NULL;
    }
    if (stmt_addr == 0) {
        PyErr_SetString(PyExc_ValueError, "statement pointer is null");
        return NULL;
    }

    ddb_stmt_t *stmt = (ddb_stmt_t *)(uintptr_t)stmt_addr;
    uint64_t affected = 0;
    ddb_status_t code = ddb_stmt_rebind_text_int64_execute(
        stmt, text_ptr, (size_t)text_len, (int64_t)id_value, &affected);
    if (code != DDB_OK) {
        return raise_decentdb_error(code, "ddb_stmt_rebind_text_int64_execute");
    }
    PyObject *result = PyTuple_New(2);
    if (result == NULL) {
        return NULL;
    }
    PyTuple_SET_ITEM(result, 0, PyLong_FromUnsignedLongLong((unsigned long long)affected));
    PyTuple_SET_ITEM(result, 1, Py_False);
    Py_INCREF(Py_False);
    return result;
}

static PyObject *bind_text_fetch_all_row_views(PyObject *self, PyObject *args) {
    unsigned long long stmt_addr = 0;
    const char *text_ptr = NULL;
    Py_ssize_t text_len = 0;
    if (!PyArg_ParseTuple(args, "Ks#", &stmt_addr, &text_ptr, &text_len)) {
        return NULL;
    }
    if (stmt_addr == 0) {
        PyErr_SetString(PyExc_ValueError, "statement pointer is null");
        return NULL;
    }

    const ddb_value_view_t *values = NULL;
    size_t row_count = 0;
    size_t column_count = 0;
    uint8_t has_row = 0;
    ddb_status_t code = ddb_stmt_bind_text_step_row_view(
        (ddb_stmt_t *)(uintptr_t)stmt_addr,
        1,
        text_ptr,
        (size_t)text_len,
        &values,
        &column_count,
        &has_row);
    if (code != DDB_OK) {
        return raise_decentdb_error(code, "ddb_stmt_bind_text_step_row_view");
    }
    if (has_row == 0) {
        return PyList_New(0);
    }

    Py_BEGIN_ALLOW_THREADS
    code = ddb_stmt_fetch_row_views(
        (ddb_stmt_t *)(uintptr_t)stmt_addr, 1, 0, &values, &row_count, &column_count);
    Py_END_ALLOW_THREADS
    if (code != DDB_OK) {
        return raise_decentdb_error(code, "ddb_stmt_fetch_row_views");
    }
    return decode_known_fast_matrix(values, row_count, column_count);
}

/* Collect all rows from first_row + iterator into flat type-separated arrays,
   then call ddb_stmt_execute_batch_typed in a single FFI crossing. */
static PyObject *execute_batch_typed_collected(PyObject *self, PyObject *args) {
    unsigned long long stmt_addr = 0;
    PyObject *first_row = NULL;
    PyObject *rows_iterable = NULL;
    const char *signature = NULL;
    if (!PyArg_ParseTuple(args, "KOOs", &stmt_addr, &first_row, &rows_iterable, &signature)) {
        return NULL;
    }
    if (stmt_addr == 0) {
        PyErr_SetString(PyExc_ValueError, "statement pointer is null");
        return NULL;
    }
    if (signature == NULL || signature[0] == '\0') {
        PyErr_SetString(PyExc_ValueError, "signature must not be empty");
        return NULL;
    }

    const Py_ssize_t sig_len = (Py_ssize_t)strlen(signature);

    /* Count typed columns per row. */
    int i_per_row = 0, f_per_row = 0, t_per_row = 0;
    for (Py_ssize_t c = 0; c < sig_len; c++) {
        switch (signature[c]) {
            case 'i': i_per_row++; break;
            case 'f': f_per_row++; break;
            case 't': t_per_row++; break;
            default:
                PyErr_Format(PyExc_ValueError,
                    "unsupported signature character '%c'", signature[c]);
                return NULL;
        }
    }

    /* Collect rows into a Python list so strings stay alive. */
    PyObject *rows_list = PyList_New(0);
    if (rows_list == NULL) return NULL;
    if (PyList_Append(rows_list, first_row) < 0) {
        Py_DECREF(rows_list);
        return NULL;
    }
    PyObject *iterator = PyObject_GetIter(rows_iterable);
    if (iterator == NULL) { Py_DECREF(rows_list); return NULL; }
    PyObject *row = NULL;
    while ((row = PyIter_Next(iterator)) != NULL) {
        if (PyList_Append(rows_list, row) < 0) {
            Py_DECREF(row); Py_DECREF(iterator); Py_DECREF(rows_list);
            return NULL;
        }
        Py_DECREF(row);
    }
    Py_DECREF(iterator);
    if (PyErr_Occurred()) { Py_DECREF(rows_list); return NULL; }

    Py_ssize_t row_count = PyList_GET_SIZE(rows_list);

    /* Allocate flat arrays. */
    int64_t *i64_vals = NULL;
    double  *f64_vals = NULL;
    const char **text_ptrs = NULL;
    size_t  *text_lens = NULL;

    if (i_per_row > 0) {
        i64_vals = (int64_t *)malloc((size_t)row_count * (size_t)i_per_row * sizeof(int64_t));
        if (!i64_vals) { Py_DECREF(rows_list); return PyErr_NoMemory(); }
    }
    if (f_per_row > 0) {
        f64_vals = (double *)malloc((size_t)row_count * (size_t)f_per_row * sizeof(double));
        if (!f64_vals) { free(i64_vals); Py_DECREF(rows_list); return PyErr_NoMemory(); }
    }
    if (t_per_row > 0) {
        text_ptrs = (const char **)malloc((size_t)row_count * (size_t)t_per_row * sizeof(const char *));
        text_lens = (size_t *)malloc((size_t)row_count * (size_t)t_per_row * sizeof(size_t));
        if (!text_ptrs || !text_lens) {
            free(i64_vals); free(f64_vals); free(text_ptrs); free(text_lens);
            Py_DECREF(rows_list); return PyErr_NoMemory();
        }
    }

    /* Extract values from each row. */
    for (Py_ssize_t r = 0; r < row_count; r++) {
        PyObject *cur_row = PyList_GET_ITEM(rows_list, r);
        PyObject *row_fast = PySequence_Fast(cur_row, "each row must be a sequence");
        if (row_fast == NULL) goto extract_error;
        if (PySequence_Fast_GET_SIZE(row_fast) != sig_len) {
            Py_DECREF(row_fast);
            PyErr_Format(PyExc_ValueError,
                "each row must contain %zd values", sig_len);
            goto extract_error;
        }
        int i_idx = 0, f_idx = 0, t_idx = 0;
        for (Py_ssize_t c = 0; c < sig_len; c++) {
            PyObject *value = PySequence_Fast_GET_ITEM(row_fast, c);
            switch (signature[c]) {
                case 'i': {
                    int64_t v = (int64_t)PyLong_AsLongLong(value);
                    if (v == -1 && PyErr_Occurred()) {
                        Py_DECREF(row_fast); goto extract_error;
                    }
                    i64_vals[r * i_per_row + i_idx] = v;
                    i_idx++;
                    break;
                }
                case 'f': {
                    double v = PyFloat_AsDouble(value);
                    if (v == -1.0 && PyErr_Occurred()) {
                        Py_DECREF(row_fast); goto extract_error;
                    }
                    f64_vals[r * f_per_row + f_idx] = v;
                    f_idx++;
                    break;
                }
                case 't': {
                    Py_ssize_t tlen = 0;
                    const char *tptr = PyUnicode_AsUTF8AndSize(value, &tlen);
                    if (tptr == NULL) {
                        Py_DECREF(row_fast); goto extract_error;
                    }
                    text_ptrs[r * t_per_row + t_idx] = tptr;
                    text_lens[r * t_per_row + t_idx] = (size_t)tlen;
                    t_idx++;
                    break;
                }
            }
        }
        Py_DECREF(row_fast);
    }

    /* Single FFI call for the entire batch. */
    ddb_stmt_t *stmt = (ddb_stmt_t *)(uintptr_t)stmt_addr;
    uint64_t total_affected = 0;
    ddb_status_t code = ddb_stmt_execute_batch_typed(
        stmt,
        (size_t)row_count,
        signature,
        i64_vals,
        f64_vals,
        text_ptrs,
        text_lens,
        &total_affected);

    free(i64_vals); free(f64_vals); free(text_ptrs); free(text_lens);
    Py_DECREF(rows_list);

    if (code != DDB_OK) {
        return raise_decentdb_error(code, "ddb_stmt_execute_batch_typed");
    }
    return PyLong_FromUnsignedLongLong(total_affected);

extract_error:
    free(i64_vals); free(f64_vals); free(text_ptrs); free(text_lens);
    Py_DECREF(rows_list);
    return NULL;
}

/* -------------------------------------------------------------------------
 * Generic, schema-agnostic decode / bind / execute helpers.
 *
 * These entry points are intentionally ignorant of table schemas: they accept
 * any column count and any DecentDB value tag. Python objects are only touched
 * while the GIL is held; the native ddb_* calls that can block or dominate the
 * CPU run with the GIL released.
 * ---------------------------------------------------------------------- */

static PyObject *g_decimal_type = NULL;
static PyObject *g_decimal_ten = NULL;

static int ensure_decimal_helpers(void) {
    if (g_decimal_type != NULL && g_decimal_ten != NULL) {
        return 0;
    }
    PyObject *module = PyImport_ImportModule("decimal");
    if (module == NULL) {
        return -1;
    }
    g_decimal_type = PyObject_GetAttrString(module, "Decimal");
    Py_DECREF(module);
    if (g_decimal_type == NULL) {
        return -1;
    }
    g_decimal_ten = PyObject_CallFunction(g_decimal_type, "i", 10);
    if (g_decimal_ten == NULL) {
        return -1;
    }
    return 0;
}

static PyObject *decode_timestamp_micros_value(int64_t micros) {
    int64_t seconds = micros / 1000000;
    int64_t sub_micros = micros % 1000000;
    if (sub_micros < 0) {
        sub_micros += 1000000;
        seconds -= 1;
    }
    int64_t days = seconds / 86400;
    int64_t seconds_of_day = seconds % 86400;
    if (seconds_of_day < 0) {
        seconds_of_day += 86400;
        days -= 1;
    }
    int64_t z = days + 719468;
    int64_t era = (z >= 0 ? z : z - 146096) / 146097;
    uint64_t doe = (uint64_t)(z - era * 146097);
    uint64_t yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    int64_t year = (int64_t)yoe + era * 400;
    uint64_t doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    int64_t mp = (int64_t)((5 * doy + 2) / 153);
    int64_t day = (int64_t)doy - (153 * mp + 2) / 5 + 1;
    int64_t month = mp + (mp < 10 ? 3 : -9);
    year += month <= 2;
    int hour = (int)(seconds_of_day / 3600);
    int minute = (int)((seconds_of_day % 3600) / 60);
    int second = (int)(seconds_of_day % 60);
    return PyDateTimeAPI->DateTime_FromDateAndTime(
        (int)year,
        (int)month,
        (int)day,
        hour,
        minute,
        second,
        (int)sub_micros,
        PyDateTime_TimeZone_UTC,
        PyDateTimeAPI->DateTimeType);
}

static PyObject *decode_decimal_value(int64_t scaled, unsigned int scale) {
    if (ensure_decimal_helpers() < 0) {
        return NULL;
    }
    PyObject *scaled_obj = PyObject_CallFunction(g_decimal_type, "L", (long long)scaled);
    if (scaled_obj == NULL) {
        return NULL;
    }
    PyObject *scale_obj = PyLong_FromUnsignedLong(scale);
    if (scale_obj == NULL) {
        Py_DECREF(scaled_obj);
        return NULL;
    }
    PyObject *power = PyNumber_Power(g_decimal_ten, scale_obj, Py_None);
    Py_DECREF(scale_obj);
    if (power == NULL) {
        Py_DECREF(scaled_obj);
        return NULL;
    }
    PyObject *result = PyNumber_TrueDivide(scaled_obj, power);
    Py_DECREF(scaled_obj);
    Py_DECREF(power);
    return result;
}

static PyObject *decode_time_micros_value(int64_t micros) {
    int64_t seconds = micros / 1000000;
    int64_t sub_micros = micros % 1000000;
    if (sub_micros < 0) {
        sub_micros += 1000000;
        seconds -= 1;
    }
    int64_t minutes = seconds / 60;
    int second = (int)(seconds % 60);
    if (second < 0) {
        second += 60;
        minutes -= 1;
    }
    int64_t hours = minutes / 60;
    int minute = (int)(minutes % 60);
    if (minute < 0) {
        minute += 60;
        hours -= 1;
    }
    int hour = (int)(hours % 24);
    if (hour < 0) {
        hour += 24;
    }
    return PyTime_FromTime(hour, minute, second, (int)sub_micros);
}

static PyObject *decode_value_generic(const ddb_value_view_t *value) {
    switch (value->tag) {
        case DDB_VALUE_NULL:
            Py_RETURN_NONE;
        case DDB_VALUE_INT64:
            return PyLong_FromLongLong(value->int64_value);
        case DDB_VALUE_FLOAT64:
            return PyFloat_FromDouble(value->float64_value);
        case DDB_VALUE_BOOL:
            return PyBool_FromLong(value->bool_value != 0);
        case DDB_VALUE_TEXT:
            if (value->data == NULL || value->len == 0) {
                return PyUnicode_New(0, 127);
            }
            return PyUnicode_DecodeUTF8(
                (const char *)value->data,
                (Py_ssize_t)value->len,
                "strict");
        case DDB_VALUE_BLOB:
        case DDB_VALUE_GEOMETRY:
        case DDB_VALUE_GEOGRAPHY:
            if (value->data == NULL || value->len == 0) {
                return PyBytes_FromStringAndSize("", 0);
            }
            return PyBytes_FromStringAndSize(
                (const char *)value->data,
                (Py_ssize_t)value->len);
        case DDB_VALUE_DECIMAL:
            return decode_decimal_value(value->decimal_scaled, value->decimal_scale);
        case DDB_VALUE_UUID:
            return PyBytes_FromStringAndSize((const char *)value->uuid_bytes, 16);
        case DDB_VALUE_TIMESTAMP_MICROS:
            return decode_timestamp_micros_value(value->timestamp_micros);
        case DDB_VALUE_TIMESTAMPTZ_MICROS:
            return decode_timestamp_micros_value(value->timestamptz_micros);
        case DDB_VALUE_DATE:
            return decode_date_days_value(value->date_days);
        case DDB_VALUE_TIME:
            return decode_time_micros_value(value->time_micros);
        default:
            PyErr_Format(
                PyExc_ValueError,
                "generic decoder does not support DecentDB value tag %u",
                (unsigned int)value->tag);
            return NULL;
    }
}

static PyObject *decode_row_generic_values(
    const ddb_value_view_t *values,
    size_t columns) {
    PyObject *tuple = PyTuple_New((Py_ssize_t)columns);
    if (tuple == NULL) {
        return NULL;
    }
    for (size_t column = 0; column < columns; column++) {
        const ddb_value_view_t *value = values + column;
        PyObject *item;
        /* Fast paths for the scalar tags dominate real result sets; the
         * switch keeps the per-value overhead close to the CPython
         * constructor cost. Rich types delegate to the shared decoder. */
        switch (value->tag) {
            case DDB_VALUE_NULL:
                item = Py_None;
                Py_INCREF(item);
                break;
            case DDB_VALUE_INT64:
                item = PyLong_FromLongLong(value->int64_value);
                break;
            case DDB_VALUE_FLOAT64:
                item = PyFloat_FromDouble(value->float64_value);
                break;
            case DDB_VALUE_BOOL:
                item = PyBool_FromLong(value->bool_value != 0);
                break;
            case DDB_VALUE_TEXT:
                if (value->data == NULL || value->len == 0) {
                    item = PyUnicode_New(0, 127);
                } else {
                    item = PyUnicode_FromStringAndSize(
                        (const char *)value->data, (Py_ssize_t)value->len);
                }
                break;
            case DDB_VALUE_BLOB:
            case DDB_VALUE_GEOMETRY:
            case DDB_VALUE_GEOGRAPHY:
                item = PyBytes_FromStringAndSize(
                    value->data == NULL ? "" : (const char *)value->data,
                    value->data == NULL ? 0 : (Py_ssize_t)value->len);
                break;
            default:
                item = decode_value_generic(value);
                break;
        }
        if (item == NULL) {
            Py_DECREF(tuple);
            return NULL;
        }
        PyTuple_SET_ITEM(tuple, (Py_ssize_t)column, item);
    }
    return tuple;
}

static PyObject *decode_matrix_generic_values(
    const ddb_value_view_t *values,
    size_t row_count,
    size_t columns) {
    if (row_count == 0) {
        return PyList_New(0);
    }
    if (values == NULL) {
        PyErr_SetString(PyExc_ValueError, "matrix pointer is null");
        return NULL;
    }
    PyObject *rows = PyList_New((Py_ssize_t)row_count);
    if (rows == NULL) {
        return NULL;
    }
    for (size_t row = 0; row < row_count; row++) {
        PyObject *tuple = decode_row_generic_values(
            values + row * columns, columns);
        if (tuple == NULL) {
            Py_DECREF(rows);
            return NULL;
        }
        PyList_SET_ITEM(rows, (Py_ssize_t)row, tuple);
    }
    return rows;
}

static PyObject *decode_row_generic(PyObject *self, PyObject *args) {
    (void)self;
    unsigned long long addr = 0;
    Py_ssize_t columns = 0;
    if (!PyArg_ParseTuple(args, "Kn", &addr, &columns)) {
        return NULL;
    }
    if (addr == 0) {
        PyErr_SetString(PyExc_ValueError, "row pointer is null");
        return NULL;
    }
    if (columns < 0) {
        PyErr_SetString(PyExc_ValueError, "column count must not be negative");
        return NULL;
    }
    return decode_row_generic_values(
        (const ddb_value_view_t *)(uintptr_t)addr, (size_t)columns);
}

static PyObject *decode_matrix_generic(PyObject *self, PyObject *args) {
    (void)self;
    unsigned long long addr = 0;
    Py_ssize_t row_count = 0;
    Py_ssize_t columns = 0;
    if (!PyArg_ParseTuple(args, "Knn", &addr, &row_count, &columns)) {
        return NULL;
    }
    if (row_count < 0 || columns < 0) {
        PyErr_SetString(PyExc_ValueError, "row/column count must not be negative");
        return NULL;
    }
    return decode_matrix_generic_values(
        (const ddb_value_view_t *)(uintptr_t)addr,
        (size_t)row_count,
        (size_t)columns);
}

static PyObject *raise_via_cursor(
    PyObject *cursor,
    ddb_status_t code,
    const char *context) {
    PyObject *result = PyObject_CallMethod(
        cursor, "_native_raise_error", "is", (int)code, context);
    if (result == NULL) {
        return NULL;
    }
    Py_DECREF(result);
    PyErr_Format(
        PyExc_RuntimeError,
        "DecentDB error %u in %s",
        (unsigned int)code,
        context);
    return NULL;
}

static int call_bind_fallback(PyObject *cursor, Py_ssize_t index, PyObject *param) {
    PyObject *result = PyObject_CallMethod(
        cursor, "_native_bind_param", "nO", index, param);
    if (result == NULL) {
        return -1;
    }
    Py_DECREF(result);
    return 0;
}

static int bind_param_generic(
    ddb_stmt_t *stmt,
    Py_ssize_t index_1_based,
    PyObject *param,
    PyObject *cursor) {
    if (param == Py_None) {
        return (int)ddb_stmt_bind_null(stmt, (size_t)index_1_based);
    }
    if (PyBool_Check(param)) {
        return (int)ddb_stmt_bind_bool(
            stmt, (size_t)index_1_based, param == Py_True ? 1 : 0);
    }
    if (PyLong_Check(param)) {
        long long value = PyLong_AsLongLong(param);
        if (value == -1 && PyErr_Occurred()) {
            return -1;
        }
        return (int)ddb_stmt_bind_int64(stmt, (size_t)index_1_based, (int64_t)value);
    }
    if (PyFloat_Check(param)) {
        double value = PyFloat_AsDouble(param);
        if (value == -1.0 && PyErr_Occurred()) {
            return -1;
        }
        return (int)ddb_stmt_bind_float64(stmt, (size_t)index_1_based, value);
    }
    if (PyUnicode_Check(param)) {
        Py_ssize_t length = 0;
        const char *data = PyUnicode_AsUTF8AndSize(param, &length);
        if (data == NULL) {
            return -1;
        }
        return (int)ddb_stmt_bind_text(
            stmt, (size_t)index_1_based, data, (size_t)length);
    }
    if (PyBytes_Check(param)) {
        return (int)ddb_stmt_bind_blob(
            stmt,
            (size_t)index_1_based,
            (const uint8_t *)PyBytes_AS_STRING(param),
            (size_t)PyBytes_GET_SIZE(param));
    }
    if (PyByteArray_Check(param)) {
        return (int)ddb_stmt_bind_blob(
            stmt,
            (size_t)index_1_based,
            (const uint8_t *)PyByteArray_AS_STRING(param),
            (size_t)PyByteArray_GET_SIZE(param));
    }
    if (PyMemoryView_Check(param) || PyObject_CheckBuffer(param)) {
        Py_buffer view;
        if (PyObject_GetBuffer(param, &view, PyBUF_SIMPLE) < 0) {
            return -1;
        }
        ddb_status_t code = ddb_stmt_bind_blob(
            stmt,
            (size_t)index_1_based,
            (const uint8_t *)view.buf,
            (size_t)view.len);
        PyBuffer_Release(&view);
        return (int)code;
    }
    if (call_bind_fallback(cursor, index_1_based, param) < 0) {
        return -1;
    }
    return (int)DDB_OK;
}

static int bind_params_generic(
    ddb_stmt_t *stmt,
    PyObject *params,
    PyObject *cursor) {
    PyObject *fast = PySequence_Fast(params, "parameters must be a sequence");
    if (fast == NULL) {
        return -1;
    }
    Py_ssize_t count = PySequence_Fast_GET_SIZE(fast);
    int result = 0;
    for (Py_ssize_t index = 0; index < count; index++) {
        PyObject *param = PySequence_Fast_GET_ITEM(fast, index);
        int code = bind_param_generic(stmt, index + 1, param, cursor);
        if (code < 0) {
            result = -1;
            break;
        }
        if (code != (int)DDB_OK) {
            result = code;
            break;
        }
    }
    Py_DECREF(fast);
    return result;
}

static int reset_and_bind_params(
    ddb_stmt_t *stmt,
    PyObject *params,
    PyObject *cursor,
    int clear_bindings) {
    ddb_status_t code = ddb_stmt_reset(stmt);
    if (code != DDB_OK) {
        return (int)(-((int)code) - 1);
    }
    if (clear_bindings) {
        code = ddb_stmt_clear_bindings(stmt);
        if (code != DDB_OK) {
            return (int)(-((int)code) - 1);
        }
    }
    return bind_params_generic(stmt, params, cursor);
}

static int fill_core_value(PyObject *param, ddb_value_t *slot) {
    if (param == Py_None) {
        slot->tag = DDB_VALUE_NULL;
        return 1;
    }
    if (PyBool_Check(param)) {
        slot->tag = DDB_VALUE_BOOL;
        slot->bool_value = param == Py_True ? 1 : 0;
        return 1;
    }
    if (PyLong_Check(param)) {
        long long value = PyLong_AsLongLong(param);
        if (value == -1 && PyErr_Occurred()) {
            return -1;
        }
        slot->tag = DDB_VALUE_INT64;
        slot->int64_value = (int64_t)value;
        return 1;
    }
    if (PyFloat_Check(param)) {
        double value = PyFloat_AsDouble(param);
        if (value == -1.0 && PyErr_Occurred()) {
            return -1;
        }
        slot->tag = DDB_VALUE_FLOAT64;
        slot->float64_value = value;
        return 1;
    }
    if (PyUnicode_Check(param)) {
        Py_ssize_t length = 0;
        const char *data = PyUnicode_AsUTF8AndSize(param, &length);
        if (data == NULL) {
            return -1;
        }
        slot->tag = DDB_VALUE_TEXT;
        slot->data = (uint8_t *)data;
        slot->len = (size_t)length;
        return 1;
    }
    if (PyBytes_Check(param)) {
        slot->tag = DDB_VALUE_BLOB;
        slot->data = (uint8_t *)PyBytes_AS_STRING(param);
        slot->len = (size_t)PyBytes_GET_SIZE(param);
        return 1;
    }
    /* Mutable buffers and rich Python types take the fallback binder. */
    return 0;
}

/* Fill a caller-supplied ddb_value_t slice from an exact tuple. */
static int fill_core_param_slice_tuple(
    PyObject *tuple,
    Py_ssize_t count,
    ddb_value_t *values) {
    for (Py_ssize_t index = 0; index < count; index++) {
        int rc = fill_core_value(PyTuple_GET_ITEM(tuple, index), &values[index]);
        if (rc <= 0) {
            return rc;
        }
    }
    return 1;
}

/* Fill a ddb_value_t array for the mixed-row fast path.
 *
 * Returns 1 when every parameter uses an immutable scalar tag (NULL / BOOL /
 * INT64 / FLOAT64 / TEXT / BLOB), 0 when the caller must fall back to the
 * per-parameter binder, and -1 when a Python conversion failed. The array is
 * either the caller's stack buffer or a PyMem_Malloc buffer returned through
 * out_heap (caller frees with PyMem_Free).
 */
static int fill_core_param_array(
    PyObject *params,
    ddb_value_t *stack_values,
    size_t stack_capacity,
    ddb_value_t **out_values,
    size_t *out_count,
    int *out_heap) {
    PyObject *fast = PySequence_Fast(params, "parameters must be a sequence");
    if (fast == NULL) {
        return -1;
    }
    Py_ssize_t count = PySequence_Fast_GET_SIZE(fast);
    if (count < 0) {
        Py_DECREF(fast);
        return -1;
    }
    ddb_value_t *values = stack_values;
    *out_heap = 0;
    if ((size_t)count > stack_capacity) {
        values = (ddb_value_t *)PyMem_Malloc((size_t)count * sizeof(ddb_value_t));
        if (values == NULL) {
            Py_DECREF(fast);
            PyErr_NoMemory();
            return -1;
        }
        *out_heap = 1;
    }
    for (Py_ssize_t index = 0; index < count; index++) {
        int rc = fill_core_value(PySequence_Fast_GET_ITEM(fast, index), &values[index]);
        if (rc < 0) {
            if (*out_heap) {
                PyMem_Free(values);
            }
            Py_DECREF(fast);
            return -1;
        }
        if (rc == 0) {
            if (*out_heap) {
                PyMem_Free(values);
            }
            *out_values = NULL;
            *out_count = 0;
            Py_DECREF(fast);
            return 0;
        }
    }
    Py_DECREF(fast);
    *out_values = values;
    *out_count = (size_t)count;
    return 1;
}

static PyObject *execute_generic(PyObject *self, PyObject *args) {
    (void)self;
    unsigned long long stmt_addr = 0;
    PyObject *params = NULL;
    PyObject *cursor = NULL;
    int clear_bindings = 1;
    int release_gil = 1;
    if (!PyArg_ParseTuple(
            args, "KOOii", &stmt_addr, &params, &cursor, &clear_bindings, &release_gil)) {
        return NULL;
    }
    if (stmt_addr == 0) {
        PyErr_SetString(PyExc_ValueError, "statement pointer is null");
        return NULL;
    }
    ddb_stmt_t *stmt = (ddb_stmt_t *)(uintptr_t)stmt_addr;
    if (PyTuple_CheckExact(params) || PyList_CheckExact(params)) {
        ddb_value_t stack_values[32];
        ddb_value_t *values = NULL;
        size_t value_count = 0;
        int heap = 0;
        int filled = fill_core_param_array(
            params,
            stack_values,
            sizeof(stack_values) / sizeof(stack_values[0]),
            &values,
            &value_count,
            &heap);
        if (filled < 0) {
            return NULL;
        }
        if (filled > 0) {
            uint64_t affected = 0;
            ddb_status_t code;
            if (release_gil) {
                Py_BEGIN_ALLOW_THREADS
                code = ddb_stmt_rebind_values_execute(
                    stmt, values, value_count, &affected);
                Py_END_ALLOW_THREADS
            } else {
                code = ddb_stmt_rebind_values_execute(
                    stmt, values, value_count, &affected);
            }
            if (heap) {
                PyMem_Free(values);
            }
            if (code != DDB_OK) {
                return raise_via_cursor(
                    cursor, code, "ddb_stmt_rebind_values_execute");
            }
            return PyLong_FromUnsignedLongLong((unsigned long long)affected);
        }
    }
    int bind_result = reset_and_bind_params(stmt, params, cursor, clear_bindings != 0);
    if (bind_result < 0) {
        return NULL;
    }
    if (bind_result > 0) {
        return raise_via_cursor(cursor, (ddb_status_t)bind_result, "ddb_stmt_bind");
    }
    uint8_t has_row = 0;
    ddb_status_t code;
    if (release_gil) {
        Py_BEGIN_ALLOW_THREADS
        code = ddb_stmt_step(stmt, &has_row);
        Py_END_ALLOW_THREADS
    } else {
        code = ddb_stmt_step(stmt, &has_row);
    }
    if (code != DDB_OK) {
        return raise_via_cursor(cursor, code, "ddb_stmt_step");
    }
    uint64_t affected = 0;
    code = ddb_stmt_affected_rows(stmt, &affected);
    if (code != DDB_OK) {
        return raise_via_cursor(cursor, code, "ddb_stmt_affected_rows");
    }
    (void)has_row;
    return PyLong_FromUnsignedLongLong((unsigned long long)affected);
}

static PyObject *execute_generic_fast(PyObject *self, PyObject *args) {
    (void)self;
    unsigned long long stmt_addr = 0;
    PyObject *params = NULL;
    PyObject *cursor = NULL;
    if (!PyArg_ParseTuple(args, "KOO", &stmt_addr, &params, &cursor)) {
        return NULL;
    }
    if (stmt_addr == 0) {
        PyErr_SetString(PyExc_ValueError, "statement pointer is null");
        return NULL;
    }
    if (!PyTuple_CheckExact(params) && !PyList_CheckExact(params)) {
        Py_RETURN_NONE;
    }
    ddb_stmt_t *stmt = (ddb_stmt_t *)(uintptr_t)stmt_addr;
    ddb_value_t stack_values[32];
    ddb_value_t *values = NULL;
    size_t value_count = 0;
    int heap = 0;
    int filled = fill_core_param_array(
        params,
        stack_values,
        sizeof(stack_values) / sizeof(stack_values[0]),
        &values,
        &value_count,
        &heap);
    if (filled < 0) {
        return NULL;
    }
    if (!filled) {
        Py_RETURN_NONE;
    }
    uint64_t affected = 0;
    ddb_status_t code = ddb_stmt_rebind_values_execute(
        stmt, values, value_count, &affected);
    if (heap) {
        PyMem_Free(values);
    }
    if (code != DDB_OK) {
        return raise_via_cursor(
            cursor, code, "ddb_stmt_rebind_values_execute");
    }
    return PyLong_FromUnsignedLongLong((unsigned long long)affected);
}

static PyObject *execute_fetchone_generic(PyObject *self, PyObject *args) {
    (void)self;
    unsigned long long stmt_addr = 0;
    PyObject *params = NULL;
    PyObject *cursor = NULL;
    if (!PyArg_ParseTuple(args, "KOO", &stmt_addr, &params, &cursor)) {
        return NULL;
    }
    if (stmt_addr == 0) {
        PyErr_SetString(PyExc_ValueError, "statement pointer is null");
        return NULL;
    }
    ddb_stmt_t *stmt = (ddb_stmt_t *)(uintptr_t)stmt_addr;
    const ddb_value_view_t *out_values = NULL;
    size_t columns = 0;
    uint8_t has_row = 0;
    ddb_status_t code;

    if (PyTuple_CheckExact(params) || PyList_CheckExact(params)) {
        ddb_value_t stack_values[32];
        ddb_value_t *bind_values = NULL;
        size_t value_count = 0;
        int heap = 0;
        int filled = fill_core_param_array(
            params,
            stack_values,
            sizeof(stack_values) / sizeof(stack_values[0]),
            &bind_values,
            &value_count,
            &heap);
        if (filled < 0) {
            return NULL;
        }
        if (filled > 0) {
            Py_BEGIN_ALLOW_THREADS
            code = ddb_stmt_rebind_values_step_row_view(
                stmt,
                bind_values,
                value_count,
                &out_values,
                &columns,
                &has_row);
            Py_END_ALLOW_THREADS
            if (heap) {
                PyMem_Free(bind_values);
            }
            if (code != DDB_OK) {
                return raise_via_cursor(
                    cursor, code, "ddb_stmt_rebind_values_step_row_view");
            }
            if (!has_row) {
                Py_RETURN_NONE;
            }
            return decode_row_generic_values(out_values, columns);
        }
    }

    int bind_result = reset_and_bind_params(stmt, params, cursor, 1);
    if (bind_result < 0) {
        return NULL;
    }
    if (bind_result > 0) {
        return raise_via_cursor(cursor, (ddb_status_t)bind_result, "ddb_stmt_bind");
    }
    Py_BEGIN_ALLOW_THREADS
    code = ddb_stmt_step_row_view(stmt, &out_values, &columns, &has_row);
    Py_END_ALLOW_THREADS
    if (code != DDB_OK) {
        return raise_via_cursor(cursor, code, "ddb_stmt_step_row_view");
    }
    if (!has_row) {
        Py_RETURN_NONE;
    }
    return decode_row_generic_values(out_values, columns);
}

static PyObject *execute_fetchall_generic_core(
    ddb_stmt_t *stmt,
    PyObject *params,
    PyObject *cursor) {
    ddb_value_t stack_values[32];
    ddb_value_t *bind_values = NULL;
    size_t value_count = 0;
    int heap = 0;
    int filled = fill_core_param_array(
        params,
        stack_values,
        sizeof(stack_values) / sizeof(stack_values[0]),
        &bind_values,
        &value_count,
        &heap);
    if (filled < 0) {
        return NULL;
    }
    if (filled == 0) {
        /* Non-core parameter types take the Python fallback binder. */
        Py_RETURN_NONE;
    }

    const ddb_compact_value_t *rows_values = NULL;
    size_t row_count = 0;
    size_t column_count = 0;
    ddb_status_t code;
    Py_BEGIN_ALLOW_THREADS
    code = ddb_stmt_rebind_values_fetch_compact_row_views(
        stmt,
        bind_values,
        value_count,
        &rows_values,
        &row_count,
        &column_count);
    Py_END_ALLOW_THREADS
    if (heap) {
        PyMem_Free(bind_values);
    }
    if (code != DDB_OK) {
        return raise_via_cursor(
            cursor, code, "ddb_stmt_rebind_values_fetch_compact_row_views");
    }
    if (row_count == 0) {
        return PyList_New(0);
    }
    return decode_compact_matrix_values(rows_values, row_count, column_count);
}

static PyObject *execute_fetchall_generic(PyObject *self, PyObject *args) {
    (void)self;
    unsigned long long stmt_addr = 0;
    PyObject *params = NULL;
    PyObject *cursor = NULL;
    if (!PyArg_ParseTuple(args, "KOO", &stmt_addr, &params, &cursor)) {
        return NULL;
    }
    if (stmt_addr == 0) {
        PyErr_SetString(PyExc_ValueError, "statement pointer is null");
        return NULL;
    }
    return execute_fetchall_generic_core(
        (ddb_stmt_t *)(uintptr_t)stmt_addr, params, cursor);
}
static PyObject *prepare_execute_simple_dml(PyObject *self, PyObject *args) {
    (void)self;
    unsigned long long db_addr = 0;
    PyObject *sql_obj = NULL;
    PyObject *params = NULL;
    PyObject *cursor = NULL;
    if (!PyArg_ParseTuple(args, "KOOO", &db_addr, &sql_obj, &params, &cursor)) {
        return NULL;
    }
    if (db_addr == 0) {
        PyErr_SetString(PyExc_ValueError, "database pointer is null");
        return NULL;
    }
    const char *sql = PyUnicode_AsUTF8(sql_obj);
    if (sql == NULL) {
        return NULL;
    }
    ddb_value_t stack_values[32];
    ddb_value_t *values = NULL;
    size_t value_count = 0;
    int heap = 0;
    int filled = fill_core_param_array(
        params,
        stack_values,
        sizeof(stack_values) / sizeof(stack_values[0]),
        &values,
        &value_count,
        &heap);
    if (filled < 0) {
        return NULL;
    }
    if (!filled) {
        PyErr_SetString(PyExc_TypeError, "unsupported parameter type");
        return NULL;
    }
    ddb_stmt_t *stmt = NULL;
    ddb_status_t code = ddb_db_prepare(
        (ddb_db_t *)(uintptr_t)db_addr, sql, &stmt);
    if (code != DDB_OK) {
        if (heap) {
            PyMem_Free(values);
        }
        return raise_via_cursor(cursor, code, "ddb_db_prepare");
    }
    uint64_t affected = 0;
    code = ddb_stmt_rebind_values_execute(
        stmt, values, value_count, &affected);
    if (heap) {
        PyMem_Free(values);
    }
    if (code != DDB_OK) {
        PyObject *error = raise_via_cursor(
            cursor, code, "ddb_stmt_rebind_values_execute");
        ddb_stmt_free(&stmt);
        return error;
    }
    return Py_BuildValue(
        "(KK)",
        (unsigned long long)(uintptr_t)stmt,
        (unsigned long long)affected);
}



static PyObject *fetch_one_generic(PyObject *self, PyObject *args) {
    (void)self;
    unsigned long long stmt_addr = 0;
    PyObject *cursor = NULL;
    if (!PyArg_ParseTuple(args, "KO", &stmt_addr, &cursor)) {
        return NULL;
    }
    if (stmt_addr == 0) {
        PyErr_SetString(PyExc_ValueError, "statement pointer is null");
        return NULL;
    }
    ddb_stmt_t *stmt = (ddb_stmt_t *)(uintptr_t)stmt_addr;
    const ddb_value_view_t *values = NULL;
    size_t columns = 0;
    uint8_t has_row = 0;
    ddb_status_t code;
    Py_BEGIN_ALLOW_THREADS
    code = ddb_stmt_step_row_view(stmt, &values, &columns, &has_row);
    Py_END_ALLOW_THREADS
    if (code != DDB_OK) {
        return raise_via_cursor(cursor, code, "ddb_stmt_step_row_view");
    }
    if (!has_row) {
        Py_RETURN_NONE;
    }
    return decode_row_generic_values(values, columns);
}

static PyObject *fetch_rows_generic(PyObject *self, PyObject *args) {
    (void)self;
    unsigned long long stmt_addr = 0;
    int include_current_row = 0;
    Py_ssize_t max_rows = 0;
    PyObject *cursor = NULL;
    if (!PyArg_ParseTuple(
            args, "KinO", &stmt_addr, &include_current_row, &max_rows, &cursor)) {
        return NULL;
    }
    if (stmt_addr == 0) {
        PyErr_SetString(PyExc_ValueError, "statement pointer is null");
        return NULL;
    }
    if (max_rows < 0) {
        PyErr_SetString(PyExc_ValueError, "max_rows must not be negative");
        return NULL;
    }
    ddb_stmt_t *stmt = (ddb_stmt_t *)(uintptr_t)stmt_addr;
    const ddb_value_view_t *values = NULL;
    size_t row_count = 0;
    size_t column_count = 0;
    ddb_status_t code;
    Py_BEGIN_ALLOW_THREADS
    code = ddb_stmt_fetch_row_views(
        stmt,
        (uint8_t)(include_current_row != 0),
        (size_t)max_rows,
        &values,
        &row_count,
        &column_count);
    Py_END_ALLOW_THREADS
    if (code != DDB_OK) {
        return raise_via_cursor(cursor, code, "ddb_stmt_fetch_row_views");
    }
    return decode_matrix_generic_values(values, row_count, column_count);
}

static int row_length(PyObject *row, Py_ssize_t *out_length, int *out_is_fast) {
    if (PyTuple_CheckExact(row)) {
        *out_length = PyTuple_GET_SIZE(row);
        *out_is_fast = 1;
        return 0;
    }
    if (PyList_CheckExact(row)) {
        *out_length = PyList_GET_SIZE(row);
        *out_is_fast = 1;
        return 0;
    }
    PyObject *fast = PySequence_Fast(row, "each parameter row must be a sequence");
    if (fast == NULL) {
        return -1;
    }
    *out_length = PySequence_Fast_GET_SIZE(fast);
    Py_DECREF(fast);
    *out_is_fast = 0;
    return 0;
}

#define GENERIC_BATCH_ROWS 1024
#define GENERIC_STACK_SLOTS 64
#define GENERIC_MAX_BATCH_BYTES (256 * 1024)

static int flush_generic_batch(
    ddb_stmt_t *stmt,
    ddb_value_t *flat_values,
    PyObject **kept_rows,
    size_t *buffered,
    size_t expected_count,
    PyObject *cursor,
    uint64_t *total_affected,
    int release_gil) {
    size_t count = *buffered;
    if (count == 0) {
        return 0;
    }
    uint64_t affected = 0;
    ddb_status_t code;
    if (release_gil) {
        Py_BEGIN_ALLOW_THREADS
        code = ddb_stmt_execute_batch_values(
            stmt,
            flat_values,
            count,
            expected_count,
            &affected);
        Py_END_ALLOW_THREADS
    } else {
        code = ddb_stmt_execute_batch_values(
            stmt,
            flat_values,
            count,
            expected_count,
            &affected);
    }
    for (size_t i = 0; i < count; i++) {
        Py_DECREF(kept_rows[i]);
    }
    *buffered = 0;
    if (code != DDB_OK) {
        raise_via_cursor(cursor, code, "ddb_stmt_execute_batch_values");
        return -1;
    }
    *total_affected += affected;
    return 0;
}

static PyObject *executemany_generic(PyObject *self, PyObject *args) {
    (void)self;
    unsigned long long stmt_addr = 0;
    PyObject *first_row = NULL;
    PyObject *seq_or_iter = NULL;
    Py_ssize_t expected_count = 0;
    PyObject *cursor = NULL;
    if (!PyArg_ParseTuple(
            args, "KOOnO", &stmt_addr, &first_row, &seq_or_iter, &expected_count, &cursor)) {
        return NULL;
    }
    if (stmt_addr == 0) {
        PyErr_SetString(PyExc_ValueError, "statement pointer is null");
        return NULL;
    }
    if (expected_count < 0) {
        PyErr_SetString(PyExc_ValueError, "expected_count must not be negative");
        return NULL;
    }
    ddb_stmt_t *stmt = (ddb_stmt_t *)(uintptr_t)stmt_addr;
    int release_gil = 1;
    {
        PyObject *connection = PyObject_GetAttr(cursor, attr_connection);
        if (connection != NULL) {
            PyObject *in_txn_obj = PyObject_GetAttr(connection, attr_in_explicit_txn);
            Py_DECREF(connection);
            if (in_txn_obj != NULL) {
                if (in_txn_obj == Py_True) {
                    release_gil = 0;
                } else if (in_txn_obj != Py_False) {
                    int t = PyObject_IsTrue(in_txn_obj);
                    if (t < 0) {
                        PyErr_Clear();
                    } else if (t) {
                        release_gil = 0;
                    }
                }
                Py_DECREF(in_txn_obj);
            } else {
                PyErr_Clear();
            }
        } else {
            PyErr_Clear();
        }
    }

    int is_list = PyList_CheckExact(seq_or_iter);
    int is_seq = is_list || PyTuple_CheckExact(seq_or_iter);
    Py_ssize_t seq_idx = 1;
    size_t batch_cap = (expected_count <= 4096) ? GENERIC_BATCH_ROWS : 1;
    if (expected_count > 0 && batch_cap > 1) {
        size_t row_bytes = (size_t)expected_count * sizeof(ddb_value_t);
        size_t by_bytes = GENERIC_MAX_BATCH_BYTES / row_bytes;
        if (by_bytes < 1) {
            by_bytes = 1;
        }
        if (by_bytes < batch_cap) {
            batch_cap = by_bytes;
        }
    }
    if (is_seq) {
        Py_ssize_t seq_len = Py_SIZE(seq_or_iter);
        if (seq_len > 0 && (size_t)seq_len < batch_cap) {
            batch_cap = (size_t)seq_len;
        }
    }

    PyObject *stack_kept[GENERIC_STACK_SLOTS];
    ddb_value_t stack_flat_values[GENERIC_STACK_SLOTS];
    PyObject **kept_rows = NULL;
    ddb_value_t *flat_values = NULL;
    int kept_heap = 0;
    int flat_heap = 0;
    if (batch_cap <= GENERIC_STACK_SLOTS) {
        kept_rows = stack_kept;
    } else {
        kept_rows = (PyObject **)PyMem_Malloc(batch_cap * sizeof(PyObject *));
        if (kept_rows == NULL) {
            PyErr_NoMemory();
            return NULL;
        }
        kept_heap = 1;
    }
    if (expected_count > 0) {
        size_t total_slots = batch_cap * (size_t)expected_count;
        if (total_slots <= GENERIC_STACK_SLOTS) {
            flat_values = stack_flat_values;
        } else {
            flat_values = (ddb_value_t *)PyMem_Malloc(total_slots * sizeof(ddb_value_t));
            if (flat_values == NULL) {
                if (kept_heap) {
                    PyMem_Free(kept_rows);
                }
                PyErr_NoMemory();
                return NULL;
            }
            flat_heap = 1;
        }
    }

    size_t buffered = 0;
    uint64_t total_affected = 0;
    PyObject *row = first_row;
    Py_INCREF(row);

    while (row != NULL) {
        Py_ssize_t length = 0;
        int is_fast = 0;
        if (row_length(row, &length, &is_fast) < 0) {
            Py_DECREF(row);
            goto error;
        }
        if (length != expected_count) {
            Py_DECREF(row);
            PyErr_Format(
                PyExc_ValueError,
                "Incorrect number of parameters: expected %zd, got %zd",
                expected_count,
                length);
            goto error;
        }

        int batched = 0;
        if (PyTuple_CheckExact(row)) {
            ddb_value_t *dest = (expected_count > 0)
                ? (flat_values + buffered * (size_t)expected_count)
                : NULL;
            int filled = fill_core_param_slice_tuple(row, expected_count, dest);
            if (filled < 0) {
                Py_DECREF(row);
                goto error;
            }
            if (filled > 0) {
                /* Immutable tuple keeps string/bytes buffers alive until flush. */
                kept_rows[buffered++] = row;
                batched = 1;
                if (buffered == batch_cap) {
                    if (flush_generic_batch(
                            stmt,
                            flat_values,
                            kept_rows,
                            &buffered,
                            (size_t)expected_count,
                            cursor,
                            &total_affected,
                            release_gil) < 0) {
                        goto error;
                    }
                }
            }
        }

        if (!batched) {
            if (flush_generic_batch(
                    stmt,
                    flat_values,
                    kept_rows,
                    &buffered,
                    (size_t)expected_count,
                    cursor,
                    &total_affected,
                    release_gil) < 0) {
                Py_DECREF(row);
                goto error;
            }

            ddb_status_t code = DDB_OK;
            int consolidated = 0;
            ddb_value_t stack_values[32];
            ddb_value_t *values = NULL;
            size_t value_count = 0;
            int heap = 0;
            if (PyTuple_CheckExact(row) || PyList_CheckExact(row)) {
                int filled = fill_core_param_array(
                    row,
                    stack_values,
                    sizeof(stack_values) / sizeof(stack_values[0]),
                    &values,
                    &value_count,
                    &heap);
                if (filled < 0) {
                    Py_DECREF(row);
                    goto error;
                }
                consolidated = filled;
            }
            if (consolidated) {
                uint64_t affected = 0;
                Py_BEGIN_ALLOW_THREADS
                code = ddb_stmt_rebind_values_execute(
                    stmt, values, value_count, &affected);
                Py_END_ALLOW_THREADS
                if (heap) {
                    PyMem_Free(values);
                }
                Py_DECREF(row);
                if (code != DDB_OK) {
                    raise_via_cursor(
                        cursor, code, "ddb_stmt_rebind_values_execute");
                    goto error;
                }
                total_affected += affected;
            } else {
                code = ddb_stmt_reset(stmt);
                if (code != DDB_OK) {
                    Py_DECREF(row);
                    raise_via_cursor(cursor, code, "ddb_stmt_reset");
                    goto error;
                }
                code = ddb_stmt_clear_bindings(stmt);
                if (code != DDB_OK) {
                    Py_DECREF(row);
                    raise_via_cursor(cursor, code, "ddb_stmt_clear_bindings");
                    goto error;
                }
                int bind_result = bind_params_generic(stmt, row, cursor);
                Py_DECREF(row);
                if (bind_result < 0) {
                    goto error;
                }
                if (bind_result > 0) {
                    raise_via_cursor(
                        cursor, (ddb_status_t)bind_result, "ddb_stmt_bind");
                    goto error;
                }
                uint8_t has_row = 0;
                Py_BEGIN_ALLOW_THREADS
                code = ddb_stmt_step(stmt, &has_row);
                Py_END_ALLOW_THREADS
                if (code != DDB_OK) {
                    raise_via_cursor(cursor, code, "ddb_stmt_step");
                    goto error;
                }
                uint64_t affected = 0;
                code = ddb_stmt_affected_rows(stmt, &affected);
                if (code != DDB_OK) {
                    raise_via_cursor(cursor, code, "ddb_stmt_affected_rows");
                    goto error;
                }
                total_affected += affected;
            }
        }

        if (is_seq) {
            Py_ssize_t cur_len = Py_SIZE(seq_or_iter);
            if (seq_idx < cur_len) {
                row = is_list ? PyList_GET_ITEM(seq_or_iter, seq_idx)
                              : PyTuple_GET_ITEM(seq_or_iter, seq_idx);
                Py_INCREF(row);
                seq_idx++;
            } else {
                row = NULL;
            }
        } else {
            row = PyIter_Next(seq_or_iter);
            if (row == NULL && PyErr_Occurred()) {
                goto error;
            }
        }
    }

    if (flush_generic_batch(
            stmt,
            flat_values,
            kept_rows,
            &buffered,
            (size_t)expected_count,
            cursor,
            &total_affected,
            release_gil) < 0) {
        goto error;
    }

    if (flat_heap) {
        PyMem_Free(flat_values);
    }
    if (kept_heap) {
        PyMem_Free(kept_rows);
    }
    return PyLong_FromUnsignedLongLong((unsigned long long)total_affected);

error:
    for (size_t i = 0; i < buffered; i++) {
        Py_DECREF(kept_rows[i]);
    }
    if (flat_heap) {
        PyMem_Free(flat_values);
    }
    if (kept_heap) {
        PyMem_Free(kept_rows);
    }
    return NULL;
}

#include "_columnar_impl.h"

static PyMethodDef methods[] = {
    {"decode_row_i64_text", decode_row_i64_text, METH_VARARGS,
     "Decode one INT64/TEXT row from a ddb_value_view_t pointer."},
    {"decode_matrix_i64_text", decode_matrix_i64_text, METH_VARARGS,
     "Decode row_count INT64/TEXT rows from a ddb_value_view_t pointer."},
    {"decode_row_i64_f64", decode_row_i64_f64, METH_VARARGS,
     "Decode one INT64/FLOAT64 row from a ddb_value_view_t pointer."},
    {"decode_matrix_i64_f64", decode_matrix_i64_f64, METH_VARARGS,
     "Decode row_count INT64/FLOAT64 rows from a ddb_value_view_t pointer."},
    {"decode_row_i64_text_f64", decode_row_i64_text_f64, METH_VARARGS,
     "Decode one INT64/TEXT/FLOAT64 row from a ddb_value_view_t pointer."},
    {"decode_matrix_i64_text_f64", decode_matrix_i64_text_f64, METH_VARARGS,
     "Decode row_count INT64/TEXT/FLOAT64 rows from a ddb_value_view_t pointer."},
    {"decode_matrix_i64_text_f64_date", decode_matrix_i64_text_f64_date, METH_VARARGS,
     "Decode row_count INT64/TEXT/FLOAT64/DATE rows from a ddb_value_view_t pointer."},
    {"decode_matrix_i64_text_f64_i64_i64", decode_matrix_i64_text_f64_i64_i64, METH_VARARGS,
     "Decode row_count INT64/TEXT/FLOAT64/INT64/INT64 rows from a ddb_value_view_t pointer."},
    {"decode_row_i64_text_text", decode_row_i64_text_text, METH_VARARGS,
     "Decode one INT64/TEXT/TEXT row from a ddb_value_view_t pointer."},
    {"decode_matrix_i64_text_text", decode_matrix_i64_text_text, METH_VARARGS,
     "Decode row_count INT64/TEXT/TEXT rows from a ddb_value_view_t pointer."},
    {"decode_row_i64_f64_text", decode_row_i64_f64_text, METH_VARARGS,
     "Decode one INT64/FLOAT64/TEXT row from a ddb_value_view_t pointer."},
    {"decode_matrix_i64_f64_text", decode_matrix_i64_f64_text, METH_VARARGS,
     "Decode row_count INT64/FLOAT64/TEXT rows from a ddb_value_view_t pointer."},
    {"decode_row_text_i64_f64", decode_row_text_i64_f64, METH_VARARGS,
     "Decode one TEXT/INT64/FLOAT64 row from a ddb_value_view_t pointer."},
    {"decode_matrix_text_i64_f64", decode_matrix_text_i64_f64, METH_VARARGS,
     "Decode row_count TEXT/INT64/FLOAT64 rows from a ddb_value_view_t pointer."},
    {"decode_row_i64", decode_row_i64, METH_VARARGS,
     "Decode one INT64 row from a ddb_value_view_t pointer."},
    {"decode_matrix_i64", decode_matrix_i64, METH_VARARGS,
     "Decode row_count INT64 rows from a ddb_value_view_t pointer."},
    {"decode_row_i64_f64_text_text_i64_f64", decode_row_i64_f64_text_text_i64_f64, METH_VARARGS,
     "Decode one INT64/FLOAT64/TEXT/TEXT/INT64/FLOAT64 row from a ddb_value_view_t pointer."},
    {"decode_matrix_i64_f64_text_text_i64_f64", decode_matrix_i64_f64_text_text_i64_f64, METH_VARARGS,
     "Decode row_count INT64/FLOAT64/TEXT/TEXT/INT64/FLOAT64 rows from a ddb_value_view_t pointer."},
    {"decode_row_i64_text_text_text_text_i64", decode_row_i64_text_text_text_text_i64, METH_VARARGS,
     "Decode one INT64/TEXT/TEXT/TEXT/TEXT/INT64 row from a ddb_value_view_t pointer."},
    {"decode_matrix_i64_text_text_text_text_i64", decode_matrix_i64_text_text_text_text_i64, METH_VARARGS,
     "Decode row_count INT64/TEXT/TEXT/TEXT/TEXT/INT64 rows from a ddb_value_view_t pointer."},
    {"execute_batch_i64_text_f64", execute_batch_i64_text_f64, METH_VARARGS,
     "Execute ddb_stmt_execute_batch_i64_text_f64 from Python rows."},
    {"execute_batch_i64", execute_batch_i64, METH_VARARGS,
     "Execute ddb_stmt_execute_batch_i64 from Python rows."},
    {"execute_batch_i64_text_f64_iter", execute_batch_i64_text_f64_iter, METH_VARARGS,
     "Execute ddb_stmt_execute_batch_i64_text_f64 from a first row + iterable."},
    {"execute_batch_i64_iter", execute_batch_i64_iter, METH_VARARGS,
     "Execute ddb_stmt_execute_batch_i64 from a first row + iterable."},
    {"execute_batch_typed_iter", execute_batch_typed_iter, METH_VARARGS,
     "Execute typed row-by-row bind/step from first row + iterable."},
    {"execute_batch_typed_collected", execute_batch_typed_collected, METH_VARARGS,
     "Collect rows and execute via ddb_stmt_execute_batch_typed in one FFI call."},
    {"fetch_rows_i64_text_f64", fetch_rows_i64_text_f64, METH_VARARGS,
     "Fetch rows via ddb_stmt_fetch_rows_i64_text_f64."},
    {"bind_int64_step_i64_text_f64", bind_int64_step_i64_text_f64, METH_VARARGS,
     "Bind INT64 parameter and fetch INT64/TEXT/FLOAT64 row in a single call."},
    {"bind_int64_step_row_view", bind_int64_step_row_view, METH_VARARGS,
     "Bind INT64 parameter and fetch one row view in a single call."},
    {"bind_text_step_row_view", bind_text_step_row_view, METH_VARARGS,
     "Bind TEXT parameter and fetch one row view in a single call."},
    {"bind_int64_step_affected", bind_int64_step_affected, METH_VARARGS,
     "Bind INT64 parameter, step, and return (affected_rows, has_row)."},
    {"reset_bind_int64_step_affected", reset_bind_int64_step_affected, METH_VARARGS,
     "Reset statement, bind INT64 parameter, step, and return (affected_rows, has_row)."},
    {"bind_text_step_affected", bind_text_step_affected, METH_VARARGS,
     "Bind TEXT parameter, step, and return (affected_rows, has_row)."},
    {"reset_bind_text_step_affected", reset_bind_text_step_affected, METH_VARARGS,
     "Reset statement, bind TEXT parameter, step, and return (affected_rows, has_row)."},
    {"reset_bind_int64_fetch_all_row_views", reset_bind_int64_fetch_all_row_views, METH_VARARGS,
     "Reset, bind INT64 parameter, step, fetch all row views, and decode."},
    {"bind_int64_fetch_all_row_views", bind_int64_fetch_all_row_views, METH_VARARGS,
     "Bind INT64 parameter, execute, fetch all row views, and decode supported shapes."},
    {"reset_step_fetch_all_row_views", reset_step_fetch_all_row_views, METH_VARARGS,
     "Reset, step, fetch all row views, and decode."},
    {"execute_fast_repeat", execute_fast_repeat, METH_VARARGS,
     "Execute a cached zero-parameter or parameterized fetch-all repeat."},
    {"execute_fast_repeat_entry", execute_fast_repeat_entry, METH_VARARGS,
     "Execute a cached repeat from an already-resolved cache entry."},
    {"execute_first_simple_dml", execute_first_simple_dml, METH_VARARGS,
     "Prepare and execute a first-use literal simple DML statement."},
    {"step_fetch_all_row_views", step_fetch_all_row_views, METH_VARARGS,
     "Execute a zero-parameter statement, fetch all row views, and decode supported shapes."},
    {"bind_float64_float64_fetch_all_row_views", bind_float64_float64_fetch_all_row_views, METH_VARARGS,
     "Bind two FLOAT64 parameters, execute, fetch all row views, and decode supported shapes."},
    {"bind_i64_text_step", bind_i64_text_step, METH_VARARGS,
     "Bind (INT64, TEXT) and step statement once."},
    {"bind_i64_text_step_affected", bind_i64_text_step_affected, METH_VARARGS,
     "Bind (INT64, TEXT), step, and return (affected_rows, has_row)."},
    {"reset_bind_i64_text_step_affected", reset_bind_i64_text_step_affected, METH_VARARGS,
     "Reset statement, bind (INT64, TEXT), step, and return (affected_rows, has_row)."},
    {"bind_text_i64_step", bind_text_i64_step, METH_VARARGS,
     "Bind (TEXT, INT64) and step statement once."},
    {"bind_text_i64_step_affected", bind_text_i64_step_affected, METH_VARARGS,
     "Bind (TEXT, INT64), step, and return (affected_rows, has_row)."},
    {"reset_bind_text_i64_step_affected", reset_bind_text_i64_step_affected, METH_VARARGS,
     "Reset statement, bind (TEXT, INT64), step, and return (affected_rows, has_row)."},
    {"bind_text_fetch_all_row_views", bind_text_fetch_all_row_views, METH_VARARGS,
     "Bind TEXT parameter, execute, fetch all row views, and decode supported shapes."},
    {"decode_row_generic", decode_row_generic, METH_VARARGS,
     "Decode one row of any schema and any DecentDB value tag."},
    {"decode_matrix_generic", decode_matrix_generic, METH_VARARGS,
     "Decode a row matrix of any schema and any DecentDB value tag."},
    {"execute_generic", execute_generic, METH_VARARGS,
     "Reset, bind any parameters, step, and return affected rows."},
    {"execute_generic_fast", execute_generic_fast, METH_VARARGS,
     "Repeated-DML fast path for immutable scalar parameter rows."},
    {"execute_fetchone_generic", execute_fetchone_generic, METH_VARARGS,
     "Reset, bind any parameters, step, and decode at most one row."},
    {"execute_fetchall_generic", execute_fetchall_generic, METH_VARARGS,
     "Reset, bind any parameters, and decode every result row."},
    {"prepare_execute_simple_dml", prepare_execute_simple_dml, METH_VARARGS,
     "Prepare and execute a simple DML statement in one native call."},
    {"fetch_one_generic", fetch_one_generic, METH_VARARGS,
     "Step the statement and decode at most one row of any schema."},
    {"fetch_rows_generic", fetch_rows_generic, METH_VARARGS,
     "Fetch and decode any number of rows of any schema."},
    {"executemany_generic", executemany_generic, METH_VARARGS,
     "Bind and execute an arbitrary parameter iterable of any schema."},
    {"batch_from_python_rows", batch_from_python_rows, METH_VARARGS,
     "Build a native columnar batch from decoded Python rows."},
    {"insert_columns_native", insert_columns_native, METH_VARARGS,
     "Insert contiguous columnar buffers through the compact C ABI."},
    {"fetch_columns_native", fetch_columns_native, METH_VARARGS,
     "Fetch the remaining rows into a native columnar batch."},
    {"arrow_schema_capsule", ddb_arrow_schema_capsule, METH_VARARGS,
     "Export a column batch as an Arrow C schema PyCapsule."},
    {"arrow_stream_capsule", ddb_arrow_stream_capsule, METH_VARARGS,
     "Export a column batch as an Arrow C stream PyCapsule."},
    {NULL, NULL, 0, NULL},
};

static struct PyModuleDef module = {
    PyModuleDef_HEAD_INIT,
    "_fastdecode",
    "Optional native row decode accelerators for DecentDB Python bindings.",
    -1,
    methods,
};

PyMODINIT_FUNC PyInit__fastdecode(void) {
    PyDateTime_IMPORT;
    if (PyDateTimeAPI == NULL) {
        return NULL;
    }
#define INIT_FAST_ATTR(name, value) \
    do { \
        name = PyUnicode_InternFromString(value); \
        if (name == NULL) { \
            return NULL; \
        } \
    } while (0)
    INIT_FAST_ATTR(attr_select_fast_info, "_select_fast_info");
    INIT_FAST_ATTR(attr_last_sql, "_last_sql");
    INIT_FAST_ATTR(attr_cursor_stmt_slots, "_cursor_stmt_slots");
    INIT_FAST_ATTR(attr_bound_param_count, "_bound_param_count");
    INIT_FAST_ATTR(attr_metadata_cache, "_metadata_cache");
    INIT_FAST_ATTR(attr_last_column_batch, "_last_column_batch");
    INIT_FAST_ATTR(attr_last_operation, "_last_operation");
    INIT_FAST_ATTR(attr_last_fast_zero_params, "_last_fast_zero_params");
    INIT_FAST_ATTR(attr_db, "_db");
    INIT_FAST_ATTR(attr_stats, "_stats");
    INIT_FAST_ATTR(attr_prepare_count, "prepare_count");
    INIT_FAST_ATTR(attr_stmt_cache, "_stmt_cache");
    INIT_FAST_ATTR(attr_stmt_cache_size, "_stmt_cache_size");
    INIT_FAST_ATTR(attr_stmt, "_stmt");
    INIT_FAST_ATTR(attr_stmt_value, "value");
    INIT_FAST_ATTR(attr_connection, "_connection");
    INIT_FAST_ATTR(attr_connection_closed, "_closed");
    INIT_FAST_ATTR(attr_in_explicit_txn, "_in_explicit_txn");
    INIT_FAST_ATTR(attr_fast_repeat_cache, "_fast_repeat_cache");
    INIT_FAST_ATTR(attr_has_buffered_row, "_has_buffered_row");
    INIT_FAST_ATTR(attr_buffered_row, "_buffered_row");
    INIT_FAST_ATTR(attr_prefetched_rows, "_prefetched_rows");
    INIT_FAST_ATTR(attr_query_active, "_query_active");
    INIT_FAST_ATTR(attr_description, "description");
    INIT_FAST_ATTR(attr_col_count, "_col_count");
    INIT_FAST_ATTR(attr_rowcount, "rowcount");
#undef INIT_FAST_ATTR
    py_minus_one = PyLong_FromLong(-1);
    if (py_minus_one == NULL) {
        return NULL;
    }
    py_zero = PyLong_FromLong(0);
    if (py_zero == NULL) {
        return NULL;
    }
    py_one = PyLong_FromLong(1);
    if (py_one == NULL) {
        return NULL;
    }
    py_eight = PyLong_FromLong(8);
    if (py_eight == NULL) {
        return NULL;
    }
    py_nonquery_metadata = PyTuple_Pack(2, py_zero, Py_None);
    if (py_nonquery_metadata == NULL) {
        return NULL;
    }
    {
        PyObject *ctypes_module = PyImport_ImportModule("ctypes");
        if (ctypes_module == NULL) {
            return NULL;
        }
        ctypes_c_void_p_type = PyObject_GetAttrString(ctypes_module, "c_void_p");
        Py_DECREF(ctypes_module);
        if (ctypes_c_void_p_type == NULL) {
            return NULL;
        }
    }
    if (PyType_Ready(&DdbColumnBufferType) < 0) {
        return NULL;
    }
    if (PyType_Ready(&DdbColumnBatchType) < 0) {
        return NULL;
    }
    return PyModule_Create(&module);
}
