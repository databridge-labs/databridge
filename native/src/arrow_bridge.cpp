#define PY_SSIZE_T_CLEAN
#include <Python.h>
#include <arrow/c/abi.h>
#include <string_view>
#include <cstdint>
#include <limits>

namespace {
// Borrow the exported capsule only during this call. Python owns its release.
PyObject* batch_shape(PyObject*, PyObject* batch) {
    PyObject* capsules = PyObject_CallMethod(batch, "__arrow_c_array__", nullptr);
    if (!capsules) return nullptr;
    if (!PyTuple_Check(capsules) || PyTuple_Size(capsules) != 2) {
        Py_DECREF(capsules);
        PyErr_SetString(PyExc_TypeError, "Expected Arrow schema and array capsules");
        return nullptr;
    }
    auto* schema = static_cast<ArrowSchema*>(
        PyCapsule_GetPointer(PyTuple_GetItem(capsules, 0), "arrow_schema"));
    if (!schema) { Py_DECREF(capsules); return nullptr; }
    auto* array = static_cast<ArrowArray*>(
        PyCapsule_GetPointer(PyTuple_GetItem(capsules, 1), "arrow_array"));
    if (!array) { Py_DECREF(capsules); return nullptr; }
    if (!schema->release || !array->release || !schema->format ||
        std::string_view(schema->format) != "+s" ||
        array->length < 0 || array->n_children < 0 ||
        array->n_children != schema->n_children) {
        Py_DECREF(capsules);
        PyErr_SetString(PyExc_ValueError, "Expected a live Arrow struct batch");
        return nullptr;
    }
    PyObject* result = Py_BuildValue("(LL)", static_cast<long long>(array->length),
                                    static_cast<long long>(array->n_children));
    Py_DECREF(capsules);
    return result;
}
// Accept trusted Arrow RecordBatch exporters; do not retain raw pointers.
PyObject* column_null_counts(PyObject*, PyObject* batch) {
    PyObject* capsules = PyObject_CallMethod(batch, "__arrow_c_array__", nullptr);
    if (!capsules) return nullptr;
    if (!PyTuple_Check(capsules) || PyTuple_Size(capsules) != 2) {
        Py_DECREF(capsules);
        PyErr_SetString(PyExc_TypeError, "Expected Arrow capsules");
        return nullptr;
    }
    auto* schema = static_cast<ArrowSchema*>(
        PyCapsule_GetPointer(PyTuple_GetItem(capsules, 0), "arrow_schema"));
    if (!schema) { Py_DECREF(capsules); return nullptr; }
    auto* array = static_cast<ArrowArray*>(
        PyCapsule_GetPointer(PyTuple_GetItem(capsules, 1), "arrow_array"));
    if (!array) { Py_DECREF(capsules); return nullptr; }
    auto fail = [&]() -> PyObject* {
        Py_DECREF(capsules);
        PyErr_SetString(PyExc_ValueError, "Unsupported or invalid Arrow batch");
        return nullptr;
    };
    // RecordBatch exports have no parent nulls or parent offset.
    if (!schema->release || !array->release || !schema->format ||
        std::string_view(schema->format) != "+s" || array->offset != 0 ||
        array->null_count != 0 || array->length < 0 || array->n_children < 0 ||
        array->n_children != schema->n_children ||
        (array->n_children && (!array->children || !schema->children))) return fail();
    PyObject* result = PyList_New(array->n_children);
    if (!result) { Py_DECREF(capsules); return nullptr; }
    for (int64_t i = 0; i < array->n_children; ++i) {
        const auto* child = array->children[i];
        const auto* field = schema->children[i];
        if (!child || !field || !field->format || !child->release ||
            child->length != array->length || child->offset < 0 ||
            child->offset > std::numeric_limits<int64_t>::max() - child->length ||
            child->null_count < -1 || child->null_count > child->length) {
            Py_DECREF(result); return fail();
        }
        int64_t count = child->null_count;
        const std::string_view format(field->format);
        // Union and run-end encoded arrays have different logical null semantics.
        if (format.starts_with("+u") || format == "+r" || field->dictionary) {
            Py_DECREF(result); return fail();
        }
        if (format == "n") count = child->length;
        else if (count == -1) {
            count = 0;
            if (child->n_buffers < 1 || !child->buffers) {
                Py_DECREF(result); return fail();
            }
            const auto* bitmap = static_cast<const uint8_t*>(child->buffers[0]);
            if (bitmap) {
                for (int64_t j = 0; j < child->length; ++j) {
                    const auto bit = child->offset + j;
                    count += ((bitmap[bit / 8] >> (bit % 8)) & 1) == 0;
                }
            }
        }
        PyObject* value = PyLong_FromLongLong(count);
        if (!value) { Py_DECREF(result); Py_DECREF(capsules); return nullptr; }
        PyList_SET_ITEM(result, i, value);
    }
    Py_DECREF(capsules);
    return result;
}
PyMethodDef methods[] = {
    {"column_null_counts", column_null_counts, METH_O, "Count top-level column nulls."},
    {"batch_shape", batch_shape, METH_O, "Inspect an Arrow batch without copying buffers."},
    {nullptr, nullptr, 0, nullptr}
};
PyModuleDef module = {PyModuleDef_HEAD_INIT, "_databridge_arrow", nullptr, -1, methods,
                      nullptr, nullptr, nullptr, nullptr};
}
PyMODINIT_FUNC PyInit__databridge_arrow() { return PyModule_Create(&module); }
