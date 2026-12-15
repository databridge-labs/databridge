#define PY_SSIZE_T_CLEAN
#include <Python.h>
#include <arrow/c/abi.h>
#include <string_view>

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
PyMethodDef methods[] = {
    {"batch_shape", batch_shape, METH_O, "Inspect an Arrow batch without copying buffers."},
    {nullptr, nullptr, 0, nullptr}
};
PyModuleDef module = {PyModuleDef_HEAD_INIT, "_databridge_arrow", nullptr, -1, methods,
                      nullptr, nullptr, nullptr, nullptr};
}
PyMODINIT_FUNC PyInit__databridge_arrow() { return PyModule_Create(&module); }
