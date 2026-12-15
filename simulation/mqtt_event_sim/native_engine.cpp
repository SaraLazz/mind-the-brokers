#define PY_SSIZE_T_CLEAN
#include <Python.h>
#include <structmember.h>
#include <algorithm>
#include <cmath>
#include <limits>
#include <new>
#include <vector>

// Event bookkeeping and bulk empirical draw bookkeeping are native.
// Protocol decisions and model callbacks remain ordinary Python.
struct Event;
struct Loop {
    PyObject_HEAD
    std::vector<Event*>* heap;
    PyObject* now;
    PyObject* reason;
    unsigned long long sequence;
    long long current_sequence;
    Py_ssize_t executed;
    Py_ssize_t cancelled_pending;
    bool stopped;
};
struct Event {
    PyObject_HEAD
    double at;
    unsigned long long sequence;
    PyObject* callback;
    PyObject* args;
    PyObject* owner;
    PyObject* group;
    bool cancelled;
    bool queued;
};
static PyTypeObject LoopType = {PyVarObject_HEAD_INIT(nullptr, 0)};
static PyTypeObject EventType = {PyVarObject_HEAD_INIT(nullptr, 0)};
static bool later(const Event* a, const Event* b) {
    return a->at != b->at ? a->at > b->at : a->sequence > b->sequence;
}
static int event_traverse(Event* self, visitproc visit, void* arg) {
    Py_VISIT(self->callback); Py_VISIT(self->args); Py_VISIT(self->owner);
    Py_VISIT(self->group);
    return 0;
}
static int event_clear(Event* self) {
    Py_CLEAR(self->callback); Py_CLEAR(self->args); Py_CLEAR(self->owner);
    Py_CLEAR(self->group);
    return 0;
}
static void event_dealloc(Event* self) {
    PyObject_GC_UnTrack(self);
    event_clear(self);
    Py_TYPE(self)->tp_free(reinterpret_cast<PyObject*>(self));
}
static PyObject* event_cancel(Event* self, PyObject*) {
    if (!self->cancelled) {
        self->cancelled = true;
        if (self->queued && self->owner && PyObject_TypeCheck(self->owner, &LoopType))
            reinterpret_cast<Loop*>(self->owner)->cancelled_pending++;
    }
    Py_RETURN_NONE;
}
static PyObject* loop_new(PyTypeObject* type, PyObject*, PyObject*) {
    auto* self = reinterpret_cast<Loop*>(type->tp_alloc(type, 0));
    if (!self) return nullptr;
    self->heap = nullptr;
    self->current_sequence = -1;
    try { self->heap = new std::vector<Event*>(); }
    catch (const std::bad_alloc&) { Py_DECREF(self); return PyErr_NoMemory(); }
    self->now = PyFloat_FromDouble(0);
    self->reason = Py_NewRef(Py_None);
    if (!self->now) { Py_DECREF(self); return nullptr; }
    return reinterpret_cast<PyObject*>(self);
}
static int loop_traverse(Loop* self, visitproc visit, void* arg) {
    Py_VISIT(self->now); Py_VISIT(self->reason);
    if (self->heap) for (auto* event : *self->heap) Py_VISIT(event);
    return 0;
}
static int loop_clear(Loop* self) {
    if (self->heap) {
        std::vector<Event*> previous;
        previous.swap(*self->heap);
        for (auto* event : previous) Py_DECREF(event);
    }
    Py_CLEAR(self->now); Py_CLEAR(self->reason);
    return 0;
}
static void loop_dealloc(Loop* self) {
    PyObject_GC_UnTrack(self);
    if (Py_TYPE(self)->tp_weaklistoffset) PyObject_ClearWeakRefs(reinterpret_cast<PyObject*>(self));
    loop_clear(self);
    delete self->heap;
    Py_TYPE(self)->tp_free(reinterpret_cast<PyObject*>(self));
}
static PyObject* reserve_sequence(Loop* self, PyObject*) {
    if (self->sequence == std::numeric_limits<unsigned long long>::max()) {
        PyErr_SetString(PyExc_OverflowError, "Event sequence exhausted"); return nullptr;
    }
    return PyLong_FromUnsignedLongLong(self->sequence++);
}
static PyObject* reserve_sequences(Loop* self, PyObject* value) {
    unsigned long long count = PyLong_AsUnsignedLongLong(value);
    if (PyErr_Occurred()) return nullptr;
    if (count > std::numeric_limits<unsigned long long>::max() - self->sequence) {
        PyErr_SetString(PyExc_OverflowError, "Event sequence exhausted"); return nullptr;
    }
    self->sequence += count;
    Py_RETURN_NONE;
}

static PyObject* plan_deliveries(PyObject*, PyObject* args) {
    // CPython random.choice uses getrandbits(n.bit_length()) with rejection.
    // Keep every draw, including passive subscriptions, but return only active
    // recipients. The model calls this only for strictly positive samples.
    PyObject *samples, *getrandbits, *bits, *listeners;
    if (!PyArg_ParseTuple(args, "OOOO", &samples, &getrandbits, &bits, &listeners)) return nullptr;
    if (!PyTuple_Check(samples) || !PyDict_Check(listeners) || PyTuple_GET_SIZE(samples) < 1) {
        PyErr_SetString(PyExc_TypeError, "Expected nonempty samples tuple and listeners dict"); return nullptr;
    }
    const auto size = static_cast<unsigned long long>(PyTuple_GET_SIZE(samples));
    PyObject* plan = PyList_New(0);
    if (!plan) return nullptr;
    Py_ssize_t position = 0, skipped = 0;
    PyObject *subscriber, *generation;
    while (PyDict_Next(listeners, &position, &subscriber, &generation)) {
        unsigned long long index = 0;
        if (size > 1) {
            do {
                PyObject* value = PyObject_CallOneArg(getrandbits, bits);
                if (!value) { Py_DECREF(plan); return nullptr; }
                index = PyLong_AsUnsignedLongLong(value);
                Py_DECREF(value);
                if (PyErr_Occurred()) { Py_DECREF(plan); return nullptr; }
            } while (index >= size);
        }
        if (generation == Py_None) {
            skipped++;
            continue;
        }
        PyObject* row = Py_BuildValue("nOOO", skipped, subscriber, generation,
                                     PyTuple_GET_ITEM(samples, static_cast<Py_ssize_t>(index)));
        if (!row || PyList_Append(plan, row) < 0) {
            Py_XDECREF(row); Py_DECREF(plan); return nullptr;
        }
        Py_DECREF(row);
        skipped = 0;
    }
    PyObject* result = Py_BuildValue("On", plan, skipped);
    Py_DECREF(plan);
    return result;
}
static PyObject* schedule(Loop* self, PyObject* args, PyObject* kwargs, bool relative) {
    const Py_ssize_t count = PyTuple_GET_SIZE(args);
    const char* time_name = relative ? "delay" : "when";
    PyObject *time = count ? PyTuple_GET_ITEM(args, 0) : nullptr;
    PyObject *callback = count > 1 ? PyTuple_GET_ITEM(args, 1) : nullptr;
    PyObject *order = nullptr, *group = nullptr;
    if (kwargs) {
        Py_ssize_t pos = 0; PyObject *key, *value;
        while (PyDict_Next(kwargs, &pos, &key, &value)) {
            if (!PyUnicode_Check(key)) { PyErr_SetString(PyExc_TypeError, "Invalid keyword"); return nullptr; }
            if (PyUnicode_CompareWithASCIIString(key, time_name) == 0) {
                if (time) { PyErr_SetString(PyExc_TypeError, "Duplicate time argument"); return nullptr; }
                time = value;
            } else if (PyUnicode_CompareWithASCIIString(key, "callback") == 0) {
                if (callback) { PyErr_SetString(PyExc_TypeError, "Duplicate callback"); return nullptr; }
                callback = value;
            } else if (!relative && PyUnicode_CompareWithASCIIString(key, "_sequence") == 0) {
                order = value == Py_None ? nullptr : value;
            } else if (PyUnicode_CompareWithASCIIString(key, "_group") == 0) {
                group = value == Py_None ? nullptr : value;
            } else { PyErr_SetString(PyExc_TypeError, "Unexpected keyword"); return nullptr; }
        }
    }
    if (!time || !callback) { PyErr_SetString(PyExc_TypeError, "Time and callback required"); return nullptr; }
    double at = PyFloat_AsDouble(time);
    if (PyErr_Occurred()) return nullptr;
    double now = PyFloat_AsDouble(self->now);
    if (PyErr_Occurred()) return nullptr;
    if (!std::isfinite(at) || (relative && at < 0)) {
        PyErr_SetString(PyExc_ValueError, "Delay/time must be finite and nonnegative"); return nullptr;
    }
    if (relative) at += now;
    if (!std::isfinite(at) || at < now) {
        PyErr_SetString(PyExc_ValueError, "Event time must not precede the clock"); return nullptr;
    }
    unsigned long long sequence;
    if (order) {
        sequence = PyLong_AsUnsignedLongLong(order);
        if (PyErr_Occurred()) return nullptr;
    } else {
        if (self->sequence == std::numeric_limits<unsigned long long>::max()) {
            PyErr_SetString(PyExc_OverflowError, "Event sequence exhausted"); return nullptr;
        }
        sequence = self->sequence++;
    }
    auto* event = PyObject_GC_New(Event, &EventType);
    if (!event) return nullptr;
    event->at = at; event->sequence = sequence;
    event->callback = Py_NewRef(callback);
    event->args = PyTuple_GetSlice(args, count > 2 ? 2 : count, count);
    event->owner = Py_NewRef(reinterpret_cast<PyObject*>(self));
    event->group = group ? Py_NewRef(group) : nullptr;
    event->cancelled = false; event->queued = true;
    PyObject_GC_Track(event);
    if (!event->args) { Py_DECREF(event); return nullptr; }
    try { self->heap->push_back(event); }
    catch (const std::bad_alloc&) { Py_DECREF(event); return PyErr_NoMemory(); }
    std::push_heap(self->heap->begin(), self->heap->end(), later);
    return Py_NewRef(reinterpret_cast<PyObject*>(event));
}
static PyObject* loop_at(Loop* self, PyObject* args, PyObject* kwargs) {
    return schedule(self, args, kwargs, false);
}
static PyObject* loop_after(Loop* self, PyObject* args, PyObject* kwargs) {
    return schedule(self, args, kwargs, true);
}
static bool set_reason(Loop* self, const char* reason) {
    PyObject* value = PyUnicode_FromString(reason);
    if (!value) return false;
    Py_SETREF(self->reason, value);
    return true;
}
static PyObject* loop_stop(Loop* self, PyObject* args, PyObject* kwargs) {
    PyObject* reason = nullptr;
    static const char* names[] = {"reason", nullptr};
    if (!PyArg_ParseTupleAndKeywords(args, kwargs, "|O:stop", const_cast<char**>(names), &reason)) return nullptr;
    if (reason) Py_SETREF(self->reason, Py_NewRef(reason));
    else if (!set_reason(self, "requested")) return nullptr;
    self->stopped = true;
    Py_RETURN_NONE;
}
static PyObject* loop_run(Loop* self, PyObject* args, PyObject* kwargs) {
    double until; Py_ssize_t max_events = 5000000;
    static const char* names[] = {"until", "max_events", nullptr};
    if (!PyArg_ParseTupleAndKeywords(args, kwargs, "d|n:run", const_cast<char**>(names), &until, &max_events)) return nullptr;
    double now = PyFloat_AsDouble(self->now);
    if (PyErr_Occurred()) return nullptr;
    if (!std::isfinite(until) || until < now || max_events < 1) {
        PyErr_SetString(PyExc_ValueError, "Invalid execution limits"); return nullptr;
    }
    auto& heap = *self->heap;
    while (!heap.empty() && !self->stopped) {
        if (self->cancelled_pending >= 10000 && self->cancelled_pending * 2 > static_cast<Py_ssize_t>(heap.size())) {
            // Decrement references only after restoring a valid heap: an
            // argument's Python finalizer may schedule another event.
            std::vector<Event*> previous;
            std::vector<Event*> discarded;
            previous.swap(heap);
            try { heap.reserve(previous.size()); discarded.reserve(previous.size()); }
            catch (const std::bad_alloc&) { previous.swap(heap); return PyErr_NoMemory(); }
            for (auto* event : previous) {
                if (event->cancelled) discarded.push_back(event);
                else heap.push_back(event);
            }
            std::make_heap(heap.begin(), heap.end(), later);
            self->cancelled_pending = 0;
            for (auto* event : discarded) Py_DECREF(event);
            if (heap.empty()) break;
        }
        Event* event = heap.front();
        if (event->at > until) {
            PyObject* value = PyFloat_FromDouble(until);
            if (!value) return nullptr;
            Py_SETREF(self->now, value);
            if (!set_reason(self, "time_limit")) return nullptr;
            break;
        }
        if (self->executed >= max_events) {
            if (!set_reason(self, "event_limit")) return nullptr;
            break;
        }
        std::pop_heap(heap.begin(), heap.end(), later); heap.pop_back();
        event->queued = false;
        if (event->cancelled) {
            self->cancelled_pending--; Py_DECREF(event); continue;
        }
        if (event->group) {
            PyObject* cancelled = PyObject_GetAttrString(event->group, "cancelled");
            if (!cancelled) { Py_DECREF(event); return nullptr; }
            int inactive = PyObject_IsTrue(cancelled);
            Py_DECREF(cancelled);
            if (inactive < 0) { Py_DECREF(event); return nullptr; }
            if (inactive) { Py_DECREF(event); continue; }
        }
        PyObject* value = PyFloat_FromDouble(event->at);
        if (!value) { Py_DECREF(event); return nullptr; }
        Py_SETREF(self->now, value);
        self->current_sequence = static_cast<long long>(event->sequence);
        self->executed++;
        PyObject* result = PyObject_Call(event->callback, event->args, nullptr);
        Py_DECREF(event);
        if (!result) return nullptr;
        Py_DECREF(result);
        if (PyErr_CheckSignals() < 0) return nullptr;
    }
    const int has_reason = PyObject_IsTrue(self->reason);
    if (has_reason < 0) return nullptr;
    if (!has_reason && !set_reason(self, "empty_queue")) return nullptr;
    return Py_NewRef(self->reason);
}
static PyObject* get_queue(Loop* self, void*) {
    PyObject* result = PyList_New(self->heap->size());
    if (!result) return nullptr;
    for (size_t i = 0; i < self->heap->size(); ++i) {
        Event* e = (*self->heap)[i];
        PyObject* row = Py_BuildValue("dKO", e->at, e->sequence, e);
        if (!row) { Py_DECREF(result); return nullptr; }
        PyList_SET_ITEM(result, i, row);
    }
    return result;
}
static PyMethodDef event_methods[] = {
    {"cancel", reinterpret_cast<PyCFunction>(event_cancel), METH_NOARGS, nullptr},
    {nullptr, nullptr, 0, nullptr}
};
static PyMemberDef event_members[] = {
    {"at", T_DOUBLE, offsetof(Event, at), READONLY, nullptr},
    {"sequence", T_ULONGLONG, offsetof(Event, sequence), READONLY, nullptr},
    {"callback", T_OBJECT_EX, offsetof(Event, callback), READONLY, nullptr},
    {"args", T_OBJECT_EX, offsetof(Event, args), READONLY, nullptr},
    {"owner", T_OBJECT_EX, offsetof(Event, owner), READONLY, nullptr},
    {"group", T_OBJECT, offsetof(Event, group), READONLY, nullptr},
    {"cancelled", T_BOOL, offsetof(Event, cancelled), READONLY, nullptr},
    {"queued", T_BOOL, offsetof(Event, queued), READONLY, nullptr},
    {nullptr, 0, 0, 0, nullptr}
};
static PyMethodDef loop_methods[] = {
    {"at", reinterpret_cast<PyCFunction>(loop_at), METH_VARARGS | METH_KEYWORDS, nullptr},
    {"after", reinterpret_cast<PyCFunction>(loop_after), METH_VARARGS | METH_KEYWORDS, nullptr},
    {"run", reinterpret_cast<PyCFunction>(loop_run), METH_VARARGS | METH_KEYWORDS, nullptr},
    {"stop", reinterpret_cast<PyCFunction>(loop_stop), METH_VARARGS | METH_KEYWORDS, nullptr},
    {"reserve_sequence", reinterpret_cast<PyCFunction>(reserve_sequence), METH_NOARGS, nullptr},
    {"reserve_sequences", reinterpret_cast<PyCFunction>(reserve_sequences), METH_O, nullptr},
    {nullptr, nullptr, 0, nullptr}
};
static PyMemberDef loop_members[] = {
    {"now", T_OBJECT_EX, offsetof(Loop, now), 0, nullptr},
    {"executed", T_PYSSIZET, offsetof(Loop, executed), 0, nullptr},
    {"current_sequence", T_LONGLONG, offsetof(Loop, current_sequence), READONLY, nullptr},
    {"cancelled_pending", T_PYSSIZET, offsetof(Loop, cancelled_pending), 0, nullptr},
    {"stop_requested", T_BOOL, offsetof(Loop, stopped), 0, nullptr},
    {"stop_reason", T_OBJECT_EX, offsetof(Loop, reason), 0, nullptr},
    {nullptr, 0, 0, 0, nullptr}
};
static PyGetSetDef loop_getset[] = {
    {"queue", reinterpret_cast<getter>(get_queue), nullptr, nullptr, nullptr},
    {nullptr, nullptr, nullptr, nullptr, nullptr}
};
static PyMethodDef module_methods[] = {
    {"_plan_deliveries", plan_deliveries, METH_VARARGS, nullptr},
    {nullptr, nullptr, 0, nullptr}
};
static PyModuleDef module = {PyModuleDef_HEAD_INIT, "_native_engine", nullptr, -1, module_methods};
PyMODINIT_FUNC PyInit__native_engine() {
    EventType.tp_name = "mqtt_event_sim._native_engine.Event";
    EventType.tp_basicsize = sizeof(Event);
    EventType.tp_flags = Py_TPFLAGS_DEFAULT | Py_TPFLAGS_HAVE_GC;
    EventType.tp_traverse = reinterpret_cast<traverseproc>(event_traverse);
    EventType.tp_clear = reinterpret_cast<inquiry>(event_clear);
    EventType.tp_dealloc = reinterpret_cast<destructor>(event_dealloc);
    EventType.tp_free = PyObject_GC_Del;
    EventType.tp_methods = event_methods;
    EventType.tp_members = event_members;
    LoopType.tp_name = "mqtt_event_sim._native_engine.EventLoop";
    LoopType.tp_basicsize = sizeof(Loop);
    LoopType.tp_flags = Py_TPFLAGS_DEFAULT | Py_TPFLAGS_HAVE_GC | Py_TPFLAGS_BASETYPE;
    LoopType.tp_new = loop_new;
    LoopType.tp_traverse = reinterpret_cast<traverseproc>(loop_traverse);
    LoopType.tp_clear = reinterpret_cast<inquiry>(loop_clear);
    LoopType.tp_dealloc = reinterpret_cast<destructor>(loop_dealloc);
    LoopType.tp_free = PyObject_GC_Del;
    LoopType.tp_methods = loop_methods;
    LoopType.tp_members = loop_members;
    LoopType.tp_getset = loop_getset;
    if (PyType_Ready(&EventType) < 0 || PyType_Ready(&LoopType) < 0) return nullptr;
    PyObject* result = PyModule_Create(&module);
    if (!result) return nullptr;
    if (PyModule_AddObject(result, "EventLoop", Py_NewRef(reinterpret_cast<PyObject*>(&LoopType))) < 0
        || PyModule_AddObject(result, "Event", Py_NewRef(reinterpret_cast<PyObject*>(&EventType))) < 0) {
        Py_DECREF(result); return nullptr;
    }
    return result;
}
