#pragma once

// Keep the public native API in a separate namespace when it is included by
// the teacher adapter.  The macro is deliberately scoped to this header so
// it cannot rename symbols in the teacher-facing code.
#pragma push_macro("tsdb")
#define tsdb gp7_native
#include "../../include/tsdb/engine.h"
#pragma pop_macro("tsdb")

