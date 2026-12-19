#include <sanitizer/lsan_interface.h>

// braft 1.1.2 opens the local metadata store twice in NodeImpl::init.
// Remove this suppression when braft stops overwriting the first store.
extern "C" const char* __lsan_default_suppressions() {
    return "leak:braft::FileBasedSingleMetaStorage::new_instance\n";
}
