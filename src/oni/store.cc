#include "oni/store.h"

#include <format>
#include <boost/assert.hpp>

#include "oni/local_store.h"
#include "oni/mem_store.h"

namespace pain::oni {

StorePtr Store::create(const char* uri) {
    constexpr size_t kLocalPrefixLen = 8;
    constexpr size_t kMemoryPrefixLen = 9;
    if (strncmp(uri, "local://", kLocalPrefixLen) == 0) {
        const char* data_path = uri + kLocalPrefixLen;
        return StorePtr(new LocalStore(data_path));
    }

    if (strncmp(uri, "memory://", kMemoryPrefixLen) == 0) {
        return StorePtr(new MemStore());
    }

    BOOST_ASSERT_MSG(false, std::format("unknown uri: {}", uri).c_str());
    return nullptr;
}

} // namespace pain::oni
