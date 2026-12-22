#include <pain/base/bthread_local_context_storage.h>

#include <spdlog/spdlog.h>

namespace pain {

BthreadLocalContextStorage::BthreadLocalContextStorage() noexcept {
    SPDLOG_INFO("BthreadLocalContextStorage init");
}

BthreadLocalContextStorage::~BthreadLocalContextStorage() noexcept {
    SPDLOG_INFO("BthreadLocalContextStorage exit");
}

// Return the current context.
opentelemetry::context::Context BthreadLocalContextStorage::GetCurrent() noexcept {
    return stack().top();
}

// Resets the context to the value previous to the passed in token. This will
// also detach all child contexts of the passed in token.
// Returns true if successful, false otherwise.
bool BthreadLocalContextStorage::Detach(opentelemetry::context::Token& token) noexcept {
    // In most cases, the context to be detached is on the top of the stack.
    if (token == stack().top()) {
        stack().pop();
        return true;
    }

    if (!stack().contains(token)) {
        return false;
    }

    while (!(token == stack().top())) {
        stack().pop();
    }

    stack().pop();

    return true;
}

// Sets the current 'Context' object. Returns a token
// that can be used to reset to the previous Context.
std::unique_ptr<opentelemetry::context::Token>
BthreadLocalContextStorage::Attach(const opentelemetry::context::Context& context) noexcept {
    stack().push(context);
    return CreateToken(context);
}

BthreadLocalContextStorage::Stack::Stack() noexcept : _size(0), _capacity(0), _base(nullptr) {}

// Pops the top Context off the stack.
void BthreadLocalContextStorage::Stack::pop() noexcept {
    if (_size == 0) {
        return;
    }
    // Store empty Context before decrementing `_size`, to ensure
    // the shared_ptr object (if stored in prev context object ) are released.
    // The stack is not resized, and the unused memory would be reutilised
    // for subsequent context storage.
    _base[_size - 1] = opentelemetry::context::Context();
    _size -= 1;
}

bool BthreadLocalContextStorage::Stack::contains(const opentelemetry::context::Token& token) const noexcept {
    for (size_t pos = _size; pos > 0; --pos) {
        if (token == _base[pos - 1]) {
            return true;
        }
    }

    return false;
}

// Returns the Context at the top of the stack.
opentelemetry::context::Context BthreadLocalContextStorage::Stack::top() const noexcept {
    if (_size == 0) {
        return opentelemetry::context::Context();
    }
    return _base[_size - 1];
}

// Pushes the passed in context pointer to the top of the stack
// and resizes if necessary.
void BthreadLocalContextStorage::Stack::push(const opentelemetry::context::Context& context) noexcept {
    _size++;
    if (_size > _capacity) {
        resize(_size * 2);
    }
    _base[_size - 1] = context;
}

// Reallocates the storage array to the pass in new capacity size.
void BthreadLocalContextStorage::Stack::resize(size_t new_capacity) noexcept {
    size_t old_size = _size - 1;
    if (new_capacity == 0) {
        new_capacity = 2;
    }
    opentelemetry::context::Context* temp = new opentelemetry::context::Context[new_capacity];
    if (_base != nullptr) {
        // vs2015 does not like this construct considering it unsafe:
        // - std::copy(_base, _base + old_size, temp);
        // Ref.
        // https://stackoverflow.com/questions/12270224/xutility2227-warning-c4996-std-copy-impl
        for (size_t i = 0; i < (std::min)(old_size, new_capacity); i++) {
            temp[i] = _base[i];
        }
        delete[] _base;
    }
    _base = temp;
    _capacity = new_capacity;
}

BthreadLocalContextStorage::Stack::~Stack() noexcept {
    delete[] _base;
}

OPENTELEMETRY_API_SINGLETON BthreadLocalContextStorage::Stack& BthreadLocalContextStorage::stack() {
    return *_stack;
}
} // namespace pain
