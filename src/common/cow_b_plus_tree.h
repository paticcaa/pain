#pragma once

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <functional>
#include <iterator>
#include <memory>
#include <optional>
#include <utility>
#include <variant>
#include <vector>

namespace pain::common {

inline constexpr std::size_t kDefaultBPlusTreeCapacity = 32;

// Callers must serialize put/erase. Readers can take O(1) snapshots at any
// time. Each snapshot or cursor pins an immutable version through its root.
// Capacity counts entries in a leaf and children in a branch. Keys and values
// have copy semantics. Keys are ordered by std::less<>.
template <typename Key, typename Value, std::size_t Capacity = kDefaultBPlusTreeCapacity>
class CowBPlusTree {
    static_assert(Capacity >= 3, "Non-root nodes must have at least two slots before deletion");
    static constexpr std::size_t kMinSize = Capacity - Capacity / 2;

    struct Node;
    using NodePtr = std::shared_ptr<const Node>;
    struct Entry {
        Key key;
        Value value;
    };
    struct Child {
        Key key; // Minimum key in this subtree, including the first child.
        NodePtr node;
    };
    using Leaf = std::vector<Entry>;
    using Branch = std::vector<Child>;

    struct Node {
        std::variant<Leaf, Branch> slots;

        bool is_leaf() const {
            return std::holds_alternative<Leaf>(slots);
        }
        const Leaf& entries() const {
            return std::get<Leaf>(slots);
        }
        const Branch& children() const {
            return std::get<Branch>(slots);
        }
        std::size_t size() const {
            return is_leaf() ? entries().size() : children().size();
        }
        const Key& first_key() const {
            return is_leaf() ? entries().front().key : children().front().key;
        }
        std::size_t child_index(const Key& key) const {
            const auto& branch = children();
            // Keys below the current minimum also descend into the first child.
            auto it = std::ranges::upper_bound(branch, key, std::less<>(), &Child::key);
            return it == branch.begin() ? 0 : it - branch.begin() - 1;
        }
    };

    static std::pair<std::size_t, bool> locate(const Leaf& leaf, const Key& key) {
        auto it = std::ranges::lower_bound(leaf, key, std::less<>(), &Entry::key);
        return {it - leaf.begin(), it != leaf.end() && !std::less<>()(key, it->key)};
    }

public:
    class Snapshot;
    class Cursor {
    public:
        bool valid() const {
            return !_path.empty();
        }
        // key() and value() require valid() and borrow from the pinned version.
        const Key& key() const {
            return entry().key;
        }
        const Value& value() const {
            return entry().value;
        }
        void next() {
            // Leaf links would cross versions. Climb to the next subtree instead.
            while (!_path.empty()) {
                auto& [node, index] = _path.back();
                if (++index < node->size()) {
                    if (!node->is_leaf()) {
                        descend(node->children()[index].node.get(), nullptr);
                    }
                    return;
                }
                _path.pop_back();
            }
        }

    private:
        friend class Snapshot;
        struct Frame {
            const Node* node;
            std::size_t index;
        };

        Cursor(NodePtr root, const Key* key) : _root(std::move(root)) {
            descend(_root.get(), key);
            // The lower bound may lie just beyond the selected leaf.
            if (_path.back().index == _path.back().node->size()) {
                _path.pop_back();
                next();
            }
        }
        void descend(const Node* node, const Key* key) {
            while (!node->is_leaf()) {
                auto index = key != nullptr ? node->child_index(*key) : 0;
                _path.push_back({node, index});
                node = node->children()[index].node.get();
            }
            _path.push_back({node, key != nullptr ? locate(node->entries(), *key).first : 0});
        }
        const Entry& entry() const {
            const auto& [node, index] = _path.back();
            return node->entries()[index];
        }

        NodePtr _root;
        std::vector<Frame> _path;
    };

    class Snapshot {
    public:
        std::optional<Value> get(const Key& key) const {
            auto* node = _root.get();
            while (!node->is_leaf()) {
                node = node->children()[node->child_index(key)].node.get();
            }
            const auto& leaf = node->entries();
            const auto [index, found] = locate(leaf, key);
            if (!found) {
                return std::nullopt;
            }
            return leaf[index].value;
        }
        Cursor begin() const {
            return Cursor(_root, nullptr);
        }
        Cursor lower_bound(const Key& key) const {
            return Cursor(_root, &key);
        }

    private:
        friend class CowBPlusTree;
        explicit Snapshot(NodePtr root) : _root(std::move(root)) {}
        NodePtr _root;
    };

    Snapshot snapshot() const {
        return Snapshot(_root.load());
    }
    std::optional<Value> get(const Key& key) const {
        return snapshot().get(key);
    }
    void put(const Key& key, Value value) {
        update(key, &value);
    }
    bool erase(const Key& key) {
        return update(key, nullptr);
    }

private:
    // Replacing a subtree yields one node, two after splitting, or none for
    // a missing erase. The same packing rule handles overflow and underflow.
    struct Change {
        NodePtr left;
        NodePtr right;
    };

    template <typename Slots>
    static Change pack(Slots slots) {
        NodePtr right;
        if (slots.size() > Capacity) {
            auto mid = slots.begin() + slots.size() / 2;
            Slots tail(std::make_move_iterator(mid), std::make_move_iterator(slots.end()));
            slots.erase(mid, slots.end());
            right = std::make_shared<const Node>(std::move(tail));
        }
        return {std::make_shared<const Node>(std::move(slots)), std::move(right)};
    }

    template <typename Slots>
    static Change rebalance(Slots left, const Slots& right) {
        left.insert(left.end(), right.begin(), right.end());
        return pack(std::move(left));
    }

    static Child child(NodePtr node) {
        return {node->first_key(), std::move(node)};
    }

    static Change rewrite_leaf(const Leaf& leaf, const Key& key, Value* value) {
        const auto [index, found] = locate(leaf, key);
        if (value == nullptr && !found) {
            return {};
        }
        // Copy only the surviving entries, even when replacing a large value.
        const auto pos = leaf.begin() + index;
        Leaf entries;
        entries.reserve(leaf.size() + (found ? 0 : 1));
        entries.insert(entries.end(), leaf.begin(), pos);
        if (value != nullptr) {
            entries.push_back({found ? pos->key : key, std::move(*value)});
        }
        entries.insert(entries.end(), found ? pos + 1 : pos, leaf.end());
        return pack(std::move(entries));
    }

    static Change rewrite(const Node& node, const Key& key, Value* value) {
        if (node.is_leaf()) {
            return rewrite_leaf(node.entries(), key, value);
        }
        auto index = node.child_index(key);
        auto change = rewrite(*node.children()[index].node, key, value);
        if (!change.left) {
            return {};
        }
        Branch children = node.children();
        if (change.left->size() < kMinSize) {
            // Repack the underfull child with an adjacent sibling, in key order.
            children[index].node = std::move(change.left);
            if (index > 0) {
                --index;
            }
            const auto& left = *children[index].node;
            const auto& right = *children[index + 1].node;
            change = left.is_leaf() ? rebalance(left.entries(), right.entries()) :
                                      rebalance(left.children(), right.children());
            children.erase(children.begin() + index + 1);
        }
        children[index] = child(std::move(change.left));
        if (change.right) {
            children.insert(children.begin() + index + 1, child(std::move(change.right)));
        }
        return pack(std::move(children));
    }

    bool update(const Key& key, Value* value) {
        auto [left, right] = rewrite(*_root.load(), key, value);
        if (!left) {
            return false;
        }
        if (right) {
            left = std::make_shared<const Node>(Branch{child(std::move(left)), child(std::move(right))});
        } else if (!left->is_leaf() && left->size() == 1) {
            left = left->children().front().node;
        }
        _root.store(std::move(left));
        return true;
    }

    std::atomic<NodePtr> _root{std::make_shared<const Node>()};
};

} // namespace pain::common
