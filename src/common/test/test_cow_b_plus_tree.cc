#include "common/cow_b_plus_tree.h"

#include <gtest/gtest.h>
#include <atomic>
#include <deque>
#include <latch>
#include <map>
#include <optional>
#include <random>
#include <set>
#include <string>
#include <thread>
#include <utility>
#include <vector>

namespace pain::common {
namespace {

// Small capacities force splits, redistribution and merges at several levels.
// NOLINTBEGIN(readability-magic-numbers)
template <std::size_t Capacity>
using IntTree = CowBPlusTree<int, int, Capacity>;
using Tree = IntTree<4>;

TEST(CowBPlusTreeTest, EmptyAndBinaryKeys) {
    using namespace std::string_literals;
    CowBPlusTree<std::string, std::string> tree;
    auto empty = tree.snapshot();
    EXPECT_FALSE(empty.begin().valid());
    EXPECT_FALSE(empty.lower_bound("").valid());
    EXPECT_FALSE(tree.erase(""));

    tree.put("a\0b"s, "value\0"s);
    tree.put("a", "first");
    tree.put("", "");
    auto before = tree.snapshot();
    tree.put("a", "second");
    EXPECT_EQ(before.get("a"), "first");
    EXPECT_EQ(tree.get("a"), "second");
    EXPECT_EQ(tree.get(""), "");
    EXPECT_FALSE(empty.get("a"));

    auto cursor = tree.snapshot().lower_bound("a\0"s);
    ASSERT_TRUE(cursor.valid());
    EXPECT_EQ(cursor.key(), "a\0b"s);
    EXPECT_EQ(cursor.value(), "value\0"s);
    cursor.next();
    EXPECT_FALSE(cursor.valid());
}

TEST(CowBPlusTreeTest, CopiesOnlyTheChangedPathAndReleasesOldNodes) {
    Tree tree;
    for (int i = 0; i < 128; ++i) {
        tree.put(i, i);
    }
    std::weak_ptr<const Tree::Node> old_root;
    {
        auto before = tree.snapshot();
        old_root = before._root;
        EXPECT_FALSE(tree.erase(-1));
        EXPECT_EQ(before._root, tree.snapshot()._root);
        tree.put(0, -1);
        auto after = tree.snapshot();
        auto* old_node = before._root.get();
        auto* new_node = after._root.get();
        while (!old_node->is_leaf()) {
            ASSERT_NE(old_node, new_node);
            ASSERT_EQ(old_node->size(), new_node->size());
            for (std::size_t i = 1; i < old_node->size(); ++i) {
                EXPECT_EQ(old_node->children()[i].node, new_node->children()[i].node);
            }
            old_node = old_node->children().front().node.get();
            new_node = new_node->children().front().node.get();
        }
        EXPECT_NE(old_node, new_node);
        EXPECT_EQ(before.get(0), 0);
        EXPECT_EQ(after.get(0), -1);
    }
    EXPECT_TRUE(old_root.expired());
}

TEST(CowBPlusTreeTest, CursorPinsItsVersionAcrossLeafGapsAndRootCollapse) {
    auto cursor = [] {
        Tree tree;
        for (int i = 0; i < 128; i += 2) {
            tree.put(i, -i);
        }
        auto view = tree.snapshot();
        EXPECT_FALSE(view.lower_bound(127).valid());
        // The first leaf ends at 2. Seeking 3 must advance to the next leaf.
        auto it = view.lower_bound(3);
        for (int i = 0; i < 128; i += 2) {
            EXPECT_TRUE(tree.erase(i));
        }
        EXPECT_FALSE(tree.snapshot().begin().valid());
        EXPECT_TRUE(tree.snapshot()._root->is_leaf());
        return it;
    }();
    for (int i = 4; i < 128; i += 2) {
        ASSERT_TRUE(cursor.valid());
        EXPECT_EQ(cursor.key(), i);
        EXPECT_EQ(cursor.value(), -i);
        cursor.next();
    }
    EXPECT_FALSE(cursor.valid());
}

TEST(CowBPlusTreeTest, RedistributesBeforeMergingAndKeepsOldBounds) {
    Tree tree;
    for (int i = 0; i < 6; ++i) {
        tree.put(i, i);
    }
    auto before = tree.snapshot();
    // [0, 1] [2, 3, 4, 5] becomes [1, 2] [3, 4, 5].
    ASSERT_TRUE(tree.erase(0));
    auto middle = tree.snapshot();
    ASSERT_EQ(middle._root->children().size(), 2U);
    EXPECT_EQ(middle._root->children()[1].key, 3);
    // Both children now fit into one leaf after deleting 1.
    ASSERT_TRUE(tree.erase(1));
    EXPECT_TRUE(tree.snapshot()._root->is_leaf());
    auto first = tree.snapshot().lower_bound(-1);
    ASSERT_TRUE(first.valid());
    EXPECT_EQ(first.key(), 2);
    EXPECT_EQ(middle.get(1), 1);
    EXPECT_EQ(before.get(0), 0);
    EXPECT_FALSE(tree.get(1));
}

using Model = std::map<int, int>;

// Derive subtree bounds from the leaves without using the tree's routing or first_key().
template <std::size_t Capacity>
void check_invariants(const typename IntTree<Capacity>::Snapshot& view) {
    struct Bounds {
        int first;
        int last;
    };
    std::optional<int> leaf_depth;
    auto visit = [&](auto& self, const auto& node, int depth) -> std::optional<Bounds> {
        if (!node) {
            ADD_FAILURE() << "Null node at depth " << depth;
            return std::nullopt;
        }
        const auto size = node->is_leaf() ? node->entries().size() : node->children().size();
        EXPECT_LE(size, Capacity);
        if (depth > 0) {
            EXPECT_GE(size, (Capacity + 1) / 2);
        }
        if (node->is_leaf()) {
            EXPECT_EQ(depth, leaf_depth.value_or(depth));
            leaf_depth = depth;
            const auto& entries = node->entries();
            if (entries.empty()) {
                return std::nullopt;
            }
            for (std::size_t i = 1; i < size; ++i) {
                EXPECT_LT(entries[i - 1].key, entries[i].key);
            }
            return Bounds{entries.front().key, entries.back().key};
        }
        EXPECT_GE(size, 2U);
        std::optional<Bounds> bounds;
        for (const auto& child : node->children()) {
            auto range = self(self, child.node, depth + 1);
            if (!range) {
                ADD_FAILURE() << "Empty subtree at separator " << child.key;
                return std::nullopt;
            }
            EXPECT_EQ(child.key, range->first);
            if (bounds) {
                EXPECT_LT(bounds->last, range->first);
                bounds->last = range->last;
            } else {
                bounds = range;
            }
        }
        return bounds;
    };
    visit(visit, view._root, 0);
}

template <std::size_t Capacity>
void check_snapshot(const typename IntTree<Capacity>::Snapshot& view, const Model& expected) {
    check_invariants<Capacity>(view);
    ASSERT_FALSE(testing::Test::HasFailure());
    auto cursor = view.begin();
    for (const auto& [key, value] : expected) {
        ASSERT_TRUE(cursor.valid());
        ASSERT_EQ(cursor.key(), key);
        ASSERT_EQ(cursor.value(), value);
        cursor.next();
    }
    ASSERT_FALSE(cursor.valid());
}

void check_lookup(const auto& view, const Model& expected, int key) {
    auto bound = view.lower_bound(key);
    auto it = expected.lower_bound(key);
    ASSERT_EQ(bound.valid(), it != expected.end());
    if (bound.valid()) {
        EXPECT_EQ(bound.key(), it->first);
        EXPECT_EQ(bound.value(), it->second);
    }
    if (it != expected.end() && it->first == key) {
        EXPECT_EQ(view.get(key), it->second);
    } else {
        EXPECT_FALSE(view.get(key));
    }
}

template <std::size_t Capacity>
void check_update(IntTree<Capacity>& tree, Model& expected, int key, std::optional<int> value) {
    auto before = tree.snapshot();
    auto old_value = before.get(key);
    if (value) {
        tree.put(key, *value);
        expected[key] = *value;
    } else {
        ASSERT_EQ(tree.erase(key), expected.erase(key) != 0);
    }
    EXPECT_EQ(before.get(key), old_value);
    auto after = tree.snapshot();
    check_snapshot<Capacity>(after, expected);
    check_lookup(after, expected, key);
}

template <std::size_t Capacity>
void check_map() {
    IntTree<Capacity> tree;
    Model expected;
    std::mt19937 random(42);
    std::uniform_int_distribution<int> keys(-64, 64);
    for (int step = 0; step < 1500; ++step) {
        SCOPED_TRACE(step);
        const int key = keys(random);
        check_update(tree, expected, key, random() % 2 == 0 ? std::optional{step} : std::nullopt);
    }
}

TEST(CowBPlusTreeTest, MatchesOrderedMapAtOddAndEvenCapacities) {
    check_map<3>();
    check_map<4>();
}

TEST(CowBPlusTreeTest, RandomSnapshotsMatchTheirOwnOrderedMaps) {
    Tree tree;
    Model expected;
    std::vector<std::pair<Tree::Snapshot, Model>> history;
    std::mt19937 random(73);
    std::uniform_int_distribution<int> keys(-32, 32);
    for (int step = 0; step < 1000; ++step) {
        SCOPED_TRACE(step);
        if (step % 50 == 0) {
            history.emplace_back(tree.snapshot(), expected);
        }
        const int key = keys(random);
        check_update(tree, expected, key, random() % 2 == 0 ? std::optional{step} : std::nullopt);
        const auto index = random() % history.size();
        SCOPED_TRACE(index);
        const auto& [snapshot, reference] = history[index];
        check_lookup(snapshot, reference, key);
        check_snapshot<4>(snapshot, reference);
    }
    for (const auto& [snapshot, reference] : history) {
        check_snapshot<4>(snapshot, reference);
        for (int key = -33; key <= 33; ++key) {
            check_lookup(snapshot, reference, key);
        }
    }
}

TEST(CowBPlusTreeTest, ExhaustsReachableTreesOnEightKeys) {
    // Eight keys suffice to split a branch at capacity three. Values are fixed by key.
    using SmallTree = IntTree<3>;
    SmallTree tree;
    std::deque<std::pair<SmallTree::Snapshot, Model>> pending;
    std::set<std::vector<int>> seen;
    auto enqueue = [&](const auto& view, const Model& expected) {
        // Distinguish equal maps with different layouts by recording branch arities
        // (negative), leaf sizes (nonnegative) and leaf keys in preorder.
        std::vector<int> state;
        auto encode = [&](auto& self, const auto& node) -> void {
            if (node->is_leaf()) {
                state.push_back(static_cast<int>(node->size()));
                for (const auto& entry : node->entries()) {
                    state.push_back(entry.key);
                }
            } else {
                state.push_back(-static_cast<int>(node->size()));
                for (const auto& child : node->children()) {
                    self(self, child.node);
                }
            }
        };
        encode(encode, view._root);
        if (seen.insert(std::move(state)).second) {
            pending.emplace_back(view, expected);
        }
    };
    enqueue(tree.snapshot(), {});
    while (!pending.empty()) {
        auto [before, model] = std::move(pending.front());
        pending.pop_front();
        SCOPED_TRACE(testing::PrintToString(model));
        for (int key = 0; key < 8; ++key) {
            check_lookup(before, model, key);
            for (bool put : {false, true}) {
                SCOPED_TRACE(testing::Message() << (put ? "put " : "erase ") << key);
                // Fork both operations from the same immutable state.
                tree._root.store(before._root);
                auto expected = model;
                check_update(tree, expected, key, put ? std::optional{-key} : std::nullopt);
                check_snapshot<3>(before, model);
                ASSERT_FALSE(HasFailure());
                enqueue(tree.snapshot(), expected);
            }
        }
    }
    // For n = 0..8, the possible leaf layouts number 1,1,1,1,1,2,2,3,4.
    // Each fixes the branch layout. Weighting by C(8, n) gives 359 states.
    EXPECT_EQ(seen.size(), 359U);
}

TEST(CowBPlusTreeTest, ReadersSeeCompletePrefixesDuringWrites) {
    Tree tree;
    tree.put(0, 0);
    std::latch pinned(1);
    std::atomic<bool> finished = false;
    std::jthread reader([&] {
        auto first = tree.snapshot();
        pinned.count_down();
        do {
            auto view = tree.snapshot();
            int next = 0;
            for (auto it = view.begin(); it.valid(); it.next()) {
                ASSERT_EQ(it.key(), next);
                ASSERT_EQ(it.value(), -next);
                ++next;
            }
            EXPECT_GT(next, 0);
            EXPECT_FALSE(view.get(next));
        } while (!finished.load());
        EXPECT_EQ(first.get(0), 0);
        EXPECT_FALSE(first.get(1));
        EXPECT_EQ(tree.get(1023), -1023);
    });
    pinned.wait();
    for (int i = 1; i < 1024; ++i) {
        tree.put(i, -i);
    }
    finished = true;
}
// NOLINTEND(readability-magic-numbers)

} // namespace
} // namespace pain::common
