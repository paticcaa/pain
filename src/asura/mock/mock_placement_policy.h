#pragma once

#include <gmock/gmock.h>
#include "asura/placement.h"

namespace pain::asura::mock {

class MockPlacementPolicy : public PlacementPolicy {
public:
    MOCK_METHOD(Status, select_pg, (const FileID&, PlacementGroup*), (override));
};

} // namespace pain::asura::mock
