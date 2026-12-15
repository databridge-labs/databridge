#include "databridge/engine.hpp"

int main() {
    return databridge::engine_name() == "DataBridge" ? 0 : 1;
}
