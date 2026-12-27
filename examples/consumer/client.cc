#include "src/client/rpc_client.hpp"
#include <iostream>

int main()
{
    lcz_rpc::client::RpcClient client(false, "127.0.0.1", 18879);
    Json::Value params, result;
    params["a"] = 20;
    params["b"] = 22;
    if (!client.call("add", params, result) || result.asInt() != 42)
        return 1;
    std::cout << "20 + 22 = " << result.asInt() << '\n';
}
