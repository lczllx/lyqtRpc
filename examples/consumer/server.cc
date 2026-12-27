#include "src/server/rpc_server.hpp"

int main()
{
    using namespace lcz_rpc::server;
    ServiceFactory method;
    method.setMethodName("add");
    method.setParamdescribe("a", ValType::INTEGRAL);
    method.setParamdescribe("b", ValType::INTEGRAL);
    method.setReturntype(ValType::INTEGRAL);
    method.setServiceCallback([](const Json::Value &req, Json::Value &resp) {
        resp = req["a"].asInt() + req["b"].asInt();
    });

    RpcServer server({"127.0.0.1", 18879});
    server.registerMethod(method.build());
    server.start();
}
