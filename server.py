#!/usr/bin/env python

import asyncio
import inspect
import json
import logging
import time
from functools import wraps


class FunctionRegistry:
    def __init__(self, namespace: str):
        self.namespace = namespace
        self.functions = {}

    def get(self, name: str):
        return self.functions.get(name)

    def register(self, name: str):
        def decorator(fn):
            if inspect.iscoroutinefunction(fn):
                async_fn = fn
            else:

                async def async_fn(*args, **kwargs):
                    return await asyncio.to_thread(fn, *args, **kwargs)

            @wraps(fn)
            async def wrapper(*args, **kwargs):
                start = time.perf_counter()
                try:
                    return await async_fn(*args, **kwargs)
                finally:
                    duration = time.perf_counter() - start
                    # logging.info(f"[RPC] {dir(self)}")
                    logging.info(
                        f"[RPC] call = {self.namespace}.{name}({args}, {kwargs})"
                    )
                    logging.info(f"[RPC] duration = {duration:.4f}s")

            self.functions[name] = wrapper
            return wrapper

        return decorator


class RpcServerProtocol(asyncio.Protocol):
    def __init__(
        self,
        registry: FunctionRegistry,
    ):
        self.transport = None
        self.registry = registry

    def connection_made(self, transport):
        peername = transport.get_extra_info("peername")
        logging.info(f"Connetion from {peername}")
        self.transport = transport

    def data_received(self, data):
        text = data.decode()
        while "\n" in text:
            request, text = text.split("\n", 1)
            request = request.strip()
            if not request:
                continue
            logging.info(f"Received line: {request!r}")
            asyncio.create_task(self._handle_request(request))

    async def _handle_request(self, request: str):
        try:
            request = json.loads(request)
            func_name = request.get("func_name")
            args = request.get("args", [])
            kwargs = request.get("kwargs", {})

            fn = self.registry.get(func_name)
            if fn is None:
                response = {"error": f"unknown function {func_name!r}"}
            else:
                try:
                    result = await fn(*args, **kwargs)
                    response = {"result": result}
                except Exception as e:
                    response = {"error": repr(e)}

        except Exception as e:
            response = {"error": f"bad request: {e!r}"}

        out = f"{json.dumps(response)}\n"
        logging.info(f"Sending: {out!r}")
        self.transport.write(out.encode())
        self.transport.close()


async def main(registry: FunctionRegistry):
    loop = asyncio.get_running_loop()
    server = await loop.create_server(
        lambda: RpcServerProtocol(registry),
        "localhost",
        8080,
    )
    async with server:
        await server.serve_forever()


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="[%(asctime)s] %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S %Z",
    )

    REGISTRY = FunctionRegistry("REGISTRY")

    @REGISTRY.register("sleep")
    def sleep(t: int) -> None:
        time.sleep(t)

    @REGISTRY.register("add")
    def add(a: int, b: int) -> int:
        return a + b

    @REGISTRY.register("upper")
    def upper(s: str) -> str:
        return s.upper()

    asyncio.run(main(REGISTRY))
