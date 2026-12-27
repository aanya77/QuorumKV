from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Any

from framing import encode_message, read_message


@dataclass(frozen=True)
class NodeAddr:
    host: str
    port: int


@dataclass(frozen=True)
class QuorumResult:
    key: str
    found: bool
    value: str | None
    version: int
    deleted: bool
    acks: int
    repaired: int = 0


class QuorumError(RuntimeError):
    pass


class StaleWriteError(QuorumError):
    pass


class QuorumCoordinator:
    def __init__(
        self,
        nodes: list[NodeAddr],
        read_quorum: int | None = None,
        write_quorum: int | None = None,
        timeout: float = 1.5, cas_retries: int = 2) -> None:
        if not nodes:
            raise ValueError("nodes must not be empty")
        self.nodes = list(nodes)
        self.cas_retries = max(0, int(cas_retries))
        n = len(self.nodes)
        self.write_quorum = (n // 2) + 1 if write_quorum is None else write_quorum
        self.read_quorum = (n // 2) + 1 if read_quorum is None else read_quorum
        if not (1 <= self.write_quorum <= n) or not (1 <= self.read_quorum <= n):
            raise ValueError("quorum sizes must be between 1 and N")
        self.timeout = timeout

    async def _rpc(self, addr: NodeAddr, payload: dict[str, Any]) -> dict[str, Any]:
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(addr.host, addr.port),
            timeout=self.timeout,
        )
        try:
            writer.write(encode_message(payload))
            await asyncio.wait_for(writer.drain(), timeout=self.timeout)
            resp = await asyncio.wait_for(read_message(reader), timeout=self.timeout)
            if not resp.get("ok"):
                err = str(resp.get("error", "node error"))
                if err == "stale_write":
                    raise StaleWriteError(f"stale write conflict (current_version={resp.get('current_version')}")
                raise QuorumError(err)
            return resp
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass

    async def _fanout(self, payload: dict[str, Any]) -> list[tuple[NodeAddr, dict[str, Any] | Exception]]:
        tasks = [self._rpc(addr, payload) for addr in self.nodes]
        results = await asyncio.gather(*tasks, return_exceptions=True)
        paired: list[tuple[NodeAddr, dict[str, Any] | Exception]] = []
        for addr, res in zip(self.nodes, results):
            if isinstance(res, BaseException):
                paired.append((addr, Exception(str(res))))
            else:
                paired.append((addr, res))
        return paired


    async def _retry_cas(self, fn):
        last_err = None
        for attempt in range(self.cas_retries + 1):
            try:
                return await fn()
            except (StaleWriteError, QuorumError) as exc:
                last_err = exc
                if attempt >= self.cas_retries:
                    raise
                await asyncio.sleep(0.02 * (attempt + 1))
        if last_err is not None:
            raise last_err

    async def put(self, key: str, value: str) -> QuorumResult:
        async def _attempt():
            responses = await self._fanout({"op": "get", "key": key})
            max_version = 0
            for _, res in responses:
                if isinstance(res, dict) and res.get("found"):
                    max_version = max(max_version, int(res.get("version", 0)))
            next_version = max_version + 1

            write_results = await self._fanout(
                {"op": "put", "key": key, "value": value, "version": next_version, "strict": True}
            )
            acks = sum(1 for _, res in write_results if isinstance(res, dict))
            if acks < self.write_quorum:
                raise QuorumError(f"write quorum not met: {acks}/{self.write_quorum}")

            return QuorumResult(
                key=key,
                found=True,
                value=value,
                version=next_version,
                deleted=False,
                acks=acks,
            )

        return await self._retry_cas(_attempt)
    async def delete(self, key: str) -> QuorumResult:
        responses = await self._fanout({"op": "get", "key": key})
        max_version = 0
        for _, res in responses:
            if isinstance(res, dict) and res.get("found"):
                max_version = max(max_version, int(res.get("version", 0)))
        next_version = max_version + 1

        write_results = await self._fanout(
            {"op": "delete", "key": key, "version": next_version, "strict": True}
        )
        acks = sum(1 for _, res in write_results if isinstance(res, dict))
        if acks < self.write_quorum:
            raise QuorumError(f"delete quorum not met: {acks}/{self.write_quorum}")

        return QuorumResult(
            key=key,
            found=False,
            value=None,
            version=next_version,
            deleted=True,
            acks=acks,
        )

    async def get(self, key: str, repair: bool = True) -> QuorumResult:
        responses = await self._fanout({"op": "get", "key": key})
        ok_replies = [(addr, res) for addr, res in responses if isinstance(res, dict)]
        if len(ok_replies) < self.read_quorum:
            raise QuorumError(f"read quorum not met: {len(ok_replies)}/{self.read_quorum}")

        best_version = -1
        best_deleted = False
        best_value: str | None = None
        best_found = False

        for _, res in ok_replies:
            if not res.get("found"):
                continue
            ver = int(res.get("version", 0))
            deleted = bool(res.get("deleted", False))
            if ver > best_version:
                best_version = ver
                best_deleted = deleted
                best_value = None if deleted else res.get("value")
                best_found = not deleted

        repaired = 0
        if repair and best_version >= 0:
            repair_tasks = []
            for addr, res in ok_replies:
                res_found = bool(res.get("found"))
                res_ver = int(res.get("version", 0)) if res_found else 0
                res_deleted = bool(res.get("deleted", False)) if res_found else False
                if not res_found or res_ver < best_version or res_deleted != best_deleted:
                    if best_deleted:
                        msg = {"op": "delete", "key": key, "version": best_version}
                    else:
                        msg = {
                            "op": "put",
                            "key": key,
                            "value": best_value or "",
                            "version": best_version,
                        }
                    repair_tasks.append(self._rpc(addr, msg))

            if repair_tasks:
                repair_res = await asyncio.gather(*repair_tasks, return_exceptions=True)
                repaired = sum(1 for r in repair_res if not isinstance(r, BaseException))

        return QuorumResult(
            key=key,
            found=best_found,
            value=best_value,
            version=max(best_version, 0),
            deleted=best_deleted,
            acks=len(ok_replies),
            repaired=repaired,
        )
