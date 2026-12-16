import uuid
from pathlib import Path

import httpx

from checkpoint_harness.config import ClientSettings as Settings
from checkpoint_harness.models import TestProfile


class PatchWorkerClient:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.base = settings.agent_worker_url.rstrip("/")

    async def create_review(
        self,
        *,
        review_id: str,
        task_id: str,
        source_commit: str,
        bundle_path: Path,
        bundle_sha256: str,
        patch_path: Path,
        patch_sha256: str,
        environment_template: str,
        project_key: str,
    ) -> dict:
        payload = {
            "review_id": review_id,
            "task_id": task_id,
            "source_commit": source_commit,
            "bundle_sha256": bundle_sha256,
            "bundle_size": bundle_path.stat().st_size,
            "patch_sha256": patch_sha256,
            "patch_size": patch_path.stat().st_size,
            "environment_template": environment_template,
            "project_key": project_key,
        }
        async with self.client() as client:
            await self.request(client, "POST", "/reviews", json=payload, expected={200, 201})
            for endpoint, path, digest in (
                ("bundle", bundle_path, bundle_sha256),
                ("patch", patch_path, patch_sha256),
            ):
                with path.open("rb") as handle:
                    await self.request(
                        client,
                        "POST",
                        f"/reviews/{review_id}/{endpoint}",
                        content=self.chunks(handle),
                        headers={"Content-Type": "application/octet-stream", "X-Content-SHA256": digest},
                    )
            return await self.request(client, "POST", f"/reviews/{review_id}/validate", json={})

    async def test(self, review_id: str, profile: TestProfile, attempt_id: str = "") -> dict:
        payload = {
            "attempt_id": attempt_id or uuid.uuid4().hex,
            "profile": profile.id,
            "timeout_seconds": profile.timeout_seconds,
            "commands": [value.model_dump() for value in profile.commands],
            "validation_only": profile.validation_only,
        }
        # Queue wait is not project test execution time; the Worker enforces the
        # profile timeout after the scheduler grants its exclusive slot.
        async with self.client(timeout=None) as client:
            try:
                return await self.request(client, "POST", f"/reviews/{review_id}/test", json=payload)
            except httpx.TransportError:
                # A lost reply does not imply that the command failed or never ran.
                return await self.lookup_attempt(review_id, profile.id, payload["attempt_id"])

    async def lookup_attempt(self, review_id: str, profile: str, attempt_id: str) -> dict:
        try:
            result = await self.status(review_id)
        except (httpx.HTTPError, RuntimeError, ValueError):
            result = {}
        if (
            isinstance(result, dict)
            and attempt_id
            and result.get("review_id") == review_id
            and result.get("test_attempt") == attempt_id
            and result.get("test_profile") == profile
            and result.get("test_status") in {"passed", "failed", "timed_out", "cancelled"}
        ):
            return result
        return {
            "test_status": "unknown",
            "test_summary": "测试回执未确认。请核对原测试结果，或人工检查后重新发起审核。",
        }

    async def status(self, review_id: str) -> dict:
        async with self.client() as client:
            return await self.request(client, "GET", f"/reviews/{review_id}")

    async def events(self, review_id: str, after_seq: int = 0) -> list[dict]:
        async with self.client() as client:
            value = await self.request(
                client, "GET", f"/reviews/{review_id}/events?after_seq={after_seq}"
            )
        return list(value.get("events", []))

    async def cancel(self, review_id: str) -> bool:
        async with self.client() as client:
            value = await self.request(client, "POST", f"/reviews/{review_id}/cancel", json={})
        return bool(value.get("cancelled"))

    async def cleanup(self, review_id: str) -> bool:
        async with self.client() as client:
            response = await client.post(f"/reviews/{review_id}/cleanup", json={})
            if response.status_code == 404:
                return True
            if response.status_code >= 400:
                raise RuntimeError(self.safe_error(response))
            return True

    def client(self, timeout: float | None = 60) -> httpx.AsyncClient:
        return httpx.AsyncClient(
            base_url=self.base,
            timeout=timeout,
            headers={"Authorization": f"Bearer {self.settings.agent_worker_token}"},
        )

    async def request(
        self,
        client: httpx.AsyncClient,
        method: str,
        path: str,
        expected: set[int] | None = None,
        **kwargs,
    ) -> dict:
        response = await client.request(method, path, **kwargs)
        if response.status_code not in (expected or {200, 201, 202}):
            raise RuntimeError(self.safe_error(response))
        return response.json()

    @staticmethod
    async def chunks(handle):
        while chunk := handle.read(1024 * 1024):
            yield chunk

    @staticmethod
    def safe_error(response: httpx.Response) -> str:
        try:
            detail = str(response.json().get("detail", "Worker request failed"))
        except Exception:
            detail = "Worker request failed"
        return f"Worker {response.status_code}: {detail[:500]}"
