import fcntl
import hashlib
import os
import subprocess
from contextlib import contextmanager
from pathlib import Path

from checkpoint_harness.config import ClientSettings as Settings
from checkpoint_harness.redactor import redact_text


class GitReviewError(RuntimeError):
    pass


class GitProjectService:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.root = Path(settings.projects_root).resolve(strict=True)
        self.git = str(Path(settings.projects_git_executable).resolve(strict=True))
        self.review_root = Path(settings.patch_review_store_path)
        self.lock_root = Path(settings.patch_project_lock_path)
        for path in (self.review_root, self.lock_root):
            path.mkdir(parents=True, exist_ok=True, mode=0o700)
            path.chmod(0o700)

    def inspect_source(self, raw: str) -> dict[str, str]:
        submitted = Path(raw)
        if not submitted.is_absolute() or ".." in submitted.parts or submitted.is_symlink():
            raise GitReviewError("源项目路径无效")
        try:
            project = submitted.resolve(strict=True)
        except OSError as exc:
            raise GitReviewError("源项目不存在") from exc
        if project != submitted or project.parent != self.root or not project.is_dir():
            raise GitReviewError("源项目不在允许目录内")
        if self.run(project, "rev-parse", "--is-inside-work-tree").strip() != "true":
            raise GitReviewError("源项目不是 Git 仓库")
        branch = self.run(project, "symbolic-ref", "--short", "-q", "HEAD", check=False).strip()
        if not branch:
            raise GitReviewError("源项目处于 detached HEAD")
        head = self.run(project, "rev-parse", "HEAD").strip()
        if self.run(project, "status", "--porcelain=v1", "--untracked-files=all").strip():
            raise GitReviewError("源项目工作区不干净")
        return {"path": str(project), "realpath": str(project), "branch": branch, "head": head}

    def require_snapshot(self, project: str, branch: str, head: str) -> dict[str, str]:
        current = self.inspect_source(project)
        if current["branch"] != branch:
            raise GitReviewError("源项目分支已变化")
        if current["head"] != head:
            raise GitReviewError("源项目 HEAD 已变化")
        if (
            self.run(Path(project), "cat-file", "-e", f"{head}^{{commit}}", check=False, return_code=True)
            != 0
        ):
            raise GitReviewError("源 commit 不再存在")
        return current

    def create_bundle(self, project: str, head: str, destination: Path) -> tuple[str, int]:
        destination.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        destination.unlink(missing_ok=True)
        current = self.run(Path(project), "rev-parse", "HEAD").strip()
        if current != head:
            raise GitReviewError("创建 Bundle 前源 HEAD 已变化")
        self.run(Path(project), "bundle", "create", str(destination), "HEAD", timeout=120)
        destination.chmod(0o600)
        size = destination.stat().st_size
        if size > self.settings.agent_bundle_max_bytes:
            destination.unlink(missing_ok=True)
            raise GitReviewError("Git Bundle 超过大小限制")
        return self.file_sha256(destination), size

    def source_file(self, project: str, commit: str, relative: str) -> str | None:
        result = self.run(Path(project), "show", f"{commit}:{relative}", check=False, capture=True)
        return result if result is not None else None

    def prepare_worktree(
        self, operation_id: str, project: str, source_commit: str, patch_path: Path
    ) -> tuple[str, Path, str]:
        operation_root = self.review_root / operation_id
        if operation_root.parent != self.review_root or operation_root.is_symlink():
            raise GitReviewError("Review 工作目录无效")
        operation_root.mkdir(mode=0o700, exist_ok=True)
        operation_root.chmod(0o700)
        worktree = operation_root / "worktree"
        branch = f"checkpoint-review/{operation_id}"
        if worktree.exists():
            raise GitReviewError("Review Worktree 已存在")
        if (
            self.run(
                Path(project),
                "show-ref",
                "--verify",
                "--quiet",
                f"refs/heads/{branch}",
                check=False,
                return_code=True,
            )
            == 0
        ):
            raise GitReviewError("Review 临时分支已存在")
        try:
            self.run(
                Path(project), "worktree", "add", "-b", branch, str(worktree), source_commit, timeout=60
            )
            self.run(worktree, "apply", "--index", "--whitespace=error", str(patch_path), timeout=60)
            self.run(worktree, "diff", "--cached", "--check")
            tree_hash = self.run(worktree, "write-tree").strip()
            return branch, worktree, tree_hash
        except Exception:
            self.cleanup_worktree(project, worktree, branch, force=True)
            raise

    def accept(self, source: dict, patch: Path, review: dict, request: dict, *, approved: bool) -> str:
        """Accept a trusted local Worker result only for the exact request and snapshot."""
        project = source["path"]
        attempt = request.get("attempt_id")
        if (
            approved is not True
            or not attempt
            or not request.get("commands")
            or request.get("validation_only") is not False
            or review.get("scheduler_request") != request
            or review.get("test_attempt") != attempt
            or review.get("test_status") != "passed"
            or review.get("status") != "tests_passed"
            or review.get("test_exit_code") != 0
            or review.get("test_profile") != request.get("profile")
            or review.get("source_commit") != source["head"]
            or review.get("patch_sha256") != self.file_sha256(patch)
        ):
            raise GitReviewError("审批、测试回执或待合入补丁不匹配")
        import uuid

        with self.project_lock(project):
            self.require_snapshot(project, source["branch"], source["head"])
            branch, worktree, tree = self.prepare_worktree(
                uuid.uuid4().hex, project, source["head"], patch
            )
            try:
                if tree != review.get("tree_hash"):
                    raise GitReviewError("待合入文件树与测试版本不一致")
                self.run(
                    worktree,
                    "-c",
                    "user.name=CheckpointHarness",
                    "-c",
                    "user.email=review@localhost",
                    "commit",
                    "-m",
                    "Apply reviewed change",
                )
                commit = self.run(worktree, "rev-parse", "HEAD").strip()
                if self.run(worktree, "rev-parse", "HEAD^{tree}").strip() != tree:
                    raise GitReviewError("提交文件树已变化")
                self.require_snapshot(project, source["branch"], source["head"])
                self.run(Path(project), "merge", "--ff-only", commit)
                return commit
            finally:
                self.cleanup_worktree(project, worktree, branch, force=True)

    def cleanup_worktree(self, project: str, worktree: Path, branch: str, force: bool) -> None:
        if worktree.exists():
            args = ["worktree", "remove"]
            if force:
                args.append("--force")
            args.append(str(worktree))
            self.run(Path(project), *args, check=False)
        self.run(Path(project), "branch", "-D" if force else "-d", branch, check=False)
        operation_root = worktree.parent
        if operation_root.is_dir() and operation_root.parent == self.review_root:
            try:
                operation_root.rmdir()
            except OSError:
                pass

    @contextmanager
    def project_lock(self, realpath: str, *, blocking: bool = False):
        digest = hashlib.sha256(realpath.encode()).hexdigest()
        path = self.lock_root / f"{digest}.lock"
        descriptor = os.open(path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
        try:
            operation = fcntl.LOCK_EX | (0 if blocking else fcntl.LOCK_NB)
            try:
                fcntl.flock(descriptor, operation)
            except BlockingIOError as exc:
                raise GitReviewError("该项目正在执行其他写操作") from exc
            yield
        finally:
            fcntl.flock(descriptor, fcntl.LOCK_UN)
            os.close(descriptor)

    def run(
        self,
        project: Path,
        *arguments: str,
        timeout: int = 30,
        check: bool = True,
        capture: bool = False,
        return_code: bool = False,
    ):
        try:
            result = subprocess.run(
                [self.git, "-C", str(project), *arguments],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                timeout=timeout,
                check=False,
                env=self.environment(),
            )
        except (OSError, subprocess.TimeoutExpired) as exc:
            raise GitReviewError("受控 Git 操作失败或超时") from exc
        if return_code:
            return result.returncode
        if check and result.returncode != 0:
            raise GitReviewError(
                redact_text(result.stderr.decode(errors="replace"))[-1200:] or "Git 操作失败"
            )
        if not check and result.returncode != 0 and capture:
            return None
        return result.stdout.decode(errors="replace")

    @staticmethod
    def file_sha256(path: Path) -> str:
        digest = hashlib.sha256()
        with path.open("rb") as handle:
            while chunk := handle.read(1024 * 1024):
                digest.update(chunk)
        return digest.hexdigest()

    @staticmethod
    def environment() -> dict[str, str]:
        return {
            "PATH": "/usr/bin:/bin",
            "LANG": "C.UTF-8",
            "GIT_CONFIG_NOSYSTEM": "1",
            "GIT_CONFIG_GLOBAL": "/dev/null",
            "GIT_TERMINAL_PROMPT": "0",
            "GIT_ASKPASS": "/bin/false",
        }
