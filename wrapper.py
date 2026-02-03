#!/usr/bin/env python3
"""
MCP Job Wrapper - Zero friction async wrapper for any MCP server.

Usage:
    python wrapper.py <command> [args...]

Example:
    python wrapper.py codex mcp-server
    python wrapper.py uvx some-mcp-server --option value

The wrapper:
- Launches the upstream MCP server
- Exposes the same tools (same name, description, schema)
- Each tool returns a job_id immediately instead of blocking
- Adds job_status, job_result, job_cancel, job_list tools

Environment variables:
- MCP_WRAPPER_RESULT_TIMEOUT: Seconds to wait in job_result (default: 220)
- MCP_WRAPPER_MAX_JOBS: Max jobs to keep in memory (default: 100)
- MCP_WRAPPER_POOL_SIZE: Max upstream processes for parallelism (default: 1)
- MCP_WRAPPER_PARALLEL_UPSTREAM: Allow parallel requests on a single upstream (default: 0)
"""

import asyncio
import errno
import json
import logging
import os
import signal
import sys
import time
from unittest import result
import uuid
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Literal, Optional, TextIO

import anyio
import anyio.lowlevel
from anyio.abc import Process
from anyio.streams.memory import MemoryObjectReceiveStream, MemoryObjectSendStream
from anyio.streams.text import TextReceiveStream

import mcp.types as types
from mcp import ClientSession
from mcp.server import Server
from mcp.server.stdio import stdio_server
from mcp.shared.message import SessionMessage
from mcp.types import (
    Tool,
    TextContent,
    ClientNotification,
    CancelledNotification,
    CancelledNotificationParams,
)

logger = logging.getLogger(__name__)

# =============================================================================
# Configuration
# =============================================================================

RESULT_TIMEOUT = float(os.environ.get("MCP_WRAPPER_RESULT_TIMEOUT", "220"))
MAX_JOBS = int(os.environ.get("MCP_WRAPPER_MAX_JOBS", "100"))
POOL_SIZE = max(1, int(os.environ.get("MCP_WRAPPER_POOL_SIZE", "1")))
PARALLEL_UPSTREAM = os.environ.get("MCP_WRAPPER_PARALLEL_UPSTREAM", "0").strip().lower() in (
    "1",
    "true",
    "yes",
    "y",
)
PROCESS_TERMINATION_TIMEOUT = 2.0


# =============================================================================
# Vendored stdio_client with process exposure
# =============================================================================


def _get_executable_command(command: str) -> str:
    """Normalize command for current platform."""
    if sys.platform == "win32":
        # On Windows, try to resolve .cmd/.bat extensions
        import shutil
        resolved = shutil.which(command)
        return resolved if resolved else command
    return command


async def _terminate_process_tree(process: Process, timeout_seconds: float = 2.0) -> None:
    """
    Terminate a process and all its children.
    
    POSIX: Uses killpg() since we spawn with start_new_session=True
    Windows: Uses simple kill (Job Objects would require pywin32)
    """
    pid = getattr(process, "pid", None)
    if not pid:
        return

    if sys.platform == "win32":
        # Windows: simple terminate/kill
        try:
            process.terminate()
            with anyio.move_on_after(timeout_seconds):
                await process.wait()
            process.kill()
        except Exception:
            pass
    else:
        # POSIX: kill process group
        try:
            pgid = os.getpgid(pid)
            os.killpg(pgid, signal.SIGTERM)

            with anyio.move_on_after(timeout_seconds):
                while True:
                    try:
                        os.killpg(pgid, 0)  # Check if still alive
                        await anyio.sleep(0.1)
                    except ProcessLookupError:
                        return

            try:
                os.killpg(pgid, signal.SIGKILL)
            except ProcessLookupError:
                pass

        except (ProcessLookupError, PermissionError, OSError) as e:
            logger.warning(f"Process group termination failed for PID {pid}: {e}")
            try:
                process.terminate()
                with anyio.move_on_after(timeout_seconds):
                    await process.wait()
                process.kill()
            except Exception:
                pass


def _kill_process_tree_sync(process: Process) -> None:
    """
    Synchronous version of process tree kill for use in hard_exit.
    MUST be called after process was spawned with start_new_session=True.
    """
    pid = getattr(process, "pid", None)
    if not pid:
        return

    if sys.platform == "win32":
        try:
            process.kill()
        except Exception:
            pass
    else:
        # POSIX: kill process group with SIGKILL (no waiting)
        try:
            pgid = os.getpgid(pid)
            os.killpg(pgid, signal.SIGKILL)
        except (ProcessLookupError, PermissionError, OSError):
            try:
                os.kill(pid, signal.SIGKILL)
            except Exception:
                pass


@asynccontextmanager
async def stdio_client_with_process(
    command: str,
    args: List[str],
    env: Optional[Dict[str, str]] = None,
    cwd: Optional[Path] = None,
    errlog: TextIO = sys.stderr,
    encoding: str = "utf-8",
):
    """
    Vendored stdio_client that also yields the process handle.
    
    Yields: (read_stream, write_stream, process)
    """
    read_stream: MemoryObjectReceiveStream[SessionMessage | Exception]
    read_stream_writer: MemoryObjectSendStream[SessionMessage | Exception]
    write_stream: MemoryObjectSendStream[SessionMessage]
    write_stream_reader: MemoryObjectReceiveStream[SessionMessage]

    read_stream_writer, read_stream = anyio.create_memory_object_stream(0)
    write_stream, write_stream_reader = anyio.create_memory_object_stream(0)

    process: Optional[Process] = None

    try:
        resolved_command = _get_executable_command(command)

        # Spawn with start_new_session=True for safe killpg
        process = await anyio.open_process(
            [resolved_command, *args],
            env=env,
            stderr=errlog,
            cwd=cwd,
            start_new_session=True,
        )
    except OSError:
        await read_stream.aclose()
        await write_stream.aclose()
        await read_stream_writer.aclose()
        await write_stream_reader.aclose()
        raise

    async def stdout_reader():
        assert process.stdout, "Process missing stdout"
        try:
            async with read_stream_writer:
                buffer = ""
                async for chunk in TextReceiveStream(process.stdout, encoding=encoding):
                    lines = (buffer + chunk).split("\n")
                    buffer = lines.pop()
                    for line in lines:
                        try:
                            message = types.JSONRPCMessage.model_validate_json(line)
                        except Exception as exc:
                            logger.exception("Failed to parse JSONRPC message")
                            await read_stream_writer.send(exc)
                            continue
                        await read_stream_writer.send(SessionMessage(message))
        except anyio.ClosedResourceError:
            await anyio.lowlevel.checkpoint()

    async def stdin_writer():
        assert process.stdin, "Process missing stdin"
        try:
            async with write_stream_reader:
                async for session_message in write_stream_reader:
                    json_str = session_message.message.model_dump_json(
                        by_alias=True, exclude_none=True
                    )
                    await process.stdin.send((json_str + "\n").encode(encoding))
        except anyio.ClosedResourceError:
            await anyio.lowlevel.checkpoint()

    async with anyio.create_task_group() as tg:
        tg.start_soon(stdout_reader)
        tg.start_soon(stdin_writer)
        try:
            yield read_stream, write_stream, process
        finally:
            # Clean shutdown sequence
            if process.stdin:
                try:
                    await process.stdin.aclose()
                except Exception:
                    pass

            try:
                with anyio.fail_after(PROCESS_TERMINATION_TIMEOUT):
                    await process.wait()
            except TimeoutError:
                await _terminate_process_tree(process)
            except ProcessLookupError:
                pass

            await read_stream.aclose()
            await write_stream.aclose()
            await read_stream_writer.aclose()
            await write_stream_reader.aclose()


# =============================================================================
# Fatal Error Handling
# =============================================================================

# Global references to upstream processes for hard_exit
_UPSTREAM_PROCESSES: set[Process] = set()


def is_fatal_io(e: Exception) -> bool:
    """Check if exception is a fatal I/O error (upstream dead)."""
    if isinstance(e, (BrokenPipeError, EOFError, ConnectionResetError, ConnectionAbortedError)):
        return True
    if isinstance(e, OSError) and getattr(e, "errno", None) in (
        errno.EPIPE,
        errno.ECONNRESET,
        errno.ECONNABORTED,
        errno.EBADF,
    ):
        return True
    return False


def hard_exit(msg: str, e: Exception) -> None:
    """Exit immediately on fatal errors. Kills upstream process first."""
    print(f"[FATAL] {msg}: {type(e).__name__}: {e}", file=sys.stderr, flush=True)
    
    # Kill upstream process trees before exiting
    for proc in list(_UPSTREAM_PROCESSES):
        _kill_process_tree_sync(proc)
    
    os._exit(1)


# =============================================================================
# Job Store
# =============================================================================

JobState = Literal["queued", "running", "completed", "failed", "cancelled"]


@dataclass
class Job:
    job_id: str
    tool_name: str
    arguments: Dict[str, Any]
    description: str = ""
    state: JobState = "queued"
    created_at: float = field(default_factory=time.time)
    started_at: Optional[float] = None
    ended_at: Optional[float] = None
    result: Optional[Any] = None
    error: Optional[str] = None
    upstream_request_id: Optional[Any] = None
    cancel_requested: bool = False
    _task: Optional[asyncio.Task] = None
    _worker: Optional["UpstreamClient"] = None


def truncate_description(desc: str, max_len: int = 50) -> str:
    """Truncate description to max_len chars."""
    if not desc:
        return ""
    if len(desc) <= max_len:
        return desc
    return desc[:max_len - 3].rstrip() + "..."


def timestamp_to_iso(ts: Optional[float]) -> Optional[str]:
    """Convert Unix timestamp to ISO 8601 string."""
    if ts is None:
        return None
    return datetime.fromtimestamp(ts, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


JOBS: Dict[str, Job] = {}


def cleanup_old_jobs() -> None:
    """Remove oldest terminated jobs if we exceed MAX_JOBS."""
    if len(JOBS) <= MAX_JOBS:
        return

    terminated = [
        j for j in JOBS.values()
        if j.state in ("completed", "failed", "cancelled")
    ]
    terminated.sort(key=lambda j: j.created_at)

    to_remove = len(JOBS) - MAX_JOBS
    for job in terminated[:to_remove]:
        del JOBS[job.job_id]


def job_to_dict(job: Job, include_result: bool = False) -> Dict[str, Any]:
    now = time.time()
    d = {
        "job_id": job.job_id,
        "tool_name": job.tool_name,
        "description": job.description,
        "state": job.state,
        "created_at": timestamp_to_iso(job.created_at),
        "started_at": timestamp_to_iso(job.started_at),
        "ended_at": timestamp_to_iso(job.ended_at),
        "elapsed_seconds": round(
            (job.ended_at or now) - (job.started_at or job.created_at), 2
        ),
    }
    if job.error:
        d["error"] = job.error
    if include_result and job.state == "completed" and job.result is not None:
        d["result"] = job.result
    return d


# =============================================================================
# Upstream Client
# =============================================================================

class UpstreamClient:
    def __init__(self, command: str, args: List[str], allow_parallel: bool = False):
        self.command = command
        self.args = args
        self._session: Optional[ClientSession] = None
        self._process: Optional[Process] = None
        self._tools: Dict[str, Tool] = {}
        self._call_lock = asyncio.Lock()
        self._connect_lock = asyncio.Lock()
        self._connected = False
        self._stdio_context = None
        self._allow_parallel = allow_parallel

    async def connect(self) -> None:
        if self._connected:
            return
        async with self._connect_lock:
            if self._connected:
                return

            self._stdio_context = stdio_client_with_process(
                command=self.command,
                args=self.args,
                env=dict(os.environ),
            )
            read_stream, write_stream, process = await self._stdio_context.__aenter__()
            
            self._process = process
            _UPSTREAM_PROCESSES.add(process)

            self._session = ClientSession(read_stream, write_stream)
            await self._session.__aenter__()
            await self._session.initialize()

            tools_result = await self._session.list_tools()
            self._tools = {tool.name: tool for tool in tools_result.tools}
            self._connected = True

    async def close(self) -> None:
        """Properly close the upstream connection."""
        if self._session is not None:
            try:
                await self._session.__aexit__(None, None, None)
            except Exception as e:
                logger.debug(f"Error closing session: {e}")
            self._session = None
        
        if self._stdio_context is not None:
            try:
                await self._stdio_context.__aexit__(None, None, None)
            except Exception as e:
                logger.debug(f"Error closing stdio context: {e}")
            self._stdio_context = None

        if self._process is not None:
            _UPSTREAM_PROCESSES.discard(self._process)
        
        self._connected = False

    async def get_tools(self) -> Dict[str, Tool]:
        if not self._connected:
            await self.connect()
        return self._tools

    async def call_tool(self, job: Job) -> Any:
        """Call a tool on the upstream server."""
        if not self._connected:
            await self.connect()

        if self._allow_parallel:
            return await self._call_tool_unlocked(job)
        async with self._call_lock:
            return await self._call_tool_unlocked(job)

    async def _call_tool_unlocked(self, job: Job) -> Any:
        job.upstream_request_id = getattr(self._session, "_request_id", None)

        try:
            result = await self._session.call_tool(job.tool_name, job.arguments)
        except Exception as e:
            if is_fatal_io(e):
                hard_exit("Upstream MCP died", e)
            raise
        return self._normalize_result(result)

    async def send_cancel(self, request_id: Any, reason: str = "Cancelled by wrapper") -> None:
        """Send cancellation notification to upstream (best effort)."""
        if not self._session:
            logger.debug("send_cancel: no session, skipping")
            return

        try:
            logger.debug(f"Sending cancel notification for request_id={request_id}")
            await self._session.send_notification(
                ClientNotification(
                    CancelledNotification(
                        method="notifications/cancelled",
                        params=CancelledNotificationParams(
                            requestId=request_id,
                            reason=reason,
                        ),
                    )
                )
            )
            logger.debug(f"Cancel notification sent for request_id={request_id}")
        except Exception as e:
            if is_fatal_io(e):
                hard_exit("Upstream MCP died while sending cancel", e)
            # Best effort - upstream may not support cancellation
            logger.debug(f"Cancel notification failed (non-fatal): {type(e).__name__}: {e}")

    def _normalize_result(self, result: Any) -> Dict[str, Any]:
        # content = getattr(result, "content", None)
        # if content is None:
        #     return {"raw": str(result)}

        # blocks = []
        # text_parts = []

        # for item in content:
        #     item_type = getattr(item, "type", "unknown")
        #     block: Dict[str, Any] = {"type": item_type}

        #     if hasattr(item, "text"):
        #         text = item.text
        #         block["text"] = text
        #         if text:
        #             text_parts.append(str(text))
        #     elif hasattr(item, "data"):
        #         block["data"] = item.data
        #     else:
        #         block["repr"] = repr(item)

        #     blocks.append(block)

        # return {
        #     "content": blocks,
        #     "text": "\n".join(text_parts),
        #     "is_error": bool(getattr(result, "isError", False)),
        # }
        if hasattr(result, "model_dump"):
            return result.model_dump()
        return result


class UpstreamPool:
    def __init__(self, command: str, args: List[str], max_size: int, allow_parallel_upstream: bool) -> None:
        self.command = command
        self.args = args
        self.max_size = max(1, max_size)
        self._allow_parallel_upstream = allow_parallel_upstream
        self._use_idle_queue = not allow_parallel_upstream
        self._workers: List[UpstreamClient] = []
        self._idle: Optional[asyncio.Queue[UpstreamClient]] = (
            asyncio.Queue() if self._use_idle_queue else None
        )
        self._init_lock = asyncio.Lock()
        self._tools: Dict[str, Tool] = {}
        self._rr_index = 0

    async def _spawn_worker(self, add_idle: bool) -> UpstreamClient:
        worker = UpstreamClient(self.command, self.args, allow_parallel=self._allow_parallel_upstream)
        await worker.connect()
        self._workers.append(worker)
        if not self._tools:
            self._tools = await worker.get_tools()
        if add_idle and self._idle is not None:
            self._idle.put_nowait(worker)
        return worker

    async def _ensure_ready(self) -> None:
        if self._workers:
            return
        async with self._init_lock:
            if self._workers:
                return
            await self._spawn_worker(add_idle=self._use_idle_queue)

    async def get_tools(self) -> Dict[str, Tool]:
        await self._ensure_ready()
        return self._tools

    async def acquire(self) -> UpstreamClient:
        await self._ensure_ready()
        if not self._use_idle_queue:
            async with self._init_lock:
                if len(self._workers) < self.max_size:
                    return await self._spawn_worker(add_idle=False)
            worker = self._workers[self._rr_index % len(self._workers)]
            self._rr_index += 1
            return worker

        try:
            return self._idle.get_nowait()  # type: ignore[union-attr]
        except asyncio.QueueEmpty:
            async with self._init_lock:
                if len(self._workers) < self.max_size:
                    return await self._spawn_worker(add_idle=False)
            return await self._idle.get()  # type: ignore[union-attr]

    async def release(self, worker: UpstreamClient) -> None:
        if not self._use_idle_queue:
            return
        if worker in self._workers and self._idle is not None:
            await self._idle.put(worker)

    async def call_tool(self, job: Job) -> Any:
        worker = await self.acquire()
        job._worker = worker
        try:
            return await worker.call_tool(job)
        finally:
            await self.release(worker)

    async def close(self) -> None:
        for worker in list(self._workers):
            await worker.close()
        self._workers.clear()
        if self._idle is not None:
            while not self._idle.empty():
                try:
                    self._idle.get_nowait()
                except asyncio.QueueEmpty:
                    break


UPSTREAM: Optional[UpstreamPool] = None


# =============================================================================
# Job Execution
# =============================================================================

async def execute_job(job: Job) -> None:
    """Execute a job by calling the upstream tool."""
    job.state = "running"
    job.started_at = time.time()

    try:
        result = await UPSTREAM.call_tool(job)
        
        if job.cancel_requested or job.state == "cancelled":
            return
        
        job.result = result
        
        if result.get("is_error"):
            job.state = "failed"
            job.error = result.get("text") or "Upstream tool returned is_error"
        else:
            job.state = "completed"
            
    except asyncio.CancelledError:
        job.state = "cancelled"
        raise
    except Exception as e:
        job.state = "failed"
        job.error = f"{type(e).__name__}: {str(e)}"
    finally:
        job.ended_at = time.time()


# =============================================================================
# MCP Server
# =============================================================================

server = Server("mcp-job-wrapper")


@server.list_tools()
async def list_tools() -> List[Tool]:
    tools = []

    upstream_tools = await UPSTREAM.get_tools()
    for tool in upstream_tools.values():
        desc = tool.description or ""
        async_desc = f"[ASYNC] {desc}\n\nReturns a job_id immediately. Use job_result to get the result (it will wait for completion)."

        schema = dict(tool.inputSchema) if tool.inputSchema else {"type": "object", "properties": {}}
        properties = dict(schema.get("properties", {}))
        properties["job_description"] = {
            "type": "string",
            "description": "Brief description of this job (max 50 chars)",
            "maxLength": 50
        }
        schema["properties"] = properties

        tools.append(Tool(
            name=tool.name,
            description=async_desc,
            inputSchema=schema
        ))

    tools.extend([
        Tool(
            name="job_list",
            description="List all jobs with optional filtering and pagination",
            inputSchema={
                "type": "object",
                "properties": {
                    "state": {
                        "type": "string",
                        "description": "Filter by state",
                        "enum": ["queued", "running", "completed", "failed", "cancelled"]
                    },
                    "limit": {
                        "type": "integer",
                        "description": "Max jobs to return (default 20)",
                        "default": 20
                    },
                    "offset": {
                        "type": "integer",
                        "description": "Number of jobs to skip (default 0)",
                        "default": 0
                    }
                },
                "required": []
            }
        ),
        Tool(
            name="job_status",
            description="Get the current status of a job (returns immediately, does not wait)",
            inputSchema={
                "type": "object",
                "properties": {
                    "job_id": {"type": "string", "description": "The job ID"}
                },
                "required": ["job_id"]
            }
        ),
        Tool(
            name="job_result",
            description=f"Get the result of a job. Waits up to {RESULT_TIMEOUT}s for completion. If not done, returns with timed_out=true - call again to continue waiting.",
            inputSchema={
                "type": "object",
                "properties": {
                    "job_id": {"type": "string", "description": "The job ID"}
                },
                "required": ["job_id"]
            }
        ),
        Tool(
            name="job_cancel",
            description="Cancel a running or queued job (best effort - upstream may not support cancellation)",
            inputSchema={
                "type": "object",
                "properties": {
                    "job_id": {"type": "string", "description": "The job ID"}
                },
                "required": ["job_id"]
            }
        ),
    ])

    return tools


@server.call_tool()
async def call_tool(name: str, arguments: Dict[str, Any]) -> List[TextContent]:
    result: Any = None

    if name == "job_list":
        state_filter = arguments.get("state")
        limit = arguments.get("limit", 20)
        offset = arguments.get("offset", 0)
        
        jobs = list(JOBS.values())
        if state_filter:
            jobs = [j for j in jobs if j.state == state_filter]
        
        jobs.sort(key=lambda j: j.created_at, reverse=True)
        
        total = len(jobs)
        jobs = jobs[offset:offset + limit]
        
        result = {
            "jobs": [
                {
                    "job_id": j.job_id,
                    "description": j.description,
                    "tool_name": j.tool_name,
                    "state": j.state,
                    "created_at": timestamp_to_iso(j.created_at),
                    "elapsed_seconds": round(
                        (j.ended_at or time.time()) - (j.started_at or j.created_at), 2
                    ),
                }
                for j in jobs
            ],
            "total": total,
            "limit": limit,
            "offset": offset,
        }

    elif name == "job_status":
        job_id = arguments.get("job_id")
        job = JOBS.get(job_id)
        if not job:
            result = {"error": "unknown_job_id", "job_id": job_id}
        else:
            result = job_to_dict(job)

    elif name == "job_result":
        job_id = arguments.get("job_id")
        job = JOBS.get(job_id)
        if not job:
            result = {"error": "unknown_job_id", "job_id": job_id}
        else:
            if job._task and not job._task.done() and job.state in ("queued", "running"):
                # Use asyncio.wait (does NOT cancel task on timeout)
                done, pending = await asyncio.wait(
                    [job._task],
                    timeout=RESULT_TIMEOUT
                )
                
                if pending:
                    d = job_to_dict(job, include_result=False)
                    d.update({
                        "timed_out": True,
                        "should_retry": True,
                        "message": f"Job still running after {int(RESULT_TIMEOUT)}s timeout. Call job_result again with job_id {job_id} to continue waiting. If the elapsed_seconds exceeds 3 times the timeout, end your response by telling the user that the job is still running and may take longer than expected.",
                    })
                    result = d
                else:
                    result = job_to_dict(job, include_result=True)
            else:
                result = job_to_dict(job, include_result=True)

    elif name == "job_cancel":
        job_id = arguments.get("job_id")
        job = JOBS.get(job_id)
        if not job:
            result = {"error": "unknown_job_id", "job_id": job_id}
        else:
            if job.state in ("completed", "failed", "cancelled"):
                result = job_to_dict(job, include_result=True)
            else:
                job.cancel_requested = True
                
                if job.upstream_request_id is not None and job._worker is not None:
                    await job._worker.send_cancel(
                        job.upstream_request_id,
                        reason="Cancelled by user via wrapper"
                    )

                if job._task and not job._task.done():
                    job._task.cancel()

                job.state = "cancelled"
                job.ended_at = time.time()
                result = job_to_dict(job)

    else:
        upstream_tools = await UPSTREAM.get_tools()
        if name not in upstream_tools:
            result = {"error": f"unknown_tool: {name}"}
        else:
            job_description = truncate_description(arguments.pop("job_description", ""))
            
            job_id = uuid.uuid4().hex[:12]
            job = Job(
                job_id=job_id,
                tool_name=name,
                arguments=arguments,
                description=job_description,
            )
            JOBS[job_id] = job
            cleanup_old_jobs()
            
            job._task = asyncio.create_task(execute_job(job))
            await asyncio.sleep(0.01)

            result = job_to_dict(job, include_result=(job.state == "completed"))

    return [TextContent(type="text", text=json.dumps(result, indent=2, default=str, ensure_ascii=False))]


# =============================================================================
# Main
# =============================================================================

async def main():
    global UPSTREAM

    if sys.platform == "win32":
        import io
        sys.stdin = io.TextIOWrapper(sys.stdin.buffer, encoding='utf-8', errors='replace')
        sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding='utf-8', errors='replace', newline='\n')
        sys.stderr = io.TextIOWrapper(sys.stderr.buffer, encoding='utf-8', errors='replace')

    if len(sys.argv) < 2:
        print(f"Usage: {sys.argv[0]} <command> [args...]", file=sys.stderr)
        print(f"Example: {sys.argv[0]} codex mcp-server", file=sys.stderr)
        sys.exit(1)

    command = sys.argv[1]
    args = sys.argv[2:]

    UPSTREAM = UpstreamPool(command, args, POOL_SIZE, PARALLEL_UPSTREAM)

    # Connect eagerly (avoids Claude Desktop 5s timeout on list_tools)
    await UPSTREAM.get_tools()

    try:
        async with stdio_server() as (read_stream, write_stream):
            await server.run(
                read_stream,
                write_stream,
                server.create_initialization_options()
            )
    finally:
        # Proper shutdown: close upstream connection
        if UPSTREAM is not None:
            await UPSTREAM.close()


if __name__ == "__main__":
    asyncio.run(main())

