from __future__ import annotations

import datetime as dt
import json

from a2a.server.agent_execution.agent_executor import AgentExecutor
from a2a.server.agent_execution.context import RequestContext
from a2a.server.events.event_queue import EventQueue

from a2a.types import (
    TaskStatus,
    TaskState,
    TaskStatusUpdateEvent,
    TaskArtifactUpdateEvent,
    Artifact,
    TextPart,
)

def _iso_now() -> str:
    return dt.datetime.utcnow().replace(microsecond=0).isoformat() + "Z"

class LangChainA2AExecutor(AgentExecutor):
    """
    Reemplazo de Google ADK A2aAgentExecutor.
    - Lee input del RequestContext
    - Ejecuta tu agente LangChain
    - Publica eventos A2A: status + artifact
    """
    def __init__(self, run_agent_func):
        # run_agent_func: async (text)->dict
        self._run_agent = run_agent_func

    async def execute(self, context: RequestContext, event_queue: EventQueue) -> None:
        task_id = context.task_id
        context_id = context.context_id

        user_text = (context.get_user_input() or "CIRCLE").strip()

        # 1) TaskStatus: working
        await event_queue.enqueue_event(
            TaskStatusUpdateEvent(
                taskId=task_id,
                contextId=context_id,
                final=False,
                status=TaskStatus(state=TaskState.working, timestamp=_iso_now()),
            )
        )

        try:
            # 2) Ejecutar LangChain agent
            result = await self._run_agent(user_text)

            # 3) Asegurar JSON string limpio en el artifact
            artifact_text = json.dumps(result, ensure_ascii=False, default=str)

            # 4) Artifact update
            await event_queue.enqueue_event(
                TaskArtifactUpdateEvent(
                    taskId=task_id,
                    contextId=context_id,
                    append=False,
                    last_chunk=True,
                    artifact=Artifact(
                        artifactId=f"artifact-{task_id}",
                        parts=[TextPart(text=artifact_text)],
                    ),
                )
            )

            # 5) TaskStatus: completed (final)
            await event_queue.enqueue_event(
                TaskStatusUpdateEvent(
                    taskId=task_id,
                    contextId=context_id,
                    final=True,
                    status=TaskStatus(state=TaskState.completed, timestamp=_iso_now()),
                )
            )

        except Exception as e:
            # TaskStatus: failed
            await event_queue.enqueue_event(
                TaskStatusUpdateEvent(
                    taskId=task_id,
                    contextId=context_id,
                    final=True,
                    status=TaskStatus(state=TaskState.failed, timestamp=_iso_now()),
                    metadata={"error": str(e)},
                )
            )
            raise

    async def cancel(self, context: RequestContext, event_queue: EventQueue) -> None:
        await event_queue.enqueue_event(
            TaskStatusUpdateEvent(
                taskId=context.task_id,
                contextId=context.context_id,
                final=True,
                status=TaskStatus(state=TaskState.canceled, timestamp=_iso_now()),
            )
        )