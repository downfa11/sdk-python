import asyncio
import copy
import uuid
from unittest.mock import patch

import pytest

from temporalio import workflow
from temporalio.client import Client, WorkflowQueryFailedError
from temporalio.exceptions import TemporalError
from temporalio.worker import (
    ExecuteWorkflowInput,
    Interceptor,
    Replayer,
    WorkflowInboundInterceptor,
    WorkflowInterceptorClassInput,
)
from tests.helpers import new_worker


def test_local_var_requires_owning_run() -> None:
    with pytest.raises(TemporalError, match="Not in workflow event loop"):
        workflow.LocalVar[str]()

    with patch.object(workflow._Runtime, "current"):
        local = workflow.LocalVar[str]()
        assert local.get() is None

    with patch.object(workflow._Runtime, "current"):
        with pytest.raises(RuntimeError, match="different workflow run"):
            local.get()
        with pytest.raises(RuntimeError, match="different workflow run"):
            local.set("other")


class LocalVarInterceptor(Interceptor):
    def workflow_interceptor_class(
        self, input: WorkflowInterceptorClassInput
    ) -> type[WorkflowInboundInterceptor]:
        return LocalVarInboundInterceptor


class LocalVarInboundInterceptor(WorkflowInboundInterceptor):
    async def execute_workflow(self, input: ExecuteWorkflowInput) -> str:
        local: workflow.LocalVar[str] = workflow.instance().local
        assert local.get() == "initial"
        local.set("started")
        result = await super().execute_workflow(input)
        assert local.get() == result
        return result


@workflow.defn
class LocalVarWorkflow:
    def __init__(self) -> None:
        self.local = workflow.LocalVar[str](default="initial")

    @workflow.run
    async def run(self) -> str:
        assert self.local.get() == "started"
        await workflow.wait_condition(lambda: self.local.get() == "done")
        return self.local.get() or ""

    @workflow.signal
    def change(self, value: str) -> None:
        copy.copy(self.local).set(value)

    @workflow.query
    def read(self, write: bool) -> str | None:
        if write:
            self.local.set("invalid")
        return self.local.get()

    @workflow.update
    def finish(self) -> str | None:
        previous = self.local.get()
        self.local.set("done")
        return previous

    @finish.validator
    def validate_finish(self) -> None:
        try:
            self.local.set("invalid")
        except workflow.ReadOnlyContextError:
            return
        raise AssertionError("Validator changed a workflow-local value")


async def test_local_var(client: Client) -> None:
    interceptor = LocalVarInterceptor()
    async with new_worker(
        client, LocalVarWorkflow, interceptors=[interceptor]
    ) as worker:
        first, second = await asyncio.gather(
            *(
                client.start_workflow(
                    LocalVarWorkflow.run,
                    id=str(uuid.uuid4()),
                    task_queue=worker.task_queue,
                )
                for _ in range(2)
            )
        )
        assert await first.query(LocalVarWorkflow.read, False) == "started"
        await first.signal(LocalVarWorkflow.change, "changed")
        assert await first.query(LocalVarWorkflow.read, False) == "changed"
        assert await second.query(LocalVarWorkflow.read, False) == "started"

        with pytest.raises(WorkflowQueryFailedError, match="read-only"):
            await first.query(LocalVarWorkflow.read, True)

        assert await first.execute_update(LocalVarWorkflow.finish) == "changed"
        assert await second.execute_update(LocalVarWorkflow.finish) == "started"
        assert await first.result() == await second.result() == "done"
        history = await first.fetch_history()

    await Replayer(
        workflows=[LocalVarWorkflow], interceptors=[interceptor]
    ).replay_workflow(history)
