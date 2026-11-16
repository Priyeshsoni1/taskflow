"""Job dependency DAG: cycle detection, unblocking and cascade cancellation."""

from __future__ import annotations

import uuid
from collections import deque
from collections.abc import Hashable, Mapping, Sequence

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession


class CycleError(ValueError):
    def __init__(self, cycle: Sequence[object]) -> None:
        super().__init__("dependency cycle: " + " -> ".join(str(n) for n in cycle))
        self.cycle = list(cycle)


def find_cycle[N: Hashable](graph: Mapping[N, Sequence[N]]) -> list[N] | None:
    """Return one cycle (as a node path) if ``graph`` (node -> deps) has one.

    Iterative DFS with white/grey/black colouring so deep graphs cannot blow the
    Python recursion limit.
    """
    white, grey, black = 0, 1, 2
    color: dict[N, int] = {}
    parent: dict[N, N] = {}
    nodes: set[N] = set(graph)
    for deps in graph.values():
        nodes.update(deps)

    for root in nodes:
        if color.get(root, white) != white:
            continue
        stack: list[tuple[N, int]] = [(root, 0)]
        color[root] = grey
        while stack:
            node, idx = stack[-1]
            deps = graph.get(node, ())
            if idx < len(deps):
                stack[-1] = (node, idx + 1)
                child = deps[idx]
                state = color.get(child, white)
                if state == white:
                    color[child] = grey
                    parent[child] = node
                    stack.append((child, 0))
                elif state == grey:
                    # Found a back edge node -> child: walk parents to rebuild the cycle.
                    path = [child, node]
                    cur = node
                    while cur != child:
                        cur = parent[cur]
                        path.append(cur)
                    path.reverse()
                    return path
            else:
                color[node] = black
                stack.pop()
    return None


def topological_order[N: Hashable](graph: Mapping[N, Sequence[N]]) -> list[N]:
    """Kahn's algorithm: dependencies come before dependents. Raises CycleError."""
    cycle = find_cycle(graph)
    if cycle is not None:
        raise CycleError(cycle)
    nodes: set[N] = set(graph)
    for deps in graph.values():
        nodes.update(deps)
    indegree: dict[N, int] = {n: len(set(graph.get(n, ()))) for n in nodes}
    dependents: dict[N, list[N]] = {n: [] for n in nodes}
    for node, deps in graph.items():
        for dep in set(deps):
            dependents[dep].append(node)
    queue = deque(sorted((n for n, d in indegree.items() if d == 0), key=str))
    order: list[N] = []
    while queue:
        node = queue.popleft()
        order.append(node)
        for child in dependents[node]:
            indegree[child] -= 1
            if indegree[child] == 0:
                queue.append(child)
    return order


# --------------------------------------------------------------------------------------
# SQL side
# --------------------------------------------------------------------------------------


async def unblock_dependents(
    session: AsyncSession, parent_id: uuid.UUID
) -> list[tuple[uuid.UUID, uuid.UUID]]:
    """Move blocked children of ``parent_id`` to pending when *all* their parents succeeded.

    Must run in the same transaction that marked ``parent_id`` succeeded.

    Race this guards against: children C with parents P1 and P2 finishing at the
    same time on two workers. Under READ COMMITTED each transaction would see the
    *other* parent as still running and nobody would unblock C. So we first lock
    the children rows (statement 1) and only then check the parents (statement 2).
    Statement 2 takes a fresh snapshot *after* the lock was granted, so whichever
    transaction locks C second is guaranteed to see the other parent's committed
    ``succeeded`` status.
    """
    locked = await session.execute(
        text(
            """
            SELECT j.id FROM jobs j
            JOIN job_dependencies d ON d.job_id = j.id
            WHERE d.depends_on_job_id = :parent AND j.status = 'blocked'
            ORDER BY j.id
            FOR UPDATE OF j
            """
        ),
        {"parent": parent_id},
    )
    child_ids = [r[0] for r in locked]
    if not child_ids:
        return []
    rows = await session.execute(
        text(
            """
            UPDATE jobs c SET status = 'pending', updated_at = now()
            WHERE c.id = ANY(:ids) AND c.status = 'blocked'
              AND NOT EXISTS (
                SELECT 1 FROM job_dependencies d JOIN jobs p ON p.id = d.depends_on_job_id
                WHERE d.job_id = c.id AND p.status <> 'succeeded'
              )
            RETURNING c.id, c.tenant_id
            """
        ),
        {"ids": child_ids},
    )
    return [(r[0], r[1]) for r in rows]


async def cascade_cancel(
    session: AsyncSession, parent_id: uuid.UUID, reason: str
) -> list[tuple[uuid.UUID, uuid.UUID]]:
    """Cancel every *blocked* job that transitively depends on ``parent_id``.

    A dead or cancelled parent can never succeed, so its descendants could never
    run. The recursive CTE walks the whole sub-DAG in one round trip.
    """
    rows = await session.execute(
        text(
            """
            WITH RECURSIVE descendants(id) AS (
              SELECT d.job_id FROM job_dependencies d WHERE d.depends_on_job_id = :parent
              UNION
              SELECT d.job_id FROM job_dependencies d
              JOIN descendants x ON d.depends_on_job_id = x.id
            )
            UPDATE jobs SET status = 'cancelled', last_error = :reason,
                   finished_at = now(), updated_at = now()
            WHERE id IN (SELECT id FROM descendants) AND status = 'blocked'
            RETURNING id, tenant_id
            """
        ),
        {"parent": parent_id, "reason": reason},
    )
    return [(r[0], r[1]) for r in rows]
