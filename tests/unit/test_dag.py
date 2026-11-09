import pytest

from taskflow.core.dependencies import CycleError, find_cycle, topological_order


def test_no_cycle_in_dag() -> None:
    graph = {"load": ["a", "b"], "a": ["extract"], "b": ["extract"], "extract": []}
    assert find_cycle(graph) is None
    order = topological_order(graph)
    assert order.index("extract") < order.index("a") < order.index("load")
    assert order.index("b") < order.index("load")


def test_self_loop() -> None:
    assert find_cycle({"a": ["a"]}) == ["a", "a"]


def test_simple_cycle_is_reported_as_path() -> None:
    cycle = find_cycle({"a": ["b"], "b": ["c"], "c": ["a"]})
    assert cycle is not None
    assert cycle[0] == cycle[-1]
    assert set(cycle) == {"a", "b", "c"}


def test_cycle_in_disconnected_component() -> None:
    graph = {1: [2], 2: [], 3: [4], 4: [5], 5: [3]}
    cycle = find_cycle(graph)
    assert cycle is not None and set(cycle) == {3, 4, 5}


def test_diamond_is_not_a_cycle() -> None:
    assert find_cycle({"d": ["b", "c"], "b": ["a"], "c": ["a"], "a": []}) is None


def test_topological_order_raises_on_cycle() -> None:
    with pytest.raises(CycleError) as err:
        topological_order({"x": ["y"], "y": ["x"]})
    assert "cycle" in str(err.value)


def test_deep_chain_does_not_hit_recursion_limit() -> None:
    graph = {i: [i + 1] for i in range(20_000)}
    assert find_cycle(graph) is None
    graph[20_000] = [0]
    assert find_cycle(graph) is not None
