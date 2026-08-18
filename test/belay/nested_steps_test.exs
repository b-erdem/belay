defmodule Belay.NestedStepsTest do
  use Belay.Test.Case, async: false

  alias Belay.Test.Nested

  setup do
    {:ok, start_belay!()}
  end

  defp step_names(name, job_id) do
    {:ok, steps} = Belay.steps(name, job_id)

    steps |> Enum.map(& &1.name) |> Enum.sort()
  end

  test "nesting is recorded on the journal", %{name: name} do
    {:ok, job} = Belay.insert(name, Nested.new(%{}))

    assert %{succeeded: 1} = Testing.drain(name, :default)

    {:ok, steps} = Belay.steps(name, job.id)
    parents = Map.new(steps, &{&1.name, &1.parent})

    assert parents == %{"i1" => "outer", "i2" => "outer", "outer" => nil, "top" => nil}
  end

  test "collapse drops exactly the unreachable rows", %{name: name} do
    {:ok, job} = Belay.insert(name, Nested.new(%{"collapse" => true}))

    assert %{succeeded: 1} = Testing.drain(name, :default)

    # i1 and i2 sit under a journaled outer, so replay can never ask for them.
    # outer and top are top-level and must stay.
    assert step_names(name, job.id) == ["outer", "top"]
  end

  test "a retry after collapse does not re-run a collapsed body", %{name: name, clock: clock} do
    # Attempt 1 collapses, then raises. Attempt 2 replays: it must get outer
    # from the journal and never re-enter its body — which is where i1 and i2
    # would run again if collapse were unsafe.
    {:ok, job} = Belay.insert(name, Nested.new(%{"collapse" => true, "boom" => true}))

    assert %{ready: 1} = Testing.drain(name, :default)

    advance(clock, 2)

    assert %{succeeded: 1} = Testing.drain(name, :default)

    assert Events.count(:i1) == 1
    assert Events.count(:i2) == 1
    assert Events.count(:outer) == 1
    assert {:ok, 13} = Belay.await_result(name, job.id, 100)
  end

  test "collapse leaves spend accounting untouched", %{name: name} do
    {:ok, job} = Belay.insert(name, Nested.new(%{"collapse" => true}))

    assert %{succeeded: 1} = Testing.drain(name, :default)

    # Spend accumulates on the job row, not summed from step rows, so dropping
    # rows must not move it.
    settled = job!(name, job.id)

    assert settled.spent_usd_micros == 0
    assert settled.spent_tokens == 0
  end

  test "collapsing twice is a no-op", %{name: name} do
    {:ok, job} = Belay.insert(name, Nested.new(%{"collapse" => true}))

    assert %{succeeded: 1} = Testing.drain(name, :default)

    {mod, ref} = storage(name)

    assert {:ok, 0} = mod.collapse_steps(ref, job.id)
    assert step_names(name, job.id) == ["outer", "top"]
  end
end
