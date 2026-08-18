defmodule Belay.VersioningTest do
  use Belay.Test.Case, async: false

  alias Belay.Test.{Unversioned, Versioned}

  setup do
    {:ok, start_belay!()}
  end

  # A job carries the version of the code that created it. Passing meta
  # explicitly stands in for "this row was inserted by an older deploy".
  @stale [meta: %{"$v" => 0}]

  test "a matching version runs normally", %{name: name} do
    {:ok, job} = Belay.insert(name, Versioned.new(%{}))

    assert job.meta["$v"] == 1
    assert %{succeeded: 1} = Testing.drain(name, :default)
    assert Events.count(:ran) == 1
  end

  test "an unversioned worker is untouched by any of this", %{name: name} do
    {:ok, job} = Belay.insert(name, Unversioned.new(%{}))

    refute Map.has_key?(job.meta || %{}, "$v")
    assert %{succeeded: 1} = Testing.drain(name, :default)
    assert Events.count(:ran) == 1
  end

  test "a mismatch settles the job without running the worker", %{name: name} do
    {:ok, job} = Belay.insert(name, Versioned.new(%{}, @stale))

    handler = {:vm, self()}

    :telemetry.attach(
      handler,
      [:belay, :job, :version_mismatch],
      fn _e, _m, meta, pid -> send(pid, {:mismatch, meta.stamped, meta.declared}) end,
      self()
    )

    on_exit(fn -> :telemetry.detach(handler) end)

    assert %{failed: 1} = Testing.drain(name, :default)

    assert_received {:mismatch, 0, 1}

    settled = job!(name, job.id)

    # Nothing ran, and it did not spend the other two attempts arriving there.
    assert Events.count(:ran) == 0
    assert settled.attempt == 1

    assert [%{"error" => error, "stamped_version" => 0, "declared_version" => 1}] =
             settled.errors

    assert error =~ "version mismatch"
    assert error =~ "Belay.Test.Versioned"
  end

  test "version_mismatch: :ignore runs it anyway" do
    %{name: name} = start_belay!(version_mismatch: :ignore)

    {:ok, _job} = Belay.insert(name, Versioned.new(%{}, @stale))

    assert %{succeeded: 1} = Testing.drain(name, :default)
    assert Events.count(:ran) == 1
  end

  test "version_mismatch: rejects an unknown mode" do
    assert_raise ArgumentError, ~r/must be :fail_fast or :ignore/, fn ->
      Belay.Config.new(storage: [adapter: :memory], version_mismatch: :nope)
    end
  end
end
