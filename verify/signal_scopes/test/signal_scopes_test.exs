defmodule SignalScopesTest do
  @moduledoc """
  Controlled-concurrency exploration of Belay's signal/await scope protocol,
  using Lockstep to schedule the interleavings instead of hoping a soak
  samples the bad one.

  `Belay.await/3` reads a *priority list* of scopes — an optional custom
  scope, the job's own `job:<id>`, and its workflow's `wf:<id>` — but a
  parked row can only record one of them. The question this model answers is
  what delivery has to match for a park to be wakeable.

  Three variants share one model; only the delivery rule and the atomicity of
  the park differ:

    * `:parked_scope_only` — the shipped-1.0.0 rule. Delivery wakes a job
      only when the signalled scope equals the scope it parked on. Lockstep
      must FIND the lost wake (as a deadlock): a workflow-wide release simply
      never reaches a job parked on its own job scope.
    * `:scope_set_unlocked` — delivery matches the whole read set, but the
      park's re-check and the park itself are not serialized against
      delivery (what you get by locking only the parked scope). Lockstep
      must still find the narrower race: the signal lands between the
      re-check and the park.
    * `:scope_set` — the shipped fix. Delivery matches the whole read set and
      the park holds a lock on every scope in it, so check-and-park is atomic
      with respect to delivery. Lockstep must find NO failing schedule.

  Abstraction notes: the database is one serialized process, standing in for
  Postgres plus the `belay_sig:<scope>` advisory locks. Signal *payloads* and
  deadlines are not modeled — this is only about whether a wake is reachable.
  """

  use ExUnit.Case, async: false

  # A workflow job with no custom scope: await reads both, parks on the first.
  @read_scopes ["job:1", "wf:7"]
  @parked_scope "job:1"

  # An operator releasing the whole workflow — a scope the job reads but did
  # not park on.
  @signal_scope "wf:7"

  # ---- The database process -------------------------------------------------

  defp db_start(delivery) do
    Lockstep.spawn(fn -> db_loop(%{signals: MapSet.new(), parked: nil, delivery: delivery}) end)
  end

  defp db_loop(state) do
    case Lockstep.recv() do
      # get_signal/3: reads every scope in the priority list.
      {:read, scopes, from} ->
        Lockstep.send(from, {:found, Enum.any?(scopes, &MapSet.member?(state.signals, &1))})
        db_loop(state)

      # Park with the check performed inside the same serialized step — the
      # engine holding advisory locks on every scope it is about to park on.
      {:park_atomic, scopes, parked, from} ->
        if Enum.any?(scopes, &MapSet.member?(state.signals, &1)) do
          Lockstep.send(from, :recheck)
          db_loop(state)
        else
          db_loop(%{state | parked: {parked, scopes, from}})
        end

      # Park with no re-check: the caller checked in a separate step, so a
      # delivery can land in the gap.
      {:park_bare, scopes, parked, from} ->
        db_loop(%{state | parked: {parked, scopes, from}})

      {:deliver, scope, from} ->
        Lockstep.send(from, :ok)
        state = %{state | signals: MapSet.put(state.signals, scope)}

        case state.parked do
          nil ->
            db_loop(state)

          {parked, scopes, pid} ->
            if wakes?(state.delivery, scope, parked, scopes) do
              Lockstep.send(pid, :woken)
              db_loop(%{state | parked: nil})
            else
              db_loop(state)
            end
        end
    end
  end

  # The whole question, in two lines.
  defp wakes?(:parked_scope_only, scope, parked, _scopes), do: scope == parked
  defp wakes?(_scope_set, scope, _parked, scopes), do: scope in scopes

  defp call(db, msg) do
    Lockstep.send(db, msg)
    Lockstep.recv()
  end

  # ---- The awaiting job -----------------------------------------------------

  defp job(db, main, atomic_park?) do
    {:found, found?} = call(db, {:read, @read_scopes, self()})

    if found? do
      Lockstep.send(main, :job_done)
    else
      park = if atomic_park?, do: :park_atomic, else: :park_bare

      Lockstep.send(db, {park, @read_scopes, @parked_scope, self()})

      case Lockstep.recv() do
        :woken -> Lockstep.send(main, :job_done)
        :recheck -> Lockstep.send(main, :job_done)
      end
    end
  end

  # ---- Harness --------------------------------------------------------------

  defp scenario(delivery, atomic_park?) do
    main = self()
    db = db_start(delivery)

    Lockstep.spawn(fn -> job(db, main, atomic_park?) end)
    Lockstep.spawn(fn -> :ok = call(db, {:deliver, @signal_scope, self()}) end)

    # A lost wake leaves the job parked and this recv blocked with no runnable
    # process anywhere: Lockstep reports the deadlock and saves the schedule.
    assert :job_done == Lockstep.recv()
  end

  test "matching only the parked scope loses a workflow-wide release" do
    bug =
      assert_raise Lockstep.BugFound, fn ->
        Lockstep.Runner.run(
          fn -> scenario(:parked_scope_only, true) end,
          iterations: 200,
          strategy: :pct,
          max_steps: 300,
          seed: 0x5C09E5,
          suite: "signal_scopes_parked_only"
        )
      end

    assert bug.iteration <= 50,
           "a scope the job reads but did not park on should never wake it, " <>
             "so this should surface immediately; took #{bug.iteration} iterations"

    IO.puts(:stderr, "  [scopes] lost wake reproduced at iteration #{bug.iteration}")
  end

  test "matching the read set without locking it still races" do
    bug =
      assert_raise Lockstep.BugFound, fn ->
        Lockstep.Runner.run(
          fn -> scenario(:scope_set_unlocked, false) end,
          iterations: 400,
          strategy: :pct,
          max_steps: 300,
          seed: 0x5C09E5,
          suite: "signal_scopes_unlocked"
        )
      end

    IO.puts(:stderr, "  [scopes] check/park race reproduced at iteration #{bug.iteration}")
  end

  test "matching the read set under its locks survives every explored schedule" do
    assert :ok ==
             Lockstep.Runner.run(
               fn -> scenario(:scope_set, true) end,
               iterations: 400,
               strategy: :pct,
               max_steps: 300,
               seed: 0x5C09E5,
               suite: "signal_scopes_fixed"
             )
  end
end
