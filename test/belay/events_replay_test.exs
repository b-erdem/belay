defmodule Belay.EventsReplayTest do
  use Belay.Test.Case, async: false

  alias Belay.Replay
  alias Belay.Test.{Awaiter, Divergent, Emitter, StepFlaky}

  setup do
    :persistent_term.put({Belay.Test.Divergent, :path}, :original)

    {:ok, start_belay!()}
  end

  test "emitted events are delivered live and replayable", %{name: name} do
    {:ok, job} = Belay.insert(name, Emitter.new(%{}))

    Belay.subscribe_events(name, job.id)

    Testing.drain(name, :default)

    assert_received {:belay_event, _, 1, %{"chunk" => "token-1"}}
    assert_received {:belay_event, _, 2, %{"chunk" => "token-2"}}
    assert_received {:belay_event, _, 3, %{"chunk" => "token-3"}}

    all = Belay.events(name, job.id)

    assert Enum.map(all, & &1.payload) == [
             %{"chunk" => "token-1"},
             %{"chunk" => "token-2"},
             %{"chunk" => "token-3"}
           ]

    assert [%{seq: 3}] = Belay.events(name, job.id, 2)
  end

  test "dry_run replays a completed job from its journal", %{name: name, clock: clock} do
    {:ok, job} = Belay.insert(name, StepFlaky.new(%{}))

    Testing.drain(name, :default)
    advance(clock, 6)
    Testing.drain(name, :default)

    assert {:ok, {:ok, 42}, trace} = Replay.dry_run(name, job.id)
    assert Enum.map(trace, & &1.name) == ["expensive"]
    assert Events.count(:step_ran) == 1
  end

  test "dry_run detects divergence after a code-path change", %{name: name} do
    {:ok, job} = Belay.insert(name, Divergent.new(%{}))

    Testing.drain(name, :default)

    assert {:ok, {:ok, 42}, _} = Replay.dry_run(name, job.id)

    :persistent_term.put({Divergent, :path}, :changed)

    assert {:blocked, {:missing_step, "b_new"}, trace} = Replay.dry_run(name, job.id)
    assert Enum.map(trace, & &1.name) == ["a", "b"]
  end

  test "dry_run reports a parked job as blocked on its signal", %{name: name} do
    {:ok, job} = Belay.insert(name, Awaiter.new(%{}))

    Testing.drain(name, :default)

    assert {:blocked, {:blocked_on_signal, "approval"}, _} = Replay.dry_run(name, job.id)
  end

  test "dry_run of a missing job", %{name: name} do
    assert {:error, :not_found} = Replay.dry_run(name, 424_242)
  end

  describe "from_journal/4" do
    test "replays a recorded journal with no instance and no database" do
      steps = [
        %{name: "a", value: Belay.Codec.encode(20)},
        %{name: "b", value: Belay.Codec.encode(22)}
      ]

      assert {:ok, {:ok, 42}, trace} =
               Belay.Replay.from_journal(Belay.Test.Divergent, %{}, steps)

      assert Enum.map(trace, & &1.name) == ["a", "b"]
    end

    test "reports divergence when the code asks for a step the journal lacks" do
      steps = [
        %{name: "a", value: Belay.Codec.encode(20)},
        %{name: "b", value: Belay.Codec.encode(22)}
      ]

      :persistent_term.put({Belay.Test.Divergent, :path}, :changed)
      on_exit(fn -> :persistent_term.put({Belay.Test.Divergent, :path}, :original) end)

      assert {:blocked, {:missing_step, "b_new"}, _trace} =
               Belay.Replay.from_journal(Belay.Test.Divergent, %{}, steps)
    end
  end

  describe "check_determinism/4" do
    test "passes when the code asks for the same steps every time" do
      steps = [
        %{name: "a", value: Belay.Codec.encode(20)},
        %{name: "b", value: Belay.Codec.encode(22)}
      ]

      assert :ok = Belay.Replay.check_determinism(Belay.Test.Divergent, %{}, steps, runs: 5)
    end

    test "catches a branch that is not driven by the journal" do
      steps = [
        %{name: "a", value: Belay.Codec.encode(1)},
        %{name: "heads", value: Belay.Codec.encode(2)},
        %{name: "tails", value: Belay.Codec.encode(2)}
      ]

      # 30 runs: a fair coin agreeing 30 times is not something to worry about.
      assert {:diverged, first, other} =
               Belay.Replay.check_determinism(
                 Belay.Test.NonDeterministic,
                 %{},
                 steps,
                 runs: 30
               )

      assert "a" in first
      assert first != other
      assert Enum.any?([first, other], &("heads" in &1))
      assert Enum.any?([first, other], &("tails" in &1))
    end
  end
end
