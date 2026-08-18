defmodule Belay.StepsTest do
  use Belay.Test.Case, async: false

  alias Belay.Test.{
    Budgeted,
    DuplicateStep,
    OversizedStep,
    SpilledStep,
    Steered,
    StepFlaky,
    StepRetry
  }

  import ExUnit.CaptureLog

  setup do
    {:ok, start_belay!()}
  end

  test "steps are memoized across retries", %{name: name, clock: clock} do
    {:ok, job} = Belay.insert(name, StepFlaky.new(%{}))

    assert %{ready: 1} = Testing.drain(name, :default)

    advance(clock, 6)

    assert %{succeeded: 1} = Testing.drain(name, :default)
    assert Events.count(:step_ran) == 1
    assert {:ok, 42} = Belay.await_result(name, job.id, 100)
    assert job!(name, job.id).attempt == 2
  end

  test "steps and costs are inspectable", %{name: name} do
    {:ok, job} = Belay.insert(name, Budgeted.new(%{"steps" => 2, "usd" => 0.10}))

    Testing.drain(name, :default)

    {:ok, steps} = Belay.steps(name, job.id)

    assert [%{name: "s1", usd_micros: 100_000}, %{name: "s2", usd_micros: 100_000}] =
             Enum.map(steps, &Map.take(&1, [:name, :usd_micros]))
  end

  test "a crash after journaling the crossing step cannot buy an extra step", %{name: name} do
    # Simulates the endurance-soak finding: attempt 1 dies between journaling
    # the over-budget step and acking the failure, so the journal already
    # holds s1..s3 (spent 0.6 of a 0.5 budget) when the next attempt starts.
    # The retry must die on the pre-flight budget check without executing
    # s4's body — one crash must not buy one more paid step.
    {:ok, job} =
      Belay.insert(name, Budgeted.new(%{"steps" => 5, "usd" => 0.20}, budget: [usd: 0.50]))

    {mod, ref} = storage(name)

    for i <- 1..3 do
      {:ok, _} =
        mod.put_step(
          ref,
          job.id,
          "s#{i}",
          Belay.Codec.encode(i),
          %{usd_micros: 200_000, tokens: 0},
          DateTime.utc_now()
        )
    end

    assert %{failed: 1} = Testing.drain(name, :default)

    job = job!(name, job.id)
    assert job.state == "failed"
    assert [%{"error" => "budget_exceeded"} | _] = Enum.reverse(job.errors)
    assert job.spent_usd_micros == 600_000

    {:ok, steps} = Belay.steps(name, job.id)
    assert Enum.map(steps, & &1.name) == ["s1", "s2", "s3"]

    # No step body ran at all: s1..s3 replayed from the journal, s4 was
    # refused before execution.
    for i <- 1..5, do: assert(Events.count({:step, i}) == 0)
  end

  test "usd budget kills the job at the cap", %{name: name} do
    {:ok, job} =
      Belay.insert(name, Budgeted.new(%{"steps" => 5, "usd" => 0.30}, budget: [usd: 0.50]))

    assert %{failed: 1} = Testing.drain(name, :default)

    job = job!(name, job.id)

    assert job.state == "failed"
    assert [%{"error" => "budget_exceeded"} | _] = Enum.reverse(job.errors)
    assert job.spent_usd_micros == 600_000
    assert Events.count({:step, 2}) == 1
    assert Events.count({:step, 3}) == 0
  end

  test "token budget kills the job at the cap", %{name: name} do
    {:ok, job} =
      Belay.insert(
        name,
        Budgeted.new(%{"steps" => 5, "tokens" => 60}, budget: [tokens: 100])
      )

    assert %{failed: 1} = Testing.drain(name, :default)
    assert job!(name, job.id).spent_tokens == 120
  end

  test "steering payloads reach the running job", %{name: name} do
    {:ok, job} = Belay.insert(name, Steered.new(%{}))

    Belay.steer_job(name, job.id, %{"instruction" => "wrap it up"})

    assert %{succeeded: 1} = Testing.drain(name, :default)

    assert {:ok, %{"steer" => %{"instruction" => "wrap it up"}}} =
             Belay.await_result(name, job.id, 100)
  end

  describe "duplicate step names" do
    test "warn mode logs, emits telemetry, and the second body never runs", %{name: name} do
      handler = {:dup, self()}

      :telemetry.attach(
        handler,
        [:belay, :step, :duplicate],
        fn _event, _meas, meta, pid -> send(pid, {:duplicate, meta.step}) end,
        self()
      )

      on_exit(fn -> :telemetry.detach(handler) end)

      {:ok, job} = Belay.insert(name, DuplicateStep.new(%{}))

      log = capture_log(fn -> assert %{succeeded: 1} = Testing.drain(name, :default) end)

      assert log =~ ~s(step "dup" already ran in this attempt)
      assert_received {:duplicate, "dup"}

      # The whole point: the second call returned the first call's value and
      # its own body was never invoked.
      assert Events.count(:first) == 1
      assert Events.count(:second) == 0
      assert {:ok, %{"a" => 1, "b" => 1}} = Belay.await_result(name, job.id, 100)
    end

    test "raise mode fails the job without spending further attempts" do
      %{name: name} = start_belay!(duplicate_steps: :raise)

      {:ok, job} = Belay.insert(name, DuplicateStep.new(%{}))

      assert %{failed: 1} = Testing.drain(name, :default)
      assert job!(name, job.id).attempt == 1
      assert Events.count(:second) == 0
    end

    test "a retry re-requesting the same names is not a duplicate", %{
      name: name,
      clock: clock
    } do
      # StepFlaky asks for :expensive once per attempt and raises on attempt 1.
      # Attempt 2 re-requests the same name — that is replay, not a duplicate.
      {:ok, _job} = Belay.insert(name, StepFlaky.new(%{}))

      log =
        capture_log(fn ->
          assert %{ready: 1} = Testing.drain(name, :default)
          advance(clock, 6)
          assert %{succeeded: 1} = Testing.drain(name, :default)
        end)

      refute log =~ "already ran in this attempt"
    end

    test "duplicate_steps: rejects an unknown mode" do
      assert_raise ArgumentError, ~r/must be :warn or :raise/, fn ->
        Belay.Config.new(storage: [adapter: :memory], duplicate_steps: :explode)
      end
    end
  end

  describe "oversized step results" do
    test "fail without retrying, and the body does not run again", %{name: name} do
      {:ok, job} = Belay.insert(name, OversizedStep.new(%{}))

      assert %{failed: 1} = Testing.drain(name, :default)

      # max_attempts is 5; a deterministic overflow must settle on attempt 1
      # rather than re-running the expensive body four more times.
      settled = job!(name, job.id)

      assert settled.attempt == 1
      assert Events.count(:huge_ran) == 1
      assert [%{"error" => error} | _] = settled.errors
      assert error =~ "NonRetryableError"
      assert error =~ "1200"
    end

    test "a spill hook journals the reference and the job succeeds", %{name: name} do
      {:ok, job} = Belay.insert(name, SpilledStep.new(%{}))

      assert %{succeeded: 1} = Testing.drain(name, :default)
      assert Events.count(:spilled) == 1

      assert {:ok, %{"blob" => "blob-1", "bytes" => 1_200_000}} =
               Belay.await_result(name, job.id, 100)

      {:ok, [step]} = Belay.steps(name, job.id)

      assert step.name == "huge"
    end
  end

  describe "step-level retry" do
    test "absorbs a transient failure without the job retrying", %{name: name} do
      {:ok, job} = Belay.insert(name, StepRetry.new(%{"fail" => 2}))

      assert %{succeeded: 1} = Testing.drain(name, :default)

      # Three bodies ran (two failures, one success) inside ONE job attempt:
      # re-entering through job retry would have replayed every earlier step.
      assert Events.count(:body) == 3
      assert job!(name, job.id).attempt == 1
      assert {:ok, 3} = Belay.await_result(name, job.id, 100)
    end

    test "exhausting the in-step budget falls through to job retry", %{
      name: name,
      clock: clock
    } do
      # max: 4 in-step attempts, but the body fails 10 times.
      {:ok, job} = Belay.insert(name, StepRetry.new(%{"fail" => 10}))

      assert %{ready: 1} = Testing.drain(name, :default)
      assert Events.count(:body) == 4

      advance(clock, 2)

      assert %{ready: 1} = Testing.drain(name, :default)
      assert job!(name, job.id).attempt == 2
    end

    test "on: does not retry an exception outside the list", %{name: name} do
      {:ok, _job} =
        Belay.insert(name, StepRetry.new(%{"fail" => 2, "filtered" => true, "other" => true}))

      assert %{ready: 1} = Testing.drain(name, :default)

      # RuntimeError is not in on: [Transient], so the first raise propagates.
      assert Events.count(:body) == 1
    end

    test "a non-retryable raise is not retried in-step either", %{name: name} do
      {:ok, job} = Belay.insert(name, StepRetry.new(%{"fail" => 2, "fatal" => true}))

      assert %{failed: 1} = Testing.drain(name, :default)
      assert Events.count(:body) == 1
      assert job!(name, job.id).attempt == 1
    end

    test "retry: rejects a non-keyword option", %{name: name} do
      {:ok, job} = Belay.insert(name, Belay.Test.BadStepRetry.new(%{}))

      assert %{failed: 1} = Testing.drain(name, :default)

      assert [%{"error" => error}] = job!(name, job.id).errors
      assert error =~ "step retry: must be a keyword list"
    end
  end
end
