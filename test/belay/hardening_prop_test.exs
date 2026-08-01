defmodule Belay.HardeningPropTest do
  # Seeded random properties over the invariants the post-1.0 adversarial
  # review turned up. Same style as settle_prop_test.exs: deterministic seeds,
  # no extra dependencies.
  use ExUnit.Case, async: true

  alias Belay.{Job, Runner}
  alias Belay.Storage.Logic

  @seeds 300

  describe "signal scopes" do
    test "what an await reads is exactly what a delivery matches" do
      # The M1 defect in one sentence: `await/3` read a whole priority list of
      # scopes but parked on one, and delivery only ever matched that one. If
      # these two sets can differ, a signal that would have satisfied the
      # await a moment earlier misses it once parked.
      for seed <- 1..@seeds do
        :rand.seed(:exsss, {seed, 3, 17})

        job = random_job()
        opts = random_scope_opts()

        read = Runner.signal_scopes(job, opts)
        parked = hd(read)
        matched = Logic.await_scopes(job, parked)

        assert MapSet.new(read) == MapSet.new(matched),
               "seed #{seed}: reads #{inspect(read)} but matches #{inspect(matched)}"
      end
    end

    test "every readable scope wakes the parked job" do
      for seed <- 1..@seeds do
        :rand.seed(:exsss, {seed, 5, 19})

        job = random_job()
        opts = random_scope_opts()

        read = Runner.signal_scopes(job, opts)
        parked = %{job | state: "awaiting", await_scope: hd(read), await_name: "go"}

        for scope <- read do
          assert Logic.woken_by?(parked, scope),
                 "seed #{seed}: #{inspect(scope)} is read but does not wake"
        end
      end
    end

    test "unrelated scopes never wake it" do
      for seed <- 1..@seeds do
        :rand.seed(:exsss, {seed, 7, 23})

        job = random_job()
        opts = random_scope_opts()

        read = Runner.signal_scopes(job, opts)
        parked = %{job | state: "awaiting", await_scope: hd(read), await_name: "go"}

        strangers = [
          "job:#{job.id + 1}",
          "wf:#{random_id()}",
          "tenant:#{random_id()}",
          ""
        ]

        for scope <- strangers, scope not in read do
          refute Logic.woken_by?(parked, scope),
                 "seed #{seed}: #{inspect(scope)} is not read but wakes"
        end
      end
    end
  end

  describe "await field lifecycle" do
    test "await fields describe the current park and nothing else" do
      # The M2 defect: a stale await_name plus a past ready_at made the next
      # attempt time out instantly, forever.
      for seed <- 1..@seeds do
        :rand.seed(:exsss, {seed, 11, 29})

        now = DateTime.utc_now()
        outcomes = random_outcomes()

        final =
          Enum.reduce(outcomes, random_job(), fn outcome, job ->
            Logic.apply_outcome(job, outcome, now)
          end)

        case List.last(outcomes) do
          {:await, scope, name, _deadline} ->
            assert final.await_scope == scope
            assert final.await_name == name

          _other ->
            assert final.await_scope == nil,
                   "seed #{seed}: #{final.state} row still carries an await scope"

            assert final.await_name == nil
        end
      end
    end

    test "every outcome clears the lease and never advances the attempt" do
      for seed <- 1..@seeds do
        :rand.seed(:exsss, {seed, 13, 31})

        now = DateTime.utc_now()
        job = random_job()

        for outcome <- random_outcomes() do
          applied = Logic.apply_outcome(job, outcome, now)

          assert applied.lease_until == nil
          assert applied.leased_by == nil
          assert applied.attempt <= job.attempt
          assert applied.state in (Job.terminal_states() ++ Job.incomplete_states())
        end
      end
    end
  end

  describe "unique window keys" do
    test "a key is stable inside its window and changes across the boundary" do
      # The L8 defect built on this: the same options produce a different key
      # once the clock crosses a bucket edge, so a key computed a moment later
      # names a bucket that never conflicted with anything.
      for seed <- 1..@seeds do
        :rand.seed(:exsss, {seed, 17, 37})

        within = Enum.random([1, 5, 60, 3600])
        base = Enum.random(1_700_000_000..1_900_000_000)

        # Anchor to the start of a bucket so the arithmetic is exact.
        start = div(base, within) * within

        at = &DateTime.from_unix!(&1)

        first = unique_key(within, at.(start))
        same_window = unique_key(within, at.(start + within - 1))
        next_window = unique_key(within, at.(start + within))

        assert first == same_window,
               "seed #{seed}: key changed inside a #{within}s window"

        assert first != next_window,
               "seed #{seed}: key did not change across a #{within}s boundary"
      end
    end
  end

  # -- Generators ---------------------------------------------------------------

  defp random_job do
    %Job{
      id: Enum.random(1..100_000),
      kind: "Belay.Test.Echo",
      queue: "default",
      state: "running",
      attempt: Enum.random(1..5),
      max_attempts: 20,
      errors: [],
      workflow_id: if(:rand.uniform() < 0.5, do: random_id()),
      lease_until: DateTime.utc_now(),
      leased_by: "node-#{Enum.random(1..3)}"
    }
  end

  defp random_scope_opts do
    if :rand.uniform() < 0.5, do: [scope: "tenant:#{random_id()}"], else: []
  end

  defp random_id, do: Integer.to_string(Enum.random(1..1_000_000), 36)

  defp random_outcomes do
    now = DateTime.utc_now()

    for _ <- 1..Enum.random(1..4) do
      case Enum.random([:succeeded, :retry, :failed, :cancelled, :snooze, :await]) do
        :succeeded -> {:succeeded, nil}
        :retry -> {:retry, %{"error" => "boom"}, now}
        :failed -> {:failed, %{"error" => "boom"}}
        :cancelled -> {:cancelled, %{"reason" => "nope"}}
        :snooze -> {:snooze, now}
        :await -> {:await, "job:1", "go", nil}
      end
    end
  end

  defp unique_key(within, now) do
    Job.new(
      Belay.Test.Echo,
      %{},
      [now: now, unique: [key: "k", within: within]],
      queue: :default
    ).unique_key
  end
end
