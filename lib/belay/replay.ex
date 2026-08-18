defmodule Belay.Replay do
  @moduledoc """
  Time-travel debugging: re-run a job's *code* against its *recorded journal*.

      case Belay.Replay.dry_run(MyBelay, job_id) do
        {:ok, result, trace} -> ...      # code path fully covered by the journal
        {:blocked, why, trace} -> ...    # hit something the recording never saw
        {:raised, error, trace} -> ...   # the code itself raised during replay
      end

  In a dry run every memoized read (steps, sleeps, spawns) returns its
  recorded value, `emit/2` and `debit/3` are inert, and nothing else touches
  the world. That makes two workflows possible:

    * **Post-mortem** — replay a failed job locally and step through the exact
      decisions it made, with the exact intermediate values it saw.
    * **Divergence detection** — after changing worker code, replay recorded
      jobs: `{:blocked, {:missing_step, name}, _}` pinpoints where the new
      code's path departs from what production actually executed.

  Dry runs never ack, never consume attempts, and are safe against live jobs.
  """

  alias Belay.{Config, Ctx, Job}

  @type trace :: [map()]

  @doc "Replay `job_id`'s worker against its journal without side effects."
  @spec dry_run(term(), integer()) ::
          {:ok, term(), trace}
          | {:blocked, term(), trace}
          | {:raised, {atom(), term()}, trace}
          | {:error, :not_found}
  def dry_run(name, job_id) do
    config = Config.fetch!(name)
    {storage, ref} = config.storage_ref

    with {:ok, job} <- fetch(storage, ref, job_id) do
      {:ok, trace} = storage.list_steps(ref, job_id)
      job = Belay.Runner.decrypt_for_replay(config, job)
      ctx = %Ctx{job: job, belay: name, config: config, replay?: true}

      try do
        {:ok, Job.worker_module!(job).run(ctx), trace}
      catch
        :throw, {:belay_replay, reason} -> {:blocked, reason, trace}
        :throw, {:belay_control, control} -> {:blocked, {:control, elem(control, 0)}, trace}
        kind, reason -> {:raised, {kind, reason}, trace}
      end
    end
  end

  @doc """
  Replay a recorded journal with no database and no running instance.

  This is what `mix belay.replay` writes into a fixture: the worker, the input
  it ran on, and the steps it committed, which together are everything a replay
  needs. A production failure becomes a test case you can commit.

      Belay.Replay.from_journal(MyApp.Worker, %{"id" => 7}, [
        %{name: "fetch", value: <<131, ...>>},
        %{name: "score", value: <<131, ...>>}
      ])

  Each step needs `:name` and `:value` (the stored binary, in either encoding
  `Belay.Codec` accepts); `:usd_micros` and `:tokens` are optional and default
  to zero. Returns the same shapes as `dry_run/2`.

  An ephemeral in-memory instance is started for the call and stopped
  afterwards, so this is safe to run anywhere — including against a codebase
  whose real instance is not configured.
  """
  @spec from_journal(module(), map(), [map()], keyword()) ::
          {:ok, term(), trace}
          | {:blocked, term(), trace}
          | {:raised, {atom(), term()}, trace}
  def from_journal(worker, input, steps, opts \\ []) do
    name = Module.concat(Belay.ReplayFixture, "R#{System.unique_integer([:positive])}")

    {:ok, pid} =
      Belay.start_link(
        name: name,
        storage: [adapter: :memory],
        queues: [],
        crons: [],
        notifiers: [],
        clock: Keyword.get(opts, :clock, Belay.Clock.System)
      )

    try do
      {:ok, job} = Belay.insert(name, {Belay.Worker, worker, input, Keyword.get(opts, :job, [])})

      {storage, ref} = Config.fetch!(name).storage_ref
      now = DateTime.utc_now()

      for step <- steps do
        cost = %{
          usd_micros: Map.get(step, :usd_micros, 0),
          tokens: Map.get(step, :tokens, 0)
        }

        {:ok, _} = storage.put_step(ref, job.id, to_string(step.name), step.value, cost, now)
      end

      dry_run(name, job.id)
    after
      Supervisor.stop(pid)
    end
  end

  @doc """
  Replay a journal several times and report whether the code asks for the same
  steps every time.

      case Belay.Replay.check_determinism(MyApp.Worker, input, steps) do
        :ok -> ...
        {:diverged, first, other} -> ...
      end

  Memoized replay assumes the code between steps is deterministic. It usually
  is, and when it is not the failure is quiet: a branch on `:rand`, on the wall
  clock, or on ambient state makes a later attempt take a path the original
  never did, and steps are then memoized against the wrong identity. Nothing
  raises; the job simply produces a different answer than its journal says it
  did.

  This runs the same journal `:runs` times (default 3) and compares the
  sequence of step names requested. Divergence is proof of non-determinism.
  Agreement is not proof of determinism — it is a cheap, real check, not an
  exhaustive one.
  """
  @spec check_determinism(module(), map(), [map()], keyword()) ::
          :ok | {:diverged, [String.t()], [String.t()]}
  def check_determinism(worker, input, steps, opts \\ []) do
    runs = Keyword.get(opts, :runs, 3)

    [first | rest] =
      Enum.map(1..runs, fn _ ->
        # Clear first: a run that raises never reaches the take below, and its
        # partial log would otherwise be read as the next run's.
        Belay.Runner.take_requests()
        from_journal(worker, input, steps, opts)
        Belay.Runner.take_requests()
      end)

    case Enum.find(rest, &(&1 != first)) do
      nil -> :ok
      other -> {:diverged, first, other}
    end
  end

  defp fetch(storage, ref, job_id) do
    case storage.get_job(ref, job_id) do
      {:ok, job} -> {:ok, job}
      :error -> {:error, :not_found}
    end
  end
end
