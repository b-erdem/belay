defmodule Belay.Testing do
  @moduledoc """
  Synchronous, deterministic execution for tests: `drain/3` claims and runs
  ready jobs in the calling process until the queue is empty, following
  workflow releases as they happen.
  """

  alias Belay.{Config, Runner}

  @doc """
  Drain a queue synchronously. Only claims jobs that are due at the current
  clock time — advance a `Belay.Clock.Sim` to reach scheduled work.

  Returns counts of **executions** by the state each one left its job in, not
  counts of jobs:

      %{succeeded: 3, failed: 1}

  A job that fails and then succeeds inside the same drain therefore appears
  twice — once under `:ready` (the retry) and once under `:succeeded`. Parked
  jobs count under `:awaiting`, snoozes and retries under `:ready`, and an
  execution whose ack lost the attempt fence under `:stale`.
  """
  @spec drain(Belay.instance(), atom() | String.t(), keyword()) ::
          %{optional(atom()) => non_neg_integer()}
  def drain(name, queue, opts \\ []) do
    config = Config.fetch!(name)
    spec = Belay.Queues.resolve_spec!(config, queue)
    max_iterations = Keyword.get(opts, :max_iterations, 1_000)

    do_drain(config, spec, %{}, max_iterations)
  end

  defp do_drain(_config, _spec, acc, 0), do: acc

  defp do_drain(config, spec, acc, iterations) do
    {storage, ref} = config.storage_ref

    {:ok, jobs} =
      storage.claim(
        ref,
        spec,
        spec.local_limit,
        config.node_id,
        config.lease_ttl,
        Config.now(config)
      )

    case jobs do
      [] ->
        acc

      jobs ->
        {chunked, plain} = Enum.split_with(jobs, &chunked?/1)

        acc =
          Enum.reduce(plain, acc, fn job, acc ->
            case Runner.execute(config, job) do
              {:ok, acked, _released} ->
                Map.update(acc, String.to_atom(acked.state), 1, &(&1 + 1))

              {:error, :stale} ->
                Map.update(acc, :stale, 1, &(&1 + 1))
            end
          end)

        # Chunk workers run size-bounded chunks per claim round per kind —
        # drain is synchronous, so there is no gather window to wait out.
        acc =
          chunked
          |> Enum.group_by(& &1.kind)
          |> Enum.reduce(acc, fn {_kind, group}, acc ->
            size = chunk_size(hd(group))

            group
            |> Enum.chunk_every(size)
            |> Enum.reduce(acc, fn chunk, acc ->
              {:ok, acked} = Runner.execute_chunk(config, chunk)

              Enum.reduce(acked, acc, fn job, acc ->
                Map.update(acc, String.to_atom(job.state), 1, &(&1 + 1))
              end)
            end)
          end)

        do_drain(config, spec, acc, iterations - 1)
    end
  end

  defp chunked?(job) do
    Belay.Job.worker_module!(job).__belay_defaults__()[:chunk] != nil
  rescue
    _ -> false
  end

  defp chunk_size(job) do
    Belay.Job.worker_module!(job).__belay_defaults__()[:chunk]
    |> Keyword.get(:size, 10)
  end
end
