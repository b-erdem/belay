defmodule Belay.Runner do
  @moduledoc false

  # Executes one claimed job: runs the worker (optionally under a timeout),
  # translates returns/raises/control throws into an ack outcome, acks
  # (fenced), broadcasts results, and pokes producers for released jobs.
  #
  # Also implements the in-job APIs surfaced on `Belay`: step, await, sleep,
  # spawn/await_children, emit, debit, steering — including their replay-mode
  # behavior (see `Belay.Replay`).

  require Logger

  alias Belay.{Config, Ctx, Job, Worker}

  # Journaled step values are capped hard (a step is replayed from this
  # binary on every later attempt). Job results share the threshold as a
  # warning line, and are only rejected when `max_result_bytes` is set —
  # tightening a shipped default would fail jobs that work today.
  @max_step_bytes 1024 * 1024

  # -- Execution ----------------------------------------------------------------

  def execute(%Config{} = config, %Job{} = job) do
    register_running(config, job.id)

    # Decryption must produce an outcome like any other failure. A wrong,
    # missing, or rotated key raises deterministically; unguarded, that raise
    # kills the executor without acking, so the job sits leased until the
    # lease expires, is reclaimed as an opaque "lease_expired", and burns
    # every attempt with nothing in the journal naming the real cause.
    {job, decrypt_error} =
      try do
        {maybe_decrypt(config, job), nil}
      catch
        kind, reason -> {job, {kind, reason, __STACKTRACE__}}
      end

    ctx = %Ctx{job: job, belay: config.name, config: config}
    started = System.monotonic_time()

    :telemetry.execute([:belay, :job, :start], %{system_time: System.system_time()}, %{
      job: job,
      name: config.name
    })

    outcome =
      cond do
        decrypt_error ->
          error_outcome(decrypt_error, config, job)

        mismatch = version_mismatch(config, job) ->
          mismatch

        true ->
          try do
            run_worker(Job.worker_module!(job), ctx) |> map_return(config, job)
          catch
            :throw, {:belay_control, control} ->
              control_outcome(control, config, job)

            kind, reason ->
              error_outcome({kind, reason, __STACKTRACE__}, config, job)
          end
      end

    {storage, ref} = config.storage_ref

    result = storage.ack(ref, job, outcome, Config.now(config))

    # Inline paths (Belay.Testing.drain/2) execute many attempts in one
    # long-lived process; a fresh executor process would drop this for us.
    Process.delete(steps_seen_key(job))

    unregister_running(config)

    case result do
      {:ok, %{job: acked, released: released, cancelled: cancelled}} ->
        :telemetry.execute(
          [:belay, :job, :stop],
          %{duration: System.monotonic_time() - started},
          %{job: acked, name: config.name, state: acked.state}
        )

        broadcast_terminal(config, [acked | cancelled])
        poke_released(config, released)

        {:ok, acked, released}

      {:error, :stale} ->
        Logger.warning("[belay] stale ack for job #{job.id} (attempt #{job.attempt})")

        {:error, :stale}
    end
  end

  @doc false
  # Chunk execution: one worker invocation over N gathered jobs, then one
  # fenced ack per job with its own outcome. Runs from the producer (gathered
  # dispatch) and from Testing.drain (per claim round, ungathered).
  def execute_chunk(%Config{} = config, [%Job{} | _] = jobs) do
    Enum.each(jobs, &register_running(config, &1.id))

    # Per-job decryption, so one undecryptable row fails on its own instead
    # of taking the whole gathered chunk down unacked (see execute/2).
    {jobs, decrypt_errors} =
      Enum.map_reduce(jobs, %{}, fn job, errors ->
        try do
          {maybe_decrypt(config, job), errors}
        catch
          kind, reason -> {job, Map.put(errors, job.id, {kind, reason, __STACKTRACE__})}
        end
      end)

    runnable = Enum.reject(jobs, &Map.has_key?(decrypt_errors, &1.id))
    ctxs = Enum.map(runnable, &%Ctx{job: &1, belay: config.name, config: config})
    started = System.monotonic_time()

    for job <- jobs do
      :telemetry.execute([:belay, :job, :start], %{system_time: System.system_time()}, %{
        job: job,
        name: config.name
      })
    end

    outcomes =
      if runnable == [] do
        %{}
      else
        try do
          # Resolved inside the try: an unresolvable `kind` must fail these
          # jobs through the normal outcome path, not kill the executor.
          module = Job.worker_module!(hd(runnable))

          cond do
            not function_exported?(module, :run_chunk, 1) ->
              # A config error, not a transient one: fail directly instead of
              # burning every job's attempts on retries.
              failure = %{"error" => "#{inspect(module)} declares chunk: but not run_chunk/1"}
              Map.new(runnable, &{&1.id, {:failed, failure}})

            true ->
              with_timeout(module, fn -> module.run_chunk(ctxs) end)
              |> normalize_chunk(runnable, config)
          end
        catch
          # Control throws (budget kill, honored cancel) cannot be attributed
          # to one job of the chunk — retry them all; per-job conditions
          # re-assert themselves on the retried singles. Documented tradeoff.
          :throw, {:belay_control, control} ->
            error = %{"error" => "chunk aborted by control: #{inspect(control)}"}
            Map.new(runnable, fn job -> {job.id, map_return({:error, error}, config, job)} end)

          kind, reason ->
            Map.new(runnable, fn job ->
              {job.id, error_outcome({kind, reason, __STACKTRACE__}, config, job)}
            end)
        end
      end

    outcomes =
      Enum.reduce(jobs, outcomes, fn job, acc ->
        case Map.fetch(decrypt_errors, job.id) do
          {:ok, error} -> Map.put(acc, job.id, error_outcome(error, config, job))
          :error -> acc
        end
      end)

    {storage, ref} = config.storage_ref

    {acked, released} =
      Enum.reduce(jobs, {[], []}, fn job, {acked_acc, released_acc} ->
        outcome = Map.fetch!(outcomes, job.id)

        case storage.ack(ref, job, outcome, Config.now(config)) do
          {:ok, %{job: acked, released: rel, cancelled: cancelled}} ->
            :telemetry.execute(
              [:belay, :job, :stop],
              %{duration: System.monotonic_time() - started},
              %{job: acked, name: config.name, state: acked.state}
            )

            broadcast_terminal(config, [acked | cancelled])

            {[acked | acked_acc], rel ++ released_acc}

          {:error, :stale} ->
            Logger.warning("[belay] stale ack for job #{job.id} (attempt #{job.attempt})")

            {acked_acc, released_acc}
        end
      end)

    unregister_running(config)
    poke_released(config, released)

    {:ok, Enum.reverse(acked)}
  end

  # Map a chunk return onto per-job outcomes.
  defp normalize_chunk(:ok, jobs, _config), do: Map.new(jobs, &{&1.id, {:succeeded, nil}})

  defp normalize_chunk({:error, reason}, jobs, config) do
    Map.new(jobs, fn job -> {job.id, map_return({:error, reason}, config, job)} end)
  end

  defp normalize_chunk({:ok, %{} = results}, jobs, config) do
    Map.new(jobs, fn job ->
      case Map.fetch(results, job.id) do
        {:ok, value} -> {job.id, succeeded(:erlang.term_to_binary(value), config, job)}
        :error -> {job.id, {:succeeded, nil}}
      end
    end)
  end

  defp normalize_chunk(%{} = by_id, jobs, config) do
    Map.new(jobs, fn job ->
      case Map.fetch(by_id, job.id) do
        {:ok, ret} ->
          {job.id, map_return(ret, config, job)}

        :error ->
          {job.id, map_return({:error, %{"error" => "no chunk outcome for job"}}, config, job)}
      end
    end)
  end

  defp normalize_chunk(other, jobs, config) do
    Map.new(jobs, fn job -> {job.id, map_return(other, config, job)} end)
  end

  # Workers with a `timeout:` run in a linked inner task so a hung run can be
  # cut off; the timeout is handled like any other error (retry, then fail).
  # A job that started under one version of a worker's code may be resumed,
  # after a deploy, by different code — whose step sequence need not match the
  # journal. For a job that runs for seconds this is theoretical; for one that
  # waits days for a signal it is a certainty.
  #
  # Only fires when *both* versions are known: a worker that declares no
  # `version:` behaves exactly as it always has, and a job inserted before the
  # declaration was added carries no stamp, so upgrades do not fail a backlog.
  defp version_mismatch(%Config{version_mismatch: :ignore}, _job), do: nil

  defp version_mismatch(config, job) do
    with {:ok, worker} <- resolve_worker(job),
         declared when not is_nil(declared) <- Job.declared_version(worker),
         stamped when not is_nil(stamped) <- Job.stamped_version(job),
         true <- declared != stamped do
      :telemetry.execute([:belay, :job, :version_mismatch], %{}, %{
        job: job,
        name: config.name,
        declared: declared,
        stamped: stamped
      })

      {:failed,
       %{
         "error" =>
           "version mismatch: job #{job.id} was created by #{job.kind} version " <>
             "#{inspect(stamped)}, but this node runs version #{inspect(declared)}. " <>
             "Resuming it could replay the journal against a different step sequence. " <>
             "Deploy the old version to drain in-flight jobs, or set " <>
             "version_mismatch: :ignore to run it anyway.",
         "attempt" => job.attempt,
         "stamped_version" => stamped,
         "declared_version" => declared
       }}
    else
      _ -> nil
    end
  end

  defp resolve_worker(job) do
    {:ok, Job.worker_module!(job)}
  rescue
    # An unknown module is the existing error path's problem, not ours.
    ArgumentError -> :error
  end

  defp run_worker(module, ctx) do
    with_timeout(module, fn -> module.run(ctx) end)
  end

  defp with_timeout(module, fun) do
    case module.__belay_defaults__()[:timeout] do
      nil ->
        fun.()

      timeout ->
        # The inner task is linked, so it must catch EVERY class — a bare
        # raise/exit/throw would otherwise kill this runner before yield
        # returns (the job would sit leased until the sweeper reclaims it,
        # with no error journaled). We capture the failure and re-raise it
        # in the caller, where execute/2's own try maps it to an outcome.
        task =
          Task.async(fn ->
            try do
              {:returned, fun.()}
            catch
              :throw, {:belay_control, control} -> {:control, control}
              kind, reason -> {:caught, kind, reason, __STACKTRACE__}
            end
          end)

        case Task.yield(task, timeout_ms(timeout)) || Task.shutdown(task, :brutal_kill) do
          {:ok, {:returned, value}} -> value
          {:ok, {:control, control}} -> throw({:belay_control, control})
          {:ok, {:caught, kind, reason, stack}} -> :erlang.raise(kind, reason, stack)
          nil -> {:error, :timeout}
        end
    end
  end

  defp timeout_ms(seconds) when is_integer(seconds), do: seconds * 1_000
  defp timeout_ms({n, :second}), do: n * 1_000
  defp timeout_ms({n, :millisecond}), do: n

  # -- Return mapping -----------------------------------------------------------

  defp map_return(:ok, _config, _job), do: {:succeeded, nil}

  defp map_return({:ok, value}, config, job) do
    succeeded(:erlang.term_to_binary(value), config, job)
  end

  defp map_return({:error, reason}, config, job) do
    retry_or_fail(config, job, %{"error" => inspect(reason)})
  end

  defp map_return({:cancel, reason}, _config, _job) do
    {:cancelled, %{"reason" => inspect(reason)}}
  end

  defp map_return({:snooze, seconds}, config, _job) do
    {:snooze, DateTime.add(Config.now(config), seconds, :second)}
  end

  defp map_return(other, config, job) do
    retry_or_fail(config, job, %{"error" => "bad return: #{inspect(other)}"})
  end

  # Results land in the hot `belay_jobs` row, which every claim decode, list
  # query, dashboard page, and MCP call drags through — unlike steps, they
  # had no size guard at all.
  defp succeeded(bin, config, job) do
    size = byte_size(bin)

    cond do
      is_integer(config.max_result_bytes) and size > config.max_result_bytes ->
        retry_or_fail(config, job, %{
          "error" => "result is #{size} bytes (max_result_bytes: #{config.max_result_bytes})"
        })

      size > @max_step_bytes ->
        Logger.warning(
          "[belay] job #{job.id} (#{job.kind}) returned a #{size}-byte result; " <>
            "large results bloat the jobs table — journal bulk data as a step, or set " <>
            "max_result_bytes: to reject it"
        )

        {:succeeded, bin}

      true ->
        {:succeeded, bin}
    end
  end

  defp control_outcome({:await, scope, name, deadline}, _config, _job) do
    {:await, scope, name, deadline}
  end

  defp control_outcome({:sleep, seconds}, config, _job) do
    {:snooze, DateTime.add(Config.now(config), seconds, :second)}
  end

  defp control_outcome({:budget_exceeded, info}, _config, _job) do
    {:failed, %{"error" => "budget_exceeded", "detail" => inspect(info)}}
  end

  defp control_outcome({:cancelled, reason}, _config, _job) do
    {:cancelled, %{"reason" => inspect(reason)}}
  end

  defp error_outcome({kind, reason, stacktrace}, config, job) do
    formatted = Exception.format_banner(kind, reason, stacktrace)

    :telemetry.execute([:belay, :job, :exception], %{}, %{
      job: job,
      name: config.name,
      kind: kind,
      reason: reason,
      stacktrace: stacktrace
    })

    error = %{"error" => formatted}

    # A deterministic failure cannot be fixed by running it again: retrying
    # only burns attempts and repeats whatever side effects preceded the
    # raise. Settle on this attempt instead, with the error journaled exactly
    # as a retryable one would be.
    if non_retryable?(kind, reason) do
      {:failed, Map.put(error, "attempt", job.attempt)}
    else
      retry_or_fail(config, job, error)
    end
  end

  defp non_retryable?(:error, %Belay.NonRetryableError{}), do: true
  defp non_retryable?(_kind, _reason), do: false

  defp retry_or_fail(config, job, error) do
    error = Map.put(error, "attempt", job.attempt)

    if job.attempt >= job.max_attempts do
      {:failed, error}
    else
      {:retry, error, DateTime.add(Config.now(config), backoff(job), :second)}
    end
  end

  @doc false
  def backoff(%Job{} = job) do
    module = Job.worker_module!(job)

    if function_exported?(module, :backoff, 1) do
      module.backoff(job.attempt)
    else
      Worker.default_backoff(job.attempt)
    end
  rescue
    # Never let one job's backoff take down its caller. Two callers run
    # outside any per-job error boundary: the sweeper's reclaim (where a
    # raise rolls back the whole reclaim transaction and skips every other
    # maintenance pass, cluster-wide, on every tick) and `retry_or_fail`
    # inside execute/2's own catch handler (where a raise kills the executor
    # without acking). A job whose `kind` no longer resolves to a loaded
    # module — renamed or removed in a deploy, or written by another SDK —
    # and a worker whose own `backoff/1` raises both land here.
    _ -> Worker.default_backoff(job.attempt)
  end

  # -- Steps --------------------------------------------------------------------

  def step(%Ctx{job: job, config: config} = ctx, name, fun, opts) do
    name = to_string(name)
    {storage, ref} = config.storage_ref

    if ctx.replay?, do: record_request(name), else: check_duplicate!(config, job, name)

    case storage.get_step(ref, job.id, name) do
      {:ok, bin} ->
        Belay.Codec.decode(bin)

      :none when ctx.replay? ->
        throw({:belay_replay, {:missing_step, name}})

      :none ->
        fresh = check_cancel!(config, job)

        # Pre-flight, against the durable spend: a crash between journaling
        # the over-budget step and acking the failure must not let the next
        # attempt replay past the journal and pay for one more step. (Found
        # by the 7h endurance soak: 6 of 1750 budget jobs ran a 4th step.)
        check_budget!(job, fresh)

        parent = current_step()

        result = with_step_scope(name, fn -> run_step_body(config, job, name, fun, opts) end)
        {result, bin} = encode_step_value(name, result, opts)

        attrs = opts |> Keyword.get(:cost) |> normalize_cost() |> Map.put(:parent, parent)

        {:ok, spent} = storage.put_step(ref, job.id, name, bin, attrs, Config.now(config))

        check_budget!(job, spent)

        result
    end
  end

  # Retry a step body *within* the current job attempt, for failures that are
  # transient enough that re-entering through the job's own backoff would be
  # wasteful — it would replay every earlier step and re-enter this one anyway.
  #
  # Only the successful result is journaled, so nothing here touches storage,
  # and `cost:` is charged once (on the journal write) no matter how many
  # in-step attempts it took.
  defp run_step_body(config, job, name, fun, opts) do
    case Keyword.get(opts, :retry) do
      nil -> fun.()
      retry -> step_retry(config, job, name, fun, normalize_step_retry(retry, config), 1, 0)
    end
  end

  defp step_retry(config, job, name, fun, retry, attempt, elapsed_ms) do
    fun.()
  rescue
    exception ->
      stacktrace = __STACKTRACE__
      delay_ms = round(step_backoff(retry.backoff, attempt) * 1000)

      # A step must not outlive the work it is part of: in-step waiting is
      # bounded, and anything longer belongs in Belay.sleep/3, which parks the
      # job instead of holding a worker slot.
      cond do
        attempt >= retry.max or not step_retryable?(retry.on, exception) ->
          reraise(exception, stacktrace)

        elapsed_ms + delay_ms > retry.budget_ms ->
          reraise(exception, stacktrace)

        true ->
          :telemetry.execute([:belay, :step, :retry], %{delay_ms: delay_ms}, %{
            job: job,
            name: config.name,
            step: name,
            attempt: attempt,
            exception: exception
          })

          Process.sleep(delay_ms)

          step_retry(config, job, name, fun, retry, attempt + 1, elapsed_ms + delay_ms)
      end
  end

  defp normalize_step_retry(opts, %Config{lease_ttl: lease_ttl}) when is_list(opts) do
    %{
      max: Keyword.get(opts, :max, 3),
      backoff: Keyword.get(opts, :backoff, {:exp, 2}),
      on: Keyword.get(opts, :on),
      budget_ms: Keyword.get(opts, :budget_ms, div(lease_ttl, 2))
    }
  end

  defp normalize_step_retry(other, _config) do
    raise ArgumentError, "step retry: must be a keyword list, got #{inspect(other)}"
  end

  defp step_backoff({:const, seconds}, _attempt), do: seconds
  defp step_backoff({:exp, base}, attempt), do: :math.pow(base, attempt - 1)
  defp step_backoff(fun, attempt) when is_function(fun, 1), do: fun.(attempt)

  # A non-retryable raise is non-retryable here too: it is the caller saying
  # this cannot succeed, and in-step retry is still retry.
  defp step_retryable?(_on, %Belay.NonRetryableError{}), do: false
  defp step_retryable?(nil, _exception), do: true
  defp step_retryable?(fun, exception) when is_function(fun, 1), do: fun.(exception)

  defp step_retryable?(modules, exception) when is_list(modules) do
    Enum.any?(modules, &(&1 == exception.__struct__))
  end

  # Encode a step result, spilling or refusing anything over the journal's
  # per-value limit. The size is only knowable after `fun` has run, so the
  # work is already done: refusing to retry is what keeps a deterministic
  # overflow from burning every remaining attempt on the same doomed work.
  defp encode_step_value(name, result, opts) do
    bin = Belay.Codec.encode(result)
    size = byte_size(bin)

    cond do
      size <= @max_step_bytes ->
        {result, bin}

      spill = Keyword.get(opts, :spill) ->
        ref = spill.(result)
        spilled = Belay.Codec.encode(ref)

        if byte_size(spilled) > @max_step_bytes do
          raise Belay.NonRetryableError,
                "step #{name} spilled to a #{byte_size(spilled)}-byte reference " <>
                  "(limit #{@max_step_bytes}); :spill must return a small handle"
        end

        {ref, spilled}

      true ->
        raise Belay.NonRetryableError,
              "step #{name} result is #{size} bytes (limit #{@max_step_bytes}). " <>
                "Retrying would re-run the step and produce the same oversized " <>
                "result, so this attempt is final. Store the value elsewhere and " <>
                "journal a reference, or pass spill: &MyApp.put_blob/1 to do that " <>
                "automatically."
    end
  end

  # Step names are the memoization key, so requesting one twice in a single
  # attempt returns the first call's value for both — silently, and with the
  # second call's function never running.
  #
  # Scoped to one *attempt*: a later attempt re-requesting the same names is
  # exactly what replay is, and must stay silent. The key therefore carries
  # the attempt number rather than relying on process lifetime — inline paths
  # like `Belay.Testing.drain/2` run every attempt of a job in one process,
  # so a job-only key reported a retry as a duplicate.
  #
  # Skipped entirely under `replay?`: a replay re-runs a recorded attempt, and
  # may be run repeatedly against the same (job, attempt) in one process.
  # Divergence there is reported by `Belay.Replay` on its own terms.
  defp check_duplicate!(config, job, name) do
    key = steps_seen_key(job)
    seen = Process.get(key, MapSet.new())

    if MapSet.member?(seen, name) do
      report_duplicate_step(config, job, name)
    else
      Process.put(key, MapSet.put(seen, name))
      :ok
    end
  end

  defp steps_seen_key(%Job{id: id, attempt: attempt}), do: {:belay_steps_seen, id, attempt}

  # Which step's body is currently running. A step nested inside another is
  # requested only from that body, which is what makes it unreachable once the
  # outer step is journaled — see verify/nested_collapse. Dynamic scope, so a
  # helper function called from a body nests correctly without threading
  # anything through the API.
  @step_stack :belay_step_stack

  defp current_step do
    case Process.get(@step_stack, []) do
      [top | _] -> top
      [] -> nil
    end
  end

  defp with_step_scope(name, fun) do
    stack = Process.get(@step_stack, [])
    Process.put(@step_stack, [name | stack])

    try do
      fun.()
    after
      Process.put(@step_stack, stack)
    end
  end

  # During a replay, the *order the code asks for steps* is the interesting
  # signal — it is the program's shape, independent of what the journal holds.
  # Two replays of one journal that request different sequences mean the code
  # between steps is non-deterministic, which is the one thing that makes
  # memoized replay silently wrong.
  @request_log :belay_replay_requests

  defp record_request(name) do
    Process.put(@request_log, [name | Process.get(@request_log, [])])
    :ok
  end

  @doc false
  @spec take_requests() :: [String.t()]
  def take_requests, do: Enum.reverse(Process.delete(@request_log) || [])

  defp report_duplicate_step(config, job, name) do
    :telemetry.execute([:belay, :step, :duplicate], %{}, %{
      job: job,
      name: config.name,
      worker: job.kind,
      step: name
    })

    message = duplicate_step_message(job, name)

    case config.duplicate_steps do
      :raise -> raise Belay.NonRetryableError, message
      :warn -> Logger.warning("[belay] " <> message)
    end
  end

  defp duplicate_step_message(job, name) do
    """
    step #{inspect(name)} already ran in this attempt of #{job.kind} (job #{job.id}).
    Step names are the memoization key, so the second call returned the first \
    call's result and its own function never ran.

    In a loop, give each iteration its own name:

        Belay.step(ctx, "#{name}-\#{i}", fn -> ... end)

    To use a memoized value more than once, bind it:

        value = Belay.step(ctx, "#{name}", fn -> ... end)
    """
    |> String.trim()
  end

  # -- Signals ------------------------------------------------------------------

  def await(%Ctx{job: job, config: config} = ctx, name, opts) do
    name = to_string(name)
    {storage, ref} = config.storage_ref
    scopes = signal_scopes(job, opts)

    case storage.get_signal(ref, scopes, name) do
      {:ok, payload} ->
        payload

      :none when ctx.replay? ->
        throw({:belay_replay, {:blocked_on_signal, name}})

      :none ->
        if job.await_name == name and deadline_passed?(job, config) do
          {:error, :timeout}
        else
          deadline =
            case Keyword.get(opts, :timeout) do
              nil -> nil
              seconds -> DateTime.add(Config.now(config), seconds, :second)
            end

          throw({:belay_control, {:await, hd(scopes), name, deadline}})
        end
    end
  end

  # Durable sleep: the wake target is memoized as a step, so replays pass it
  # and resumes continue after it, no matter how many times the job restarts.
  def sleep(%Ctx{config: config} = ctx, name, seconds)
      when is_integer(seconds) and seconds >= 0 do
    target =
      step(
        ctx,
        "$sleep:#{name}",
        fn -> DateTime.add(Config.now(config), seconds, :second) end,
        []
      )

    now = Config.now(config)

    if DateTime.compare(now, target) == :lt and not ctx.replay? do
      throw({:belay_control, {:sleep, max(DateTime.diff(target, now, :second), 1)}})
    end

    :ok
  end

  def steering(%Ctx{job: job, config: config}) do
    {storage, ref} = config.storage_ref

    case storage.get_signal(ref, signal_scopes(job, []), "$steer") do
      {:ok, payload} -> payload
      :none -> nil
    end
  end

  # -- Dynamic children ---------------------------------------------------------

  # Spawning is idempotent twice over: the memoizing step skips it entirely on
  # replay, and each child carries an always-scoped unique key derived from
  # (parent, spawn name, index) — so even a crash *between* inserting children
  # and recording the step cannot duplicate them. The id list is rebuilt from
  # the unique keys, never trusted from a possibly-partial insert.
  def spawn_child(%Ctx{} = ctx, name, buildable) do
    [id] = spawn_many(ctx, name, [buildable])

    id
  end

  def spawn_many(%Ctx{job: parent, config: config} = ctx, name, buildables) do
    step(
      ctx,
      "$spawn:#{name}",
      fn ->
        keyed =
          buildables
          |> Enum.with_index()
          |> Enum.map(fn {{Belay.Worker, worker, input, opts}, index} ->
            key = "$spawn:#{parent.id}:#{name}:#{index}"

            opts =
              opts
              |> Keyword.put(:parent_id, parent.id)
              |> Keyword.put(:unique, key: key, scope: :always)

            {key, {Belay.Worker, worker, input, opts}}
          end)

        _inserted = Belay.insert_all(ctx.belay, Enum.map(keyed, &elem(&1, 1)))

        {storage, ref} = config.storage_ref

        Enum.map(keyed, fn {key, _buildable} ->
          {:ok, child} = storage.get_by_unique_key(ref, key)

          child.id
        end)
      end,
      []
    )
  end

  # Park (at zero cost) until every spawned child is terminal, then return
  # them ordered by id. Re-checks on every wake, so late spawns are safe as
  # long as they happen before the await.
  def await_children(%Ctx{job: job, config: config} = ctx) do
    {storage, ref} = config.storage_ref
    {:ok, children} = storage.children(ref, job.id)

    cond do
      # Children are inserted synchronously by spawn_many before this runs,
      # so an empty set means none were spawned (or a fan-out of zero) —
      # there is nothing to await. Parking here would hang forever, since
      # the resettle_parents backstop needs children to exist to fire.
      children == [] ->
        []

      Enum.all?(children, &Job.terminal?/1) ->
        children

      ctx.replay? ->
        throw({:belay_replay, {:blocked_on_children, length(children)}})

      true ->
        # Drop any stale completion signal, then re-check before parking: a
        # child finishing in between will have re-signalled, and the engine's
        # park-and-wake check closes the final gap.
        storage.clear_signal(ref, "job:#{job.id}", "$children")

        {:ok, children} = storage.children(ref, job.id)

        if children != [] and Enum.all?(children, &Job.terminal?/1) do
          children
        else
          throw({:belay_control, {:await, "job:#{job.id}", "$children", nil}})
        end
    end
  end

  # -- Events -------------------------------------------------------------------

  def emit(%Ctx{replay?: true}, _payload), do: {:ok, :replayed}

  def emit(%Ctx{job: job, config: config}, payload) when is_map(payload) do
    {storage, ref} = config.storage_ref

    {:ok, seq} = storage.append_event(ref, job.id, payload, Config.now(config))

    Registry.dispatch(Belay.run_registry(config.name), {:events, job.id}, fn entries ->
      for {pid, _} <- entries, do: send(pid, {:belay_event, job.id, seq, payload})
    end)

    {:ok, seq}
  rescue
    ArgumentError -> {:ok, :no_registry}
  end

  # -- Resource debits (post-hoc rate true-up) ----------------------------------

  def debit(%Ctx{replay?: true}, _resource, _units), do: :ok

  def debit(%Ctx{job: job, config: config}, resource, units) when is_integer(units) do
    spec = Config.queue_spec(config, job.queue)

    case spec.rate do
      %{resource: ^resource, period: period, estimate: estimate} ->
        {storage, ref} = config.storage_ref

        # The claim already debited the estimate; credit it back exactly once
        # per execution so the window converges on actual usage.
        credit =
          if Process.get({:belay_credited, job.id}) do
            0
          else
            Process.put({:belay_credited, job.id}, true)
            estimate
          end

        storage.debit_rate(
          ref,
          "resource:" <> resource,
          period,
          units - credit,
          Config.now(config)
        )

      _ ->
        raise ArgumentError,
              "queue #{job.queue} has no rate resource #{inspect(resource)} configured"
    end
  end

  # -- Helpers ------------------------------------------------------------------

  # Ciphertext never leaves the database row; plaintext exists only in the
  # executing process.
  defp maybe_decrypt(config, %Job{input: %{"$enc" => _}} = job) do
    Job.decrypt_input(job, Config.encryption_key(config))
  end

  defp maybe_decrypt(_config, job), do: job

  @doc false
  def decrypt_for_replay(config, job), do: maybe_decrypt(config, job)

  # Returns the freshly-read job row so callers can check durable spend
  # without a second query. Falls back to the claim-time row if the read
  # fails — its spend is stale-low, which is the safe direction (the
  # post-write check still catches the crossing step).
  defp check_cancel!(config, job) do
    {storage, ref} = config.storage_ref

    case storage.get_job(ref, job.id) do
      {:ok, %Job{cancel_requested: true}} ->
        throw({:belay_control, {:cancelled, :cancel_requested}})

      {:ok, %Job{} = fresh} ->
        fresh

      _ ->
        job
    end
  end

  defp check_budget!(job, spent) do
    over_usd? =
      is_integer(job.budget_usd_micros) and spent.spent_usd_micros > job.budget_usd_micros

    over_tokens? = is_integer(job.budget_tokens) and spent.spent_tokens > job.budget_tokens

    if over_usd? or over_tokens? do
      throw(
        {:belay_control,
         {:budget_exceeded,
          %{
            spent_usd_micros: spent.spent_usd_micros,
            spent_tokens: spent.spent_tokens,
            budget_usd_micros: job.budget_usd_micros,
            budget_tokens: job.budget_tokens
          }}}
      )
    end

    :ok
  end

  defp normalize_cost(nil), do: %{usd_micros: 0, tokens: 0}

  defp normalize_cost(cost) do
    usd = Keyword.get(cost, :usd, 0)

    %{
      usd_micros: round(usd * 1_000_000),
      tokens: Keyword.get(cost, :tokens, 0)
    }
  end

  @doc false
  # Public for storage adapters: the attributes recorded alongside a step
  # value. Adapters read the keys they know and ignore the rest, so this map
  # can grow without a callback change.
  def step_attrs(cost, parent), do: cost |> normalize_cost() |> Map.put(:parent, parent)

  @doc false
  # The scopes an await *reads*, in priority order. Delivery has to match this
  # exact set (see `Belay.Storage.Logic.await_scopes/2`), so it is public to
  # let a property test pin the two together.
  def signal_scopes(job, opts) do
    base = ["job:#{job.id}"]
    base = if job.workflow_id, do: base ++ ["wf:#{job.workflow_id}"], else: base

    case Keyword.get(opts, :scope) do
      nil -> base
      scope -> [to_string(scope) | base]
    end
  end

  defp deadline_passed?(%Job{ready_at: nil}, _config), do: false

  defp deadline_passed?(%Job{ready_at: deadline}, config) do
    DateTime.compare(Config.now(config), deadline) != :lt
  end

  # -- Registry integration -----------------------------------------------------

  defp register_running(config, job_id) do
    Registry.register(Belay.run_registry(config.name), :running, job_id)
  rescue
    # Bare Runner.execute calls (drain/tests) may run outside the tree.
    ArgumentError -> :ok
  end

  # An executor Task drops its entries by dying, but a caller that runs jobs
  # in its own process (Belay.Testing.drain) would otherwise accumulate
  # them — leaving the lease keeper renewing finished jobs and the shutdown
  # drain waiting on work that is long done.
  defp unregister_running(config) do
    Registry.unregister(Belay.run_registry(config.name), :running)
  rescue
    ArgumentError -> :ok
  end

  defp broadcast_terminal(config, jobs) do
    for %Job{} = job <- jobs, job.state in ~w(succeeded failed cancelled) do
      Registry.dispatch(Belay.run_registry(config.name), {:result, job.id}, fn entries ->
        for {pid, _} <- entries, do: send(pid, {:belay_result, job.id, job})
      end)

      Belay.Notifier.broadcast_all(config, {:result, job.id})
    end
  rescue
    ArgumentError -> :ok
  end

  defp poke_released(config, released) do
    for queue <- released |> Enum.map(& &1.queue) |> Enum.uniq() do
      Belay.poke(config, queue)
    end

    :ok
  end
end
