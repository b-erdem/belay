defmodule Belay.Storage.Postgres do
  @moduledoc """
  Postgres storage over Postgrex — no Ecto. Claims use `FOR UPDATE SKIP
  LOCKED`; workflow settlement and parent notification happen inside the
  acking transaction; uniqueness is enforced by partial unique indexes; the
  clock is always a query parameter, never `now()`.
  """

  @behaviour Belay.Storage

  alias Belay.Job
  alias Belay.Storage.Logic

  @contract_major 1
  @schema_migration 3
  @terminal ~w(succeeded failed cancelled)

  @jobs_columns ~w(id kind queue state input meta priority attempt max_attempts partition_key
                   ready_at lease_until leased_by await_scope await_name workflow_id wf_name
                   wf_deps wf_ignore cron_name cron_slot unique_key unique_mode parent_id
                   budget_usd_micros budget_tokens spent_usd_micros spent_tokens result errors
                   cancel_requested inserted_at started_at finished_at)

  # -- Setup --------------------------------------------------------------------

  @impl Belay.Storage
  def child_spec({config, opts}) do
    storage_ref = ref(config.name)

    %{
      id: {__MODULE__, storage_ref},
      start: {__MODULE__, :start_link, [{config, opts}]}
    }
  end

  @doc false
  @spec start_link({Belay.Config.t(), keyword()}) :: GenServer.on_start()
  def start_link({config, opts}) do
    url = Keyword.fetch!(opts, :url)

    start_opts =
      url
      |> parse_url()
      |> Keyword.merge(Keyword.delete(opts, :url))
      |> Keyword.put_new(:pool_size, 10)
      |> Keyword.put(:name, ref(config.name))
      |> Keyword.put(:types, Belay.Storage.PostgresTypes)

    case Postgrex.start_link(start_opts) do
      {:ok, pid} = started ->
        case check_schema(ref(config.name)) do
          :ok ->
            started

          {:error, reason} ->
            GenServer.stop(pid)
            {:error, reason}
        end

      other ->
        other
    end
  end

  @doc false
  @spec ref(module()) :: module()
  def ref(instance_name), do: Module.concat(instance_name, "Storage")

  defp check_schema(ref) do
    case Postgrex.query(
           ref,
           "SELECT max(version), max(contract_major) FROM belay_meta",
           []
         ) do
      {:ok, %{rows: [[migration, @contract_major]]}}
      when is_integer(migration) and migration >= @schema_migration ->
        :ok

      {:ok, %{rows: [[migration, contract]]}} ->
        {:error,
         RuntimeError.exception(
           "incompatible Belay schema: expected contract major #{@contract_major} " <>
             "and migration #{@schema_migration} or newer, got contract " <>
             "#{inspect(contract)} and migration #{inspect(migration)}; run mix belay.migrate"
         )}

      {:error, %Postgrex.Error{postgres: %{code: code}}}
      when code in [:undefined_table, :undefined_column] ->
        {:error,
         RuntimeError.exception(
           "Belay schema is missing or outdated; run mix belay.migrate before starting Belay"
         )}

      {:error, reason} ->
        {:error, reason}
    end
  end

  @doc """
  Convert a PostgreSQL URL into Postgrex options.

  Credentials and database names are percent-decoded. TLS follows libpq's
  `sslmode` meaning rather than collapsing every mode to one boolean:

    * `disable` → no TLS
    * `require` (also `ssl=true`) → **encrypt without certificate
      verification** (`ssl: [verify: :verify_none]`), matching libpq — so a
      managed-Postgres URL like `?sslmode=require` connects without needing
      the server's CA in your trust store
    * `verify-ca` / `verify-full` → verified TLS (`ssl: true`), which in
      current Postgrex checks the certificate chain against the system CA
      store; provide `cacerts:` via an explicit `ssl:` option if your CA is
      not there
    * `allow` / `prefer` → rejected (they need TLS fallback negotiation
      Postgrex does not implement)

  Explicit storage options are merged after these URL-derived options by
  `child_spec/1`, so callers may override with a custom `ssl:` keyword list,
  socket options, timeouts, or other Postgrex settings.
  """
  @spec parse_url(String.t()) :: keyword()
  def parse_url(url) do
    uri = URI.parse(url)

    unless uri.scheme in ["postgres", "postgresql"] do
      raise ArgumentError, "expected a postgres:// or postgresql:// URL, got: #{inspect(url)}"
    end

    query = URI.decode_query(uri.query || "")
    [username, password] = String.split(uri.userinfo || "postgres", ":", parts: 2) |> pad2()

    endpoint =
      case query["host"] do
        "/" <> _ = socket_dir -> [socket_dir: socket_dir]
        hostname when is_binary(hostname) -> [hostname: hostname, port: uri.port || 5432]
        nil -> [hostname: uri.host || "localhost", port: uri.port || 5432]
      end

    endpoint ++
      [
        username: URI.decode(username),
        password: URI.decode(password || ""),
        database: uri.path |> default_database() |> URI.decode()
      ] ++ query_opts(query)
  end

  defp default_database(nil), do: "belay"
  defp default_database(""), do: "belay"
  defp default_database(path), do: String.trim_leading(path, "/")

  defp query_opts(query) do
    []
    |> maybe_put_ssl(query)
    |> maybe_put_integer(query, "connect_timeout", :connect_timeout)
    |> maybe_put_integer(query, "handshake_timeout", :handshake_timeout)
    |> maybe_put_integer(query, "pool_size", :pool_size)
    |> maybe_put_integer(query, "queue_target", :queue_target)
    |> maybe_put_integer(query, "queue_interval", :queue_interval)
    |> maybe_put_parameter(query, "application_name", :application_name)
  end

  defp maybe_put_ssl(opts, query) do
    value = query["sslmode"] || query["ssl"]

    case value do
      nil ->
        opts

      value when value in ["disable", "false", "0"] ->
        Keyword.put(opts, :ssl, false)

      # libpq `require`: encrypt, but do not verify the certificate. Mapping
      # this to a verifying `ssl: true` would break connections that libpq
      # accepts (managed Postgres whose CA isn't in the local trust store).
      value when value in ["require", "true", "1"] ->
        Keyword.put(opts, :ssl, verify: :verify_none)

      # verify-ca / verify-full explicitly asked for verification.
      value when value in ["verify-ca", "verify-full"] ->
        Keyword.put(opts, :ssl, true)

      value when value in ["allow", "prefer"] ->
        raise ArgumentError,
              "sslmode=#{value} requires TLS fallback negotiation, which Postgrex does not provide; " <>
                "use sslmode=require or pass an explicit ssl: option"

      value ->
        raise ArgumentError, "unsupported PostgreSQL SSL mode: #{inspect(value)}"
    end
  end

  defp maybe_put_integer(opts, query, query_key, option_key) do
    case query[query_key] do
      nil -> opts
      value -> Keyword.put(opts, option_key, parse_positive_integer!(query_key, value))
    end
  end

  defp parse_positive_integer!(key, value) do
    case Integer.parse(value) do
      {integer, ""} when integer > 0 -> integer
      _ -> raise ArgumentError, "#{key} must be a positive integer, got: #{inspect(value)}"
    end
  end

  defp maybe_put_parameter(opts, query, query_key, parameter_key) do
    case query[query_key] do
      nil ->
        opts

      value ->
        Keyword.update(
          opts,
          :parameters,
          [{parameter_key, value}],
          &[{parameter_key, value} | &1]
        )
    end
  end

  defp pad2([a]), do: [a, ""]
  defp pad2([a, b]), do: [a, b]

  # -- Inserting ----------------------------------------------------------------

  @impl Belay.Storage
  def insert_jobs(_ref, [], _now), do: {:ok, []}

  def insert_jobs(ref, rows, _now) do
    {sql, params} = build_insert(rows)

    %{rows: returned, columns: columns} = q!(ref, sql, params)

    {:ok, decode_jobs(returned, columns)}
  end

  @insert_fields ~w(kind queue state input meta priority attempt max_attempts partition_key
                    ready_at workflow_id wf_name wf_deps wf_ignore cron_name cron_slot
                    unique_key unique_mode parent_id budget_usd_micros budget_tokens
                    spent_usd_micros spent_tokens errors cancel_requested inserted_at)a

  @doc false
  def build_insert(rows) do
    field_count = length(@insert_fields)

    placeholders =
      rows
      |> Enum.with_index()
      |> Enum.map_join(", ", fn {_row, i} ->
        cols = Enum.map_join(1..field_count, ", ", fn j -> "$#{i * field_count + j}" end)
        "(#{cols})"
      end)

    params =
      Enum.flat_map(rows, fn row ->
        Enum.map(@insert_fields, fn
          :errors -> row[:errors] || []
          field -> row[field]
        end)
      end)

    # Targetless DO NOTHING absorbs conflicts on any unique index: cron slot
    # dedup and unique-key dedup both land here; skipped rows aren't returned.
    sql = """
    INSERT INTO belay_jobs (#{Enum.map_join(@insert_fields, ", ", &to_string/1)})
    VALUES #{placeholders}
    ON CONFLICT DO NOTHING
    RETURNING *
    """

    {sql, params}
  end

  # -- Claiming -----------------------------------------------------------------

  @impl Belay.Storage
  def claim(ref, spec, demand, node_id, lease_ttl, now) do
    Postgrex.transaction(ref, fn conn ->
      if spec.global_limit || spec.rate || spec.partition do
        q!(conn, "SELECT pg_advisory_xact_lock(hashtext($1))", ["belay:" <> spec.queue])
      end

      now_unix = DateTime.to_unix(now)

      take =
        demand
        |> clamp_global(conn, spec, now)
        |> clamp_rate(conn, spec, now_unix)

      if take <= 0 do
        []
      else
        ids =
          case spec.partition do
            nil -> plain_candidate_ids(conn, spec.queue, take, now)
            partition -> partitioned_candidate_ids(conn, spec, partition, take, now)
          end

        claimed =
          if ids == [] do
            []
          else
            lease_until = DateTime.add(now, lease_ttl, :millisecond)

            %{rows: rows, columns: columns} =
              q!(
                conn,
                """
                UPDATE belay_jobs
                SET state = 'running', attempt = attempt + 1, lease_until = $2,
                    leased_by = $3, started_at = COALESCE(started_at, $4)
                WHERE id = ANY($1) AND state IN ('ready', 'awaiting')
                RETURNING *
                """,
                [ids, lease_until, node_id, now]
              )

            rows |> decode_jobs(columns) |> sort_like(ids)
          end

        debit_claim(conn, spec, now_unix, length(claimed))

        claimed
      end
    end)
    |> unwrap()
  end

  defp plain_candidate_ids(conn, queue, take, now) do
    %{rows: rows} =
      q!(
        conn,
        """
        SELECT id FROM belay_jobs
        WHERE queue = $1
          AND ((state = 'ready' AND (ready_at IS NULL OR ready_at <= $2))
            OR (state = 'awaiting' AND ready_at IS NOT NULL AND ready_at <= $2))
        ORDER BY priority ASC, ready_at ASC NULLS FIRST, id ASC
        LIMIT $3
        FOR UPDATE SKIP LOCKED
        """,
        [queue, now, take]
      )

    List.flatten(rows)
  end

  # Exact per-key selection: rank claimable jobs within each partition key and
  # admit ranks up to that key's remaining allowance (per-key limit minus its
  # live-leased count). Runs under the queue's advisory lock, so the two-step
  # select-then-update cannot race another claimer.
  defp partitioned_candidate_ids(conn, spec, {source, key}, take, now) do
    field = if source == :input, do: "input", else: "meta"
    per_key = spec.global_limit || spec.local_limit

    %{rows: rows} =
      q!(
        conn,
        """
        WITH running AS (
          SELECT COALESCE(#{field}->>$4, '') AS k, count(*) AS c
          FROM belay_jobs
          WHERE queue = $1 AND state = 'running' AND lease_until > $2
          GROUP BY 1
        ),
        ranked AS (
          SELECT id, priority, ready_at,
                 COALESCE(#{field}->>$4, '') AS k,
                 row_number() OVER (
                   PARTITION BY COALESCE(#{field}->>$4, '')
                   ORDER BY priority ASC, ready_at ASC NULLS FIRST, id ASC
                 ) AS rn
          FROM belay_jobs
          WHERE queue = $1
            AND ((state = 'ready' AND (ready_at IS NULL OR ready_at <= $2))
              OR (state = 'awaiting' AND ready_at IS NOT NULL AND ready_at <= $2))
        )
        SELECT r.id FROM ranked r
        LEFT JOIN running ON running.k = r.k
        WHERE r.rn <= GREATEST($5 - COALESCE(running.c, 0), 0)
        ORDER BY r.priority ASC, r.ready_at ASC NULLS FIRST, r.id ASC
        LIMIT $3
        """,
        [spec.queue, now, take, key, per_key]
      )

    List.flatten(rows)
  end

  defp clamp_global(demand, _conn, %{global_limit: nil}, _now), do: demand

  defp clamp_global(demand, conn, %{partition: nil, global_limit: limit} = spec, now) do
    %{rows: [[running]]} =
      q!(
        conn,
        """
        SELECT count(*) FROM belay_jobs
        WHERE queue = $1 AND state = 'running' AND lease_until > $2
        """,
        [spec.queue, now]
      )

    min(demand, max(limit - running, 0))
  end

  # With a partition, the global limit applies per key inside partition_take.
  defp clamp_global(demand, _conn, _spec, _now), do: demand

  defp clamp_rate(demand, _conn, %{rate: nil}, _now_unix), do: demand

  defp clamp_rate(demand, conn, %{rate: rate} = spec, now_unix) do
    bucket = Logic.rate_bucket(rate, spec.queue)
    win = Logic.window_start(now_unix, rate.period)

    %{rows: rows} =
      q!(
        conn,
        "SELECT window_start, count FROM belay_rate WHERE bucket = $1 AND window_start = ANY($2)",
        [bucket, [win - rate.period, win]]
      )

    counts = Map.new(rows, fn [w, c] -> {w, c} end)

    allowance =
      Logic.rate_allowance(
        Map.get(counts, win - rate.period, 0),
        Map.get(counts, win, 0),
        rate.allowed,
        rate.period,
        now_unix
      )

    min(demand, div(allowance, max(rate.estimate, 1)))
  end

  defp debit_claim(_conn, %{rate: nil}, _now_unix, _count), do: :ok
  defp debit_claim(_conn, _spec, _now_unix, 0), do: :ok

  defp debit_claim(conn, %{rate: rate} = spec, now_unix, count) do
    bucket = Logic.rate_bucket(rate, spec.queue)
    win = Logic.window_start(now_unix, rate.period)

    upsert_rate(conn, bucket, win, count * max(rate.estimate, 1))
  end

  defp upsert_rate(conn, bucket, win, amount) do
    q!(
      conn,
      """
      INSERT INTO belay_rate (bucket, window_start, count) VALUES ($1, $2, $3)
      ON CONFLICT (bucket, window_start) DO UPDATE SET count = belay_rate.count + EXCLUDED.count
      """,
      [bucket, win, amount]
    )

    :ok
  end

  # -- Leases -------------------------------------------------------------------

  @impl Belay.Storage
  def renew_leases(ref, ids, node_id, until) do
    %{rows: rows} =
      q!(
        ref,
        """
        UPDATE belay_jobs SET lease_until = $3
        WHERE id = ANY($1) AND state = 'running' AND leased_by = $2
        RETURNING id
        """,
        [ids, node_id, until]
      )

    {:ok, Enum.map(rows, fn [id] -> id end)}
  end

  @impl Belay.Storage
  def reclaim_expired(ref, now, backoff_fun) do
    Postgrex.transaction(ref, fn conn ->
      %{rows: rows, columns: columns} =
        q!(
          conn,
          """
          SELECT * FROM belay_jobs
          WHERE state = 'running' AND lease_until <= $1
          FOR UPDATE SKIP LOCKED
          """,
          [now]
        )

      error = %{"error" => "lease_expired", "at" => DateTime.to_iso8601(now)}

      rows
      |> decode_jobs(columns)
      |> Enum.reduce(%{retried: [], failed: []}, fn job, acc ->
        if job.attempt >= job.max_attempts do
          apply_and_settle(conn, job, {:failed, error}, now, fence: false)

          %{acc | failed: [job.id | acc.failed]}
        else
          apply_and_settle(conn, job, {:retry, error, backoff_fun.(job)}, now, fence: false)

          %{acc | retried: [job.id | acc.retried]}
        end
      end)
    end)
    |> unwrap()
  end

  # -- Acking -------------------------------------------------------------------

  @impl Belay.Storage
  def ack(ref, job, outcome, now) do
    Postgrex.transaction(ref, fn conn ->
      case apply_and_settle(conn, job, outcome, now, fence: true) do
        :stale -> Postgrex.rollback(conn, :stale)
        result -> result
      end
    end)
    |> case do
      {:ok, result} -> {:ok, result}
      {:error, :stale} -> {:error, :stale}
    end
  end

  # Applies the outcome to the row (optionally fenced on state+attempt), then
  # settles the workflow and notifies waiting parents — one transaction.
  defp apply_and_settle(conn, job, outcome, now, fence: fence?) do
    # cancel_requested survives non-terminal transitions: a cancel request
    # must not be lost because the worker crashed or the run retried — the
    # next execution's step boundary honors it (equivalence-test finding).
    updated = Logic.apply_outcome(job, outcome, now)

    # Close the await race: the scope advisory lock serializes parking against
    # signal delivery (which takes the same lock), so either the signal lands
    # first and this check flips the job to ready, or the park commits first
    # and the delivery's wake UPDATE finds it awaiting. No lost wake-ups.
    updated =
      with {:await, scope, name, _deadline} <- outcome do
        # Lock every scope this park can be woken by, not just the one it
        # parks on: a delivery to a secondary scope (the job's workflow, say)
        # takes only its own lock, so without this the park and the delivery
        # never serialize and the wake is lost. Sorted, so two concurrent
        # parks always acquire in the same order and cannot deadlock.
        scopes = Logic.await_scopes(job, scope)

        for s <- Enum.sort(scopes) do
          q!(conn, "SELECT pg_advisory_xact_lock(hashtext($1))", ["belay_sig:" <> s])
        end

        case q!(conn, "SELECT 1 FROM belay_signals WHERE scope = ANY($1) AND name = $2", [
               scopes,
               name
             ]) do
          %{rows: [_ | _]} ->
            %{updated | state: "ready", ready_at: now, await_scope: nil, await_name: nil}

          _ ->
            updated
        end
      else
        _ -> updated
      end

    fence_sql = if fence?, do: " AND state = 'running' AND attempt = $12", else: ""
    fence_params = if fence?, do: [job.attempt], else: []

    %{num_rows: num_rows} =
      q!(
        conn,
        """
        UPDATE belay_jobs
        SET state = $2, ready_at = $3, attempt = $4, lease_until = $5, leased_by = $6,
            await_scope = $7, await_name = $8, result = $9, errors = $10,
            finished_at = $11
        WHERE id = $1#{fence_sql}
        """,
        [
          job.id,
          updated.state,
          updated.ready_at,
          updated.attempt,
          updated.lease_until,
          updated.leased_by,
          updated.await_scope,
          updated.await_name,
          updated.result,
          updated.errors,
          updated.finished_at
        ] ++ fence_params
      )

    cond do
      num_rows == 0 ->
        :stale

      updated.state in @terminal ->
        {released, cancelled} =
          if updated.workflow_id do
            settle_workflow(conn, updated.workflow_id, now)
          else
            {[], []}
          end

        parent_woken =
          [updated | cancelled]
          |> Enum.flat_map(&notify_parent(conn, &1, now))

        %{job: updated, released: released ++ parent_woken, cancelled: cancelled}

      true ->
        %{job: updated, released: [], cancelled: []}
    end
  end

  defp settle_workflow(conn, workflow_id, now) do
    q!(conn, "SELECT pg_advisory_xact_lock(hashtext($1))", ["belay_wf:" <> workflow_id])

    %{rows: rows, columns: columns} =
      q!(conn, "SELECT * FROM belay_jobs WHERE workflow_id = $1", [workflow_id])

    {release_ids, cancel_ids} = rows |> decode_jobs(columns) |> Logic.settle()

    released =
      settle_update(
        conn,
        release_ids,
        "UPDATE belay_jobs SET state = 'ready', ready_at = $2 WHERE id = ANY($1) AND state = 'held' RETURNING *",
        now
      )

    cancelled =
      settle_update(
        conn,
        cancel_ids,
        "UPDATE belay_jobs SET state = 'cancelled', finished_at = $2 WHERE id = ANY($1) AND state = 'held' RETURNING *",
        now
      )

    {released, cancelled}
  end

  defp settle_update(_conn, [], _sql, _now), do: []

  defp settle_update(conn, ids, sql, now) do
    %{rows: rows, columns: columns} = q!(conn, sql, [ids, now])

    decode_jobs(rows, columns)
  end

  # Signal the parent on EVERY child completion — never on a sibling count.
  # Under READ COMMITTED, the last two children acking concurrently each see
  # the other as incomplete, so a count-gated signal can be skipped by both
  # (found by the chaos soak). Unconditional signalling is race-free: the
  # parent re-verifies its children on every wake and re-parks if needed,
  # and a wake UPDATE racing a concurrently-parking parent blocks on the row
  # lock and re-evaluates, so it cannot miss.
  defp notify_parent(_conn, %Job{parent_id: nil}, _now), do: []

  defp notify_parent(conn, %Job{parent_id: parent_id}, now) do
    do_put_signal(conn, "job:#{parent_id}", "$children", %{}, now)
  end

  # -- Reads & control ----------------------------------------------------------

  @impl Belay.Storage
  def get_job(ref, id) do
    case q!(ref, "SELECT * FROM belay_jobs WHERE id = $1", [id]) do
      %{rows: [row], columns: columns} -> {:ok, decode_job(row, columns)}
      _ -> :error
    end
  end

  @impl Belay.Storage
  def get_by_unique_key(ref, key) do
    case q!(
           ref,
           "SELECT * FROM belay_jobs WHERE unique_key = $1 ORDER BY id DESC LIMIT 1",
           [key]
         ) do
      %{rows: [row], columns: columns} -> {:ok, decode_job(row, columns)}
      _ -> :error
    end
  end

  @impl Belay.Storage
  def children(ref, parent_id) do
    %{rows: rows, columns: columns} =
      q!(ref, "SELECT * FROM belay_jobs WHERE parent_id = $1 ORDER BY id", [parent_id])

    {:ok, decode_jobs(rows, columns)}
  end

  @impl Belay.Storage
  def workflow_jobs(ref, workflow_id) do
    %{rows: rows, columns: columns} =
      q!(ref, "SELECT * FROM belay_jobs WHERE workflow_id = $1 ORDER BY id", [workflow_id])

    {:ok, decode_jobs(rows, columns)}
  end

  @impl Belay.Storage
  def queue_stats(ref) do
    # Spend sums ride the same single scan the counts already pay for —
    # the dashboard's spend KPI costs no extra query.
    %{rows: rows} =
      q!(
        ref,
        """
        SELECT queue, state, count(*),
               COALESCE(SUM(spent_usd_micros), 0)::bigint,
               COALESCE(SUM(spent_tokens), 0)::bigint
        FROM belay_jobs GROUP BY 1, 2 ORDER BY 1, 2
        """,
        []
      )

    {:ok,
     Enum.map(rows, fn [queue, state, count, usd, tokens] ->
       %{queue: queue, state: state, count: count, usd_micros: usd, tokens: tokens}
     end)}
  end

  @impl Belay.Storage
  def list_jobs(ref, filters) do
    {where, params} = build_filters(filters)
    limit = Map.get(filters, :limit, 50)

    %{rows: rows, columns: columns} =
      q!(
        ref,
        "SELECT * FROM belay_jobs #{where} ORDER BY id DESC LIMIT $#{length(params) + 1}",
        params ++ [limit]
      )

    {:ok, decode_jobs(rows, columns)}
  end

  defp build_filters(filters) do
    {clauses, params} =
      filters
      |> Map.drop([:limit])
      |> Enum.reduce({[], []}, fn filter, {clauses, params} ->
        i = length(params) + 1

        case filter do
          {:queue, v} ->
            {["queue = $#{i}" | clauses], params ++ [to_string(v)]}

          {:state, v} ->
            {["state = $#{i}" | clauses], params ++ [to_string(v)]}

          {:worker, v} ->
            kind = v |> to_string() |> String.replace_prefix("Elixir.", "")
            {["kind = $#{i}" | clauses], params ++ [kind]}

          {:workflow_id, v} ->
            {["workflow_id = $#{i}" | clauses], params ++ [v]}

          {:parent_id, v} ->
            {["parent_id = $#{i}" | clauses], params ++ [v]}

          {:before_id, v} ->
            {["id < $#{i}" | clauses], params ++ [v]}
        end
      end)

    case clauses do
      [] -> {"", params}
      clauses -> {"WHERE " <> Enum.join(clauses, " AND "), params}
    end
  end

  @impl Belay.Storage
  def retry(ref, id, now) do
    # Retry clears any pending cancel (the retry is the operator's later,
    # explicit intent — without this, a cooperatively-cancelled job could
    # never be retried) and re-holds workflow members instead of skipping
    # the dependency gate: the settle pass below releases them if deps are
    # satisfied or re-dooms them if a dep is still failed. All under the
    # workflow advisory lock, in one transaction, like every other settle.
    Postgrex.transaction(ref, fn conn ->
      %{rows: rows, columns: columns} = q!(conn, "SELECT * FROM belay_jobs WHERE id = $1", [id])

      case decode_jobs(rows, columns) do
        [] ->
          Postgrex.rollback(conn, :not_found)

        [%Job{state: s} = job] when s in ["failed", "cancelled"] ->
          if job.workflow_id do
            q!(conn, "SELECT pg_advisory_xact_lock(hashtext($1))", [
              "belay_wf:" <> job.workflow_id
            ])
          end

          target = if job.wf_deps in [nil, []], do: "ready", else: "held"

          q!(
            conn,
            """
            UPDATE belay_jobs
            SET state = $4, ready_at = $2, cancel_requested = false,
                max_attempts = GREATEST(max_attempts, attempt + 1),
                lease_until = NULL, leased_by = NULL, finished_at = NULL
            WHERE id = $1 AND state = ANY($3)
            """,
            [id, now, ~w(failed cancelled), target]
          )

          if job.workflow_id, do: settle_workflow(conn, job.workflow_id, now)

          %{rows: rows, columns: columns} =
            q!(conn, "SELECT * FROM belay_jobs WHERE id = $1", [id])

          [final] = decode_jobs(rows, columns)
          final

        [_] ->
          Postgrex.rollback(conn, :not_retryable)
      end
    end)
    |> case do
      {:ok, job} -> {:ok, job}
      {:error, reason} -> {:error, reason}
    end
  end

  @impl Belay.Storage
  def request_cancel(ref, id, now) do
    Postgrex.transaction(ref, fn conn ->
      case q!(conn, "SELECT * FROM belay_jobs WHERE id = $1 FOR UPDATE", [id]) do
        %{rows: []} ->
          %{status: :noop, cancelled: [], released: []}

        %{rows: [row], columns: columns} ->
          job = decode_job(row, columns)

          cond do
            job.state in @terminal ->
              %{status: :noop, cancelled: [], released: []}

            job.state == "running" ->
              q!(conn, "UPDATE belay_jobs SET cancel_requested = true WHERE id = $1", [id])

              %{status: :requested, cancelled: [], released: []}

            true ->
              %{released: released, cancelled: cancelled} =
                apply_and_settle(conn, job, {:cancelled, %{"reason" => "cancel"}}, now,
                  fence: false
                )

              %{status: :cancelled, cancelled: cancelled, released: released}
          end
      end
    end)
  end

  # -- Steps --------------------------------------------------------------------

  @impl Belay.Storage
  def get_step(ref, job_id, name) do
    case q!(ref, "SELECT value FROM belay_steps WHERE job_id = $1 AND name = $2", [job_id, name]) do
      %{rows: [[value]]} -> {:ok, value}
      _ -> :none
    end
  end

  @impl Belay.Storage
  def put_step(ref, job_id, name, bin, cost, now) do
    Postgrex.transaction(ref, fn conn ->
      q!(
        conn,
        """
        INSERT INTO belay_steps
          (job_id, seq, name, value, usd_micros, tokens, inserted_at, parent)
        VALUES ($1, (SELECT COALESCE(MAX(seq), 0) + 1 FROM belay_steps WHERE job_id = $1),
                $2, $3, $4, $5, $6, $7)
        ON CONFLICT (job_id, name) DO NOTHING
        """,
        [job_id, name, bin, cost[:usd_micros] || 0, cost[:tokens] || 0, now, cost[:parent]]
      )

      %{rows: [[usd, tokens]]} =
        q!(
          conn,
          """
          UPDATE belay_jobs
          SET spent_usd_micros = spent_usd_micros + $2, spent_tokens = spent_tokens + $3
          WHERE id = $1
          RETURNING spent_usd_micros, spent_tokens
          """,
          [job_id, cost[:usd_micros] || 0, cost[:tokens] || 0]
        )

      %{spent_usd_micros: usd, spent_tokens: tokens}
    end)
  end

  @doc false
  # Delete every step that has a still-present ancestor. Those rows are
  # unreachable: replay hits the ancestor's memo and never runs the body that
  # would request them (verify/nested_collapse). The recursive term computes
  # the whole descendant set BEFORE deleting, so removing a child cannot hide
  # its own children from the sweep.
  def collapse_steps(ref, job_id) do
    %{num_rows: n} =
      q!(
        ref,
        """
        WITH RECURSIVE descendants AS (
          SELECT name FROM belay_steps
          WHERE job_id = $1 AND parent IS NOT NULL
            AND parent IN (SELECT name FROM belay_steps WHERE job_id = $1)
          UNION
          SELECT s.name FROM belay_steps s
          JOIN descendants d ON s.parent = d.name
          WHERE s.job_id = $1
        )
        DELETE FROM belay_steps
        WHERE job_id = $1 AND name IN (SELECT name FROM descendants)
        """,
        [job_id]
      )

    {:ok, n}
  end

  @impl Belay.Storage
  def list_steps(ref, job_id) do
    %{rows: rows} =
      q!(
        ref,
        """
        SELECT seq, name, value, usd_micros, tokens, inserted_at, parent
        FROM belay_steps WHERE job_id = $1 ORDER BY seq, name
        """,
        [job_id]
      )

    steps =
      for [seq, name, value, usd, tokens, at, parent] <- rows do
        %{
          seq: seq,
          name: name,
          value: value,
          usd_micros: usd,
          tokens: tokens,
          inserted_at: at,
          parent: parent
        }
      end

    {:ok, steps}
  end

  # -- Events -------------------------------------------------------------------

  @impl Belay.Storage
  def append_event(ref, job_id, payload, now) do
    # `seq` is MAX+1 over a table keyed by (job_id, seq), so two writers for
    # the same job can read the same maximum and collide on insert. That
    # pairing is not hypothetical: a reclaimed job's zombie executor running
    # alongside the live attempt is exactly the at-least-once window the
    # engine documents, and the collision was raised *through* whichever
    # execution lost the race — failing a run that did nothing wrong.
    #
    # An advisory lock keyed on the job serializes only same-job emits, and
    # unlike retrying it is not probabilistic: it holds at any concurrency.
    Postgrex.transaction(ref, fn conn ->
      q!(conn, "SELECT pg_advisory_xact_lock(hashtext($1))", ["belay_evt:#{job_id}"])

      %{rows: [[seq]]} =
        q!(
          conn,
          """
          INSERT INTO belay_events (job_id, seq, payload, inserted_at)
          VALUES ($1, (SELECT COALESCE(MAX(seq), 0) + 1 FROM belay_events WHERE job_id = $1),
                  $2, $3)
          RETURNING seq
          """,
          [job_id, payload, now]
        )

      seq
    end)
  end

  @impl Belay.Storage
  def list_events(ref, job_id, after_seq) do
    %{rows: rows} =
      q!(
        ref,
        """
        SELECT seq, payload, inserted_at FROM belay_events
        WHERE job_id = $1 AND seq > $2 ORDER BY seq
        """,
        [job_id, after_seq]
      )

    {:ok, for([seq, payload, at] <- rows, do: %{seq: seq, payload: payload, inserted_at: at})}
  end

  # -- Signals ------------------------------------------------------------------

  @impl Belay.Storage
  def get_signal(ref, scopes, name) do
    # `scopes` is a priority list (custom, then job, then workflow). Without
    # the ORDER BY, a name present in more than one scope returned whichever
    # row the planner happened to reach first — non-deterministic across
    # plans and replicas, and divergent from the Memory adapter.
    case q!(
           ref,
           """
           SELECT payload FROM belay_signals
           WHERE scope = ANY($1::text[]) AND name = $2
           ORDER BY array_position($1::text[], scope)
           LIMIT 1
           """,
           [scopes, name]
         ) do
      %{rows: [[payload]]} -> {:ok, payload || %{}}
      _ -> :none
    end
  end

  @impl Belay.Storage
  def put_signal(ref, scope, name, payload, now) do
    Postgrex.transaction(ref, fn conn ->
      do_put_signal(conn, scope, name, payload, now)
    end)
  end

  defp do_put_signal(conn, scope, name, payload, now) do
    # Serialize against concurrently-parking awaiters (see apply_and_settle).
    q!(conn, "SELECT pg_advisory_xact_lock(hashtext($1))", ["belay_sig:" <> scope])

    q!(
      conn,
      """
      INSERT INTO belay_signals (scope, name, payload, inserted_at)
      VALUES ($1, $2, $3, $4)
      ON CONFLICT (scope, name) DO UPDATE SET payload = EXCLUDED.payload,
                                              inserted_at = EXCLUDED.inserted_at
      """,
      [scope, name, payload, now]
    )

    # The SQL twin of Logic.woken_by?/2: a parked job wakes on the scope it
    # parked on, on its own job scope, or on its workflow's scope — the same
    # set Runner.await/3 reads before parking.
    %{rows: rows, columns: columns} =
      q!(
        conn,
        """
        UPDATE belay_jobs
        SET state = 'ready', ready_at = $3, await_scope = NULL, await_name = NULL
        WHERE state = 'awaiting' AND await_name = $2
          AND (await_scope = $1
               OR $1 = 'job:' || id::text
               OR ($4::text IS NOT NULL AND workflow_id = $4))
        RETURNING *
        """,
        [scope, name, now, workflow_scope_id(scope)]
      )

    decode_jobs(rows, columns)
  end

  defp workflow_scope_id("wf:" <> id), do: id
  defp workflow_scope_id(_scope), do: nil

  @impl Belay.Storage
  def clear_signal(ref, scope, name) do
    q!(ref, "DELETE FROM belay_signals WHERE scope = $1 AND name = $2", [scope, name])

    :ok
  end

  # -- Maintenance --------------------------------------------------------------

  @impl Belay.Storage
  def prune_jobs(ref, state, now, keep, limit) do
    cutoff = DateTime.add(now, -keep, :second)

    Postgrex.transaction(ref, fn conn ->
      %{rows: rows} =
        q!(
          conn,
          """
          DELETE FROM belay_jobs
          WHERE id IN (
            SELECT id FROM belay_jobs
            WHERE state = $1 AND finished_at IS NOT NULL AND finished_at < $2
            LIMIT $3
          )
          RETURNING id
          """,
          [state, cutoff, limit]
        )

      ids = Enum.map(rows, fn [id] -> id end)

      unless ids == [] do
        q!(conn, "DELETE FROM belay_steps WHERE job_id = ANY($1)", [ids])
        q!(conn, "DELETE FROM belay_events WHERE job_id = ANY($1)", [ids])
      end

      length(ids)
    end)
  end

  @impl Belay.Storage
  def resettle_parents(ref, now) do
    %{rows: rows, columns: columns} =
      q!(
        ref,
        """
        UPDATE belay_jobs p
        SET state = 'ready', ready_at = $1, await_scope = NULL, await_name = NULL
        WHERE p.state = 'awaiting' AND p.await_name = '$children'
          AND EXISTS (SELECT 1 FROM belay_jobs c WHERE c.parent_id = p.id)
          AND NOT EXISTS (
            SELECT 1 FROM belay_jobs c
            WHERE c.parent_id = p.id AND c.state != ALL($2)
          )
        RETURNING *
        """,
        [now, @terminal]
      )

    {:ok, decode_jobs(rows, columns)}
  end

  @impl Belay.Storage
  def put_dynamic_queue(ref, name, opts, now) do
    q!(
      ref,
      """
      INSERT INTO belay_queues (name, opts, updated_at) VALUES ($1, $2, $3)
      ON CONFLICT (name) DO UPDATE SET opts = EXCLUDED.opts, updated_at = EXCLUDED.updated_at
      """,
      [name, opts, now]
    )

    :ok
  end

  @impl Belay.Storage
  def delete_dynamic_queue(ref, name) do
    q!(ref, "DELETE FROM belay_queues WHERE name = $1", [name])

    :ok
  end

  @impl Belay.Storage
  def list_dynamic_queues(ref) do
    %{rows: rows} = q!(ref, "SELECT name, opts FROM belay_queues ORDER BY name", [])

    {:ok, Enum.map(rows, fn [name, opts] -> {name, opts} end)}
  end

  @impl Belay.Storage
  def put_dynamic_cron(ref, entry, now) do
    q!(
      ref,
      """
      INSERT INTO belay_crons (name, expression, worker, input, opts, updated_at)
      VALUES ($1, $2, $3, $4, $5, $6)
      ON CONFLICT (name) DO UPDATE
        SET expression = EXCLUDED.expression, worker = EXCLUDED.worker,
            input = EXCLUDED.input, opts = EXCLUDED.opts,
            updated_at = EXCLUDED.updated_at
      """,
      [entry.name, entry.expression, entry.worker, entry.input, entry.opts, now]
    )

    :ok
  end

  @impl Belay.Storage
  def delete_dynamic_cron(ref, name) do
    q!(ref, "DELETE FROM belay_crons WHERE name = $1", [name])

    :ok
  end

  @impl Belay.Storage
  def set_cron_paused(ref, name, paused?) do
    q!(ref, "UPDATE belay_crons SET paused = $2 WHERE name = $1", [name, paused?])

    :ok
  end

  @impl Belay.Storage
  def list_dynamic_crons(ref) do
    %{rows: rows} =
      q!(
        ref,
        "SELECT name, expression, worker, input, opts, paused FROM belay_crons ORDER BY name",
        []
      )

    entries =
      for [name, expression, worker, input, opts, paused] <- rows do
        %{
          name: name,
          expression: expression,
          worker: worker,
          input: input,
          opts: opts,
          paused: paused
        }
      end

    {:ok, entries}
  end

  @impl Belay.Storage
  def prune_signals(ref, now, ttl) do
    q!(ref, "DELETE FROM belay_signals WHERE inserted_at < $1", [
      DateTime.add(now, -ttl, :second)
    ])

    :ok
  end

  @impl Belay.Storage
  def debit_rate(ref, bucket, period, amount, now) do
    win = Logic.window_start(DateTime.to_unix(now), period)

    upsert_rate(ref, bucket, win, amount)
  end

  @impl Belay.Storage
  def prune_rate(ref, before_unix) do
    q!(ref, "DELETE FROM belay_rate WHERE window_start < $1", [before_unix])

    :ok
  end

  # -- Decoding -----------------------------------------------------------------

  @doc false
  def decode_jobs(rows, columns), do: Enum.map(rows, &decode_job(&1, columns))

  defp decode_job(row, columns) do
    map =
      columns
      |> Enum.zip(row)
      |> Map.new(fn {col, val} -> {String.to_existing_atom(col), val} end)

    struct(Job, map)
  end

  defp sort_like(jobs, ids) do
    order = ids |> Enum.with_index() |> Map.new()

    Enum.sort_by(jobs, &order[&1.id])
  end

  defp unwrap({:ok, value}), do: {:ok, value}

  defp unwrap({:error, reason}),
    do: raise("belay postgres transaction failed: #{inspect(reason)}")

  defp q!(conn_or_ref, sql, params), do: Postgrex.query!(conn_or_ref, sql, params)

  # Ensure the column-name atoms exist for decode_job.
  for col <- @jobs_columns do
    _ = String.to_atom(col)
  end

  # -- Migrations & test helpers ------------------------------------------------

  @migrations [
    {1,
     """
     CREATE TABLE IF NOT EXISTS belay_jobs (
       id bigserial PRIMARY KEY,
       kind text NOT NULL,
       queue text NOT NULL,
       state text NOT NULL DEFAULT 'ready',
       input jsonb NOT NULL DEFAULT '{}',
       meta jsonb NOT NULL DEFAULT '{}',
       priority int NOT NULL DEFAULT 0,
       attempt int NOT NULL DEFAULT 0,
       max_attempts int NOT NULL DEFAULT 20,
       partition_key text,
       ready_at timestamptz,
       lease_until timestamptz,
       leased_by text,
       await_scope text,
       await_name text,
       workflow_id text,
       wf_name text,
       wf_deps text[] NOT NULL DEFAULT '{}',
       wf_ignore text[] NOT NULL DEFAULT '{}',
       cron_name text,
       cron_slot timestamptz,
       unique_key text,
       unique_mode text,
       parent_id bigint,
       budget_usd_micros bigint,
       budget_tokens bigint,
       spent_usd_micros bigint NOT NULL DEFAULT 0,
       spent_tokens bigint NOT NULL DEFAULT 0,
       result bytea,
       errors jsonb NOT NULL DEFAULT '[]',
       cancel_requested boolean NOT NULL DEFAULT false,
       inserted_at timestamptz NOT NULL,
       started_at timestamptz,
       finished_at timestamptz
     );
     CREATE INDEX IF NOT EXISTS belay_jobs_claim_idx
       ON belay_jobs (queue, priority, ready_at, id) WHERE state = 'ready';
     CREATE INDEX IF NOT EXISTS belay_jobs_await_due_idx
       ON belay_jobs (queue, ready_at) WHERE state = 'awaiting' AND ready_at IS NOT NULL;
     CREATE INDEX IF NOT EXISTS belay_jobs_await_wake_idx
       ON belay_jobs (await_scope, await_name) WHERE state = 'awaiting';
     CREATE INDEX IF NOT EXISTS belay_jobs_lease_idx
       ON belay_jobs (lease_until) WHERE state = 'running';
     CREATE INDEX IF NOT EXISTS belay_jobs_workflow_idx
       ON belay_jobs (workflow_id) WHERE workflow_id IS NOT NULL;
     CREATE INDEX IF NOT EXISTS belay_jobs_parent_idx
       ON belay_jobs (parent_id) WHERE parent_id IS NOT NULL;
     CREATE INDEX IF NOT EXISTS belay_jobs_prune_idx
       ON belay_jobs (state, finished_at) WHERE finished_at IS NOT NULL;
     CREATE UNIQUE INDEX IF NOT EXISTS belay_jobs_cron_slot_idx
       ON belay_jobs (cron_name, cron_slot) WHERE cron_name IS NOT NULL;
     CREATE UNIQUE INDEX IF NOT EXISTS belay_jobs_unique_incomplete_idx
       ON belay_jobs (unique_key)
       WHERE unique_key IS NOT NULL AND unique_mode = 'incomplete'
         AND state IN ('ready', 'running', 'awaiting', 'held', 'paused');
     CREATE UNIQUE INDEX IF NOT EXISTS belay_jobs_unique_window_idx
       ON belay_jobs (unique_key)
       WHERE unique_key IS NOT NULL AND unique_mode IN ('window', 'always');
     CREATE TABLE IF NOT EXISTS belay_steps (
       job_id bigint NOT NULL,
       seq int NOT NULL,
       name text NOT NULL,
       value bytea,
       usd_micros bigint NOT NULL DEFAULT 0,
       tokens bigint NOT NULL DEFAULT 0,
       inserted_at timestamptz,
       PRIMARY KEY (job_id, name)
     );
     CREATE TABLE IF NOT EXISTS belay_events (
       job_id bigint NOT NULL,
       seq int NOT NULL,
       payload jsonb,
       inserted_at timestamptz,
       PRIMARY KEY (job_id, seq)
     );
     CREATE TABLE IF NOT EXISTS belay_signals (
       scope text NOT NULL,
       name text NOT NULL,
       payload jsonb,
       inserted_at timestamptz,
       PRIMARY KEY (scope, name)
     );
     CREATE TABLE IF NOT EXISTS belay_rate (
       bucket text NOT NULL,
       window_start bigint NOT NULL,
       count int NOT NULL DEFAULT 0,
       PRIMARY KEY (bucket, window_start)
     );
     """},
    {2,
     """
     CREATE TABLE IF NOT EXISTS belay_queues (
       name text PRIMARY KEY,
       opts jsonb NOT NULL DEFAULT '{}',
       updated_at timestamptz
     );
     CREATE TABLE IF NOT EXISTS belay_crons (
       name text PRIMARY KEY,
       expression text NOT NULL,
       worker text NOT NULL,
       input jsonb NOT NULL DEFAULT '{}',
       opts jsonb NOT NULL DEFAULT '{}',
       paused boolean NOT NULL DEFAULT false,
       updated_at timestamptz
     );
     """},
    {3,
     """
     ALTER TABLE belay_meta
       ADD COLUMN IF NOT EXISTS contract_major int NOT NULL DEFAULT 1;
     """},
    {4,
     """
     ALTER TABLE belay_steps
       ADD COLUMN IF NOT EXISTS parent text;
     """}
  ]

  @doc """
  Create or update the schema (idempotent).

  Migrations are serialized with a transaction-scoped advisory lock, so
  multiple application nodes may run this concurrently during a deploy.
  """
  @spec migrate!(String.t()) :: :ok
  def migrate!(url) do
    with_conn(url, fn conn ->
      Postgrex.transaction(conn, fn tx ->
        q!(tx, "SELECT pg_advisory_xact_lock(hashtext($1))", ["belay:migrate"])
        q!(tx, "CREATE TABLE IF NOT EXISTS belay_meta (version int NOT NULL)", [])

        current =
          case q!(tx, "SELECT max(version) FROM belay_meta", []) do
            %{rows: [[nil]]} -> 0
            %{rows: [[version]]} -> version
          end

        for {version, ddl} <- @migrations, version > current do
          for statement <- String.split(ddl, ";", trim: true),
              String.trim(statement) != "" do
            q!(tx, statement, [])
          end

          q!(tx, "INSERT INTO belay_meta (version) VALUES ($1)", [version])
        end

        :ok
      end)
      |> unwrap()
    end)

    :ok
  end

  @doc "Create the database if missing (connects to the postgres db)."
  @spec ensure_database!(String.t()) :: :ok
  def ensure_database!(url) do
    opts = parse_url(url)
    database = opts[:database]

    unless database =~ ~r/^[a-zA-Z0-9_]+$/ do
      raise ArgumentError, "unsafe database name: #{inspect(database)}"
    end

    {:ok, conn} =
      opts
      |> Keyword.put(:database, "postgres")
      |> Keyword.put(:pool_size, 1)
      |> Postgrex.start_link()

    case Postgrex.query!(conn, "SELECT 1 FROM pg_database WHERE datname = $1", [database]) do
      %{rows: []} -> Postgrex.query!(conn, "CREATE DATABASE #{database}", [])
      _ -> :ok
    end

    GenServer.stop(conn)

    :ok
  end

  @doc "Drop and recreate the schema (tests only)."
  @spec reset!(String.t()) :: :ok
  def reset!(url) do
    with_conn(url, fn conn ->
      q!(
        conn,
        "DROP TABLE IF EXISTS belay_jobs, belay_steps, belay_events, belay_signals, belay_rate, belay_queues, belay_crons, belay_meta CASCADE",
        []
      )
    end)

    migrate!(url)
  end

  @doc "Truncate all Belay tables (tests)."
  @spec truncate!(GenServer.server()) :: :ok
  def truncate!(ref) do
    q!(
      ref,
      "TRUNCATE belay_jobs, belay_steps, belay_events, belay_signals, belay_rate, belay_queues, belay_crons RESTART IDENTITY",
      []
    )

    :ok
  end

  defp with_conn(url, fun) do
    {:ok, conn} =
      url
      |> parse_url()
      |> Keyword.put(:pool_size, 1)
      |> Keyword.put(:types, Belay.Storage.PostgresTypes)
      |> Postgrex.start_link()

    try do
      fun.(conn)
    after
      GenServer.stop(conn)
    end
  end
end
