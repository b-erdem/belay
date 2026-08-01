defmodule Belay.HardeningTest do
  # Regressions for the post-1.0 adversarial review. Grouped by the subsystem
  # each finding lives in; every test fails on the pre-fix code.
  use Belay.Test.Case, async: false

  alias Belay.{Config, Job, Runner}
  alias Belay.Test.{ChunkEcho, Echo, Keys, Secret}

  # A row whose `kind` names a module that does not exist — what a deploy that
  # renames or deletes a worker leaves behind, and what a foreign-SDK writer
  # can produce at any time.
  @ghost_kind "Belay.Test.DeletedWorkerXyz123"

  defp insert_ghost!(name, opts \\ []) do
    {mod, ref} = storage(name)
    now = Config.now(config(name))

    row =
      Job.new(Echo, %{}, [now: now] ++ opts, Echo.__belay_defaults__())
      |> Map.put(:kind, @ghost_kind)

    {:ok, [job]} = mod.insert_jobs(ref, [row], now)

    job
  end

  defp claim_one!(name, queue \\ :default) do
    {mod, ref} = storage(name)
    conf = config(name)
    spec = Config.queue_spec(conf, queue)

    {:ok, claimed} = mod.claim(ref, spec, 1, "n1", 10_000, Config.now(conf))

    claimed
  end

  # The exact closure Belay.Sweeper builds for reclaim_expired/3.
  defp sweeper_reclaim!(name) do
    {mod, ref} = storage(name)
    now = Config.now(config(name))

    mod.reclaim_expired(ref, now, fn job ->
      DateTime.add(now, Runner.backoff(job), :second)
    end)
  end

  describe "unresolvable worker modules (sweeper wedge)" do
    test "backoff/1 falls back to the default schedule instead of raising" do
      job = %Job{kind: @ghost_kind, attempt: 1}

      assert is_integer(Runner.backoff(job))
    end

    test "reclaiming an expired ghost job neither raises nor blocks other reclaims" do
      %{name: name, clock: clock} = start_belay!(lease_ttl: 10_000)

      ghost = insert_ghost!(name)
      {:ok, normal} = Belay.insert(name, Echo.new(%{"n" => 1}))

      assert length(claim_one!(name)) + length(claim_one!(name)) == 2

      advance(clock, 11)

      # Pre-fix this raised out of the reclaim transaction, rolling back every
      # job in the pass and skipping the rest of the sweep forever after.
      assert {:ok, %{retried: retried}} = sweeper_reclaim!(name)

      assert ghost.id in retried, "the ghost job itself must be reclaimed"
      assert normal.id in retried, "a healthy job must not be held hostage by it"

      assert job!(name, normal.id).state == "ready"
    end

    test "the storage process survives a ghost reclaim with its state intact" do
      %{name: name, clock: clock} = start_belay!(lease_ttl: 10_000)

      {_mod, ref} = storage(name)
      insert_ghost!(name)
      {:ok, normal} = Belay.insert(name, Echo.new(%{}))

      claim_one!(name)
      claim_one!(name)
      advance(clock, 11)

      # The Memory adapter is a GenServer holding every job: a raise inside
      # handle_call took the process — and all durable state — down with it.
      if is_pid(ref), do: assert(Process.alive?(ref))
      sweeper_reclaim!(name)
      if is_pid(ref), do: assert(Process.alive?(ref))

      assert job!(name, normal.id).state == "ready"
    end

    test "executing a ghost job journals the real error and retries to failure" do
      %{name: name, clock: clock} = start_belay!()

      ghost = insert_ghost!(name, max_attempts: 2)

      # retry_or_fail -> backoff/1 runs inside execute/2's own catch handler:
      # a raise there killed the executor with no ack at all.
      assert %{ready: 1} = Testing.drain(name, :default)

      job = job!(name, ghost.id)
      assert job.state == "ready"
      assert [%{"error" => error} | _] = job.errors
      assert error =~ "unknown worker module"
      assert error =~ @ghost_kind

      advance(clock, 600)
      assert %{failed: 1} = Testing.drain(name, :default)
      assert job!(name, ghost.id).state == "failed"
    end
  end

  describe "input decryption failures" do
    test "a wrong key fails the job with the real error, not an opaque lease expiry" do
      %{name: name} = start_belay!(encryption: [key: {Keys, :test_key, []}])

      {:ok, _} = Belay.insert(name, Secret.new(%{"ssn" => "123-45-6789"}))

      # Claim it the way a producer would, then execute under a config whose
      # key has rotated — what every in-flight job sees during a key rotation.
      [claimed] = claim_one!(name)
      rotated = %{config(name) | encryption: {Keys, :other_key, []}}

      # Pre-fix the raise escaped execute/2 entirely: no ack, no telemetry,
      # the row left leased until the sweeper reclaimed it as "lease_expired".
      assert {:ok, acked, _released} = Runner.execute(rotated, claimed)

      assert acked.state == "failed"
      assert [%{"error" => error} | _] = acked.errors
      assert error =~ "decryption failed"
      refute error =~ "lease_expired"
    end

    test "one undecryptable job does not take down its whole chunk" do
      %{name: name} = start_belay!(queues: [default: [limit: 5, manual: true]])

      {:ok, ok_job} = Belay.insert(name, ChunkEcho.new(%{"n" => 2}))

      # A row that claims to be encrypted but has no key configured on the
      # instance: decrypt_input/2 raises for it and only it.
      {mod, ref} = storage(name)
      now = Config.now(config(name))

      row =
        Job.new(ChunkEcho, %{}, [now: now], ChunkEcho.__belay_defaults__())
        |> Map.put(:input, %{"$enc" => Base.encode64(:binary.copy(<<0>>, 40))})

      {:ok, [bad]} = mod.insert_jobs(ref, [row], now)

      Testing.drain(name, :default)

      assert job!(name, ok_job.id).state == "succeeded",
             "a healthy chunk member must still complete"

      bad_job = job!(name, bad.id)
      assert bad_job.state in ~w(ready failed)
      assert [%{"error" => error} | _] = bad_job.errors
      assert error =~ "encryption key" or error =~ "decryption failed"
    end
  end

  describe "option validation errors" do
    test "a bad unique :within says which option is wrong" do
      %{name: name} = start_belay!()

      for bad <- [0, -5, "60", 1.5] do
        assert_raise ArgumentError, ~r/unique :within must be a positive/, fn ->
          Belay.insert(name, Echo.new(%{}, unique: [key: "k", within: bad]))
        end
      end

      # The valid shapes still work.
      assert {:ok, _} = Belay.insert(name, Echo.new(%{}, unique: [key: "a", within: 60]))
      assert {:ok, _} = Belay.insert(name, Echo.new(%{}, unique: [key: "b", scope: :always]))
      assert {:ok, _} = Belay.insert(name, Echo.new(%{}, unique: "c"))
    end

    test "a bad encryption key reports the value instead of a protocol crash" do
      # to_string/1 on any of these raises Protocol.UndefinedError, which hid
      # the real problem behind an unrelated error.
      for bad <- [{Keys, :tuple_key, []}, {Keys, :nil_key, []}, {Keys, :map_key, []}] do
        config = %Belay.Config{encryption: bad}

        assert_raise ArgumentError, ~r/encryption key must be a 32-byte binary/, fn ->
          Config.encryption_key(config)
        end
      end

      # A binary of the wrong length still reports its length.
      config = %Belay.Config{encryption: {Keys, :short_key, []}}

      assert_raise ArgumentError, ~r/got 5 bytes/, fn -> Config.encryption_key(config) end
    end
  end

  describe "shutdown grace" do
    test "a running job finishes instead of being killed mid-step" do
      %{name: name} =
        start_belay!(
          sim_clock: false,
          queues: [slow: [limit: 1]],
          shutdown_grace: 5_000
        )

      {:ok, _job} = Belay.insert(name, Belay.Test.SlowFinish.new(%{"ms" => 400}))

      wait_until(fn -> Events.count(:slow_started) == 1 end)

      # Deploy-time shutdown while the job is mid-run. Pre-fix the executor
      # was killed with no ack: the row stayed "running" under a lease until
      # it expired, was reclaimed as "lease_expired", and burned an attempt.
      #
      # The instance (and, on the Memory adapter, its storage) is gone once
      # this returns, so the completion event is the observable: reaching it
      # means the worker ran to its end and acked while storage was still up.
      stop_supervised!({Belay, name})

      assert Events.count(:slow_finished) == 1, "the job must be allowed to finish"
    end

    test "the grace is a ceiling, not a floor" do
      %{name: name} =
        start_belay!(sim_clock: false, queues: [slow: [limit: 1]], shutdown_grace: 10_000)

      {:ok, _} = Belay.insert(name, Belay.Test.SlowFinish.new(%{"ms" => 50}))

      wait_until(fn -> Events.count(:slow_finished) == 1 end)

      elapsed =
        :timer.tc(fn -> stop_supervised!({Belay, name}) end)
        |> elem(0)
        |> div(1_000)

      assert elapsed < 2_000, "shutdown must not wait out the grace when nothing is running"
    end
  end

  describe "workflow insert completeness" do
    test "a member deduped away by a unique key is reported, not silently dropped" do
      %{name: name} = start_belay!()

      # An unrelated job already holds the key the workflow member wants.
      {:ok, _holder} = Belay.insert(name, Echo.new(%{"n" => 1}, unique: "shared-key"))

      # Pre-fix: {:ok, jobs} came back missing "second", its dependent sat
      # held forever, and status/2 never reported done.
      assert_raise ArgumentError, ~r/unique: key collided/, fn ->
        Belay.Workflow.new()
        |> Belay.Workflow.add(:first, Echo.new(%{}))
        |> Belay.Workflow.add(:second, Echo.new(%{"n" => 2}, unique: "shared-key"),
          deps: [:first]
        )
        |> Belay.Workflow.add(:third, Echo.new(%{}), deps: [:second])
        |> Belay.Workflow.insert(name)
      end
    end

    test "an ordinary workflow still inserts every member" do
      %{name: name} = start_belay!()

      {:ok, jobs} =
        Belay.Workflow.new()
        |> Belay.Workflow.add(:a, Echo.new(%{}))
        |> Belay.Workflow.add(:b, Echo.new(%{}), deps: [:a])
        |> Belay.Workflow.insert(name)

      assert Map.keys(jobs) |> Enum.sort() == ["a", "b"]
    end
  end

  describe "concurrent executors" do
    test "a duplicate local job id does not mark the live executor as lost" do
      # Two pids registered for job 7 (a zombie plus the fresh attempt), one
      # renewed row. Pre-fix `[7, 7] -- [7]` left [7] and killed both.
      assert Belay.LeaseKeeper.lost_ids([7, 7], [7]) == []
      assert Belay.LeaseKeeper.lost_ids([7, 7, 9], [7]) == [9]
      assert Belay.LeaseKeeper.lost_ids([7, 9], [7, 9]) == []
      assert Belay.LeaseKeeper.lost_ids([7], []) == [7]
    end

    test "concurrent emits on one job all get distinct sequence numbers" do
      %{name: name} = start_belay!()

      {:ok, job} = Belay.insert(name, Echo.new(%{}))
      {mod, ref} = storage(name)
      now = Config.now(config(name))

      # A zombie executor emitting alongside the live attempt: pre-fix both
      # could read the same MAX(seq) and the loser's unique_violation was
      # raised through whichever attempt happened to lose.
      results =
        1..12
        |> Task.async_stream(
          fn n -> mod.append_event(ref, job.id, %{"n" => n}, now) end,
          max_concurrency: 12,
          ordered: false
        )
        |> Enum.map(fn {:ok, result} -> result end)

      seqs = for {:ok, seq} <- results, do: seq

      assert length(seqs) == 12, "every emit must succeed"
      assert length(Enum.uniq(seqs)) == 12, "sequence numbers must not collide"

      {:ok, events} = mod.list_events(ref, job.id, 0)
      assert length(events) == 12
    end
  end

  describe "transactional insert dedupe" do
    @describetag :postgres_only

    setup do
      if Application.get_env(:belay, :test_storage) != :postgres do
        :ok
      end

      :ok
    end

    test "a window-key insert that dedupes across a boundary still returns the holder" do
      if Application.get_env(:belay, :test_storage) == :postgres do
        start = ~U[2026-01-05 00:00:59.000000Z]

        {:ok, clock} = Belay.Test.StepClock.start_link(start, after_reads: 0, jump: 0)

        %{name: name} =
          start_belay!(sim_clock: false, clock: {Belay.Test.StepClock, clock})

        opts = [unique: [key: "boundary", within: 60]]

        {:ok, first} = Belay.insert(name, Echo.new(%{"n" => 1}, opts))

        {_mod, ref} = storage(name)

        # Re-arm so the jump lands between Txn.insert's two clock reads —
        # the one that builds the inserted row, and the one the pre-fix code
        # used to rebuild it for the dedupe lookup — whatever reads the setup
        # above happened to consume.
        Belay.Test.StepClock.arm(clock, start, after_reads: 1, jump: 61)

        # Pre-fix: the rebuilt key named a different bucket, the lookup found
        # nothing, and the match failed inside the caller's transaction.
        {:ok, result} =
          Postgrex.transaction(ref, fn conn ->
            Belay.Txn.insert(conn, name, Echo.new(%{"n" => 2}, opts))
          end)

        assert {:ok, existing} = result
        assert existing.id == first.id
        assert existing.duplicate?
      end
    end

    test "a cron-slot dedupe with no unique key returns the holder" do
      if Application.get_env(:belay, :test_storage) == :postgres do
        %{name: name} = start_belay!()

        now = Config.now(config(name))
        slot = %{cron_name: "digest", cron_slot: now}

        {mod, ref} = storage(name)

        row =
          Job.new(Echo, %{}, [now: now], Echo.__belay_defaults__())
          |> Map.merge(slot)

        {:ok, [first]} = mod.insert_jobs(ref, [row], now)

        # unique_key is NULL here, so the pre-fix lookup compared against NULL,
        # matched nothing, and raised a MatchError in the caller's transaction.
        {:ok, result} =
          Postgrex.transaction(ref, fn conn ->
            Belay.Txn.insert(
              conn,
              name,
              Echo.new(%{}, cron_name: "digest", cron_slot: now)
            )
          end)

        assert {:ok, existing} = result
        assert existing.id == first.id
        assert existing.duplicate?
      end
    end
  end

  describe "dynamic queues and crons" do
    test "a dynamic manual queue gets no producer" do
      # A live (non-manual) static queue, so the sync loop is actually running.
      %{name: name} = start_belay!(queues: [default: [limit: 2]], dynamic_sync: 50)

      Belay.Queues.put(name, :review, limit: 5, manual: true)

      {:ok, job} = Belay.insert(name, Echo.new(%{"n" => 1}, queue: :review))

      # Give the reconciler several cycles to (incorrectly) start a producer.
      Process.sleep(300)

      assert job!(name, job.id).state == "ready",
             "a manual queue must not be claimed automatically"

      # And it is still drainable on demand, which is the point of manual.
      assert %{succeeded: 1} = Testing.drain(name, :review)
    end

    # Guard, not a reproduction: the override path already happened to leave
    # no producer before the fix. It is pinned so the filter added to sync/1
    # keeps covering the merged case as well as the purely-dynamic one.
    test "a dynamic manual entry over a static queue leaves no producer" do
      %{name: name} = start_belay!(queues: [live: [limit: 2]], dynamic_sync: 50)

      Belay.Queues.put(name, :live, limit: 2, manual: true)
      Process.sleep(300)

      {:ok, job} = Belay.insert(name, Echo.new(%{}, queue: :live))
      Process.sleep(300)

      assert job!(name, job.id).state == "ready"
    end

    test "cron options that are keyword lists round-trip on both adapters" do
      %{name: name} = start_belay!()

      # Pre-fix these raised Protocol.UndefinedError inside Jason on Postgres
      # while working fine on Memory.
      assert :ok =
               Belay.Crons.put(name, "digest", "0 8 * * *", Echo,
                 input: %{"edition" => "morning"},
                 budget: [usd: 1.5],
                 unique: [key: "digest", within: 3600],
                 queue: :default
               )

      assert [entry] = Belay.Crons.list(name)
      opts = Belay.Queues.decode_opts(entry.opts)

      assert opts[:budget] == [usd: 1.5]
      assert opts[:unique] == [key: "digest", within: 3600]
    end

    test "atoms nested in cron options keep their type" do
      %{name: name} = start_belay!()

      assert :ok =
               Belay.Crons.put(name, "spawner", "* * * * *", Echo,
                 unique: [key: "once", scope: :always]
               )

      [entry] = Belay.Crons.list(name)
      opts = Belay.Queues.decode_opts(entry.opts)

      # Decoded as the string "always" this silently degrades to the
      # "incomplete" uniqueness mode.
      assert opts[:unique] == [key: "once", scope: :always]
    end

    test "queue options stored by earlier versions still decode" do
      %{name: name} = start_belay!()

      Belay.Queues.put(name, :imports,
        limit: [min: 1, max: 4],
        rate: [allowed: 100, period: 60],
        partition: {:input, "tenant"},
        global_limit: 3
      )

      assert [{"imports", opts}] = Belay.Queues.list(name)

      assert opts[:limit] == [max: 4, min: 1] or opts[:limit] == [min: 1, max: 4]
      assert opts[:rate][:allowed] == 100
      assert opts[:partition] == {:input, "tenant"}
      assert opts[:global_limit] == 3
    end

    test "a non-worker cron module is rejected instead of wedging every tick" do
      %{name: name} = start_belay!()

      assert_raise ArgumentError, ~r/not a Belay worker/, fn ->
        Belay.Crons.put(name, "oops", "* * * * *", Enum)
      end

      # And a row that slipped in some other way is skipped, not fatal: the
      # remaining crons must still fire.
      {storage, ref} = storage(name)

      :ok =
        storage.put_dynamic_cron(
          ref,
          %{name: "ghost", expression: "* * * * *", worker: "Enum", input: %{}, opts: %{}},
          Belay.Config.now(config(name))
        )

      Belay.Crons.put(name, "good", "* * * * *", Echo)

      entries = Belay.Crons.schedule_entries(config(name))

      assert Enum.map(entries, & &1.name) == ["good"]
    end
  end

  describe "dashboard host checking" do
    defp start_dash!(name, opts) do
      {:ok, dash} =
        Belay.Dashboard.start_link([belay: name, port: 0] ++ opts)

      on_exit(fn -> if Process.alive?(dash), do: GenServer.stop(dash) end)

      Belay.Dashboard.port(dash)
    end

    # Connects to loopback while presenting whatever Host header we like —
    # exactly the shape of a DNS-rebinding request, where the browser has
    # resolved an attacker-controlled name to 127.0.0.1.
    defp raw_request(port, method, target, host, headers \\ [], body \\ "") do
      {:ok, socket} = :gen_tcp.connect(~c"127.0.0.1", port, [:binary, active: false])

      :ok =
        :gen_tcp.send(socket, [
          "#{method} #{target} HTTP/1.1\r\n",
          "host: #{host}\r\n",
          Enum.map(headers, fn {k, v} -> "#{k}: #{v}\r\n" end),
          "content-length: #{byte_size(body)}\r\n\r\n",
          body
        ])

      response = read_to_close(socket, [])
      :gen_tcp.close(socket)

      [head, body] = String.split(response, "\r\n\r\n", parts: 2)
      ["HTTP/1.1", status | _] = head |> String.split("\r\n") |> hd() |> String.split(" ")

      {String.to_integer(status), body}
    end

    defp read_to_close(socket, acc) do
      case :gen_tcp.recv(socket, 0, 5_000) do
        {:ok, chunk} -> read_to_close(socket, [acc | chunk])
        {:error, :closed} -> IO.iodata_to_binary(acc)
      end
    end

    test "a rebinding Host is refused, and leaks no job data" do
      %{name: name} = start_belay!()
      {:ok, _} = Belay.insert(name, Echo.new(%{"ssn" => "123-45-6789"}))

      port = start_dash!(name, [])

      {status, body} =
        raw_request(port, "GET", "/api/jobs?limit=100", "evil.test:#{port}", [
          {"origin", "http://evil.test:#{port}"}
        ])

      assert status == 403
      refute body =~ "123-45-6789"
    end

    test "the loopback names still work" do
      %{name: name} = start_belay!()
      port = start_dash!(name, [])

      for host <- ["localhost:#{port}", "127.0.0.1:#{port}", "LOCALHOST", "[::1]:#{port}"] do
        assert {200, _} = raw_request(port, "GET", "/api/overview", host)
      end
    end

    test "an explicit allowlist admits exactly those names" do
      %{name: name} = start_belay!()
      port = start_dash!(name, allowed_hosts: ["belay.internal"])

      assert {200, _} = raw_request(port, "GET", "/api/overview", "belay.internal")
      assert {200, _} = raw_request(port, "GET", "/api/overview", "belay.internal:#{port}")
      assert {403, _} = raw_request(port, "GET", "/api/overview", "localhost:#{port}")
    end

    test "allowed_hosts: :any keeps proxied deployments working" do
      %{name: name} = start_belay!()
      port = start_dash!(name, allowed_hosts: :any)

      assert {200, _} = raw_request(port, "GET", "/api/overview", "anything.example")
    end

    test "a non-loopback bind defaults to :any, so proxies are unaffected" do
      %{name: name} = start_belay!()
      port = start_dash!(name, bind: {0, 0, 0, 0})

      assert {200, _} = raw_request(port, "GET", "/api/overview", "proxy.example")
    end
  end

  describe "dashboard error and parameter handling" do
    test "a 500 does not echo the internal exception message" do
      %{name: name} = start_belay!()

      port =
        start_dash!(name,
          authorizer: fn _tool, _args -> raise "internal detail: table belay_x" end
        )

      {status, body} =
        raw_request(
          port,
          "POST",
          "/api/jobs/1/retry",
          "localhost:#{port}",
          [
            {"content-type", "application/json"}
          ],
          "{}"
        )

      assert status == 500
      refute body =~ "internal detail"
      refute body =~ "belay_x"
      assert body =~ "internal error"
    end

    test "malformed numeric parameters are client errors, not internal ones" do
      %{name: name} = start_belay!()
      port = start_dash!(name, [])

      # Pre-fix these raised out of String.to_integer into the 500 handler,
      # which then echoed the exception text back to the caller.
      assert {400, _} = raw_request(port, "GET", "/api/jobs?limit=abc", "localhost:#{port}")
      assert {400, _} = raw_request(port, "GET", "/api/jobs/notanumber", "localhost:#{port}")
    end

    test "an out-of-range limit is refused, not silently clamped" do
      %{name: name} = start_belay!()

      for n <- 1..12, do: {:ok, _} = Belay.insert(name, Echo.new(%{"n" => n}))

      port = start_dash!(name, [])

      # Quietly returning 500 rows to a caller that asked for more would be a
      # data-loss bug in whatever is reading this endpoint, so it is an error.
      assert {400, body} =
               raw_request(port, "GET", "/api/jobs?limit=100000000", "localhost:#{port}")

      assert Jason.decode!(body)["error"] =~ "between 1 and"

      # A negative limit is a SQL error on Postgres, so pre-fix this was a 500
      # that echoed the database's own message back to the caller.
      assert {400, _} = raw_request(port, "GET", "/api/jobs?limit=-5", "localhost:#{port}")

      # In-range limits are untouched.
      assert {200, body} = raw_request(port, "GET", "/api/jobs?limit=5", "localhost:#{port}")
      assert length(Jason.decode!(body)["jobs"]) == 5
    end

    test "a rejected host says how to allow it" do
      %{name: name} = start_belay!()
      port = start_dash!(name, [])

      assert {403, body} = raw_request(port, "GET", "/api/overview", "belay.local:#{port}")
      assert Jason.decode!(body)["detail"] =~ "allowed_hosts"
    end
  end

  describe "MCP input handling" do
    defp mcp_call(name, tool, args, opts \\ []) do
      request = %{
        "jsonrpc" => "2.0",
        "id" => 1,
        "method" => "tools/call",
        "params" => %{"name" => tool, "arguments" => args}
      }

      %{"result" => result} = Belay.MCP.handle_request(request, storage(name), opts)

      case result do
        %{"isError" => true, "content" => [%{"text" => text}]} -> {:error, text}
        %{"content" => [%{"text" => text}]} -> {:ok, Jason.decode!(text)}
      end
    end

    test "a type-mismatched argument answers with isError instead of killing the server" do
      %{name: name} = start_belay!()

      # The shapes LLM clients actually send for an integer field. Pre-fix each
      # of these raised out of the serve loop and closed the client's session.
      for bad <- ["42", 42.0, nil, %{}, [1]] do
        assert {:error, message} = mcp_call(name, "get_job", %{"id" => bad})
        assert message =~ "must be an integer", "id: #{inspect(bad)} -> #{message}"
      end
    end

    test "missing required arguments report what is missing" do
      %{name: name} = start_belay!()

      assert {:error, message} = mcp_call(name, "get_job", %{})
      assert message =~ "missing required argument"
      assert message =~ "id"
    end

    test "a bad state filter is rejected against the declared enum" do
      %{name: name} = start_belay!()

      assert {:error, message} = mcp_call(name, "list_jobs", %{"state" => "bogus"})
      assert message =~ "must be one of"

      assert {:error, message} = mcp_call(name, "list_jobs", %{"queue" => 7})
      assert message =~ "must be a string"
    end

    test "list_jobs clamps its limit instead of passing it through" do
      %{name: name} = start_belay!()

      {:ok, _} = Belay.insert(name, Echo.new(%{}))

      # Negative is a SQL error; unbounded materializes the whole table.
      assert {:ok, jobs} = mcp_call(name, "list_jobs", %{"limit" => -1})
      assert is_list(jobs)

      assert {:ok, jobs} = mcp_call(name, "list_jobs", %{"limit" => 10_000_000})
      assert is_list(jobs)
    end

    test "an authorizer that raises becomes an isError, not a dead transport" do
      %{name: name} = start_belay!()

      boom = fn _tool, _args -> raise "authorizer exploded" end

      assert {:error, message} =
               mcp_call(name, "cancel_job", %{"id" => 1}, authorizer: boom)

      assert message =~ "authorizer exploded"
    end

    test "the advertised schema is the schema that is enforced" do
      %{name: name} = start_belay!()

      %{"result" => %{"tools" => tools}} =
        Belay.MCP.handle_request(
          %{"jsonrpc" => "2.0", "id" => 1, "method" => "tools/list"},
          storage(name)
        )

      get_job = Enum.find(tools, &(&1["name"] == "get_job"))

      assert get_job["inputSchema"]["required"] == ["id"]
      assert get_job["inputSchema"]["properties"]["id"]["type"] == "integer"

      # And that declaration is load-bearing, not decorative.
      assert {:error, _} = mcp_call(name, "get_job", %{"id" => "1"})
    end
  end

  describe "signal scopes" do
    test "a wf-scoped signal wakes a workflow job that is already parked" do
      %{name: name} = start_belay!()

      {:ok, jobs} =
        Belay.Workflow.new()
        |> Belay.Workflow.add(:wait, Belay.Test.Awaiter.new(%{}))
        |> Belay.Workflow.insert(name)

      job = jobs["wait"]

      assert %{awaiting: 1} = Testing.drain(name, :default)
      assert job!(name, job.id).state == "awaiting"

      # Releasing a whole workflow at once. Pre-fix this woke nothing: the job
      # parked on "job:<id>" and delivery only matched the parked scope, so a
      # deadline-free await slept forever.
      Belay.signal(name, "wf:#{job.workflow_id}", :approval, %{"approved" => true})

      assert job!(name, job.id).state == "ready"
      assert %{succeeded: 1} = Testing.drain(name, :default)
      assert {:ok, %{"approved" => true}} = Belay.await_result(name, job.id, 500)
    end

    test "a job-scoped signal wakes a job parked on a custom scope" do
      %{name: name} = start_belay!()

      {:ok, job} =
        Belay.insert(name, Belay.Test.ScopedAwaiter.new(%{"scope" => "customer:42"}))

      assert %{awaiting: 1} = Testing.drain(name, :default)
      assert job!(name, job.id).await_scope == "customer:42"

      Belay.signal_job(name, job.id, :approval, %{"via" => "job"})

      assert job!(name, job.id).state == "ready"
      assert %{succeeded: 1} = Testing.drain(name, :default)
      assert {:ok, %{"via" => "job"}} = Belay.await_result(name, job.id, 500)
    end

    test "scope priority is deterministic when a name exists in several scopes" do
      %{name: name} = start_belay!()

      # "zone:" deliberately sorts *after* "job:", so an unordered LIMIT 1
      # over the (scope, name) index yields the job-scoped row first and the
      # priority list is the only thing that can produce the right answer.
      {:ok, job} = Belay.insert(name, Belay.Test.ScopedAwaiter.new(%{"scope" => "zone:42"}))

      # Both scopes carry :approval. The custom scope is first in the read
      # list, so it must win — on both adapters, every time.
      Belay.signal_job(name, job.id, :approval, %{"from" => "job"})
      Belay.signal(name, "zone:42", :approval, %{"from" => "custom"})

      assert %{succeeded: 1} = Testing.drain(name, :default)
      assert {:ok, %{"from" => "custom"}} = Belay.await_result(name, job.id, 500)
    end
  end

  describe "await field lifecycle" do
    test "a terminal row keeps no await fields" do
      %{name: name, clock: clock} = start_belay!()

      {:ok, job} = Belay.insert(name, Belay.Test.Awaiter.new(%{"timeout" => 60}))

      assert %{awaiting: 1} = Testing.drain(name, :default)

      # Wake by deadline rather than by signal: the signal path already
      # cleared these, the timeout path did not.
      advance(clock, 61)
      assert %{succeeded: 1} = Testing.drain(name, :default)

      done = job!(name, job.id)

      assert done.state == "succeeded"
      assert done.await_scope == nil, "a finished job must not advertise a live await"
      assert done.await_name == nil
    end

    test "after a timeout is retried, the next attempt parks again" do
      %{name: name, clock: clock} = start_belay!()

      {:ok, job} = Belay.insert(name, Belay.Test.AwaitRetry.new(%{}))

      assert %{awaiting: 1} = Testing.drain(name, :default)

      advance(clock, 61)
      assert %{ready: 1} = Testing.drain(name, :default)
      assert Events.count({:timed_out, 1}) == 1

      # Pre-fix the stale await_name plus a past ready_at made every later
      # attempt return {:error, :timeout} instantly, burning max_attempts
      # without ever parking again.
      advance(clock, 2)

      assert %{awaiting: 1} = Testing.drain(name, :default),
             "the retry must park on the signal again, not time out instantly"

      parked = job!(name, job.id)
      assert parked.state == "awaiting"
      assert parked.await_name == "approval"
      assert Events.count({:timed_out, 2}) == 0

      Belay.signal_job(name, job.id, :approval, %{"approved" => true})
      assert %{succeeded: 1} = Testing.drain(name, :default)
    end
  end

  describe "job result size" do
    test "an oversized result is rejected when max_result_bytes is set" do
      %{name: name} = start_belay!(max_result_bytes: 1024)

      {:ok, job} = Belay.insert(name, Echo.new(%{"blob" => String.duplicate("x", 4096)}))

      assert %{ready: 1} = Testing.drain(name, :default)

      assert [%{"error" => error} | _] = job!(name, job.id).errors
      assert error =~ "max_result_bytes"
    end

    test "results are unlimited by default (existing apps keep working)" do
      %{name: name} = start_belay!()

      {:ok, job} = Belay.insert(name, Echo.new(%{"blob" => String.duplicate("x", 4096)}))

      assert %{succeeded: 1} = Testing.drain(name, :default)
      assert {:ok, %{"blob" => _}} = Belay.await_result(name, job.id, 500)
    end
  end
end
